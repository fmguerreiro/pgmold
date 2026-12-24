#!/usr/bin/env bash
# Run against a fresh, empty, disposable PostgreSQL 15+ database as an administrator.
set -euo pipefail
: "${PGMOLD_DATABASE_URL:?set PGMOLD_DATABASE_URL}"
: "${PGMOLD_BIN:?set PGMOLD_BIN to the absolute pgmold executable path}"
case "$PGMOLD_BIN" in /*) ;; *) echo 'PGMOLD_BIN must be absolute' >&2; exit 1;; esac

work=$(mktemp -d)
worker_pid=
blocker_pid=
role="pgmold_recovery_$(psql "$PGMOLD_DATABASE_URL" -X -qAt -c 'SELECT substr(md5(current_database()),1,12)')"
cleanup() {
    exec 9>&-
    [ -z "$worker_pid" ] || { kill -CONT "$worker_pid" 2>/dev/null || :; kill -KILL "$worker_pid" 2>/dev/null || :; wait "$worker_pid" 2>/dev/null || :; }
    [ -z "$blocker_pid" ] || { kill "$blocker_pid" 2>/dev/null || :; wait "$blocker_pid" 2>/dev/null || :; }
    psql "$PGMOLD_DATABASE_URL" -X -qAt -v ON_ERROR_STOP=1 \
        -c "DROP OWNED BY \"$role\"; DROP ROLE \"$role\"" >/dev/null 2>&1 || :
    rm -rf "$work"
}
trap cleanup EXIT
sql() { psql "$PGMOLD_DATABASE_URL" -X -qAt -v ON_ERROR_STOP=1 "$@"; }
fail() { echo "FAIL: $*" >&2; exit 1; }
assert_sql() { local got; got=$(sql -c "$1"); [ "$got" = "$2" ] || fail "SQL: $1; expected $2, got $got"; }
await_sql() {
    local query=$1 expected=$2 i got
    for ((i=0; i<500; i++)); do
        got=$(sql -c "$query")
        [ "$got" = "$expected" ] && return 0
        sleep 0.02
    done
    sql -c "SELECT application_name, state, wait_event_type, wait_event, query FROM pg_stat_activity WHERE application_name LIKE 'rec_%'" >&2 || :
    [ ! -f "$work/worker.err" ] || cat "$work/worker.err" >&2
    fail "timed out: $query; expected $expected, got $got"
}
action() { "$PGMOLD_BIN" online "$1" --json --id "$2" "${@:3}"; }
start() { "$PGMOLD_BIN" online start --json -s "sql:$work/target.sql" --lock-timeout-ms 10000 "${start_args[@]}"; }
expect_fail() {
    if "$@" >"$work/competitor.out" 2>"$work/competitor.err"; then fail "competing command succeeded: $*"; fi
    grep -Eq 'another pgmold writer holds (the )?database lock' "$work/competitor.out" "$work/competitor.err" || {
        cat "$work/competitor.out" "$work/competitor.err" >&2
        fail "competing command failed without encountering the writer lock"
    }
}

assert_sql "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' AND c.relkind IN ('r','p','v','m','S','f')" 0
sql -c "CREATE ROLE \"$role\"" >/dev/null
# A failed first install would roll back the metadata table and its test trigger too.
cat >"$work/seed-old.sql" <<'SQL'
CREATE TABLE public.recovery_seed (id integer PRIMARY KEY, old_name integer);
SQL
cat >"$work/seed-new.sql" <<'SQL'
CREATE TABLE public.recovery_seed (id integer PRIMARY KEY, new_name integer);
SQL
for f in seed-old seed-new; do echo "GRANT SELECT, INSERT, UPDATE, DELETE ON public.recovery_seed TO \"$role\";" >>"$work/$f.sql"; done
sql -f "$work/seed-old.sql"
"$PGMOLD_BIN" online start --json -s "sql:$work/seed-new.sql" --rename public.recovery_seed.old_name:new_name --role "$role" >"$work/seed.json"
id=$(jq -er .id "$work/seed.json")
action complete "$id" --drained >/dev/null
action cleanup "$id" --drained >/dev/null
sql -c 'DROP TABLE public.recovery_seed' >/dev/null
sql <<'SQL'
CREATE TABLE _pgmold.recovery_gate (phase text, rows bigint, cursor bigint);
CREATE FUNCTION _pgmold.recovery_hold_commit() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT FROM _pgmold.recovery_gate g
               WHERE g.phase = NEW.state->>'phase'
                 AND (g.rows IS NULL OR g.rows = (NEW.state->>'rows')::bigint)
                 AND (g.cursor IS NULL OR g.cursor = (NEW.state->>'cursor')::bigint)) THEN
        PERFORM pg_advisory_xact_lock(918273);
    END IF;
    RETURN NEW;
END $$;
CREATE CONSTRAINT TRIGGER recovery_hold_commit AFTER INSERT OR UPDATE ON _pgmold.migration
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION _pgmold.recovery_hold_commit();
SQL

# Stop the client to lose the reply, or terminate its backend to prevent the commit.
interrupt() {
    local mode=$1 phase=$2 rows=$3 cursor=$4 command=$5 old_id=$6
    local suffix="${family}_${mode}_${phase}_${rows}_${cursor}"
    local worker_app="rec_w_${suffix}" blocker_app="rec_b_${suffix}"
    local sep='?' durable before
    local -a worker_command
    if [ "$command" = start ]; then
        worker_command=("$PGMOLD_BIN" online start --json -s "sql:$work/target.sql" --lock-timeout-ms 10000 "${start_args[@]}")
    else
        worker_command=("$PGMOLD_BIN" online "$command" --json --id "$id" --drained)
    fi
    [[ "$PGMOLD_DATABASE_URL" == *\?* ]] && sep='&'
    sql -c "DELETE FROM _pgmold.recovery_gate; INSERT INTO _pgmold.recovery_gate VALUES ('$phase', $rows, $cursor)" >/dev/null
    # Sleeping inside a transaction holds a snapshot that can block CREATE INDEX CONCURRENTLY.
    mkfifo "$work/blocker.fifo"
    PGAPPNAME="$blocker_app" psql "$PGMOLD_DATABASE_URL" -X -qAt -v ON_ERROR_STOP=1 \
        <"$work/blocker.fifo" >"$work/blocker.out" 2>"$work/blocker.err" &
    blocker_pid=$!
    exec 9>"$work/blocker.fifo"
    printf '%s\n' 'SELECT pg_advisory_lock(918273);' >&9
    await_sql "SELECT count(*) FROM pg_stat_activity a JOIN pg_locks l ON l.pid=a.pid WHERE a.application_name='$blocker_app' AND a.wait_event='ClientRead' AND l.locktype='advisory' AND l.granted" 1
    PGMOLD_DATABASE_URL="${PGMOLD_DATABASE_URL}${sep}application_name=${worker_app}" \
        "${worker_command[@]}" 9>&- >"$work/worker.out" 2>"$work/worker.err" &
    worker_pid=$!
    await_sql "SELECT count(*) FROM pg_stat_activity WHERE application_name='$worker_app' AND wait_event='advisory'" 1
    before=$(sql -c 'SELECT state::text FROM _pgmold.migration')
    expect_fail start
    case "$phase" in
        ready)
            if [ "$family" != rename ]; then
                expect_fail action rollback "$(jq -r .id <<<"$before")" --drained
            fi ;;
        rolled_back) expect_fail action resume "$id" ;;
    esac
    if [ "$mode" = lost ]; then
        kill -STOP "$worker_pid"
        sql -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name='$blocker_app'" >/dev/null
        exec 9>&-
        kill "$blocker_pid" 2>/dev/null || :
        wait "$blocker_pid" 2>/dev/null || :; blocker_pid=
        durable="state->>'phase' = '$phase'"
        [ "$rows" = NULL ] || durable="$durable AND (state->>'rows')::bigint = $rows"
        [ "$cursor" = NULL ] || durable="$durable AND (state->>'cursor')::bigint = $cursor"
        if [ "$command" = start ]; then durable="$durable AND state->>'id' <> '$old_id'"; fi
        await_sql "SELECT count(*) FROM _pgmold.migration WHERE $durable" 1
    else
        sql -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name='$worker_app'" >/dev/null
        await_sql "SELECT count(*) FROM pg_stat_activity WHERE application_name='$worker_app'" 0
        [ "$(sql -c 'SELECT state::text FROM _pgmold.migration')" = "$before" ] || fail "$family $phase committed after backend termination"
        sql -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name='$blocker_app'" >/dev/null
        exec 9>&-
        kill "$blocker_pid" 2>/dev/null || :
        wait "$blocker_pid" 2>/dev/null || :; blocker_pid=
    fi
    kill -KILL "$worker_pid" 2>/dev/null || :
    wait "$worker_pid" 2>/dev/null || :; worker_pid=
    await_sql "SELECT count(*) FROM pg_stat_activity WHERE application_name='$worker_app'" 0
    rm "$work/blocker.fifo"
    sql -c 'DELETE FROM _pgmold.recovery_gate' >/dev/null
}

run_case() {
    local mode=$1 checkpoint=$2 old_id phase rows cursor command
    sql -c 'DROP TABLE IF EXISTS public.recovery_items' >/dev/null
    cat >"$work/base.sql" <<'SQL'
CREATE TABLE public.recovery_items (id integer PRIMARY KEY, value text);
SQL
    case "$family" in
        rename) cat >"$work/target.sql" <<'SQL'
CREATE TABLE public.recovery_items (id integer PRIMARY KEY, renamed_value text);
SQL
            start_args=(--role "$role" --rename public.recovery_items.value:renamed_value) ;;
        index|drop)
            cp "$work/base.sql" "$work/target.sql"
            local indexed=target
            if [ "$family" = drop ]; then indexed=base; fi
            echo 'CREATE INDEX recovery_value_idx ON public.recovery_items (value);' >>"$work/$indexed.sql"
            start_args=() ;;
        constraint) cat >"$work/target.sql" <<'SQL'
CREATE TABLE public.recovery_items (id integer PRIMARY KEY, value text, CONSTRAINT recovery_value_check CHECK (value IS NULL OR length(value) > 0));
SQL
            start_args=() ;;
        required) cat >"$work/target.sql" <<'SQL'
CREATE TABLE public.recovery_items (id integer PRIMARY KEY, value text, label text NOT NULL DEFAULT 'default');
SQL
            start_args=(--role "$role" --populate "'legacy'::text" --batch-size 1) ;;
        convert) cat >"$work/target.sql" <<'SQL'
CREATE TABLE public.recovery_items (id integer PRIMARY KEY, value uuid);
SQL
            start_args=(--role "$role" --forward '$value::uuid' --reverse-expression '$value::text' --batch-size 1) ;;
    esac
    for f in base target; do echo "GRANT SELECT, INSERT, UPDATE, DELETE ON public.recovery_items TO \"$role\";" >>"$work/$f.sql"; done
    sql -f "$work/base.sql"
    sql -c "INSERT INTO public.recovery_items VALUES (1,'00000000-0000-0000-0000-000000000001'),(2,'00000000-0000-0000-0000-000000000002')" >/dev/null
    old_id=$(sql -c "SELECT state->>'id' FROM _pgmold.migration")
    rows=NULL; cursor=NULL; command=start
    case "$checkpoint" in
        install) case "$family" in rename) phase=ready;; index|drop) phase=indexing;; constraint) phase=validating;; *) phase=copying; rows=0;; esac ;;
        validating) phase=validating ;;
        batch) phase=copying; rows=1 ;;
        index) phase=indexing; cursor=1 ;;
        ready) phase=ready ;;
        complete|cleanup|rollback)
            if [ "$checkpoint" = rollback ] && [ "$family" = required ]; then
                interrupt lost validating NULL NULL start "$old_id"
                id=$(sql -c "SELECT state->>'id' FROM _pgmold.migration")
            else
                start >"$work/start.json"; id=$(jq -er .id "$work/start.json")
            fi
            if [ "$checkpoint" = cleanup ]; then action complete "$id" --drained >/dev/null; phase=cleaned; command=cleanup
            elif [ "$checkpoint" = rollback ]; then phase=rolled_back; command=rollback
            else phase=completed; command=complete; fi ;;
    esac
    interrupt "$mode" "$phase" "$rows" "$cursor" "$command" "$old_id"
    # Writes between interruption and recovery must survive every restart point.
    local column=value current_phase
    current_phase=$(sql -c "SELECT state->>'phase' FROM _pgmold.migration")
    if [ "$family" = rename ]; then
        case "$current_phase" in completed|cleaned) column=renamed_value ;; esac
    fi
    sql -c "UPDATE public.recovery_items SET $column='00000000-0000-0000-0000-000000000020' WHERE id=2; INSERT INTO public.recovery_items (id,$column) VALUES (3,'00000000-0000-0000-0000-000000000003')" >/dev/null
    # A killed install has no new migration; all other checkpoints retain its ID.
    id=$(sql -c "SELECT state->>'id' FROM _pgmold.migration")
    if [ "$id" = "$old_id" ]; then start >"$work/retry.json"; id=$(jq -er .id "$work/retry.json"); fi
    phase=$(sql -c "SELECT state->>'phase' FROM _pgmold.migration")
    local expected_schema=target
    if [ "$checkpoint" = rollback ]; then
        action rollback "$id" --drained >/dev/null
        action rollback "$id" --drained >/dev/null
        expected_schema=base
    else
        case "$phase" in copying|indexing|validating|ready) action resume "$id" >"$work/resume.json"; action complete "$id" --drained >/dev/null;; completed|cleaned) :;; *) fail "unexpected recovery phase $phase";; esac
        action cleanup "$id" --drained >/dev/null
        action cleanup "$id" --drained >/dev/null
        [ "$family" != rename ] || column=renamed_value
    fi
    assert_sql "SELECT string_agg(id::text || ':' || $column::text, ',' ORDER BY id) FROM public.recovery_items" '1:00000000-0000-0000-0000-000000000001,2:00000000-0000-0000-0000-000000000020,3:00000000-0000-0000-0000-000000000003'
    if [ "$family" = required ] && [ "$checkpoint" != rollback ]; then assert_sql "SELECT count(*) FROM public.recovery_items WHERE label IS NULL" 0; fi
    "$PGMOLD_BIN" plan --json -s "sql:$work/$expected_schema.sql" >"$work/plan.json"
    jq -e '.statements == []' "$work/plan.json" >/dev/null || fail "$family $mode $checkpoint left schema drift"
}

for family in rename index drop constraint required convert; do
    for mode in lost killed; do
        for checkpoint in install complete cleanup; do run_case "$mode" "$checkpoint"; done
        case "$family" in
            rename) run_case "$mode" rollback ;;
            index|drop)
                run_case "$mode" index
                run_case "$mode" validating
                run_case "$mode" ready
                if [ "$family" = index ]; then run_case "$mode" rollback; fi ;;
            required|convert)
                for checkpoint in batch validating ready rollback; do run_case "$mode" "$checkpoint"; done ;;
            constraint) run_case "$mode" ready; run_case "$mode" rollback ;;
        esac
    done
done
sql -c 'DROP TRIGGER recovery_hold_commit ON _pgmold.migration; DROP FUNCTION _pgmold.recovery_hold_commit(); DROP TABLE _pgmold.recovery_gate' >/dev/null
echo 'online recovery regression passed'
