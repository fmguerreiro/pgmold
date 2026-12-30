#!/usr/bin/env bash
# Run against a fresh, empty, disposable database with an administrator URL.
set -euo pipefail
: "${PGMOLD_DATABASE_URL:?set PGMOLD_DATABASE_URL}"
: "${PGMOLD_BIN:?set PGMOLD_BIN to the absolute pgmold executable path}"
case "$PGMOLD_BIN" in /*) ;; *) echo 'PGMOLD_BIN must be absolute' >&2; exit 1;; esac

work=$(mktemp -d)
blocker_pid=
worker_pid=
cleanup() {
    [ -z "$worker_pid" ] || kill "$worker_pid" 2>/dev/null || :
    [ -z "$blocker_pid" ] || kill "$blocker_pid" 2>/dev/null || :
    rm -rf "$work"
}
trap cleanup EXIT
sql() { psql "$PGMOLD_DATABASE_URL" -X -qAt -v ON_ERROR_STOP=1 "$@"; }
fail() { echo "FAIL: $*" >&2; exit 1; }
expect_fail() {
    if "$@" >"$work/failure.out" 2>"$work/failure.err"; then
        fail "unexpected success: $*"
    fi
}
assert_sql() {
    local got
    got=$(sql -c "$1")
    [ "$got" = "$2" ] || fail "SQL: $1; expected $2, got $got"
}
await_sql() {
    local query=$1 expected=$2 i
    for ((i=0; i<200; i++)); do
        [ "$(sql -c "$query")" = "$expected" ] && return 0
        sleep 0.1
    done
    fail "timed out waiting for: $query = $expected"
}
block_table() {
    PGAPPNAME=pgmold_lifecycle_blocker psql "$PGMOLD_DATABASE_URL" -X -qAt -v ON_ERROR_STOP=1 \
        -c 'BEGIN; LOCK TABLE public.lifecycle_orders IN ACCESS EXCLUSIVE MODE; SELECT pg_sleep(120)' \
        >"$work/blocker.out" 2>"$work/blocker.err" &
    blocker_pid=$!
    await_sql "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a ON a.pid=l.pid WHERE a.datname=current_database() AND a.application_name='pgmold_lifecycle_blocker' AND l.relation='public.lifecycle_orders'::regclass AND l.mode='AccessExclusiveLock' AND l.granted" 1
}
block_view() {
    PGAPPNAME=pgmold_lifecycle_blocker psql "$PGMOLD_DATABASE_URL" -X -qAt -v ON_ERROR_STOP=1 \
        -c "BEGIN; SET search_path TO $path; LOCK TABLE lifecycle_orders IN ACCESS SHARE MODE; SELECT pg_sleep(120)" \
        >"$work/blocker.out" 2>"$work/blocker.err" &
    blocker_pid=$!
    await_sql "SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND application_name='pgmold_lifecycle_blocker' AND wait_event='PgSleep'" 1
}
unblock_table() {
    sql -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname=current_database() AND application_name='pgmold_lifecycle_blocker'" >/dev/null
    wait "$blocker_pid" 2>/dev/null || :
    blocker_pid=
}
# Observing both locks proves which writer won without relying on a specific advisory key.
await_blocked_writer() {
    await_sql "SELECT count(DISTINCT a.pid) FROM pg_stat_activity a JOIN pg_locks held ON held.pid=a.pid AND held.locktype='advisory' AND held.granted JOIN pg_locks waiting ON waiting.pid=a.pid AND NOT waiting.granted WHERE a.datname=current_database()" 1
}
await_unlocked() {
    await_sql "SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND granted AND database=(SELECT oid FROM pg_database WHERE datname=current_database())" 0
}
start_bg() {
    "$@" >"$work/worker.out" 2>"$work/worker.err" &
    worker_pid=$!
}
wait_worker() {
    if ! wait "$worker_pid"; then
        cat "$work/worker.out" "$work/worker.err" >&2
        fail 'background writer failed'
    fi
    worker_pid=
}
id_from_worker() { jq -er '.id | select(type == "string" and length > 0)' "$work/worker.out"; }
status() { "$PGMOLD_BIN" online status --json; }
action() { "$PGMOLD_BIN" online "$1" --json --id "$2" "${@:3}"; }
start() { "$PGMOLD_BIN" online start --json -s "sql:$work/new.sql" --rename public.lifecycle_orders.entity_id:supplier_id --role "$role" --lock-timeout-ms 15000; }
plan() { "$PGMOLD_BIN" plan --json -s "sql:$1" "${@:2}"; }

assert_sql "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' AND c.relkind IN ('r','p','v','m','S','f')" 0
role="life_$(sql -c 'SELECT current_database()')"
sql -c "CREATE ROLE \"$role\""
cat >"$work/old.sql" <<'SQL'
CREATE TABLE public.lifecycle_orders (id integer PRIMARY KEY, entity_id integer NOT NULL);
CREATE TABLE public.lifecycle_other (id integer PRIMARY KEY);
SQL
cat >"$work/new.sql" <<'SQL'
CREATE TABLE public.lifecycle_orders (id integer PRIMARY KEY, supplier_id integer NOT NULL);
CREATE TABLE public.lifecycle_other (id integer PRIMARY KEY);
SQL
cat >"$work/apply.sql" <<'SQL'
CREATE TABLE public.lifecycle_orders (id integer PRIMARY KEY, entity_id integer NOT NULL, applied integer);
CREATE TABLE public.lifecycle_other (id integer PRIMARY KEY);
SQL
for schema in old new apply; do
    echo "GRANT SELECT, INSERT, UPDATE, DELETE ON public.lifecycle_orders TO \"$role\";" >>"$work/$schema.sql"
done
sql -f "$work/old.sql"
sql -c 'INSERT INTO public.lifecycle_orders VALUES (1, 10)' >/dev/null

before=$(sql -c "SELECT count(*) FROM pg_namespace WHERE nspname NOT LIKE 'pg_%' AND nspname <> 'information_schema'")
status >"$work/idle.json"
"$PGMOLD_BIN" plan --zero-downtime --json -s "sql:$work/new.sql" --rename public.lifecycle_orders.entity_id:supplier_id --role "$role" >"$work/preview.json"
jq -e '.kind == "rename" and (.complete | length > 0) and
    (has("internal_columns") or has("internal_constraints") or has("internal_triggers") or
     has("changed_columns") or has("version_schemas") | not)' "$work/preview.json" >/dev/null
assert_sql "SELECT count(*) FROM pg_namespace WHERE nspname NOT LIKE 'pg_%' AND nspname <> 'information_schema'" "$before"

block_table
expect_fail "$PGMOLD_BIN" online start --json -s "sql:$work/new.sql" --rename public.lifecycle_orders.entity_id:supplier_id --role "$role" --lock-timeout-ms 200
assert_sql "SELECT to_regnamespace('_pgmold') IS NULL" t
start_bg start
await_blocked_writer
expect_fail start
expect_fail "$PGMOLD_BIN" apply --json -s "sql:$work/apply.sql"
assert_sql "SELECT count(*) FROM pg_attribute WHERE attrelid='public.lifecycle_orders'::regclass AND attname='applied' AND NOT attisdropped" 0
unblock_table
wait_worker
id=$(id_from_worker)
jq -e --arg id "$id" '.id == $id and .phase == "ready" and (.search_path | type == "string")' <(status) >/dev/null || fail 'status did not report the ready migration'
start >"$work/retry.json"
jq -e --arg id "$id" '.id == $id' "$work/retry.json" >/dev/null || fail 'matching start did not return the same migration'
expect_fail "$PGMOLD_BIN" apply --json -s "sql:$work/apply.sql"
expect_fail "$PGMOLD_BIN" apply --json -s "sql:$work/apply.sql" --verify-after-apply
expect_fail action complete "$id"
expect_fail action rollback "$id"
expect_fail action complete stale-id --drained

path=$(jq -er '.search_path' "$work/retry.json")
assert_sql "SELECT count(*) FROM pg_attribute WHERE attrelid='public.lifecycle_orders'::regclass AND attnum > 0 AND NOT attisdropped AND attname IN ('entity_id','supplier_id')" 1
assert_sql "SELECT count(*) FROM pg_trigger WHERE tgrelid='public.lifecycle_orders'::regclass AND NOT tgisinternal" 0
sql -c "SET search_path TO $path; UPDATE lifecycle_orders SET supplier_id=11 WHERE id=1; INSERT INTO lifecycle_orders VALUES (2,20)" >/dev/null
assert_sql 'SELECT string_agg(entity_id::text, $$,$$ ORDER BY id) FROM public.lifecycle_orders' '11,20'
sql -c 'UPDATE public.lifecycle_orders SET entity_id=12 WHERE id=1' >/dev/null
assert_sql "SET search_path TO $path; SELECT supplier_id FROM lifecycle_orders WHERE id=1" 12

# A similarly named user object must not disappear from ordinary plan/drift.
sql -c 'ALTER TABLE public.lifecycle_other ADD COLUMN pgmold_internal_lookalike integer' >/dev/null
plan "$work/old.sql" >"$work/drift-plan.json"
grep -q 'pgmold_internal_lookalike' "$work/drift-plan.json" || fail 'ordinary plan hid unrelated drift'
if "$PGMOLD_BIN" drift --json -s "sql:$work/old.sql" >"$work/drift.json" 2>"$work/drift.err"; then
    fail 'drift failed to report an unrelated column'
fi
grep -q 'pgmold_internal_lookalike' "$work/drift.json" || fail 'drift hid unrelated column'
sql -c 'DROP TABLE public.lifecycle_other; CREATE TABLE public.lifecycle_other (id integer PRIMARY KEY)' >/dev/null

block_view
start_bg "$PGMOLD_BIN" online rollback --json --id "$id" --drained
await_blocked_writer
expect_fail action complete "$id" --drained
unblock_table
wait_worker
action rollback "$id" --drained >/dev/null
expect_fail action complete "$id" --drained
assert_sql "SELECT count(*) FROM pg_attribute WHERE attrelid='public.lifecycle_orders'::regclass AND attname='entity_id' AND NOT attisdropped" 1
assert_sql 'SELECT string_agg(entity_id::text, $$,$$ ORDER BY id) FROM public.lifecycle_orders' '12,20'
plan "$work/old.sql" >"$work/rolled-plan.json"
jq -e '.statements == []' "$work/rolled-plan.json" >/dev/null || fail 'rollback left ordinary schema changes'

block_table
start_bg "$PGMOLD_BIN" apply --json -s "sql:$work/apply.sql"
await_blocked_writer
expect_fail start
unblock_table
wait_worker
assert_sql "SELECT count(*) FROM pg_attribute WHERE attrelid='public.lifecycle_orders'::regclass AND attname='applied' AND NOT attisdropped" 1
sql -c 'ALTER TABLE public.lifecycle_orders DROP COLUMN applied' >/dev/null

block_table
expect_fail "$PGMOLD_BIN" online start --json -s "sql:$work/new.sql" --rename public.lifecycle_orders.entity_id:supplier_id --role "$role" --lock-timeout-ms 200
assert_sql "SELECT count(*) FROM pg_attribute WHERE attrelid='public.lifecycle_orders'::regclass AND attname='entity_id' AND NOT attisdropped" 1
unblock_table
await_unlocked

block_table
start_bg "$PGMOLD_BIN" online start --json -s "sql:$work/new.sql" --rename public.lifecycle_orders.entity_id:supplier_id --role "$role" --lock-timeout-ms 15000
await_blocked_writer
sql -c "SELECT pg_terminate_backend(pid) FROM pg_locks WHERE locktype='advisory' AND granted AND database=(SELECT oid FROM pg_database WHERE datname=current_database())" >/dev/null
kill -9 "$worker_pid" 2>/dev/null || :
wait "$worker_pid" 2>/dev/null || :
worker_pid=
unblock_table
await_unlocked
assert_sql "SELECT count(*) FROM pg_attribute WHERE attrelid='public.lifecycle_orders'::regclass AND attname='entity_id' AND NOT attisdropped" 1
start >"$work/restarted.json"
id=$(jq -er '.id' "$work/restarted.json")

for unsupported in 1 999; do
    sql -c "UPDATE _pgmold.migration SET format=$unsupported"
    expect_fail status
    expect_fail action complete "$id" --drained
done
sql -c 'UPDATE _pgmold.migration SET format=2'
sql -c 'ALTER TABLE lifecycle_orders ADD COLUMN unexpected integer'
expect_fail start
expect_fail action complete "$id" --drained
sql -c 'ALTER TABLE lifecycle_orders DROP COLUMN unexpected'
block_view
start_bg action complete "$id" --drained
await_blocked_writer
expect_fail action rollback "$id" --drained
unblock_table
wait_worker
expect_fail action rollback "$id" --drained
assert_sql "SELECT count(*) FROM pg_attribute WHERE attrelid='public.lifecycle_orders'::regclass AND attname='supplier_id' AND NOT attisdropped" 1
assert_sql 'SELECT string_agg(supplier_id::text, $$,$$ ORDER BY id) FROM public.lifecycle_orders' '12,20'
action cleanup "$id" --drained >"$work/cleanup.json"
action cleanup "$id" --drained >"$work/cleanup-again.json"
plan "$work/new.sql" >"$work/completed-plan.json"
jq -e '.statements == []' "$work/completed-plan.json" >/dev/null || fail 'cleanup left ordinary schema changes'

"$PGMOLD_BIN" online start --json -s "sql:$work/old.sql" --rename public.lifecycle_orders.supplier_id:entity_id --role "$role" >"$work/second.json"
second=$(jq -er '.id' "$work/second.json")
[ "$second" != "$id" ] || fail 'second migration reused the first ID'
expect_fail action complete "$id" --drained
action rollback "$second" --drained >"$work/second-rollback.json"
plan "$work/new.sql" >"$work/second-plan.json"
jq -e '.statements == []' "$work/second-plan.json" >/dev/null || fail 'second rollback left ordinary schema changes'

# Stop the client at COMMIT so PostgreSQL can commit without delivering the reply.
sql <<'SQL'
CREATE FUNCTION _pgmold.hold_commit() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN PERFORM pg_advisory_xact_lock(90210); RETURN NEW; END $$;
CREATE CONSTRAINT TRIGGER hold_commit AFTER INSERT OR UPDATE ON _pgmold.migration
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION _pgmold.hold_commit();
SQL
PGAPPNAME=pgmold_lifecycle_blocker psql "$PGMOLD_DATABASE_URL" -X -qAt \
    -c 'SELECT pg_advisory_lock(90210); SELECT pg_sleep(120)' >/dev/null 2>&1 &
blocker_pid=$!
await_sql "SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND application_name='pgmold_lifecycle_blocker' AND wait_event='PgSleep'" 1
start_bg "$PGMOLD_BIN" online start --json -s "sql:$work/old.sql" --rename public.lifecycle_orders.supplier_id:entity_id --role "$role" --lock-timeout-ms 15000
await_sql "SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND query ILIKE 'COMMIT%' AND wait_event='advisory'" 1
kill -STOP "$worker_pid"
unblock_table
await_sql "SELECT state->>'phase' FROM _pgmold.migration" ready
kill -KILL "$worker_pid"
wait "$worker_pid" 2>/dev/null || :
worker_pid=
await_unlocked
third=$(status | jq -er .id)
"$PGMOLD_BIN" online start --json -s "sql:$work/old.sql" --rename public.lifecycle_orders.supplier_id:entity_id --role "$role" --lock-timeout-ms 15000 | jq -e --arg id "$third" '.id == $id' >/dev/null
action rollback "$third" --drained >/dev/null
sql -c 'DROP TRIGGER hold_commit ON _pgmold.migration; DROP FUNCTION _pgmold.hold_commit()'
echo 'online lifecycle regression passed'
