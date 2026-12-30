#!/usr/bin/env bash
# Run against a fresh, empty, disposable PostgreSQL 15 or newer database.
set -euo pipefail
: "${PGMOLD_DATABASE_URL:?set PGMOLD_DATABASE_URL}"
: "${PGMOLD_BIN:?set PGMOLD_BIN to the absolute pgmold executable path}"
case "$PGMOLD_BIN" in /*) ;; *) echo 'PGMOLD_BIN must be absolute' >&2; exit 1;; esac
work=$(mktemp -d)
blocker_pid=
writer=
limited=
cleanup() {
    if [ -n "$blocker_pid" ]; then
        sql -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name='pgmold_cutover_blocker'" >/dev/null 2>&1 || :
        wait "$blocker_pid" 2>/dev/null || :
    fi
    for role in "$writer" "$limited"; do
        [ -z "$role" ] || psql "$PGMOLD_DATABASE_URL" -X -qAt -c "DROP OWNED BY \"$role\"; DROP ROLE \"$role\"" >/dev/null 2>&1 || :
    done
    rm -rf "$work"
}
trap cleanup EXIT
sql() { psql "$PGMOLD_DATABASE_URL" -X -qAt -v ON_ERROR_STOP=1 "$@"; }
fail() { echo "FAIL: $*" >&2; exit 1; }
expect_fail() { if "$@" >"$work/failure.out" 2>"$work/failure.err"; then fail "unexpected success: $*"; fi; }
assert_sql() { local got; got=$(sql -c "$1"); [ "$got" = "$2" ] || fail "SQL: $1; expected $2, got $got"; }
action() { "$PGMOLD_BIN" online "$1" --json --id "$2" "${@:3}"; }
start() { "$PGMOLD_BIN" online start --json -s "sql:$1" --role "$writer" --role "$limited" --forward '$value::uuid' --reverse-expression '$value::text' --batch-size 1 --lock-timeout-ms 300; }
plan_empty() { "$PGMOLD_BIN" plan --json -s "sql:$1" >"$work/plan.json"; jq -e '.statements == []' "$work/plan.json" >/dev/null || fail 'ordinary plan is not empty'; }
await_blocker() {
    local i
    for ((i=0; i<200; i++)); do
        [ "$(sql -c "SELECT count(*) FROM pg_stat_activity a JOIN pg_locks l ON l.pid=a.pid WHERE a.application_name='pgmold_cutover_blocker' AND a.wait_event='PgSleep' AND l.relation='public.cutover_items'::regclass AND l.mode='RowExclusiveLock' AND l.granted")" = 1 ] && return
        sleep 0.1
    done
    fail 'writer did not acquire its table lock'
}
block_writer() {
    PGAPPNAME=pgmold_cutover_blocker psql "$PGMOLD_DATABASE_URL" -X -qAt -v ON_ERROR_STOP=1 \
        -c 'BEGIN; UPDATE public.cutover_items SET value=value WHERE id=1; SELECT pg_sleep(120)' >"$work/blocker.out" 2>"$work/blocker.err" &
    blocker_pid=$!
    await_blocker
}
unblock_writer() {
    sql -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name='pgmold_cutover_blocker'" >/dev/null
    wait "$blocker_pid" 2>/dev/null || :
    blocker_pid=
}
assert_ready() {
    "$PGMOLD_BIN" online status --json >"$work/status.json"
    jq -e --arg id "$id" --arg phase "$1" '.id == $id and .phase == $phase' "$work/status.json" >/dev/null || fail "migration is not retryable at $1"
    assert_sql "SELECT value FROM public.cutover_items WHERE id=1" "$value"
    assert_sql "SET search_path TO $path; SELECT value::text FROM cutover_items WHERE id=1" "$value"
}

assert_sql "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' AND c.relkind IN ('r','p','v','m','S','f')" 0
suffix=$(sql -c 'SELECT oid FROM pg_database WHERE datname=current_database()')
writer="cutover_writer_$suffix"
limited="cutover_limited_$suffix"
sql -c "CREATE ROLE \"$writer\"; CREATE ROLE \"$limited\"" >/dev/null
cat >"$work/old.sql" <<SQL
CREATE TABLE public.cutover_items (id integer PRIMARY KEY, value text NOT NULL);
CREATE INDEX cutover_value_idx ON public.cutover_items (value);
COMMENT ON COLUMN public.cutover_items.value IS 'external identifier';
GRANT USAGE ON SCHEMA public TO "$writer", "$limited";
GRANT SELECT, INSERT, UPDATE, DELETE ON public.cutover_items TO "$writer";
GRANT SELECT (id, value), UPDATE (value) ON public.cutover_items TO "$limited";
SQL
sed "s/value text NOT NULL/value uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000099'::uuid/" "$work/old.sql" >"$work/new.sql"
sed 's/id integer PRIMARY KEY/id integer/' "$work/old.sql" >"$work/no-key-old.sql"
sed 's/id integer PRIMARY KEY/id integer/' "$work/new.sql" >"$work/no-key-new.sql"
sql -f "$work/no-key-old.sql" >/dev/null
sql -c "INSERT INTO public.cutover_items VALUES (1,'00000000-0000-0000-0000-000000000001')" >/dev/null
expect_fail start "$work/no-key-new.sql"
grep -qi 'primary key' "$work/failure.err" "$work/failure.out" || fail 'missing stable key rejection lacks reason'
assert_sql "SELECT count(*) FROM pg_trigger WHERE tgrelid='public.cutover_items'::regclass AND NOT tgisinternal" 0
sql -c 'ALTER TABLE public.cutover_items ADD PRIMARY KEY (id); CREATE VIEW public.cutover_report AS SELECT value FROM public.cutover_items' >/dev/null
cp "$work/new.sql" "$work/view-new.sql"
echo 'CREATE VIEW public.cutover_report AS SELECT value FROM public.cutover_items;' >>"$work/view-new.sql"
expect_fail start "$work/view-new.sql"
grep -qi 'dependent view' "$work/failure.err" "$work/failure.out" || fail 'dependent view rejection lacks reason'
assert_sql "SELECT count(*) FROM pg_trigger WHERE tgrelid='public.cutover_items'::regclass AND NOT tgisinternal" 0
sql -c 'DROP VIEW public.cutover_report' >/dev/null

start "$work/new.sql" >"$work/start.json"
id=$(jq -er '.id' "$work/start.json")
path=$(jq -er '.search_path' "$work/start.json")
jq -e '.phase == "ready"' "$work/start.json" >/dev/null || fail 'conversion did not reach ready'
assert_sql "SELECT count(*) FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid WHERE i.indrelid='public.cutover_items'::regclass AND c.relname <> 'cutover_items_pkey' AND i.indisvalid" 2
assert_sql "SET ROLE \"$writer\"; SET search_path TO $path; INSERT INTO cutover_items (id) VALUES (2) RETURNING value::text" '00000000-0000-0000-0000-000000000099'
sql -c "SET ROLE \"$limited\"; SET search_path TO $path; UPDATE cutover_items SET value='00000000-0000-0000-0000-000000000011' WHERE id=1" >/dev/null
value='00000000-0000-0000-0000-000000000011'
block_writer
expect_fail action rollback "$id" --drained
grep -qi 'lock timeout' "$work/failure.err" "$work/failure.out" || fail 'rollback did not report lock timeout'
unblock_writer
assert_ready rolling_back
action rollback "$id" --drained >"$work/rollback.json"
assert_sql "SELECT string_agg(id::text || ':' || value, ',' ORDER BY id) FROM public.cutover_items" '1:00000000-0000-0000-0000-000000000011,2:00000000-0000-0000-0000-000000000099'
assert_sql "SELECT count(*) FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid WHERE i.indrelid='public.cutover_items'::regclass AND c.relname <> 'cutover_items_pkey'" 1
plan_empty "$work/old.sql"

start "$work/new.sql" >"$work/restart.json"
id=$(jq -er '.id' "$work/restart.json")
path=$(jq -er '.search_path' "$work/restart.json")
sql -c "SET ROLE \"$writer\"; UPDATE public.cutover_items SET value='00000000-0000-0000-0000-000000000012' WHERE id=1" >/dev/null
value='00000000-0000-0000-0000-000000000012'
block_writer
expect_fail action complete "$id" --drained
grep -qi 'lock timeout' "$work/failure.err" "$work/failure.out" || fail 'completion did not report lock timeout'
unblock_writer
assert_ready ready
action complete "$id" --drained >"$work/complete.json"
action cleanup "$id" --drained >"$work/cleanup.json"
assert_sql "SELECT format_type(atttypid,atttypmod) || ':' || attnotnull::text FROM pg_attribute WHERE attrelid='public.cutover_items'::regclass AND attname='value' AND NOT attisdropped" 'uuid:true'
assert_sql "SELECT col_description('public.cutover_items'::regclass,attnum) FROM pg_attribute WHERE attrelid='public.cutover_items'::regclass AND attname='value' AND NOT attisdropped" 'external identifier'
assert_sql "SELECT has_column_privilege('$limited','public.cutover_items','value','SELECT') AND has_column_privilege('$limited','public.cutover_items','value','UPDATE')" t
assert_sql "SELECT count(*) FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=ANY(i.indkey) WHERE i.indrelid='public.cutover_items'::regclass AND c.relname='cutover_value_idx' AND i.indisvalid AND a.attname='value'" 1
assert_sql "SET ROLE \"$writer\"; INSERT INTO public.cutover_items (id) VALUES (3) RETURNING value::text" '00000000-0000-0000-0000-000000000099'
assert_sql "SELECT string_agg(id::text || ':' || value::text, ',' ORDER BY id) FROM public.cutover_items" '1:00000000-0000-0000-0000-000000000012,2:00000000-0000-0000-0000-000000000099,3:00000000-0000-0000-0000-000000000099'
plan_empty "$work/new.sql"
echo 'online cutover regression passed'
