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
expect_fail() { if "$@" >"$work/failure.out" 2>"$work/failure.err"; then fail "unexpected success: $*"; fi; }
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
start_bg() { "$@" >"$work/worker.out" 2>"$work/worker.err" & worker_pid=$!; }
wait_worker() {
    if ! wait "$worker_pid"; then cat "$work/worker.out" "$work/worker.err" >&2; fail 'background command failed'; fi
    worker_pid=
}
wait_failed_worker() {
    if wait "$worker_pid"; then fail 'background command unexpectedly succeeded'; fi
    worker_pid=
}
block_table() {
    PGAPPNAME=pgmold_ddl_blocker psql "$PGMOLD_DATABASE_URL" -X -qAt -v ON_ERROR_STOP=1 \
        -c "BEGIN; LOCK TABLE ${2:-public.ddl_items} IN $1 MODE; SELECT pg_sleep(120)" >"$work/blocker.out" 2>"$work/blocker.err" &
    blocker_pid=$!
    await_sql "SELECT count(*) FROM pg_stat_activity WHERE application_name='pgmold_ddl_blocker' AND wait_event='PgSleep'" 1
}
unblock_table() {
    sql -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name='pgmold_ddl_blocker'" >/dev/null
    wait "$blocker_pid" 2>/dev/null || :
    blocker_pid=
}
write_during_maintenance() {
    await_sql "SELECT count(*) FROM pg_locks WHERE relation='public.ddl_items'::regclass AND NOT granted" 1
    assert_sql "SET statement_timeout='1000ms'; UPDATE public.ddl_items SET value=value WHERE id=1 RETURNING id" 1
    unblock_table
    wait_worker
}
status() { "$PGMOLD_BIN" online status --json; }
action() { "$PGMOLD_BIN" online "$1" --json --id "$2" "${@:3}"; }
start() { "$PGMOLD_BIN" online start --json -s "sql:$1" --lock-timeout-ms "${2:-15000}"; }
preview() { "$PGMOLD_BIN" plan --zero-downtime --json -s "sql:$1" --lock-timeout-ms 15000; }
empty_plan() {
    "$PGMOLD_BIN" plan --json -s "sql:$1" >"$work/plan.json"
    jq -e '.statements == []' "$work/plan.json" >/dev/null || fail 'ordinary plan is not empty'
}
finish() {
    action complete "$1" --drained >"$work/complete.json"
    action cleanup "$1" --drained >"$work/cleanup.json"
}
assert_sql "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' AND c.relkind IN ('r','p','v','m','S','f')" 0
cat >"$work/base.sql" <<'SQL'
CREATE TABLE public.ddl_parent (id integer PRIMARY KEY);
CREATE TABLE public.ddl_items (id integer PRIMARY KEY, value integer, parent_id integer, CONSTRAINT existing_positive CHECK (id > 0));
SQL
cp "$work/base.sql" "$work/index.sql"
echo 'CREATE INDEX ddl_value_idx ON public.ddl_items (value);' >>"$work/index.sql"
cp "$work/base.sql" "$work/unique.sql"
echo 'CREATE UNIQUE INDEX ddl_unique_idx ON public.ddl_items (value);' >>"$work/unique.sql"
cat >"$work/constraints.sql" <<'SQL'
CREATE TABLE public.ddl_parent (id integer PRIMARY KEY);
CREATE TABLE public.ddl_items (id integer PRIMARY KEY, value integer, parent_id integer, CONSTRAINT existing_positive CHECK (id > 0), CONSTRAINT value_positive CHECK (value > 0), CONSTRAINT item_parent FOREIGN KEY (parent_id) REFERENCES public.ddl_parent(id));
SQL
cat >"$work/not-null.sql" <<'SQL'
CREATE TABLE public.ddl_parent (id integer PRIMARY KEY);
CREATE TABLE public.ddl_items (id integer PRIMARY KEY, value integer NOT NULL, parent_id integer, CONSTRAINT existing_positive CHECK (id > 0), CONSTRAINT value_positive CHECK (value > 0), CONSTRAINT item_parent FOREIGN KEY (parent_id) REFERENCES public.ddl_parent(id));
SQL
sql -f "$work/base.sql"
sql -c 'INSERT INTO public.ddl_parent VALUES (1); INSERT INTO public.ddl_items VALUES (1,10,1)' >/dev/null

# A concurrent build must wait for the old writer without blocking the next one.
preview "$work/index.sql" >"$work/preview.json"
jq -e '.kind == "index" and .rollback_until == "complete" and (.indexes | length == 1)' "$work/preview.json" >/dev/null || fail 'index preview omitted rollback boundary'
idx=$(jq -er '.indexes[0].name' "$work/preview.json")
block_table 'ROW EXCLUSIVE'
start_bg start "$work/index.sql"
await_sql "SELECT count(*) FROM pg_stat_progress_create_index WHERE relid='public.ddl_items'::regclass" 1
sql -c 'INSERT INTO public.ddl_items VALUES (2,20,1)' >/dev/null
assert_sql 'SELECT count(*) FROM public.ddl_items WHERE id=2' 1
sql -c "SELECT pg_cancel_backend(pid) FROM pg_stat_progress_create_index WHERE relid='public.ddl_items'::regclass" >/dev/null
wait_failed_worker
unblock_table
id=$(status | jq -er 'select(.phase == "indexing") | .id')
assert_sql "SELECT count(*) FROM pg_index WHERE indexrelid=to_regclass('public.$idx') AND NOT indisvalid" 1
expect_fail action resume "$id"
grep -qi 'invalid\|incomplete' "$work/failure.err" || fail 'invalid index was not reported'
sql -c "DROP INDEX CONCURRENTLY public.$idx" >/dev/null
sql -c "CREATE INDEX $idx ON public.ddl_items (value) WHERE value::numeric > 0"
expect_fail action resume "$id"
expect_fail action rollback "$id" --drained
assert_sql "SELECT indpred IS NOT NULL FROM pg_index WHERE indexrelid='public.$idx'::regclass" t
sql -c "DROP INDEX CONCURRENTLY public.$idx"
sql -c "CREATE INDEX $idx ON public.ddl_items (parent_id)" >/dev/null
expect_fail action resume "$id"
assert_sql "SELECT count(*) FROM pg_indexes WHERE schemaname='public' AND indexname='$idx' AND indexdef LIKE '%(parent_id)%'" 1
sql -c "DROP INDEX CONCURRENTLY public.$idx" >/dev/null
sql -c "CREATE INDEX $idx ON public.ddl_items (value, (parent_id+1))" >/dev/null
expect_fail action resume "$id"
expect_fail action rollback "$id" --drained
assert_sql "SELECT count(*) FROM pg_indexes WHERE schemaname='public' AND indexname='$idx'" 1
sql -c "DROP INDEX CONCURRENTLY public.$idx" >/dev/null
# Block the cursor checkpoint without holding a snapshot the build must wait for.
mkfifo "$work/input"
exec 3<>"$work/input"
PGAPPNAME=pgmold_ddl_blocker psql "$PGMOLD_DATABASE_URL" -X -qAt -v ON_ERROR_STOP=1 \
    <"$work/input" 3>&- >"$work/blocker.out" 2>"$work/blocker.err" &
blocker_pid=$!
echo 'BEGIN; LOCK TABLE _pgmold.migration IN SHARE MODE;' >&3
await_sql "SELECT count(*) FROM pg_stat_activity WHERE application_name='pgmold_ddl_blocker' AND state='idle in transaction'" 1
start_bg action resume "$id"
await_sql "SELECT count(*) FROM pg_index WHERE indexrelid=to_regclass('public.$idx') AND indisvalid" 1
await_sql "SELECT count(*) FROM pg_stat_activity WHERE query LIKE 'INSERT INTO _pgmold.migration%' AND wait_event_type='Lock'" 1
sql -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query LIKE 'INSERT INTO _pgmold.migration%' AND wait_event_type='Lock'" >/dev/null
wait_failed_worker
exec 3>&-
kill "$blocker_pid" 2>/dev/null || :
unblock_table
action rollback "$id" --drained >/dev/null
assert_sql "SELECT to_regclass('public.$idx') IS NULL" t
empty_plan "$work/base.sql"
interrupt_build() {
    block_table 'ROW EXCLUSIVE'
    start_bg start "$1"
    await_sql "SELECT count(*) FROM pg_stat_progress_create_index WHERE relid='public.ddl_items'::regclass" 1
    id=$(status | jq -er '.id')
    sql -c "SELECT pg_cancel_backend(pid) FROM pg_stat_progress_create_index WHERE relid='public.ddl_items'::regclass" >/dev/null
    wait_failed_worker
    unblock_table
}
interrupt_build "$work/index.sql"
sql -c "DROP INDEX CONCURRENTLY public.$idx" >/dev/null
sql -c "CREATE INDEX CONCURRENTLY $idx ON public.ddl_items (value)" >/dev/null
action resume "$id" >"$work/resumed.json"
jq -e '.phase == "ready"' "$work/resumed.json" >/dev/null || fail 'matching committed index was not recovered'
finish "$id"
empty_plan "$work/index.sql"

# A reader delays the irreversible drop without blocking new writes.
preview "$work/base.sql" >"$work/drop-preview.json"
jq -e '.kind == "index" and .rollback_until == "start"' "$work/drop-preview.json" >/dev/null || fail 'drop preview omitted irreversible boundary'
block_table 'ACCESS SHARE'
start_bg start "$work/base.sql"
await_sql "SELECT count(*) FROM pg_stat_activity WHERE query ILIKE 'DROP INDEX CONCURRENTLY%' AND wait_event_type='Lock'" 1
sql -c 'INSERT INTO public.ddl_items VALUES (3,30,1)' >/dev/null
assert_sql 'SELECT count(*) FROM public.ddl_items WHERE id=3' 1
unblock_table
wait_worker
id=$(jq -er '.id' "$work/worker.out")
expect_fail action rollback "$id" --drained
finish "$id"
empty_plan "$work/base.sql"

sql -c 'INSERT INTO public.ddl_items VALUES (4,10,1)' >/dev/null
expect_fail start "$work/unique.sql"
id=$(status | jq -er 'select(.phase == "indexing") | .id')
idx=$(sql -c "SELECT state->'plan'->'indexes'->0->>'name' FROM _pgmold.migration")
assert_sql "SELECT count(*) FROM pg_index WHERE indexrelid=to_regclass('public.$idx') AND NOT indisvalid" 1
expect_fail action resume "$id"
sql -c "DROP INDEX CONCURRENTLY public.$idx" >/dev/null
sql -c 'UPDATE public.ddl_items SET value=40 WHERE id=4' >/dev/null
action resume "$id" >"$work/unique-resume.json"
finish "$id"
empty_plan "$work/unique.sql"
start "$work/base.sql" >"$work/drop-unique.json"
id=$(jq -er '.id' "$work/drop-unique.json")
finish "$id"

# NOT VALID tolerates existing violations but must reject new ones.
sql -c 'UPDATE public.ddl_items SET value=-1,parent_id=999 WHERE id=1' >/dev/null
expect_fail start "$work/constraints.sql"
id=$(status | jq -er 'select(.phase == "validating") | .id')
assert_sql "SELECT count(*) FROM pg_constraint WHERE conrelid='public.ddl_items'::regclass AND conname IN ('value_positive','item_parent') AND NOT convalidated" 2
sql -c 'INSERT INTO public.ddl_items VALUES (5,50,1)' >/dev/null
expect_fail sql -c 'INSERT INTO public.ddl_items VALUES (6,-1,1)'
expect_fail sql -c 'INSERT INTO public.ddl_items VALUES (6,60,999)'
expect_fail sql -c 'INSERT INTO public.ddl_items VALUES (-1,60,1)'
expect_fail action complete "$id" --drained
sql -c 'UPDATE public.ddl_items SET value=10,parent_id=1 WHERE id=1' >/dev/null
block_table 'SHARE UPDATE EXCLUSIVE'
start_bg action resume "$id"
await_sql "SELECT count(*) FROM pg_stat_activity WHERE query ILIKE '%VALIDATE CONSTRAINT%' AND wait_event_type='Lock'" 1
sql -c 'INSERT INTO public.ddl_items VALUES (7,70,1)' >/dev/null
expect_fail sql -c 'INSERT INTO public.ddl_items VALUES (8,-1,1)'
assert_sql 'SELECT count(*) FROM public.ddl_items WHERE id=7' 1
unblock_table
wait_worker
assert_sql "SELECT count(*) FROM pg_constraint WHERE conrelid='public.ddl_items'::regclass AND conname IN ('value_positive','item_parent') AND convalidated" 2
finish "$id"
empty_plan "$work/constraints.sql"

block_table 'SHARE UPDATE EXCLUSIVE'
expect_fail start "$work/not-null.sql" 200
unblock_table
assert_sql "SELECT count(*) FROM pg_constraint WHERE conrelid='public.ddl_items'::regclass AND conname IN ('existing_positive','value_positive','item_parent')" 3
preview "$work/not-null.sql" >"$work/not-null-preview.json"
jq -e '.kind == "constraint" and (.install | any(contains("NOT VALID"))) and (.validate | length > 0)' "$work/not-null-preview.json" >/dev/null || fail 'not-null preview lacks staged validation'
block_table 'SHARE UPDATE EXCLUSIVE' _pgmold.migration
start_bg start "$work/not-null.sql"
await_sql "SELECT count(*) FROM pg_locks WHERE relation='_pgmold.migration'::regclass AND mode='ShareUpdateExclusiveLock' AND NOT granted" 1
sql -c 'ALTER TABLE public.ddl_items RENAME TO ddl_items_original;
    CREATE TABLE public.ddl_items (LIKE public.ddl_items_original INCLUDING ALL)' >/dev/null
unblock_table
wait_failed_worker
grep -Fq 'unexpected catalog change' "$work/worker.out" "$work/worker.err" || fail 'start did not reject the replacement table'
assert_sql "SELECT count(*) FROM pg_constraint WHERE conrelid='public.ddl_items'::regclass AND conname LIKE 'pgmold_v_%'" 0
sql -c 'DROP TABLE public.ddl_items; ALTER TABLE public.ddl_items_original RENAME TO ddl_items' >/dev/null
block_table 'SHARE UPDATE EXCLUSIVE'
start_bg "$PGMOLD_BIN" online start --json -s "sql:$work/not-null.sql" --lock-timeout-ms 15000
write_during_maintenance
id=$(jq -er '.id' "$work/worker.out")
assert_sql "SELECT count(*) FROM pg_constraint WHERE conrelid='public.ddl_items'::regclass AND contype='c' AND convalidated" 3
block_table 'SHARE UPDATE EXCLUSIVE' _pgmold.migration
start_bg "$PGMOLD_BIN" online rollback --json --id "$id" --drained
await_sql "SELECT count(*) FROM pg_locks WHERE relation='_pgmold.migration'::regclass AND mode='ShareUpdateExclusiveLock' AND NOT granted" 1
assert_sql "SET statement_timeout='1000ms'; SELECT id FROM public.ddl_items WHERE id=1" 1
temporary_check=$(sql -c "SELECT quote_ident(conname) FROM pg_constraint WHERE conrelid='public.ddl_items'::regclass AND conname LIKE 'pgmold_v_%'")
sql -c "ALTER TABLE public.ddl_items RENAME TO ddl_items_original;
    CREATE TABLE public.ddl_items (value integer CONSTRAINT $temporary_check CHECK (value IS NOT NULL))" >/dev/null
unblock_table
wait_failed_worker
grep -Fq 'unexpected catalog change' "$work/worker.out" "$work/worker.err" || fail 'rollback did not reject the replacement table'
assert_sql "SELECT count(*) FROM pg_constraint WHERE conrelid='public.ddl_items'::regclass" 1
jq -e '.phase == "ready"' <<<"$(status)" >/dev/null
sql -c 'DROP TABLE public.ddl_items; ALTER TABLE public.ddl_items_original RENAME TO ddl_items' >/dev/null
action rollback "$id" --drained >"$work/rollback.json"
empty_plan "$work/constraints.sql"
start "$work/not-null.sql" >"$work/not-null-retry.json"
id=$(jq -er '.id' "$work/not-null-retry.json")
PGOPTIONS='-c client_min_messages=debug1' sql -c "BEGIN; ALTER TABLE public.ddl_items ALTER COLUMN value SET NOT NULL; ROLLBACK" 2>"$work/scan.log"
grep -Eqi 'proven.*not null|not null.*proven|constraints on column.*sufficient' "$work/scan.log" || { cat "$work/scan.log"; fail 'validated check did not prove NOT NULL'; }
block_table 'SHARE UPDATE EXCLUSIVE'
start_bg "$PGMOLD_BIN" online complete --json --id "$id" --drained
write_during_maintenance
action cleanup "$id" --drained >"$work/cleanup.json"
assert_sql "SELECT count(*) FROM pg_constraint WHERE conrelid='public.ddl_items'::regclass AND conname IN ('existing_positive','value_positive','item_parent')" 3
assert_sql "SELECT count(*) FROM pg_constraint WHERE conrelid='public.ddl_items'::regclass AND contype='c'" 2
assert_sql "SELECT attnotnull FROM pg_attribute WHERE attrelid='public.ddl_items'::regclass AND attname='value'" t
empty_plan "$work/not-null.sql"
# A failed concurrent drop must not authorize deleting a later, identical index.
cp "$work/not-null.sql" "$work/owned.sql"
echo 'CREATE INDEX ddl_parent_idx ON public.ddl_items (parent_id);' >>"$work/owned.sql"
start "$work/owned.sql" 300 >"$work/owned.json"
id=$(jq -er '.id' "$work/owned.json")
idx=$(sql -c "SELECT state->'plan'->'indexes'->0->>'name' FROM _pgmold.migration")
block_table 'ROW EXCLUSIVE'
expect_fail action rollback "$id" --drained
unblock_table
assert_sql "SELECT indisvalid FROM pg_index WHERE indexrelid='public.$idx'::regclass" f
sql -c "DROP INDEX public.$idx; CREATE INDEX $idx ON public.ddl_items (parent_id)"
expect_fail action rollback "$id" --drained
assert_sql "SELECT indisvalid FROM pg_index WHERE indexrelid='public.$idx'::regclass" t
sql -c "DROP INDEX public.$idx"
action rollback "$id" --drained >"$work/owned-rollback.json"
empty_plan "$work/not-null.sql"
sed 's/parent_id integer,/parent_id integer, required_value integer NOT NULL,/' "$work/not-null.sql" >"$work/required.sql"
expect_fail preview "$work/required.sql"
assert_sql "SELECT count(*) FROM pg_attribute WHERE attrelid='public.ddl_items'::regclass AND attname='required_value' AND NOT attisdropped" 0
sql -c 'ALTER TABLE public.ddl_items ADD COLUMN body tsvector'
sed 's/parent_id integer,/parent_id integer, body tsvector,/' "$work/not-null.sql" >"$work/search.sql"
echo 'CREATE INDEX ddl_body_idx ON public.ddl_items USING gist (body);' >>"$work/search.sql"
idx=$(preview "$work/search.sql" | jq -er '.indexes[0].name')
interrupt_build "$work/search.sql"
sql -c "DROP INDEX public.$idx; CREATE INDEX $idx ON public.ddl_items USING gist (body tsvector_ops(siglen=32))"
expect_fail action resume "$id"
jq -e '.error | contains("different definition")' "$work/failure.out" >/dev/null
expect_fail action rollback "$id" --drained
assert_sql "SELECT attoptions FROM pg_attribute WHERE attrelid='public.$idx'::regclass AND attnum=1" '{siglen=32}'
sql -c "DROP INDEX public.$idx"
action resume "$id" | jq -e '.phase == "ready"' >/dev/null
assert_sql "SELECT indisvalid FROM pg_index WHERE indexrelid='public.$idx'::regclass" t
action rollback "$id" --drained >/dev/null
sql -c 'ALTER TABLE public.ddl_items DROP COLUMN body'
empty_plan "$work/not-null.sql"
echo 'online DDL regression passed'
