#!/usr/bin/env bash
# Run against a fresh, empty, disposable database with an administrator URL.
set -euo pipefail
: "${PGMOLD_DATABASE_URL:?set PGMOLD_DATABASE_URL}"
: "${PGMOLD_BIN:?set PGMOLD_BIN to the absolute pgmold executable path}"
case "$PGMOLD_BIN" in /*) ;; *) echo 'PGMOLD_BIN must be absolute' >&2; exit 1;; esac

work=$(mktemp -d)
blocker_pid= old_pid= new_pid=
sql() { psql "$PGMOLD_DATABASE_URL" -X -qAt -v ON_ERROR_STOP=1 "$@"; }
fail() { echo "FAIL: $*" >&2; exit 1; }
assert_sql() { local actual; actual=$(sql -c "$1"); [ "$actual" = "$2" ] || fail "expected [$2], got [$actual]: $1"; }
expect_fail() { if "$@" >"$work/error.out" 2>"$work/error.err"; then fail "unexpected success: $*"; fi; }
await_sql() {
    local query=$1 expected=$2 actual= i
    for ((i=0; i<200; i++)); do
        actual=$(sql -c "$query")
        [ "$actual" = "$expected" ] && return
        sleep 0.05
    done
    fail "timed out waiting for [$expected], got [$actual]: $query"
}
cleanup() {
    for pid in "$old_pid" "$new_pid" "$blocker_pid"; do
        [ -z "$pid" ] || kill "$pid" 2>/dev/null || :
    done
    for role in "${old_role:-}" "${new_role:-}"; do
        [ -z "$role" ] || sql -c "DROP OWNED BY \"$role\"; DROP ROLE IF EXISTS \"$role\"" >/dev/null 2>&1 || :
    done
    rm -rf "$work"
}
trap cleanup EXIT

suffix=$(sql -c 'SELECT oid FROM pg_database WHERE datname=current_database()')
old_role="rollout_old_$suffix"
new_role="rollout_new_$suffix"
assert_sql "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' AND c.relkind IN ('r','p','v','m','S','f')" 0
sql -c "CREATE ROLE \"$old_role\" NOLOGIN; CREATE ROLE \"$new_role\" NOLOGIN" >/dev/null
cat >"$work/old.sql" <<SQL
CREATE TABLE public.rollout_orders (id integer PRIMARY KEY, tenant integer NOT NULL, entity_id integer NOT NULL);
ALTER TABLE public.rollout_orders ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_access ON public.rollout_orders USING (tenant = current_setting('app.tenant')::integer) WITH CHECK (tenant = current_setting('app.tenant')::integer);
GRANT USAGE ON SCHEMA public TO "$old_role", "$new_role";
GRANT SELECT, INSERT, UPDATE, DELETE ON public.rollout_orders TO "$old_role";
GRANT SELECT, INSERT, UPDATE, DELETE ON public.rollout_orders TO "$new_role";
SQL
sed 's/entity_id/supplier_id/g' "$work/old.sql" >"$work/new.sql"
sql -f "$work/old.sql" >/dev/null
sql -c 'INSERT INTO public.rollout_orders VALUES (1,1,10), (2,2,20)' >/dev/null
start() { "$PGMOLD_BIN" online start --json -s "sql:$work/new.sql" --rename public.rollout_orders.entity_id:supplier_id --role "$old_role" --role "$new_role"; }
action() { "$PGMOLD_BIN" online "$1" --json --id "$2" --drained; }
empty_plan() { "$PGMOLD_BIN" plan --json -s "sql:$1" >"$work/plan.json"; jq -e '.statements == []' "$work/plan.json" >/dev/null || fail 'ordinary plan is not empty'; }
physical_shape() {
    assert_sql "SELECT string_agg(attname, ',' ORDER BY attnum) FROM pg_attribute WHERE attrelid='public.rollout_orders'::regclass AND attnum > 0 AND NOT attisdropped" "$1"
    assert_sql "SELECT count(*) FROM pg_trigger WHERE tgrelid='public.rollout_orders'::regclass AND NOT tgisinternal" 0
}

# Observing the advisory and row locks proves the two writers overlap on the same row.
overlap() {
    local first=$1 second=$2 expected_first=$3 expected_second=$4
    PGAPPNAME="rollout_barrier_$suffix" sql -c 'SELECT pg_advisory_lock(64007); SELECT pg_sleep(120)' >"$work/barrier.out" 2>"$work/barrier.err" &
    blocker_pid=$!
    await_sql "SELECT count(*) FROM pg_stat_activity WHERE application_name='rollout_barrier_$suffix' AND wait_event='PgSleep'" 1
    PGAPPNAME="rollout_first_$suffix" sql -c "BEGIN; $first; SELECT pg_advisory_xact_lock(64007); COMMIT" >"$work/first.out" 2>"$work/first.err" &
    old_pid=$!
    await_sql "SELECT count(*) FROM pg_stat_activity WHERE application_name='rollout_first_$suffix' AND wait_event='advisory'" 1
    PGAPPNAME="rollout_second_$suffix" sql -c "BEGIN; $second; COMMIT" >"$work/second.out" 2>"$work/second.err" &
    new_pid=$!
    await_sql "SELECT count(*) FROM pg_stat_activity second JOIN pg_stat_activity first ON first.pid = ANY(pg_blocking_pids(second.pid)) WHERE first.application_name='rollout_first_$suffix' AND second.application_name='rollout_second_$suffix' AND second.wait_event_type='Lock'" 1
    sql -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name='rollout_barrier_$suffix'" >/dev/null
    wait "$blocker_pid" 2>/dev/null || :; blocker_pid=
    wait "$old_pid" || { cat "$work/first.err" >&2; fail 'first client failed'; }; old_pid=
    wait "$new_pid" || { cat "$work/second.err" >&2; fail 'second client failed'; }; new_pid=
    [ "$(head -n 1 "$work/first.out")" = "$expected_first" ] || fail 'first acknowledged value differs'
    [ "$(head -n 1 "$work/second.out")" = "$expected_second" ] || fail 'second acknowledged value differs'
}

start >"$work/start.json"
id=$(jq -er '.id' "$work/start.json")
path=$(jq -er '.search_path' "$work/start.json")
physical_shape 'id,tenant,entity_id'
overlap "SET ROLE \"$old_role\"; SET app.tenant='1'; UPDATE public.rollout_orders SET entity_id=entity_id+1 WHERE id=1 RETURNING entity_id" "SET ROLE \"$new_role\"; SET app.tenant='1'; SET search_path TO $path; UPDATE rollout_orders SET supplier_id=supplier_id+10 WHERE id=1 RETURNING supplier_id" 11 21
assert_sql "SET ROLE \"$old_role\"; SET app.tenant='1'; SELECT entity_id FROM public.rollout_orders WHERE id=1" 21
assert_sql "SET ROLE \"$new_role\"; SET app.tenant='1'; SET search_path TO $path; SELECT supplier_id FROM rollout_orders WHERE id=1" 21
assert_sql "SET ROLE \"$old_role\"; SET app.tenant='1'; SELECT count(*) FROM public.rollout_orders WHERE id=2" 0
assert_sql "SET ROLE \"$new_role\"; SET app.tenant='1'; SET search_path TO $path; SELECT count(*) FROM rollout_orders WHERE id=2" 0
assert_sql "SET ROLE \"$old_role\"; SET app.tenant='1'; UPDATE public.rollout_orders SET entity_id=99 WHERE id=2 RETURNING entity_id" ''
assert_sql "SET ROLE \"$new_role\"; SET app.tenant='1'; SET search_path TO $path; DELETE FROM rollout_orders WHERE id=2 RETURNING supplier_id" ''
expect_fail sql -c "SET ROLE \"$old_role\"; SET app.tenant='1'; INSERT INTO public.rollout_orders VALUES (3,2,30)"
expect_fail sql -c "SET ROLE \"$new_role\"; SET app.tenant='1'; SET search_path TO $path; INSERT INTO rollout_orders VALUES (3,2,30)"
action rollback "$id" >/dev/null
assert_sql 'SELECT string_agg(entity_id::text, $$,$$ ORDER BY id) FROM public.rollout_orders' '21,20'
physical_shape 'id,tenant,entity_id'
empty_plan "$work/old.sql"

start >"$work/second.json"
second=$(jq -er '.id' "$work/second.json")
[ "$second" != "$id" ] || fail 'second migration reused the first ID'
path=$(jq -er '.search_path' "$work/second.json")
physical_shape 'id,tenant,entity_id'
overlap "SET ROLE \"$new_role\"; SET app.tenant='1'; SET search_path TO $path; UPDATE rollout_orders SET supplier_id=supplier_id+100 WHERE id=1 RETURNING supplier_id" "SET ROLE \"$old_role\"; SET app.tenant='1'; UPDATE public.rollout_orders SET entity_id=entity_id+1000 WHERE id=1 RETURNING entity_id" 121 1121
assert_sql "SET ROLE \"$old_role\"; SET app.tenant='1'; SELECT entity_id FROM public.rollout_orders WHERE id=1" 1121
assert_sql "SET ROLE \"$new_role\"; SET app.tenant='1'; SET search_path TO $path; SELECT supplier_id FROM rollout_orders WHERE id=1" 1121
action complete "$second" >/dev/null
physical_shape 'id,tenant,supplier_id'
assert_sql "SET ROLE \"$new_role\"; SET app.tenant='1'; SET search_path TO $path; SELECT supplier_id FROM rollout_orders WHERE id=1" 1121
action cleanup "$second" >/dev/null
assert_sql "SET ROLE \"$new_role\"; SET app.tenant='1'; SELECT supplier_id FROM public.rollout_orders WHERE id=1" 1121
assert_sql 'SELECT string_agg(supplier_id::text, $$,$$ ORDER BY id) FROM public.rollout_orders' '1121,20'
physical_shape 'id,tenant,supplier_id'
empty_plan "$work/new.sql"
echo 'online concurrent rollout regression passed'
