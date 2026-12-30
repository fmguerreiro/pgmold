#!/usr/bin/env bash
# Run against a fresh, empty, disposable database with an administrator URL.
set -euo pipefail
: "${PGMOLD_DATABASE_URL:?set PGMOLD_DATABASE_URL}"
: "${PGMOLD_BIN:?set PGMOLD_BIN to the absolute pgmold executable path}"
case "$PGMOLD_BIN" in /*) ;; *) echo 'PGMOLD_BIN must be absolute' >&2; exit 1;; esac
work=$(mktemp -d)
worker_pid=
blocker_pid=
role=
denied=
cleanup() {
    [ -z "$worker_pid" ] || { kill "$worker_pid" 2>/dev/null || :; wait "$worker_pid" 2>/dev/null || :; }
    [ -z "$blocker_pid" ] || { kill "$blocker_pid" 2>/dev/null || :; wait "$blocker_pid" 2>/dev/null || :; }
    if [ -n "$role" ]; then
        psql "$PGMOLD_DATABASE_URL" -X -qAt -c "DROP OWNED BY \"$role\"; DROP ROLE \"$role\"" >/dev/null 2>&1 || :
        psql "$PGMOLD_DATABASE_URL" -X -qAt -c "DROP OWNED BY \"$denied\"; DROP ROLE \"$denied\"" >/dev/null 2>&1 || :
    fi
    rm -rf "$work"
}
trap cleanup EXIT
sql() { psql "$PGMOLD_DATABASE_URL" -X -qAt -v ON_ERROR_STOP=1 "$@"; }
fail() { echo "FAIL: $*" >&2; exit 1; }
expect_fail() { if "$@" >"$work/failure.out" 2>"$work/failure.err"; then fail "unexpected success: $*"; fi; }
assert_sql() { local got; got=$(sql -c "$1"); [ "$got" = "$2" ] || fail "SQL: $1; expected $2, got $got"; }
status() { "$PGMOLD_BIN" online status --json; }
action() { "$PGMOLD_BIN" online "$1" --json --id "$2" "${@:3}"; }
plan_empty() { "$PGMOLD_BIN" plan --json -s "sql:$1" >"$work/plan.json"; jq -e '.statements == []' "$work/plan.json" >/dev/null || fail 'ordinary plan is not empty'; }
conversion() { "$PGMOLD_BIN" online start --json -s "sql:$work/uuid.sql" --role "$role" --forward '$value::uuid' --reverse-expression '$value::text' --batch-size 1 --batch-delay-ms "${1:-0}"; }
wait_progress() {
    local i
    for ((i=0; i<200; i++)); do
        if status >"$work/status.json" 2>/dev/null && jq -e '.phase == "copying" and .rows >= 1' "$work/status.json" >/dev/null; then return; fi
        sleep 0.1
    done
    fail 'no committed copying progress observed'
}
await_sql() {
    local query=$1 i
    for ((i=0; i<200; i++)); do
        [ "$(sql -c "$query")" = 1 ] && return
        sleep 0.1
    done
    fail "timed out waiting for: $query"
}

assert_sql "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' AND c.relkind IN ('r','p','v','m','S','f')" 0
suffix=$(sql -c "SELECT substr(md5(current_database()),1,12)")
role="pgmold_copy_$suffix"
denied="pgmold_denied_$suffix"
sql -c "CREATE ROLE \"$role\"; CREATE ROLE \"$denied\"" >/dev/null
cat >"$work/text.sql" <<'SQL'
CREATE TABLE public.copy_items (id integer PRIMARY KEY, value text);
SQL
cat >"$work/uuid.sql" <<'SQL'
CREATE TABLE public.copy_items (id integer PRIMARY KEY, value uuid);
SQL
cat >"$work/required.sql" <<'SQL'
CREATE TABLE public.copy_items (id integer PRIMARY KEY, value uuid, label text NOT NULL DEFAULT 'default');
SQL
for file in text uuid required; do
    echo "GRANT SELECT, INSERT, UPDATE, DELETE ON public.copy_items TO \"$role\";" >>"$work/$file.sql"
done
sql -f "$work/text.sql"
sql -c "INSERT INTO public.copy_items VALUES (1,'00000000-0000-0000-0000-000000000001'),(10,NULL),(100,'00000000-0000-0000-0000-000000000100')" >/dev/null

expect_fail "$PGMOLD_BIN" online start --json -s "sql:$work/uuid.sql" --role "$role"
expect_fail "$PGMOLD_BIN" online start --json -s "sql:$work/uuid.sql" --role "$role" --forward 'missing::uuid' --reverse-expression '$value::text'
assert_sql "SELECT count(*) FROM pg_trigger WHERE tgrelid='public.copy_items'::regclass AND NOT tgisinternal" 0
"$PGMOLD_BIN" plan --zero-downtime --json -s "sql:$work/uuid.sql" --role "$role" --forward '$value::uuid' --reverse-expression '$value::text' >"$work/preview.json"
grep -Fq '$value::uuid' "$work/preview.json" || fail 'preview omits forward rule'
grep -Fq '$value::text' "$work/preview.json" || fail 'preview omits reverse rule'
"$PGMOLD_BIN" plan --zero-downtime -s "sql:$work/uuid.sql" --role "$role" --forward '$value::uuid' --reverse-expression '$value::text' >"$work/preview.txt"
grep -Fq '$value::uuid' "$work/preview.txt" || fail 'text preview omits forward rule'
grep -Fq '$value::text' "$work/preview.txt" || fail 'text preview omits reverse rule'

# NULL is a copied value, not evidence of an unfinished row.
"$PGMOLD_BIN" online start --json -s "sql:$work/uuid.sql" --role "$role" --forward '$value::uuid' --reverse-expression '$value::text' --batch-size 1 --batch-delay-ms 500 --lock-timeout-ms 3000 >"$work/start.json" 2>"$work/start.err" &
worker_pid=$!
wait_progress
id=$(jq -er '.id' "$work/status.json")
PGAPPNAME=pgmold_copy_blocker psql "$PGMOLD_DATABASE_URL" -X -qAt -v ON_ERROR_STOP=1 \
    -c 'BEGIN; SELECT id FROM public.copy_items WHERE id=10 FOR UPDATE; SELECT pg_sleep(120)' \
    >"$work/blocker.out" 2>"$work/blocker.err" &
blocker_pid=$!
await_sql "SELECT count(*) FROM pg_stat_activity WHERE application_name='pgmold_copy_blocker' AND wait_event='PgSleep'"
await_sql "SELECT count(DISTINCT waiting.pid) FROM pg_locks waiting JOIN pg_locks held ON held.locktype=waiting.locktype AND held.transactionid=waiting.transactionid AND held.granted JOIN pg_stat_activity blocker ON blocker.pid=held.pid WHERE NOT waiting.granted AND blocker.application_name='pgmold_copy_blocker'"
sql -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE wait_event='transactionid' AND datname=current_database()" >/dev/null
kill -9 "$worker_pid" 2>/dev/null || :
wait "$worker_pid" 2>/dev/null || :
worker_pid=
sql -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name='pgmold_copy_blocker'" >/dev/null
wait "$blocker_pid" 2>/dev/null || :
blocker_pid=
assert_sql "SELECT count(*) FROM pg_trigger WHERE tgrelid='public.copy_items'::regclass AND NOT tgisinternal" 1
sql -c "UPDATE public.copy_items SET value='00000000-0000-0000-0000-000000000011' WHERE id=1; INSERT INTO public.copy_items VALUES (50,'00000000-0000-0000-0000-000000000050'); DELETE FROM public.copy_items WHERE id=100" >/dev/null
expect_fail "$PGMOLD_BIN" online start --json -s "sql:$work/uuid.sql" --role "$role" --forward '$value::integer' --reverse-expression '$value::text' --batch-size 1 --batch-delay-ms 500 --lock-timeout-ms 3000
action resume "$id" >"$work/resume.json"
jq -e '.phase == "ready" and (.search_path | type == "string")' "$work/resume.json" >/dev/null || fail 'resume did not reach ready'
path=$(jq -er '.search_path' "$work/resume.json")
assert_sql "SET search_path TO $path; SELECT string_agg(id::text || ':' || coalesce(value::text,'NULL'), ',' ORDER BY id) FROM copy_items" '1:00000000-0000-0000-0000-000000000011,10:NULL,50:00000000-0000-0000-0000-000000000050'

sql -c "SET ROLE \"$role\"; SET search_path TO $path; UPDATE copy_items SET value='00000000-0000-0000-0000-000000000012' WHERE id=1; INSERT INTO copy_items VALUES (60,NULL); UPDATE copy_items SET value='00000000-0000-0000-0000-000000000060' WHERE id=60" >/dev/null
assert_sql "SELECT value FROM public.copy_items WHERE id=1" '00000000-0000-0000-0000-000000000012'
sql -c "SET ROLE \"$role\"; UPDATE public.copy_items SET value=NULL WHERE id=1" -c "BEGIN; UPDATE public.copy_items SET value='00000000-0000-0000-0000-000000000099' WHERE id=1; ROLLBACK" >/dev/null
assert_sql "SET search_path TO $path; SELECT value IS NULL FROM copy_items WHERE id=1" t
expect_fail sql -c "SET ROLE \"$denied\"; SET search_path TO $path; SELECT * FROM copy_items"
expect_fail sql -c "SET ROLE \"$denied\"; UPDATE public.copy_items SET value=NULL"
expect_fail sql -c "UPDATE public.copy_items SET value='not-a-uuid' WHERE id=1"
expect_fail sql -c "UPDATE public.copy_items SET value='AAAAAAAA-AAAA-AAAA-AAAA-AAAAAAAAAAAA' WHERE id=1"
shadow=$(sql -c "SELECT attname FROM pg_attribute WHERE attrelid='public.copy_items'::regclass AND attname LIKE 'pgmold\\_%\\_value' ESCAPE '\\' AND NOT attisdropped")
[ -n "$shadow" ] || fail 'conversion shadow column missing'
expect_fail sql -c "UPDATE public.copy_items SET value='00000000-0000-0000-0000-000000000001', \"$shadow\"='00000000-0000-0000-0000-000000000002' WHERE id=1"
assert_sql "SELECT value IS NULL FROM public.copy_items WHERE id=1" t
PGAPPNAME=pgmold_copy_blocker psql "$PGMOLD_DATABASE_URL" -X -qAt -v ON_ERROR_STOP=1 \
    -c "BEGIN; SET ROLE \"$role\"; UPDATE public.copy_items SET value='00000000-0000-0000-0000-000000000015' WHERE id=1; SELECT pg_sleep(120)" >/dev/null 2>&1 &
blocker_pid=$!
await_sql "SELECT count(*) FROM pg_stat_activity WHERE application_name='pgmold_copy_blocker' AND wait_event='PgSleep'"
sql -c "SET ROLE \"$role\"; SET search_path TO $path; UPDATE copy_items SET value='00000000-0000-0000-0000-000000000016' WHERE id=1" &
worker_pid=$!
await_sql "SELECT count(*) FROM pg_stat_activity WHERE wait_event='transactionid' AND datname=current_database()"
sql -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name='pgmold_copy_blocker'" >/dev/null
wait "$blocker_pid" 2>/dev/null || :
blocker_pid=
wait "$worker_pid"
worker_pid=
assert_sql "SELECT value FROM public.copy_items WHERE id=1" '00000000-0000-0000-0000-000000000016'
rollback_blocker="datname=current_database() AND application_name='${role}_rollback_blocker' AND wait_event='PgSleep'"
PGAPPNAME="${role}_rollback_blocker" psql "$PGMOLD_DATABASE_URL" -X -qAt -v ON_ERROR_STOP=1 \
    -c 'BEGIN; SELECT id FROM public.copy_items WHERE id=60; SELECT pg_sleep(120)' \
    >"$work/blocker.out" 2>"$work/blocker.err" &
blocker_pid=$!
await_sql "SELECT count(*) FROM pg_stat_activity WHERE $rollback_blocker"
blocker_backend=$(sql -c "SELECT pid FROM pg_stat_activity WHERE $rollback_blocker")
assert_sql "SET ROLE \"$role\"; SET search_path TO $path; UPDATE copy_items SET value='00000000-0000-0000-0000-000000000061' WHERE id=60 RETURNING pg_typeof(value)::text" uuid
PGAPPNAME=pgmold_copy_rollback action rollback "$id" --drained >"$work/rollback.json" 2>"$work/rollback.err" &
worker_pid=$!
await_sql "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING(pid) WHERE a.datname=current_database() AND a.application_name='pgmold_copy_rollback' AND l.relation='public.copy_items'::regclass AND l.mode='AccessExclusiveLock' AND NOT l.granted"
sql -c "SELECT pg_terminate_backend($blocker_backend)" >/dev/null
wait "$blocker_pid" 2>/dev/null || :
blocker_pid=
wait "$worker_pid" || { cat "$work/rollback.err" >&2; fail 'copy rollback failed'; }
worker_pid=
assert_sql "SELECT value FROM public.copy_items WHERE id=60" '00000000-0000-0000-0000-000000000061'
plan_empty "$work/text.sql"

# Bad existing data stops a batch without exposing its contents or a view.
sql -c "INSERT INTO public.copy_items VALUES (200,'private-invalid-value')" >/dev/null
expect_fail conversion
if grep -q 'private-invalid-value' "$work/failure.err" "$work/failure.out"; then fail 'error exposed row contents'; fi
status >"$work/failed-status.json"
id=$(jq -er '.id' "$work/failed-status.json")
jq -e '.phase != "ready"' "$work/failed-status.json" >/dev/null || fail 'invalid copy was exposed'
sql -c "UPDATE public.copy_items SET value='00000000-0000-0000-0000-000000000200' WHERE id=200" >/dev/null
sql -c "ALTER DEFAULT PRIVILEGES GRANT CREATE ON SCHEMAS TO \"$role\""
expect_fail action resume "$id"
grep -q 'unsafe default privileges' "$work/failure.err" || fail 'inherited CREATE was not rejected'
assert_sql "SELECT count(*) FROM pg_namespace WHERE nspname LIKE 'pgmold_v_%'" 0
sql -c "ALTER DEFAULT PRIVILEGES REVOKE CREATE ON SCHEMAS FROM \"$role\"; ALTER DEFAULT PRIVILEGES GRANT CREATE ON SCHEMAS TO PUBLIC"
action resume "$id" >"$work/repaired.json"
jq -e '.phase == "ready"' "$work/repaired.json" >/dev/null || fail 'repaired copy did not resume'
assert_sql "SELECT has_schema_privilege('$role',oid,'CREATE') FROM pg_namespace WHERE nspname LIKE 'pgmold_v_%'" f
sql -c 'ALTER DEFAULT PRIVILEGES REVOKE CREATE ON SCHEMAS FROM PUBLIC'
action complete "$id" --drained >"$work/complete.json"
action cleanup "$id" --drained >"$work/cleanup.json"
assert_sql "SELECT value::text FROM public.copy_items WHERE id=200" '00000000-0000-0000-0000-000000000200'
plan_empty "$work/uuid.sql"

expect_fail "$PGMOLD_BIN" online start --json -s "sql:$work/required.sql" --role "$role"
population='legacy$pgmold$'
"$PGMOLD_BIN" online start --json -s "sql:$work/required.sql" --role "$role" --populate "'$population'::text" --batch-size 1 >"$work/required-start.json"
id=$(jq -er '.id' "$work/required-start.json")
path=$(jq -er '.search_path' "$work/required-start.json")
sql -c "SET ROLE \"$role\"; INSERT INTO public.copy_items (id,value) VALUES (300,NULL); SET search_path TO $path; INSERT INTO copy_items (id,value,label) VALUES (301,NULL,'new')" >/dev/null
assert_sql "SELECT string_agg(label, ',' ORDER BY id) FROM public.copy_items WHERE id IN (300,301)" 'default,new'
expect_fail action rollback "$id" --drained
action complete "$id" --drained >"$work/required-complete.json"
action cleanup "$id" --drained >"$work/required-cleanup.json"
assert_sql "SELECT count(*) FROM public.copy_items WHERE label IS NULL" 0
assert_sql "SELECT label FROM public.copy_items WHERE id = 1" "$population"
plan_empty "$work/required.sql"
echo 'online copy regression passed'
