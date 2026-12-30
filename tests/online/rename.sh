#!/usr/bin/env bash
# Run against a fresh, empty, disposable database with an administrator URL.
set -euo pipefail
: "${PGMOLD_DATABASE_URL:?set PGMOLD_DATABASE_URL}"
: "${PGMOLD_BIN:?set PGMOLD_BIN to the absolute pgmold executable path}"
case "$PGMOLD_BIN" in /*) ;; *) echo 'PGMOLD_BIN must be absolute' >&2; exit 1;; esac

work=$(mktemp -d)
sql() { psql "$PGMOLD_DATABASE_URL" -X -qAt -v ON_ERROR_STOP=1 "$@"; }
fail() { echo "FAIL: $*" >&2; exit 1; }
expect_fail() { if "$@" >"$work/error.out" 2>"$work/error.err"; then fail "unexpected success: $*"; fi; }
assert_sql() { local actual; actual=$(sql -c "$1"); [ "$actual" = "$2" ] || fail "expected [$2], got [$actual]: $1"; }
cleanup() {
    for role in "${writer1:-}" "${writer2:-}" "${limited:-}"; do
        [ -z "$role" ] || sql -c "DROP OWNED BY \"$role\"; DROP ROLE IF EXISTS \"$role\"" >/dev/null 2>&1 || :
    done
    rm -rf "$work"
}
trap cleanup EXIT

# Database OID makes role names unique across concurrent disposable databases.
suffix=$(sql -c 'SELECT oid FROM pg_database WHERE datname=current_database()')
writer1="rename_a_$suffix"
writer2="rename_b_$suffix"
limited="rename_l_$suffix"
assert_sql "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' AND c.relkind IN ('r','p','v','m','S','f')" 0
sql -c "CREATE ROLE \"$writer1\" NOLOGIN; CREATE ROLE \"$writer2\" NOLOGIN; CREATE ROLE \"$limited\" NOLOGIN; REVOKE CREATE ON SCHEMA public FROM PUBLIC" >/dev/null

cat >"$work/old.sql" <<SQL
CREATE TABLE public."Orders Old" (id integer PRIMARY KEY, tenant integer NOT NULL, "Entity ID" integer NOT NULL DEFAULT 7, secret text DEFAULT 'private');
CREATE INDEX orders_entity_idx ON public."Orders Old" ("Entity ID");
CREATE TABLE public.order_refs (id integer PRIMARY KEY, order_id integer REFERENCES public."Orders Old"(id));
CREATE VIEW public.order_report AS SELECT id, "Entity ID" AS legacy_id FROM public."Orders Old";
ALTER TABLE public."Orders Old" ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_access ON public."Orders Old" USING (tenant = current_setting('app.tenant')::integer AND "Entity ID" > 0) WITH CHECK (tenant = current_setting('app.tenant')::integer AND "Entity ID" > 0);
GRANT USAGE ON SCHEMA public TO "$writer1", "$writer2", "$limited";
GRANT SELECT, INSERT, UPDATE, DELETE ON public."Orders Old" TO "$writer1";
GRANT SELECT, INSERT, UPDATE, DELETE ON public."Orders Old" TO "$writer2";
GRANT SELECT (id, tenant, "Entity ID"), INSERT (id, tenant, "Entity ID"), UPDATE ("Entity ID") ON public."Orders Old" TO "$limited";
SQL
sed -e 's/Orders Old/Orders New/g' -e 's/Entity ID/Supplier ID/g' -e 's/"Supplier ID" > 0/"Supplier ID" >= 1/g' "$work/old.sql" >"$work/new.sql"
sql -f "$work/old.sql" >/dev/null
sql -c 'INSERT INTO public."Orders Old" (id, tenant, "Entity ID") VALUES (1, 1, 10), (2, 2, 20); INSERT INTO public.order_refs VALUES (1,1)' >/dev/null

forward=(--rename 'public."Orders Old":"Orders New"' --rename 'public."Orders Old"."Entity ID":"Supplier ID"')
reverse=(--rename 'public."Orders New":"Orders Old"' --rename 'public."Orders New"."Supplier ID":"Entity ID"')
roles=(--role "$writer1" --role "$writer2" --role "$limited")
preview() { "$PGMOLD_BIN" plan --zero-downtime --json -s "sql:$1" "${@:2}"; }
start() { "$PGMOLD_BIN" online start --json -s "sql:$1" "${@:2}"; }
action() { "$PGMOLD_BIN" online "$1" --json --id "$2" "${@:3}"; }
empty_plan() { "$PGMOLD_BIN" plan --json -s "sql:$1" >"$work/ordinary.json"; jq -e '.statements == []' "$work/ordinary.json" >/dev/null || fail 'ordinary plan is not empty'; }

before=$(sql -c "SELECT count(*) FROM pg_namespace WHERE nspname NOT LIKE 'pg_%' AND nspname <> 'information_schema'")
preview "$work/new.sql" "${forward[@]}" "${roles[@]}" >"$work/preview.json"
jq -e '.kind == "rename" and .batch == null and (.complete | length > 0)' "$work/preview.json" >/dev/null || fail 'incorrect rename preview'
assert_sql "SELECT count(*) FROM pg_namespace WHERE nspname NOT LIKE 'pg_%' AND nspname <> 'information_schema'" "$before"
expect_fail preview "$work/new.sql" "${roles[@]}"
expect_fail preview "$work/new.sql" --rename 'public."Orders Old":"Orders New"' --rename 'public."Orders Old"."missing":"Supplier ID"' "${roles[@]}"

start "$work/new.sql" "${forward[@]}" "${roles[@]}" >"$work/start.json"
id=$(jq -er '.id' "$work/start.json")
path=$(jq -er '.search_path' "$work/start.json")
"$PGMOLD_BIN" online status --json >"$work/status.json"
jq -e --arg id "$id" '.id == $id and .phase == "ready"' "$work/status.json" >/dev/null || fail 'rename not ready'
assert_sql "SELECT count(*) FROM pg_attribute WHERE attrelid='public.\"Orders Old\"'::regclass AND attname IN ('Entity ID','Supplier ID') AND NOT attisdropped" 1
assert_sql "SELECT count(*) FROM pg_trigger WHERE tgrelid='public.\"Orders Old\"'::regclass AND NOT tgisinternal" 0

assert_sql "SET ROLE \"$writer1\"; SET app.tenant='1'; INSERT INTO public.\"Orders Old\" (id,tenant) VALUES (3,1) RETURNING \"Entity ID\"" 7
assert_sql "SET ROLE \"$writer2\"; SET app.tenant='1'; SET search_path TO $path; SELECT \"Supplier ID\" FROM \"Orders New\" WHERE id=3" 7
assert_sql "SET ROLE \"$writer2\"; SET app.tenant='1'; SET search_path TO $path; UPDATE \"Orders New\" SET \"Supplier ID\"=31 WHERE id=3 RETURNING \"Supplier ID\"" 31
assert_sql "SET ROLE \"$writer1\"; SET app.tenant='1'; SELECT \"Entity ID\" FROM public.\"Orders Old\" WHERE id=3" 31
assert_sql "SET ROLE \"$writer2\"; SET app.tenant='1'; SET search_path TO $path; INSERT INTO \"Orders New\" (id,tenant,\"Supplier ID\") VALUES (4,1,40) RETURNING \"Supplier ID\"" 40
assert_sql "SET ROLE \"$writer1\"; SET app.tenant='1'; DELETE FROM public.\"Orders Old\" WHERE id=4 RETURNING \"Entity ID\"" 40
assert_sql "SET ROLE \"$writer2\"; SET app.tenant='1'; SET search_path TO $path; SELECT count(*) FROM \"Orders New\" WHERE id IN (2,4)" 0
assert_sql "SET ROLE \"$writer1\"; SET app.tenant='2'; SELECT \"Entity ID\" FROM public.\"Orders Old\" WHERE id=2" 20
expect_fail sql -c "SET ROLE \"$writer2\"; SET app.tenant='1'; SET search_path TO $path; INSERT INTO \"Orders New\" (id,tenant,\"Supplier ID\") VALUES (5,2,50)"
expect_fail sql -c "SET ROLE \"$writer2\"; SET app.tenant='1'; SET search_path TO $path; INSERT INTO \"Orders New\" (id,tenant,\"Supplier ID\") VALUES (5,1,NULL)"
assert_sql "SET ROLE \"$limited\"; SET app.tenant='1'; SET search_path TO $path; SELECT \"Supplier ID\" FROM \"Orders New\" WHERE id=3" 31
expect_fail sql -c "SET ROLE \"$limited\"; SET app.tenant='1'; SET search_path TO $path; SELECT secret FROM \"Orders New\""
expect_fail sql -c "SET ROLE \"$limited\"; SET app.tenant='1'; SET search_path TO $path; UPDATE \"Orders New\" SET secret='leak' WHERE id=3"
for role in "$writer1" "$writer2" "$limited"; do
    assert_sql "SELECT has_schema_privilege('$role', trim(split_part('$path', ',', 2))::regnamespace, 'CREATE')" f
    expect_fail sql -c "SET ROLE \"$role\"; SET search_path TO $path; CREATE TABLE forbidden_creation (id integer)"
    expect_fail sql -c "SET ROLE \"$role\"; UPDATE _pgmold.migration SET state='{}'::jsonb"
done

# A collision injected after start must roll back completion and its policy DDL.
sql -c 'CREATE TABLE public."Orders New" (id integer)' >/dev/null
expect_fail action complete "$id" --drained
assert_sql "SELECT count(*) FROM pg_attribute WHERE attrelid='public.\"Orders Old\"'::regclass AND attname='Entity ID' AND NOT attisdropped" 1
assert_sql "SELECT count(*) FROM pg_policies WHERE schemaname='public' AND tablename='Orders Old' AND policyname='tenant_access' AND qual LIKE '%> 0%'" 1
sql -c 'DROP TABLE public."Orders New"' >/dev/null
expect_fail action complete "$id"
action complete "$id" --drained >"$work/complete.json"
assert_sql 'SELECT "Supplier ID" FROM public."Orders New" WHERE id=3' 31
assert_sql 'SELECT legacy_id FROM public.order_report WHERE id=3' 31
assert_sql "SELECT count(*) FROM pg_constraint WHERE conrelid='public.order_refs'::regclass AND confrelid='public.\"Orders New\"'::regclass" 1
assert_sql "SELECT count(*) FROM pg_indexes WHERE schemaname='public' AND tablename='Orders New' AND indexname='orders_entity_idx'" 1
assert_sql "SELECT has_table_privilege('$writer1', 'public.\"Orders New\"', 'UPDATE')" t
assert_sql "SET ROLE \"$writer2\"; SET app.tenant='1'; SET search_path TO $path; UPDATE \"Orders New\" SET \"Supplier ID\"=32 WHERE id=3 RETURNING \"Supplier ID\"" 32
action cleanup "$id" --drained >"$work/cleanup.json"
assert_sql "SELECT count(*) FROM pg_namespace WHERE nspname=trim(both '\"' from trim(split_part('$path', ',', 2)))" 0
empty_plan "$work/new.sql"

start "$work/old.sql" "${reverse[@]}" "${roles[@]}" >"$work/reverse.json"
id=$(jq -er '.id' "$work/reverse.json")
path=$(jq -er '.search_path' "$work/reverse.json")
assert_sql "SET ROLE \"$writer1\"; SET app.tenant='1'; UPDATE public.\"Orders New\" SET \"Supplier ID\"=33 WHERE id=3 RETURNING \"Supplier ID\"" 33
assert_sql "SET ROLE \"$writer2\"; SET app.tenant='1'; SET search_path TO $path; UPDATE \"Orders Old\" SET \"Entity ID\"=34 WHERE id=3 RETURNING \"Entity ID\"" 34
expect_fail action rollback "$id"
action rollback "$id" --drained >"$work/rollback.json"
assert_sql "SELECT count(*) FROM pg_namespace WHERE nspname=trim(both '\"' from trim(split_part('$path', ',', 2)))" 0
assert_sql 'SELECT "Supplier ID" FROM public."Orders New" WHERE id=3' 34
assert_sql "SELECT to_regclass('public.\"Orders Old\"') IS NULL" t
empty_plan "$work/new.sql"

sql -c 'CREATE FUNCTION public.rename_unsafe() RETURNS integer LANGUAGE sql AS $$ SELECT "Supplier ID" FROM public."Orders New" LIMIT 1 $$' >/dev/null
before=$(sql -c "SELECT count(*) FROM pg_namespace WHERE nspname LIKE 'pgmold_v_%'")
expect_fail start "$work/old.sql" "${reverse[@]}" "${roles[@]}"
grep -qi 'rename_unsafe' "$work/error.err" || fail 'unsafe function was not identified'
assert_sql "SELECT count(*) FROM pg_namespace WHERE nspname LIKE 'pgmold_v_%'" "$before"
sql -c 'DROP FUNCTION public.rename_unsafe()' >/dev/null
echo 'online rename regression passed'
