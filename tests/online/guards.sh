#!/usr/bin/env bash
# Run against a fresh, empty, disposable PostgreSQL 15+ database as an administrator.
set -euo pipefail
: "${PGMOLD_DATABASE_URL:?set PGMOLD_DATABASE_URL}"
: "${PGMOLD_BIN:?set PGMOLD_BIN to the absolute pgmold executable path}"
case "$PGMOLD_BIN" in /*) ;; *) echo 'PGMOLD_BIN must be absolute' >&2; exit 1;; esac
work=$(mktemp -d)
sql() { psql "$PGMOLD_DATABASE_URL" -X -qAt -v ON_ERROR_STOP=1 "$@"; }
fail() { echo "FAIL: $*" >&2; exit 1; }
assert_sql() { local got; got=$(sql -c "$1"); [ "$got" = "$2" ] || fail "expected [$2], got [$got]: $1"; }
expect_fail() { if "$@" >"$work/error.out" 2>"$work/error.err"; then fail "unexpected success: $*"; fi; }
reason() { grep -Eqi "$1" "$work/error.err" "$work/error.out" || { cat "$work/error.err" "$work/error.out" >&2; fail "missing diagnostic: $1"; }; }
cleanup() {
    [ -z "${fault_installed:-}" ] || sql -c 'DROP EVENT TRIGGER IF EXISTS guard_fail_policy; DROP SCHEMA IF EXISTS guard_fault CASCADE' >/dev/null 2>&1 || :
    [ -z "${public_defaults_installed:-}" ] || sql -c 'ALTER DEFAULT PRIVILEGES REVOKE ALL ON SCHEMAS FROM PUBLIC; ALTER DEFAULT PRIVILEGES REVOKE ALL ON TABLES FROM PUBLIC' >/dev/null 2>&1 || :
    [ -z "${role:-}" ] || sql -c "ALTER DEFAULT PRIVILEGES REVOKE ALL ON SCHEMAS FROM \"$role\"; ALTER DEFAULT PRIVILEGES REVOKE ALL ON TABLES FROM \"$role\"; DROP OWNED BY \"$role\"; DROP ROLE IF EXISTS \"$role\"" >/dev/null 2>&1 || :
    [ -z "${reader:-}" ] || sql -c "DROP OWNED BY \"$reader\"; DROP ROLE IF EXISTS \"$reader\"" >/dev/null 2>&1 || :
    rm -rf "$work"
}
trap cleanup EXIT
start() { "$PGMOLD_BIN" online start --json -s "sql:$1" "${@:2}"; }
preview() { "$PGMOLD_BIN" plan --zero-downtime --json -s "sql:$1" "${@:2}"; }
action() { "$PGMOLD_BIN" online "$1" --json --id "$2" "${@:3}"; }
# Object counts alone would miss a replacement during a rejected start.
snapshot() {
    sql -c "SELECT COALESCE(string_agg(x, E'\\n' ORDER BY x), '') FROM (
      SELECT 'schema:'||oid||':'||nspname AS x FROM pg_namespace WHERE nspname IN ('public','_pgmold') OR nspname LIKE 'pgmold_v_%'
      UNION ALL SELECT 'relation:'||c.oid||':'||n.nspname||':'||c.relname||':'||c.relkind::text FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname IN ('public','_pgmold') OR n.nspname LIKE 'pgmold_v_%'
      UNION ALL SELECT 'column:'||a.attrelid||':'||a.attnum||':'||a.attname||':'||a.atttypid||':'||a.attnotnull FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname IN ('public','_pgmold') AND a.attnum>0 AND NOT a.attisdropped
      UNION ALL SELECT 'constraint:'||oid||':'||conname||':'||pg_get_constraintdef(oid) FROM pg_constraint WHERE connamespace IN (SELECT oid FROM pg_namespace WHERE nspname IN ('public','_pgmold'))
      UNION ALL SELECT 'trigger:'||t.oid||':'||t.tgname FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname IN ('public','_pgmold') AND NOT t.tgisinternal
      UNION ALL SELECT 'policy:'||oid||':'||polname||':'||COALESCE(pg_get_expr(polqual,polrelid),'')||':'||COALESCE(pg_get_expr(polwithcheck,polrelid),'') FROM pg_policy WHERE polrelid IN (SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public')
    ) objects"
}
assert_rejected() {
    local diagnostic=$1 target=$2 before; shift 2
    before=$(snapshot)
    expect_fail preview "$target" "$@"; reason "$diagnostic"
    [ "$(snapshot)" = "$before" ] || fail 'preview changed the catalog'
    expect_fail start "$target" "$@"; reason "$diagnostic"
    [ "$(snapshot)" = "$before" ] || fail 'rejected start changed the catalog'
}
reset_tables() { sql -c 'DROP TABLE IF EXISTS public.guard_items CASCADE; DROP TABLE IF EXISTS public.guard_other CASCADE' >/dev/null; }
assert_sql "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' AND c.relkind IN ('r','p','v','m','S','f')" 0
assert_sql "SELECT to_regnamespace('_pgmold') IS NULL" t
assert_sql "SELECT count(*) FROM pg_default_acl WHERE defaclrole=current_user::regrole AND defaclnamespace=0 AND defaclobjtype IN ('n','r')" 0
suffix=$(sql -c 'SELECT oid FROM pg_database WHERE datname=current_database()')
role="guard_app_$suffix"
sql -c "CREATE ROLE \"$role\" NOLOGIN; REVOKE CREATE ON SCHEMA public FROM PUBLIC" >/dev/null
cat >"$work/base.sql" <<SQL
CREATE TABLE public.guard_items (id integer PRIMARY KEY, old_value text);
GRANT SELECT, INSERT, UPDATE, DELETE ON public.guard_items TO "$role";
SQL
cat >"$work/rename.sql" <<SQL
CREATE TABLE public.guard_items (id integer PRIMARY KEY, new_value text);
GRANT SELECT, INSERT, UPDATE, DELETE ON public.guard_items TO "$role";
SQL
sql -f "$work/base.sql" >/dev/null
sql -c "INSERT INTO public.guard_items VALUES (1,'kept')" >/dev/null
rename=(--rename public.guard_items.old_value:new_value --role "$role")

cat >"$work/drop.sql" <<SQL
CREATE TABLE public.guard_items (id integer PRIMARY KEY);
GRANT SELECT, INSERT, UPDATE, DELETE ON public.guard_items TO "$role";
SQL
before=$(snapshot)
expect_fail "$PGMOLD_BIN" apply -s "sql:$work/drop.sql"
reason 'destructive|drop'
[ "$(snapshot)" = "$before" ] || fail 'ordinary destructive guard mutated schema'
assert_sql "SELECT old_value FROM public.guard_items WHERE id=1" kept
assert_sql "SELECT to_regnamespace('_pgmold') IS NULL" t

sql -c "CREATE SCHEMA _pgmold; CREATE TABLE _pgmold.migration (value text); INSERT INTO _pgmold.migration VALUES ('untouched')" >/dev/null
"$PGMOLD_BIN" plan --json -s "sql:$work/base.sql" | jq -e '.statements == []' >/dev/null
"$PGMOLD_BIN" drift --json -s "sql:$work/base.sql" >/dev/null
"$PGMOLD_BIN" apply --json -s "sql:$work/base.sql" >/dev/null
before=$(snapshot)
expect_fail start "$work/rename.sql" "${rename[@]}"; reason '_pgmold|unrecognized'
[ "$(snapshot)" = "$before" ] || fail 'foreign private schema changed'
assert_sql 'SELECT value FROM _pgmold.migration' untouched
sql -c 'DROP SCHEMA _pgmold CASCADE' >/dev/null

assert_rejected 'role|unprivileged|administer' "$work/rename.sql" --rename public.guard_items.old_value:new_value --role "$(sql -c 'SELECT current_user')"
sql -c "GRANT pg_write_all_data TO \"$role\"" >/dev/null
assert_rejected 'migration state' "$work/rename.sql" "${rename[@]}"
sql -c "REVOKE pg_write_all_data FROM \"$role\"" >/dev/null
reader="guard_reader_$suffix"
sql -c "CREATE ROLE \"$reader\"; GRANT \"$reader\" TO \"$role\"; GRANT SELECT (id) ON public.guard_items TO \"$reader\"" >/dev/null
cp "$work/rename.sql" "$work/inherited.sql"
echo "GRANT SELECT (id) ON public.guard_items TO \"$reader\";" >>"$work/inherited.sql"
assert_rejected 'overlap' "$work/inherited.sql" --role "$reader" "${rename[@]}"
assert_rejected 'overlap' "$work/inherited.sql" "${rename[@]}" --role "$reader"
sql -c "REVOKE \"$reader\" FROM \"$role\""
for privilege in INSERT UPDATE; do
    sql -c "GRANT $privilege (old_value) ON public.guard_items TO \"$reader\"" >/dev/null
    cp "$work/inherited.sql" "$work/write-only.sql"
    echo "GRANT $privilege (new_value) ON public.guard_items TO \"$reader\";" >>"$work/write-only.sql"
    assert_rejected 'INSERT or UPDATE without SELECT' "$work/write-only.sql" --role "$reader" "${rename[@]}"
    sql -c "REVOKE $privilege (old_value) ON public.guard_items FROM \"$reader\"" >/dev/null
done
start "$work/inherited.sql" --role "$reader" "${rename[@]}" >"$work/isolated.json"
id=$(jq -er .id "$work/isolated.json")
sql -c "GRANT \"$reader\" TO \"$role\""
expect_fail start "$work/inherited.sql" --role "$reader" "${rename[@]}"; reason 'overlap'
"$PGMOLD_BIN" online status --json >"$work/overlap-status.json"
phase=$(jq -er .phase "$work/isolated.json")
jq -e --arg id "$id" --arg phase "$phase" '.id == $id and .phase == $phase and .search_path == null and (.error | test("overlap"; "i")) and .next == []' "$work/overlap-status.json" >/dev/null || fail 'overlap status did not fail closed'
expect_fail action complete "$id" --drained; reason 'overlap'
sql -c "REVOKE \"$reader\" FROM \"$role\""
action resume "$id" >"$work/resumed.json"
path=$(jq -er .search_path "$work/resumed.json")
assert_sql "SET ROLE \"$role\"; SET search_path TO $path; SELECT new_value FROM guard_items" kept
action rollback "$id" --drained >/dev/null
sql -c "DROP OWNED BY \"$reader\"; DROP ROLE \"$reader\"" >/dev/null
reader=
sql -c "GRANT CREATE ON SCHEMA public TO \"$role\"" >/dev/null
assert_rejected 'create|search_path' "$work/rename.sql" "${rename[@]}"
sql -c "REVOKE CREATE ON SCHEMA public FROM \"$role\"" >/dev/null
sql -c 'REVOKE USAGE ON SCHEMA public FROM PUBLIC' >/dev/null
assert_rejected 'usage' "$work/rename.sql" "${rename[@]}"
sql -c 'GRANT USAGE ON SCHEMA public TO PUBLIC' >/dev/null
cat >"$work/catalog-alias.sql" <<SQL
CREATE TABLE public.pg_class (id integer PRIMARY KEY, old_value text);
GRANT SELECT, INSERT, UPDATE, DELETE ON public.pg_class TO "$role";
SQL
assert_rejected 'pg_catalog|shadow' "$work/catalog-alias.sql" --rename public.guard_items:pg_class --role "$role"

assert_rejected 'rename|chain|stale|ambiguous' "$work/rename.sql" --rename public.guard_items.old_value:middle --rename public.guard_items.middle:new_value --role "$role"
cat >"$work/mixed.sql" <<SQL
CREATE TABLE public.guard_items (id integer PRIMARY KEY, new_value text, extra integer);
GRANT SELECT, INSERT, UPDATE, DELETE ON public.guard_items TO "$role";
SQL
assert_rejected 'unsupported|separate|mixed' "$work/mixed.sql" "${rename[@]}"

sql <<'SQL' >/dev/null
CREATE FUNCTION public.guard_trigger_fn() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;
CREATE TRIGGER guard_trigger BEFORE INSERT ON public.guard_items FOR EACH ROW EXECUTE FUNCTION public.guard_trigger_fn();
SQL
assert_rejected 'trigger.*guard_trigger|guard_trigger.*trigger' "$work/rename.sql" "${rename[@]}"
sql -c 'DROP TRIGGER guard_trigger ON public.guard_items; DROP FUNCTION public.guard_trigger_fn()' >/dev/null

cat >"$work/unicode-base.sql" <<SQL
CREATE TABLE public."Äudit" (id integer PRIMARY KEY);
GRANT SELECT, INSERT, UPDATE, DELETE ON public."Äudit" TO "$role";
SQL
cat >"$work/unicode-target.sql" <<SQL
CREATE TABLE public.final_items (id integer PRIMARY KEY);
GRANT SELECT, INSERT, UPDATE, DELETE ON public.final_items TO "$role";
SQL
sql -f "$work/unicode-base.sql" >/dev/null
cat >"$work/unicode-function.sql" <<'SQL'
CREATE FUNCTION public.read_unicode() RETURNS integer LANGUAGE sql AS $$ SELECT id FROM "Äudit" LIMIT 1 $$;
SQL
sql -f "$work/unicode-function.sql" >/dev/null
cat "$work/base.sql" "$work/unicode-target.sql" "$work/unicode-function.sql" >"$work/unicode-plan.sql"
assert_rejected 'function.*read_unicode' "$work/unicode-plan.sql" --rename 'public."Äudit":final_items' --role "$role"
sql -c 'DROP FUNCTION public.read_unicode()' >/dev/null
cat >"$work/unicode-standalone.sql" <<'SQL'
CREATE FUNCTION public.unicode_standalone("Äudit" integer) RETURNS integer LANGUAGE sql AS $$ SELECT "Äudit" $$;
SQL
sql -f "$work/unicode-standalone.sql" >/dev/null
cat "$work/base.sql" "$work/unicode-target.sql" "$work/unicode-standalone.sql" >"$work/unicode-plan.sql"
assert_rejected 'function.*unicode_standalone' "$work/unicode-plan.sql" --rename 'public."Äudit":final_items' --role "$role"
sql -c 'DROP FUNCTION public.unicode_standalone(integer)' >/dev/null
cat >"$work/unicode-execute.sql" <<'SQL'
CREATE FUNCTION public.unicode_execute() RETURNS integer LANGUAGE plpgsql AS $body$
DECLARE result integer;
BEGIN
    EXECUTE format('SELECT id FROM %I LIMIT 1', 'Äudit') INTO result;
    RETURN result;
END
$body$;
SQL
sql -f "$work/unicode-execute.sql" >/dev/null
cat "$work/base.sql" "$work/unicode-target.sql" "$work/unicode-execute.sql" >"$work/unicode-plan.sql"
assert_rejected 'function.*unicode_execute' "$work/unicode-plan.sql" --rename 'public."Äudit":final_items' --role "$role"
sql -c 'DROP FUNCTION public.unicode_execute()' >/dev/null
cat >"$work/unicode-unrelated.sql" <<'SQL'
CREATE FUNCTION public.unrelated_unicode("v_Äudit" integer) RETURNS integer LANGUAGE sql AS $$
    SELECT "v_Äudit" -- "Äudit" is not referenced here
$$;
SQL
sql -f "$work/unicode-unrelated.sql" >/dev/null
cat "$work/base.sql" "$work/unicode-target.sql" "$work/unicode-unrelated.sql" >"$work/unicode-plan.sql"
preview "$work/unicode-plan.sql" --rename 'public."Äudit":final_items' --role "$role" >/dev/null
sql -c 'DROP FUNCTION public.unrelated_unicode(integer); DROP TABLE public."Äudit"' >/dev/null

cat >"$work/convert.sql" <<SQL
CREATE TABLE public.guard_items (id integer PRIMARY KEY, old_value uuid);
GRANT SELECT, INSERT, UPDATE, DELETE ON public.guard_items TO "$role";
SQL
convert=(--role "$role" --forward '$value::uuid' --reverse-expression '$value::text')
# A finished migration already owns the private state, so initialization cannot catch these grants.
owner=$(sql -c 'SELECT quote_ident(current_user)')
for object in SCHEMAS TABLES; do
    sql -c "ALTER DEFAULT PRIVILEGES GRANT ALL ON $object TO \"$role\"" >/dev/null
    cp "$work/convert.sql" "$work/defaults.sql"
    echo "ALTER DEFAULT PRIVILEGES FOR ROLE $owner GRANT ALL ON $object TO $owner, \"$role\";" >>"$work/defaults.sql"
    assert_rejected 'unsafe default privileges' "$work/defaults.sql" "${convert[@]}"
    sql -c "ALTER DEFAULT PRIVILEGES REVOKE ALL ON $object FROM \"$role\"" >/dev/null
done
public_defaults_installed=1
sql -c 'ALTER DEFAULT PRIVILEGES GRANT ALL ON SCHEMAS TO PUBLIC; ALTER DEFAULT PRIVILEGES GRANT ALL ON TABLES TO PUBLIC' >/dev/null
cp "$work/convert.sql" "$work/defaults.sql"
for object in SCHEMAS TABLES; do
    echo "ALTER DEFAULT PRIVILEGES FOR ROLE $owner GRANT ALL ON $object TO $owner, PUBLIC;" >>"$work/defaults.sql"
done
preview "$work/defaults.sql" "${convert[@]}" >/dev/null
sql -c 'ALTER DEFAULT PRIVILEGES REVOKE ALL ON SCHEMAS FROM PUBLIC; ALTER DEFAULT PRIVILEGES REVOKE ALL ON TABLES FROM PUBLIC' >/dev/null
public_defaults_installed=
cat >"$work/unrelated-function.sql" <<'SQL'
CREATE FUNCTION public.read_unrelated(v_old_value text) RETURNS text LANGUAGE sql AS $$ SELECT lower(v_old_value) $$;
SQL
sql -f "$work/unrelated-function.sql"
cat "$work/convert.sql" "$work/unrelated-function.sql" >"$work/convert-unrelated.sql"
preview "$work/convert-unrelated.sql" "${convert[@]}" > /dev/null
sql -c 'DROP FUNCTION public.read_unrelated(text)'
cat >"$work/function.sql" <<'SQL'
CREATE FUNCTION public.read_old() RETURNS text LANGUAGE sql AS $$ SELECT lower(old_value) FROM public.guard_items LIMIT 1 $$;
SQL
sql -f "$work/function.sql"
cat "$work/convert.sql" "$work/function.sql" >"$work/convert-function.sql"
assert_rejected 'function.*read_old' "$work/convert-function.sql" "${convert[@]}"
sql -c 'DROP FUNCTION public.read_old()'
cat >"$work/dynamic-function.sql" <<'SQL'
CREATE FUNCTION public.read_dynamic() RETURNS text LANGUAGE plpgsql AS $body$
DECLARE
    v_old_value text := 'old_' || 'value';
    v_guard_items text := 'guard_' || 'items';
BEGIN
    RETURN query_to_xml(format('SELECT %I::text FROM public.%I LIMIT 1',
        v_old_value, v_guard_items), false, false, '')::text;
END
$body$;
SQL
sql -f "$work/dynamic-function.sql"
cat "$work/convert.sql" "$work/dynamic-function.sql" >"$work/convert-dynamic.sql"
assert_rejected 'function.*read_dynamic' "$work/convert-dynamic.sql" "${convert[@]}"
sql -c 'DROP FUNCTION public.read_dynamic()'
cat >"$work/function-helper.sql" <<'SQL'
CREATE FUNCTION public.run_guard_sql(q text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE result text;
BEGIN EXECUTE q INTO result; RETURN result; END
$$;
SQL
sql -f "$work/function-helper.sql"
assert_indirect_function_rejected() {
    cat >"$work/indirect-function.sql" <<SQL
CREATE FUNCTION public.read_indirect() RETURNS text LANGUAGE plpgsql AS \$\$
DECLARE v_old_value text := $1;
        v_guard_items text := $2;
BEGIN
    RETURN public.run_guard_sql('SELECT ' || quote_ident(v_old_value)
        || ' FROM public.' || quote_ident(v_guard_items) || ' LIMIT 1');
END
\$\$;
SQL
    sql -f "$work/indirect-function.sql"
    cat "$work/convert.sql" "$work/function-helper.sql" "$work/indirect-function.sql" >"$work/convert-indirect.sql"
    assert_rejected 'function.*read_indirect' "$work/convert-indirect.sql" "${convert[@]}"
    sql -c 'DROP FUNCTION public.read_indirect()'
}
assert_indirect_function_rejected "'old_' || 'value'" "'guard_' || 'items'"
assert_indirect_function_rejected "concat('old_', 'value')" "concat('guard_', 'items')"
assert_indirect_function_rejected "concat_ws('', 'old_', 'value')" "concat_ws('', 'guard_', 'items')"
assert_indirect_function_rejected "format('%s%s', 'old_', 'value')" "format('%s%s', 'guard_', 'items')"
sql -c 'DROP FUNCTION public.run_guard_sql(text)'
sql -c 'ALTER TABLE public.guard_items ALTER COLUMN old_value SET NOT NULL; CREATE UNIQUE INDEX guard_identity ON public.guard_items(old_value); ALTER TABLE public.guard_items REPLICA IDENTITY USING INDEX guard_identity'
sed 's/old_value uuid/old_value uuid NOT NULL/' "$work/convert.sql" >"$work/identity.sql"
echo 'CREATE UNIQUE INDEX guard_identity ON public.guard_items(old_value);' >>"$work/identity.sql"
assert_rejected 'replica identity' "$work/identity.sql" "${convert[@]}"
sed 's/old_value text/old_value text NOT NULL/' "$work/base.sql" >"$work/drop-identity.sql"
assert_rejected 'replica identity' "$work/drop-identity.sql"
assert_sql "SELECT indisreplident FROM pg_index WHERE indexrelid='guard_identity'::regclass" t
reset_tables
cat >"$work/no-key.sql" <<SQL
CREATE TABLE public.guard_items (id integer, old_value text);
GRANT SELECT, INSERT, UPDATE, DELETE ON public.guard_items TO "$role";
SQL
cat >"$work/no-key-target.sql" <<SQL
CREATE TABLE public.guard_items (id integer, old_value uuid);
GRANT SELECT, INSERT, UPDATE, DELETE ON public.guard_items TO "$role";
SQL
sql -f "$work/no-key.sql" >/dev/null
assert_rejected 'primary key|batching key' "$work/no-key-target.sql" "${convert[@]}"
reset_tables
cat >"$work/key.sql" <<SQL
CREATE TABLE public.guard_items (old_value text PRIMARY KEY);
GRANT SELECT, INSERT, UPDATE, DELETE ON public.guard_items TO "$role";
SQL
cat >"$work/key-target.sql" <<SQL
CREATE TABLE public.guard_items (old_value uuid PRIMARY KEY);
GRANT SELECT, INSERT, UPDATE, DELETE ON public.guard_items TO "$role";
SQL
sql -f "$work/key.sql" >/dev/null
assert_rejected 'key|dependenc' "$work/key-target.sql" "${convert[@]}"
reset_tables
sql -f "$work/base.sql" >/dev/null
sql -c 'CREATE VIEW public.guard_dependency AS SELECT old_value FROM public.guard_items' >/dev/null
cp "$work/convert.sql" "$work/dependent-target.sql"
echo 'CREATE VIEW public.guard_dependency AS SELECT old_value FROM public.guard_items;' >>"$work/dependent-target.sql"
assert_rejected 'dependenc|view' "$work/dependent-target.sql" "${convert[@]}"
reset_tables

cat >"$work/partition.sql" <<'SQL'
CREATE TABLE public.guard_items (id integer NOT NULL, value integer) PARTITION BY RANGE (id);
SQL
cp "$work/partition.sql" "$work/partition-target.sql"
echo 'CREATE INDEX guard_partition_idx ON public.guard_items (value);' >>"$work/partition-target.sql"
sql -f "$work/partition.sql" >/dev/null
assert_rejected 'partition|ordinary|inherited' "$work/partition-target.sql"
reset_tables

cat >"$work/index-base.sql" <<'SQL'
CREATE TABLE public.guard_items (id integer PRIMARY KEY, value text);
SQL
cp "$work/index-base.sql" "$work/index-target.sql"
echo 'CREATE INDEX guard_expression_idx ON public.guard_items (lower(value));' >>"$work/index-target.sql"
sql -f "$work/index-base.sql" >/dev/null
assert_rejected 'expression|ordinary columns' "$work/index-target.sql"
cp "$work/index-base.sql" "$work/partial.sql"
echo 'CREATE INDEX guard_partial ON public.guard_items (value) WHERE id BETWEEN 1 AND 5;' >>"$work/partial.sql"
assert_rejected 'partial index' "$work/partial.sql"
reset_tables

cat >"$work/constraint-index.sql" <<'SQL'
CREATE TABLE public.guard_items (id integer, CONSTRAINT guard_unique_old UNIQUE (id));
SQL
cat >"$work/constraint-index-target.sql" <<'SQL'
CREATE TABLE public.guard_items (id integer, CONSTRAINT guard_unique_new UNIQUE (id));
SQL
sql -f "$work/constraint-index.sql" >/dev/null
assert_rejected 'constraint|unsupported' "$work/constraint-index-target.sql" --rename index:public.guard_items.guard_unique_old:guard_unique_new
reset_tables

# Inject after start, outside the fingerprinted schemas, to reach the policy change after the rename.
cat >"$work/policy-old.sql" <<SQL
CREATE TABLE public.guard_items (id integer PRIMARY KEY, old_value text);
ALTER TABLE public.guard_items ENABLE ROW LEVEL SECURITY;
CREATE POLICY guard_old ON public.guard_items USING (old_value IS NOT NULL);
GRANT SELECT, INSERT, UPDATE, DELETE ON public.guard_items TO "$role";
SQL
cat >"$work/policy-new.sql" <<SQL
CREATE TABLE public.guard_items (id integer PRIMARY KEY, new_value text);
ALTER TABLE public.guard_items ENABLE ROW LEVEL SECURITY;
CREATE POLICY guard_new ON public.guard_items USING (new_value IS NOT NULL);
GRANT SELECT, INSERT, UPDATE, DELETE ON public.guard_items TO "$role";
SQL
sql -f "$work/policy-old.sql" >/dev/null
sql -c "INSERT INTO public.guard_items VALUES (1,'kept')" >/dev/null
preview "$work/policy-new.sql" "${rename[@]}" >"$work/policy-preview.json"
jq -e '[.complete[] | ascii_upcase | contains("CREATE POLICY")] | any' "$work/policy-preview.json" >/dev/null || fail 'policy creation not scheduled during completion'
start "$work/policy-new.sql" "${rename[@]}" >"$work/start.json"
id=$(jq -er '.id' "$work/start.json")
path=$(jq -er '.search_path' "$work/start.json")
sql -c 'CREATE FUNCTION public.guard_field(public.guard_items) RETURNS text LANGUAGE sql AS $$ SELECT ($1).old_value $$'
expect_fail action complete "$id" --drained
reason 'unexpected catalog change'
assert_sql 'SELECT guard_field(i) FROM public.guard_items i' kept
sql -c 'DROP FUNCTION public.guard_field(public.guard_items)'
fault_installed=1
sql <<'SQL' >/dev/null
CREATE SCHEMA guard_fault;
CREATE FUNCTION guard_fault.fail_policy() RETURNS event_trigger LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'injected CREATE POLICY failure';
END $$;
CREATE EVENT TRIGGER guard_fail_policy ON ddl_command_start WHEN TAG IN ('CREATE POLICY') EXECUTE FUNCTION guard_fault.fail_policy();
SQL
expect_fail action complete "$id" --drained
reason 'injected CREATE POLICY failure'
assert_sql "SELECT count(*) FROM pg_attribute WHERE attrelid='public.guard_items'::regclass AND attname='old_value' AND NOT attisdropped" 1
assert_sql "SELECT count(*) FROM pg_attribute WHERE attrelid='public.guard_items'::regclass AND attname='new_value' AND NOT attisdropped" 0
assert_sql "SELECT count(*) FROM pg_policies WHERE schemaname='public' AND tablename='guard_items' AND policyname='guard_old' AND qual LIKE '%old_value%'" 1
assert_sql "SELECT count(*) FROM pg_policies WHERE schemaname='public' AND tablename='guard_items' AND policyname='guard_new'" 0
assert_sql "SET search_path TO $path; SELECT new_value FROM guard_items WHERE id=1" kept
"$PGMOLD_BIN" online status --json >"$work/status.json"
jq -e --arg id "$id" '.id == $id and .phase == "ready"' "$work/status.json" >/dev/null || fail 'failed completion did not retain ready phase'
sql -c 'DROP EVENT TRIGGER guard_fail_policy; DROP SCHEMA guard_fault CASCADE' >/dev/null
fault_installed=
action complete "$id" --drained >"$work/complete.json"
assert_sql 'SELECT new_value FROM public.guard_items WHERE id=1' kept
assert_sql "SELECT count(*) FROM pg_policies WHERE schemaname='public' AND tablename='guard_items' AND policyname='guard_new' AND qual LIKE '%new_value%'" 1
action cleanup "$id" --drained >"$work/cleanup.json"
"$PGMOLD_BIN" plan --json -s "sql:$work/policy-new.sql" >"$work/final.json"
jq -e '.statements == []' "$work/final.json" >/dev/null || fail 'policy completion left an ordinary diff'
echo 'online guard regression passed'
