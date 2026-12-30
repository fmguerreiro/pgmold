from dataclasses import dataclass


@dataclass(frozen=True)
class Route:
    table: str
    schema: str
    role: str
    write_extra: str = ""
    tenant_column: str | None = None
    corpus: bool = False


@dataclass(frozen=True)
class Case:
    name: str
    target: str
    options: tuple[str, ...]
    old: Route
    new: Route
    disposition: str = "complete"
    fault: str | None = None
    extra_sql: str = ""
    damage_sql: str = ""
    repair_sql: str = ""
    error: str = ""


# Roles are cluster-wide; the harness must use a dedicated PostgreSQL instance.
setup_sql = """
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'load_old') THEN
        CREATE ROLE load_old NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOBYPASSRLS;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'load_new') THEN
        CREATE ROLE load_new NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOBYPASSRLS;
    END IF;
END $$;
"""


# This is appended to the complete, unmodified Sagri corpus.  The source
# incident's names were anonymized away, so the incident shape is reconstructed.
BASE = """
CREATE TABLE mrv.load_tenant (id integer PRIMARY KEY);
CREATE TABLE mrv.sampling_project (
    id bigint CONSTRAINT sampling_project_pkey PRIMARY KEY,
    tenant_id integer NOT NULL CONSTRAINT sampling_project_tenant_id_fkey REFERENCES mrv.load_tenant(id),
    entity_id integer NOT NULL,
    visits bigint NOT NULL DEFAULT 0,
    payload text
);
CREATE INDEX sampling_project_entity_idx ON mrv.sampling_project (entity_id);
ALTER TABLE mrv.sampling_project ENABLE ROW LEVEL SECURITY;
CREATE POLICY sampling_project_tenant ON mrv.sampling_project
    TO load_old, load_new
    USING (tenant_id = current_setting('load.tenant')::integer AND entity_id > 0)
    WITH CHECK (tenant_id = current_setting('load.tenant')::integer AND entity_id > 0);
CREATE VIEW mrv.sampling_project_report AS
    SELECT id, entity_id AS legacy_id FROM mrv.sampling_project;
CREATE TABLE mrv.load_items (
    id bigint PRIMARY KEY,
    tenant_id integer NOT NULL,
    visits bigint NOT NULL DEFAULT 0,
    quantity integer,
    external_id text,
    external_id_at bigint NOT NULL DEFAULT 0,
    payload text
);
GRANT USAGE ON SCHEMA mrv TO load_old, load_new;
GRANT SELECT, INSERT, UPDATE, DELETE ON mrv.sampling_project TO load_old, load_new;
GRANT SELECT, INSERT, UPDATE, DELETE ON mrv.load_items TO load_old, load_new;
"""


def seed_sql(rows: int) -> str:
    return f"""
INSERT INTO mrv.load_tenant SELECT generate_series(0, 15);
INSERT INTO mrv.sampling_project (id, tenant_id, entity_id, payload)
SELECT id, (id % 16)::integer, (id % 16 + 1)::integer,
       CASE WHEN id % 7 = 0 THEN NULL ELSE repeat(md5(id::text), (id % 8 + 1)::integer) END
FROM generate_series(1, {rows}) AS id;
INSERT INTO mrv.load_items (id, tenant_id, quantity, external_id, payload)
SELECT id, (id % 16)::integer, (id % 100 + 1)::integer,
       CASE WHEN id % 11 = 0 THEN NULL ELSE md5(id::text)::uuid::text END,
       CASE WHEN id % 7 = 0 THEN NULL ELSE repeat(md5(id::text), (id % 8 + 1)::integer) END
FROM generate_series(1, {rows}) AS id;
INSERT INTO mrv.t_0073 (c_0231, p_0124, c_0334, c_0412)
SELECT uuid_id, ('00000000-0000-0000-0000-' || lpad(to_hex(id % 16), 12, '0'))::uuid,
       md5(uuid_id::text),
       CASE WHEN id % 7 = 0 THEN NULL ELSE jsonb_build_object('source', 'synthetic', 'row', id) END
FROM generate_series(1, {rows}) AS id
CROSS JOIN LATERAL (SELECT ('00000000-0000-0000-0000-' || lpad(to_hex(id), 12, '0'))::uuid AS uuid_id) AS ids;
"""


_roles = ("--role", "load_old", "--role", "load_new")
_old = Route("sampling_project", "mrv", "load_old", write_extra=", entity_id = entity_id + 1", tenant_column="entity_id")
_new_column = Route("sampling_project", "mrv", "load_new", write_extra=", supplier_id = supplier_id + 1", tenant_column="supplier_id")
_new_table = Route("sampling_projects", "mrv", "load_new", write_extra=", supplier_id = supplier_id + 1", tenant_column="supplier_id")
_items = Route("load_items", "mrv", "load_old")
_items_new = Route("load_items", "mrv", "load_new")
_uuid_write = ", external_id_at = visits + 1, external_id = md5((id + visits + 1)::text)::uuid"
_items_text = Route("load_items", "mrv", "load_old", write_extra=_uuid_write + "::text")
_items_uuid = Route("load_items", "mrv", "load_new", write_extra=_uuid_write)
_corpus = Route("t_0073", "mrv", "service_role", corpus=True)

_payload = """SELECT NOT EXISTS (
    SELECT 1 FROM mrv.load_items
    WHERE payload IS DISTINCT FROM CASE WHEN id % 7 = 0 THEN NULL
      ELSE repeat(md5(id::text), (id % 8 + 1)::integer) END
)"""
_conversion_payload = _payload + """ AND NOT EXISTS (
    SELECT FROM mrv.load_items WHERE external_id::text IS DISTINCT FROM
        CASE WHEN external_id_at = 0 AND id % 11 = 0 THEN NULL
             ELSE md5((id + external_id_at)::text)::uuid::text END
)"""
_required_payload = _conversion_payload + """
    AND NOT EXISTS (SELECT FROM mrv.load_items WHERE label IS DISTINCT FROM 'legacy')"""
_corpus_payload = """SELECT
    EXISTS (SELECT 1 FROM pg_index WHERE indexrelid = to_regclass('mrv.load_corpus_t_0073_text_idx') AND indisvalid)
    AND NOT EXISTS (
        SELECT 1 FROM mrv.t_0073
        WHERE c_0334 IS DISTINCT FROM md5(c_0231::text)
           OR p_0124 IS DISTINCT FROM
             ('00000000-0000-0000-0000-' || lpad(right(c_0231::text, 1), 12, '0'))::uuid
    )"""
_project_payload = """SELECT NOT EXISTS (
    SELECT 1 FROM mrv.{table}
    WHERE tenant_id <> id % 16 OR {column} <> id % 16 + 1 + visits
       OR payload IS DISTINCT FROM CASE WHEN id % 7 = 0 THEN NULL
          ELSE repeat(md5(id::text), (id % 8 + 1)::integer) END
)"""

# Each target is the full workload schema after all preceding completed cases.
# Rollback/reject cases deliberately leave that schema unchanged.
_column = BASE.replace("entity_id ", "supplier_id ").replace("(entity_id)", "(supplier_id)").replace(
    "supplier_id > 0", "supplier_id >= 1"
)
_table = _column.replace("mrv.sampling_project ", "mrv.sampling_projects ").replace(
    "mrv.sampling_project;", "mrv.sampling_projects;"
).replace("mrv.sampling_project\n", "mrv.sampling_projects\n")
_index = _table + "\nCREATE INDEX load_items_quantity_idx ON mrv.load_items (quantity);\n"
_index_renamed = _index.replace("load_items_quantity_idx", "load_items_quantity_renamed_idx")
_no_index = _index_renamed.replace("\nCREATE INDEX load_items_quantity_renamed_idx ON mrv.load_items (quantity);\n", "\n")
_check = _no_index.replace("    quantity integer,", "    quantity integer CONSTRAINT load_items_quantity_positive CHECK (quantity > 0),")
_fk = _check.replace("    tenant_id integer NOT NULL,\n    visits", "    tenant_id integer NOT NULL CONSTRAINT load_items_tenant_fk REFERENCES mrv.load_tenant(id),\n    visits")
_not_null = _fk.replace("quantity integer CONSTRAINT", "quantity integer NOT NULL CONSTRAINT")
_uuid = _not_null.replace("    external_id text,", "    external_id uuid,")
_required = _uuid.replace("    external_id uuid,", "    external_id uuid,\n    label text NOT NULL DEFAULT 'default',")
_corpus_index = _required + "\nCREATE INDEX load_corpus_t_0073_text_idx ON mrv.t_0073 (c_0334);\n"

_column_options = _roles + ("--rename", "mrv.sampling_project.entity_id:supplier_id")
_table_options = _roles + ("--rename", "mrv.sampling_project:sampling_projects")
_copy_options = _roles + ("--forward", "$value::uuid", "--reverse-expression", "$value::text")
_required_options = _roles + ("--populate", "'legacy'::text")

CASES = [
    Case("column-rename-rollback", _column, _column_options, _old, _new_column, "rollback", fault="contention", extra_sql=_project_payload.format(table="sampling_project", column="entity_id")),
    Case("column-rename", _column, _column_options, _old, _new_column, fault="restart", extra_sql=_project_payload.format(table="sampling_project", column="supplier_id")),
    Case("table-rename-rollback", _table, _table_options, _new_column, _new_table, "rollback", extra_sql=_project_payload.format(table="sampling_project", column="supplier_id")),
    Case("table-rename", _table, _table_options, _new_column, _new_table, extra_sql=_project_payload.format(table="sampling_projects", column="supplier_id")),
    Case("index-add-rollback", _index, (), _items, _items_new, "rollback", extra_sql=_payload),
    Case("index-add", _index, (), _items, _items_new, extra_sql=_payload),
    Case("index-rename", _index_renamed, ("--rename", "index:mrv.load_items.load_items_quantity_idx:load_items_quantity_renamed_idx"), _items, _items_new, extra_sql=_payload),
    Case("index-drop", _no_index, (), _items, _items_new, extra_sql=_payload),
    Case("check-add", _check, (), _items, _items_new, fault="validation", extra_sql=_payload,
         damage_sql="INSERT INTO mrv.load_items (id, tenant_id, quantity) VALUES (0, 0, -1)",
         repair_sql="DELETE FROM mrv.load_items WHERE id = 0"),
    Case("foreign-key-add", _fk, (), _items, _items_new, extra_sql=_payload),
    Case("not-null-rollback", _not_null, (), _items, _items_new, "rollback", extra_sql=_payload),
    Case("not-null-add", _not_null, (), _items, _items_new, extra_sql=_payload),
    Case("text-to-uuid-reject-no-rules", _uuid, _roles, _items_text, _items_uuid, "reject", extra_sql=_conversion_payload, error="forward"),
    Case("text-to-uuid-rollback", _uuid, _copy_options, _items_text, _items_uuid, "rollback", extra_sql=_conversion_payload),
    Case("text-to-uuid", _uuid, _copy_options, _items_text, _items_uuid, fault="copy", extra_sql=_conversion_payload),
    Case("required-column-reject-no-populate", _required, _roles, _items, _items_new, "reject", extra_sql=_conversion_payload, error="populate"),
    Case("required-column", _required, _required_options, _items, _items_new, extra_sql=_required_payload),
    Case("corpus-table-index", _corpus_index, (), _corpus, _corpus, extra_sql=_corpus_payload),
]
