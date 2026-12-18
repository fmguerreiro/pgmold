use super::*;
use crate::diff::planner::plan_migration_checked;
use crate::parser::parse_sql_string;
use crate::pg::sqlgen::generate_sql;

fn plan(
    current: &str,
    target: &str,
    rules: &[&str],
    reverse: bool,
) -> Result<(Vec<String>, Vec<LintResult>)> {
    let current = parse_sql_string(current)?;
    let target = parse_sql_string(target)?;
    let rules = rules
        .iter()
        .map(|rule| rule.parse())
        .collect::<Result<Vec<_>>>()?;
    let roles = Default::default();
    let options = DiffOptions {
        manage_ownership: false,
        manage_grants: false,
        excluded_grant_roles: &roles,
    };
    let (ops, warnings) = diff_with_renames(&current, &target, &rules, &options, reverse, None)?;
    let ops = plan_migration_checked(ops).unwrap();
    Ok((generate_sql(&ops), warnings))
}

#[test]
fn renames_preserve_dependencies_in_both_directions() {
    let old = "CREATE TABLE items (old_id integer PRIMARY KEY);
        CREATE INDEX items_old_idx ON items (old_id) WHERE old_id > 0;
        CREATE TABLE orders (item integer CONSTRAINT ordered_item REFERENCES items (old_id));
        CREATE MATERIALIZED VIEW item_summary AS SELECT items.old_id FROM items;";
    let new = "CREATE TABLE inventory (new_id integer PRIMARY KEY);
        CREATE INDEX inventory_idx ON inventory (new_id) WHERE new_id > 0;
        CREATE TABLE orders (item integer CONSTRAINT ordered_item REFERENCES inventory (new_id));
        CREATE MATERIALIZED VIEW item_summary AS SELECT inventory.new_id AS old_id FROM inventory;";
    for rules in [
        [
            "index:public.items.items_old_idx:inventory_idx",
            "public.items.old_id:new_id",
            "public.items:inventory",
        ],
        [
            "public.items:inventory",
            "public.items.old_id:new_id",
            "index:public.items.items_old_idx:inventory_idx",
        ],
    ] {
        let (mut forward, _) = plan(old, new, &rules, false).unwrap();
        forward[1..].sort_unstable();
        assert_eq!(
            forward,
            [
                r#"ALTER TABLE "public"."items" RENAME TO "inventory";"#,
                r#"ALTER INDEX "public"."items_old_idx" RENAME TO "inventory_idx";"#,
                r#"ALTER TABLE "public"."inventory" RENAME COLUMN "old_id" TO "new_id";"#,
            ]
        );
        let (mut reverse, _) = plan(old, new, &rules, true).unwrap();
        reverse[1..].sort_unstable();
        assert_eq!(
            reverse,
            [
                r#"ALTER TABLE "public"."inventory" RENAME TO "items";"#,
                r#"ALTER INDEX "public"."inventory_idx" RENAME TO "items_old_idx";"#,
                r#"ALTER TABLE "public"."items" RENAME COLUMN "new_id" TO "old_id";"#,
            ]
        );
        let (rerun, warnings) = plan(new, new, &rules, false).unwrap();
        assert!(rerun.is_empty());
        assert_eq!(warnings.len(), rules.len());
    }
}

#[test]
fn rename_precedes_alter_of_the_destination_column() {
    let (sql, _) = plan(
        "CREATE TABLE t (a integer);",
        "CREATE TABLE t (b integer NOT NULL);",
        &["public.t.a:b"],
        false,
    )
    .unwrap();
    assert_eq!(
        sql,
        [
            r#"ALTER TABLE "public"."t" RENAME COLUMN "a" TO "b";"#,
            r#"ALTER TABLE "public"."t" ALTER COLUMN "b" SET NOT NULL;"#,
        ]
    );
}

#[test]
fn rename_rejects_missing_mismatched_and_occupied_columns() {
    let target = "CREATE TABLE t (b integer);";
    for (source, cause) in [
        ("CREATE TABLE t (c integer);", "source is missing"),
        ("CREATE TABLE t (b text);", "destination does not match"),
        (
            "CREATE TABLE t (a integer, b integer);",
            "destination name is already occupied",
        ),
    ] {
        let error = plan(source, target, &["public.t.a:b"], false).unwrap_err();
        assert!(error.to_string().contains(cause), "{error}");
    }
}

#[test]
fn column_rename_preserves_materialized_view_ordering_and_output_name() {
    let old = "CREATE TABLE items (a integer);
        CREATE MATERIALIZED VIEW summary AS SELECT items.a FROM items ORDER BY items.a + 1;";
    let new = "CREATE TABLE items (b integer);
        CREATE MATERIALIZED VIEW summary AS SELECT items.b AS a FROM items ORDER BY items.b + 1;";
    let (sql, _) = plan(old, new, &["public.items.a:b"], false).unwrap();
    assert_eq!(
        sql,
        [r#"ALTER TABLE "public"."items" RENAME COLUMN "a" TO "b";"#]
    );
}

#[test]
fn rename_rejects_a_materialized_view_rebuild_with_nested_join_dependencies() {
    let old = "CREATE TABLE public.items (a integer);
        CREATE TABLE keep (a integer);
        CREATE MATERIALIZED VIEW reporting.v AS SELECT x.a FROM keep x JOIN keep y ON EXISTS (SELECT 1 FROM items);";
    let new = "CREATE TABLE public.inventory (a integer);
        CREATE TABLE keep (a integer);
        CREATE MATERIALIZED VIEW reporting.v AS SELECT x.a FROM keep x JOIN keep y ON EXISTS (SELECT 1 FROM inventory);";
    let error = plan(old, new, &["public.items:inventory"], false).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("would rebuild materialized view reporting.v"),
        "{error}"
    );
}

#[test]
fn rename_does_not_rewrite_columns_bound_by_a_view_table_alias_list() {
    let old = "CREATE TABLE items (a integer, c integer);
        CREATE MATERIALIZED VIEW summary AS SELECT q.a FROM items AS q(a,b);";
    let new = "CREATE TABLE items (b integer, c integer);
        CREATE MATERIALIZED VIEW summary AS SELECT q.b AS a FROM items AS q(a,b);";
    let error = plan(old, new, &["public.items.a:b"], false).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("would rebuild materialized view public.summary"),
        "{error}"
    );
}

#[test]
fn rename_rejects_a_partition_move_away_from_a_renamed_inherited_column() {
    let old = "CREATE TABLE p (a integer) PARTITION BY RANGE (a);
        CREATE TABLE q (a integer) PARTITION BY RANGE (a);
        CREATE TABLE child PARTITION OF p FOR VALUES FROM (0) TO (10);";
    let new = "CREATE TABLE p (b integer) PARTITION BY RANGE (b);
        CREATE TABLE q (a integer) PARTITION BY RANGE (a);
        CREATE TABLE child PARTITION OF q FOR VALUES FROM (0) TO (10);";
    let error = plan(old, new, &["public.p.a:b"], false).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("cannot rename an inherited column and move partition public.child"),
        "{error}"
    );
}

#[test]
fn rename_precedes_reattachment_to_the_same_partition_parent() {
    let old = "CREATE TABLE p (a integer) PARTITION BY RANGE (a);
        CREATE TABLE child PARTITION OF p FOR VALUES FROM (0) TO (10);";
    let new = "CREATE TABLE p (b integer) PARTITION BY RANGE (b);
        CREATE TABLE child PARTITION OF p FOR VALUES FROM (0) TO (20);";
    let (sql, _) = plan(old, new, &["public.p.a:b"], false).unwrap();
    assert!(sql[0].contains("RENAME COLUMN"), "{sql:?}");
    assert!(sql[1].contains("DETACH PARTITION"), "{sql:?}");
    assert!(sql[2].contains("ATTACH PARTITION"), "{sql:?}");
}

#[test]
fn rename_rejects_a_partition_key_change_that_the_plan_cannot_apply() {
    let old = "CREATE TABLE p (a integer, b integer) PARTITION BY RANGE (a);";
    let new = "CREATE TABLE q (a integer, b integer) PARTITION BY RANGE (b);";
    let error = plan(old, new, &["public.p:q"], false).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("cannot change the partition key"),
        "{error}"
    );
}

#[test]
fn rename_preserves_an_index_with_redundant_column_parentheses() {
    let old = r#"CREATE TABLE t ("A" int); CREATE INDEX idx ON t ("A");"#;
    let new = r#"CREATE TABLE t ("A" int); CREATE INDEX renamed ON t ((("A")));"#;
    let (sql, _) = plan(old, new, &["index:public.t.idx:renamed"], false).unwrap();
    assert_eq!(sql, [r#"ALTER INDEX "public"."idx" RENAME TO "renamed";"#]);
}

#[test]
fn rename_refuses_to_change_the_column_enforced_by_a_unique_index() {
    let old = r#"CREATE TABLE t (a int, "A" int); CREATE UNIQUE INDEX idx ON t ("A");"#;
    let new = r#"CREATE TABLE t (a int, "A" int); CREATE UNIQUE INDEX renamed ON t (a);"#;
    let error = plan(old, new, &["index:public.t.idx:renamed"], false).unwrap_err();
    assert!(
        error.to_string().contains("cannot change its definition"),
        "{error}"
    );
}

#[test]
fn rename_keeps_a_case_sensitive_index_column_distinct() {
    let old = r#"CREATE TABLE t (a int, "A" int); CREATE INDEX idx ON t ("A");"#;
    let new = r#"CREATE TABLE t (b int, "A" int); CREATE INDEX idx ON t ("A");"#;
    let (sql, _) = plan(old, new, &["public.t.a:b"], false).unwrap();
    assert_eq!(
        sql,
        [r#"ALTER TABLE "public"."t" RENAME COLUMN "a" TO "b";"#]
    );
}

#[test]
fn rename_rejects_an_already_named_table_with_mismatched_generated_columns() {
    let old = "CREATE TABLE inventory (a integer, b integer GENERATED ALWAYS AS (a + 1) STORED);";
    let new = "CREATE TABLE inventory (a integer, b text);";
    let error = plan(old, new, &["public.items:inventory"], false).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("destination does not match the target table"),
        "{error}"
    );
}

#[test]
fn rename_rejects_drop_of_a_function_signature_using_the_old_row_type() {
    let old = "CREATE TABLE items (a integer);
        CREATE FUNCTION f(x items) RETURNS integer LANGUAGE sql AS $$ SELECT 1 $$;";
    let new = "CREATE TABLE inventory (a integer);
        CREATE FUNCTION f(x inventory) RETURNS integer LANGUAGE sql AS $$ SELECT 1 $$;";
    let error = plan(old, new, &["public.items:inventory"], false).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("uses a renamed table's row type"),
        "{error}"
    );
}

#[test]
fn rename_rejects_replacing_the_serial_sequence() {
    for (target, rename) in [
        ("CREATE TABLE items (b serial);", "public.items.a:b"),
        (
            "CREATE TABLE inventory (a serial);",
            "public.items:inventory",
        ),
    ] {
        let error = plan("CREATE TABLE items (a serial);", target, &[rename], false).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("would drop owned sequence public.items_a_seq"),
            "{error}"
        );
    }
}

#[test]
fn rename_rejects_index_entries_indistinguishable_from_expressions() {
    let source = r#"CREATE TABLE items (email text, "lower(email)" text);
        CREATE INDEX idx ON items (lower(email));"#;
    let target = r#"CREATE TABLE items (email text, folded text);
        CREATE INDEX idx ON items (folded);"#;
    let error = plan(
        source,
        target,
        &[r#"public.items."lower(email)":folded"#],
        false,
    )
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("cannot distinguish an index column from an expression"),
        "{error}"
    );
}

#[test]
fn rename_rejects_signatures_using_quoted_dotted_row_types() {
    let source = r#"CREATE TABLE "old.type" (a integer);
        CREATE FUNCTION f(x "old.type"[]) RETURNS integer LANGUAGE sql AS $$ SELECT 1 $$;"#;
    let target = r#"CREATE TABLE "new.type" (a integer);
        CREATE FUNCTION f(x "new.type"[]) RETURNS integer LANGUAGE sql AS $$ SELECT 1 $$;"#;
    let error = plan(source, target, &[r#"public."old.type":"new.type""#], false).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("uses a renamed table's row type"),
        "{error}"
    );
}

#[test]
fn rename_parses_quoted_names_and_rejects_duplicate_directives() {
    let source = r#"CREATE TABLE items ("Old.ID" integer);"#;
    let target = r#"CREATE TABLE items ("New:ID" integer);"#;
    let rule = r#"PUBLIC.ITEMS."Old.ID":"New:ID""#;
    let (sql, _) = plan(source, target, &[rule], false).unwrap();
    assert_eq!(
        sql,
        [r#"ALTER TABLE "public"."items" RENAME COLUMN "Old.ID" TO "New:ID";"#]
    );
    let error = plan(source, target, &[rule, rule], false).unwrap_err();
    assert!(
        error.to_string().contains("overlapping directives"),
        "{error}"
    );
}
