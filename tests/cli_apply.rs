mod common;
use common::*;

use assert_cmd::Command;

#[tokio::test]
async fn apply_renames_a_column_without_hiding_a_change_to_another_tables_view() {
    let (_container, url) = setup_postgres().await;
    let connection = PgConnection::new(&url).await.unwrap();
    sqlx::raw_sql(
        "CREATE SCHEMA reporting;
         CREATE TABLE public.items (a integer, b integer);
         CREATE TABLE reporting.items (a integer);
         INSERT INTO public.items VALUES (1, 2);
         INSERT INTO reporting.items VALUES (3);
         CREATE VIEW reporting.v AS SELECT a FROM public.items;",
    )
    .execute(connection.pool())
    .await
    .unwrap();
    let schema = write_sql_temp_file(
        "CREATE SCHEMA reporting;
         CREATE TABLE public.items (a integer, b integer);
         CREATE TABLE reporting.items (b integer);
         CREATE VIEW reporting.v AS SELECT b AS a FROM public.items;",
    );

    Command::new(env!("CARGO_BIN_EXE_pgmold"))
        .args([
            "apply",
            "--json",
            "--schema",
            &format!("sql:{}", schema.path().display()),
            "--database",
            &format!("db:{url}"),
            "--target-schemas",
            "public,reporting",
            "--rename",
            "reporting.items.a:b",
        ])
        .assert()
        .success();

    let values: (i32, i32) =
        sqlx::query_as("SELECT (SELECT a FROM reporting.v), (SELECT b FROM reporting.items)")
            .fetch_one(connection.pool())
            .await
            .unwrap();
    assert_eq!(values, (2, 3));
}

#[tokio::test]
async fn plan_rejects_rename_collisions_hidden_by_filters_or_the_schema_model() {
    let (_container, url) = setup_postgres().await;
    let connection = PgConnection::new(&url).await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE old (id integer);
         CREATE TABLE new (id integer);
         CREATE TABLE other (id integer CONSTRAINT occupied PRIMARY KEY);
         CREATE TYPE occupied_type AS ENUM ('open');",
    )
    .execute(connection.pool())
    .await
    .unwrap();

    for (to, include, extra_sql, reverse) in [
        ("new", "new", "", false),
        ("occupied", "*", "", false),
        ("occupied_type", "*", "", false),
        ("destination", "*", "CREATE DOMAIN old AS integer;", true),
    ] {
        let schema = write_sql_temp_file(&format!("CREATE TABLE {to} (id integer); {extra_sql}"));
        let mut command = Command::new(env!("CARGO_BIN_EXE_pgmold"));
        command.args([
            "plan",
            "--json",
            "--schema",
            &format!("sql:{}", schema.path().display()),
            "--database",
            &format!("db:{url}"),
            "--include",
            include,
            "--rename",
            &format!("public.old:{to}"),
        ]);
        if reverse {
            command.arg("--reverse");
        }
        let output = command.output().unwrap();
        assert!(!output.status.success());
        let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert!(
            result["error"]
                .as_str()
                .is_some_and(|message| message.contains("already occupied")),
            "{result}"
        );
    }
}

#[tokio::test]
async fn successive_table_renames_keep_view_bindings_distinct_across_schemas() {
    let (_container, url) = setup_postgres().await;
    let connection = PgConnection::new(&url).await.unwrap();
    sqlx::raw_sql(
        "CREATE SCHEMA reporting;
         CREATE TABLE reporting.items (a int);
         CREATE TABLE public.inventory (a int);
         INSERT INTO reporting.items VALUES (1);
         INSERT INTO public.inventory VALUES (2);
         CREATE VIEW reporting.v AS SELECT a FROM reporting.items;",
    )
    .execute(connection.pool())
    .await
    .unwrap();
    let desired = write_sql_temp_file(
        "CREATE SCHEMA reporting;
         CREATE TABLE reporting.inventory (a int);
         CREATE TABLE public.storage (a int);
         CREATE VIEW reporting.v AS SELECT a FROM storage;",
    );
    Command::new(env!("CARGO_BIN_EXE_pgmold"))
        .args([
            "apply",
            "--json",
            "--schema",
            &format!("sql:{}", desired.path().display()),
            "--database",
            &format!("db:{url}?options=-csearch_path%3Dpublic,reporting"),
            "--target-schemas",
            "public,reporting",
            "--rename",
            "reporting.items:inventory",
            "--rename",
            "public.inventory:storage",
        ])
        .assert()
        .success();

    let value: i32 = sqlx::query_scalar("SELECT a FROM reporting.v")
        .fetch_one(connection.pool())
        .await
        .unwrap();
    assert_eq!(value, 2);
}

#[tokio::test]
async fn apply_table_and_column_rename_without_rebinding_another_schemas_view() {
    let (_container, url) = setup_postgres().await;
    let connection = PgConnection::new(&url).await.unwrap();
    sqlx::raw_sql(
        "CREATE SCHEMA reporting;
         CREATE TABLE reporting.items (a int, b int);
         CREATE TABLE public.legacy (a int);
         INSERT INTO reporting.items VALUES (1, 2);
         INSERT INTO public.legacy VALUES (3);
         CREATE VIEW reporting.v AS SELECT a FROM reporting.items;",
    )
    .execute(connection.pool())
    .await
    .unwrap();
    let desired = write_sql_temp_file(
        "CREATE SCHEMA reporting;
         CREATE TABLE reporting.items (a int, b int);
         CREATE TABLE public.items (b int);
         CREATE VIEW reporting.v AS SELECT b AS a FROM items;",
    );
    Command::new(env!("CARGO_BIN_EXE_pgmold"))
        .args([
            "apply",
            "--json",
            "--schema",
            &format!("sql:{}", desired.path().display()),
            "--database",
            &format!("db:{url}?options=-csearch_path%3Dreporting,public"),
            "--target-schemas",
            "public,reporting",
            "--rename",
            "public.legacy:items",
            "--rename",
            "public.legacy.a:b",
        ])
        .assert()
        .success();

    let values: (i32, i32) =
        sqlx::query_as("SELECT (SELECT a FROM reporting.v), (SELECT b FROM public.items)")
            .fetch_one(connection.pool())
            .await
            .unwrap();
    assert_eq!(values, (2, 3));
}

#[tokio::test]
async fn reverse_plan_restores_a_quoted_partition_key_and_preserves_rows() {
    let (_container, url) = setup_postgres().await;
    let connection = PgConnection::new(&url).await.unwrap();
    sqlx::raw_sql(
        r#"CREATE TABLE p ("Old" int) PARTITION BY RANGE ("Old");
           CREATE TABLE child PARTITION OF p FOR VALUES FROM (0) TO (100);
           INSERT INTO p VALUES (42);"#,
    )
    .execute(connection.pool())
    .await
    .unwrap();
    let desired = write_sql_temp_file(
        r#"CREATE TABLE q ("New" int) PARTITION BY RANGE ("New");
           CREATE TABLE child PARTITION OF q FOR VALUES FROM (0) TO (100);"#,
    );
    let schema = format!("sql:{}", desired.path().display());
    let database = format!("db:{url}");
    let args = [
        "--json",
        "--schema",
        &schema,
        "--database",
        &database,
        "--rename",
        "public.p:q",
        "--rename",
        r#"public.p."Old":"New""#,
    ];
    let reverse = Command::new(env!("CARGO_BIN_EXE_pgmold"))
        .args(["plan", "--reverse"])
        .args(args)
        .assert()
        .success();
    let plan: serde_json::Value = serde_json::from_slice(&reverse.get_output().stdout).unwrap();

    Command::new(env!("CARGO_BIN_EXE_pgmold"))
        .arg("apply")
        .args(args)
        .assert()
        .success();
    let mut tx = connection.pool().begin().await.unwrap();
    for statement in plan["statements"].as_array().unwrap() {
        sqlx::query(statement.as_str().unwrap())
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();

    let row: (i32, String) = sqlx::query_as(r#"SELECT "Old", tableoid::regclass::text FROM p"#)
        .fetch_one(connection.pool())
        .await
        .unwrap();
    assert_eq!(row, (42, "child".into()));
}

#[tokio::test]
#[allow(deprecated)] // Command::cargo_bin
async fn apply_json_emits_error_on_sql_failure() {
    let (_container, url) = setup_postgres().await;
    let connection = PgConnection::new(&url).await.unwrap();

    // Create the table and insert a row with a NULL value in the column we
    // will later try to add a NOT NULL constraint on.
    sqlx::query("CREATE TABLE users (id BIGINT NOT NULL PRIMARY KEY, name TEXT)")
        .execute(connection.pool())
        .await
        .unwrap();
    sqlx::query("INSERT INTO users (id, name) VALUES (1, NULL)")
        .execute(connection.pool())
        .await
        .unwrap();

    // This schema requires `name` to be NOT NULL, but the existing row has NULL.
    // Applying it must fail at the SQL execution level.
    let schema_file = write_sql_temp_file(
        "CREATE TABLE users (id BIGINT NOT NULL PRIMARY KEY, name TEXT NOT NULL);",
    );

    let schema_arg = format!("sql:{}", schema_file.path().display());
    let database_arg = format!("db:{url}");

    let output = Command::cargo_bin("pgmold")
        .unwrap()
        .args([
            "apply",
            "--json",
            "--schema",
            &schema_arg,
            "--database",
            &database_arg,
            "--allow-destructive",
        ])
        .output()
        .unwrap();

    let stdout = String::from_utf8(output.stdout.clone()).unwrap();
    let parsed: serde_json::Value = serde_json::from_str(stdout.trim())
        .unwrap_or_else(|e| panic!("stdout is not valid JSON: {e}\nstdout was: {stdout:?}"));

    assert_eq!(
        parsed["success"],
        serde_json::Value::Bool(false),
        "expected success=false in JSON output, got: {parsed}"
    );
    assert!(
        parsed["error"].is_string(),
        "expected an error field in JSON output, got: {parsed}"
    );
    assert!(
        !output.status.success(),
        "expected non-zero exit code, got: {}",
        output.status
    );
}
