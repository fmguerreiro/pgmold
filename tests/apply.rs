mod common;
use common::*;
use pgmold::apply::{apply_migration, ApplyOptions};

#[tokio::test]
async fn apply_succeeds_with_valid_schema() {
    let (_container, url) = setup_postgres().await;
    let connection = PgConnection::new(&url).await.unwrap();

    let schema_file = write_sql_temp_file(
        r#"
        CREATE TABLE users (
            id BIGINT NOT NULL PRIMARY KEY,
            email TEXT NOT NULL
        );
        "#,
    );

    let schema_source = schema_file.path().to_str().unwrap().to_string();
    let result = apply_migration(
        &[schema_source],
        &connection,
        ApplyOptions {
            dry_run: false,
            allow_destructive: false,
        },
    )
    .await
    .unwrap();

    assert!(result.applied);
    assert!(!result.operations.is_empty());

    let schema = introspect_schema(&connection, &["public".to_string()], false)
        .await
        .unwrap();
    assert!(schema.tables.contains_key("public.users"));
}

#[tokio::test]
async fn apply_returns_error_on_invalid_sql() {
    let (_container, url) = setup_postgres().await;
    let connection = PgConnection::new(&url).await.unwrap();

    // Create table with a row that has no name value
    sqlx::query("CREATE TABLE users (id INT PRIMARY KEY)")
        .execute(connection.pool())
        .await
        .unwrap();
    sqlx::query("INSERT INTO users (id) VALUES (1)")
        .execute(connection.pool())
        .await
        .unwrap();

    // Target schema adds a NOT NULL column without a DEFAULT — existing row will cause failure
    let schema_file = write_sql_temp_file(
        r#"
        CREATE TABLE users (
            id INT NOT NULL PRIMARY KEY,
            name TEXT NOT NULL
        );
        "#,
    );

    let schema_source = schema_file.path().to_str().unwrap().to_string();
    let result = apply_migration(
        &[schema_source],
        &connection,
        ApplyOptions {
            dry_run: false,
            allow_destructive: false,
        },
    )
    .await;

    assert!(result.is_err(), "Expected Err but got Ok");
}

#[tokio::test]
async fn apply_rolls_back_on_failure() {
    let (_container, url) = setup_postgres().await;
    let connection = PgConnection::new(&url).await.unwrap();

    let setup_file = write_sql_temp_file(
        r#"
        CREATE TABLE table_a (
            id INT NOT NULL PRIMARY KEY,
            value TEXT
        );
        "#,
    );

    let setup_source = setup_file.path().to_str().unwrap().to_string();
    apply_migration(
        &[setup_source],
        &connection,
        ApplyOptions {
            dry_run: false,
            allow_destructive: false,
        },
    )
    .await
    .unwrap();

    // Insert a row so the subsequent NOT NULL column addition fails
    sqlx::query("INSERT INTO table_a (id, value) VALUES (1, 'row1')")
        .execute(connection.pool())
        .await
        .unwrap();

    // Target adds NOT NULL column (will fail due to existing row) AND a new table_b.
    // Because the transaction rolls back, table_b should not persist.
    let target_file = write_sql_temp_file(
        r#"
        CREATE TABLE table_a (
            id INT NOT NULL PRIMARY KEY,
            value TEXT,
            required_field TEXT NOT NULL
        );
        CREATE TABLE table_b (
            id INT NOT NULL PRIMARY KEY
        );
        "#,
    );

    let target_source = target_file.path().to_str().unwrap().to_string();
    let apply_result = apply_migration(
        &[target_source],
        &connection,
        ApplyOptions {
            dry_run: false,
            allow_destructive: false,
        },
    )
    .await;

    assert!(apply_result.is_err(), "Expected Err but got Ok");

    // table_b must not exist — the transaction was rolled back
    let schema = introspect_schema(&connection, &["public".to_string()], false)
        .await
        .unwrap();
    assert!(
        !schema.tables.contains_key("public.table_b"),
        "table_b should not exist after rollback"
    );
}

#[tokio::test]
async fn apply_adds_bigserial_column_and_index_to_existing_table() {
    let (_container, url) = setup_postgres().await;
    let connection = PgConnection::new(&url).await.unwrap();

    sqlx::query(
        r#"
        CREATE TABLE public.test_outbox (
            id BIGINT NOT NULL,
            processed_at TIMESTAMPTZ
        )
        "#,
    )
    .execute(connection.pool())
    .await
    .unwrap();
    sqlx::query(
        r#"
        CREATE INDEX idx_test_outbox_unprocessed
        ON public.test_outbox (id)
        WHERE processed_at IS NULL
        "#,
    )
    .execute(connection.pool())
    .await
    .unwrap();

    let target_sql = r#"
        CREATE TABLE public.test_outbox (
            id BIGINT NOT NULL,
            processed_at TIMESTAMPTZ,
            seq BIGSERIAL
        );

        CREATE INDEX idx_test_outbox_unprocessed
        ON public.test_outbox (seq)
        WHERE processed_at IS NULL;
        "#;
    let target_file = write_sql_temp_file(target_sql);

    let target_source = target_file.path().to_str().unwrap().to_string();
    let result = apply_migration(
        &[target_source],
        &connection,
        ApplyOptions {
            dry_run: false,
            allow_destructive: true,
        },
    )
    .await
    .expect("adding a BIGSERIAL column to an existing table should succeed");

    assert!(result.applied);

    let schema = introspect_schema(&connection, &["public".to_string()], false)
        .await
        .unwrap();
    let table = schema.tables.get("public.test_outbox").unwrap();
    assert!(table.columns.contains_key("seq"));

    let sequence = schema.sequences.get("public.test_outbox_seq_seq").unwrap();
    let owned_by = sequence.owned_by.as_ref().unwrap();
    assert_eq!(owned_by.table_name, "test_outbox");
    assert_eq!(owned_by.column_name, "seq");

    let desired = parse_sql_string(target_sql).unwrap();
    let final_diff = compute_diff(&schema, &desired);
    assert!(
        final_diff.is_empty(),
        "apply should converge, but the remaining diff was: {final_diff:?}"
    );
}

#[tokio::test]
async fn apply_orders_create_sequence_before_nextval_default_add_column() {
    let (_container, url) = setup_postgres().await;
    let connection = PgConnection::new(&url).await.unwrap();

    let setup_file = write_sql_temp_file(
        r#"
        CREATE TABLE t (
            id INT NOT NULL
        );
        "#,
    );
    let setup_source = setup_file.path().to_str().unwrap().to_string();
    apply_migration(
        &[setup_source],
        &connection,
        ApplyOptions {
            dry_run: false,
            allow_destructive: false,
        },
    )
    .await
    .unwrap();

    let target_file = write_sql_temp_file(
        r#"
        CREATE SEQUENCE s;
        CREATE TABLE t (
            id INT NOT NULL,
            c BIGINT DEFAULT nextval('s')
        );
        "#,
    );
    let target_source = target_file.path().to_str().unwrap().to_string();
    let result = apply_migration(
        std::slice::from_ref(&target_source),
        &connection,
        ApplyOptions {
            dry_run: false,
            allow_destructive: false,
        },
    )
    .await
    .unwrap();

    assert!(result.applied);
    let create_sequence_pos = result
        .sql_statements
        .iter()
        .position(|s| s.contains("CREATE SEQUENCE"))
        .expect("CREATE SEQUENCE statement not found");
    let add_column_pos = result
        .sql_statements
        .iter()
        .position(|s| s.contains("ADD COLUMN"))
        .expect("ADD COLUMN statement not found");
    assert!(
        create_sequence_pos < add_column_pos,
        "CREATE SEQUENCE must come before ADD COLUMN: {:#?}",
        result.sql_statements
    );

    let second_result = apply_migration(
        &[target_source],
        &connection,
        ApplyOptions {
            dry_run: false,
            allow_destructive: false,
        },
    )
    .await
    .unwrap();
    assert!(
        second_result.operations.is_empty(),
        "second plan against the same target must be empty: {:#?}",
        second_result.operations
    );
}

#[tokio::test]
async fn apply_orders_create_sequence_before_owned_by_on_existing_column() {
    let (_container, url) = setup_postgres().await;
    let connection = PgConnection::new(&url).await.unwrap();

    let setup_file = write_sql_temp_file(
        r#"
        CREATE TABLE t (
            id INT NOT NULL,
            c BIGINT
        );
        "#,
    );
    let setup_source = setup_file.path().to_str().unwrap().to_string();
    apply_migration(
        &[setup_source],
        &connection,
        ApplyOptions {
            dry_run: false,
            allow_destructive: false,
        },
    )
    .await
    .unwrap();

    let target_file = write_sql_temp_file(
        r#"
        CREATE SEQUENCE s OWNED BY t.c;
        CREATE TABLE t (
            id INT NOT NULL,
            c BIGINT
        );
        "#,
    );
    let target_source = target_file.path().to_str().unwrap().to_string();
    let result = apply_migration(
        std::slice::from_ref(&target_source),
        &connection,
        ApplyOptions {
            dry_run: false,
            allow_destructive: false,
        },
    )
    .await
    .unwrap();

    assert!(result.applied);
    let create_sequence_pos = result
        .sql_statements
        .iter()
        .position(|s| s.contains("CREATE SEQUENCE"))
        .expect("CREATE SEQUENCE statement not found");
    let alter_sequence_pos = result
        .sql_statements
        .iter()
        .position(|s| s.contains("ALTER SEQUENCE") && s.contains("OWNED BY"))
        .expect("ALTER SEQUENCE ... OWNED BY statement not found");
    assert!(
        create_sequence_pos < alter_sequence_pos,
        "CREATE SEQUENCE must come before ALTER SEQUENCE OWNED BY: {:#?}",
        result.sql_statements
    );

    let second_result = apply_migration(
        &[target_source],
        &connection,
        ApplyOptions {
            dry_run: false,
            allow_destructive: false,
        },
    )
    .await
    .unwrap();
    assert!(
        second_result.operations.is_empty(),
        "second plan against the same target must be empty: {:#?}",
        second_result.operations
    );
}

#[tokio::test]
async fn apply_bigserial_column_on_new_table_still_works() {
    let (_container, url) = setup_postgres().await;
    let connection = PgConnection::new(&url).await.unwrap();

    let target_file = write_sql_temp_file(
        r#"
        CREATE TABLE t (
            id INT NOT NULL,
            c BIGSERIAL
        );
        "#,
    );
    let target_source = target_file.path().to_str().unwrap().to_string();
    let result = apply_migration(
        std::slice::from_ref(&target_source),
        &connection,
        ApplyOptions {
            dry_run: false,
            allow_destructive: false,
        },
    )
    .await
    .unwrap();

    assert!(result.applied);

    let second_result = apply_migration(
        &[target_source],
        &connection,
        ApplyOptions {
            dry_run: false,
            allow_destructive: false,
        },
    )
    .await
    .unwrap();
    assert!(
        second_result.operations.is_empty(),
        "second plan against the same target must be empty: {:#?}",
        second_result.operations
    );
}

#[tokio::test]
async fn apply_domain_text_to_integer_rolls_back_and_retries() {
    let (_container, url) = setup_postgres().await;
    let connection = PgConnection::new(&url).await.unwrap();
    let pool = connection.pool();

    sqlx::raw_sql(
        r#"
        CREATE DOMAIN code AS TEXT;
        CREATE TABLE items (
            id INT NOT NULL PRIMARY KEY,
            value code NOT NULL
        );
        INSERT INTO items (id, value) VALUES (1, '0042'), (2, 'bad');
        "#,
    )
    .execute(pool)
    .await
    .unwrap();

    let target_sql = r#"
        CREATE DOMAIN code AS INTEGER;
        CREATE TABLE items (
            id INT NOT NULL PRIMARY KEY,
            value code NOT NULL
        );
        "#;
    let target_file = write_sql_temp_file(target_sql);
    let target_source = target_file.path().to_str().unwrap().to_string();
    let apply = || {
        apply_migration(
            std::slice::from_ref(&target_source),
            &connection,
            ApplyOptions {
                dry_run: false,
                allow_destructive: true,
            },
        )
    };
    let column_types = || {
        sqlx::query_as::<_, (String, String)>(
            "SELECT a.atttypid::regtype::text, t.typbasetype::regtype::text \
             FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid \
             WHERE a.attrelid = 'public.items'::regclass AND a.attname = 'value'",
        )
        .fetch_one(pool)
    };

    let error = apply()
        .await
        .expect_err("invalid integer text must reject the migration");
    assert!(
        error
            .to_string()
            .contains("invalid input syntax for type integer"),
        "expected an invalid integer cast error, got: {error:?}"
    );
    assert_eq!(
        column_types().await.unwrap(),
        ("code".to_string(), "text".to_string())
    );
    let values: Vec<(i32, String)> =
        sqlx::query_as("SELECT id, value::text FROM items ORDER BY id")
            .fetch_all(pool)
            .await
            .unwrap();
    assert_eq!(
        values,
        vec![(1, "0042".to_string()), (2, "bad".to_string())]
    );

    sqlx::query("DELETE FROM items WHERE id = 2")
        .execute(pool)
        .await
        .unwrap();
    apply()
        .await
        .expect("valid integer text should migrate after the failed attempt");

    assert_eq!(
        column_types().await.unwrap(),
        ("code".to_string(), "integer".to_string())
    );
    let value: i32 = sqlx::query_scalar("SELECT value::integer FROM items WHERE id = 1")
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(value, 42);

    let schema = introspect_schema(&connection, &["public".to_string()], false)
        .await
        .unwrap();
    let desired = parse_sql_string(target_sql).unwrap();
    let final_diff = compute_diff(&schema, &desired);
    assert!(
        final_diff.is_empty(),
        "apply should converge, but the remaining diff was: {final_diff:?}"
    );
}

#[tokio::test]
async fn apply_domain_base_type_change_with_dependent_column() {
    let (_container, url) = setup_postgres().await;
    let connection = PgConnection::new(&url).await.unwrap();

    let setup_file = write_sql_temp_file(
        r#"
        CREATE DOMAIN price AS NUMERIC(10, 2);
        CREATE TABLE orders (
            id INT NOT NULL PRIMARY KEY,
            amount price NOT NULL
        );
        "#,
    );
    let setup_source = setup_file.path().to_str().unwrap().to_string();
    apply_migration(
        &[setup_source],
        &connection,
        ApplyOptions {
            dry_run: false,
            allow_destructive: false,
        },
    )
    .await
    .unwrap();

    sqlx::query("INSERT INTO orders (id, amount) VALUES (1, 19.99)")
        .execute(connection.pool())
        .await
        .unwrap();

    let target_sql = r#"
        CREATE DOMAIN price AS NUMERIC(12, 4);
        CREATE TABLE orders (
            id INT NOT NULL PRIMARY KEY,
            amount price NOT NULL
        );
        "#;
    let target_file = write_sql_temp_file(target_sql);

    let target_source = target_file.path().to_str().unwrap().to_string();
    let result = apply_migration(
        &[target_source],
        &connection,
        ApplyOptions {
            dry_run: false,
            allow_destructive: true,
        },
    )
    .await
    .expect("changing a domain's base type while a column depends on it should apply cleanly");

    assert!(result.applied);

    let drop_domain_pos = result
        .sql_statements
        .iter()
        .position(|s| s.contains("DROP DOMAIN"))
        .expect("DROP DOMAIN statement not found");
    let create_domain_pos = result
        .sql_statements
        .iter()
        .position(|s| s.contains("CREATE DOMAIN"))
        .expect("CREATE DOMAIN statement not found");
    let detach_pos = result
        .sql_statements
        .iter()
        .position(|s| s.contains("ALTER COLUMN \"amount\" TYPE NUMERIC(10,2)"))
        .expect("detaching ALTER COLUMN TYPE statement not found");
    let reattach_pos = result
        .sql_statements
        .iter()
        .position(|s| s.contains("ALTER COLUMN \"amount\" TYPE \"public\".\"price\""))
        .expect("reattaching ALTER COLUMN TYPE statement not found");
    assert!(
        detach_pos < drop_domain_pos,
        "amount must be detached from the domain before DROP DOMAIN: {:#?}",
        result.sql_statements
    );
    assert!(
        drop_domain_pos < create_domain_pos,
        "DROP DOMAIN must precede CREATE DOMAIN on a recreate: {:#?}",
        result.sql_statements
    );
    assert!(
        create_domain_pos < reattach_pos,
        "amount must be reattached to the domain only after CREATE DOMAIN: {:#?}",
        result.sql_statements
    );

    let row: (String,) = sqlx::query_as("SELECT amount::text FROM orders WHERE id = 1")
        .fetch_one(connection.pool())
        .await
        .unwrap();
    assert_eq!(row.0, "19.9900");

    let schema = introspect_schema(&connection, &["public".to_string()], false)
        .await
        .unwrap();
    let desired = parse_sql_string(target_sql).unwrap();
    let final_diff = compute_diff(&schema, &desired);
    assert!(
        final_diff.is_empty(),
        "apply should converge, but the remaining diff was: {final_diff:?}"
    );
}
