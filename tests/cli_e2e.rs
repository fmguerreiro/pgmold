mod common;
use common::*;

use assert_cmd::Command;

#[allow(deprecated)]
fn pgmold() -> Command {
    Command::cargo_bin("pgmold").unwrap()
}

// ── Flag validation (no Docker needed) ──────────────────────────────────────

#[test]
fn no_args_shows_help() {
    let output = pgmold().output().unwrap();

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("Usage") || stderr.contains("pgmold"),
        "expected help text in stderr, got: {stderr:?}"
    );
    assert_eq!(output.status.code(), Some(2));
}

#[test]
fn plan_requires_schema_flag() {
    let output = pgmold()
        .args(["plan", "--database", "db:postgres://localhost/db"])
        .output()
        .unwrap();

    assert!(
        !output.status.success(),
        "expected non-zero exit when --schema is missing"
    );
}

#[test]
fn plan_requires_database_flag() {
    let schema_file = write_sql_temp_file("-- empty schema");
    let schema_arg = format!("sql:{}", schema_file.path().display());

    let output = pgmold()
        .args(["plan", "--schema", &schema_arg])
        .env_remove("PGMOLD_DATABASE_URL")
        .output()
        .unwrap();

    assert!(
        !output.status.success(),
        "expected non-zero exit when --database is missing"
    );
}

#[test]
fn unknown_subcommand_errors() {
    let output = pgmold().args(["foobar"]).output().unwrap();

    assert!(
        !output.status.success(),
        "expected non-zero exit for unknown subcommand"
    );
}

#[test]
fn version_flag_shows_version() {
    let output = pgmold().args(["--version"]).output().unwrap();

    assert!(
        output.status.success(),
        "expected --version to exit 0, got: {}",
        output.status
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("pgmold"),
        "expected version string to contain 'pgmold', got: {stdout:?}"
    );
    assert!(
        stdout.contains(env!("CARGO_PKG_VERSION")),
        "expected version string to contain version number, got: {stdout:?}"
    );
}

// ── Plan command with real DB ────────────────────────────────────────────────

#[tokio::test]
async fn plan_empty_database_empty_schema() {
    let (_container, url) = setup_postgres().await;
    let schema_file = write_sql_temp_file("-- empty schema");
    let schema_arg = format!("sql:{}", schema_file.path().display());
    let database_arg = format!("db:{url}");

    let output = pgmold()
        .args(["plan", "--schema", &schema_arg, "--database", &database_arg])
        .output()
        .unwrap();

    assert!(
        output.status.success(),
        "expected exit 0 for empty schema against empty DB, got: {}",
        output.status
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("No changes required"),
        "expected 'No changes required' in output, got: {stdout:?}"
    );
}

#[tokio::test]
async fn plan_creates_table() {
    let (_container, url) = setup_postgres().await;
    let schema_file = write_sql_temp_file(
        "CREATE TABLE users (id BIGINT NOT NULL PRIMARY KEY, email TEXT NOT NULL);",
    );
    let schema_arg = format!("sql:{}", schema_file.path().display());
    let database_arg = format!("db:{url}");

    let output = pgmold()
        .args(["plan", "--schema", &schema_arg, "--database", &database_arg])
        .output()
        .unwrap();

    assert!(
        output.status.success(),
        "expected exit 0 for plan with new table, got: {}",
        output.status
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("CREATE TABLE"),
        "expected 'CREATE TABLE' in plan output, got: {stdout:?}"
    );
}

#[tokio::test]
async fn plan_json_output_valid() {
    let (_container, url) = setup_postgres().await;
    let schema_file = write_sql_temp_file(
        "CREATE TABLE items (id BIGINT NOT NULL PRIMARY KEY, name TEXT NOT NULL);",
    );
    let schema_arg = format!("sql:{}", schema_file.path().display());
    let database_arg = format!("db:{url}");

    let output = pgmold()
        .args([
            "plan",
            "--json",
            "--schema",
            &schema_arg,
            "--database",
            &database_arg,
        ])
        .output()
        .unwrap();

    assert!(
        output.status.success(),
        "expected exit 0 for plan --json, got: {}",
        output.status
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    let parsed: serde_json::Value = serde_json::from_str(stdout.trim())
        .unwrap_or_else(|e| panic!("stdout is not valid JSON: {e}\nstdout was: {stdout:?}"));

    let statements = parsed["statements"]
        .as_array()
        .unwrap_or_else(|| panic!("expected 'statements' array in JSON output, got: {parsed}"));
    let count = parsed["statement_count"].as_u64().unwrap_or_else(|| {
        panic!("expected 'statement_count' number in JSON output, got: {parsed}")
    });
    assert_eq!(
        count as usize,
        statements.len(),
        "statement_count should match statements array length"
    );
    assert!(
        !statements.is_empty(),
        "expected at least one statement for CREATE TABLE"
    );
}

#[tokio::test]
async fn plan_json_warns_only_when_setting_not_null() {
    let (_container, url) = setup_postgres().await;
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    pool.execute(
        "CREATE TABLE widgets (id integer PRIMARY KEY, name text, description text NOT NULL)",
    )
    .await
    .unwrap();
    pool.execute("INSERT INTO widgets VALUES (1, NULL, 'present')")
        .await
        .unwrap();
    let schema_file = write_sql_temp_file(
        "CREATE TABLE widgets (id integer PRIMARY KEY, name text NOT NULL, description text);",
    );
    let schema_arg = format!("sql:{}", schema_file.path().display());
    let result = pgmold()
        .args(["plan", "--json", "--schema", &schema_arg])
        .env("PGMOLD_DATABASE_URL", &url)
        .assert()
        .success();
    let parsed: serde_json::Value = serde_json::from_slice(&result.get_output().stdout).unwrap();
    let statements = parsed["statements"].as_array().unwrap();
    assert!(statements.iter().any(|s| s
        .as_str()
        .unwrap()
        .contains("ALTER COLUMN \"description\" DROP NOT NULL")));
    let warnings = parsed["migration_warnings"].as_array().unwrap();
    assert_eq!(warnings.len(), 1);
    let warning = warnings[0].as_str().unwrap();
    assert!(warning.contains("public.widgets.name"));
    assert!(warning.contains("fail if existing rows have NULL"));
}

// ── Diff command ─────────────────────────────────────────────────────────────

#[test]
fn diff_identical_schemas() {
    let sql = "CREATE TABLE users (id BIGINT NOT NULL PRIMARY KEY);";
    let schema_a = write_sql_temp_file(sql);
    let schema_b = write_sql_temp_file(sql);
    let from_arg = format!("sql:{}", schema_a.path().display());
    let to_arg = format!("sql:{}", schema_b.path().display());

    let output = pgmold()
        .args(["diff", "--from", &from_arg, "--to", &to_arg])
        .output()
        .unwrap();

    assert!(
        output.status.success(),
        "expected exit 0 for diff of identical schemas, got: {}",
        output.status
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("No differences found"),
        "expected 'No differences found' in output, got: {stdout:?}"
    );
}

#[test]
fn diff_shows_changes() {
    let from_sql = "CREATE TABLE users (id BIGINT NOT NULL PRIMARY KEY);";
    let to_sql = "CREATE TABLE users (id BIGINT NOT NULL PRIMARY KEY, email TEXT NOT NULL);";
    let schema_a = write_sql_temp_file(from_sql);
    let schema_b = write_sql_temp_file(to_sql);
    let from_arg = format!("sql:{}", schema_a.path().display());
    let to_arg = format!("sql:{}", schema_b.path().display());

    let output = pgmold()
        .args(["diff", "--from", &from_arg, "--to", &to_arg])
        .output()
        .unwrap();

    assert!(
        output.status.success(),
        "expected exit 0 for diff showing changes, got: {}",
        output.status
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("ALTER TABLE") || stdout.contains("ADD COLUMN"),
        "expected ALTER TABLE or ADD COLUMN in diff output, got: {stdout:?}"
    );
}

#[test]
fn diff_warns_on_overlong_identifier_in_target() {
    let long = "a".repeat(64);
    let from_sql = "CREATE TABLE users (id BIGINT NOT NULL PRIMARY KEY);";
    let to_sql = format!(
        "CREATE TABLE users (id BIGINT NOT NULL PRIMARY KEY); CREATE INDEX \"{long}\" ON users (id);"
    );
    let schema_a = write_sql_temp_file(from_sql);
    let schema_b = write_sql_temp_file(&to_sql);
    let from_arg = format!("sql:{}", schema_a.path().display());
    let to_arg = format!("sql:{}", schema_b.path().display());

    let output = pgmold()
        .args(["diff", "--from", &from_arg, "--to", &to_arg])
        .output()
        .unwrap();

    assert!(
        output.status.success(),
        "expected exit 0, got: {}",
        output.status
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("warn_identifier_exceeds_namedatalen"),
        "expected identifier warning in diff output, got: {stdout:?}"
    );
}

// ── Dump command ─────────────────────────────────────────────────────────────

#[tokio::test]
async fn dump_empty_database() {
    let (_container, url) = setup_postgres().await;
    let database_arg = format!("db:{url}");

    let output = pgmold()
        .args(["dump", "--database", &database_arg])
        .output()
        .unwrap();

    assert!(
        output.status.success(),
        "expected exit 0 for dump of empty DB, got: {}",
        output.status
    );
}

// ── Drift command ─────────────────────────────────────────────────────────────

#[tokio::test]
async fn drift_no_drift_exit_zero() {
    let (_container, url) = setup_postgres().await;

    let schema_file = write_sql_temp_file(
        "CREATE TABLE widgets (id BIGINT NOT NULL PRIMARY KEY, label TEXT NOT NULL);",
    );
    let schema_arg = format!("sql:{}", schema_file.path().display());
    let database_arg = format!("db:{url}");

    let apply_output = pgmold()
        .args([
            "apply",
            "--schema",
            &schema_arg,
            "--database",
            &database_arg,
        ])
        .output()
        .unwrap();
    assert!(
        apply_output.status.success(),
        "apply should succeed: {}",
        String::from_utf8_lossy(&apply_output.stderr)
    );

    let output = pgmold()
        .args([
            "drift",
            "--schema",
            &schema_arg,
            "--database",
            &database_arg,
        ])
        .output()
        .unwrap();

    assert!(
        output.status.success(),
        "expected exit 0 when schema matches DB, got: {}\nstdout: {}\nstderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
}

#[tokio::test]
async fn drift_detected_exit_nonzero() {
    let (_container, url) = setup_postgres().await;

    let schema_file = write_sql_temp_file(
        "CREATE TABLE orders (id BIGINT NOT NULL PRIMARY KEY, total NUMERIC NOT NULL);",
    );
    let schema_arg = format!("sql:{}", schema_file.path().display());
    let database_arg = format!("db:{url}");

    let output = pgmold()
        .args([
            "drift",
            "--schema",
            &schema_arg,
            "--database",
            &database_arg,
        ])
        .output()
        .unwrap();

    assert!(
        !output.status.success(),
        "expected non-zero exit when drift is detected, got: {}",
        output.status
    );
}
