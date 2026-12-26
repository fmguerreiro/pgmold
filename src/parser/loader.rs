use super::{
    apply_alter_default_privileges, extract_function_references, extract_table_references,
    parse_authorization_statements, parse_sql_structure, topological_sort,
};
use crate::model::{dedup_overlong_identifiers, Schema};
use crate::util::{Result, SchemaError};
use glob::glob;
use sqlparser::ast::AlterDefaultPrivileges;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};

fn extract_schema_dependencies(schema: &Schema) -> HashSet<String> {
    let mut deps = HashSet::new();

    for func in schema.functions.values() {
        for r in extract_function_references(&func.body, &func.schema) {
            deps.insert(r.qualified_name());
        }
        for r in extract_table_references(&func.body, &func.schema) {
            deps.insert(r.qualified_name());
        }
    }

    for view in schema.views.values() {
        for r in extract_table_references(&view.query, &view.schema) {
            deps.insert(r.qualified_name());
        }
        for r in extract_function_references(&view.query, &view.schema) {
            deps.insert(r.qualified_name());
        }
    }

    for trigger in schema.triggers.values() {
        deps.insert(format!(
            "{}.{}",
            trigger.function_schema, trigger.function_name
        ));
        deps.insert(format!("{}.{}", trigger.target_schema, trigger.target_name));
    }

    deps
}

/// Load schemas from multiple sources (files, directories, glob patterns).
/// Returns a merged Schema or error on conflicts.
pub fn load_schema_sources(sources: &[String]) -> Result<Schema> {
    let (mut schema, authorization_sources) = load_schema_structure(sources)?;
    replay_authorization(&mut schema, authorization_sources)?;
    schema.pending_policies = schema.finalize_partial();
    Ok(schema)
}

pub(crate) struct AuthorizationSource {
    pub(crate) sql: String,
    pub(crate) default_privileges: Vec<AlterDefaultPrivileges>,
}

pub(crate) fn load_schema_structure(
    sources: &[String],
) -> Result<(Schema, Vec<AuthorizationSource>)> {
    // Resolve all sources to file paths, deduplicating
    let mut all_files: Vec<PathBuf> = Vec::new();
    let mut seen: BTreeSet<PathBuf> = BTreeSet::new();

    for source in sources {
        let files = resolve_source(source)?;
        for file in files {
            let canonical = file
                .canonicalize()
                .map_err(|e| SchemaError::ParseError(format!("Cannot resolve path: {e}")))?;
            if seen.insert(canonical.clone()) {
                all_files.push(file);
            }
        }
    }

    if all_files.is_empty() {
        return Err(SchemaError::ParseError(
            "No SQL files found in provided sources".to_string(),
        ));
    }

    // Parse all files, tracking file paths for error messages
    let mut file_schemas: Vec<(PathBuf, Schema)> = Vec::new();
    let mut authorization_sources = Vec::new();
    for file in &all_files {
        let content = std::fs::read_to_string(file)
            .map_err(|e| SchemaError::ParseError(format!("Failed to read file: {e}")))?;
        let (schema, default_privileges) = parse_sql_structure(&content)?;
        file_schemas.push((file.clone(), schema));
        authorization_sources.push(AuthorizationSource {
            sql: content,
            default_privileges,
        });
    }

    // Sort files topologically based on dependencies
    file_schemas = topological_sort(
        file_schemas,
        |item| item.0.to_string_lossy().to_string(),
        |item| extract_schema_dependencies(&item.1),
    )
    .map_err(|e| SchemaError::ParseError(format!("Dependency resolution failed: {e}")))?;

    // Merge all schemas with conflict tracking
    let mut merged = Schema::new();
    let mut object_sources: HashMap<String, PathBuf> = HashMap::new();

    for (path, schema) in file_schemas {
        merged.merge_from(schema, |kind, name, already_present| {
            let key = format!("{kind}:{name}");
            if already_present {
                let existing_path = object_sources
                    .get(&key)
                    .expect("observe is called on first insert before any conflict");
                Err(SchemaError::ParseError(format!(
                    "Duplicate {kind} \"{name}\" defined in:\n  - {}\n  - {}",
                    existing_path.display(),
                    path.display()
                )))
            } else {
                object_sources.insert(key, path.clone());
                Ok(())
            }
        })?;
    }

    dedup_overlong_identifiers(&mut merged.overlong_identifiers);

    merged.pending_policies = merged.finalize_partial();
    Ok((merged, authorization_sources))
}

pub(crate) fn replay_authorization(
    schema: &mut Schema,
    sources: Vec<AuthorizationSource>,
) -> Result<()> {
    for source in sources {
        for statement in source.default_privileges {
            apply_alter_default_privileges(statement, schema);
        }
        parse_authorization_statements(&source.sql, schema)?;
    }
    Ok(())
}

/// Resolve a source pattern to a list of SQL file paths.
/// Handles: single files, directories (recursive *.sql), and glob patterns.
fn resolve_source(source: &str) -> Result<Vec<PathBuf>> {
    let path = Path::new(source);

    if path.is_file() {
        return Ok(vec![path.to_path_buf()]);
    }

    if path.is_dir() {
        let pattern = path.join("**/*.sql");
        let pattern_str = pattern.to_str().ok_or_else(|| {
            SchemaError::ParseError(format!(
                "Path contains invalid UTF-8: {}",
                pattern.display()
            ))
        })?;
        return resolve_glob(pattern_str);
    }

    resolve_glob(source)
}

fn resolve_glob(pattern: &str) -> Result<Vec<PathBuf>> {
    let entries =
        glob(pattern).map_err(|e| SchemaError::ParseError(format!("Invalid glob pattern: {e}")))?;

    let mut files: Vec<PathBuf> = Vec::new();
    for entry in entries {
        let path = entry.map_err(|e| SchemaError::ParseError(format!("Glob error: {e}")))?;
        if path.is_file() {
            files.push(path);
        }
    }

    if files.is_empty() {
        return Err(SchemaError::ParseError(format!(
            "No SQL files found matching pattern: {pattern}"
        )));
    }

    files.sort();
    Ok(files)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::TempDir;

    /// Test helper: Merge two schemas, erroring on conflicts.
    fn merge_schema(
        mut base: Schema,
        other: Schema,
        base_path: &Path,
        other_path: &Path,
    ) -> Result<Schema> {
        for (name, table) in other.tables {
            if base.tables.contains_key(&name) {
                return Err(SchemaError::ParseError(format!(
                    "Duplicate table \"{}\" defined in:\n  - {}\n  - {}",
                    name,
                    base_path.display(),
                    other_path.display()
                )));
            }
            base.tables.insert(name, table);
        }

        for (name, enum_type) in other.enums {
            if base.enums.contains_key(&name) {
                return Err(SchemaError::ParseError(format!(
                    "Duplicate enum \"{}\" defined in:\n  - {}\n  - {}",
                    name,
                    base_path.display(),
                    other_path.display()
                )));
            }
            base.enums.insert(name, enum_type);
        }

        for (sig, func) in other.functions {
            if base.functions.contains_key(&sig) {
                return Err(SchemaError::ParseError(format!(
                    "Duplicate function \"{}\" defined in:\n  - {}\n  - {}",
                    sig,
                    base_path.display(),
                    other_path.display()
                )));
            }
            base.functions.insert(sig, func);
        }

        Ok(base)
    }

    #[test]
    fn resolve_single_file() {
        let dir = TempDir::new().unwrap();
        let file = dir.path().join("schema.sql");
        fs::write(&file, "CREATE TABLE t (id INT);").unwrap();

        let result = resolve_source(file.to_str().unwrap()).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0], file);
    }

    #[test]
    fn resolve_directory_finds_sql_files() {
        let dir = TempDir::new().unwrap();
        fs::write(dir.path().join("a.sql"), "CREATE TABLE a (id INT);").unwrap();
        fs::write(dir.path().join("b.sql"), "CREATE TABLE b (id INT);").unwrap();
        fs::write(dir.path().join("readme.txt"), "not sql").unwrap();

        let result = resolve_source(dir.path().to_str().unwrap()).unwrap();
        assert_eq!(result.len(), 2);
        assert!(result.iter().all(|p| p.extension().unwrap() == "sql"));
    }

    #[test]
    fn resolve_directory_recursive() {
        let dir = TempDir::new().unwrap();
        fs::create_dir(dir.path().join("subdir")).unwrap();
        fs::write(dir.path().join("root.sql"), "CREATE TABLE r (id INT);").unwrap();
        fs::write(
            dir.path().join("subdir/nested.sql"),
            "CREATE TABLE n (id INT);",
        )
        .unwrap();

        let result = resolve_source(dir.path().to_str().unwrap()).unwrap();
        assert_eq!(result.len(), 2);
    }

    #[test]
    fn resolve_glob_pattern() {
        let dir = TempDir::new().unwrap();
        fs::write(dir.path().join("users.sql"), "CREATE TABLE users (id INT);").unwrap();
        fs::write(dir.path().join("posts.sql"), "CREATE TABLE posts (id INT);").unwrap();

        let pattern = format!("{}/*.sql", dir.path().display());
        let result = resolve_source(&pattern).unwrap();
        assert_eq!(result.len(), 2);
    }

    #[test]
    fn comment_on_in_separate_file_applies_to_function() {
        let dir = TempDir::new().unwrap();
        fs::write(
            dir.path().join("0_func.sql"),
            "CREATE FUNCTION foo() RETURNS void LANGUAGE sql AS $$ SELECT 1 $$;",
        )
        .unwrap();
        fs::write(
            dir.path().join("1_tags.sql"),
            "COMMENT ON FUNCTION foo() IS E'@name fooTag';",
        )
        .unwrap();

        let result = load_schema_sources(&[dir.path().to_string_lossy().into_owned()]).unwrap();
        let func = result
            .functions
            .get("public.foo()")
            .expect("function should merge");
        assert_eq!(func.comment.as_deref(), Some("@name fooTag"));
    }

    #[test]
    fn merged_sources_carry_overlong_identifiers_from_every_file() {
        let dir = TempDir::new().unwrap();
        let long_a = "a".repeat(64);
        let long_b = "b".repeat(64);
        fs::write(
            dir.path().join("0_a.sql"),
            format!("CREATE TABLE \"{long_a}\" (id INT);"),
        )
        .unwrap();
        fs::write(
            dir.path().join("1_b.sql"),
            format!("CREATE TABLE \"{long_b}\" (id INT);"),
        )
        .unwrap();

        let result = load_schema_sources(&[dir.path().to_string_lossy().into_owned()]).unwrap();

        let mut names: Vec<&str> = result
            .overlong_identifiers
            .iter()
            .map(|o| o.name.as_str())
            .collect();
        names.sort_unstable();
        assert_eq!(names, vec![long_a.as_str(), long_b.as_str()]);
    }

    #[test]
    fn directory_authorization_follows_file_order() {
        let dir = TempDir::new().unwrap();
        fs::write(
            dir.path().join("0_table.sql"),
            "CREATE TABLE public.t (id INT);",
        )
        .unwrap();
        fs::write(
            dir.path().join("1_revoke.sql"),
            "REVOKE SELECT ON public.t FROM reader;",
        )
        .unwrap();
        fs::write(
            dir.path().join("2_grant.sql"),
            "GRANT SELECT ON public.t TO reader;",
        )
        .unwrap();

        let schema = load_schema_sources(&[dir.path().to_string_lossy().into_owned()]).unwrap();
        assert!(schema.tables["public.t"]
            .grants
            .iter()
            .any(|grant| grant.grantee == "reader"));
    }

    #[test]
    fn single_sql_file_keeps_aggregate() {
        let dir = TempDir::new().unwrap();
        fs::write(
            dir.path().join("agg.sql"),
            "CREATE FUNCTION public.sum_sfunc(bigint, bigint) RETURNS bigint LANGUAGE sql AS $$ SELECT $1 + $2 $$;\n\
             CREATE AGGREGATE public.mysum(bigint) (SFUNC = public.sum_sfunc, STYPE = bigint, INITCOND = '0');",
        )
        .unwrap();

        let result = load_schema_sources(&[dir.path().to_string_lossy().into_owned()]).unwrap();
        assert_eq!(result.aggregates.len(), 1);
    }

    #[test]
    fn single_sql_file_keeps_default_privileges() {
        let dir = TempDir::new().unwrap();
        fs::write(
            dir.path().join("privileges.sql"),
            "CREATE SCHEMA IF NOT EXISTS app;\n\
             ALTER DEFAULT PRIVILEGES IN SCHEMA app GRANT SELECT ON TABLES TO PUBLIC;",
        )
        .unwrap();

        let result = load_schema_sources(&[dir.path().to_string_lossy().into_owned()]).unwrap();
        assert_eq!(result.default_privileges.len(), 1);
    }

    #[test]
    fn servers_merge_across_multiple_files() {
        let dir = TempDir::new().unwrap();
        fs::write(
            dir.path().join("0_a.sql"),
            "CREATE SERVER server_a FOREIGN DATA WRAPPER postgres_fdw;",
        )
        .unwrap();
        fs::write(
            dir.path().join("1_b.sql"),
            "CREATE SERVER server_b FOREIGN DATA WRAPPER postgres_fdw;",
        )
        .unwrap();

        let result = load_schema_sources(&[dir.path().to_string_lossy().into_owned()]).unwrap();
        let mut names: Vec<&str> = result.servers.keys().map(String::as_str).collect();
        names.sort_unstable();
        assert_eq!(names, vec!["server_a", "server_b"]);
    }

    #[test]
    fn duplicate_table_across_files_reports_both_paths() {
        let dir = TempDir::new().unwrap();
        let file_a = dir.path().join("0_a.sql");
        let file_b = dir.path().join("1_b.sql");
        fs::write(&file_a, "CREATE TABLE public.users (id INT);").unwrap();
        fs::write(&file_b, "CREATE TABLE public.users (id INT);").unwrap();

        let result = load_schema_sources(&[dir.path().to_string_lossy().into_owned()]);
        let err = result.unwrap_err().to_string();
        assert!(err.contains(&file_a.display().to_string()), "{err}");
        assert!(err.contains(&file_b.display().to_string()), "{err}");
    }

    #[test]
    fn resolve_empty_pattern_errors() {
        let dir = TempDir::new().unwrap();
        let pattern = format!("{}/*.sql", dir.path().display());
        let result = resolve_source(&pattern);
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("No SQL files found"));
    }

    #[test]
    fn merge_schemas_no_conflict() {
        let mut base = Schema::new();
        base.tables.insert(
            "users".to_string(),
            crate::model::Table {
                name: "users".to_string(),
                schema: "public".to_string(),
                columns: std::collections::BTreeMap::new(),
                column_order: Vec::new(),
                indexes: Vec::new(),
                primary_key: None,
                foreign_keys: Vec::new(),
                check_constraints: Vec::new(),
                exclusion_constraints: Vec::new(),
                comment: None,
                row_level_security: false,
                force_row_level_security: false,
                policies: Vec::new(),
                rules: Vec::new(),
                partition_by: None,

                owner: None,
                grants: Vec::new(),
            },
        );

        let mut other = Schema::new();
        other.tables.insert(
            "posts".to_string(),
            crate::model::Table {
                name: "posts".to_string(),
                schema: "public".to_string(),
                columns: std::collections::BTreeMap::new(),
                column_order: Vec::new(),
                indexes: Vec::new(),
                primary_key: None,
                foreign_keys: Vec::new(),
                check_constraints: Vec::new(),
                exclusion_constraints: Vec::new(),
                comment: None,
                row_level_security: false,
                force_row_level_security: false,
                policies: Vec::new(),
                rules: Vec::new(),
                partition_by: None,

                owner: None,
                grants: Vec::new(),
            },
        );

        let result = merge_schema(base, other, Path::new("a.sql"), Path::new("b.sql"));
        assert!(result.is_ok());
        let merged = result.unwrap();
        assert_eq!(merged.tables.len(), 2);
        assert!(merged.tables.contains_key("users"));
        assert!(merged.tables.contains_key("posts"));
    }

    #[test]
    fn merge_schemas_duplicate_table_errors() {
        let mut base = Schema::new();
        base.tables.insert(
            "users".to_string(),
            crate::model::Table {
                name: "users".to_string(),
                schema: "public".to_string(),
                columns: std::collections::BTreeMap::new(),
                column_order: Vec::new(),
                indexes: Vec::new(),
                primary_key: None,
                foreign_keys: Vec::new(),
                check_constraints: Vec::new(),
                exclusion_constraints: Vec::new(),
                comment: None,
                row_level_security: false,
                force_row_level_security: false,
                policies: Vec::new(),
                rules: Vec::new(),
                partition_by: None,

                owner: None,
                grants: Vec::new(),
            },
        );

        let mut other = Schema::new();
        other.tables.insert(
            "users".to_string(),
            crate::model::Table {
                name: "users".to_string(),
                schema: "public".to_string(),
                columns: std::collections::BTreeMap::new(),
                column_order: Vec::new(),
                indexes: Vec::new(),
                primary_key: None,
                foreign_keys: Vec::new(),
                check_constraints: Vec::new(),
                exclusion_constraints: Vec::new(),
                comment: None,
                row_level_security: false,
                force_row_level_security: false,
                policies: Vec::new(),
                rules: Vec::new(),
                partition_by: None,

                owner: None,
                grants: Vec::new(),
            },
        );

        let result = merge_schema(base, other, Path::new("a.sql"), Path::new("b.sql"));
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("users"));
        assert!(err.contains("a.sql"));
        assert!(err.contains("b.sql"));
    }

    #[test]
    fn merge_schemas_duplicate_enum_errors() {
        let mut base = Schema::new();
        base.enums.insert(
            "status".to_string(),
            crate::model::EnumType {
                name: "status".to_string(),
                schema: "public".to_string(),
                values: vec!["active".to_string()],

                owner: None,
                grants: Vec::new(),
                comment: None,
            },
        );

        let mut other = Schema::new();
        other.enums.insert(
            "status".to_string(),
            crate::model::EnumType {
                name: "status".to_string(),
                schema: "public".to_string(),
                values: vec!["inactive".to_string()],

                owner: None,
                grants: Vec::new(),
                comment: None,
            },
        );

        let result = merge_schema(base, other, Path::new("a.sql"), Path::new("b.sql"));
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("status"));
    }

    #[test]
    fn merge_schemas_duplicate_function_errors() {
        let mut base = Schema::new();
        base.functions.insert(
            "my_func()".to_string(),
            crate::model::Function {
                name: "my_func".to_string(),
                schema: "public".to_string(),
                arguments: Vec::new(),
                return_type: "void".to_string(),
                language: "sql".to_string(),
                body: "SELECT 1".to_string(),
                volatility: crate::model::Volatility::Volatile,
                security: crate::model::SecurityType::Invoker,
                config_params: vec![],
                owner: None,
                grants: Vec::new(),
                comment: None,
            },
        );

        let mut other = Schema::new();
        other.functions.insert(
            "my_func()".to_string(),
            crate::model::Function {
                name: "my_func".to_string(),
                schema: "public".to_string(),
                arguments: Vec::new(),
                return_type: "void".to_string(),
                language: "sql".to_string(),
                body: "SELECT 2".to_string(),
                volatility: crate::model::Volatility::Volatile,
                security: crate::model::SecurityType::Invoker,
                config_params: vec![],
                owner: None,
                grants: Vec::new(),
                comment: None,
            },
        );

        let result = merge_schema(base, other, Path::new("a.sql"), Path::new("b.sql"));
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("my_func"));
    }

    #[test]
    fn load_multiple_files() {
        let dir = TempDir::new().unwrap();
        fs::write(
            dir.path().join("enums.sql"),
            "CREATE TYPE status AS ENUM ('active', 'inactive');",
        )
        .unwrap();
        fs::write(
            dir.path().join("users.sql"),
            "CREATE TABLE users (id BIGINT PRIMARY KEY, status status);",
        )
        .unwrap();

        let sources = vec![format!("{}/*.sql", dir.path().display())];
        let schema = load_schema_sources(&sources).unwrap();

        assert_eq!(schema.enums.len(), 1);
        assert!(schema.enums.contains_key("public.status"));
        assert_eq!(schema.tables.len(), 1);
        assert!(schema.tables.contains_key("public.users"));
    }

    #[test]
    fn load_detects_conflicts_across_files() {
        let dir = TempDir::new().unwrap();
        fs::write(dir.path().join("a.sql"), "CREATE TABLE users (id INT);").unwrap();
        fs::write(dir.path().join("b.sql"), "CREATE TABLE users (name TEXT);").unwrap();

        let sources = vec![format!("{}/*.sql", dir.path().display())];
        let result = load_schema_sources(&sources);

        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("Duplicate table"));
    }

    #[test]
    fn load_merges_triggers() {
        // Bug: triggers were not being merged from file schemas to the merged schema
        let dir = TempDir::new().unwrap();
        fs::write(
            dir.path().join("functions.sql"),
            r#"
CREATE FUNCTION auth.on_auth_user_created() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;
"#,
        )
        .unwrap();
        fs::write(
            dir.path().join("triggers.sql"),
            r#"
CREATE TRIGGER "on_auth_user_created" AFTER INSERT ON "auth"."users" FOR EACH ROW EXECUTE FUNCTION "auth"."on_auth_user_created"();
"#,
        )
        .unwrap();

        let sources = vec![format!("{}/*.sql", dir.path().display())];
        let schema = load_schema_sources(&sources).unwrap();

        assert_eq!(
            schema.triggers.len(),
            1,
            "Should have loaded 1 trigger, but got triggers: {:?}",
            schema.triggers.keys().collect::<Vec<_>>()
        );
        assert!(schema
            .triggers
            .contains_key("auth.users.on_auth_user_created"));
    }

    #[test]
    fn load_merges_views() {
        let dir = TempDir::new().unwrap();
        fs::write(
            dir.path().join("tables.sql"),
            "CREATE TABLE users (id INT, name TEXT);",
        )
        .unwrap();
        fs::write(
            dir.path().join("views.sql"),
            "CREATE VIEW active_users AS SELECT id, name FROM users WHERE id > 0;",
        )
        .unwrap();

        let sources = vec![format!("{}/*.sql", dir.path().display())];
        let schema = load_schema_sources(&sources).unwrap();

        assert_eq!(schema.views.len(), 1);
        assert!(schema.views.contains_key("public.active_users"));
    }

    #[test]
    fn load_merges_extensions() {
        let dir = TempDir::new().unwrap();
        fs::write(
            dir.path().join("extensions.sql"),
            "CREATE EXTENSION pgcrypto;",
        )
        .unwrap();
        fs::write(dir.path().join("other.sql"), "CREATE EXTENSION uuid_ossp;").unwrap();

        let sources = vec![format!("{}/*.sql", dir.path().display())];
        let schema = load_schema_sources(&sources).unwrap();

        assert_eq!(schema.extensions.len(), 2);
        assert!(schema.extensions.contains_key("pgcrypto"));
        assert!(schema.extensions.contains_key("uuid_ossp"));
    }

    #[test]
    fn load_merges_domains() {
        let dir = TempDir::new().unwrap();
        fs::write(
            dir.path().join("domains.sql"),
            "CREATE DOMAIN email AS TEXT CHECK (VALUE ~ '@');",
        )
        .unwrap();

        let sources = vec![format!("{}/*.sql", dir.path().display())];
        let schema = load_schema_sources(&sources).unwrap();

        assert_eq!(schema.domains.len(), 1);
        assert!(schema.domains.contains_key("public.email"));
    }

    #[test]
    fn default_privileges_replay_in_source_order() {
        let dir = TempDir::new().unwrap();
        let grant_path = dir.path().join("grant.sql");
        let revoke_path = dir.path().join("revoke.sql");
        fs::write(
            &grant_path,
            "ALTER DEFAULT PRIVILEGES FOR ROLE owner GRANT SELECT ON TABLES TO reader;",
        )
        .unwrap();
        fs::write(
            &revoke_path,
            "ALTER DEFAULT PRIVILEGES FOR ROLE owner REVOKE SELECT ON TABLES FROM reader;",
        )
        .unwrap();

        let sources = vec![
            grant_path.display().to_string(),
            revoke_path.display().to_string(),
        ];
        let schema = load_schema_sources(&sources).unwrap();
        assert!(schema.default_privileges.is_empty());
    }

    #[test]
    fn load_merges_sequences() {
        let dir = TempDir::new().unwrap();
        fs::write(
            dir.path().join("sequences.sql"),
            "CREATE SEQUENCE user_id_seq;",
        )
        .unwrap();

        let sources = vec![format!("{}/*.sql", dir.path().display())];
        let schema = load_schema_sources(&sources).unwrap();

        assert_eq!(schema.sequences.len(), 1);
        assert!(schema.sequences.contains_key("public.user_id_seq"));
    }

    #[test]
    fn load_merges_all_schema_types() {
        // Comprehensive test to ensure all schema types are merged
        let dir = TempDir::new().unwrap();
        fs::write(
            dir.path().join("00_schemas.sql"),
            "CREATE SCHEMA IF NOT EXISTS auth;",
        )
        .unwrap();
        fs::write(
            dir.path().join("01_extensions.sql"),
            "CREATE EXTENSION pgcrypto;",
        )
        .unwrap();
        fs::write(
            dir.path().join("02_domains.sql"),
            "CREATE DOMAIN email AS TEXT;",
        )
        .unwrap();
        fs::write(
            dir.path().join("03_enums.sql"),
            "CREATE TYPE status AS ENUM ('active', 'inactive');",
        )
        .unwrap();
        fs::write(
            dir.path().join("04_sequences.sql"),
            "CREATE SEQUENCE counter_seq;",
        )
        .unwrap();
        fs::write(
            dir.path().join("05_tables.sql"),
            "CREATE TABLE users (id INT PRIMARY KEY, email email, status status);",
        )
        .unwrap();
        fs::write(
            dir.path().join("06_functions.sql"),
            "CREATE FUNCTION my_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$;",
        )
        .unwrap();
        fs::write(
            dir.path().join("07_views.sql"),
            "CREATE VIEW active_users AS SELECT id FROM users;",
        )
        .unwrap();
        fs::write(
            dir.path().join("08_triggers.sql"),
            r#"CREATE TRIGGER user_audit AFTER INSERT ON users FOR EACH ROW EXECUTE FUNCTION my_fn();"#,
        )
        .unwrap();

        let sources = vec![format!("{}/*.sql", dir.path().display())];
        let schema = load_schema_sources(&sources).unwrap();

        assert_eq!(schema.schemas.len(), 1, "Should have 1 schema");
        assert!(
            schema.schemas.contains_key("auth"),
            "Should have auth schema"
        );
        assert_eq!(schema.extensions.len(), 1, "Should have 1 extension");
        assert_eq!(schema.domains.len(), 1, "Should have 1 domain");
        assert_eq!(schema.enums.len(), 1, "Should have 1 enum");
        assert_eq!(schema.sequences.len(), 1, "Should have 1 sequence");
        assert_eq!(schema.tables.len(), 1, "Should have 1 table");
        assert_eq!(schema.functions.len(), 1, "Should have 1 function");
        assert_eq!(schema.views.len(), 1, "Should have 1 view");
        assert_eq!(schema.triggers.len(), 1, "Should have 1 trigger");
    }

    #[test]
    fn load_merges_policies_across_files() {
        // Bug fix: policies in separate files should be associated with tables
        let temp = TempDir::new().unwrap();

        // Tables defined in one file
        fs::write(
            temp.path().join("tables.sql"),
            r#"
            CREATE TABLE users (id BIGINT PRIMARY KEY, role TEXT);
            ALTER TABLE users ENABLE ROW LEVEL SECURITY;
        "#,
        )
        .unwrap();

        // Policies defined in a separate file
        fs::write(
            temp.path().join("policies.sql"),
            r#"
            CREATE POLICY admin_policy ON users FOR ALL TO "authenticated" USING (true);
            CREATE POLICY user_select ON users FOR SELECT USING (id > 0);
        "#,
        )
        .unwrap();

        let sources = vec![format!("{}/*.sql", temp.path().display())];
        let schema = load_schema_sources(&sources).unwrap();

        let table = schema.tables.get("public.users").unwrap();
        assert_eq!(
            table.policies.len(),
            2,
            "Both policies from separate file should be associated with table"
        );

        let names: Vec<&str> = table.policies.iter().map(|p| p.name.as_str()).collect();
        assert!(names.contains(&"admin_policy"));
        assert!(names.contains(&"user_select"));
    }

    #[test]
    fn load_defers_orphan_policy_in_cross_file() {
        // Orphan policies are deferred (kept as pending_policies) so they can be
        // resolved at the provider level when merging across schema sources.
        let temp = TempDir::new().unwrap();

        fs::write(
            temp.path().join("tables.sql"),
            r#"
            CREATE TABLE users (id BIGINT PRIMARY KEY);
        "#,
        )
        .unwrap();

        // Policy references a table that doesn't exist in this source
        fs::write(
            temp.path().join("policies.sql"),
            r#"
            CREATE POLICY orphan_policy ON nonexistent_table FOR ALL USING (true);
        "#,
        )
        .unwrap();

        let sources = vec![format!("{}/*.sql", temp.path().display())];
        let result = load_schema_sources(&sources).unwrap();
        assert_eq!(result.pending_policies.len(), 1);
        assert_eq!(result.pending_policies[0].name, "orphan_policy");
        assert_eq!(result.pending_policies[0].table, "nonexistent_table");
    }

    #[test]
    fn cross_file_ownership_resolution() {
        let temp = TempDir::new().unwrap();

        // Table defined in one file
        fs::write(
            temp.path().join("01_tables.sql"),
            r#"
            CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT);
            CREATE VIEW user_emails AS SELECT email FROM users;
            CREATE SEQUENCE user_id_seq;
            CREATE TYPE user_status AS ENUM ('active', 'inactive');
            CREATE DOMAIN email_address AS TEXT;
            CREATE FUNCTION get_user() RETURNS void LANGUAGE sql AS $$ SELECT 1; $$;
        "#,
        )
        .unwrap();

        // Ownership defined in separate file
        fs::write(
            temp.path().join("02_ownership.sql"),
            r#"
            ALTER TABLE users OWNER TO app_owner;
            ALTER VIEW user_emails OWNER TO view_owner;
            ALTER SEQUENCE user_id_seq OWNER TO seq_owner;
            ALTER TYPE user_status OWNER TO type_owner;
            ALTER DOMAIN email_address OWNER TO domain_owner;
            ALTER FUNCTION get_user() OWNER TO func_owner;
        "#,
        )
        .unwrap();

        let sources = vec![format!("{}/*.sql", temp.path().display())];
        let schema = load_schema_sources(&sources).unwrap();

        // Verify cross-file ownership was applied
        let table = schema.tables.get("public.users").unwrap();
        assert_eq!(
            table.owner,
            Some("app_owner".to_string()),
            "Table owner should be applied from separate file"
        );

        let view = schema.views.get("public.user_emails").unwrap();
        assert_eq!(
            view.owner,
            Some("view_owner".to_string()),
            "View owner should be applied from separate file"
        );

        let seq = schema.sequences.get("public.user_id_seq").unwrap();
        assert_eq!(
            seq.owner,
            Some("seq_owner".to_string()),
            "Sequence owner should be applied from separate file"
        );

        let enum_type = schema.enums.get("public.user_status").unwrap();
        assert_eq!(
            enum_type.owner,
            Some("type_owner".to_string()),
            "Enum owner should be applied from separate file"
        );

        let domain = schema.domains.get("public.email_address").unwrap();
        assert_eq!(
            domain.owner,
            Some("domain_owner".to_string()),
            "Domain owner should be applied from separate file"
        );

        let func = schema.functions.get("public.get_user()").unwrap();
        assert_eq!(
            func.owner,
            Some("func_owner".to_string()),
            "Function owner should be applied from separate file"
        );
    }

    #[test]
    fn language_sql_functions_ordered_by_dependencies() {
        // Regression test for GitHub issue:
        // LANGUAGE sql functions are validated at CREATE time, so dependencies
        // must be created first regardless of alphabetical file ordering.
        //
        // This test verifies:
        // 1. is_admin() depends on is_admin_jwt()
        // 2. Files are named to fail with alphabetical ordering:
        //    - is_admin.sql < is_admin_jwt.sql alphabetically
        //    - But is_admin_jwt() must be created FIRST
        // 3. Topological sort resolves this correctly

        let temp = TempDir::new().unwrap();

        // File that would come FIRST alphabetically
        fs::write(
            temp.path().join("is_admin.sql"),
            r#"
            CREATE OR REPLACE FUNCTION auth.is_admin() RETURNS boolean
            LANGUAGE sql
            STABLE
            AS $$
                SELECT auth.is_admin_jwt()
            $$;
        "#,
        )
        .unwrap();

        // File that would come SECOND alphabetically but must be created FIRST
        fs::write(
            temp.path().join("is_admin_jwt.sql"),
            r#"
            CREATE SCHEMA IF NOT EXISTS auth;

            CREATE OR REPLACE FUNCTION auth.is_admin_jwt() RETURNS boolean
            LANGUAGE sql
            STABLE
            AS $$
                SELECT true
            $$;
        "#,
        )
        .unwrap();

        let sources = vec![format!("{}/*.sql", temp.path().display())];
        let result = load_schema_sources(&sources);

        // Should succeed - topological sort ensures is_admin_jwt is loaded first
        assert!(
            result.is_ok(),
            "Topological sort should resolve function dependencies. Error: {:?}",
            result.err()
        );

        let schema = result.unwrap();

        // Verify both functions were loaded
        assert!(
            schema.functions.contains_key("auth.is_admin()"),
            "is_admin() should be loaded"
        );
        assert!(
            schema.functions.contains_key("auth.is_admin_jwt()"),
            "is_admin_jwt() should be loaded"
        );
    }

    #[test]
    fn cross_file_grant_resolution() {
        let temp = TempDir::new().unwrap();

        fs::write(
            temp.path().join("01_tables.sql"),
            r#"
            CREATE TABLE "mrv"."Farm" (id INTEGER PRIMARY KEY, name TEXT);
            CREATE VIEW "mrv"."active_farms" AS SELECT * FROM "mrv"."Farm" WHERE id > 0;
            CREATE SEQUENCE "mrv"."farm_id_seq";
            CREATE FUNCTION "mrv"."get_farm"() RETURNS void LANGUAGE sql AS $$ SELECT 1; $$;
            CREATE SCHEMA IF NOT EXISTS mrv;
            CREATE TYPE "mrv"."farm_status" AS ENUM ('active', 'inactive');
        "#,
        )
        .unwrap();

        fs::write(
            temp.path().join("02_grants.sql"),
            r#"
            GRANT ALL ON TABLE "mrv"."Farm" TO service_role;
            GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE "mrv"."Farm" TO authenticated;
            GRANT SELECT ON "mrv"."active_farms" TO authenticated;
            GRANT USAGE ON SEQUENCE "mrv"."farm_id_seq" TO authenticated;
            GRANT EXECUTE ON FUNCTION "mrv"."get_farm"() TO authenticated;
            GRANT USAGE ON SCHEMA mrv TO authenticated;
            GRANT USAGE ON TYPE "mrv"."farm_status" TO authenticated;
        "#,
        )
        .unwrap();

        let sources = vec![format!("{}/*.sql", temp.path().display())];
        let schema = load_schema_sources(&sources).unwrap();

        let table = schema.tables.get("mrv.Farm").unwrap();
        assert_eq!(
            table.grants.len(),
            2,
            "Table should have 2 grants from separate file, got: {:?}",
            table.grants
        );
        let grantees: Vec<&str> = table.grants.iter().map(|g| g.grantee.as_str()).collect();
        assert!(grantees.contains(&"service_role"));
        assert!(grantees.contains(&"authenticated"));

        let view = schema.views.get("mrv.active_farms").unwrap();
        assert_eq!(
            view.grants.len(),
            1,
            "View should have 1 grant from separate file"
        );
        assert_eq!(view.grants[0].grantee, "authenticated");

        let seq = schema.sequences.get("mrv.farm_id_seq").unwrap();
        assert_eq!(
            seq.grants.len(),
            1,
            "Sequence should have 1 grant from separate file"
        );

        let func = schema.functions.get("mrv.get_farm()").unwrap();
        assert_eq!(
            func.grants.len(),
            1,
            "Function should have 1 grant from separate file"
        );

        let mrv_schema = schema.schemas.get("mrv").unwrap();
        assert_eq!(
            mrv_schema.grants.len(),
            1,
            "Schema should have 1 grant from separate file"
        );

        let enum_type = schema.enums.get("mrv.farm_status").unwrap();
        assert_eq!(
            enum_type.grants.len(),
            1,
            "Enum type should have 1 grant from separate file"
        );
    }

    #[test]
    fn cross_file_revoke_resolution() {
        let temp = TempDir::new().unwrap();

        fs::write(
            temp.path().join("01_tables.sql"),
            r#"
            CREATE TABLE users (id INTEGER PRIMARY KEY);
            GRANT SELECT, INSERT, DELETE ON TABLE users TO app_user;
        "#,
        )
        .unwrap();

        fs::write(
            temp.path().join("02_revokes.sql"),
            r#"
            REVOKE DELETE ON TABLE users FROM app_user;
        "#,
        )
        .unwrap();

        let sources = vec![format!("{}/*.sql", temp.path().display())];
        let schema = load_schema_sources(&sources).unwrap();

        let table = schema.tables.get("public.users").unwrap();
        assert_eq!(table.grants.len(), 1);
        let grant = &table.grants[0];
        assert_eq!(grant.grantee, "app_user");
        assert!(grant.privileges.contains(&crate::model::Privilege::Select));
        assert!(grant.privileges.contains(&crate::model::Privilege::Insert));
        assert!(
            !grant.privileges.contains(&crate::model::Privilege::Delete),
            "DELETE should have been revoked by cross-file REVOKE"
        );
    }

    #[test]
    fn cross_file_revoke_non_table_types() {
        let temp = TempDir::new().unwrap();

        fs::write(
            temp.path().join("01_objects.sql"),
            r#"
            CREATE SCHEMA IF NOT EXISTS app;
            CREATE SEQUENCE "app"."counter_seq";
            CREATE FUNCTION "app"."do_thing"() RETURNS void LANGUAGE sql AS $$ SELECT 1; $$;
            CREATE TYPE "app"."status" AS ENUM ('active', 'inactive');

            GRANT USAGE, CREATE ON SCHEMA app TO api_user;
            GRANT USAGE, SELECT ON SEQUENCE "app"."counter_seq" TO api_user;
            GRANT EXECUTE ON FUNCTION "app"."do_thing"() TO api_user;
            GRANT USAGE ON TYPE "app"."status" TO api_user;
        "#,
        )
        .unwrap();

        fs::write(
            temp.path().join("02_revokes.sql"),
            r#"
            REVOKE CREATE ON SCHEMA app FROM api_user;
            REVOKE SELECT ON SEQUENCE "app"."counter_seq" FROM api_user;
        "#,
        )
        .unwrap();

        let sources = vec![format!("{}/*.sql", temp.path().display())];
        let schema = load_schema_sources(&sources).unwrap();

        let app_schema = schema.schemas.get("app").unwrap();
        assert_eq!(app_schema.grants.len(), 1);
        assert!(app_schema.grants[0]
            .privileges
            .contains(&crate::model::Privilege::Usage));
        assert!(
            !app_schema.grants[0]
                .privileges
                .contains(&crate::model::Privilege::Create),
            "CREATE should have been revoked"
        );

        let seq = schema.sequences.get("app.counter_seq").unwrap();
        assert_eq!(seq.grants.len(), 1);
        assert!(seq.grants[0]
            .privileges
            .contains(&crate::model::Privilege::Usage));
        assert!(
            !seq.grants[0]
                .privileges
                .contains(&crate::model::Privilege::Select),
            "SELECT should have been revoked from sequence"
        );

        let func = schema.functions.get("app.do_thing()").unwrap();
        assert_eq!(func.grants.len(), 1, "Function grant should remain intact");

        let enum_type = schema.enums.get("app.status").unwrap();
        assert_eq!(enum_type.grants.len(), 1, "Enum grant should remain intact");
    }

    #[test]
    fn cross_file_three_way_grant_revoke() {
        let temp = TempDir::new().unwrap();

        fs::write(
            temp.path().join("01_tables.sql"),
            r#"
            CREATE TABLE orders (id INTEGER PRIMARY KEY);
        "#,
        )
        .unwrap();

        fs::write(
            temp.path().join("02_grants.sql"),
            r#"
            GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE orders TO app_role;
        "#,
        )
        .unwrap();

        fs::write(
            temp.path().join("03_revokes.sql"),
            r#"
            REVOKE DELETE ON TABLE orders FROM app_role;
        "#,
        )
        .unwrap();

        let sources = vec![format!("{}/*.sql", temp.path().display())];
        let schema = load_schema_sources(&sources).unwrap();

        let table = schema.tables.get("public.orders").unwrap();
        assert_eq!(table.grants.len(), 1);
        let grant = &table.grants[0];
        assert_eq!(grant.grantee, "app_role");
        assert!(grant.privileges.contains(&crate::model::Privilege::Select));
        assert!(grant.privileges.contains(&crate::model::Privilege::Insert));
        assert!(grant.privileges.contains(&crate::model::Privilege::Update));
        assert!(
            !grant.privileges.contains(&crate::model::Privilege::Delete),
            "DELETE should have been revoked in three-file scenario"
        );
    }

    #[test]
    fn cross_file_authorization_follows_source_and_statement_order() {
        let temp = TempDir::new().unwrap();
        let objects = temp.path().join("objects.sql");
        let first = temp.path().join("first.sql");
        let second = temp.path().join("second.sql");
        fs::write(&objects, "CREATE TABLE items (id integer);").unwrap();
        let grant = "GRANT SELECT ON items TO load_old, load_new;";
        let revoke = "REVOKE SELECT ON items FROM load_old, load_new;";
        for (before, after, expected) in [
            (revoke, grant, vec!["load_new", "load_old"]),
            (grant, revoke, vec![]),
        ] {
            fs::write(&first, before).unwrap();
            fs::write(&second, after).unwrap();
            for sources in [
                vec![
                    objects.display().to_string(),
                    first.display().to_string(),
                    second.display().to_string(),
                ],
                vec![
                    first.display().to_string(),
                    second.display().to_string(),
                    objects.display().to_string(),
                ],
            ] {
                let schema = load_schema_sources(&sources).unwrap();
                let grantees: Vec<_> = schema.tables["public.items"]
                    .grants
                    .iter()
                    .map(|grant| grant.grantee.as_str())
                    .collect();
                assert_eq!(grantees, expected, "{sources:?}");
            }
            fs::write(&first, format!("{before}\n{after}")).unwrap();
            let schema =
                load_schema_sources(&[first.display().to_string(), objects.display().to_string()])
                    .unwrap();
            let grantees: Vec<_> = schema.tables["public.items"]
                .grants
                .iter()
                .map(|grant| grant.grantee.as_str())
                .collect();
            assert_eq!(grantees, expected);
        }
    }

    #[test]
    fn authorization_order_is_independent_of_dependency_sorting() {
        let temp = TempDir::new().unwrap();
        let view = temp.path().join("view.sql");
        let table = temp.path().join("table.sql");
        fs::write(
            &view,
            "CREATE VIEW item_view AS SELECT * FROM items; GRANT SELECT ON items TO reader;",
        )
        .unwrap();
        fs::write(
            &table,
            "CREATE TABLE items (id integer); REVOKE SELECT ON items FROM reader;",
        )
        .unwrap();
        let schema =
            load_schema_sources(&[view.display().to_string(), table.display().to_string()])
                .unwrap();
        assert!(schema.tables["public.items"].grants.is_empty());

        let schema =
            load_schema_sources(&[table.display().to_string(), view.display().to_string()])
                .unwrap();
        assert!(schema.tables["public.items"]
            .grants
            .iter()
            .any(|grant| grant.grantee == "reader"
                && grant.privileges.contains(&crate::model::Privilege::Select)));
    }

    #[test]
    fn cross_file_schema_wide_grants_and_revokes_follow_source_order() {
        let temp = TempDir::new().unwrap();
        let objects = temp.path().join("objects.sql");
        let grants = temp.path().join("grants.sql");
        let revokes = temp.path().join("revokes.sql");
        fs::write(&objects, "CREATE TABLE items (id integer);").unwrap();
        fs::write(
            &grants,
            "GRANT SELECT ON ALL TABLES IN SCHEMA public TO load_old, load_new;",
        )
        .unwrap();
        fs::write(
            &revokes,
            "REVOKE SELECT ON ALL TABLES IN SCHEMA public FROM load_old, load_new;",
        )
        .unwrap();
        for (first, second, expected) in [
            (&grants, &revokes, vec![]),
            (&revokes, &grants, vec!["load_new", "load_old"]),
        ] {
            let schema = load_schema_sources(&[
                first.display().to_string(),
                objects.display().to_string(),
                second.display().to_string(),
            ])
            .unwrap();
            let grantees: Vec<_> = schema.tables["public.items"]
                .grants
                .iter()
                .map(|grant| grant.grantee.as_str())
                .collect();
            assert_eq!(grantees, expected);
        }
    }

    #[test]
    fn cross_file_domain_grant() {
        let temp = TempDir::new().unwrap();

        fs::write(
            temp.path().join("01_domains.sql"),
            r#"
            CREATE DOMAIN "app"."email" AS TEXT CHECK (VALUE ~ '^.+@.+$');
        "#,
        )
        .unwrap();

        fs::write(
            temp.path().join("02_grants.sql"),
            r#"
            GRANT USAGE ON TYPE "app"."email" TO api_user;
        "#,
        )
        .unwrap();

        let sources = vec![format!("{}/*.sql", temp.path().display())];
        let schema = load_schema_sources(&sources).unwrap();

        let domain = schema.domains.get("app.email").unwrap();
        assert_eq!(
            domain.grants.len(),
            1,
            "Domain should have 1 grant from separate file"
        );
        assert_eq!(domain.grants[0].grantee, "api_user");
        assert!(domain.grants[0]
            .privileges
            .contains(&crate::model::Privilege::Usage));
    }
}
