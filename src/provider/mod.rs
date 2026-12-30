mod drizzle;

use crate::model::{dedup_overlong_identifiers, Schema};
use crate::parser::{load_schema_structure, replay_authorization};
use crate::util::SchemaError;

pub use drizzle::load_drizzle_schema;

type Result<T> = std::result::Result<T, SchemaError>;

pub fn load_schema_from_sources(sources: &[String]) -> Result<Schema> {
    if sources.is_empty() {
        return Err(SchemaError::ParseError(
            "No schema sources provided".to_string(),
        ));
    }

    let mut schemas = Vec::new();
    let mut authorization_sources = Vec::new();
    for source in sources {
        if let Some(path) = source.strip_prefix("sql:") {
            let (schema, sources) = load_schema_structure(&[path.to_string()])?;
            schemas.push(schema);
            authorization_sources.extend(sources);
        } else {
            schemas.push(load_non_sql_source(source)?);
        }
    }

    merge_schemas(schemas, authorization_sources)
}

fn load_non_sql_source(source: &str) -> Result<Schema> {
    if let Some(path) = source.strip_prefix("drizzle:") {
        load_drizzle_schema(path)
    } else {
        Err(SchemaError::ParseError(format!(
            "Unknown schema source prefix: {source}. \
             Use 'sql:' for SQL files/directories or 'drizzle:' for Drizzle ORM configs."
        )))
    }
}

fn merge_schemas(
    schemas: Vec<Schema>,
    authorization_sources: Vec<super::parser::AuthorizationSource>,
) -> Result<Schema> {
    let mut merged = Schema::new();

    for schema in schemas {
        merged.merge_from(schema, |kind, name, already_present| {
            if already_present {
                Err(SchemaError::ParseError(format!(
                    "Duplicate {kind} \"{name}\" from multiple sources"
                )))
            } else {
                Ok(())
            }
        })?;
    }

    dedup_overlong_identifiers(&mut merged.overlong_identifiers);

    replay_authorization(&mut merged, authorization_sources)?;
    merged.finalize().map_err(SchemaError::ParseError)?;

    Ok(merged)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::{Path, PathBuf};
    use tempfile::TempDir;

    fn write_sql_file(directory: &TempDir, filename: &str, content: &[u8]) -> PathBuf {
        let path = directory.path().join(filename);
        std::fs::write(&path, content).unwrap();
        path
    }

    fn sql_source(path: &Path) -> String {
        format!("sql:{}", path.display())
    }

    #[test]
    fn unknown_prefix_error() {
        let result = load_schema_from_sources(&["unknown:foo.sql".to_string()]);
        let err = result.unwrap_err().to_string();
        assert!(err.contains("Unknown schema source prefix"));
    }

    #[test]
    fn empty_sources_error() {
        let result = load_schema_from_sources(&[]);
        let err = result.unwrap_err().to_string();
        assert!(err.contains("No schema sources provided"));
    }

    #[test]
    fn orphan_policy_errors_single_source() {
        let dir = TempDir::new().unwrap();
        let file = write_sql_file(
            &dir,
            "orphan.sql",
            b"CREATE POLICY orphan_policy ON nonexistent_table FOR ALL USING (true);",
        );

        let result = load_schema_from_sources(&[sql_source(&file)]);
        let err = result.unwrap_err().to_string();
        assert!(err.contains("nonexistent_table"));
    }

    #[test]
    fn orphan_policy_errors_at_provider_level() {
        let dir1 = TempDir::new().unwrap();
        let dir2 = TempDir::new().unwrap();

        let table_file = write_sql_file(
            &dir1,
            "tables.sql",
            b"CREATE TABLE public.users (id serial PRIMARY KEY);",
        );
        let policy_file = write_sql_file(
            &dir2,
            "policies.sql",
            b"CREATE POLICY orphan_policy ON nonexistent_table FOR ALL USING (true);",
        );

        let result = load_schema_from_sources(&[sql_source(&table_file), sql_source(&policy_file)]);
        let err = result.unwrap_err().to_string();
        assert!(err.contains("nonexistent_table"));
    }

    #[test]
    fn overlong_identifiers_merge_across_multiple_sources() {
        let dir1 = TempDir::new().unwrap();
        let dir2 = TempDir::new().unwrap();
        let long_a = "a".repeat(64);
        let long_b = "b".repeat(64);

        let file_a = write_sql_file(
            &dir1,
            "a.sql",
            format!("CREATE TABLE \"{long_a}\" (id INT);").as_bytes(),
        );
        let file_b = write_sql_file(
            &dir2,
            "b.sql",
            format!("CREATE TABLE \"{long_b}\" (id INT);").as_bytes(),
        );

        let merged = load_schema_from_sources(&[sql_source(&file_a), sql_source(&file_b)]).unwrap();

        let mut names: Vec<&str> = merged
            .overlong_identifiers
            .iter()
            .map(|o| o.name.as_str())
            .collect();
        names.sort_unstable();
        assert_eq!(names, vec![long_a.as_str(), long_b.as_str()]);
    }

    #[test]
    fn ownership_from_secondary_source_applied() {
        let dir1 = TempDir::new().unwrap();
        let dir2 = TempDir::new().unwrap();

        let table_file = write_sql_file(
            &dir1,
            "tables.sql",
            b"CREATE TABLE public.users (id serial PRIMARY KEY);",
        );
        let ownership_file = write_sql_file(
            &dir2,
            "ownership.sql",
            b"ALTER TABLE public.users OWNER TO app_user;",
        );

        let merged =
            load_schema_from_sources(&[sql_source(&table_file), sql_source(&ownership_file)])
                .unwrap();
        assert_eq!(
            merged.tables["public.users"].owner,
            Some("app_user".to_string())
        );
    }

    #[test]
    fn grant_from_secondary_source_applied() {
        let dir1 = TempDir::new().unwrap();
        let dir2 = TempDir::new().unwrap();

        let table_file = write_sql_file(
            &dir1,
            "tables.sql",
            b"CREATE TABLE public.users (id serial PRIMARY KEY);",
        );
        let grant_file = write_sql_file(
            &dir2,
            "grants.sql",
            b"GRANT SELECT, INSERT ON TABLE public.users TO readonly_user;",
        );

        let merged =
            load_schema_from_sources(&[sql_source(&table_file), sql_source(&grant_file)]).unwrap();
        let grants = &merged.tables["public.users"].grants;
        assert_eq!(grants.len(), 1);
        assert_eq!(grants[0].grantee, "readonly_user");
        assert_eq!(
            grants[0].privileges,
            std::collections::BTreeSet::from([
                crate::model::Privilege::Select,
                crate::model::Privilege::Insert,
            ])
        );
    }

    #[test]
    fn authorization_sequences_follow_source_order() {
        use crate::model::Privilege;

        for length in 1..=3 {
            for bits in 0..(1 << length) {
                let dir = TempDir::new().unwrap();
                let table = write_sql_file(&dir, "table.sql", b"CREATE TABLE public.t (id INT);");
                let mut sources = vec![sql_source(&table)];
                for index in 0..length {
                    let sql = if bits & (1 << index) != 0 {
                        "GRANT SELECT ON public.t TO reader;"
                    } else {
                        "REVOKE SELECT ON public.t FROM reader;"
                    };
                    let file = write_sql_file(&dir, &format!("{index}.sql"), sql.as_bytes());
                    sources.push(sql_source(&file));
                }

                let schema = load_schema_from_sources(&sources).unwrap();
                let has_select = schema.tables["public.t"].grants.iter().any(|grant| {
                    grant.grantee == "reader" && grant.privileges.contains(&Privilege::Select)
                });
                assert_eq!(
                    has_select,
                    bits & (1 << (length - 1)) != 0,
                    "length={length}, bits={bits:b}"
                );
            }
        }
    }

    #[test]
    fn authorization_replays_against_other_provider_without_discarding_grants() {
        let other = crate::parser::parse_sql_string(
            "CREATE TABLE public.t (id INT); GRANT INSERT ON public.t TO writer;",
        )
        .unwrap();
        let schema = merge_schemas(
            vec![other],
            vec![
                "GRANT SELECT ON public.t TO reader;".into(),
                "REVOKE SELECT ON public.t FROM reader;".into(),
                "GRANT SELECT ON public.t TO reader;".into(),
            ]
            .into_iter()
            .map(|sql| crate::parser::AuthorizationSource {
                sql,
                default_privileges: Vec::new(),
            })
            .collect(),
        )
        .unwrap();
        let grants = &schema.tables["public.t"].grants;
        assert!(grants.iter().any(|grant| grant.grantee == "writer"));
        assert!(grants.iter().any(|grant| grant.grantee == "reader"));
    }

    #[test]
    fn repeated_sql_provider_still_reports_duplicate_objects() {
        let dir = TempDir::new().unwrap();
        let table = write_sql_file(&dir, "table.sql", b"CREATE TABLE public.t (id INT);");
        let err = load_schema_from_sources(&[sql_source(&table), sql_source(&table)])
            .unwrap_err()
            .to_string();
        assert!(err.contains("Duplicate table"), "{err}");
    }

    #[test]
    fn schema_wide_function_grants_include_aggregates() {
        use crate::model::Privilege;

        let dir = TempDir::new().unwrap();
        let objects = write_sql_file(
            &dir,
            "objects.sql",
            b"CREATE AGGREGATE public.my_sum(integer) (SFUNC = int4pl, STYPE = integer);
              CREATE AGGREGATE other.my_sum(integer) (SFUNC = int4pl, STYPE = integer);",
        );
        let grant = write_sql_file(
            &dir,
            "grant.sql",
            b"GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA public TO reader;",
        );
        let revoke = write_sql_file(
            &dir,
            "revoke.sql",
            b"REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA public FROM reader;",
        );
        let schema = load_schema_from_sources(&[
            sql_source(&objects),
            sql_source(&revoke),
            sql_source(&grant),
        ])
        .unwrap();
        for aggregate in schema.aggregates.values() {
            let has_execute = aggregate.grants.iter().any(|grant| {
                grant.grantee == "reader" && grant.privileges.contains(&Privilege::Execute)
            });
            assert_eq!(has_execute, aggregate.schema == "public");
        }
        let schema = load_schema_from_sources(&[
            sql_source(&objects),
            sql_source(&grant),
            sql_source(&revoke),
        ])
        .unwrap();
        assert!(schema
            .aggregates
            .values()
            .all(|aggregate| aggregate.grants.is_empty()));
    }

    #[test]
    fn unmanaged_all_procedures_revoke_does_not_error() {
        let dir = TempDir::new().unwrap();
        let file = write_sql_file(
            &dir,
            "procedures.sql",
            b"REVOKE EXECUTE ON ALL PROCEDURES IN SCHEMA public FROM reader CASCADE;",
        );
        load_schema_from_sources(&[sql_source(&file)]).unwrap();
    }

    #[test]
    fn defaults_and_same_file_authorization_survive_structural_parse() {
        let dir = TempDir::new().unwrap();
        let file = write_sql_file(
            &dir,
            "schema.sql",
            b"CREATE TABLE public.t (id INT);
              ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO reader;
              GRANT SELECT ON public.t TO reader;
              REVOKE SELECT ON public.t FROM reader;
              GRANT INSERT ON public.t TO reader;",
        );
        let schema = load_schema_from_sources(&[sql_source(&file)]).unwrap();
        assert_eq!(schema.default_privileges.len(), 1);
        let grants = &schema.tables["public.t"].grants;
        assert_eq!(grants.len(), 1);
        assert_eq!(
            grants[0].privileges,
            std::collections::BTreeSet::from([crate::model::Privilege::Insert])
        );
    }

    #[test]
    fn revoke_from_secondary_source_applied() {
        let dir1 = TempDir::new().unwrap();
        let dir2 = TempDir::new().unwrap();

        let table_file = write_sql_file(
            &dir1,
            "tables.sql",
            b"CREATE TABLE public.users (id serial PRIMARY KEY);\n\
              GRANT SELECT, INSERT ON TABLE public.users TO app_user;",
        );
        let revoke_file = write_sql_file(
            &dir2,
            "revokes.sql",
            b"REVOKE INSERT ON TABLE public.users FROM app_user;",
        );

        let merged =
            load_schema_from_sources(&[sql_source(&table_file), sql_source(&revoke_file)]).unwrap();
        let grants = &merged.tables["public.users"].grants;
        assert_eq!(grants.len(), 1);
        assert_eq!(grants[0].grantee, "app_user");
        assert_eq!(
            grants[0].privileges,
            std::collections::BTreeSet::from([crate::model::Privilege::Select])
        );
    }
}
