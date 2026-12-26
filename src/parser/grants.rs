use crate::model::*;
use crate::util::{Result, SchemaError};
use regex::Regex;
use std::collections::BTreeSet;
use std::sync::LazyLock;

use super::preprocess::{protect_quoted_content, restore_quoted_content, strip_comments};
use super::util::unquote_ident;

macro_rules! grantee_pattern {
    () => {
        r#"(?:"(?:[^"]|"")+"|[\w$]+)"#
    };
}
const GRANTEE_LIST: &str = concat!(
    r"(?:GROUP\s+)?",
    grantee_pattern!(),
    r"(?:\s*,\s*(?:GROUP\s+)?",
    grantee_pattern!(),
    ")*"
);

fn grantees(list: &str) -> impl Iterator<Item = String> + '_ {
    static GRANTEE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(concat!(r"(?i)(?:GROUP\s+)?(", grantee_pattern!(), ")")).unwrap()
    });
    GRANTEE.captures_iter(list).map(|recipient| {
        let name = recipient.get(1).unwrap().as_str();
        if name.eq_ignore_ascii_case("public") || name == "\"public\"" {
            "PUBLIC".into()
        } else if name.starts_with('"') {
            crate::util::encode_role_name(&name[1..name.len() - 1].replace("\"\"", "\""))
        } else if name.eq_ignore_ascii_case("current_user")
            || name.eq_ignore_ascii_case("current_role")
        {
            "CURRENT_ROLE".into()
        } else {
            name.to_ascii_lowercase()
        }
    })
}

fn parse_privileges(privileges_str: &str, object_type: Option<&str>) -> BTreeSet<Privilege> {
    let mut privileges = BTreeSet::new();
    for priv_str in privileges_str.split(',') {
        let priv_trimmed = priv_str.trim().to_uppercase();
        match priv_trimmed.as_str() {
            "SELECT" => {
                privileges.insert(Privilege::Select);
            }
            "INSERT" => {
                privileges.insert(Privilege::Insert);
            }
            "UPDATE" => {
                privileges.insert(Privilege::Update);
            }
            "DELETE" => {
                privileges.insert(Privilege::Delete);
            }
            "TRUNCATE" => {
                privileges.insert(Privilege::Truncate);
            }
            "REFERENCES" => {
                privileges.insert(Privilege::References);
            }
            "TRIGGER" => {
                privileges.insert(Privilege::Trigger);
            }
            "USAGE" => {
                privileges.insert(Privilege::Usage);
            }
            "EXECUTE" => {
                privileges.insert(Privilege::Execute);
            }
            "CREATE" => {
                privileges.insert(Privilege::Create);
            }
            "ALL" | "ALL PRIVILEGES" => match object_type {
                Some("SCHEMA") => {
                    privileges.insert(Privilege::Usage);
                    privileges.insert(Privilege::Create);
                }
                Some("SEQUENCE") => {
                    privileges.insert(Privilege::Usage);
                    privileges.insert(Privilege::Select);
                    privileges.insert(Privilege::Update);
                }
                Some("FUNCTION") => {
                    privileges.insert(Privilege::Execute);
                }
                Some("TYPE") => {
                    privileges.insert(Privilege::Usage);
                }
                _ => {
                    privileges.insert(Privilege::Select);
                    privileges.insert(Privilege::Insert);
                    privileges.insert(Privilege::Update);
                    privileges.insert(Privilege::Delete);
                    privileges.insert(Privilege::Truncate);
                    privileges.insert(Privilege::References);
                    privileges.insert(Privilege::Trigger);
                }
            },
            _ => continue,
        }
    }
    privileges
}

fn parse_all_in_schema(sql: &str, schema: &mut Schema, revoke: bool) -> Result<()> {
    static GRANT_ALL: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(&format!(
            r#"(?is)^GRANT\s+(.+?)\s+ON\s+ALL\s+(TABLES|SEQUENCES|FUNCTIONS)\s+IN\s+SCHEMA\s+("(?:[^"]|"")+"|[\w$]+)\s+TO\s+({GRANTEE_LIST})(?:\s*\b(WITH\s+GRANT\s+OPTION))?(?:\s*\bGRANTED\s+BY\s+(?:"(?:[^"]|"")+"|[\w$]+))?\s*;?\s*$"#
        )).unwrap()
    });
    static REVOKE_ALL: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(&format!(
            r#"(?is)^REVOKE\s+(GRANT\s+OPTION\s+FOR\s+)?(.+?)\s+ON\s+ALL\s+(TABLES|SEQUENCES|FUNCTIONS)\s+IN\s+SCHEMA\s+("(?:[^"]|"")+"|[\w$]+)\s+FROM\s+({GRANTEE_LIST})(?:\s*\bGRANTED\s+BY\s+(?P<grantor>{}))?(?:\s*\b(?:(?P<cascade>CASCADE)|RESTRICT))?\s*;?\s*$"#,
            grantee_pattern!(),
        )).unwrap()
    });

    let captures = if revoke {
        REVOKE_ALL.captures(sql)
    } else {
        GRANT_ALL.captures(sql)
    };
    if let Some(cap) = captures {
        if revoke {
            reject_unsupported_revoke(&cap)?;
        }
        let offset = usize::from(revoke);
        let privileges_str = cap.get(1 + offset).unwrap().as_str();
        let object_kind = cap.get(2 + offset).unwrap().as_str().to_uppercase();
        let raw_schema_name = cap.get(3 + offset).unwrap().as_str();
        let schema_name = if raw_schema_name.starts_with('"') {
            unquote_ident(raw_schema_name).to_string()
        } else {
            raw_schema_name.to_ascii_lowercase()
        };
        let grantee_list = cap.get(4 + offset).unwrap().as_str();
        let grant_option = cap.get(5).is_some();

        let inferred_type = match object_kind.as_str() {
            "TABLES" => "TABLE",
            "SEQUENCES" => "SEQUENCE",
            "FUNCTIONS" => "FUNCTION",
            _ => unreachable!(),
        };

        let privileges = parse_privileges(privileges_str, Some(inferred_type));
        if privileges.is_empty() {
            return Ok(());
        }

        for grantee in grantees(grantee_list) {
            let grant = Grant {
                grantee,
                privileges: privileges.clone(),
                with_grant_option: !revoke && grant_option,
            };
            let apply = |grants: &mut Vec<Grant>| {
                if revoke {
                    revoke_from_grants(
                        grants,
                        &grant.grantee,
                        &grant.privileges,
                        cap.get(1).is_some(),
                    );
                } else {
                    grants.push(grant.clone());
                }
            };

            match object_kind.as_str() {
                "TABLES" => {
                    for table in schema
                        .tables
                        .values_mut()
                        .filter(|t| t.schema == schema_name)
                    {
                        apply(&mut table.grants);
                    }
                    for view in schema
                        .views
                        .values_mut()
                        .filter(|v| v.schema == schema_name)
                    {
                        apply(&mut view.grants);
                    }
                }
                "SEQUENCES" => {
                    for seq in schema
                        .sequences
                        .values_mut()
                        .filter(|s| s.schema == schema_name)
                    {
                        apply(&mut seq.grants);
                    }
                }
                "FUNCTIONS" => {
                    for func in schema
                        .functions
                        .values_mut()
                        .filter(|f| f.schema == schema_name)
                    {
                        apply(&mut func.grants);
                    }
                    for aggregate in schema
                        .aggregates
                        .values_mut()
                        .filter(|a| a.schema == schema_name)
                    {
                        apply(&mut aggregate.grants);
                    }
                }
                _ => {}
            }
        }
    }
    Ok(())
}

pub(super) fn parse_authorization_statements(sql: &str, schema: &mut Schema) -> Result<()> {
    let stripped = strip_comments(sql);
    let (protected, replacements) = protect_quoted_content(&stripped);
    for statement in protected.split(';') {
        let statement = statement.trim();
        let is_grant = statement
            .get(..5)
            .is_some_and(|s| s.eq_ignore_ascii_case("GRANT"));
        let is_revoke = statement
            .get(..6)
            .is_some_and(|s| s.eq_ignore_ascii_case("REVOKE"));
        if !is_grant && !is_revoke {
            continue;
        }
        let restored = restore_quoted_content(statement, &replacements);
        if is_grant {
            parse_grant_statements(&restored, schema)?;
        } else {
            parse_revoke_statements(&restored, schema)?;
        }
    }
    Ok(())
}

fn grant_target(object_type: &str, name: &str) -> (PendingGrantObjectType, String) {
    match object_type {
        "FUNCTION" => (
            PendingGrantObjectType::Function,
            parse_function_signature(name),
        ),
        "SCHEMA" => (
            PendingGrantObjectType::Schema,
            unquote_ident(name.trim()).to_string(),
        ),
        _ => {
            let (schema, name) = parse_object_name(name);
            let kind = match object_type {
                "VIEW" => PendingGrantObjectType::View,
                "SEQUENCE" => PendingGrantObjectType::Sequence,
                "TYPE" => PendingGrantObjectType::Enum,
                _ => PendingGrantObjectType::Table,
            };
            (kind, qualified_name(&schema, &name))
        }
    }
}

pub(super) fn parse_grant_statements(sql: &str, schema: &mut Schema) -> Result<()> {
    parse_all_in_schema(sql, schema, false)?;

    static GRANT: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(&format!(
            r#"(?is)^GRANT\s+(.+?)\s+ON\s+(?:(TABLE|VIEW|SEQUENCE|FUNCTION|SCHEMA|TYPE)\s+)?(.+?)\s+TO\s+({GRANTEE_LIST})(?:\s*\b(WITH\s+GRANT\s+OPTION))?(?:\s*\bGRANTED\s+BY\s+(?:"(?:[^"]|"")+"|[\w$]+))?\s*;?\s*$"#
        )).unwrap()
    });

    for cap in GRANT.captures_iter(sql) {
        let privileges_str = cap.get(1).unwrap().as_str();
        let object_type = cap.get(2).map(|m| m.as_str().to_uppercase());
        let object_name_raw = cap.get(3).unwrap().as_str();
        let grantee_list = cap.get(4).unwrap().as_str();
        let with_grant_option = cap.get(5).is_some();

        if object_name_raw.to_uppercase().starts_with("ALL ") {
            continue;
        }

        let inferred_type = object_type.as_deref().unwrap_or("TABLE");
        let privileges = parse_privileges(privileges_str, Some(inferred_type));
        if privileges.is_empty() {
            continue;
        }

        for grantee in grantees(grantee_list) {
            let grant = Grant {
                grantee,
                privileges: privileges.clone(),
                with_grant_option,
            };
            let (object_type, object_key) = grant_target(inferred_type, object_name_raw);
            if let Some(grants) = schema.resolve_grants_mut(object_type, &object_key) {
                grants.push(grant);
            } else {
                schema.pending_grants.push(PendingGrant {
                    object_type,
                    object_key,
                    grant,
                });
            }
        }
    }

    Ok(())
}

fn reject_unsupported_revoke(cap: &regex::Captures<'_>) -> Result<()> {
    if cap.name("grantor").is_some() {
        return Err(SchemaError::ParseError(
            "REVOKE ... GRANTED BY is unsupported because object grants do not track grantors"
                .into(),
        ));
    }
    if cap.name("cascade").is_some() {
        return Err(SchemaError::ParseError(
            "REVOKE ... CASCADE is unsupported because object grants do not track grant chains"
                .into(),
        ));
    }
    Ok(())
}

pub(super) fn parse_revoke_statements(sql: &str, schema: &mut Schema) -> Result<()> {
    parse_all_in_schema(sql, schema, true)?;
    static REVOKE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(&format!(
            r#"(?is)^REVOKE\s+(GRANT\s+OPTION\s+FOR\s+)?(.+?)\s+ON\s+(?:(TABLE|VIEW|SEQUENCE|FUNCTION|SCHEMA|TYPE)\s+)?(.+?)\s+FROM\s+({GRANTEE_LIST})(?:\s*\bGRANTED\s+BY\s+(?P<grantor>{}))?(?:\s*\b(?:(?P<cascade>CASCADE)|RESTRICT))?\s*;?\s*$"#,
            grantee_pattern!(),
        )).unwrap()
    });

    for cap in REVOKE.captures_iter(sql) {
        let object_name_raw = cap.get(4).unwrap().as_str();
        static UNSUPPORTED_OBJECT: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(r"(?i)^(DATABASE|DOMAIN|FOREIGN\s+DATA\s+WRAPPER|FOREIGN\s+SERVER|LANGUAGE|LARGE\s+OBJECT|PARAMETER|PROCEDURE|ROUTINE|TABLESPACE)\s+").unwrap()
        });
        if (cap.get(3).is_none() && UNSUPPORTED_OBJECT.is_match(object_name_raw))
            || object_name_raw.to_uppercase().starts_with("ALL ")
        {
            continue;
        }
        reject_unsupported_revoke(&cap)?;
        let grant_option_for = cap.get(1).is_some();
        let privileges_str = cap.get(2).unwrap().as_str();
        let object_type = cap.get(3).map(|m| m.as_str().to_uppercase());
        let grantee_list = cap.get(5).unwrap().as_str();

        let inferred_type = object_type.as_deref().unwrap_or("TABLE");
        let privileges = parse_privileges(privileges_str, Some(inferred_type));
        if privileges.is_empty() {
            continue;
        }
        for grantee in grantees(grantee_list) {
            let (object_type, object_key) = grant_target(inferred_type, object_name_raw);
            if let Some(grants) = schema.resolve_grants_mut(object_type, &object_key) {
                revoke_from_grants(grants, &grantee, &privileges, grant_option_for);
            } else {
                schema.pending_revokes.push(PendingRevoke {
                    object_type,
                    object_key,
                    grantee,
                    privileges: privileges.clone(),
                    grant_option_for,
                });
            }
        }
    }

    Ok(())
}

/// Expands `ALTER DEFAULT PRIVILEGES ... GRANT ...` into per-(role,schema,grantee)
/// records on `schema.default_privileges`. Called from the AST handler in
/// `parser/mod.rs`.
pub(super) fn apply_default_privileges_grant(
    schema: &mut Schema,
    target_roles: &[String],
    schema_scopes: &[Option<String>],
    object_type: DefaultPrivilegeObjectType,
    grantees: &[String],
    privileges: BTreeSet<Privilege>,
    with_grant_option: bool,
) {
    if privileges.is_empty() || grantees.is_empty() {
        return;
    }

    for target_role in target_roles {
        for schema_scope in schema_scopes {
            for grantee in grantees {
                schema.default_privileges.push(DefaultPrivilege {
                    target_role: target_role.clone(),
                    schema: schema_scope.clone(),
                    object_type: object_type.clone(),
                    grantee: grantee.clone(),
                    privileges: privileges.clone(),
                    with_grant_option,
                });
            }
        }
    }
}

pub(super) fn apply_default_privileges_revoke(
    schema: &mut Schema,
    target_roles: &[String],
    schema_scopes: &[Option<String>],
    object_type: DefaultPrivilegeObjectType,
    grantees: &[String],
    privs_to_revoke: BTreeSet<Privilege>,
    grant_option_for: bool,
) {
    if privs_to_revoke.is_empty() || grantees.is_empty() {
        return;
    }

    let mut downgraded = Vec::new();
    for dp in &mut schema.default_privileges {
        if !target_roles.contains(&dp.target_role) {
            continue;
        }
        if !schema_scopes.contains(&dp.schema) {
            continue;
        }
        if dp.object_type != object_type {
            continue;
        }
        if !grantees.contains(&dp.grantee) {
            continue;
        }
        if grant_option_for {
            if dp.with_grant_option {
                let privileges: BTreeSet<_> = dp
                    .privileges
                    .intersection(&privs_to_revoke)
                    .cloned()
                    .collect();
                if !privileges.is_empty() {
                    let mut plain = dp.clone();
                    plain.privileges = privileges;
                    plain.with_grant_option = false;
                    downgraded.push(plain);
                    dp.privileges
                        .retain(|privilege| !privs_to_revoke.contains(privilege));
                }
            }
        } else {
            dp.privileges
                .retain(|privilege| !privs_to_revoke.contains(privilege));
        }
    }

    schema
        .default_privileges
        .retain(|dp| !dp.privileges.is_empty());
    schema.default_privileges.extend(downgraded);
}

/// Returns the canonical `ALL` privilege set for `object_type`, matching
/// PostgreSQL's expansion of `ALL` / `ALL PRIVILEGES`.
pub(super) fn all_privileges_for(object_type: &DefaultPrivilegeObjectType) -> BTreeSet<Privilege> {
    let mut privileges = BTreeSet::new();
    match object_type {
        DefaultPrivilegeObjectType::Tables => {
            privileges.insert(Privilege::Select);
            privileges.insert(Privilege::Insert);
            privileges.insert(Privilege::Update);
            privileges.insert(Privilege::Delete);
            privileges.insert(Privilege::Truncate);
            privileges.insert(Privilege::References);
            privileges.insert(Privilege::Trigger);
        }
        DefaultPrivilegeObjectType::Sequences => {
            privileges.insert(Privilege::Usage);
            privileges.insert(Privilege::Select);
            privileges.insert(Privilege::Update);
        }
        DefaultPrivilegeObjectType::Functions | DefaultPrivilegeObjectType::Routines => {
            privileges.insert(Privilege::Execute);
        }
        DefaultPrivilegeObjectType::Types => {
            privileges.insert(Privilege::Usage);
        }
        DefaultPrivilegeObjectType::Schemas => {
            privileges.insert(Privilege::Usage);
            privileges.insert(Privilege::Create);
        }
    }
    privileges
}

fn parse_object_name(name: &str) -> (String, String) {
    let trimmed = unquote_ident(name.trim());
    match trimmed.split_once('.') {
        Some((schema, obj)) => (
            unquote_ident(schema).to_string(),
            unquote_ident(obj).to_string(),
        ),
        None => ("public".to_string(), trimmed.to_string()),
    }
}

fn parse_function_signature(sig: &str) -> String {
    let trimmed = sig.trim();

    if let Some(paren_pos) = trimmed.find('(') {
        let before_paren = &trimmed[..paren_pos];
        let args_part = normalize_args(&trimmed[paren_pos..]);

        if let Some(dot_pos) = before_paren.rfind('.') {
            let schema_part = unquote_ident(&before_paren[..dot_pos]);
            let func_name = unquote_ident(&before_paren[dot_pos + 1..]);
            format!("{schema_part}.{func_name}{args_part}")
        } else {
            let name = unquote_ident(before_paren);
            format!("public.{name}{args_part}")
        }
    } else if trimmed.contains('.') {
        trimmed.to_string()
    } else {
        format!("public.{}", unquote_ident(trimmed))
    }
}

/// Normalize the args portion of a GRANT function signature so it matches the
/// key format used by `Function::signature()`. Without this, `GRANT EXECUTE ON
/// FUNCTION foo(float8)` fails to attach to a function stored under the
/// normalized key `foo(double precision)`, silently dropping the grant.
fn normalize_args(args: &str) -> String {
    let trimmed = args.trim();
    let Some(inner) = trimmed.strip_prefix('(').and_then(|s| s.strip_suffix(')')) else {
        return trimmed.to_string();
    };

    let normalized: Vec<_> = split_top_level_commas(inner)
        .into_iter()
        .map(|arg| normalize_pg_type(arg.trim()))
        .collect();
    format!("({})", normalized.join(", "))
}

fn split_top_level_commas(s: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut depth = 0usize;
    let mut start = 0;
    for (i, ch) in s.char_indices() {
        match ch {
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            ',' if depth == 0 => {
                parts.push(&s[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    if !s[start..].is_empty() {
        parts.push(&s[start..]);
    }
    parts
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_privilege_transition_sequences() {
        let roles = vec!["admin".to_string()];
        let scopes = vec![Some("public".to_string())];
        let grantees = vec!["reader".to_string()];
        for sequence in 0..256 {
            let mut schema = Schema::new();
            let mut access = false;
            let mut option = false;
            for step in 0..4 {
                let action = (sequence >> (step * 2)) & 3;
                let privileges = [Privilege::Select].into_iter().collect();
                match action {
                    0 | 1 => {
                        apply_default_privileges_grant(
                            &mut schema,
                            &roles,
                            &scopes,
                            DefaultPrivilegeObjectType::Tables,
                            &grantees,
                            privileges,
                            action == 1,
                        );
                        access = true;
                        option |= action == 1;
                    }
                    2 | 3 => {
                        apply_default_privileges_revoke(
                            &mut schema,
                            &roles,
                            &scopes,
                            DefaultPrivilegeObjectType::Tables,
                            &grantees,
                            privileges,
                            action == 3,
                        );
                        if action == 2 {
                            access = false;
                        }
                        option = false;
                    }
                    _ => unreachable!(),
                }
            }
            let grants: Vec<_> = schema
                .default_privileges
                .iter()
                .filter(|dp| dp.privileges.contains(&Privilege::Select))
                .collect();
            assert_eq!(!grants.is_empty(), access, "sequence {sequence}");
            assert_eq!(
                grants.iter().any(|dp| dp.with_grant_option),
                option,
                "sequence {sequence}"
            );
        }
    }

    #[test]
    fn authorization_requires_valid_statement_endings() {
        let mut schema = Schema::default();
        parse_authorization_statements(
            "GRANT SELECT ON missing TO reader BOGUS; \
             GRANT SELECT ON missing TO reader GRANTED BY owner; \
             REVOKE SELECT ON missing FROM reader BOGUS;",
            &mut schema,
        )
        .unwrap();
        assert_eq!(schema.pending_grants.len(), 1);
        assert!(schema.pending_revokes.is_empty());
    }

    #[test]
    fn incomplete_grantee_list_is_not_partially_applied() {
        let mut schema = Schema::default();
        parse_grant_statements(
            "GRANT SELECT ON missing TO reader, app-invalid;",
            &mut schema,
        )
        .unwrap();
        assert!(schema.pending_grants.is_empty());
    }

    #[test]
    fn revoke_lists_apply_to_pending_grants() {
        let mut schema = Schema::default();
        parse_revoke_statements(
            r#"REVOKE SELECT ON missing FROM app$worker, "Mixed, Role", "quote""role";"#,
            &mut schema,
        )
        .unwrap();
        let names: Vec<_> = schema
            .pending_revokes
            .iter()
            .map(|r| r.grantee.as_str())
            .collect();
        assert_eq!(names, ["app$worker", "Mixed, Role", "quote\"role"]);
    }

    #[test]
    fn multiple_grantees_are_pending_when_object_is_absent() {
        let mut schema = Schema::default();
        parse_grant_statements(
            "GRANT SELECT ON missing TO load_old, load_new WITH GRANT OPTION;",
            &mut schema,
        )
        .unwrap();
        assert_eq!(schema.pending_grants.len(), 2);
        for (pending, name) in schema.pending_grants.iter().zip(["load_old", "load_new"]) {
            assert_eq!(pending.object_key, "public.missing");
            assert_eq!(pending.grant.grantee, name);
            assert!(pending.grant.privileges.contains(&Privilege::Select));
            assert!(pending.grant.with_grant_option);
        }
    }

    #[test]
    fn parse_function_signature_normalizes_type_aliases() {
        assert_eq!(
            parse_function_signature("mrv.polygons_at_point(float8, float8, float8)"),
            "mrv.polygons_at_point(double precision, double precision, double precision)"
        );
        assert_eq!(
            parse_function_signature("foo(int4, int8, int2)"),
            "public.foo(integer, bigint, smallint)"
        );
        assert_eq!(
            parse_function_signature("foo(bool, varchar, timestamptz)"),
            "public.foo(boolean, character varying, timestamp with time zone)"
        );
    }

    #[test]
    fn parse_function_signature_preserves_canonical_types() {
        assert_eq!(
            parse_function_signature("public.add_numbers(integer, integer)"),
            "public.add_numbers(integer, integer)"
        );
    }

    #[test]
    fn parse_function_signature_handles_quoted_names() {
        assert_eq!(
            parse_function_signature("\"mrv\".\"polygons_at_point\"(float8, float8, float8)"),
            "mrv.polygons_at_point(double precision, double precision, double precision)"
        );
    }

    #[test]
    fn parse_function_signature_handles_no_args() {
        assert_eq!(
            parse_function_signature("public.trigger_fn()"),
            "public.trigger_fn()"
        );
    }

    #[test]
    fn parse_function_signature_handles_nested_parens_in_types() {
        // The split-on-commas walker must not split inside the `(10,2)`
        // typmod, and normalize_pg_type must then strip the typmod so the
        // grant key matches what `Function::signature()` produces from an
        // introspect-side `numeric` arg.
        assert_eq!(
            parse_function_signature("public.trunc(numeric(10,2))"),
            "public.trunc(numeric)"
        );
    }
}
