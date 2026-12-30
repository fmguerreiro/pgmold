use anyhow::{ensure, Result};
use sqlparser::{
    dialect::PostgreSqlDialect,
    tokenizer::{Token, Tokenizer},
};
use sqlx::Row;

use super::{q, qi, Context};
use crate::model::QualifiedName;

pub(super) struct Views {
    pub schemas: Vec<String>,
    pub expose: Vec<String>,
    pub cleanup: Vec<String>,
}

pub(super) async fn check_roles(
    db: &mut super::Session,
    roles: &[String],
    schema: &str,
) -> Result<()> {
    if roles.is_empty() {
        return Ok(());
    }
    let rows = sqlx::query(
        "SELECT requested.role, r.oid IS NOT NULL AS present,
                r.rolsuper OR pg_has_role(r.oid, current_user::regrole::oid, 'MEMBER')
                  OR pg_has_role(r.oid, 'pg_write_all_data', 'MEMBER')
                  OR pg_has_role(r.oid, 'pg_read_all_data', 'MEMBER') AS admin,
                EXISTS (SELECT FROM unnest($1::text[]) WITH ORDINALITY other(role,pos)
                        JOIN pg_roles o ON o.rolname=other.role
                        WHERE other.pos<>requested.pos AND pg_has_role(r.oid,o.oid,'USAGE')) AS overlapping,
                has_schema_privilege(r.oid, $2, 'CREATE') AS writable,
                has_schema_privilege(r.oid, $2, 'USAGE') AS usable
         FROM unnest($1::text[]) WITH ORDINALITY requested(role,pos)
         LEFT JOIN pg_roles r ON r.rolname=requested.role",
    )
    .bind(roles)
    .bind(schema)
    .fetch_all(db)
    .await?;
    for info in rows {
        let role: &str = info.get("role");
        ensure!(
            info.get::<bool, _>("present"),
            "role {role:?} does not exist"
        );
        ensure!(
            !info.get::<bool, _>("admin"),
            "role {role:?} can access migration state; use an unprivileged application role"
        );
        ensure!(
            !info.get::<bool, _>("overlapping"),
            "role {role:?} overlaps another application role; specify roles that do not inherit each other's views"
        );
        ensure!(!info.get::<bool, _>("writable"), "role {role:?} can create objects in schema {schema:?}; revoke CREATE before using it in search_path");
        ensure!(
            info.get::<bool, _>("usable"),
            "role {role:?} needs USAGE on schema {schema:?}"
        );
    }
    Ok(())
}

pub(super) async fn check_defaults(db: &mut super::Session) -> Result<()> {
    let unsafe_defaults: bool = sqlx::query_scalar(
        "SELECT EXISTS (
            SELECT FROM pg_default_acl d, aclexplode(d.defaclacl) a
            WHERE d.defaclrole = current_user::regrole
              AND d.defaclnamespace = 0 AND d.defaclobjtype IN ('n', 'r')
              AND a.grantee NOT IN (0, d.defaclrole)
        )",
    )
    .fetch_one(db)
    .await?;
    ensure!(
        !unsafe_defaults,
        "unsafe default privileges on version schema or view; revoke global schema and table grants before planning"
    );
    Ok(())
}

// Invoker views require SELECT on every projected base column, even for a narrower query.
pub(super) async fn plan(
    ctx: &mut Context<'_>,
    table: &QualifiedName,
    alias: &str,
    columns: &[(String, String)],
    default: Option<(&str, &str)>,
) -> Result<Views> {
    let catalog_collision: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT FROM pg_class WHERE relnamespace='pg_catalog'::regnamespace AND relname=$1)",
    ).bind(alias).fetch_one(&mut *ctx.db).await?;
    ensure!(
        !catalog_collision,
        "view name {alias:?} shadows a pg_catalog relation; choose a different name"
    );
    let relation = q(&table.schema, &table.name);
    let mut views = Views {
        schemas: Vec::new(),
        expose: Vec::new(),
        cleanup: Vec::new(),
    };
    let physical: Vec<_> = columns.iter().map(|(p, _)| p.as_str()).collect();
    let exposed: Vec<_> = columns.iter().map(|(_, e)| e.as_str()).collect();
    check_roles(ctx.db, &ctx.options.roles, &table.schema).await?;
    for (i, role) in ctx.options.roles.iter().enumerate() {
        let schema = format!("{}_{i}", ctx.version);
        let info = sqlx::query(
            "SELECT has_table_privilege($1, $2, 'DELETE') AS deletable,
                    to_regnamespace($3) IS NOT NULL AS occupied",
        )
        .bind(role)
        .bind(&relation)
        .bind(&schema)
        .fetch_one(&mut *ctx.db)
        .await?;
        ensure!(
            !info.get::<bool, _>("occupied"),
            "version schema {schema} already exists"
        );
        // A new column has no source column privileges to inherit.
        let access = sqlx::query(
            "SELECT CASE WHEN a.attnum IS NULL THEN has_table_privilege($1,$2,'SELECT')
                         ELSE has_column_privilege($1,$2,a.attnum,'SELECT') END AS sel,
                    CASE WHEN a.attnum IS NULL THEN has_table_privilege($1,$2,'INSERT')
                         ELSE has_column_privilege($1,$2,a.attnum,'INSERT') END AS ins,
                    CASE WHEN a.attnum IS NULL THEN has_table_privilege($1,$2,'UPDATE')
                         ELSE has_column_privilege($1,$2,a.attnum,'UPDATE') END AS upd
             FROM unnest($3::text[], $4::text[]) WITH ORDINALITY AS col(p,e,pos)
             LEFT JOIN LATERAL (SELECT attnum FROM pg_attribute
                WHERE attrelid=$2::text::regclass AND attnum>0 AND NOT attisdropped AND attname IN (p,e)
                ORDER BY (attname=p) DESC LIMIT 1) a ON true ORDER BY pos",
        )
        .bind(role)
        .bind(&relation)
        .bind(&physical)
        .bind(&exposed)
        .fetch_all(&mut *ctx.db)
        .await?;
        let mut projection = Vec::new();
        let mut insert = Vec::new();
        let mut update = Vec::new();
        let mut view_default = None;
        for ((p, e), acl) in columns.iter().zip(access) {
            let readable = acl.get::<bool, _>("sel");
            ensure!(
                readable || !(acl.get::<bool, _>("ins") || acl.get::<bool, _>("upd")),
                "role {role:?} has INSERT or UPDATE without SELECT on column {p:?} of {relation}"
            );
            if !readable {
                continue;
            }
            projection.push(format!("{} AS {}", qi(p), qi(e)));
            if let Some(d) = default.filter(|(column, _)| column == e) {
                view_default = Some(d);
            }
            if acl.get::<bool, _>("ins") {
                insert.push(qi(e));
            }
            if acl.get::<bool, _>("upd") {
                update.push(qi(e));
            }
        }
        ensure!(
            !projection.is_empty(),
            "role {role:?} has no readable columns on {relation}"
        );
        let view = q(&schema, alias);
        let role = qi(role);
        let ns = qi(&schema);
        let check_acl = super::lit(&format!(
            "BEGIN IF EXISTS (
                SELECT FROM pg_namespace n, aclexplode(n.nspacl) a
                WHERE n.oid={schema_name}::regnamespace AND a.grantee<>n.nspowner
                UNION ALL SELECT FROM pg_class c, aclexplode(c.relacl) a
                WHERE c.oid={view_name}::regclass AND a.grantee<>c.relowner
            ) THEN RAISE EXCEPTION 'unsafe default privileges on version schema or view'; END IF; END;",
            schema_name = super::lit(&ns),
            view_name = super::lit(&view),
        ));
        views.expose.extend([
            format!("CREATE SCHEMA {ns}"),
            format!("REVOKE ALL ON SCHEMA {ns} FROM PUBLIC"),
            format!(
                "CREATE VIEW {view} WITH (security_invoker=true) AS SELECT {} FROM {relation}",
                projection.join(", ")
            ),
            format!("REVOKE ALL ON {view} FROM PUBLIC"),
            format!("DO {check_acl}"),
            format!("GRANT USAGE ON SCHEMA {ns} TO {role}"),
            format!("GRANT SELECT ON {view} TO {role}"),
        ]);
        for (privilege, allowed) in [("INSERT", insert), ("UPDATE", update)] {
            if !allowed.is_empty() {
                views.expose.push(format!(
                    "GRANT {privilege} ({}) ON {view} TO {role}",
                    allowed.join(", ")
                ));
            }
        }
        if info.get::<bool, _>("deletable") {
            views
                .expose
                .push(format!("GRANT DELETE ON {view} TO {role}"));
        }
        if let Some((column, expr)) = view_default {
            views.expose.push(format!(
                "ALTER VIEW {view} ALTER COLUMN {} SET DEFAULT {expr}",
                qi(column)
            ));
        }
        views.cleanup.push(format!("DROP VIEW IF EXISTS {view}"));
        views.cleanup.push(format!("DROP SCHEMA IF EXISTS {ns}"));
        views.schemas.push(schema);
    }
    Ok(views)
}

// PostgreSQL does not track references in string-bodied functions.
pub(super) async fn check_functions(db: &mut super::Session, names: &[&str]) -> Result<()> {
    let names: Vec<_> = names.iter().map(|name| name.to_ascii_lowercase()).collect();
    let candidates: Vec<(String, String, bool)> = sqlx::query_as(
        "SELECT pg_catalog.format('%I.%I', n.nspname, p.proname), p.prosrc,
                reference.folded OR l.lanname NOT IN ('sql', 'plpgsql')
         FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
         JOIN pg_catalog.pg_language l ON l.oid = p.prolang
         CROSS JOIN LATERAL (
             SELECT bool_or(literal) AS literal,
                    COALESCE(bool_or(pg_catalog.strpos(pg_catalog.lower(p.prosrc COLLATE pg_catalog.\"default\"),
                                pg_catalog.lower(name COLLATE pg_catalog.\"default\")) > 0)
                        FILTER (WHERE NOT literal AND octet_length(name) <> length(name)), false) AS folded
             FROM pg_catalog.unnest($1::text[]) name
             CROSS JOIN LATERAL (
                 SELECT pg_catalog.strpos(pg_catalog.lower(p.prosrc COLLATE pg_catalog.\"C\"), name) > 0 AS literal
             ) matching
         ) reference
         WHERE n.nspname NOT IN ('pg_catalog', 'information_schema') AND p.prokind IN ('f', 'p')
           AND (reference.literal OR reference.folded)",
    )
    .bind(&names)
    .fetch_all(db)
    .await?;
    for (function, body, may_reference_without_sql_tokens) in candidates {
        let possible_reference = may_reference_without_sql_tokens
            || Tokenizer::new(&PostgreSqlDialect {}, &body)
                .tokenize()
                .map_or(true, |mut tokens| {
                    tokens.retain(|token| !matches!(token, Token::Whitespace(_)));
                    // SQL assembled from string fragments can be passed to another routine.
                    tokens.windows(3).any(|tokens| {
                        matches!(
                            tokens,
                            [
                                Token::SingleQuotedString(_),
                                Token::StringConcat,
                                Token::SingleQuotedString(_)
                            ]
                        )
                    }) || tokens.into_iter().any(|token| match token {
                        Token::Word(word) => {
                            [
                                "execute",
                                "concat",
                                "concat_ws",
                                "format",
                                "query_to_xml",
                                "query_to_xmlschema",
                                "query_to_xml_and_xmlschema",
                                "dblink",
                                "dblink_exec",
                                "dblink_open",
                                "dblink_send_query",
                            ]
                            .iter()
                            .any(|executor| word.value.eq_ignore_ascii_case(executor))
                                || names
                                    .iter()
                                    .any(|name| word.value.eq_ignore_ascii_case(name))
                        }
                        token => {
                            let text = token.to_string().to_ascii_lowercase();
                            names.iter().any(|name| text.contains(name))
                        }
                    })
                });
        ensure!(
            !possible_reference,
            "function {function} may contain unresolved references; update or remove it separately"
        );
    }
    Ok(())
}
