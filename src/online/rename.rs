use anyhow::{bail, ensure, Context as _, Result};
use sqlparser::{
    dialect::PostgreSqlDialect,
    tokenizer::{Token, Tokenizer},
};
use sqlx::Row;

use super::{q, qi, Context, Plan};
use crate::diff::MigrationOp;
use crate::model::QualifiedName;
use crate::pg::sqlgen::generate_sql;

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

// Invoker views require SELECT on every projected base column, even for a narrower query.
pub(super) async fn views(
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
            if !acl.get::<bool, _>("sel") {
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

pub(super) async fn plan(ctx: &mut Context<'_>) -> Result<Plan> {
    let mut table_rename = None;
    let mut columns = Vec::new();
    for op in &ctx.migration.ops {
        match op {
            MigrationOp::RenameTable { schema, from, to } => {
                ensure!(table_rename.is_none(), "online rename supports one table rename");
                table_rename = Some((QualifiedName::new(schema, from), to.clone()));
            }
            MigrationOp::RenameColumn { table, from, to } => columns.push((table.clone(), from.clone(), to.clone())),
            MigrationOp::AlterPolicy { .. } | MigrationOp::CreatePolicy(_) | MigrationOp::DropPolicy { .. } => {}
            _ => bail!("unsupported operation in online rename: {op:?}; separate it into another migration"),
        }
    }
    let physical = if let Some((table, _)) = &table_rename {
        table.clone()
    } else {
        columns
            .first()
            .context("online rename requires a table or column rename")?
            .0
            .clone()
    };
    let target_name = table_rename
        .as_ref()
        .map(|(_, to)| to.as_str())
        .unwrap_or(&physical.name);
    let target = QualifiedName::new(&physical.schema, target_name);
    for (table, _, _) in &columns {
        ensure!(
            table == &target || table == &physical,
            "online rename supports one table, not {table}"
        );
    }
    for op in &ctx.migration.ops {
        let policy_table = match op {
            MigrationOp::AlterPolicy { table, .. } | MigrationOp::DropPolicy { table, .. } => {
                Some(table.clone())
            }
            MigrationOp::CreatePolicy(policy) => {
                Some(QualifiedName::new(&policy.table_schema, &policy.table))
            }
            _ => None,
        };
        if let Some(table) = policy_table {
            ensure!(
                table == target,
                "policy change on {table} is outside the renamed table {target}"
            );
        }
    }
    let attrs: Vec<String> = sqlx::query_scalar(
        "SELECT a.attname::text FROM pg_catalog.pg_attribute a WHERE a.attrelid = $1::pg_catalog.regclass AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum",
    ).bind(q(&physical.schema, &physical.name)).fetch_all(&mut *ctx.db).await?;
    ensure!(!attrs.is_empty(), "table {physical} has no visible columns");
    let projection: Vec<_> = attrs
        .into_iter()
        .map(|name| {
            let exposed = columns
                .iter()
                .find(|(_, from, _)| from == &name)
                .map(|(_, _, to)| to.clone())
                .unwrap_or_else(|| name.clone());
            (name, exposed)
        })
        .collect();
    for (_, from, _) in &columns {
        ensure!(
            projection.iter().any(|(name, _)| name == from),
            "column {physical}.{from} does not exist"
        );
    }
    let mut exposed_names = std::collections::HashSet::new();
    for (_, name) in &projection {
        ensure!(
            exposed_names.insert(name),
            "online rename creates duplicate exposed column {name:?}"
        );
    }
    let trigger: Option<String> = sqlx::query_scalar("SELECT t.tgname::text FROM pg_catalog.pg_trigger t WHERE t.tgrelid = $1::pg_catalog.regclass AND NOT t.tgisinternal LIMIT 1")
        .bind(q(&physical.schema, &physical.name)).fetch_optional(&mut *ctx.db).await?;
    ensure!(
        trigger.is_none(),
        "trigger {:?} on {physical} may contain unresolved SQL; remove or update it separately",
        trigger.unwrap_or_default()
    );
    let mut names = vec![physical.name.as_str()];
    names.extend(columns.iter().map(|(_, from, _)| from.as_str()));
    check_functions(ctx.db, &names).await?;
    let views = views(ctx, &physical, target_name, &projection, None).await?;
    let mut complete = Vec::new();
    if let Some((_, to)) = &table_rename {
        complete.extend(generate_sql(&[MigrationOp::RenameTable {
            schema: physical.schema.clone(),
            from: physical.name.clone(),
            to: to.clone(),
        }]));
    }
    for (_, from, to) in &columns {
        complete.extend(generate_sql(&[MigrationOp::RenameColumn {
            table: target.clone(),
            from: from.clone(),
            to: to.clone(),
        }]));
    }
    for op in &ctx.migration.ops {
        if matches!(
            op,
            MigrationOp::AlterPolicy { .. }
                | MigrationOp::CreatePolicy(_)
                | MigrationOp::DropPolicy { .. }
        ) {
            complete.extend(generate_sql(std::slice::from_ref(op)));
        }
    }
    Ok(Plan {
        kind: "rename".into(),
        schema: physical.schema.clone(),
        table: physical.name.clone(),
        expose: views.expose,
        version_schemas: views.schemas,
        complete,
        rollback: views.cleanup.clone(),
        cleanup: views.cleanup,
        rollback_until: "complete".into(),
        details: vec![format!(
            "{physical} -> {target}; {} column rename(s), no data copy",
            columns.len()
        )],
        changed_columns: columns.into_iter().map(|(_, from, _)| from).collect(),
        ..Plan::default()
    })
}
