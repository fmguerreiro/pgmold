use anyhow::{bail, ensure, Context as _, Result};

use super::{q, views, Context, Plan};
use crate::diff::MigrationOp;
use crate::model::QualifiedName;
use crate::pg::sqlgen::generate_sql;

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
    views::check_functions(ctx.db, &names).await?;
    let views = views::plan(ctx, &physical, target_name, &projection, None).await?;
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
        kind: if table_rename.is_some() {
            super::Kind::TableRename
        } else {
            super::Kind::Rename
        },
        schema: physical.schema.clone(),
        table: physical.name.clone(),
        expose: views.expose,
        version_schemas: views.schemas,
        complete,
        rollback: views.cleanup.clone(),
        cleanup: views.cleanup,
        rollback_until: super::RollbackUntil::Complete,
        details: vec![format!(
            "{physical} -> {target}; {} column rename(s), no data copy",
            columns.len()
        )],
        changed_columns: columns.into_iter().map(|(_, from, _)| from).collect(),
        ..Plan::default()
    })
}
