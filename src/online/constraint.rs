use std::collections::HashSet;

use anyhow::{bail, ensure, Result};

use super::{q, qi, Context, Plan};
use crate::diff::MigrationOp;
use crate::model::QualifiedName;

pub(super) async fn plan(ctx: &mut Context<'_>) -> Result<Plan> {
    let mut result = Plan {
        kind: super::Kind::Constraint,
        rollback_until: super::RollbackUntil::Complete,
        ..Default::default()
    };
    let mut table: Option<&QualifiedName> = None;
    let mut names = HashSet::new();

    for (index, op) in ctx.migration.ops.iter().enumerate() {
        let (op_table, name, install, not_null_column) = match op {
            MigrationOp::AddCheckConstraint {
                table,
                check_constraint,
            } => {
                let sql = crate::pg::sqlgen::generate_sql(std::slice::from_ref(op));
                (table, check_constraint.name.clone(), sql[0].trim_end_matches(';').to_string(), None)
            }
            MigrationOp::AddForeignKey { table, foreign_key } => {
                let sql = crate::pg::sqlgen::generate_sql(std::slice::from_ref(op));
                (table, foreign_key.name.clone(), sql[0].trim_end_matches(';').to_string(), None)
            }
            MigrationOp::AlterColumn { table, column, changes }
                if changes.nullable == Some(false)
                    && changes.data_type.is_none()
                    && changes.default.is_none() =>
            {
                let name = format!("{}_nn_{}", ctx.version, index);
                let sql = format!(
                    "ALTER TABLE {} ADD CONSTRAINT {} CHECK ({} IS NOT NULL)",
                    q(&table.schema, &table.name), qi(&name), qi(column)
                );
                (table, name, sql, Some(column))
            }
            _ => bail!("online constraint migrations only add CHECK or FOREIGN KEY constraints or set existing columns NOT NULL"),
        };
        if let Some(previous) = table {
            ensure!(
                previous == op_table,
                "online constraint migrations must affect one table"
            );
        } else {
            table = Some(op_table);
            result.schema = op_table.schema.clone();
            result.table = op_table.name.clone();
        }
        ensure!(
            name.len() <= 63,
            "constraint name exceeds PostgreSQL's identifier limit"
        );
        ensure!(
            names.insert(name.clone()),
            "duplicate constraint name {name}"
        );
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint c JOIN pg_catalog.pg_class t ON t.oid = c.conrelid JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace WHERE n.nspname = $1 AND t.relname = $2 AND c.conname = $3)",
        )
        .bind(&op_table.schema)
        .bind(&op_table.name)
        .bind(&name)
        .fetch_one(&mut *ctx.db)
        .await?;
        ensure!(
            !exists,
            "constraint {name} already exists on {}",
            q(&op_table.schema, &op_table.name)
        );

        let relation = q(&op_table.schema, &op_table.name);
        result.install.push(format!("{install} NOT VALID"));
        result.validate.push(format!(
            "ALTER TABLE {relation} VALIDATE CONSTRAINT {}",
            qi(&name)
        ));
        if let Some(column) = not_null_column {
            result.complete.push(format!(
                "ALTER TABLE {relation} ALTER COLUMN {} SET NOT NULL",
                qi(column)
            ));
            result.complete.push(format!(
                "ALTER TABLE {relation} DROP CONSTRAINT {}",
                qi(&name)
            ));
            result.internal_constraints.push(name.clone());
        }
        result.rollback.push(format!(
            "ALTER TABLE {relation} DROP CONSTRAINT {}",
            qi(&name)
        ));
    }
    Ok(result)
}
