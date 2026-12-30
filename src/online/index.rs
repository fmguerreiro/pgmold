use anyhow::{bail, ensure, Context as _, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::{PgConnection, Row};

use super::{q, qi, Context, Plan};
use crate::diff::MigrationOp;
use crate::model::{Index, IndexType, QualifiedName};

#[derive(Serialize, Deserialize)]
pub(super) struct IndexStep {
    schema: String,
    table: String,
    pub(super) name: String,
    drop_sql: String,
    action: IndexAction,
}

#[derive(Serialize, Deserialize)]
enum IndexAction {
    Build {
        create: String,
        expected: Index,
        oid: Option<i64>,
    },
    Drop {
        oid: i64,
        definition: String,
    },
}

impl IndexStep {
    pub(super) fn is_build(&self) -> bool {
        matches!(self.action, IndexAction::Build { .. })
    }

    pub(super) fn oid(&self) -> Option<i64> {
        match &self.action {
            IndexAction::Build { oid, .. } => *oid,
            IndexAction::Drop { oid, .. } => Some(*oid),
        }
    }

    pub(super) fn preview(&self) -> Value {
        let create = match &self.action {
            IndexAction::Build { create, .. } => Some(create),
            IndexAction::Drop { .. } => None,
        };
        json!({ "name": self.name, "create": create, "drop_sql": self.drop_sql })
    }
}

struct Existing {
    oid: i64,
    table: String,
    definition: String,
    valid: bool,
    constraint: bool,
    replica_identity: bool,
    ordinary: bool,
    unique: bool,
    method: String,
    columns: Vec<String>,
}

async fn existing(db: &mut PgConnection, schema: &str, name: &str) -> Result<Option<Existing>> {
    let row = sqlx::query(r#"
        SELECT c.oid::bigint AS oid, t.relname::text AS table_name,
          CASE WHEN i.indexrelid IS NOT NULL THEN pg_catalog.pg_get_indexdef(c.oid) END AS definition,
          COALESCE(i.indisvalid AND i.indisready AND i.indislive, false) AS valid,
          EXISTS (SELECT 1 FROM pg_catalog.pg_constraint con WHERE con.conindid = c.oid) AS constraint_backed,
          COALESCE(i.indisreplident, false) AS replica_identity,
          -- Only the deparser checks the default operator class for this column, not a compatible type.
          CASE WHEN c.relkind = 'i' AND c.reltablespace = 0 THEN
            pg_catalog.format(
              'CREATE %sINDEX %I ON %I.%I USING %I (%s)',
              CASE WHEN i.indisunique THEN 'UNIQUE ' ELSE '' END,
              c.relname, n.nspname, t.relname, am.amname, cols.quoted)
          END AS plain_definition,
          i.indisunique AS unique_index, am.amname::text AS method,
          COALESCE(cols.names, ARRAY[]::text[]) AS columns
        FROM pg_catalog.pg_class c
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        LEFT JOIN pg_catalog.pg_index i ON i.indexrelid = c.oid
        LEFT JOIN pg_catalog.pg_class t ON t.oid = i.indrelid
        LEFT JOIN pg_catalog.pg_am am ON am.oid = c.relam
        CROSS JOIN LATERAL (
          SELECT array_agg(a.attname::text ORDER BY k) AS names,
                 string_agg(quote_ident(a.attname), ', ' ORDER BY k) AS quoted
          FROM pg_catalog.generate_series(0, i.indnkeyatts - 1) k
          JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[k]
        ) cols
        WHERE n.nspname = $1 AND c.relname = $2
    "#).bind(schema).bind(name).fetch_optional(db).await?;
    row.map(|r| {
        let definition: Option<String> = r.try_get("definition")?;
        let plain: Option<String> = r.try_get("plain_definition")?;
        Ok(Existing {
            oid: r.try_get("oid")?,
            table: r
                .try_get::<Option<String>, _>("table_name")?
                .unwrap_or_default(),
            ordinary: plain.is_some() && definition == plain,
            definition: definition.unwrap_or_default(),
            valid: r.try_get("valid")?,
            constraint: r.try_get("constraint_backed")?,
            replica_identity: r.try_get("replica_identity")?,
            unique: r
                .try_get::<Option<bool>, _>("unique_index")?
                .unwrap_or(false),
            method: r
                .try_get::<Option<String>, _>("method")?
                .unwrap_or_default(),
            columns: r.try_get("columns")?,
        })
    })
    .transpose()
}

fn method(index: &Index) -> &'static str {
    match index.index_type {
        IndexType::BTree => "btree",
        IndexType::Hash => "hash",
        IndexType::Gin => "gin",
        IndexType::Gist => "gist",
        IndexType::Brin => "brin",
        IndexType::SpGist => "spgist",
    }
}

fn matches_build(found: &Existing, table: &str, expected: &Index) -> bool {
    found.table == table
        && found.ordinary
        && !found.constraint
        && !found.replica_identity
        && found.unique == expected.unique
        && found.method == method(expected)
        && found.columns == expected.columns
        && expected.predicate.is_none()
}

pub(super) async fn verify_simple(
    db: &mut PgConnection,
    table: &QualifiedName,
    index: &Index,
) -> Result<()> {
    let found = existing(db, &table.schema, &index.name)
        .await?
        .with_context(|| format!("index {} is missing", q(&table.schema, &index.name)))?;
    ensure!(
        found.valid && matches_build(&found, &table.name, index),
        "index {} is invalid, used for replica identity, or has unsupported or changed options",
        q(&table.schema, &index.name)
    );
    Ok(())
}

pub(super) fn build(table: &QualifiedName, index: &Index) -> Result<IndexStep> {
    ensure!(
        !index.is_constraint,
        "constraint-backed indexes cannot be built concurrently"
    );
    ensure!(
        index.predicate.is_none(),
        "online builds do not support partial indexes"
    );
    ensure!(
        !index.columns.is_empty() && index.columns.iter().all(|c| !c.contains('(')),
        "online indexes support ordinary columns only, not expressions"
    );
    ensure!(
        index.name.len() <= 63,
        "index name exceeds PostgreSQL's identifier limit"
    );
    let sql = crate::pg::sqlgen::generate_sql(&[MigrationOp::AddIndex {
        table: table.clone(),
        index: index.clone(),
    }])
    .into_iter()
    .next()
    .context("missing index SQL")?;
    let create = sql.replacen("INDEX ", "INDEX CONCURRENTLY ", 1);
    Ok(IndexStep {
        schema: table.schema.clone(),
        table: table.name.clone(),
        name: index.name.clone(),
        drop_sql: format!("DROP INDEX CONCURRENTLY {}", q(&table.schema, &index.name)),
        action: IndexAction::Build {
            create,
            expected: index.clone(),
            oid: None,
        },
    })
}

pub(super) async fn run(db: &mut PgConnection, step: &mut IndexStep) -> Result<()> {
    let create = match &step.action {
        IndexAction::Build { create, .. } => create,
        IndexAction::Drop { .. } => return drop_owned(db, step).await,
    };
    let found = match existing(db, &step.schema, &step.name).await? {
        Some(index) => index,
        None => {
            sqlx::query(create).execute(&mut *db).await.with_context(|| {
                format!("concurrent build of {} failed; an invalid index may require manual removal", q(&step.schema, &step.name))
            })?;
            existing(db, &step.schema, &step.name)
                .await?
                .context("created index is missing")?
        }
    };
    record_build(step, found)
}

pub(super) async fn reconcile(db: &mut PgConnection, step: &mut IndexStep) -> Result<()> {
    if let Some(found) = existing(db, &step.schema, &step.name).await? {
        record_build(step, found)?;
    }
    Ok(())
}

fn record_build(step: &mut IndexStep, found: Existing) -> Result<()> {
    let IndexAction::Build { expected, oid, .. } = &mut step.action else {
        bail!("cannot reconcile a drop as an index build");
    };
    ensure!(
        matches_build(&found, &step.table, expected),
        "index {} has a different definition; refusing to modify it",
        q(&step.schema, &step.name)
    );
    ensure!(
        found.valid,
        "index {} is invalid or incomplete; inspect it and remove it manually before retrying",
        q(&step.schema, &step.name)
    );
    *oid = Some(found.oid);
    Ok(())
}

pub(super) async fn drop_owned(db: &mut PgConnection, step: &IndexStep) -> Result<()> {
    let Some(found) = existing(db, &step.schema, &step.name).await? else {
        return Ok(());
    };
    // An interrupted concurrent drop can leave our index invalid.
    ensure!(
        Some(found.oid) == step.oid()
            && found.table == step.table
            && !found.constraint
            && !found.replica_identity,
        "cannot verify ownership of index {}; inspect it before retrying",
        q(&step.schema, &step.name)
    );
    let matches = match &step.action {
        IndexAction::Build { expected, .. } => matches_build(&found, &step.table, expected),
        IndexAction::Drop { definition, .. } => found.definition == *definition,
    };
    ensure!(
        matches,
        "index {} changed since planning; refusing to drop it",
        q(&step.schema, &step.name)
    );
    sqlx::query(&step.drop_sql).execute(db).await?;
    Ok(())
}

pub(super) async fn plan(ctx: &mut Context<'_>) -> Result<Plan> {
    let mut table: Option<QualifiedName> = None;
    let mut adds = Vec::new();
    let mut drops = Vec::new();
    let mut renames = Vec::new();
    for op in &ctx.migration.ops {
        let t = match op {
            MigrationOp::AddIndex { table, index } => {
                adds.push(index.clone());
                table
            }
            MigrationOp::DropIndex { table, index_name } => {
                drops.push(index_name.clone());
                table
            }
            MigrationOp::RenameIndex { table, from, to } => {
                renames.push((from.clone(), to.clone()));
                table
            }
            _ => bail!("online index migration cannot be mixed with other changes"),
        };
        if let Some(previous) = &table {
            ensure!(
                previous == t,
                "online index migration must target one table"
            );
        }
        table = Some(t.clone());
    }
    let table = table.context("no index changes")?;
    ensure!(
        renames.is_empty() || (adds.is_empty() && drops.is_empty()),
        "index renames cannot be mixed with builds or drops"
    );
    let mut plan = Plan {
        kind: super::Kind::Index,
        schema: table.schema.clone(),
        table: table.name.clone(),
        rollback_until: if drops.is_empty() {
            super::RollbackUntil::Complete
        } else {
            super::RollbackUntil::Start
        },
        ..Default::default()
    };
    let mut drop_steps = Vec::new();
    for name in &drops {
        let found = existing(ctx.db, &table.schema, name)
            .await?
            .with_context(|| format!("index {} is missing", q(&table.schema, name)))?;
        ensure!(
            found.table == table.name && !found.constraint && !found.replica_identity && found.valid,
            "index {} is invalid, constraint-backed, used for replica identity, or belongs to another table",
            q(&table.schema, name)
        );
        drop_steps.push(IndexStep {
            schema: table.schema.clone(),
            table: table.name.clone(),
            name: name.clone(),
            drop_sql: format!("DROP INDEX CONCURRENTLY {}", q(&table.schema, name)),
            action: IndexAction::Drop {
                oid: found.oid,
                definition: found.definition,
            },
        });
    }
    for (n, index) in adds.iter().enumerate() {
        let replacement = drops.contains(&index.name);
        ensure!(
            index.name.len() <= 63,
            "index name exceeds PostgreSQL's identifier limit"
        );
        if !replacement {
            ensure!(
                existing(ctx.db, &table.schema, &index.name)
                    .await?
                    .is_none(),
                "index destination {} is already occupied",
                q(&table.schema, &index.name)
            );
        }
        let mut target = index.clone();
        target.name = format!(
            "pgmold_{}_{}",
            ctx.version.trim_start_matches("pgmold_v_"),
            n
        );
        plan.complete.push(format!(
            "ALTER INDEX {} RENAME TO {}",
            q(&table.schema, &target.name),
            qi(&index.name)
        ));
        ensure!(
            existing(ctx.db, &table.schema, &target.name)
                .await?
                .is_none(),
            "index name {} is already occupied",
            q(&table.schema, &target.name)
        );
        plan.indexes.push(build(&table, &target)?);
    }
    plan.indexes.extend(drop_steps);
    for (from, to) in renames {
        ensure!(
            to.len() <= 63,
            "index rename destination exceeds PostgreSQL's identifier limit"
        );
        let found = existing(ctx.db, &table.schema, &from)
            .await?
            .context("source index is missing")?;
        ensure!(
            found.table == table.name && found.valid && !found.constraint,
            "source index is invalid, constraint-backed, or belongs to another table"
        );
        ensure!(
            existing(ctx.db, &table.schema, &to).await?.is_none(),
            "index rename destination is occupied"
        );
        plan.complete.push(format!(
            "ALTER INDEX {} RENAME TO {}",
            q(&table.schema, &from),
            qi(&to)
        ));
    }
    if !drops.is_empty() {
        plan.details.push("Concurrent index drops are irreversible once started; replacements build before dropping the old index.".into());
    }
    Ok(plan)
}
