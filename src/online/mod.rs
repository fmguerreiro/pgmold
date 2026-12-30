mod catalog;
mod constraint;
mod copy;
mod execute;
mod index;
mod rename;
mod state;
mod views;

use crate::diff::{MigrationOp, Rename};
use crate::filter::{filter_by_target_schemas, Filter};
use crate::pg::connection::PgConnection;
use crate::plan::{compute_migration_plan, MigrationPlan, PlanOptions};
use crate::provider::load_schema_from_sources;
use anyhow::{bail, ensure, Context as _, Result};
use index::IndexStep;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::PgConnection as Session;
use state::{Phase, State};

pub(crate) use catalog::exclude_internal;
pub use execute::action;
pub use state::{active, begin_apply, status};

#[derive(Debug, Serialize, Deserialize)]
pub struct Options {
    pub forward: Option<String>,
    pub reverse: Option<String>,
    pub populate: Option<String>,
    pub roles: Vec<String>,
    pub batch_size: i64,
    pub batch_delay_ms: u64,
    pub lock_timeout_ms: u64,
}

struct Context<'a> {
    migration: &'a MigrationPlan,
    options: &'a Options,
    db: &'a mut Session,
    version: &'a str,
}

#[derive(Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Kind {
    #[default]
    Rename,
    TableRename,
    Required,
    Convert,
    Index,
    Constraint,
}

impl Kind {
    fn family(self) -> Self {
        match self {
            Self::TableRename => Self::Rename,
            other => other,
        }
    }
}

#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum RollbackUntil {
    #[default]
    Start,
    Ready,
    Complete,
}

#[derive(Default, Serialize, Deserialize)]
struct Plan {
    kind: Kind,
    schema: String,
    table: String,
    search_path: Option<String>,
    version_schemas: Vec<String>,
    install: Vec<String>,
    batch: Option<String>,
    indexes: Vec<IndexStep>,
    validate: Vec<String>,
    expose: Vec<String>,
    complete: Vec<String>,
    rollback: Vec<String>,
    cleanup: Vec<String>,
    rollback_until: RollbackUntil,
    details: Vec<String>,
    changed_columns: Vec<String>,
    internal_columns: Vec<String>,
    internal_triggers: Vec<String>,
    internal_constraints: Vec<String>,
}

impl Plan {
    fn preview(&self) -> Value {
        json!({
            "kind": self.kind.family(), "schema": self.schema, "table": self.table,
            "search_path": self.search_path, "rollback_until": self.rollback_until,
            "details": self.details, "install": self.install, "batch": self.batch,
            "indexes": self.indexes.iter().map(IndexStep::preview).collect::<Vec<_>>(),
            "validate": self.validate, "expose": self.expose, "complete": self.complete,
            "rollback": self.rollback, "cleanup": self.cleanup,
        })
    }
}

fn qi(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}
fn q(schema: &str, name: &str) -> String {
    format!("{}.{}", qi(schema), qi(name))
}
fn lit(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

async fn classify(ctx: &mut Context<'_>) -> Result<(Plan, i64)> {
    use MigrationOp::*;
    let ops = &ctx.migration.ops;
    let opts = ctx.options;
    ensure!(!ops.is_empty(), "no changes to migrate");
    ensure!(
        ctx.migration.rename_warnings.is_empty(),
        "stale rename: {:?}",
        ctx.migration.rename_warnings
    );
    ensure!(
        cfg!(feature = "experimental-online")
            || (ops.iter().any(|op| matches!(op, RenameColumn { .. }))
                && !ops.iter().any(|op| matches!(op, RenameTable { .. }))),
        "only online column renames are enabled; other changes require experimental-online"
    );
    if !opts.roles.is_empty() {
        views::check_defaults(ctx.db).await?;
    }
    let rename = ops
        .iter()
        .any(|op| matches!(op, RenameColumn { .. } | RenameTable { .. }));
    let copy = ops.iter().any(|op| match op {
        AlterColumn { changes, .. } => changes.data_type.is_some(),
        AddColumn { column, .. } => !column.nullable,
        _ => false,
    });
    ensure!(
        copy || (opts.forward.is_none() && opts.reverse.is_none() && opts.populate.is_none()),
        "conversion or population rule without a matching column change"
    );
    if rename || copy {
        ensure!(
            !opts.roles.is_empty(),
            "specify --role for each application role using the new view"
        );
    } else {
        ensure!(opts.roles.is_empty(), "--role requires a version view");
    }
    let mut plan = if rename {
        rename::plan(ctx).await?
    } else if copy {
        copy::plan(ctx).await?
    } else if ops
        .iter()
        .all(|op| matches!(op, AddIndex { .. } | DropIndex { .. } | RenameIndex { .. }))
    {
        index::plan(ctx).await?
    } else if ops.iter().all(|op| {
        matches!(
            op,
            AddCheckConstraint { .. } | AddForeignKey { .. } | AlterColumn { .. }
        )
    }) {
        constraint::plan(ctx).await?
    } else {
        bail!("unsupported online operations; split the migration or specify an explicit rename: {ops:?}")
    };
    let table_oid: i64 = sqlx::query_scalar(
        "SELECT c.oid::bigint FROM pg_class c
         WHERE c.oid=to_regclass($1) AND c.relkind='r'
           AND NOT EXISTS(SELECT FROM pg_inherits WHERE inhparent=c.oid OR inhrelid=c.oid)",
    )
    .bind(q(&plan.schema, &plan.table))
    .fetch_optional(&mut *ctx.db)
    .await?
    .context("online changes require an ordinary, non-inherited, unpartitioned table")?;
    if rename || copy {
        plan.search_path = Some(format!(
            "pg_catalog, {}, {}, pg_temp",
            plan.version_schemas
                .iter()
                .map(|s| qi(s))
                .collect::<Vec<_>>()
                .join(", "),
            qi(&plan.schema)
        ));
    }
    Ok((plan, table_oid))
}

fn identity(
    target: &str,
    schemas: &[String],
    renames: &[Rename],
    options: &Options,
) -> Result<String> {
    let bytes = serde_json::to_vec(&(target, schemas, format!("{renames:?}"), options))?;
    Ok(hex::encode(Sha256::digest(bytes)))
}

struct Request<'a> {
    sources: &'a [String],
    schemas: &'a [String],
    renames: Vec<Rename>,
    options: Options,
}

impl Request<'_> {
    async fn compile(self, connection: &PgConnection, db: &mut Session) -> Result<State> {
        let planning = connection.for_online_plan(self.options.lock_timeout_ms);
        let migration = compute_migration_plan(
            self.sources,
            &planning,
            self.schemas,
            &Filter::new(&[], &[], &[], &[])?,
            &PlanOptions {
                manage_grants: true,
                renames: self.renames.clone(),
                ..Default::default()
            },
        )
        .await?;
        let target = migration.target_schema.fingerprint();
        let key = identity(&target, self.schemas, &self.renames, &self.options)?;
        let version = format!("pgmold_v_{}", &key[..16]);
        let (plan, table_oid) = classify(&mut Context {
            migration: &migration,
            options: &self.options,
            db,
            version: &version,
        })
        .await?;
        Ok(State::new(
            plan,
            table_oid,
            self.options,
            key,
            migration.current_schema.fingerprint(),
            target,
        ))
    }
}

pub async fn preview(
    connection: &PgConnection,
    sources: &[String],
    schemas: &[String],
    renames: Vec<Rename>,
    options: Options,
) -> Result<Value> {
    let mut db = state::session(connection, false).await?;
    ensure!(
        state::load(&mut db).await?.is_none_or(|s| !s.active()),
        "migration active; use status"
    );
    state::configure(&mut db, &options).await?;
    let state = Request {
        sources,
        schemas,
        renames,
        options,
    }
    .compile(connection, &mut db)
    .await?;
    Ok(state.plan.preview())
}

pub async fn start(
    connection: &PgConnection,
    sources: &[String],
    schemas: &[String],
    renames: Vec<Rename>,
    options: Options,
) -> Result<Value> {
    let mut db = state::session(connection, true).await?;
    state::configure(&mut db, &options).await?;
    let prior = state::load(&mut db).await?;
    let mut state = if let Some(current) = prior.filter(|s| s.active()) {
        current.ensure_supported()?;
        let target = filter_by_target_schemas(&load_schema_from_sources(sources)?, schemas);
        ensure!(
            current.key == identity(&target.fingerprint(), schemas, &renames, &options)?,
            "migration {} is active with a different plan",
            current.id
        );
        current.check_catalog(&mut db).await?;
        ensure!(
            current.phase != Phase::RollingBack,
            "rollback in progress; retry rollback"
        );
        current
    } else {
        let mut state = Request {
            sources,
            schemas,
            renames,
            options,
        }
        .compile(connection, &mut db)
        .await?;
        state.install(&mut db).await?;
        state
    };
    state.advance(&mut db).await?;
    state::release(db).await?;
    Ok(state.report())
}
