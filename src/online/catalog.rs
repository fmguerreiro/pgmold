use super::{
    state::{self, Phase, State},
    Session,
};
use crate::model::{qualified_name, Schema};
use crate::pg::connection::PgConnection;
use crate::util;
use anyhow::{ensure, Result};

impl State {
    pub async fn check_table_identity(&self, db: &mut Session) -> Result<()> {
        let relation = super::q(&self.plan.schema, &self.plan.table);
        let oid: Option<i64> = sqlx::query_scalar("SELECT to_regclass($1)::oid::bigint")
            .bind(&relation)
            .fetch_one(db)
            .await?;
        ensure!(
            oid == Some(self.table_oid),
            "unexpected catalog change: migration table {relation} was replaced"
        );
        Ok(())
    }

    pub async fn snapshot(&self, db: &mut Session) -> Result<String> {
        // A concurrent build may commit before its checkpoint; verify its name in index::run.
        let pending = match self.phase {
            Phase::Indexing => self.plan.indexes.get(self.cursor),
            Phase::RollingBack => self
                .cursor
                .checked_sub(1)
                .and_then(|i| self.plan.indexes.get(i)),
            _ => None,
        }
        .map(|step| step.name.as_str());
        Ok(sqlx::query_scalar(include_str!("catalog.sql"))
            .bind(&self.plan.schema)
            .bind(&self.plan.version_schemas)
            .bind(pending)
            .bind(self.table_oid)
            .bind(&self.plan.changed_columns)
            .fetch_one(db)
            .await?)
    }

    pub async fn check_roles(&self, db: &mut Session) -> Result<()> {
        super::views::check_roles(db, &self.options.roles, &self.plan.schema).await
    }

    pub async fn check_catalog(&self, db: &mut Session) -> Result<()> {
        ensure!(self.catalog == self.snapshot(db).await?, "unexpected catalog change during migration {}; restore the expected objects before retrying", self.id);
        self.check_roles(db).await
    }

    fn exclude(&self, schema: &mut Schema) {
        let plan = &self.plan;
        for version in &plan.version_schemas {
            schema.schemas.remove(version);
        }
        schema
            .views
            .retain(|_, v| !plan.version_schemas.contains(&v.schema));
        if self.phase == Phase::Completed {
            return;
        }
        if let Some(t) = schema
            .tables
            .get_mut(&qualified_name(&plan.schema, &plan.table))
        {
            t.columns
                .retain(|name, _| !plan.internal_columns.contains(name));
            t.column_order
                .retain(|name| !plan.internal_columns.contains(name));
            t.check_constraints
                .retain(|c| !plan.internal_constraints.contains(&c.name));
            t.indexes.retain(|i| {
                !plan
                    .indexes
                    .iter()
                    .take(self.cursor)
                    .any(|s| s.is_build() && s.name == i.name)
            });
        }
        schema.triggers.retain(|_, t| {
            !(t.target_schema == plan.schema
                && t.target_name == plan.table
                && plan.internal_triggers.contains(&t.name))
        });
    }
}

pub(crate) async fn exclude_internal(
    connection: &PgConnection,
    schema: &mut Schema,
) -> util::Result<()> {
    let mut db = connection.pool().acquire().await.map_err(state::error)?;
    if let Some(state) = state::load_state(&mut db, true)
        .await
        .map_err(state::error)?
    {
        schema.schemas.remove("_pgmold");
        schema.tables.remove("_pgmold.migration");
        if state.active() && state.snapshot(&mut db).await.map_err(state::error)? == state.catalog {
            schema.functions.retain(|_, f| {
                f.schema != "_pgmold" || !state.plan.internal_triggers.contains(&f.name)
            });
            state.exclude(schema);
        }
    }
    Ok(())
}
