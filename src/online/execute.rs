use super::{
    index,
    state::{self, Phase, State},
    Kind, Session,
};
use crate::pg::connection::PgConnection;
use anyhow::{bail, ensure, Context, Result};
use serde_json::Value;
use sqlx::Connection;
use std::time::{Duration, Instant};

const SAMPLE_INTERVAL: Duration = Duration::from_millis(250);
const INITIAL_DELAY_MS: u64 = 20;
const MAX_DELAY_MS: u64 = 50;

async fn copy_pressure(db: &mut Session) -> Result<(bool, bool), sqlx::Error> {
    sqlx::query_as(
        "SELECT COALESCE(bool_or(backend_type = 'client backend' AND state = 'active'
                AND (wait_event = 'WALWrite' OR
                     (wait_event_type IN ('Lock', 'IO')
                      AND query_start < statement_timestamp() - interval '20 milliseconds'))), false),
            COALESCE(bool_or(backend_type IS NULL OR
                             (backend_type = 'client backend' AND state = 'disabled')), false)
         FROM pg_catalog.pg_stat_activity
         WHERE datname = current_database() AND pid <> pg_backend_pid()",
    )
    .fetch_one(db)
    .await
}

async fn statements(db: &mut Session, sql: &[String]) -> Result<()> {
    let batch;
    let sql = match sql {
        [] => return Ok(()),
        [statement] => statement,
        _ => {
            batch = sql.join("\n;\n");
            &batch
        }
    };
    sqlx::raw_sql(sql).execute(db).await?;
    Ok(())
}

impl State {
    async fn wait_for_table_maintenance(&self, db: &mut Session) -> Result<bool> {
        // An owner can run DDL even after revoking the privileges required by LOCK.
        let can_lock: bool = sqlx::query_scalar(
            "SELECT COALESCE(has_table_privilege($1::bigint::oid,
                CASE WHEN current_setting('server_version_num')::int >= 170000
                THEN 'MAINTAIN, UPDATE, DELETE, TRUNCATE' ELSE 'UPDATE, DELETE, TRUNCATE' END), false)",
        )
        .bind(self.table_oid)
        .fetch_one(&mut *db)
        .await?;
        if can_lock {
            // Wait for VACUUM without queuing an exclusive lock ahead of application traffic.
            sqlx::query(&format!(
                "LOCK TABLE ONLY {} IN SHARE UPDATE EXCLUSIVE MODE",
                super::q(&self.plan.schema, &self.plan.table)
            ))
            .execute(db)
            .await?;
        }
        Ok(can_lock)
    }

    async fn checkpoint(&mut self, db: &mut Session, phase: Phase) -> Result<()> {
        if phase.visible() {
            self.check_roles(db).await?;
        }
        self.phase = phase;
        if self.active() {
            self.catalog = self.snapshot(db).await?;
        } else {
            self.catalog.clear();
        }
        self.save(db).await
    }

    pub async fn install(&mut self, db: &mut Session) -> Result<()> {
        let mut tx = db.begin().await?;
        self.id = state::initialize(&mut tx).await?;
        state::mark_activity(&mut tx, true).await?;
        if !self.plan.install.is_empty() {
            self.wait_for_table_maintenance(&mut tx).await?;
        }
        self.check_table_identity(&mut tx).await?;
        statements(&mut tx, &self.plan.install).await?;
        let phase = if self.plan.batch.is_some() {
            Phase::Copying
        } else if !self.plan.indexes.is_empty() {
            Phase::Indexing
        } else if !self.plan.validate.is_empty() {
            Phase::Validating
        } else {
            statements(&mut tx, &self.plan.expose).await?;
            Phase::Ready
        };
        self.check_table_identity(&mut tx).await?;
        self.checkpoint(&mut tx, phase).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn copy(&mut self, db: &mut Session) -> Result<()> {
        let batch = self.plan.batch.as_deref().context("missing batch SQL")?;
        let minimum = self.options.batch_delay_ms;
        let initial_delay = INITIAL_DELAY_MS.max(minimum);
        let mut delay = initial_delay;
        let mut next_sample = (minimum < MAX_DELAY_MS).then(|| Instant::now() + SAMPLE_INTERVAL);
        loop {
            let mut tx = db.begin().await?;
            // A generic plan cannot use the primary key cursor as an index bound.
            let (count, last_key): (i64, Option<String>) = sqlx::query_as(batch)
                .persistent(false)
                .bind(&self.last_key)
                .fetch_one(&mut *tx)
                .await
                .map_err(|e| anyhow::anyhow!("batch after {} rows failed ({}); check locks and repair non-reversible values before resume", self.rows, e.as_database_error().and_then(|e| e.code()).unwrap_or_default()))?;
            if count == 0 {
                self.check_catalog(&mut tx).await?;
                let next = if self.plan.indexes.is_empty() {
                    Phase::Validating
                } else {
                    Phase::Indexing
                };
                self.checkpoint(&mut tx, next).await?;
                tx.commit().await?;
                return Ok(());
            }
            self.rows += count as u64;
            self.last_key = last_key;
            self.save(&mut tx).await?;
            tx.commit().await?;
            if delay > 0 {
                tokio::time::sleep(Duration::from_millis(delay)).await;
            }
            if next_sample.is_some_and(|at| Instant::now() >= at) {
                delay = match copy_pressure(db).await {
                    Ok((true, masked)) => {
                        let floor = if masked { initial_delay } else { minimum };
                        (delay + 5).clamp(floor, MAX_DELAY_MS)
                    }
                    Ok((false, false)) => delay.saturating_sub(1).max(minimum),
                    Ok((false, true)) => delay.max(initial_delay),
                    Err(sqlx::Error::Database(e)) if e.code().as_deref() == Some("42501") => {
                        next_sample = None;
                        initial_delay
                    }
                    Err(e) => return Err(e.into()),
                };
                next_sample = next_sample.map(|_| Instant::now() + SAMPLE_INTERVAL);
            }
        }
    }

    async fn indexes(&mut self, db: &mut Session) -> Result<()> {
        while let Some(step) = self.plan.indexes.get_mut(self.cursor) {
            index::run(db, step).await?;
            self.check_catalog(db).await?;
            self.cursor += 1;
            self.checkpoint(db, Phase::Indexing).await?;
        }
        self.checkpoint(db, Phase::Validating).await
    }

    pub async fn advance(&mut self, db: &mut Session) -> Result<()> {
        if self.phase == Phase::Copying {
            self.copy(db).await?;
        }
        if self.phase == Phase::Indexing {
            self.indexes(db).await?;
        }
        if self.phase == Phase::Validating {
            let mut tx = db.begin().await?;
            self.check_catalog(&mut tx).await?;
            if let Err(err) = statements(&mut tx, &self.plan.validate).await {
                if self.plan.batch.is_some() {
                    bail!("copy validation failed; check data and locks, then resume");
                }
                return Err(
                    err.context("validation failed; repair existing rows and resume or roll back")
                );
            }
            statements(&mut tx, &self.plan.expose).await?;
            self.checkpoint(&mut tx, Phase::Ready).await?;
            tx.commit().await?;
        }
        Ok(())
    }

    async fn rollback(&mut self, db: &mut Session) -> Result<()> {
        ensure!(self.can_rollback(), "rollback is no longer safe");
        if !self.plan.indexes.is_empty() && self.phase != Phase::Copying {
            if self.phase != Phase::RollingBack {
                // Include a possible build committed immediately before disconnect.
                if let Some(step) = self.plan.indexes.get_mut(self.cursor) {
                    index::reconcile(db, step).await?;
                    self.cursor += usize::from(step.oid().is_some());
                }
                self.checkpoint(db, Phase::RollingBack).await?;
            }
            while self.cursor > 0 {
                index::drop_owned(db, &self.plan.indexes[self.cursor - 1]).await?;
                self.check_catalog(db).await?;
                self.cursor -= 1;
                self.checkpoint(db, Phase::RollingBack).await?;
            }
        }
        self.finish(db, Phase::RolledBack).await
    }

    async fn finish(&mut self, db: &mut Session, next: Phase) -> Result<()> {
        let mut tx = db.begin().await?;
        let (sql, changes_table) = match next {
            Phase::Completed => (&self.plan.complete, self.plan.kind != Kind::Index),
            Phase::RolledBack => (
                &self.plan.rollback,
                matches!(
                    self.plan.kind,
                    Kind::Constraint | Kind::Convert | Kind::Required
                ),
            ),
            Phase::Cleaned => (&self.plan.cleanup, false),
            _ => unreachable!(),
        };
        if next != Phase::Completed && !sql.is_empty() {
            // Acquire the state-table lock without changing the catalog fingerprint.
            state::mark_activity(&mut tx, true).await?;
        }
        let changes_table = changes_table && !sql.is_empty();
        let prelocked = changes_table && self.wait_for_table_maintenance(&mut tx).await?;
        if !sql.is_empty() {
            self.check_catalog(&mut tx).await?;
        }
        statements(&mut tx, sql).await?;
        if changes_table && !prelocked {
            if self.plan.kind.family() == Kind::Rename {
                // The rename must hold an exclusive lock on the original table.
                let locked: bool = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT FROM pg_locks
                        WHERE pid=pg_backend_pid() AND relation=$1::bigint::oid
                          AND database=(SELECT oid FROM pg_database WHERE datname=current_database())
                          AND mode='AccessExclusiveLock' AND granted)",
                )
                .bind(self.table_oid)
                .fetch_one(&mut *tx)
                .await?;
                ensure!(
                    locked,
                    "unexpected catalog change: migration did not lock its original table"
                );
            } else {
                self.check_table_identity(&mut tx).await?;
            }
        }
        if next != Phase::Completed {
            state::mark_activity(&mut tx, false).await?;
        }
        self.checkpoint(&mut tx, next).await?;
        tx.commit().await?;
        Ok(())
    }
}

pub async fn action(
    connection: &PgConnection,
    id: &str,
    action: &str,
    drained: bool,
) -> Result<Value> {
    let mut db = state::session(connection, true).await?;
    let mut state = state::load(&mut db).await?.context("no online migration")?;
    ensure!(state.id == id, "stale migration ID; check online status");
    state.ensure_supported()?;
    ensure!(
        drained || action == "resume",
        "confirm clients have left the old interface with --drained"
    );
    state::configure(&mut db, &state.options).await?;
    if state.active() {
        state.check_catalog(&mut db).await?;
    }
    match (action, state.phase) {
        ("complete", Phase::Completed)
        | ("cleanup", Phase::Cleaned)
        | ("rollback", Phase::RolledBack) => (),
        ("resume", Phase::Copying | Phase::Indexing | Phase::Validating | Phase::Ready) => {
            state.advance(&mut db).await?
        }
        ("complete", Phase::Ready) => state.finish(&mut db, Phase::Completed).await?,
        ("cleanup", Phase::Completed) => state.finish(&mut db, Phase::Cleaned).await?,
        ("rollback", _) => state.rollback(&mut db).await?,
        _ => bail!(
            "cannot {action} during {}; check online status",
            state.phase
        ),
    }
    state::release(db).await?;
    Ok(state.report())
}
