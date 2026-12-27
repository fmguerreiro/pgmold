use super::{Options, Plan, Session};
use crate::pg::connection::PgConnection;
use crate::util::{self, SchemaError};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::{Executor, Postgres, Transaction};

const LOCK: i64 = 0x70676d6f6c64;

#[derive(Serialize, Deserialize)]
pub(super) struct State {
    pub id: String,
    pub key: String,
    pub source: String,
    pub target: String,
    pub phase: String,
    pub rows: u64,
    pub last_key: Option<String>,
    pub cursor: usize,
    pub catalog: String,
    pub table_oid: i64,
    pub options: Options,
    pub plan: Plan,
}

impl State {
    pub fn new(
        plan: Plan,
        table_oid: i64,
        options: Options,
        key: String,
        source: String,
        target: String,
    ) -> Self {
        Self {
            plan,
            options,
            key,
            source,
            target,
            id: String::new(),
            phase: String::new(),
            rows: 0,
            last_key: None,
            cursor: 0,
            catalog: String::new(),
            table_oid,
        }
    }

    pub fn active(&self) -> bool {
        !matches!(self.phase.as_str(), "cleaned" | "rolled_back")
    }

    pub fn can_rollback(&self) -> bool {
        self.active()
            && self.phase != "completed"
            && match self.plan.rollback_until.as_str() {
                "complete" => true,
                "ready" => self.phase != "ready",
                _ => false,
            }
    }

    pub fn report(&self) -> Value {
        let mut next = match self.phase.as_str() {
            "ready" => vec!["complete"],
            "completed" => vec!["cleanup"],
            "rolling_back" => vec![],
            "rolled_back" | "cleaned" => vec!["start"],
            _ => vec!["resume"],
        };
        if self.can_rollback() {
            next.push("rollback");
        }
        let visible = matches!(self.phase.as_str(), "ready" | "completed");
        json!({"id":self.id,"phase":self.phase,"next":next,"rows":self.rows,
            "indexes_done":self.cursor,"kind":self.plan.kind,"source":self.source,"target":self.target,
            "search_path":if visible { self.plan.search_path.as_ref() } else { None },
            "rollback_until":self.plan.rollback_until})
    }

    pub async fn save(&self, db: &mut Session) -> Result<()> {
        sqlx::query("INSERT INTO _pgmold.migration(singleton,format,state) VALUES(true,1,$1::jsonb) ON CONFLICT(singleton) DO UPDATE SET state=excluded.state")
            .bind(serde_json::to_string(self)?).execute(db).await?;
        Ok(())
    }
}

pub(super) async fn initialize(db: &mut Session) -> Result<String> {
    let exists: bool = sqlx::query_scalar("SELECT to_regnamespace('_pgmold') IS NOT NULL")
        .fetch_one(&mut *db)
        .await?;
    if !exists {
        db.execute("CREATE SCHEMA _pgmold;
            REVOKE ALL ON SCHEMA _pgmold FROM PUBLIC;
            CREATE TABLE _pgmold.migration(singleton boolean PRIMARY KEY CHECK(singleton), format integer NOT NULL, state jsonb NOT NULL);
            REVOKE ALL ON _pgmold.migration FROM PUBLIC;
            COMMENT ON SCHEMA _pgmold IS 'pgmold online migrations v1'").await?;
        ensure!(
            ownership(db).await? == Some((true, false)),
            "unsafe default privileges on migration state"
        );
    } else {
        ensure!(
            load(db).await?.is_some_and(|s| !s.active()),
            "expected finished migration"
        );
    }
    Ok(sqlx::query_scalar("SELECT gen_random_uuid()::text")
        .fetch_one(db)
        .await?)
}

// Ordinary clients can see whether the migration ended without access to stored SQL.
pub(super) async fn mark_activity(db: &mut Session, active: bool) -> Result<()> {
    db.execute(if active {
        "COMMENT ON TABLE _pgmold.migration IS NULL"
    } else {
        "COMMENT ON TABLE _pgmold.migration IS 'pgmold idle v1'"
    })
    .await?;
    Ok(())
}

// Stored SQL is executable. Never adopt a similarly named schema, even as a superuser.
async fn ownership(db: &mut Session) -> Result<Option<(bool, bool)>> {
    Ok(sqlx::query_as("SELECT COALESCE(n.nspowner=current_user::regrole AND c.relowner=n.nspowner
        AND c.relkind='r' AND NOT c.relrowsecurity
        AND pg_catalog.obj_description(n.oid,'pg_namespace')='pgmold online migrations v1'
        AND NOT EXISTS(SELECT FROM pg_catalog.aclexplode(c.relacl) WHERE grantee<>c.relowner)
        AND NOT EXISTS(SELECT FROM pg_catalog.aclexplode(n.nspacl) WHERE grantee<>n.nspowner),false),
        (pg_catalog.obj_description(n.oid,'pg_namespace') IS DISTINCT FROM 'pgmold online migrations v1'
          AND NOT EXISTS (SELECT FROM pg_catalog.pg_attribute a WHERE a.attrelid=c.oid
            AND NOT a.attisdropped AND a.attname IN ('singleton','format','state')
            HAVING count(*)=3))
        OR COALESCE(n.nspowner<>current_user::regrole AND c.relowner=n.nspowner
          AND pg_catalog.obj_description(n.oid,'pg_namespace')='pgmold online migrations v1'
          AND pg_catalog.obj_description(c.oid,'pg_class')='pgmold idle v1', false)
        FROM pg_catalog.pg_namespace n LEFT JOIN pg_catalog.pg_class c ON c.relnamespace=n.oid AND c.relname='migration'
        WHERE n.nspname='_pgmold'").fetch_optional(db).await?)
}

pub(super) async fn load(db: &mut Session) -> Result<Option<State>> {
    load_state(db, false).await
}

pub(super) async fn load_state(db: &mut Session, ordinary: bool) -> Result<Option<State>> {
    match ownership(db).await? {
        None => return Ok(None),
        Some((true, _)) => (),
        Some((false, true)) if ordinary => return Ok(None),
        Some(_) => {
            anyhow::bail!("unrecognized or inaccessible _pgmold schema; use the migration owner")
        }
    }
    let (format, text): (i32, String) =
        sqlx::query_as("SELECT format,state::text FROM _pgmold.migration WHERE singleton")
            .fetch_one(db)
            .await
            .context("missing _pgmold state")?;
    ensure!(format == 1, "unsupported _pgmold state version {format}");
    Ok(Some(
        serde_json::from_str(&text).context("invalid _pgmold state")?,
    ))
}

pub(super) async fn session(connection: &PgConnection, write: bool) -> Result<Session> {
    // Session locks must not survive cancellation on a pooled connection.
    let mut db = connection.pool().acquire().await?.detach();
    db.execute(
        "SET search_path=pg_catalog; SET standard_conforming_strings=on; SET row_security=off; SET default_tablespace=''",
    )
    .await?;
    let version: i32 = sqlx::query_scalar("SELECT current_setting('server_version_num')::integer")
        .fetch_one(&mut db)
        .await?;
    ensure!(
        version >= 150000,
        "online migrations require PostgreSQL 15 or newer"
    );
    if write {
        let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
            .bind(LOCK)
            .fetch_one(&mut db)
            .await?;
        ensure!(locked, "another pgmold writer holds the database lock");
    }
    Ok(db)
}

// A client can retry before PostgreSQL processes the socket close.
pub(super) async fn release(mut db: Session) -> Result<()> {
    let unlocked: bool = sqlx::query_scalar("SELECT pg_advisory_unlock($1)")
        .bind(LOCK)
        .fetch_one(&mut db)
        .await?;
    ensure!(unlocked, "lost the pgmold writer lock");
    Ok(())
}

pub(super) async fn configure(db: &mut Session, options: &Options) -> Result<()> {
    ensure!(
        (1..=i32::MAX as u64).contains(&options.lock_timeout_ms),
        "lock timeout must be positive and fit PostgreSQL milliseconds"
    );
    ensure!(options.batch_size > 0, "batch size must be positive");
    sqlx::query("SELECT set_config('lock_timeout',$1,false)")
        .bind(format!("{}ms", options.lock_timeout_ms))
        .execute(db)
        .await?;
    Ok(())
}

pub async fn status(connection: &PgConnection) -> Result<Value> {
    let mut db = session(connection, false).await?;
    Ok(match load(&mut db).await? {
        Some(state) => {
            if matches!(state.phase.as_str(), "ready" | "completed") {
                state.check_roles(&mut db).await?;
            }
            state.report()
        }
        None => json!({"phase":"idle","next":["start"]}),
    })
}

pub(super) fn error(err: impl std::fmt::Display) -> SchemaError {
    SchemaError::DatabaseError(err.to_string())
}

pub async fn active(connection: &PgConnection) -> util::Result<Option<String>> {
    let mut db = connection.pool().acquire().await.map_err(error)?;
    Ok(load_state(&mut db, true)
        .await
        .map_err(error)?
        .filter(State::active)
        .map(|s| format!("{} ({})", s.id, s.phase)))
}

pub async fn begin_apply(
    connection: &PgConnection,
) -> util::Result<Transaction<'static, Postgres>> {
    let mut tx = connection.pool().begin().await.map_err(error)?;
    let locked: bool = sqlx::query_scalar("SELECT pg_catalog.pg_try_advisory_xact_lock($1)")
        .bind(LOCK)
        .fetch_one(&mut *tx)
        .await
        .map_err(error)?;
    if !locked {
        return Err(error("another pgmold writer holds the database lock"));
    }
    if let Some(state) = load_state(&mut tx, true)
        .await
        .map_err(error)?
        .filter(State::active)
    {
        return Err(error(format!(
            "online migration {} active ({}); inspect status before apply",
            state.id, state.phase
        )));
    }
    Ok(tx)
}
