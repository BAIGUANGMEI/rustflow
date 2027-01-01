//! PostgreSQL storage backend utilizing MVCC, row-level locks (`FOR UPDATE`),
//! and `FOR UPDATE SKIP LOCKED` for lock-free horizontal worker claiming.

mod artifacts;
mod automations;
mod blocks;
mod deployments;
mod events;
mod flow_runs;
mod flows;
mod governance;
mod leases;
mod logs;
mod task_runs;
mod variables;
mod work_pools;
mod work_queues;
mod workers;

use std::str::FromStr;
use std::time::Duration;

use async_trait::async_trait;
use rustflow_core::{FlowRunId, Result, RustflowError, WorkerId};
use sqlx::PgPool;
use sqlx::migrate::Migrator;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};

use crate::traits::{FlowRepo, FlowRunRepo, LeaseRepo, StorageBackend, TaskRunRepo, WorkPoolRepo};

static POSTGRES_MIGRATOR: Migrator = sqlx::migrate!("./migrations/postgres");

pub(crate) fn map_pg_err(err: sqlx::Error) -> RustflowError {
    RustflowError::Database(err.to_string())
}

/// PostgreSQL implementation of [`StorageBackend`].
#[derive(Clone, Debug)]
pub struct PostgresStorage {
    pool: PgPool,
}

impl PostgresStorage {
    /// Connects to PostgreSQL using a connection URL and optionally runs embedded migrations.
    pub async fn connect(
        url: &str,
        max_connections: u32,
        min_connections: u32,
        acquire_timeout_secs: u64,
        run_migrations: bool,
    ) -> Result<Self> {
        let options = PgConnectOptions::from_str(url).map_err(map_pg_err)?;
        Self::connect_with_options(
            options,
            max_connections,
            min_connections,
            acquire_timeout_secs,
            run_migrations,
        )
        .await
    }

    /// Connects to PostgreSQL with explicit [`PgConnectOptions`] (supports `search_path` isolation).
    pub async fn connect_with_options(
        options: PgConnectOptions,
        max_connections: u32,
        min_connections: u32,
        acquire_timeout_secs: u64,
        run_migrations: bool,
    ) -> Result<Self> {
        let pool = PgPoolOptions::new()
            .max_connections(max_connections.max(1))
            .min_connections(min_connections.min(max_connections.max(1)))
            .acquire_timeout(Duration::from_secs(acquire_timeout_secs.max(1)))
            .connect_with(options)
            .await
            .map_err(map_pg_err)?;

        let storage = Self { pool };
        if run_migrations {
            storage.migrate().await?;
        }
        Ok(storage)
    }

    /// Exposes the connection pool (internal use by PostgreSQL repo modules).
    pub(crate) fn pool(&self) -> &PgPool {
        &self.pool
    }
}

#[async_trait]
impl StorageBackend for PostgresStorage {
    fn primary_pool_usage(&self) -> Option<crate::traits::PrimaryPoolUsage> {
        let pool = &self.pool;
        Some(crate::traits::PrimaryPoolUsage {
            size: pool.size(),
            idle: pool.num_idle(),
            maximum: pool.options().get_max_connections(),
        })
    }

    fn backend_name(&self) -> &'static str {
        "postgres"
    }

    async fn health_check(&self) -> Result<()> {
        let _: (i32,) = sqlx::query_as("SELECT 1")
            .fetch_one(&self.pool)
            .await
            .map_err(map_pg_err)?;
        Ok(())
    }

    async fn migrate(&self) -> Result<()> {
        crate::migrations::run(&self.pool, &POSTGRES_MIGRATOR)
            .await
            .map_err(|err| RustflowError::Database(format!("postgres migration failed: {err}")))
    }

    async fn overview(&self) -> Result<crate::Overview> {
        let rows = sqlx::query_as(crate::overview::QUERY)
            .fetch_all(self.pool())
            .await
            .map_err(map_pg_err)?;
        crate::overview::from_rows(rows)
    }

    async fn scheduler_partition(
        &self,
        member: crate::traits::SchedulerMember,
        ttl_secs: i64,
    ) -> Result<(usize, usize)> {
        // PostgreSQL time keeps membership independent of replica clock skew.
        let mut tx = self.pool.begin().await.map_err(map_pg_err)?;
        sqlx::query("DELETE FROM scheduler_members WHERE expires_at <= statement_timestamp()")
            .execute(&mut *tx)
            .await
            .map_err(map_pg_err)?;
        sqlx::query(
            "INSERT INTO scheduler_members(id,expires_at)
            VALUES ($1,statement_timestamp() + $2::bigint * interval '1 second')
            ON CONFLICT (id) DO UPDATE SET expires_at=excluded.expires_at",
        )
        .bind(member.0)
        .bind(ttl_secs.clamp(3, 86400))
        .execute(&mut *tx)
        .await
        .map_err(map_pg_err)?;
        let members: Vec<uuid::Uuid> = sqlx::query_scalar(
            "SELECT id FROM scheduler_members WHERE expires_at > statement_timestamp() ORDER BY id",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(map_pg_err)?;
        tx.commit().await.map_err(map_pg_err)?;
        let rank = members
            .iter()
            .position(|id| *id == member.0)
            .ok_or_else(|| {
                rustflow_core::RustflowError::Internal("scheduler heartbeat expired".into())
            })?;
        Ok((rank, members.len()))
    }

    async fn pool_has_due_work(
        &self,
        id: rustflow_core::WorkPoolId,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool> {
        sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM flow_runs WHERE work_pool_id = $1
              AND state_type = 'scheduled' AND (scheduled_start_time IS NULL OR scheduled_start_time <= $2))",
        )
        .bind(id.into_uuid())
        .bind(now)
        .fetch_one(self.pool())
        .await
        .map_err(map_pg_err)
    }

    async fn can_start_flow_run(
        &self,
        flow_run_id: FlowRunId,
        worker_id: WorkerId,
        session_id: uuid::Uuid,
        version: i64,
    ) -> Result<bool> {
        sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1 FROM flow_runs r
                JOIN workers w ON w.id = r.worker_id AND w.work_pool_id = r.work_pool_id
                WHERE r.id = $1 AND r.worker_id = $2 AND r.worker_session_id = $3
                  AND r.version = $4 AND r.state_type = 'pending'
                  AND w.session_id = r.worker_session_id AND w.status IN ('online', 'draining')
            )",
        )
        .bind(flow_run_id.into_uuid())
        .bind(worker_id.into_uuid())
        .bind(session_id)
        .bind(version)
        .fetch_one(self.pool())
        .await
        .map_err(map_pg_err)
    }

    fn flows(&self) -> &dyn FlowRepo {
        self
    }

    fn work_pools(&self) -> &dyn WorkPoolRepo {
        self
    }

    fn work_queues(&self) -> &dyn crate::traits::WorkQueueRepo {
        self
    }

    fn flow_runs(&self) -> &dyn FlowRunRepo {
        self
    }

    fn task_runs(&self) -> &dyn TaskRunRepo {
        self
    }

    fn leases(&self) -> &dyn LeaseRepo {
        self
    }

    fn logs(&self) -> &dyn crate::traits::LogRepo {
        self
    }

    fn deployments(&self) -> &dyn crate::traits::DeploymentRepo {
        self
    }

    fn workers(&self) -> &dyn crate::traits::WorkerRepo {
        self
    }

    fn events(&self) -> &dyn crate::traits::EventRepo {
        self
    }

    fn automations(&self) -> &dyn crate::traits::AutomationRepo {
        self
    }

    fn variables(&self) -> &dyn crate::traits::VariableRepo {
        self
    }

    fn checkpoints(&self) -> &dyn crate::CheckpointRepo {
        self
    }

    fn waits(&self) -> &dyn crate::WaitRepo {
        self
    }

    fn artifacts(&self) -> &dyn crate::traits::ArtifactRepo {
        self
    }

    fn blocks(&self) -> &dyn crate::traits::BlockRepo {
        self
    }

    fn governance(&self) -> &dyn crate::traits::GovernanceRepo {
        self
    }
}
