//! SQLite storage backend with WAL mode and physical read/write pool separation.
//!
//! File-backed databases use a single-connection `write_pool` (`max_connections = 1`)
//! to serialize all writes cleanly and avoid `SQLITE_BUSY`, paired with a concurrent
//! `read_only` `read_pool` for queries. In-memory databases (`:memory:`) share a
//! single-connection pool across reads and writes.

mod artifacts;
mod automations;
mod blocks;
mod codec;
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

use std::path::Path;
use std::str::FromStr;
use std::time::Duration;

use async_trait::async_trait;
use rustflow_core::{FlowRunId, Result, RustflowError, WorkerId};
use sqlx::SqlitePool;
use sqlx::migrate::Migrator;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};

use crate::traits::{FlowRepo, FlowRunRepo, LeaseRepo, StorageBackend, TaskRunRepo, WorkPoolRepo};

static SQLITE_MIGRATOR: Migrator = sqlx::migrate!("./migrations/sqlite");

/// SQLite implementation of [`StorageBackend`].
#[derive(Clone, Debug)]
pub struct SqliteStorage {
    write_pool: SqlitePool,
    read_pool: SqlitePool,
}

impl SqliteStorage {
    /// Connects to a file-backed SQLite database (with physical read/write pool split).
    pub async fn connect(
        path: &Path,
        max_read_connections: u32,
        busy_timeout_ms: u64,
        run_migrations: bool,
    ) -> Result<Self> {
        let path_str = path.to_string_lossy();
        if path_str == ":memory:" {
            return Self::connect_in_memory(busy_timeout_ms, run_migrations).await;
        }

        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent).map_err(|err| {
                RustflowError::Database(format!(
                    "failed to create sqlite parent directory {}: {err}",
                    parent.display()
                ))
            })?;
        }

        let busy_timeout = Duration::from_millis(busy_timeout_ms);

        let write_opts = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal)
            .foreign_keys(true)
            .busy_timeout(busy_timeout);

        let write_pool = SqlitePoolOptions::new()
            .max_connections(1)
            .acquire_timeout(Duration::from_secs(30))
            .connect_with(write_opts)
            .await
            .map_err(codec::map_sqlx_err)?;

        let storage_for_migrate = Self {
            write_pool: write_pool.clone(),
            read_pool: write_pool.clone(),
        };

        if run_migrations {
            storage_for_migrate.migrate().await?;
        }

        // Open read-only pool strictly after migrations so the database & WAL files exist.
        let read_opts = SqliteConnectOptions::new()
            .filename(path)
            .read_only(true)
            .foreign_keys(true)
            .busy_timeout(busy_timeout);

        let read_pool = SqlitePoolOptions::new()
            .max_connections(max_read_connections.max(1))
            .acquire_timeout(Duration::from_secs(30))
            .connect_with(read_opts)
            .await
            .map_err(codec::map_sqlx_err)?;

        Ok(Self {
            write_pool,
            read_pool,
        })
    }

    /// Connects to an ephemeral `:memory:` SQLite database (single shared pool).
    pub async fn connect_in_memory(busy_timeout_ms: u64, run_migrations: bool) -> Result<Self> {
        let opts = SqliteConnectOptions::from_str("sqlite::memory:")
            .map_err(codec::map_sqlx_err)?
            .foreign_keys(true)
            .busy_timeout(Duration::from_millis(busy_timeout_ms));

        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            // Dropping the only connection destroys the database. Avoid
            // recycling it or awaiting a ping during a cancellable acquire.
            .max_lifetime(None)
            .idle_timeout(None)
            .test_before_acquire(false)
            .connect_with(opts)
            .await
            .map_err(codec::map_sqlx_err)?;

        let storage = Self {
            write_pool: pool.clone(),
            read_pool: pool,
        };

        if run_migrations {
            storage.migrate().await?;
        }

        Ok(storage)
    }

    /// Exposes the writer pool (internal use by SQLite repo modules).
    pub(crate) fn write_pool(&self) -> &SqlitePool {
        &self.write_pool
    }

    /// Exposes the reader pool (internal use by SQLite repo modules).
    pub(crate) fn read_pool(&self) -> &SqlitePool {
        &self.read_pool
    }
}

#[async_trait]
impl StorageBackend for SqliteStorage {
    fn primary_pool_usage(&self) -> Option<crate::traits::PrimaryPoolUsage> {
        let pool = &self.write_pool;
        Some(crate::traits::PrimaryPoolUsage {
            size: pool.size(),
            idle: pool.num_idle(),
            maximum: pool.options().get_max_connections(),
        })
    }

    fn backend_name(&self) -> &'static str {
        "sqlite"
    }

    async fn health_check(&self) -> Result<()> {
        let _: (i64,) = sqlx::query_as("SELECT 1")
            .fetch_one(&self.read_pool)
            .await
            .map_err(codec::map_sqlx_err)?;
        Ok(())
    }

    async fn migrate(&self) -> Result<()> {
        crate::migrations::run(&self.write_pool, &SQLITE_MIGRATOR)
            .await
            .map_err(|err| RustflowError::Database(format!("sqlite migration failed: {err}")))
    }

    async fn overview(&self) -> Result<crate::Overview> {
        let rows = sqlx::query_as(crate::overview::QUERY)
            .fetch_all(self.read_pool())
            .await
            .map_err(codec::map_sqlx_err)?;
        crate::overview::from_rows(rows)
    }

    async fn pool_has_due_work(
        &self,
        id: rustflow_core::WorkPoolId,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<bool> {
        sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM flow_runs WHERE work_pool_id = ?1
              AND state_type = 'scheduled' AND (scheduled_start_time IS NULL OR scheduled_start_time <= ?2))",
        )
        .bind(codec::encode_uuid(id.into_uuid()))
        .bind(codec::encode_ts(now))
        .fetch_one(self.read_pool())
        .await
        .map_err(codec::map_sqlx_err)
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
                WHERE r.id = ?1 AND r.worker_id = ?2 AND r.worker_session_id = ?3
                  AND r.version = ?4 AND r.state_type = 'pending'
                  AND w.session_id = r.worker_session_id AND w.status IN ('online', 'draining')
            )",
        )
        .bind(codec::encode_uuid(flow_run_id.into_uuid()))
        .bind(codec::encode_uuid(worker_id.into_uuid()))
        .bind(codec::encode_uuid(session_id))
        .bind(version)
        .fetch_one(self.read_pool())
        .await
        .map_err(codec::map_sqlx_err)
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

#[cfg(test)]
mod tests {
    use super::SqliteStorage;

    #[tokio::test]
    async fn memory_pool_keeps_its_sole_connection_between_requests() {
        let storage = SqliteStorage::connect_in_memory(5000, true).await.unwrap();
        let options = storage.write_pool().options();
        assert_eq!(options.get_max_connections(), 1);
        assert_eq!(options.get_max_lifetime(), None);
        assert_eq!(options.get_idle_timeout(), None);
        assert!(!options.get_test_before_acquire());
        for _ in 0..32 {
            let request = storage.read_pool().acquire();
            tokio::select! {
                _ = request => (),
                _ = tokio::task::yield_now() => (),
            }
        }
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM workers")
            .fetch_one(storage.read_pool())
            .await
            .unwrap();
        assert_eq!(count, 0);
    }
}
