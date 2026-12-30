//! Configuration-driven factory opening either SQLite or PostgreSQL storage.

use std::sync::Arc;

use rustflow_core::{Result, StorageConfig};

use crate::postgres::PostgresStorage;
use crate::sqlite::SqliteStorage;
use crate::traits::StorageBackend;

/// Opens the configured storage backend and optionally runs embedded migrations.
pub async fn open_storage(
    config: &StorageConfig,
    run_migrations: bool,
) -> Result<Arc<dyn StorageBackend>> {
    match config {
        StorageConfig::Sqlite {
            path,
            max_read_connections,
            busy_timeout_ms,
        } => {
            let storage = SqliteStorage::connect(
                path,
                *max_read_connections,
                *busy_timeout_ms,
                run_migrations,
            )
            .await?;
            Ok(Arc::new(storage))
        }
        StorageConfig::Postgres {
            url,
            max_connections,
            min_connections,
            acquire_timeout_secs,
        } => {
            let storage = PostgresStorage::connect(
                url,
                *max_connections,
                *min_connections,
                *acquire_timeout_secs,
                run_migrations,
            )
            .await?;
            Ok(Arc::new(storage))
        }
    }
}
