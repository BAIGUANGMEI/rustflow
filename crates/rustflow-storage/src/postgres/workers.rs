use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustflow_core::{
    RegisterWorker, Result, RustflowError, WorkPoolId, Worker, WorkerId, now_utc, truncate_micros,
};
use sqlx::Row;
use sqlx::postgres::PgRow;
use uuid::Uuid;

use super::{PostgresStorage, map_pg_err};
use crate::traits::{WorkerRepo, gpu_sample};

fn row_to_worker(row: &PgRow) -> Worker {
    Worker {
        id: WorkerId::from_uuid(row.get::<Uuid, _>("id")),
        work_pool_id: WorkPoolId::from_uuid(row.get::<Uuid, _>("work_pool_id")),
        name: row.get("name"),
        status: row.get("status"),
        metadata: row.get::<serde_json::Value, _>("metadata"),
        session_id: row.get::<Option<Uuid>, _>("session_id"),
        last_heartbeat_at: row.get::<DateTime<Utc>, _>("last_heartbeat_at"),
        created_at: row.get::<DateTime<Utc>, _>("created_at"),
        updated_at: row.get::<DateTime<Utc>, _>("updated_at"),
    }
}

#[async_trait]
impl WorkerRepo for PostgresStorage {
    async fn register_worker(&self, cmd: RegisterWorker, now: DateTime<Utc>) -> Result<Worker> {
        let now_ts = truncate_micros(now);
        let id = WorkerId::new().into_uuid();
        let session_id = Uuid::now_v7();

        let row = sqlx::query(
            r#"
            INSERT INTO workers (id, work_pool_id, name, status, metadata, session_id, last_heartbeat_at, created_at, updated_at)
            VALUES ($1, $2, $3, 'online', $4, $5, $6, $6, $6)
            ON CONFLICT (work_pool_id, name) DO UPDATE SET
                status = 'online',
                metadata = EXCLUDED.metadata,
                session_id = EXCLUDED.session_id,
                last_heartbeat_at = EXCLUDED.last_heartbeat_at,
                updated_at = EXCLUDED.updated_at
            RETURNING id, work_pool_id, name, status, metadata, session_id, last_heartbeat_at, created_at, updated_at
            "#,
        )
        .bind(id)
        .bind(cmd.work_pool_id.into_uuid())
        .bind(&cmd.name)
        .bind(&cmd.metadata)
        .bind(session_id)
        .bind(now_ts)
        .fetch_one(self.pool())
        .await
        .map_err(map_pg_err)?;

        Ok(row_to_worker(&row))
    }

    async fn heartbeat_with_inventory(
        &self,
        worker_id: WorkerId,
        session_id: Option<Uuid>,
        status: &str,
        now: DateTime<Utc>,
        devices: Option<&[rustflow_core::gpu::GpuDevice]>,
    ) -> Result<Worker> {
        let inventory = gpu_sample(devices, session_id, now)?;
        let now_ts = truncate_micros(now);
        let row = if let Some(sid) = session_id {
            sqlx::query(
                r#"
                UPDATE workers
                SET metadata = CASE WHEN $5::jsonb IS NULL THEN metadata ELSE jsonb_set(metadata, '{gpu_inventory}', $5::jsonb) END,
                    status = $1,
                    last_heartbeat_at = $2,
                    updated_at = $2
                WHERE id = $3 AND session_id = $4
                RETURNING id, work_pool_id, name, status, metadata, session_id, last_heartbeat_at, created_at, updated_at
                "#,
            )
            .bind(status)
            .bind(now_ts)
            .bind(worker_id.into_uuid())
            .bind(sid)
            .bind(inventory)
            .fetch_optional(self.pool())
            .await
            .map_err(map_pg_err)?
        } else {
            sqlx::query(
                r#"
                UPDATE workers
                SET status = $1,
                    last_heartbeat_at = $2,
                    updated_at = $2
                WHERE id = $3
                RETURNING id, work_pool_id, name, status, metadata, session_id, last_heartbeat_at, created_at, updated_at
                "#,
            )
            .bind(status)
            .bind(now_ts)
            .bind(worker_id.into_uuid())
            .fetch_optional(self.pool())
            .await
            .map_err(map_pg_err)?
        };

        match row {
            Some(row) => Ok(row_to_worker(&row)),
            None => {
                if session_id.is_some() {
                    let exists = sqlx::query("SELECT 1 FROM workers WHERE id = $1")
                        .bind(worker_id.into_uuid())
                        .fetch_optional(self.pool())
                        .await
                        .map_err(map_pg_err)?;
                    if exists.is_some() {
                        return Err(RustflowError::Conflict(
                            "worker session superseded".to_string(),
                        ));
                    }
                }
                Err(RustflowError::NotFound {
                    entity: "worker",
                    id: worker_id.to_string(),
                })
            }
        }
    }

    async fn list_workers_by_pool(&self, work_pool_id: WorkPoolId) -> Result<Vec<Worker>> {
        let rows = sqlx::query(
            "SELECT id, work_pool_id, name, status, metadata, session_id, last_heartbeat_at, created_at, updated_at FROM workers WHERE work_pool_id = $1 ORDER BY name ASC",
        )
        .bind(work_pool_id.into_uuid())
        .fetch_all(self.pool())
        .await
        .map_err(map_pg_err)?;

        Ok(rows.iter().map(row_to_worker).collect())
    }

    async fn mark_stale_workers_offline(&self, cutoff: DateTime<Utc>) -> Result<u64> {
        let cutoff_ts = truncate_micros(cutoff);
        let now_ts = truncate_micros(now_utc());
        let res = sqlx::query(
            "UPDATE workers SET status = 'offline', updated_at = $1 WHERE status != 'offline' AND last_heartbeat_at <= $2",
        )
        .bind(now_ts)
        .bind(cutoff_ts)
        .execute(self.pool())
        .await
        .map_err(map_pg_err)?;
        Ok(res.rows_affected())
    }
}
