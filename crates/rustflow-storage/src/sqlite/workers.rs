use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustflow_core::{RegisterWorker, Result, RustflowError, WorkPoolId, Worker, WorkerId, now_utc};
use sqlx::Row;
use sqlx::sqlite::SqliteRow;
use uuid::Uuid;

use super::SqliteStorage;
use super::codec::{
    decode_json, decode_ts, decode_uuid, encode_json, encode_ts, encode_uuid, map_sqlx_err,
};
use crate::traits::{WorkerRepo, gpu_sample};

fn row_to_worker(row: &SqliteRow) -> Result<Worker> {
    let session_id = row
        .get::<Option<String>, _>("session_id")
        .as_deref()
        .map(|s| decode_uuid(s, "workers.session_id"))
        .transpose()?;
    Ok(Worker {
        id: WorkerId::from_uuid(decode_uuid(&row.get::<String, _>("id"), "workers.id")?),
        work_pool_id: WorkPoolId::from_uuid(decode_uuid(
            &row.get::<String, _>("work_pool_id"),
            "workers.work_pool_id",
        )?),
        name: row.get("name"),
        status: row.get("status"),
        metadata: decode_json(
            &row.get::<String, _>("metadata_json"),
            "workers.metadata_json",
        )?,
        session_id,
        last_heartbeat_at: decode_ts(row.get("last_heartbeat_at"), "workers.last_heartbeat_at")?,
        created_at: decode_ts(row.get("created_at"), "workers.created_at")?,
        updated_at: decode_ts(row.get("updated_at"), "workers.updated_at")?,
    })
}

#[async_trait]
impl WorkerRepo for SqliteStorage {
    async fn register_worker(&self, cmd: RegisterWorker, now: DateTime<Utc>) -> Result<Worker> {
        let now_us = encode_ts(now);
        let id_str = encode_uuid(WorkerId::new().into_uuid());
        let session_id_str = encode_uuid(Uuid::now_v7());
        let metadata_json = encode_json(&cmd.metadata)?;

        let row = sqlx::query(
            r#"
            INSERT INTO workers (id, work_pool_id, name, status, metadata_json, session_id, last_heartbeat_at, created_at, updated_at)
            VALUES (?1, ?2, ?3, 'online', ?4, ?5, ?6, ?6, ?6)
            ON CONFLICT (work_pool_id, name) DO UPDATE SET
                status = 'online',
                metadata_json = excluded.metadata_json,
                session_id = excluded.session_id,
                last_heartbeat_at = excluded.last_heartbeat_at,
                updated_at = excluded.updated_at
            RETURNING id, work_pool_id, name, status, metadata_json, session_id, last_heartbeat_at, created_at, updated_at
            "#,
        )
        .bind(id_str)
        .bind(encode_uuid(cmd.work_pool_id.into_uuid()))
        .bind(&cmd.name)
        .bind(metadata_json)
        .bind(session_id_str)
        .bind(now_us)
        .fetch_one(self.write_pool())
        .await
        .map_err(map_sqlx_err)?;

        row_to_worker(&row)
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
        let now_us = encode_ts(now);
        let wid_str = encode_uuid(worker_id.into_uuid());
        let row = if let Some(sid) = session_id {
            sqlx::query(
                r#"
                UPDATE workers
                SET metadata_json = CASE WHEN ?5 IS NULL THEN metadata_json ELSE json_set(metadata_json, '$.gpu_inventory', json(?5)) END,
                    status = ?1,
                    last_heartbeat_at = ?2,
                    updated_at = ?2
                WHERE id = ?3 AND session_id = ?4
                RETURNING id, work_pool_id, name, status, metadata_json, session_id, last_heartbeat_at, created_at, updated_at
                "#,
            )
            .bind(status)
            .bind(now_us)
            .bind(&wid_str)
            .bind(encode_uuid(sid))
            .bind(inventory.map(|sample|sample.to_string()))
            .fetch_optional(self.write_pool())
            .await
            .map_err(map_sqlx_err)?
        } else {
            sqlx::query(
                r#"
                UPDATE workers
                SET status = ?1,
                    last_heartbeat_at = ?2,
                    updated_at = ?2
                WHERE id = ?3
                RETURNING id, work_pool_id, name, status, metadata_json, session_id, last_heartbeat_at, created_at, updated_at
                "#,
            )
            .bind(status)
            .bind(now_us)
            .bind(&wid_str)
            .fetch_optional(self.write_pool())
            .await
            .map_err(map_sqlx_err)?
        };

        match row {
            Some(row) => row_to_worker(&row),
            None => {
                if session_id.is_some() {
                    let exists = sqlx::query("SELECT 1 FROM workers WHERE id = ?1")
                        .bind(&wid_str)
                        .fetch_optional(self.write_pool())
                        .await
                        .map_err(map_sqlx_err)?;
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
            "SELECT id, work_pool_id, name, status, metadata_json, session_id, last_heartbeat_at, created_at, updated_at FROM workers WHERE work_pool_id = ?1 ORDER BY name ASC",
        )
        .bind(encode_uuid(work_pool_id.into_uuid()))
        .fetch_all(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_worker).collect()
    }

    async fn mark_stale_workers_offline(&self, cutoff: DateTime<Utc>) -> Result<u64> {
        let cutoff_us = encode_ts(cutoff);
        let now_us = encode_ts(now_utc());
        let res = sqlx::query(
            "UPDATE workers SET status = 'offline', updated_at = ?1 WHERE status != 'offline' AND last_heartbeat_at <= ?2",
        )
        .bind(now_us)
        .bind(cutoff_us)
        .execute(self.write_pool())
        .await
        .map_err(map_sqlx_err)?;
        Ok(res.rows_affected())
    }
}
