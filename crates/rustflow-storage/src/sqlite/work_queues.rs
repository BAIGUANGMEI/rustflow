use async_trait::async_trait;
use rustflow_core::{
    Result, RustflowError, UpsertWorkQueue, WorkPoolId, WorkQueue, WorkQueueId, now_utc,
};
use sqlx::Row;
use sqlx::sqlite::SqliteRow;

use super::SqliteStorage;
use super::codec::{decode_ts, decode_uuid, encode_ts, encode_uuid, map_sqlx_err};
use crate::traits::WorkQueueRepo;

fn row_to_work_queue(row: &SqliteRow) -> Result<WorkQueue> {
    Ok(WorkQueue {
        id: WorkQueueId::from_uuid(decode_uuid(&row.get::<String, _>("id"), "work_queues.id")?),
        work_pool_id: WorkPoolId::from_uuid(decode_uuid(
            &row.get::<String, _>("work_pool_id"),
            "work_queues.work_pool_id",
        )?),
        name: row.get("name"),
        priority: row.get::<i64, _>("priority") as i32,
        concurrency_limit: row.get("concurrency_limit"),
        paused: row.get::<i64, _>("paused") != 0,
        description: row.get("description"),
        created_at: decode_ts(row.get("created_at"), "work_queues.created_at")?,
        updated_at: decode_ts(row.get("updated_at"), "work_queues.updated_at")?,
    })
}

impl SqliteStorage {
    async fn write_work_queue(&self, cmd: UpsertWorkQueue, overwrite: bool) -> Result<WorkQueue> {
        let name = cmd.name.trim();
        if name.is_empty() {
            return Err(RustflowError::InvalidInput(
                "work queue name must not be empty".to_string(),
            ));
        }
        if cmd.priority < 1 {
            return Err(RustflowError::InvalidInput(
                "work queue priority must be >= 1".to_string(),
            ));
        }
        if cmd.concurrency_limit.is_some_and(|n| n < 0) {
            return Err(RustflowError::InvalidInput(
                "work queue concurrency_limit must be >= 0".to_string(),
            ));
        }

        let now = encode_ts(now_utc());
        let id = encode_uuid(WorkQueueId::new().into_uuid());

        let row = sqlx::query(
            r#"
            INSERT INTO work_queues (
                id, work_pool_id, name, priority, concurrency_limit, paused, description, created_at, updated_at
            )
            VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?8)
            ON CONFLICT (work_pool_id, name) DO UPDATE SET
                priority = excluded.priority,
                concurrency_limit = excluded.concurrency_limit,
                paused = excluded.paused,
                description = excluded.description,
                updated_at = excluded.updated_at
            WHERE ?9
            RETURNING id, work_pool_id, name, priority, concurrency_limit, paused, description, created_at, updated_at
            "#,
        )
        .bind(id)
        .bind(encode_uuid(cmd.work_pool_id.into_uuid()))
        .bind(name)
        .bind(i64::from(cmd.priority))
        .bind(cmd.concurrency_limit)
        .bind(i64::from(cmd.paused))
        .bind(&cmd.description)
        .bind(now)
        .bind(overwrite)
        .fetch_optional(self.write_pool())
        .await
        .map_err(map_sqlx_err)?;

        if let Some(row) = row {
            return row_to_work_queue(&row);
        }

        // A conditional insert lost the race. Read the committed winner
        // in a new statement without touching its settings or timestamp.
        self.get_work_queue_by_name(cmd.work_pool_id, name)
            .await?
            .ok_or_else(|| RustflowError::NotFound {
                entity: "work_queue",
                id: format!("{}/{}", cmd.work_pool_id, name),
            })
    }
}

#[async_trait]
impl WorkQueueRepo for SqliteStorage {
    async fn upsert_work_queue(&self, cmd: UpsertWorkQueue) -> Result<WorkQueue> {
        self.write_work_queue(cmd, true).await
    }

    async fn get_or_create_work_queue(&self, cmd: UpsertWorkQueue) -> Result<WorkQueue> {
        self.write_work_queue(cmd, false).await
    }

    async fn get_work_queue(&self, id: WorkQueueId) -> Result<WorkQueue> {
        let row = sqlx::query(
            "SELECT id, work_pool_id, name, priority, concurrency_limit, paused, description, created_at, updated_at FROM work_queues WHERE id = ?1",
        )
        .bind(encode_uuid(id.into_uuid()))
        .fetch_optional(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        match row {
            Some(row) => row_to_work_queue(&row),
            None => Err(RustflowError::NotFound {
                entity: "work_queue",
                id: id.to_string(),
            }),
        }
    }

    async fn get_work_queue_by_name(
        &self,
        work_pool_id: WorkPoolId,
        name: &str,
    ) -> Result<Option<WorkQueue>> {
        let row = sqlx::query(
            "SELECT id, work_pool_id, name, priority, concurrency_limit, paused, description, created_at, updated_at FROM work_queues WHERE work_pool_id = ?1 AND name = ?2",
        )
        .bind(encode_uuid(work_pool_id.into_uuid()))
        .bind(name)
        .fetch_optional(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        row.as_ref().map(row_to_work_queue).transpose()
    }

    async fn list_work_queues_by_pool(&self, work_pool_id: WorkPoolId) -> Result<Vec<WorkQueue>> {
        let rows = sqlx::query(
            "SELECT id, work_pool_id, name, priority, concurrency_limit, paused, description, created_at, updated_at FROM work_queues WHERE work_pool_id = ?1 ORDER BY priority ASC, name ASC",
        )
        .bind(encode_uuid(work_pool_id.into_uuid()))
        .fetch_all(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_work_queue).collect()
    }

    async fn delete_work_queue(&self, id: WorkQueueId) -> Result<bool> {
        let res = sqlx::query("DELETE FROM work_queues WHERE id = ?1")
            .bind(encode_uuid(id.into_uuid()))
            .execute(self.write_pool())
            .await
            .map_err(map_sqlx_err)?;
        Ok(res.rows_affected() > 0)
    }
}
