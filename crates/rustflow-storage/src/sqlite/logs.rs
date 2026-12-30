use async_trait::async_trait;
use rustflow_core::{FlowRunId, LogEntry, Pagination, Result, TaskRunId};
use sqlx::Row;
use sqlx::sqlite::SqliteRow;

use super::SqliteStorage;
use super::codec::{decode_ts, decode_uuid, encode_ts, encode_uuid, map_sqlx_err};
use crate::traits::LogRepo;

fn row_to_log(row: &SqliteRow) -> Result<LogEntry> {
    let flow_run_raw: Option<String> = row.get("flow_run_id");
    let task_run_raw: Option<String> = row.get("task_run_id");

    Ok(LogEntry {
        id: decode_uuid(&row.get::<String, _>("id"), "logs.id")?,
        flow_run_id: flow_run_raw
            .as_deref()
            .map(|s| decode_uuid(s, "logs.flow_run_id").map(FlowRunId::from_uuid))
            .transpose()?,
        task_run_id: task_run_raw
            .as_deref()
            .map(|s| decode_uuid(s, "logs.task_run_id").map(TaskRunId::from_uuid))
            .transpose()?,
        level: row.get("level"),
        message: row.get("message"),
        logger_name: row.get("logger_name"),
        timestamp: decode_ts(row.get("timestamp"), "logs.timestamp")?,
    })
}

#[async_trait]
impl LogRepo for SqliteStorage {
    async fn insert_logs_batch(&self, entries: &[LogEntry]) -> Result<u64> {
        if entries.is_empty() {
            return Ok(0);
        }

        let mut tx = self.write_pool().begin().await.map_err(map_sqlx_err)?;
        let mut inserted = 0u64;

        for entry in entries {
            sqlx::query(
                r#"
                INSERT INTO logs (id, flow_run_id, task_run_id, level, message, logger_name, timestamp)
                VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                "#,
            )
            .bind(encode_uuid(entry.id))
            .bind(entry.flow_run_id.map(|id| encode_uuid(id.into_uuid())))
            .bind(entry.task_run_id.map(|id| encode_uuid(id.into_uuid())))
            .bind(&entry.level)
            .bind(&entry.message)
            .bind(&entry.logger_name)
            .bind(encode_ts(entry.timestamp))
            .execute(&mut *tx)
            .await
            .map_err(map_sqlx_err)?;
            inserted += 1;
        }

        tx.commit().await.map_err(map_sqlx_err)?;
        Ok(inserted)
    }

    async fn list_logs_by_flow_run(
        &self,
        flow_run_id: FlowRunId,
        pagination: Pagination,
    ) -> Result<Vec<LogEntry>> {
        let rows = sqlx::query(
            r#"
            SELECT id, flow_run_id, task_run_id, level, message, logger_name, timestamp
            FROM logs
            WHERE flow_run_id = ?1
            ORDER BY timestamp ASC, id ASC
            LIMIT ?2 OFFSET ?3
            "#,
        )
        .bind(encode_uuid(flow_run_id.into_uuid()))
        .bind(i64::from(pagination.limit))
        .bind(i64::from(pagination.offset))
        .fetch_all(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_log).collect()
    }
}
