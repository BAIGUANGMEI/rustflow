use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustflow_core::{FlowRunId, LogEntry, Pagination, Result, TaskRunId, truncate_micros};
use sqlx::Row;
use sqlx::postgres::PgRow;
use uuid::Uuid;

use super::{PostgresStorage, map_pg_err};
use crate::traits::LogRepo;

fn row_to_log(row: &PgRow) -> LogEntry {
    LogEntry {
        id: row.get::<Uuid, _>("id"),
        flow_run_id: row
            .get::<Option<Uuid>, _>("flow_run_id")
            .map(FlowRunId::from_uuid),
        task_run_id: row
            .get::<Option<Uuid>, _>("task_run_id")
            .map(TaskRunId::from_uuid),
        level: row.get("level"),
        message: row.get("message"),
        logger_name: row.get("logger_name"),
        timestamp: row.get::<DateTime<Utc>, _>("timestamp"),
    }
}

#[async_trait]
impl LogRepo for PostgresStorage {
    async fn insert_logs_batch(&self, entries: &[LogEntry]) -> Result<u64> {
        if entries.is_empty() {
            return Ok(0);
        }

        let mut tx = self.pool().begin().await.map_err(map_pg_err)?;
        let mut inserted = 0u64;

        for entry in entries {
            sqlx::query(
                r#"
                INSERT INTO logs (id, flow_run_id, task_run_id, level, message, logger_name, timestamp)
                VALUES ($1, $2, $3, $4, $5, $6, $7)
                "#,
            )
            .bind(entry.id)
            .bind(entry.flow_run_id.map(|id| id.into_uuid()))
            .bind(entry.task_run_id.map(|id| id.into_uuid()))
            .bind(&entry.level)
            .bind(&entry.message)
            .bind(&entry.logger_name)
            .bind(truncate_micros(entry.timestamp))
            .execute(&mut *tx)
            .await
            .map_err(map_pg_err)?;
            inserted += 1;
        }

        tx.commit().await.map_err(map_pg_err)?;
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
            WHERE flow_run_id = $1
            ORDER BY timestamp ASC, id ASC
            LIMIT $2 OFFSET $3
            "#,
        )
        .bind(flow_run_id.into_uuid())
        .bind(i64::from(pagination.limit))
        .bind(i64::from(pagination.offset))
        .fetch_all(self.pool())
        .await
        .map_err(map_pg_err)?;

        Ok(rows.iter().map(row_to_log).collect())
    }
}
