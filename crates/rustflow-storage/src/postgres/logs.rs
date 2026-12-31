use std::collections::HashSet;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustflow_core::{
    FlowRunId, LogEntry, LogFilter, Pagination, Result, TaskRunId, truncate_micros,
};
use sqlx::Row;
use sqlx::postgres::PgRow;
use uuid::Uuid;

use super::{PostgresStorage, map_pg_err};
use crate::query::escape_like_contains;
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
        Ok(self.insert_logs_returning_ids(entries).await?.len() as u64)
    }

    async fn insert_logs_returning_ids(&self, entries: &[LogEntry]) -> Result<HashSet<Uuid>> {
        if entries.is_empty() {
            return Ok(HashSet::new());
        }

        // One prepared statement for every batch size. Binding typed arrays
        // keeps nullable IDs aligned and avoids a round-trip per log entry.
        let mut ids = Vec::with_capacity(entries.len());
        let mut flows = Vec::with_capacity(entries.len());
        let mut tasks = Vec::with_capacity(entries.len());
        let mut levels = Vec::with_capacity(entries.len());
        let mut messages = Vec::with_capacity(entries.len());
        let mut loggers = Vec::with_capacity(entries.len());
        let mut timestamps = Vec::with_capacity(entries.len());
        for entry in entries {
            ids.push(entry.id);
            flows.push(entry.flow_run_id.map(FlowRunId::into_uuid));
            tasks.push(entry.task_run_id.map(TaskRunId::into_uuid));
            levels.push(entry.level.as_str());
            messages.push(entry.message.as_str());
            loggers.push(entry.logger_name.as_str());
            timestamps.push(truncate_micros(entry.timestamp));
        }
        let inserted = sqlx::query_scalar::<_, Uuid>(
            r#"
            INSERT INTO logs (id, flow_run_id, task_run_id, level, message, logger_name, timestamp)
            SELECT * FROM UNNEST(
                $1::uuid[], $2::uuid[], $3::uuid[], $4::text[],
                $5::text[], $6::text[], $7::timestamptz[]
            )
            ON CONFLICT (id) DO NOTHING
            RETURNING id
            "#,
        )
        .bind(ids)
        .bind(flows)
        .bind(tasks)
        .bind(levels)
        .bind(messages)
        .bind(loggers)
        .bind(timestamps)
        .fetch_all(self.pool())
        .await
        .map_err(map_pg_err)?;
        Ok(inserted.into_iter().collect())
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

    async fn query_logs(
        &self,
        filter: &LogFilter,
        pagination: Pagination,
    ) -> Result<Vec<LogEntry>> {
        enum BindVal {
            Uuid(Uuid),
            Text(String),
            Ts(DateTime<Utc>),
        }
        let mut clauses: Vec<String> = Vec::new();
        let mut binds: Vec<BindVal> = Vec::new();
        if let Some(fr) = filter.flow_run_id {
            binds.push(BindVal::Uuid(fr.into_uuid()));
            clauses.push(format!("flow_run_id = ${}", binds.len()));
        }
        if let Some(tr) = filter.task_run_id {
            binds.push(BindVal::Uuid(tr.into_uuid()));
            clauses.push(format!("task_run_id = ${}", binds.len()));
        }
        if let Some(ref lvl) = filter.level
            && !lvl.trim().is_empty()
        {
            let level = lvl.trim().to_ascii_lowercase();
            if matches!(level.as_str(), "warn" | "warning") {
                clauses.push("LOWER(level) IN ('warn', 'warning')".into());
            } else {
                binds.push(BindVal::Text(level));
                clauses.push(format!("LOWER(level) = ${}", binds.len()));
            }
        }
        if let Some(ref search) = filter.search
            && !search.trim().is_empty()
        {
            let pattern = escape_like_contains(&search.trim().to_ascii_lowercase());
            binds.push(BindVal::Text(pattern));
            let idx = binds.len();
            clauses.push(format!(
                "(LOWER(message) LIKE ${idx} ESCAPE '\\' OR LOWER(logger_name) LIKE ${idx} ESCAPE '\\')"
            ));
        }
        if let Some(since) = filter.since {
            binds.push(BindVal::Ts(truncate_micros(since)));
            clauses.push(format!("timestamp >= ${}", binds.len()));
        }
        if let Some(until) = filter.until {
            binds.push(BindVal::Ts(truncate_micros(until)));
            clauses.push(format!("timestamp <= ${}", binds.len()));
        }
        let where_sql = if clauses.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", clauses.join(" AND "))
        };
        let order_sql = if filter.flow_run_id.is_some() {
            "ORDER BY timestamp ASC, id ASC"
        } else {
            "ORDER BY timestamp DESC, id DESC"
        };
        let limit_idx = binds.len() + 1;
        let offset_idx = binds.len() + 2;
        let sql = format!(
            "SELECT id, flow_run_id, task_run_id, level, message, logger_name, timestamp FROM logs{where_sql} {order_sql} LIMIT ${limit_idx} OFFSET ${offset_idx}"
        );
        let mut q = sqlx::query(sqlx::AssertSqlSafe(sql));
        for b in binds {
            q = match b {
                BindVal::Uuid(u) => q.bind(u),
                BindVal::Text(s) => q.bind(s),
                BindVal::Ts(ts) => q.bind(ts),
            };
        }
        let rows = q
            .bind(i64::from(pagination.limit))
            .bind(i64::from(pagination.offset))
            .fetch_all(self.pool())
            .await
            .map_err(map_pg_err)?;

        Ok(rows.iter().map(row_to_log).collect())
    }
}
