use std::collections::HashSet;

use async_trait::async_trait;
use rustflow_core::{FlowRunId, LogEntry, LogFilter, Pagination, Result, TaskRunId};
use sqlx::Row;
use sqlx::sqlite::SqliteRow;
use uuid::Uuid;

use super::SqliteStorage;
use super::codec::{decode_ts, decode_uuid, encode_ts, encode_uuid, map_sqlx_err};
use crate::query::escape_like_contains;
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
        Ok(self.insert_logs_returning_ids(entries).await?.len() as u64)
    }

    async fn insert_logs_returning_ids(&self, entries: &[LogEntry]) -> Result<HashSet<Uuid>> {
        if entries.is_empty() {
            return Ok(HashSet::new());
        }

        let mut tx = self.write_pool().begin().await.map_err(map_sqlx_err)?;
        let mut inserted = HashSet::with_capacity(entries.len());

        // 128 rows x 7 parameters fits even a 999-variable SQLite build.
        // Keep every chunk in the same transaction for all-or-nothing writes.
        for chunk in entries.chunks(128) {
            let mut query = sqlx::QueryBuilder::<sqlx::Sqlite>::new(
                "INSERT INTO logs (id, flow_run_id, task_run_id, level, message, logger_name, timestamp) ",
            );
            query.push_values(chunk, |mut row, entry| {
                row.push_bind(encode_uuid(entry.id))
                    .push_bind(entry.flow_run_id.map(|id| encode_uuid(id.into_uuid())))
                    .push_bind(entry.task_run_id.map(|id| encode_uuid(id.into_uuid())))
                    .push_bind(&entry.level)
                    .push_bind(&entry.message)
                    .push_bind(&entry.logger_name)
                    .push_bind(encode_ts(entry.timestamp));
            });
            query.push(" ON CONFLICT (id) DO NOTHING RETURNING id");
            let ids = query
                .build_query_scalar::<String>()
                .fetch_all(&mut *tx)
                .await
                .map_err(map_sqlx_err)?;
            for id in ids {
                inserted.insert(decode_uuid(&id, "logs.id")?);
            }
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

    async fn query_logs(
        &self,
        filter: &LogFilter,
        pagination: Pagination,
    ) -> Result<Vec<LogEntry>> {
        enum BindVal {
            Text(String),
            Ts(i64),
        }
        let mut clauses: Vec<String> = Vec::new();
        let mut binds: Vec<BindVal> = Vec::new();
        if let Some(fr) = filter.flow_run_id {
            binds.push(BindVal::Text(encode_uuid(fr.into_uuid())));
            clauses.push(format!("flow_run_id = ?{}", binds.len()));
        }
        if let Some(tr) = filter.task_run_id {
            binds.push(BindVal::Text(encode_uuid(tr.into_uuid())));
            clauses.push(format!("task_run_id = ?{}", binds.len()));
        }
        if let Some(ref lvl) = filter.level
            && !lvl.trim().is_empty()
        {
            let level = lvl.trim().to_ascii_lowercase();
            if matches!(level.as_str(), "warn" | "warning") {
                clauses.push("LOWER(level) IN ('warn', 'warning')".into());
            } else {
                binds.push(BindVal::Text(level));
                clauses.push(format!("LOWER(level) = ?{}", binds.len()));
            }
        }
        if let Some(ref search) = filter.search
            && !search.trim().is_empty()
        {
            let pattern = escape_like_contains(&search.trim().to_ascii_lowercase());
            binds.push(BindVal::Text(pattern));
            let idx = binds.len();
            clauses.push(format!(
                "(LOWER(message) LIKE ?{idx} ESCAPE '\\' OR LOWER(logger_name) LIKE ?{idx} ESCAPE '\\')"
            ));
        }
        if let Some(since) = filter.since {
            binds.push(BindVal::Ts(encode_ts(since)));
            clauses.push(format!("timestamp >= ?{}", binds.len()));
        }
        if let Some(until) = filter.until {
            binds.push(BindVal::Ts(encode_ts(until)));
            clauses.push(format!("timestamp <= ?{}", binds.len()));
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
            "SELECT id, flow_run_id, task_run_id, level, message, logger_name, timestamp FROM logs{where_sql} {order_sql} LIMIT ?{limit_idx} OFFSET ?{offset_idx}"
        );
        let mut q = sqlx::query(sqlx::AssertSqlSafe(sql));
        for b in binds {
            q = match b {
                BindVal::Text(s) => q.bind(s),
                BindVal::Ts(ts) => q.bind(ts),
            };
        }
        let rows = q
            .bind(i64::from(pagination.limit))
            .bind(i64::from(pagination.offset))
            .fetch_all(self.read_pool())
            .await
            .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_log).collect()
    }
}
