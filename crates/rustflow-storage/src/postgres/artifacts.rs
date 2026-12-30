use std::str::FromStr;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustflow_core::{
    Artifact, ArtifactFilter, ArtifactId, ArtifactKind, CreateArtifact, FlowRunId, Pagination,
    Result, RustflowError, TaskRunId, now_utc,
};
use sqlx::Row;
use sqlx::postgres::PgRow;
use uuid::Uuid;

use super::{PostgresStorage, map_pg_err};
use crate::traits::ArtifactRepo;

fn row_to_artifact(row: &PgRow) -> Result<Artifact> {
    let kind_raw: String = row.get("kind");
    Ok(Artifact {
        id: ArtifactId::from_uuid(row.get::<Uuid, _>("id")),
        key: row.get("key"),
        kind: ArtifactKind::from_str(&kind_raw)?,
        flow_run_id: row
            .get::<Option<Uuid>, _>("flow_run_id")
            .map(FlowRunId::from_uuid),
        task_run_id: row
            .get::<Option<Uuid>, _>("task_run_id")
            .map(TaskRunId::from_uuid),
        description: row.get("description"),
        data: row.get::<serde_json::Value, _>("data"),
        created_at: row.get::<DateTime<Utc>, _>("created_at"),
        updated_at: row.get::<DateTime<Utc>, _>("updated_at"),
    })
}

#[async_trait]
impl ArtifactRepo for PostgresStorage {
    async fn create_artifact(&self, cmd: CreateArtifact) -> Result<Artifact> {
        let now = now_utc();
        let id = ArtifactId::new().into_uuid();
        let row = sqlx::query(
            r#"
            INSERT INTO artifacts (id, key, kind, flow_run_id, task_run_id, description, data, created_at, updated_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $8)
            RETURNING id, key, kind, flow_run_id, task_run_id, description, data, created_at, updated_at
            "#,
        )
        .bind(id)
        .bind(&cmd.key)
        .bind(cmd.kind.as_str())
        .bind(cmd.flow_run_id.map(|v| v.into_uuid()))
        .bind(cmd.task_run_id.map(|v| v.into_uuid()))
        .bind(&cmd.description)
        .bind(&cmd.data)
        .bind(now)
        .fetch_one(self.pool())
        .await
        .map_err(map_pg_err)?;

        row_to_artifact(&row)
    }

    async fn get_artifact(&self, id: ArtifactId) -> Result<Artifact> {
        let row = sqlx::query(
            "SELECT id, key, kind, flow_run_id, task_run_id, description, data, created_at, updated_at FROM artifacts WHERE id = $1",
        )
        .bind(id.into_uuid())
        .fetch_optional(self.pool())
        .await
        .map_err(map_pg_err)?;

        match row {
            Some(row) => row_to_artifact(&row),
            None => Err(RustflowError::NotFound {
                entity: "artifact",
                id: id.to_string(),
            }),
        }
    }

    async fn list_artifacts(
        &self,
        filter: &ArtifactFilter,
        pagination: Pagination,
    ) -> Result<Vec<Artifact>> {
        let mut clauses: Vec<String> = Vec::new();
        let mut idx = 1usize;
        if filter.flow_run_id.is_some() {
            clauses.push(format!("flow_run_id = ${idx}"));
            idx += 1;
        }
        if filter.task_run_id.is_some() {
            clauses.push(format!("task_run_id = ${idx}"));
            idx += 1;
        }
        if filter.key.is_some() {
            clauses.push(format!("key = ${idx}"));
            idx += 1;
        }
        if filter.kind.is_some() {
            clauses.push(format!("kind = ${idx}"));
            idx += 1;
        }
        let where_sql = if clauses.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", clauses.join(" AND "))
        };
        let limit_idx = idx;
        let offset_idx = idx + 1;
        let sql = format!(
            "SELECT id, key, kind, flow_run_id, task_run_id, description, data, created_at, updated_at FROM artifacts{where_sql} ORDER BY created_at DESC, id DESC LIMIT ${limit_idx} OFFSET ${offset_idx}"
        );
        let mut q = sqlx::query(sqlx::AssertSqlSafe(sql));
        if let Some(fr) = filter.flow_run_id {
            q = q.bind(fr.into_uuid());
        }
        if let Some(tr) = filter.task_run_id {
            q = q.bind(tr.into_uuid());
        }
        if let Some(ref k) = filter.key {
            q = q.bind(k);
        }
        if let Some(kind) = filter.kind {
            q = q.bind(kind.as_str());
        }
        let rows = q
            .bind(i64::from(pagination.limit))
            .bind(i64::from(pagination.offset))
            .fetch_all(self.pool())
            .await
            .map_err(map_pg_err)?;

        rows.iter().map(row_to_artifact).collect()
    }

    async fn delete_artifact(&self, id: ArtifactId) -> Result<bool> {
        let res = sqlx::query("DELETE FROM artifacts WHERE id = $1")
            .bind(id.into_uuid())
            .execute(self.pool())
            .await
            .map_err(map_pg_err)?;
        Ok(res.rows_affected() > 0)
    }
}
