use std::str::FromStr;

use async_trait::async_trait;
use rustflow_core::{
    Artifact, ArtifactFilter, ArtifactId, ArtifactKind, CreateArtifact, FlowRunId, Pagination,
    Result, RustflowError, TaskRunId, now_utc,
};
use sqlx::Row;
use sqlx::sqlite::SqliteRow;

use super::SqliteStorage;
use super::codec::{
    decode_json, decode_ts, decode_uuid, encode_json, encode_ts, encode_uuid, map_sqlx_err,
};
use crate::traits::ArtifactRepo;

fn row_to_artifact(row: &SqliteRow) -> Result<Artifact> {
    let kind_raw: String = row.get("kind");
    let fr_raw: Option<String> = row.get("flow_run_id");
    let tr_raw: Option<String> = row.get("task_run_id");
    Ok(Artifact {
        id: ArtifactId::from_uuid(decode_uuid(&row.get::<String, _>("id"), "artifacts.id")?),
        key: row.get("key"),
        kind: ArtifactKind::from_str(&kind_raw)?,
        flow_run_id: fr_raw
            .as_deref()
            .map(|s| decode_uuid(s, "artifacts.flow_run_id").map(FlowRunId::from_uuid))
            .transpose()?,
        task_run_id: tr_raw
            .as_deref()
            .map(|s| decode_uuid(s, "artifacts.task_run_id").map(TaskRunId::from_uuid))
            .transpose()?,
        description: row.get("description"),
        data: decode_json(&row.get::<String, _>("data_json"), "artifacts.data_json")?,
        created_at: decode_ts(row.get("created_at"), "artifacts.created_at")?,
        updated_at: decode_ts(row.get("updated_at"), "artifacts.updated_at")?,
    })
}

#[async_trait]
impl ArtifactRepo for SqliteStorage {
    async fn create_artifact(&self, cmd: CreateArtifact) -> Result<Artifact> {
        let now = encode_ts(now_utc());
        let id = encode_uuid(ArtifactId::new().into_uuid());
        let data_json = encode_json(&cmd.data)?;
        let row = sqlx::query(
            r#"
            INSERT INTO artifacts (id, key, kind, flow_run_id, task_run_id, description, data_json, created_at, updated_at)
            VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?8)
            RETURNING id, key, kind, flow_run_id, task_run_id, description, data_json, created_at, updated_at
            "#,
        )
        .bind(id)
        .bind(&cmd.key)
        .bind(cmd.kind.as_str())
        .bind(cmd.flow_run_id.map(|v| encode_uuid(v.into_uuid())))
        .bind(cmd.task_run_id.map(|v| encode_uuid(v.into_uuid())))
        .bind(&cmd.description)
        .bind(data_json)
        .bind(now)
        .fetch_one(self.write_pool())
        .await
        .map_err(map_sqlx_err)?;

        row_to_artifact(&row)
    }

    async fn get_artifact(&self, id: ArtifactId) -> Result<Artifact> {
        let row = sqlx::query(
            "SELECT id, key, kind, flow_run_id, task_run_id, description, data_json, created_at, updated_at FROM artifacts WHERE id = ?1",
        )
        .bind(encode_uuid(id.into_uuid()))
        .fetch_optional(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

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
        let mut binds: Vec<String> = Vec::new();
        if let Some(fr) = filter.flow_run_id {
            binds.push(encode_uuid(fr.into_uuid()));
            clauses.push(format!("flow_run_id = ?{}", binds.len()));
        }
        if let Some(tr) = filter.task_run_id {
            binds.push(encode_uuid(tr.into_uuid()));
            clauses.push(format!("task_run_id = ?{}", binds.len()));
        }
        if let Some(ref k) = filter.key {
            binds.push(k.clone());
            clauses.push(format!("key = ?{}", binds.len()));
        }
        if let Some(kind) = filter.kind {
            binds.push(kind.as_str().to_string());
            clauses.push(format!("kind = ?{}", binds.len()));
        }
        let where_sql = if clauses.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", clauses.join(" AND "))
        };
        let limit_idx = binds.len() + 1;
        let offset_idx = binds.len() + 2;
        let sql = format!(
            "SELECT id, key, kind, flow_run_id, task_run_id, description, data_json, created_at, updated_at FROM artifacts{where_sql} ORDER BY created_at DESC, id DESC LIMIT ?{limit_idx} OFFSET ?{offset_idx}"
        );
        let mut q = sqlx::query(sqlx::AssertSqlSafe(sql));
        for b in binds {
            q = q.bind(b);
        }
        let rows = q
            .bind(i64::from(pagination.limit))
            .bind(i64::from(pagination.offset))
            .fetch_all(self.read_pool())
            .await
            .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_artifact).collect()
    }

    async fn delete_artifact(&self, id: ArtifactId) -> Result<bool> {
        let res = sqlx::query("DELETE FROM artifacts WHERE id = ?1")
            .bind(encode_uuid(id.into_uuid()))
            .execute(self.write_pool())
            .await
            .map_err(map_sqlx_err)?;
        Ok(res.rows_affected() > 0)
    }
}
