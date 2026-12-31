use async_trait::async_trait;
use rustflow_core::{Flow, FlowId, Pagination, Result, RustflowError, UpsertFlow, now_utc};
use sqlx::Row;
use sqlx::sqlite::SqliteRow;

use super::SqliteStorage;
use super::codec::{
    decode_json, decode_ts, decode_uuid, encode_json, encode_ts, encode_uuid, map_sqlx_err,
};
use crate::traits::FlowRepo;

fn row_to_flow(row: &SqliteRow) -> Result<Flow> {
    Ok(Flow {
        id: FlowId::from_uuid(decode_uuid(&row.get::<String, _>("id"), "flows.id")?),
        namespace: row.get("namespace"),
        name: row.get("name"),
        labels: decode_json(&row.get::<String, _>("labels_json"), "flows.labels_json")?,
        created_at: decode_ts(row.get("created_at"), "flows.created_at")?,
        updated_at: decode_ts(row.get("updated_at"), "flows.updated_at")?,
    })
}

#[async_trait]
impl FlowRepo for SqliteStorage {
    async fn upsert_flow(&self, cmd: UpsertFlow) -> Result<Flow> {
        let now = encode_ts(now_utc());
        let id = encode_uuid(FlowId::new().into_uuid());
        let labels_json = encode_json(&cmd.labels)?;

        let row = sqlx::query(
            r#"
            INSERT INTO flows (id, namespace, name, labels_json, created_at, updated_at)
            VALUES (?1, ?2, ?3, ?4, ?5, ?5)
            ON CONFLICT (namespace, name) DO UPDATE SET
                labels_json = excluded.labels_json,
                updated_at = excluded.updated_at
            RETURNING id, namespace, name, labels_json, created_at, updated_at
            "#,
        )
        .bind(id)
        .bind(&cmd.namespace)
        .bind(&cmd.name)
        .bind(labels_json)
        .bind(now)
        .fetch_one(self.write_pool())
        .await
        .map_err(map_sqlx_err)?;

        row_to_flow(&row)
    }

    async fn get_or_create_flow(&self, namespace: &str, name: &str) -> Result<Flow> {
        if let Some(flow) = self.get_flow_by_name(namespace, name).await? {
            return Ok(flow);
        }
        let row = sqlx::query(
            r#"
            INSERT INTO flows (id, namespace, name, created_at, updated_at)
            VALUES (?1, ?2, ?3, ?4, ?4)
            ON CONFLICT (namespace, name) DO NOTHING
            RETURNING id, namespace, name, labels_json, created_at, updated_at
            "#,
        )
        .bind(encode_uuid(FlowId::new().into_uuid()))
        .bind(namespace)
        .bind(name)
        .bind(encode_ts(now_utc()))
        .fetch_optional(self.write_pool())
        .await
        .map_err(map_sqlx_err)?;
        if let Some(row) = row {
            return row_to_flow(&row);
        }

        // Read the winner of a concurrent insert in a fresh statement.
        self.get_flow_by_name(namespace, name)
            .await?
            .ok_or_else(|| RustflowError::NotFound {
                entity: "flow",
                id: format!("{namespace}/{name}"),
            })
    }

    async fn get_flow(&self, id: FlowId) -> Result<Flow> {
        let row = sqlx::query(
            "SELECT id, namespace, name, labels_json, created_at, updated_at FROM flows WHERE id = ?1",
        )
        .bind(encode_uuid(id.into_uuid()))
        .fetch_optional(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        match row {
            Some(row) => row_to_flow(&row),
            None => Err(RustflowError::NotFound {
                entity: "flow",
                id: id.to_string(),
            }),
        }
    }

    async fn get_flow_by_name(&self, namespace: &str, name: &str) -> Result<Option<Flow>> {
        let row = sqlx::query(
            "SELECT id, namespace, name, labels_json, created_at, updated_at FROM flows WHERE namespace = ?1 AND name = ?2",
        )
        .bind(namespace)
        .bind(name)
        .fetch_optional(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        row.as_ref().map(row_to_flow).transpose()
    }

    async fn list_flows(&self, pagination: Pagination) -> Result<Vec<Flow>> {
        let rows = sqlx::query(
            "SELECT id, namespace, name, labels_json, created_at, updated_at FROM flows ORDER BY namespace ASC, name ASC LIMIT ?1 OFFSET ?2",
        )
        .bind(i64::from(pagination.limit))
        .bind(i64::from(pagination.offset))
        .fetch_all(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_flow).collect()
    }
}
