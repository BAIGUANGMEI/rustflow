use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustflow_core::{Flow, FlowId, Pagination, Result, RustflowError, UpsertFlow, now_utc};
use sqlx::Row;
use sqlx::postgres::PgRow;
use uuid::Uuid;

use super::{PostgresStorage, map_pg_err};
use crate::traits::FlowRepo;

fn row_to_flow(row: &PgRow) -> Flow {
    Flow {
        id: FlowId::from_uuid(row.get::<Uuid, _>("id")),
        namespace: row.get("namespace"),
        name: row.get("name"),
        labels: row.get::<serde_json::Value, _>("labels"),
        created_at: row.get::<DateTime<Utc>, _>("created_at"),
        updated_at: row.get::<DateTime<Utc>, _>("updated_at"),
    }
}

#[async_trait]
impl FlowRepo for PostgresStorage {
    async fn upsert_flow(&self, cmd: UpsertFlow) -> Result<Flow> {
        let now = now_utc();
        let id = FlowId::new().into_uuid();

        let row = sqlx::query(
            r#"
            INSERT INTO flows (id, namespace, name, labels, created_at, updated_at)
            VALUES ($1, $2, $3, $4, $5, $5)
            ON CONFLICT (namespace, name) DO UPDATE SET
                labels = EXCLUDED.labels,
                updated_at = EXCLUDED.updated_at
            RETURNING id, namespace, name, labels, created_at, updated_at
            "#,
        )
        .bind(id)
        .bind(&cmd.namespace)
        .bind(&cmd.name)
        .bind(&cmd.labels)
        .bind(now)
        .fetch_one(self.pool())
        .await
        .map_err(map_pg_err)?;

        Ok(row_to_flow(&row))
    }

    async fn get_or_create_flow(&self, namespace: &str, name: &str) -> Result<Flow> {
        if let Some(flow) = self.get_flow_by_name(namespace, name).await? {
            return Ok(flow);
        }
        let row = sqlx::query(
            r#"
            INSERT INTO flows (id, namespace, name, created_at, updated_at)
            VALUES ($1, $2, $3, $4, $4)
            ON CONFLICT (namespace, name) DO NOTHING
            RETURNING id, namespace, name, labels, created_at, updated_at
            "#,
        )
        .bind(FlowId::new().into_uuid())
        .bind(namespace)
        .bind(name)
        .bind(now_utc())
        .fetch_optional(self.pool())
        .await
        .map_err(map_pg_err)?;
        if let Some(row) = row {
            return Ok(row_to_flow(&row));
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
            "SELECT id, namespace, name, labels, created_at, updated_at FROM flows WHERE id = $1",
        )
        .bind(id.into_uuid())
        .fetch_optional(self.pool())
        .await
        .map_err(map_pg_err)?;

        match row {
            Some(row) => Ok(row_to_flow(&row)),
            None => Err(RustflowError::NotFound {
                entity: "flow",
                id: id.to_string(),
            }),
        }
    }

    async fn get_flow_by_name(&self, namespace: &str, name: &str) -> Result<Option<Flow>> {
        let row = sqlx::query(
            "SELECT id, namespace, name, labels, created_at, updated_at FROM flows WHERE namespace = $1 AND name = $2",
        )
        .bind(namespace)
        .bind(name)
        .fetch_optional(self.pool())
        .await
        .map_err(map_pg_err)?;

        Ok(row.as_ref().map(row_to_flow))
    }

    async fn list_flows(&self, pagination: Pagination) -> Result<Vec<Flow>> {
        let rows = sqlx::query(
            "SELECT id, namespace, name, labels, created_at, updated_at FROM flows ORDER BY namespace ASC, name ASC LIMIT $1 OFFSET $2",
        )
        .bind(i64::from(pagination.limit))
        .bind(i64::from(pagination.offset))
        .fetch_all(self.pool())
        .await
        .map_err(map_pg_err)?;

        Ok(rows.iter().map(row_to_flow).collect())
    }
}
