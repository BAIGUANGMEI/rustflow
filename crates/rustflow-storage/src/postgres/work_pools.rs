use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustflow_core::{
    Pagination, Result, RustflowError, UpsertWorkPool, WorkPool, WorkPoolId, now_utc,
};
use sqlx::Row;
use sqlx::postgres::PgRow;
use uuid::Uuid;

use super::{PostgresStorage, map_pg_err};
use crate::traits::WorkPoolRepo;

fn row_to_work_pool(row: &PgRow) -> WorkPool {
    WorkPool {
        id: WorkPoolId::from_uuid(row.get::<Uuid, _>("id")),
        name: row.get("name"),
        pool_type: row.get("pool_type"),
        base_job_template: row.get::<serde_json::Value, _>("base_job_template"),
        paused: row.get("paused"),
        created_at: row.get::<DateTime<Utc>, _>("created_at"),
        updated_at: row.get::<DateTime<Utc>, _>("updated_at"),
    }
}

impl PostgresStorage {
    async fn write_work_pool(&self, cmd: UpsertWorkPool, overwrite: bool) -> Result<WorkPool> {
        cmd.validate()?;
        let now = now_utc();
        let id = WorkPoolId::new().into_uuid();

        let row = sqlx::query(
            r#"
            INSERT INTO work_pools (id, name, pool_type, base_job_template, paused, created_at, updated_at)
            VALUES ($1, $2, $3, $4, $5, $6, $6)
            ON CONFLICT (name) DO UPDATE SET
                pool_type = EXCLUDED.pool_type,
                base_job_template = EXCLUDED.base_job_template,
                paused = EXCLUDED.paused,
                updated_at = EXCLUDED.updated_at
            WHERE $7
            RETURNING id, name, pool_type, base_job_template, paused, created_at, updated_at
            "#,
        )
        .bind(id)
        .bind(&cmd.name)
        .bind(&cmd.pool_type)
        .bind(&cmd.base_job_template)
        .bind(cmd.paused)
        .bind(now)
        .bind(overwrite)
        .fetch_optional(self.pool())
        .await
        .map_err(map_pg_err)?;

        if let Some(row) = row {
            return Ok(row_to_work_pool(&row));
        }

        // A conditional insert lost the race. Read the committed winner
        // in a new statement without touching its settings or timestamp.
        self.get_work_pool_by_name(&cmd.name)
            .await?
            .ok_or(RustflowError::NotFound {
                entity: "work_pool",
                id: cmd.name,
            })
    }
}

#[async_trait]
impl WorkPoolRepo for PostgresStorage {
    async fn upsert_work_pool(&self, cmd: UpsertWorkPool) -> Result<WorkPool> {
        self.write_work_pool(cmd, true).await
    }

    async fn get_or_create_work_pool(&self, cmd: UpsertWorkPool) -> Result<WorkPool> {
        self.write_work_pool(cmd, false).await
    }

    async fn get_work_pool(&self, id: WorkPoolId) -> Result<WorkPool> {
        let row = sqlx::query(
            "SELECT id, name, pool_type, base_job_template, paused, created_at, updated_at FROM work_pools WHERE id = $1",
        )
        .bind(id.into_uuid())
        .fetch_optional(self.pool())
        .await
        .map_err(map_pg_err)?;

        match row {
            Some(row) => Ok(row_to_work_pool(&row)),
            None => Err(RustflowError::NotFound {
                entity: "work_pool",
                id: id.to_string(),
            }),
        }
    }

    async fn get_work_pool_by_name(&self, name: &str) -> Result<Option<WorkPool>> {
        let row = sqlx::query(
            "SELECT id, name, pool_type, base_job_template, paused, created_at, updated_at FROM work_pools WHERE name = $1",
        )
        .bind(name)
        .fetch_optional(self.pool())
        .await
        .map_err(map_pg_err)?;

        Ok(row.as_ref().map(row_to_work_pool))
    }

    async fn list_work_pool_summaries(
        &self,
        pagination: Pagination,
    ) -> Result<Vec<crate::WorkPoolSummary>> {
        let rows = sqlx::query(
            "SELECT id, name, pool_type, paused FROM work_pools ORDER BY name ASC LIMIT $1 OFFSET $2",
        )
        .bind(i64::from(pagination.limit))
        .bind(i64::from(pagination.offset))
        .fetch_all(self.pool())
        .await
        .map_err(map_pg_err)?;

        Ok(rows
            .into_iter()
            .map(|row| crate::WorkPoolSummary {
                id: WorkPoolId::from_uuid(row.get::<Uuid, _>("id")),
                name: row.get("name"),
                pool_type: row.get("pool_type"),
                paused: row.get("paused"),
            })
            .collect())
    }

    async fn list_work_pools(&self, pagination: Pagination) -> Result<Vec<WorkPool>> {
        let rows = sqlx::query(
            "SELECT id, name, pool_type, base_job_template, paused, created_at, updated_at FROM work_pools ORDER BY name ASC LIMIT $1 OFFSET $2",
        )
        .bind(i64::from(pagination.limit))
        .bind(i64::from(pagination.offset))
        .fetch_all(self.pool())
        .await
        .map_err(map_pg_err)?;

        Ok(rows.iter().map(row_to_work_pool).collect())
    }
}
