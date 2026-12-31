use async_trait::async_trait;
use rustflow_core::{
    Pagination, Result, RustflowError, UpsertWorkPool, WorkPool, WorkPoolId, now_utc,
};
use sqlx::Row;
use sqlx::sqlite::SqliteRow;

use super::SqliteStorage;
use super::codec::{
    decode_json, decode_ts, decode_uuid, encode_json, encode_ts, encode_uuid, map_sqlx_err,
};
use crate::traits::WorkPoolRepo;

fn row_to_work_pool(row: &SqliteRow) -> Result<WorkPool> {
    Ok(WorkPool {
        id: WorkPoolId::from_uuid(decode_uuid(&row.get::<String, _>("id"), "work_pools.id")?),
        name: row.get("name"),
        pool_type: row.get("pool_type"),
        base_job_template: decode_json(
            &row.get::<String, _>("base_job_template_json"),
            "work_pools.base_job_template_json",
        )?,
        paused: row.get::<i64, _>("paused") != 0,
        created_at: decode_ts(row.get("created_at"), "work_pools.created_at")?,
        updated_at: decode_ts(row.get("updated_at"), "work_pools.updated_at")?,
    })
}

impl SqliteStorage {
    async fn write_work_pool(&self, cmd: UpsertWorkPool, overwrite: bool) -> Result<WorkPool> {
        cmd.validate()?;
        let now = encode_ts(now_utc());
        let id = encode_uuid(WorkPoolId::new().into_uuid());
        let template_json = encode_json(&cmd.base_job_template)?;

        let row = sqlx::query(
            r#"
            INSERT INTO work_pools (id, name, pool_type, base_job_template_json, paused, created_at, updated_at)
            VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6)
            ON CONFLICT (name) DO UPDATE SET
                pool_type = excluded.pool_type,
                base_job_template_json = excluded.base_job_template_json,
                paused = excluded.paused,
                updated_at = excluded.updated_at
            WHERE ?7
            RETURNING id, name, pool_type, base_job_template_json, paused, created_at, updated_at
            "#,
        )
        .bind(id)
        .bind(&cmd.name)
        .bind(&cmd.pool_type)
        .bind(template_json)
        .bind(i64::from(cmd.paused))
        .bind(now)
        .bind(overwrite)
        .fetch_optional(self.write_pool())
        .await
        .map_err(map_sqlx_err)?;

        if let Some(row) = row {
            return row_to_work_pool(&row);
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
impl WorkPoolRepo for SqliteStorage {
    async fn upsert_work_pool(&self, cmd: UpsertWorkPool) -> Result<WorkPool> {
        self.write_work_pool(cmd, true).await
    }

    async fn get_or_create_work_pool(&self, cmd: UpsertWorkPool) -> Result<WorkPool> {
        self.write_work_pool(cmd, false).await
    }

    async fn get_work_pool(&self, id: WorkPoolId) -> Result<WorkPool> {
        let row = sqlx::query(
            "SELECT id, name, pool_type, base_job_template_json, paused, created_at, updated_at FROM work_pools WHERE id = ?1",
        )
        .bind(encode_uuid(id.into_uuid()))
        .fetch_optional(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        match row {
            Some(row) => row_to_work_pool(&row),
            None => Err(RustflowError::NotFound {
                entity: "work_pool",
                id: id.to_string(),
            }),
        }
    }

    async fn get_work_pool_by_name(&self, name: &str) -> Result<Option<WorkPool>> {
        let row = sqlx::query(
            "SELECT id, name, pool_type, base_job_template_json, paused, created_at, updated_at FROM work_pools WHERE name = ?1",
        )
        .bind(name)
        .fetch_optional(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        row.as_ref().map(row_to_work_pool).transpose()
    }

    async fn list_work_pool_summaries(
        &self,
        pagination: Pagination,
    ) -> Result<Vec<crate::WorkPoolSummary>> {
        let rows = sqlx::query(
            "SELECT id, name, pool_type, paused FROM work_pools ORDER BY name ASC LIMIT ?1 OFFSET ?2",
        )
        .bind(i64::from(pagination.limit))
        .bind(i64::from(pagination.offset))
        .fetch_all(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        rows.into_iter()
            .map(|row| {
                Ok(crate::WorkPoolSummary {
                    id: WorkPoolId::from_uuid(decode_uuid(
                        &row.get::<String, _>("id"),
                        "work_pools.id",
                    )?),
                    name: row.get("name"),
                    pool_type: row.get("pool_type"),
                    paused: row.get("paused"),
                })
            })
            .collect()
    }

    async fn list_work_pools(&self, pagination: Pagination) -> Result<Vec<WorkPool>> {
        let rows = sqlx::query(
            "SELECT id, name, pool_type, base_job_template_json, paused, created_at, updated_at FROM work_pools ORDER BY name ASC LIMIT ?1 OFFSET ?2",
        )
        .bind(i64::from(pagination.limit))
        .bind(i64::from(pagination.offset))
        .fetch_all(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_work_pool).collect()
    }
}
