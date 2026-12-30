use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustflow_core::{
    Deployment, DeploymentId, FlowId, Pagination, Result, RustflowError, Schedule,
    UpsertDeployment, WorkPoolId, now_utc,
};
use sqlx::Row;
use sqlx::postgres::PgRow;
use uuid::Uuid;

use super::{PostgresStorage, map_pg_err};
use crate::traits::DeploymentRepo;

fn row_to_deployment(row: &PgRow) -> Result<Deployment> {
    let schedule_val: Option<serde_json::Value> = row.get("schedule");
    let schedule: Option<Schedule> = schedule_val
        .map(|val| {
            serde_json::from_value(val).map_err(|err| {
                RustflowError::Serialization(format!("invalid deployment schedule JSONB: {err}"))
            })
        })
        .transpose()?;

    Ok(Deployment {
        id: DeploymentId::from_uuid(row.get::<Uuid, _>("id")),
        flow_id: FlowId::from_uuid(row.get::<Uuid, _>("flow_id")),
        work_pool_id: row
            .get::<Option<Uuid>, _>("work_pool_id")
            .map(WorkPoolId::from_uuid),
        name: row.get("name"),
        schedule,
        parameters: row.get::<serde_json::Value, _>("parameters"),
        parameter_schema: row.get::<serde_json::Value, _>("parameter_schema"),
        paused: row.get("paused"),
        version: row.get("version"),
        created_at: row.get::<DateTime<Utc>, _>("created_at"),
        updated_at: row.get::<DateTime<Utc>, _>("updated_at"),
    })
}

#[async_trait]
impl DeploymentRepo for PostgresStorage {
    async fn upsert_deployment(&self, cmd: UpsertDeployment) -> Result<Deployment> {
        let now = now_utc();
        let id = DeploymentId::new().into_uuid();
        let schedule_val = cmd
            .schedule
            .as_ref()
            .map(serde_json::to_value)
            .transpose()
            .map_err(|err| RustflowError::Serialization(err.to_string()))?;

        let row = sqlx::query(
            r#"
            INSERT INTO deployments (
                id, flow_id, work_pool_id, name, schedule, parameters, parameter_schema, paused, version, created_at, updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 1, $9, $9)
            ON CONFLICT (flow_id, name) DO UPDATE SET
                work_pool_id = EXCLUDED.work_pool_id,
                schedule = EXCLUDED.schedule,
                parameters = EXCLUDED.parameters,
                parameter_schema = EXCLUDED.parameter_schema,
                paused = EXCLUDED.paused,
                version = deployments.version + 1,
                updated_at = EXCLUDED.updated_at
            RETURNING id, flow_id, work_pool_id, name, schedule, parameters, parameter_schema, paused, version, created_at, updated_at
            "#,
        )
        .bind(id)
        .bind(cmd.flow_id.into_uuid())
        .bind(cmd.work_pool_id.map(|id| id.into_uuid()))
        .bind(&cmd.name)
        .bind(schedule_val)
        .bind(&cmd.parameters)
        .bind(&cmd.parameter_schema)
        .bind(cmd.paused)
        .bind(now)
        .fetch_one(self.pool())
        .await
        .map_err(map_pg_err)?;

        row_to_deployment(&row)
    }

    async fn get_deployment(&self, id: DeploymentId) -> Result<Deployment> {
        let row = sqlx::query(
            "SELECT id, flow_id, work_pool_id, name, schedule, parameters, parameter_schema, paused, version, created_at, updated_at FROM deployments WHERE id = $1",
        )
        .bind(id.into_uuid())
        .fetch_optional(self.pool())
        .await
        .map_err(map_pg_err)?;

        match row {
            Some(row) => row_to_deployment(&row),
            None => Err(RustflowError::NotFound {
                entity: "deployment",
                id: id.to_string(),
            }),
        }
    }

    async fn get_deployment_by_name(
        &self,
        flow_id: FlowId,
        name: &str,
    ) -> Result<Option<Deployment>> {
        let row = sqlx::query(
            "SELECT id, flow_id, work_pool_id, name, schedule, parameters, parameter_schema, paused, version, created_at, updated_at FROM deployments WHERE flow_id = $1 AND name = $2",
        )
        .bind(flow_id.into_uuid())
        .bind(name)
        .fetch_optional(self.pool())
        .await
        .map_err(map_pg_err)?;

        row.as_ref().map(row_to_deployment).transpose()
    }

    async fn list_deployments(&self, pagination: Pagination) -> Result<Vec<Deployment>> {
        let rows = sqlx::query(
            "SELECT id, flow_id, work_pool_id, name, schedule, parameters, parameter_schema, paused, version, created_at, updated_at FROM deployments ORDER BY created_at DESC, id DESC LIMIT $1 OFFSET $2",
        )
        .bind(i64::from(pagination.limit))
        .bind(i64::from(pagination.offset))
        .fetch_all(self.pool())
        .await
        .map_err(map_pg_err)?;

        rows.iter().map(row_to_deployment).collect()
    }

    async fn list_active_scheduled_deployments(&self) -> Result<Vec<Deployment>> {
        let rows = sqlx::query(
            "SELECT id, flow_id, work_pool_id, name, schedule, parameters, parameter_schema, paused, version, created_at, updated_at FROM deployments WHERE paused = FALSE AND schedule IS NOT NULL ORDER BY created_at ASC, id ASC",
        )
        .fetch_all(self.pool())
        .await
        .map_err(map_pg_err)?;

        rows.iter().map(row_to_deployment).collect()
    }
}
