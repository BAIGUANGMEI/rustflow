use async_trait::async_trait;
use rustflow_core::{
    Deployment, DeploymentId, FlowId, Pagination, Result, RustflowError, Schedule,
    UpsertDeployment, WorkPoolId, now_utc,
};
use sqlx::Row;
use sqlx::sqlite::SqliteRow;

use super::SqliteStorage;
use super::codec::{
    decode_json, decode_ts, decode_uuid, encode_json, encode_ts, encode_uuid, map_sqlx_err,
};
use crate::traits::DeploymentRepo;

fn row_to_deployment(row: &SqliteRow) -> Result<Deployment> {
    let work_pool_raw: Option<String> = row.get("work_pool_id");
    let schedule_raw: Option<String> = row.get("schedule_json");
    let schedule: Option<Schedule> = schedule_raw
        .as_deref()
        .map(|raw| {
            serde_json::from_str(raw).map_err(|err| {
                RustflowError::Serialization(format!("invalid schedule_json: {err}"))
            })
        })
        .transpose()?;

    Ok(Deployment {
        id: DeploymentId::from_uuid(decode_uuid(&row.get::<String, _>("id"), "deployments.id")?),
        flow_id: FlowId::from_uuid(decode_uuid(
            &row.get::<String, _>("flow_id"),
            "deployments.flow_id",
        )?),
        work_pool_id: work_pool_raw
            .as_deref()
            .map(|s| decode_uuid(s, "deployments.work_pool_id").map(WorkPoolId::from_uuid))
            .transpose()?,
        name: row.get("name"),
        schedule,
        parameters: decode_json(
            &row.get::<String, _>("parameters_json"),
            "deployments.parameters_json",
        )?,
        parameter_schema: decode_json(
            &row.get::<String, _>("parameter_schema_json"),
            "deployments.parameter_schema_json",
        )?,
        paused: row.get::<i64, _>("paused") != 0,
        version: row.get("version"),
        created_at: decode_ts(row.get("created_at"), "deployments.created_at")?,
        updated_at: decode_ts(row.get("updated_at"), "deployments.updated_at")?,
    })
}

#[async_trait]
impl DeploymentRepo for SqliteStorage {
    async fn upsert_deployment(&self, cmd: UpsertDeployment) -> Result<Deployment> {
        let now = encode_ts(now_utc());
        let id_str = encode_uuid(DeploymentId::new().into_uuid());
        let schedule_json = cmd
            .schedule
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(|err| RustflowError::Serialization(err.to_string()))?;
        let parameters_json = encode_json(&cmd.parameters)?;
        let parameter_schema_json = encode_json(&cmd.parameter_schema)?;

        let row = sqlx::query(
            r#"
            INSERT INTO deployments (
                id, flow_id, work_pool_id, name, schedule_json, parameters_json, parameter_schema_json, paused, version, created_at, updated_at
            )
            VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 1, ?9, ?9)
            ON CONFLICT (flow_id, name) DO UPDATE SET
                work_pool_id = excluded.work_pool_id,
                schedule_json = excluded.schedule_json,
                parameters_json = excluded.parameters_json,
                parameter_schema_json = excluded.parameter_schema_json,
                paused = excluded.paused,
                version = deployments.version + 1,
                updated_at = excluded.updated_at
            RETURNING id, flow_id, work_pool_id, name, schedule_json, parameters_json, parameter_schema_json, paused, version, created_at, updated_at
            "#,
        )
        .bind(id_str)
        .bind(encode_uuid(cmd.flow_id.into_uuid()))
        .bind(cmd.work_pool_id.map(|id| encode_uuid(id.into_uuid())))
        .bind(&cmd.name)
        .bind(schedule_json)
        .bind(parameters_json)
        .bind(parameter_schema_json)
        .bind(i64::from(cmd.paused))
        .bind(now)
        .fetch_one(self.write_pool())
        .await
        .map_err(map_sqlx_err)?;

        row_to_deployment(&row)
    }

    async fn get_deployment(&self, id: DeploymentId) -> Result<Deployment> {
        let row = sqlx::query(
            "SELECT id, flow_id, work_pool_id, name, schedule_json, parameters_json, parameter_schema_json, paused, version, created_at, updated_at FROM deployments WHERE id = ?1",
        )
        .bind(encode_uuid(id.into_uuid()))
        .fetch_optional(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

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
            "SELECT id, flow_id, work_pool_id, name, schedule_json, parameters_json, parameter_schema_json, paused, version, created_at, updated_at FROM deployments WHERE flow_id = ?1 AND name = ?2",
        )
        .bind(encode_uuid(flow_id.into_uuid()))
        .bind(name)
        .fetch_optional(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        row.as_ref().map(row_to_deployment).transpose()
    }

    async fn list_deployments(&self, pagination: Pagination) -> Result<Vec<Deployment>> {
        let rows = sqlx::query(
            "SELECT id, flow_id, work_pool_id, name, schedule_json, parameters_json, parameter_schema_json, paused, version, created_at, updated_at FROM deployments ORDER BY created_at DESC, id DESC LIMIT ?1 OFFSET ?2",
        )
        .bind(i64::from(pagination.limit))
        .bind(i64::from(pagination.offset))
        .fetch_all(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_deployment).collect()
    }

    async fn list_active_scheduled_deployments(&self) -> Result<Vec<Deployment>> {
        let rows = sqlx::query(
            "SELECT id, flow_id, work_pool_id, name, schedule_json, parameters_json, parameter_schema_json, paused, version, created_at, updated_at FROM deployments WHERE paused = 0 AND schedule_json IS NOT NULL ORDER BY created_at ASC, id ASC",
        )
        .fetch_all(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_deployment).collect()
    }
}
