use async_trait::async_trait;
use rustflow_core::{
    CollisionStrategy, Deployment, DeploymentId, FlowId, MisfirePolicy, Pagination, PullStep,
    Result, RustflowError, Schedule, UpsertDeployment, WorkPoolId, WorkQueueId, now_utc,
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
    let work_queue_raw: Option<String> = row.get("work_queue_id");
    let schedule_raw: Option<String> = row.get("schedule_json");
    let schedule: Option<Schedule> = schedule_raw
        .as_deref()
        .map(|raw| {
            serde_json::from_str(raw).map_err(|err| {
                RustflowError::Serialization(format!("invalid schedule_json: {err}"))
            })
        })
        .transpose()?;
    let schedules_raw: String = row.get("schedules_json");
    let mut schedules: Vec<Schedule> = serde_json::from_str(&schedules_raw)
        .map_err(|err| RustflowError::Serialization(format!("invalid schedules_json: {err}")))?;
    if schedules.is_empty()
        && let Some(ref s) = schedule
    {
        schedules.push(s.clone());
    }
    let collision_raw: String = row.get("collision_strategy");
    let collision_strategy: CollisionStrategy = collision_raw.parse()?;
    let misfire_raw: String = row.get("misfire_policy");
    let misfire_policy: MisfirePolicy = misfire_raw.parse()?;
    let pull_steps_raw: String = row.get("pull_steps_json");
    let pull_steps: Vec<PullStep> = serde_json::from_str(&pull_steps_raw)
        .map_err(|err| RustflowError::Serialization(format!("invalid pull_steps_json: {err}")))?;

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
        work_queue_id: work_queue_raw
            .as_deref()
            .map(|s| decode_uuid(s, "deployments.work_queue_id").map(WorkQueueId::from_uuid))
            .transpose()?,
        name: row.get("name"),
        schedule,
        schedules,
        parameters: decode_json(
            &row.get::<String, _>("parameters_json"),
            "deployments.parameters_json",
        )?,
        parameter_schema: decode_json(
            &row.get::<String, _>("parameter_schema_json"),
            "deployments.parameter_schema_json",
        )?,
        concurrency_limit: row.get("concurrency_limit"),
        collision_strategy,
        misfire_policy,
        catchup_window_secs: row.get("catchup_window_secs"),
        late_run_expiration_secs: row.get("late_run_expiration_secs"),
        schedule_resumed_at: row
            .get::<Option<i64>, _>("schedule_resumed_at")
            .map(|v| decode_ts(v, "deployments.schedule_resumed_at"))
            .transpose()?,
        entrypoint: row.get("entrypoint"),
        working_dir: row.get("working_dir"),
        pull_steps,
        paused: row.get::<i64, _>("paused") != 0,
        version: row.get("version"),
        created_at: decode_ts(row.get("created_at"), "deployments.created_at")?,
        updated_at: decode_ts(row.get("updated_at"), "deployments.updated_at")?,
    })
}

const DEPLOYMENT_COLUMNS: &str = "id, flow_id, work_pool_id, work_queue_id, name, schedule_json, schedules_json, parameters_json, parameter_schema_json, concurrency_limit, collision_strategy, misfire_policy, catchup_window_secs, late_run_expiration_secs, schedule_resumed_at, entrypoint, working_dir, pull_steps_json, paused, version, created_at, updated_at";

#[async_trait]
impl DeploymentRepo for SqliteStorage {
    async fn upsert_deployment(&self, cmd: UpsertDeployment) -> Result<Deployment> {
        cmd.validate()?;
        let mut work_pool_id = cmd.work_pool_id;
        if let Some(queue_id) = cmd.work_queue_id {
            let row = sqlx::query("SELECT work_pool_id FROM work_queues WHERE id = ?1")
                .bind(encode_uuid(queue_id.into_uuid()))
                .fetch_optional(self.read_pool())
                .await
                .map_err(map_sqlx_err)?;
            let Some(row) = row else {
                return Err(RustflowError::NotFound {
                    entity: "work_queue",
                    id: queue_id.to_string(),
                });
            };
            let q_pool_id = WorkPoolId::from_uuid(decode_uuid(
                &row.get::<String, _>("work_pool_id"),
                "work_queues.work_pool_id",
            )?);
            if let Some(pid) = work_pool_id {
                if pid != q_pool_id {
                    return Err(RustflowError::InvalidInput(format!(
                        "work_queue {queue_id} does not belong to work_pool {pid}"
                    )));
                }
            } else {
                work_pool_id = Some(q_pool_id);
            }
        }

        let now = now_utc();
        let schedules = crate::schedules::prepare(self, &cmd, now).await?;
        let primary_schedule = schedules.first();
        let now = encode_ts(now);
        let id_str = encode_uuid(DeploymentId::new().into_uuid());
        let schedule_json = primary_schedule
            .map(serde_json::to_string)
            .transpose()
            .map_err(|err| RustflowError::Serialization(err.to_string()))?;
        let schedules_json = serde_json::to_string(&schedules)
            .map_err(|err| RustflowError::Serialization(err.to_string()))?;
        let parameters_json = encode_json(&cmd.parameters)?;
        let parameter_schema_json = encode_json(&cmd.parameter_schema)?;
        let pull_steps_json = serde_json::to_string(&cmd.pull_steps)
            .map_err(|err| RustflowError::Serialization(err.to_string()))?;

        let sql = format!(
            r#"
            INSERT INTO deployments (
                id, flow_id, work_pool_id, work_queue_id, name, schedule_json, schedules_json,
                parameters_json, parameter_schema_json, concurrency_limit, collision_strategy,
                misfire_policy, catchup_window_secs, late_run_expiration_secs, schedule_resumed_at,
                entrypoint, working_dir, pull_steps_json, paused, version, created_at, updated_at
            )
            VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?19, ?15, ?16, ?17, ?18, 1, ?19, ?19)
            ON CONFLICT (flow_id, name) DO UPDATE SET
                work_pool_id = excluded.work_pool_id,
                work_queue_id = excluded.work_queue_id,
                schedule_json = excluded.schedule_json,
                schedules_json = excluded.schedules_json,
                parameters_json = excluded.parameters_json,
                parameter_schema_json = excluded.parameter_schema_json,
                concurrency_limit = excluded.concurrency_limit,
                collision_strategy = excluded.collision_strategy,
                misfire_policy = excluded.misfire_policy,
                catchup_window_secs = excluded.catchup_window_secs,
                late_run_expiration_secs = excluded.late_run_expiration_secs,
                schedule_resumed_at = CASE
                    WHEN deployments.paused = 1 AND excluded.paused = 0 THEN excluded.updated_at
                    WHEN deployments.schedule_json IS NOT excluded.schedule_json
                      OR deployments.schedules_json != excluded.schedules_json THEN excluded.updated_at
                    ELSE deployments.schedule_resumed_at
                END,
                entrypoint = excluded.entrypoint,
                working_dir = excluded.working_dir,
                pull_steps_json = excluded.pull_steps_json,
                paused = excluded.paused,
                version = deployments.version + 1,
                updated_at = excluded.updated_at
            RETURNING {DEPLOYMENT_COLUMNS}
            "#
        );

        let row = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(id_str)
            .bind(encode_uuid(cmd.flow_id.into_uuid()))
            .bind(work_pool_id.map(|id| encode_uuid(id.into_uuid())))
            .bind(cmd.work_queue_id.map(|id| encode_uuid(id.into_uuid())))
            .bind(&cmd.name)
            .bind(schedule_json)
            .bind(schedules_json)
            .bind(parameters_json)
            .bind(parameter_schema_json)
            .bind(cmd.concurrency_limit)
            .bind(cmd.collision_strategy.as_str())
            .bind(cmd.misfire_policy.as_str())
            .bind(cmd.catchup_window_secs)
            .bind(cmd.late_run_expiration_secs)
            .bind(cmd.entrypoint)
            .bind(cmd.working_dir)
            .bind(pull_steps_json)
            .bind(i64::from(cmd.paused))
            .bind(now)
            .fetch_one(self.write_pool())
            .await
            .map_err(map_sqlx_err)?;

        row_to_deployment(&row)
    }

    async fn get_deployment(&self, id: DeploymentId) -> Result<Deployment> {
        let sql = format!("SELECT {DEPLOYMENT_COLUMNS} FROM deployments WHERE id = ?1");
        let row = sqlx::query(sqlx::AssertSqlSafe(sql))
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
        let sql = format!(
            "SELECT {DEPLOYMENT_COLUMNS} FROM deployments WHERE flow_id = ?1 AND name = ?2"
        );
        let row = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(encode_uuid(flow_id.into_uuid()))
            .bind(name)
            .fetch_optional(self.read_pool())
            .await
            .map_err(map_sqlx_err)?;

        row.as_ref().map(row_to_deployment).transpose()
    }

    async fn list_deployments(&self, pagination: Pagination) -> Result<Vec<Deployment>> {
        let sql = format!(
            "SELECT {DEPLOYMENT_COLUMNS} FROM deployments ORDER BY created_at DESC, id DESC LIMIT ?1 OFFSET ?2"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(i64::from(pagination.limit))
            .bind(i64::from(pagination.offset))
            .fetch_all(self.read_pool())
            .await
            .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_deployment).collect()
    }

    async fn list_active_scheduled_deployments(&self) -> Result<Vec<Deployment>> {
        let sql = format!(
            "SELECT {DEPLOYMENT_COLUMNS} FROM deployments WHERE paused = 0 AND (schedule_json IS NOT NULL OR schedules_json != '[]') ORDER BY created_at ASC, id ASC"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .fetch_all(self.read_pool())
            .await
            .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_deployment).collect()
    }

    async fn scheduler_revision(&self) -> Result<Option<i64>> {
        sqlx::query_scalar("SELECT revision FROM scheduler_clock WHERE id=1")
            .fetch_one(self.read_pool())
            .await
            .map(Some)
            .map_err(map_sqlx_err)
    }

    async fn scheduler_candidates(
        &self,
        since: i64,
        wake: &[DeploymentId],
    ) -> Result<Vec<Deployment>> {
        let sql=format!("SELECT {DEPLOYMENT_COLUMNS} FROM deployments WHERE paused = 0 AND (schedule_json IS NOT NULL OR schedules_json != '[]')
            AND id IN (SELECT deployment_id FROM scheduler_changes WHERE revision > ?1 UNION ALL SELECT value FROM json_each(?2))
            ORDER BY created_at ASC, id ASC");
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(since)
            .bind(encode_json(&serde_json::json!(
                wake.iter()
                    .map(|id| encode_uuid(id.into_uuid()))
                    .collect::<Vec<_>>()
            ))?)
            .fetch_all(self.read_pool())
            .await
            .map_err(map_sqlx_err)?;
        rows.iter().map(row_to_deployment).collect()
    }

    async fn due_deployments(
        &self,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Option<std::collections::HashSet<DeploymentId>>> {
        let ids:Vec<String>=sqlx::query_scalar("SELECT DISTINCT deployment_id FROM flow_runs
           WHERE state_type='scheduled' AND deployment_id IS NOT NULL AND (scheduled_start_time IS NULL OR scheduled_start_time <= ?1)")
            .bind(encode_ts(now)).fetch_all(self.read_pool()).await.map_err(map_sqlx_err)?;
        Ok(Some(
            ids.into_iter()
                .map(|raw| {
                    decode_uuid(&raw, "flow_runs.deployment_id").map(DeploymentId::from_uuid)
                })
                .collect::<Result<_>>()?,
        ))
    }

    async fn delete_deployment(&self, id: DeploymentId) -> Result<bool> {
        let res = sqlx::query("DELETE FROM deployments WHERE id = ?1")
            .bind(encode_uuid(id.into_uuid()))
            .execute(self.write_pool())
            .await
            .map_err(map_sqlx_err)?;
        Ok(res.rows_affected() > 0)
    }
}
