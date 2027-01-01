use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustflow_core::{
    CollisionStrategy, Deployment, DeploymentId, FlowId, MisfirePolicy, Pagination, PullStep,
    Result, RustflowError, Schedule, UpsertDeployment, WorkPoolId, WorkQueueId, now_utc,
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
    let schedules_val: serde_json::Value = row.get("schedules");
    let mut schedules: Vec<Schedule> = serde_json::from_value(schedules_val).map_err(|err| {
        RustflowError::Serialization(format!("invalid deployment schedules JSONB: {err}"))
    })?;
    if schedules.is_empty()
        && let Some(ref s) = schedule
    {
        schedules.push(s.clone());
    }
    let collision_raw: String = row.get("collision_strategy");
    let collision_strategy: CollisionStrategy = collision_raw.parse()?;
    let misfire_raw: String = row.get("misfire_policy");
    let misfire_policy: MisfirePolicy = misfire_raw.parse()?;
    let pull_steps_val: serde_json::Value = row.get("pull_steps");
    let pull_steps: Vec<PullStep> = serde_json::from_value(pull_steps_val).map_err(|err| {
        RustflowError::Serialization(format!("invalid deployment pull_steps JSONB: {err}"))
    })?;

    Ok(Deployment {
        id: DeploymentId::from_uuid(row.get::<Uuid, _>("id")),
        flow_id: FlowId::from_uuid(row.get::<Uuid, _>("flow_id")),
        work_pool_id: row
            .get::<Option<Uuid>, _>("work_pool_id")
            .map(WorkPoolId::from_uuid),
        work_queue_id: row
            .get::<Option<Uuid>, _>("work_queue_id")
            .map(WorkQueueId::from_uuid),
        name: row.get("name"),
        schedule,
        schedules,
        parameters: row.get::<serde_json::Value, _>("parameters"),
        parameter_schema: row.get::<serde_json::Value, _>("parameter_schema"),
        concurrency_limit: row.get("concurrency_limit"),
        collision_strategy,
        misfire_policy,
        catchup_window_secs: row.get("catchup_window_secs"),
        late_run_expiration_secs: row.get("late_run_expiration_secs"),
        schedule_resumed_at: row.get::<Option<DateTime<Utc>>, _>("schedule_resumed_at"),
        entrypoint: row.get("entrypoint"),
        working_dir: row.get("working_dir"),
        pull_steps,
        paused: row.get("paused"),
        version: row.get("version"),
        created_at: row.get::<DateTime<Utc>, _>("created_at"),
        updated_at: row.get::<DateTime<Utc>, _>("updated_at"),
    })
}

const DEPLOYMENT_COLUMNS: &str = "id, flow_id, work_pool_id, work_queue_id, name, schedule, schedules, parameters, parameter_schema, concurrency_limit, collision_strategy, misfire_policy, catchup_window_secs, late_run_expiration_secs, schedule_resumed_at, entrypoint, working_dir, pull_steps, paused, version, created_at, updated_at";

#[async_trait]
impl DeploymentRepo for PostgresStorage {
    async fn upsert_deployment(&self, cmd: UpsertDeployment) -> Result<Deployment> {
        cmd.validate()?;
        let mut work_pool_id = cmd.work_pool_id;
        if let Some(queue_id) = cmd.work_queue_id {
            let row = sqlx::query("SELECT work_pool_id FROM work_queues WHERE id = $1")
                .bind(queue_id.into_uuid())
                .fetch_optional(self.pool())
                .await
                .map_err(map_pg_err)?;
            let Some(row) = row else {
                return Err(RustflowError::NotFound {
                    entity: "work_queue",
                    id: queue_id.to_string(),
                });
            };
            let q_pool_id = WorkPoolId::from_uuid(row.get::<Uuid, _>("work_pool_id"));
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
        let id = DeploymentId::new().into_uuid();
        let schedule_val = primary_schedule
            .map(serde_json::to_value)
            .transpose()
            .map_err(|err| RustflowError::Serialization(err.to_string()))?;
        let schedules_val = serde_json::to_value(&schedules)
            .map_err(|err| RustflowError::Serialization(err.to_string()))?;
        let pull_steps_val = serde_json::to_value(&cmd.pull_steps)
            .map_err(|err| RustflowError::Serialization(err.to_string()))?;

        let sql = format!(
            r#"
            INSERT INTO deployments (
                id, flow_id, work_pool_id, work_queue_id, name, schedule, schedules,
                parameters, parameter_schema, concurrency_limit, collision_strategy,
                misfire_policy, catchup_window_secs, late_run_expiration_secs, schedule_resumed_at,
                entrypoint, working_dir, pull_steps, paused, version, created_at, updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $19, $15, $16, $17, $18, 1, $19, $19)
            ON CONFLICT (flow_id, name) DO UPDATE SET
                work_pool_id = EXCLUDED.work_pool_id,
                work_queue_id = EXCLUDED.work_queue_id,
                schedule = EXCLUDED.schedule,
                schedules = EXCLUDED.schedules,
                parameters = EXCLUDED.parameters,
                parameter_schema = EXCLUDED.parameter_schema,
                concurrency_limit = EXCLUDED.concurrency_limit,
                collision_strategy = EXCLUDED.collision_strategy,
                misfire_policy = EXCLUDED.misfire_policy,
                catchup_window_secs = EXCLUDED.catchup_window_secs,
                late_run_expiration_secs = EXCLUDED.late_run_expiration_secs,
                schedule_resumed_at = CASE
                    WHEN deployments.paused = TRUE AND EXCLUDED.paused = FALSE THEN EXCLUDED.updated_at
                    WHEN deployments.schedule IS DISTINCT FROM EXCLUDED.schedule
                      OR deployments.schedules IS DISTINCT FROM EXCLUDED.schedules THEN EXCLUDED.updated_at
                    ELSE deployments.schedule_resumed_at
                END,
                entrypoint = EXCLUDED.entrypoint,
                working_dir = EXCLUDED.working_dir,
                pull_steps = EXCLUDED.pull_steps,
                paused = EXCLUDED.paused,
                version = deployments.version + 1,
                updated_at = EXCLUDED.updated_at
            RETURNING {DEPLOYMENT_COLUMNS}
            "#
        );

        let row = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(id)
            .bind(cmd.flow_id.into_uuid())
            .bind(work_pool_id.map(|id| id.into_uuid()))
            .bind(cmd.work_queue_id.map(|id| id.into_uuid()))
            .bind(&cmd.name)
            .bind(schedule_val)
            .bind(schedules_val)
            .bind(&cmd.parameters)
            .bind(&cmd.parameter_schema)
            .bind(cmd.concurrency_limit)
            .bind(cmd.collision_strategy.as_str())
            .bind(cmd.misfire_policy.as_str())
            .bind(cmd.catchup_window_secs)
            .bind(cmd.late_run_expiration_secs)
            .bind(cmd.entrypoint)
            .bind(cmd.working_dir)
            .bind(pull_steps_val)
            .bind(cmd.paused)
            .bind(now)
            .fetch_one(self.pool())
            .await
            .map_err(map_pg_err)?;

        row_to_deployment(&row)
    }

    async fn get_deployment(&self, id: DeploymentId) -> Result<Deployment> {
        let sql = format!("SELECT {DEPLOYMENT_COLUMNS} FROM deployments WHERE id = $1");
        let row = sqlx::query(sqlx::AssertSqlSafe(sql))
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
        let sql = format!(
            "SELECT {DEPLOYMENT_COLUMNS} FROM deployments WHERE flow_id = $1 AND name = $2"
        );
        let row = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(flow_id.into_uuid())
            .bind(name)
            .fetch_optional(self.pool())
            .await
            .map_err(map_pg_err)?;

        row.as_ref().map(row_to_deployment).transpose()
    }

    async fn list_deployments(&self, pagination: Pagination) -> Result<Vec<Deployment>> {
        let sql = format!(
            "SELECT {DEPLOYMENT_COLUMNS} FROM deployments ORDER BY created_at DESC, id DESC LIMIT $1 OFFSET $2"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(i64::from(pagination.limit))
            .bind(i64::from(pagination.offset))
            .fetch_all(self.pool())
            .await
            .map_err(map_pg_err)?;

        rows.iter().map(row_to_deployment).collect()
    }

    async fn list_active_scheduled_deployments(&self) -> Result<Vec<Deployment>> {
        let sql = format!(
            "SELECT {DEPLOYMENT_COLUMNS} FROM deployments WHERE paused = FALSE AND (schedule IS NOT NULL OR jsonb_array_length(schedules) > 0) ORDER BY created_at ASC, id ASC"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .fetch_all(self.pool())
            .await
            .map_err(map_pg_err)?;

        rows.iter().map(row_to_deployment).collect()
    }

    async fn scheduler_revision(&self) -> Result<Option<i64>> {
        sqlx::query_scalar("SELECT revision FROM scheduler_clock WHERE id=1")
            .fetch_one(self.pool())
            .await
            .map(Some)
            .map_err(map_pg_err)
    }

    async fn scheduler_candidates(
        &self,
        since: i64,
        wake: &[DeploymentId],
    ) -> Result<Vec<Deployment>> {
        let sql=format!("SELECT {DEPLOYMENT_COLUMNS} FROM deployments WHERE paused = FALSE AND (schedule IS NOT NULL OR jsonb_array_length(schedules) > 0)
            AND id IN (SELECT deployment_id FROM scheduler_changes WHERE revision > $1 UNION ALL SELECT unnest($2::uuid[]))
            ORDER BY created_at ASC, id ASC");
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(since)
            .bind(wake.iter().map(|id| id.into_uuid()).collect::<Vec<_>>())
            .fetch_all(self.pool())
            .await
            .map_err(map_pg_err)?;
        rows.iter().map(row_to_deployment).collect()
    }

    async fn due_deployments(
        &self,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<Option<std::collections::HashSet<DeploymentId>>> {
        let ids:Vec<Uuid>=sqlx::query_scalar("SELECT DISTINCT deployment_id FROM flow_runs
           WHERE state_type='scheduled' AND deployment_id IS NOT NULL AND (scheduled_start_time IS NULL OR scheduled_start_time <= $1)")
            .bind(now).fetch_all(self.pool()).await.map_err(map_pg_err)?;
        Ok(Some(ids.into_iter().map(DeploymentId::from_uuid).collect()))
    }

    async fn delete_deployment(&self, id: DeploymentId) -> Result<bool> {
        let res = sqlx::query("DELETE FROM deployments WHERE id = $1")
            .bind(id.into_uuid())
            .execute(self.pool())
            .await
            .map_err(map_pg_err)?;
        Ok(res.rows_affected() > 0)
    }
}
