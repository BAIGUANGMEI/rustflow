use std::str::FromStr;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustflow_core::{
    ApplyFlowRunState, CreateFlowRun, DeploymentId, FlowId, FlowRun, FlowRunFilter, FlowRunId,
    Pagination, Result, RunKind, RustflowError, StateTransition, StateTransitionId, StateType,
    TaskRunId, WorkPoolId, now_utc, truncate_micros,
};
use sea_query::{Expr, ExprTrait, Order, PostgresQueryBuilder, Query};
use sea_query_sqlx::SqlxBinder;
use sqlx::postgres::PgRow;
use sqlx::{AssertSqlSafe, Row};
use uuid::Uuid;

use super::{PostgresStorage, map_pg_err};
use crate::query::FlowRunsCol;
use crate::traits::FlowRunRepo;

fn row_to_flow_run(row: &PgRow) -> Result<FlowRun> {
    let state_type_raw: String = row.get("state_type");
    Ok(FlowRun {
        id: FlowRunId::from_uuid(row.get::<Uuid, _>("id")),
        flow_id: FlowId::from_uuid(row.get::<Uuid, _>("flow_id")),
        deployment_id: row
            .get::<Option<Uuid>, _>("deployment_id")
            .map(DeploymentId::from_uuid),
        work_pool_id: row
            .get::<Option<Uuid>, _>("work_pool_id")
            .map(WorkPoolId::from_uuid),
        parent_task_run_id: row
            .get::<Option<Uuid>, _>("parent_task_run_id")
            .map(TaskRunId::from_uuid),
        root_flow_run_id: row
            .get::<Option<Uuid>, _>("root_flow_run_id")
            .map(FlowRunId::from_uuid),
        name: row.get("name"),
        state_type: StateType::from_str(&state_type_raw)?,
        state_name: row.get("state_name"),
        state_message: row.get("state_message"),
        state_data_ref: row.get("state_data_ref"),
        state_details: row.get::<serde_json::Value, _>("state_details"),
        parameters: row.get::<serde_json::Value, _>("parameters"),
        idempotency_key: row.get("idempotency_key"),
        scheduled_start_time: row.get::<Option<DateTime<Utc>>, _>("scheduled_start_time"),
        start_time: row.get::<Option<DateTime<Utc>>, _>("start_time"),
        end_time: row.get::<Option<DateTime<Utc>>, _>("end_time"),
        version: row.get("version"),
        created_at: row.get::<DateTime<Utc>, _>("created_at"),
        updated_at: row.get::<DateTime<Utc>, _>("updated_at"),
    })
}

fn row_to_transition(row: &PgRow) -> Result<StateTransition> {
    let run_kind_raw: String = row.get("run_kind");
    let from_state_raw: Option<String> = row.get("from_state");
    let to_state_raw: String = row.get("to_state");

    Ok(StateTransition {
        id: StateTransitionId::from_uuid(row.get::<Uuid, _>("id")),
        run_kind: RunKind::from_str(&run_kind_raw)?,
        run_id: row.get::<Uuid, _>("run_id"),
        from_state: from_state_raw
            .as_deref()
            .map(StateType::from_str)
            .transpose()?,
        to_state: StateType::from_str(&to_state_raw)?,
        state_name: row.get("state_name"),
        reason: row.get("reason"),
        details: row.get::<serde_json::Value, _>("details"),
        occurred_at: row.get::<DateTime<Utc>, _>("occurred_at"),
    })
}

#[async_trait]
impl FlowRunRepo for PostgresStorage {
    async fn create_flow_run(&self, cmd: CreateFlowRun) -> Result<FlowRun> {
        let mut tx = self.pool().begin().await.map_err(map_pg_err)?;

        let now = now_utc();
        let id = FlowRunId::new().into_uuid();
        let scheduled_start_time = cmd.initial_state.scheduled_time.map(truncate_micros);
        let start_time = (cmd.initial_state.state_type == StateType::Running).then_some(now);
        let end_time = cmd.initial_state.state_type.is_terminal().then_some(now);

        let inserted = if cmd.idempotency_key.is_some() {
            sqlx::query(
                r#"
                INSERT INTO flow_runs (
                    id, flow_id, deployment_id, work_pool_id, parent_task_run_id, root_flow_run_id,
                    name, state_type, state_name, state_message, state_data_ref, state_details, parameters,
                    idempotency_key, scheduled_start_time, start_time, end_time, version, created_at, updated_at
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, 1, $18, $18)
                ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
                RETURNING
                    id, flow_id, deployment_id, work_pool_id, parent_task_run_id, root_flow_run_id,
                    name, state_type, state_name, state_message, state_data_ref, state_details, parameters,
                    idempotency_key, scheduled_start_time, start_time, end_time, version, created_at, updated_at
                "#,
            )
            .bind(id)
            .bind(cmd.flow_id.into_uuid())
            .bind(cmd.deployment_id.map(|v| v.into_uuid()))
            .bind(cmd.work_pool_id.map(|v| v.into_uuid()))
            .bind(cmd.parent_task_run_id.map(|v| v.into_uuid()))
            .bind(cmd.root_flow_run_id.map(|v| v.into_uuid()))
            .bind(&cmd.name)
            .bind(cmd.initial_state.state_type.as_str())
            .bind(&cmd.initial_state.name)
            .bind(&cmd.initial_state.message)
            .bind(&cmd.initial_state.data_ref)
            .bind(&cmd.initial_state.details)
            .bind(&cmd.parameters)
            .bind(&cmd.idempotency_key)
            .bind(scheduled_start_time)
            .bind(start_time)
            .bind(end_time)
            .bind(now)
            .fetch_optional(&mut *tx)
            .await
            .map_err(map_pg_err)?
        } else {
            let row = sqlx::query(
                r#"
                INSERT INTO flow_runs (
                    id, flow_id, deployment_id, work_pool_id, parent_task_run_id, root_flow_run_id,
                    name, state_type, state_name, state_message, state_data_ref, state_details, parameters,
                    idempotency_key, scheduled_start_time, start_time, end_time, version, created_at, updated_at
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, 1, $18, $18)
                RETURNING
                    id, flow_id, deployment_id, work_pool_id, parent_task_run_id, root_flow_run_id,
                    name, state_type, state_name, state_message, state_data_ref, state_details, parameters,
                    idempotency_key, scheduled_start_time, start_time, end_time, version, created_at, updated_at
                "#,
            )
            .bind(id)
            .bind(cmd.flow_id.into_uuid())
            .bind(cmd.deployment_id.map(|v| v.into_uuid()))
            .bind(cmd.work_pool_id.map(|v| v.into_uuid()))
            .bind(cmd.parent_task_run_id.map(|v| v.into_uuid()))
            .bind(cmd.root_flow_run_id.map(|v| v.into_uuid()))
            .bind(&cmd.name)
            .bind(cmd.initial_state.state_type.as_str())
            .bind(&cmd.initial_state.name)
            .bind(&cmd.initial_state.message)
            .bind(&cmd.initial_state.data_ref)
            .bind(&cmd.initial_state.details)
            .bind(&cmd.parameters)
            .bind(&cmd.idempotency_key)
            .bind(scheduled_start_time)
            .bind(start_time)
            .bind(end_time)
            .bind(now)
            .fetch_one(&mut *tx)
            .await
            .map_err(map_pg_err)?;
            Some(row)
        };

        let row = match inserted {
            Some(row) => {
                sqlx::query(
                    r#"
                    INSERT INTO state_transitions (id, run_kind, run_id, from_state, to_state, state_name, reason, details, occurred_at)
                    VALUES ($1, 'flow', $2, NULL, $3, $4, $5, $6, $7)
                    "#,
                )
                .bind(StateTransitionId::new().into_uuid())
                .bind(id)
                .bind(cmd.initial_state.state_type.as_str())
                .bind(&cmd.initial_state.name)
                .bind(&cmd.initial_state.message)
                .bind(&cmd.initial_state.details)
                .bind(now)
                .execute(&mut *tx)
                .await
                .map_err(map_pg_err)?;
                row
            }
            None => {
                let key = cmd.idempotency_key.as_deref().unwrap_or_default();
                sqlx::query(
                    r#"
                    SELECT
                        id, flow_id, deployment_id, work_pool_id, parent_task_run_id, root_flow_run_id,
                        name, state_type, state_name, state_message, state_data_ref, state_details, parameters,
                        idempotency_key, scheduled_start_time, start_time, end_time, version, created_at, updated_at
                    FROM flow_runs
                    WHERE idempotency_key = $1
                    "#,
                )
                .bind(key)
                .fetch_one(&mut *tx)
                .await
                .map_err(map_pg_err)?
            }
        };

        tx.commit().await.map_err(map_pg_err)?;
        row_to_flow_run(&row)
    }

    async fn get_flow_run(&self, id: FlowRunId) -> Result<FlowRun> {
        let row = sqlx::query(
            r#"
            SELECT
                id, flow_id, deployment_id, work_pool_id, parent_task_run_id, root_flow_run_id,
                name, state_type, state_name, state_message, state_data_ref, state_details, parameters,
                idempotency_key, scheduled_start_time, start_time, end_time, version, created_at, updated_at
            FROM flow_runs
            WHERE id = $1
            "#,
        )
        .bind(id.into_uuid())
        .fetch_optional(self.pool())
        .await
        .map_err(map_pg_err)?;

        match row {
            Some(row) => row_to_flow_run(&row),
            None => Err(RustflowError::NotFound {
                entity: "flow_run",
                id: id.to_string(),
            }),
        }
    }

    async fn list_flow_runs(
        &self,
        filter: &FlowRunFilter,
        pagination: Pagination,
    ) -> Result<Vec<FlowRun>> {
        let mut stmt = Query::select();
        stmt.columns([
            FlowRunsCol::Id,
            FlowRunsCol::FlowId,
            FlowRunsCol::DeploymentId,
            FlowRunsCol::WorkPoolId,
            FlowRunsCol::ParentTaskRunId,
            FlowRunsCol::RootFlowRunId,
            FlowRunsCol::Name,
            FlowRunsCol::StateType,
            FlowRunsCol::StateName,
            FlowRunsCol::StateMessage,
            FlowRunsCol::StateDataRef,
            FlowRunsCol::StateDetails,
            FlowRunsCol::Parameters,
            FlowRunsCol::IdempotencyKey,
            FlowRunsCol::ScheduledStartTime,
            FlowRunsCol::StartTime,
            FlowRunsCol::EndTime,
            FlowRunsCol::Version,
            FlowRunsCol::CreatedAt,
            FlowRunsCol::UpdatedAt,
        ])
        .from(FlowRunsCol::Table);

        if let Some(flow_id) = filter.flow_id {
            stmt.and_where(Expr::col(FlowRunsCol::FlowId).eq(flow_id.into_uuid()));
        }
        if let Some(work_pool_id) = filter.work_pool_id {
            stmt.and_where(Expr::col(FlowRunsCol::WorkPoolId).eq(work_pool_id.into_uuid()));
        }
        if let Some(root_flow_run_id) = filter.root_flow_run_id {
            stmt.and_where(Expr::col(FlowRunsCol::RootFlowRunId).eq(root_flow_run_id.into_uuid()));
        }
        if let Some(ref states) = filter.state_types {
            if states.is_empty() {
                return Ok(Vec::new());
            }
            let values: Vec<&str> = states.iter().map(|s| s.as_str()).collect();
            stmt.and_where(Expr::col(FlowRunsCol::StateType).is_in(values));
        }
        if let Some(before) = filter.scheduled_before {
            stmt.and_where(Expr::col(FlowRunsCol::ScheduledStartTime).lte(truncate_micros(before)));
        }

        stmt.order_by(FlowRunsCol::CreatedAt, Order::Desc)
            .order_by(FlowRunsCol::Id, Order::Desc)
            .limit(u64::from(pagination.limit))
            .offset(u64::from(pagination.offset));

        let (sql, values) = stmt.build_sqlx(PostgresQueryBuilder);
        let rows = sqlx::query_with(AssertSqlSafe(sql), values)
            .fetch_all(self.pool())
            .await
            .map_err(map_pg_err)?;

        rows.iter().map(row_to_flow_run).collect()
    }

    async fn apply_flow_run_state(&self, cmd: ApplyFlowRunState) -> Result<FlowRun> {
        let mut tx = self.pool().begin().await.map_err(map_pg_err)?;
        let id = cmd.flow_run_id.into_uuid();

        let current = sqlx::query(
            "SELECT state_type, version, start_time, end_time FROM flow_runs WHERE id = $1 FOR UPDATE",
        )
        .bind(id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_pg_err)?;

        let Some(current) = current else {
            return Err(RustflowError::NotFound {
                entity: "flow_run",
                id: cmd.flow_run_id.to_string(),
            });
        };

        let actual_version: i64 = current.get("version");
        if actual_version != cmd.expected_version {
            return Err(RustflowError::VersionMismatch {
                entity: "flow_run",
                id: cmd.flow_run_id.to_string(),
                expected: cmd.expected_version,
                actual: actual_version,
            });
        }

        let from_state_raw: String = current.get("state_type");
        let existing_start: Option<DateTime<Utc>> = current.get("start_time");
        let existing_end: Option<DateTime<Utc>> = current.get("end_time");

        let now = now_utc();
        let scheduled_start_time = cmd.state.scheduled_time.map(truncate_micros);
        let start_time =
            existing_start.or_else(|| (cmd.state.state_type == StateType::Running).then_some(now));
        let end_time = if cmd.state.state_type.is_terminal() {
            existing_end.or(Some(now))
        } else {
            existing_end
        };

        let updated = sqlx::query(
            r#"
            UPDATE flow_runs
            SET state_type = $1,
                state_name = $2,
                state_message = $3,
                state_data_ref = COALESCE($4, state_data_ref),
                state_details = $5,
                scheduled_start_time = COALESCE($6, scheduled_start_time),
                start_time = $7,
                end_time = $8,
                version = version + 1,
                updated_at = $9
            WHERE id = $10 AND version = $11
            RETURNING
                id, flow_id, deployment_id, work_pool_id, parent_task_run_id, root_flow_run_id,
                name, state_type, state_name, state_message, state_data_ref, state_details, parameters,
                idempotency_key, scheduled_start_time, start_time, end_time, version, created_at, updated_at
            "#,
        )
        .bind(cmd.state.state_type.as_str())
        .bind(&cmd.state.name)
        .bind(&cmd.state.message)
        .bind(&cmd.state.data_ref)
        .bind(&cmd.state.details)
        .bind(scheduled_start_time)
        .bind(start_time)
        .bind(end_time)
        .bind(now)
        .bind(id)
        .bind(cmd.expected_version)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_pg_err)?;

        let Some(updated) = updated else {
            return Err(RustflowError::VersionMismatch {
                entity: "flow_run",
                id: cmd.flow_run_id.to_string(),
                expected: cmd.expected_version,
                actual: actual_version,
            });
        };

        sqlx::query(
            r#"
            INSERT INTO state_transitions (id, run_kind, run_id, from_state, to_state, state_name, reason, details, occurred_at)
            VALUES ($1, 'flow', $2, $3, $4, $5, $6, $7, $8)
            "#,
        )
        .bind(StateTransitionId::new().into_uuid())
        .bind(id)
        .bind(from_state_raw)
        .bind(cmd.state.state_type.as_str())
        .bind(&cmd.state.name)
        .bind(cmd.reason.as_deref().or(cmd.state.message.as_deref()))
        .bind(&cmd.state.details)
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(map_pg_err)?;

        tx.commit().await.map_err(map_pg_err)?;
        row_to_flow_run(&updated)
    }

    async fn list_state_transitions(
        &self,
        run_kind: RunKind,
        run_id: Uuid,
    ) -> Result<Vec<StateTransition>> {
        let rows = sqlx::query(
            r#"
            SELECT id, run_kind, run_id, from_state, to_state, state_name, reason, details, occurred_at
            FROM state_transitions
            WHERE run_kind = $1 AND run_id = $2
            ORDER BY occurred_at ASC, CASE WHEN from_state IS NULL THEN 0 ELSE 1 END ASC, id ASC
            "#,
        )
        .bind(run_kind.as_str())
        .bind(run_id)
        .fetch_all(self.pool())
        .await
        .map_err(map_pg_err)?;

        rows.iter().map(row_to_transition).collect()
    }

    async fn claim_pending_flow_runs(
        &self,
        work_pool_id: WorkPoolId,
        limit: u32,
        now: DateTime<Utc>,
    ) -> Result<Vec<FlowRun>> {
        if limit == 0 {
            return Ok(Vec::new());
        }

        let mut tx = self.pool().begin().await.map_err(map_pg_err)?;
        let cutoff_ts = truncate_micros(now);
        let committed_ts = now_utc();

        let candidate_rows = sqlx::query(
            r#"
            SELECT id
            FROM flow_runs
            WHERE work_pool_id = $1
              AND state_type = 'scheduled'
              AND (scheduled_start_time IS NULL OR scheduled_start_time <= $2)
            ORDER BY COALESCE(scheduled_start_time, created_at) ASC, id ASC
            LIMIT $3
            FOR UPDATE SKIP LOCKED
            "#,
        )
        .bind(work_pool_id.into_uuid())
        .bind(cutoff_ts)
        .bind(i64::from(limit))
        .fetch_all(&mut *tx)
        .await
        .map_err(map_pg_err)?;

        if candidate_rows.is_empty() {
            tx.commit().await.map_err(map_pg_err)?;
            return Ok(Vec::new());
        }

        let mut claimed = Vec::with_capacity(candidate_rows.len());
        for candidate in candidate_rows {
            let id: Uuid = candidate.get("id");
            let updated = sqlx::query(
                r#"
                UPDATE flow_runs
                SET state_type = 'pending',
                    state_name = 'Pending',
                    state_message = 'claimed by worker pool',
                    version = version + 1,
                    updated_at = $1
                WHERE id = $2
                RETURNING
                    id, flow_id, deployment_id, work_pool_id, parent_task_run_id, root_flow_run_id,
                    name, state_type, state_name, state_message, state_data_ref, state_details, parameters,
                    idempotency_key, scheduled_start_time, start_time, end_time, version, created_at, updated_at
                "#,
            )
            .bind(committed_ts)
            .bind(id)
            .fetch_one(&mut *tx)
            .await
            .map_err(map_pg_err)?;

            sqlx::query(
                r#"
                INSERT INTO state_transitions (id, run_kind, run_id, from_state, to_state, state_name, reason, details, occurred_at)
                VALUES ($1, 'flow', $2, 'scheduled', 'pending', 'Pending', 'claimed by worker pool', '{}'::jsonb, $3)
                "#,
            )
            .bind(StateTransitionId::new().into_uuid())
            .bind(id)
            .bind(committed_ts)
            .execute(&mut *tx)
            .await
            .map_err(map_pg_err)?;

            claimed.push(row_to_flow_run(&updated)?);
        }

        tx.commit().await.map_err(map_pg_err)?;
        Ok(claimed)
    }
}
