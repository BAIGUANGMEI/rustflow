use std::collections::HashMap;
use std::str::FromStr;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustflow_core::{
    ApplyFlowRunState, CreateFlowRun, DeploymentId, FlowId, FlowRun, FlowRunFilter, FlowRunId,
    Pagination, Result, RunKind, RunState, RustflowError, StateTransition, StateTransitionId,
    StateType, TaskRunId, WorkPoolId, WorkQueueId, WorkerId, now_utc,
};
use sea_query::{Expr, ExprTrait, Order, Query, SqliteQueryBuilder};
use sea_query_sqlx::SqlxBinder;
use sqlx::sqlite::SqliteRow;
use sqlx::{AssertSqlSafe, Row};
use uuid::Uuid;

use super::SqliteStorage;
use super::codec::{
    decode_json, decode_ts, decode_uuid, encode_json, encode_ts, encode_uuid, map_sqlx_err,
};
use crate::query::FlowRunsCol;
use crate::traits::{FlowRunCreation, FlowRunRepo, WorkClaim};
use crate::{ScheduledTrigger, SupersededRun};

fn opt_uuid(raw: Option<String>, column: &str) -> Result<Option<Uuid>> {
    raw.as_deref().map(|s| decode_uuid(s, column)).transpose()
}

fn opt_ts(raw: Option<i64>, column: &str) -> Result<Option<DateTime<Utc>>> {
    raw.map(|v| decode_ts(v, column)).transpose()
}

const COUNT_ACTIVE_FOR_WORKER: &str = "SELECT COUNT(*) FROM flow_runs WHERE worker_id = ?1 AND state_type IN ('pending', 'running', 'cancelling')";

fn row_to_flow_run(row: &SqliteRow) -> Result<FlowRun> {
    let state_type_raw: String = row.get("state_type");
    Ok(FlowRun {
        id: FlowRunId::from_uuid(decode_uuid(&row.get::<String, _>("id"), "flow_runs.id")?),
        flow_id: FlowId::from_uuid(decode_uuid(
            &row.get::<String, _>("flow_id"),
            "flow_runs.flow_id",
        )?),
        deployment_id: opt_uuid(row.get("deployment_id"), "flow_runs.deployment_id")?
            .map(DeploymentId::from_uuid),
        work_pool_id: opt_uuid(row.get("work_pool_id"), "flow_runs.work_pool_id")?
            .map(WorkPoolId::from_uuid),
        work_queue_id: opt_uuid(row.get("work_queue_id"), "flow_runs.work_queue_id")?
            .map(WorkQueueId::from_uuid),
        worker_id: opt_uuid(row.get("worker_id"), "flow_runs.worker_id")?.map(WorkerId::from_uuid),
        worker_session_id: opt_uuid(row.get("worker_session_id"), "flow_runs.worker_session_id")?,
        orphan_requeue_count: u32::try_from(Ord::max(row.get::<i64, _>("orphan_requeue_count"), 0))
            .unwrap_or(u32::MAX),
        skip_late_expiration: row.get::<i64, _>("skip_late_expiration") != 0,
        parent_task_run_id: opt_uuid(
            row.get("parent_task_run_id"),
            "flow_runs.parent_task_run_id",
        )?
        .map(TaskRunId::from_uuid),
        root_flow_run_id: opt_uuid(row.get("root_flow_run_id"), "flow_runs.root_flow_run_id")?
            .map(FlowRunId::from_uuid),
        name: row.get("name"),
        state_type: StateType::from_str(&state_type_raw)?,
        state_name: row.get("state_name"),
        state_message: row.get("state_message"),
        state_data_ref: row.get("state_data_ref"),
        state_details: decode_json(
            &row.get::<String, _>("state_details_json"),
            "flow_runs.state_details_json",
        )?,
        parameters: decode_json(
            &row.get::<String, _>("parameters_json"),
            "flow_runs.parameters_json",
        )?,
        idempotency_key: row.get("idempotency_key"),
        scheduled_start_time: opt_ts(
            row.get("scheduled_start_time"),
            "flow_runs.scheduled_start_time",
        )?,
        start_time: opt_ts(row.get("start_time"), "flow_runs.start_time")?,
        end_time: opt_ts(row.get("end_time"), "flow_runs.end_time")?,
        version: row.get("version"),
        created_at: decode_ts(row.get("created_at"), "flow_runs.created_at")?,
        updated_at: decode_ts(row.get("updated_at"), "flow_runs.updated_at")?,
    })
}

fn row_to_transition(row: &SqliteRow) -> Result<StateTransition> {
    let run_kind_raw: String = row.get("run_kind");
    let from_state_raw: Option<String> = row.get("from_state");
    let to_state_raw: String = row.get("to_state");

    Ok(StateTransition {
        id: StateTransitionId::from_uuid(decode_uuid(
            &row.get::<String, _>("id"),
            "state_transitions.id",
        )?),
        run_kind: RunKind::from_str(&run_kind_raw)?,
        run_id: decode_uuid(&row.get::<String, _>("run_id"), "state_transitions.run_id")?,
        from_state: from_state_raw
            .as_deref()
            .map(StateType::from_str)
            .transpose()?,
        to_state: StateType::from_str(&to_state_raw)?,
        state_name: row.get("state_name"),
        reason: row.get("reason"),
        details: decode_json(
            &row.get::<String, _>("details_json"),
            "state_transitions.details_json",
        )?,
        occurred_at: decode_ts(row.get("occurred_at"), "state_transitions.occurred_at")?,
    })
}

#[async_trait]
impl FlowRunRepo for SqliteStorage {
    async fn create_flow_run(&self, cmd: CreateFlowRun) -> Result<FlowRun> {
        Ok(self.create_flow_run_with_outcome(cmd).await?.into_run())
    }

    async fn create_flow_run_with_outcome(&self, cmd: CreateFlowRun) -> Result<FlowRunCreation> {
        self.create_flow_run_announced(cmd, None).await
    }

    async fn create_flow_run_announced(
        &self,
        cmd: CreateFlowRun,
        backfill: Option<bool>,
    ) -> Result<FlowRunCreation> {
        let mut tx = self.write_pool().begin().await.map_err(map_sqlx_err)?;

        let now = encode_ts(now_utc());
        let id = FlowRunId::new();
        let id_str = encode_uuid(id.into_uuid());
        let state_details_json = encode_json(&cmd.initial_state.details)?;
        let parameters_json = encode_json(&cmd.parameters)?;
        let scheduled_start_time = cmd.initial_state.scheduled_time.map(encode_ts);
        let start_time = (cmd.initial_state.state_type == StateType::Running).then_some(now);
        let end_time = cmd.initial_state.state_type.is_terminal().then_some(now);

        // Start with the write. A read-then-write transaction can lose its
        // snapshot if a second SQLite connection wins the same insert.
        let inserted = sqlx::query(
            r#"
            INSERT INTO flow_runs (
                id, flow_id, deployment_id, work_pool_id, work_queue_id, parent_task_run_id, root_flow_run_id,
                name, state_type, state_name, state_message, state_data_ref, state_details_json, parameters_json,
                idempotency_key, scheduled_start_time, start_time, end_time, skip_late_expiration, version, created_at, updated_at
            )
            VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?20, 1, ?19, ?19)
            ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
            RETURNING
                id, flow_id, deployment_id, work_pool_id, work_queue_id, worker_id, worker_session_id, orphan_requeue_count, skip_late_expiration, parent_task_run_id, root_flow_run_id,
                name, state_type, state_name, state_message, state_data_ref, state_details_json, parameters_json,
                idempotency_key, scheduled_start_time, start_time, end_time, version, created_at, updated_at
            "#,
        )
        .bind(&id_str)
        .bind(encode_uuid(cmd.flow_id.into_uuid()))
        .bind(cmd.deployment_id.map(|v| encode_uuid(v.into_uuid())))
        .bind(cmd.work_pool_id.map(|v| encode_uuid(v.into_uuid())))
        .bind(cmd.work_queue_id.map(|v| encode_uuid(v.into_uuid())))
        .bind(cmd.parent_task_run_id.map(|v| encode_uuid(v.into_uuid())))
        .bind(cmd.root_flow_run_id.map(|v| encode_uuid(v.into_uuid())))
        .bind(&cmd.name)
        .bind(cmd.initial_state.state_type.as_str())
        .bind(&cmd.initial_state.name)
        .bind(&cmd.initial_state.message)
        .bind(&cmd.initial_state.data_ref)
        .bind(&state_details_json)
        .bind(&parameters_json)
        .bind(&cmd.idempotency_key)
        .bind(scheduled_start_time)
        .bind(start_time)
        .bind(end_time)
        .bind(now)
        .bind(i64::from(cmd.skip_late_expiration))
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        let Some(row) = inserted else {
            let row = sqlx::query(
                r#"
                SELECT
                    id, flow_id, deployment_id, work_pool_id, work_queue_id, worker_id, worker_session_id, orphan_requeue_count, skip_late_expiration, parent_task_run_id, root_flow_run_id,
                    name, state_type, state_name, state_message, state_data_ref, state_details_json, parameters_json,
                    idempotency_key, scheduled_start_time, start_time, end_time, version, created_at, updated_at
                FROM flow_runs
                WHERE idempotency_key = ?1
                "#,
            )
            .bind(&cmd.idempotency_key)
            .fetch_one(&mut *tx)
            .await
            .map_err(map_sqlx_err)?;

            tx.commit().await.map_err(map_sqlx_err)?;
            return row_to_flow_run(&row).map(FlowRunCreation::Existing);
        };

        sqlx::query(
            r#"
            INSERT INTO state_transitions (id, run_kind, run_id, from_state, to_state, state_name, reason, details_json, occurred_at)
            VALUES (?1, ?2, ?3, NULL, ?4, ?5, ?6, ?7, ?8)
            "#,
        )
        .bind(encode_uuid(StateTransitionId::new().into_uuid()))
        .bind(RunKind::Flow.as_str())
        .bind(&id_str)
        .bind(cmd.initial_state.state_type.as_str())
        .bind(&cmd.initial_state.name)
        .bind(&cmd.initial_state.message)
        .bind(&state_details_json)
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        let run = row_to_flow_run(&row)?;
        if let Some(backfill) = backfill {
            let event = crate::delivery::flow_event(
                &run,
                None,
                crate::TransitionOrigin::Creation { backfill },
            );
            super::events::insert_event(&mut tx, &event).await?;
        }
        tx.commit().await.map_err(map_sqlx_err)?;
        Ok(FlowRunCreation::Created(run))
    }

    async fn get_flow_run(&self, id: FlowRunId) -> Result<FlowRun> {
        let row = sqlx::query(
            r#"
            SELECT
                id, flow_id, deployment_id, work_pool_id, work_queue_id, worker_id, worker_session_id, orphan_requeue_count, skip_late_expiration, parent_task_run_id, root_flow_run_id,
                name, state_type, state_name, state_message, state_data_ref, state_details_json, parameters_json,
                idempotency_key, scheduled_start_time, start_time, end_time, version, created_at, updated_at
            FROM flow_runs
            WHERE id = ?1
            "#,
        )
        .bind(encode_uuid(id.into_uuid()))
        .fetch_optional(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        match row {
            Some(row) => row_to_flow_run(&row),
            None => Err(RustflowError::NotFound {
                entity: "flow_run",
                id: id.to_string(),
            }),
        }
    }

    async fn get_flow_run_by_idempotency_key(&self, key: &str) -> Result<Option<FlowRun>> {
        let row = sqlx::query(
            r#"
            SELECT
                id, flow_id, deployment_id, work_pool_id, work_queue_id, worker_id, worker_session_id, orphan_requeue_count, skip_late_expiration, parent_task_run_id, root_flow_run_id,
                name, state_type, state_name, state_message, state_data_ref, state_details_json, parameters_json,
                idempotency_key, scheduled_start_time, start_time, end_time, version, created_at, updated_at
            FROM flow_runs
            WHERE idempotency_key = ?1
            "#,
        )
        .bind(key)
        .fetch_optional(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        row.as_ref().map(row_to_flow_run).transpose()
    }

    async fn finished_page(
        &self,
        before: DateTime<Utc>,
        after: Option<(DateTime<Utc>, FlowRunId)>,
    ) -> Result<Vec<FlowRun>> {
        let rows = sqlx::query(
            "SELECT * FROM flow_runs
             WHERE end_time IS NOT NULL AND end_time < ?1
               AND state_type IN ('completed','failed','cancelled','crashed')
               AND (?2 IS NULL OR (end_time,id) > (?2,?3))
             ORDER BY end_time,id LIMIT 256",
        )
        .bind(encode_ts(before))
        .bind(after.map(|(t, _)| encode_ts(t)))
        .bind(after.map(|(_, id)| encode_uuid(id.into_uuid())))
        .fetch_all(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;
        rows.iter().map(row_to_flow_run).collect()
    }

    async fn list_flow_runs(
        &self,
        filter: &FlowRunFilter,
        pagination: Pagination,
    ) -> Result<Vec<FlowRun>> {
        self.history_page(filter, pagination, &crate::HistoryScope::default())
            .await
    }

    async fn run_activity(
        &self,
        from: Option<DateTime<Utc>>,
        before: DateTime<Utc>,
    ) -> Result<crate::RunActivity> {
        let from = match from {
            Some(from) => from,
            None => {
                let earliest: Option<i64> = sqlx::query_scalar(
                    "SELECT MIN(created_at) FROM flow_runs WHERE created_at < $1",
                )
                .bind(encode_ts(before))
                .fetch_one(self.read_pool())
                .await
                .map_err(map_sqlx_err)?;
                earliest
                    .map(|n| decode_ts(n, "created_at"))
                    .transpose()?
                    .unwrap_or(before - chrono::Duration::minutes(1))
            }
        };
        let activity = crate::RunActivity::new(from, before)?;
        let rows = sqlx::query_as(
            "SELECT (created_at - ?1) / ?3, state_type, COUNT(*)
             FROM flow_runs WHERE created_at >= ?1 AND created_at < ?2 GROUP BY 1, 2",
        )
        .bind(encode_ts(from))
        .bind(encode_ts(before))
        .bind(activity.bucket_us)
        .fetch_all(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;
        activity.fill(rows)
    }

    async fn history_page(
        &self,
        filter: &FlowRunFilter,
        pagination: Pagination,
        scope: &crate::HistoryScope,
    ) -> Result<Vec<FlowRun>> {
        let mut stmt = Query::select();
        stmt.columns([
            FlowRunsCol::Id,
            FlowRunsCol::FlowId,
            FlowRunsCol::DeploymentId,
            FlowRunsCol::WorkPoolId,
            FlowRunsCol::WorkQueueId,
            FlowRunsCol::WorkerId,
            FlowRunsCol::WorkerSessionId,
            FlowRunsCol::OrphanRequeueCount,
            FlowRunsCol::SkipLateExpiration,
            FlowRunsCol::ParentTaskRunId,
            FlowRunsCol::RootFlowRunId,
            FlowRunsCol::Name,
            FlowRunsCol::StateType,
            FlowRunsCol::StateName,
            FlowRunsCol::StateMessage,
            FlowRunsCol::StateDataRef,
            FlowRunsCol::StateDetailsJson,
            FlowRunsCol::ParametersJson,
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
            stmt.and_where(Expr::col(FlowRunsCol::FlowId).eq(encode_uuid(flow_id.into_uuid())));
        }
        if let Some(deployment_id) = filter.deployment_id {
            stmt.and_where(
                Expr::col(FlowRunsCol::DeploymentId).eq(encode_uuid(deployment_id.into_uuid())),
            );
        }
        if let Some(work_pool_id) = filter.work_pool_id {
            stmt.and_where(
                Expr::col(FlowRunsCol::WorkPoolId).eq(encode_uuid(work_pool_id.into_uuid())),
            );
        }
        if let Some(work_queue_id) = filter.work_queue_id {
            stmt.and_where(
                Expr::col(FlowRunsCol::WorkQueueId).eq(encode_uuid(work_queue_id.into_uuid())),
            );
        }
        if let Some(root_flow_run_id) = filter.root_flow_run_id {
            stmt.and_where(
                Expr::col(FlowRunsCol::RootFlowRunId).eq(encode_uuid(root_flow_run_id.into_uuid())),
            );
        }
        if let Some(ref states) = filter.state_types {
            if states.is_empty() {
                return Ok(Vec::new());
            }
            let values: Vec<&str> = states.iter().map(|s| s.as_str()).collect();
            stmt.and_where(Expr::col(FlowRunsCol::StateType).is_in(values));
        }
        if let Some(before) = filter.scheduled_before {
            stmt.and_where(Expr::col(FlowRunsCol::ScheduledStartTime).lte(encode_ts(before)));
        }
        if let Some(term) = scope
            .search
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            // Bound literal substrings keep underscores and percent signs searchable.
            stmt.and_where(Expr::cust_with_values(
                "(instr(lower(name), lower(?)) > 0
                  OR instr(id, lower(?)) > 0
                  OR instr(lower(json_extract(parameters_json, '$.execution_id')), lower(?)) > 0
                  OR flow_id IN (SELECT id FROM flows WHERE instr(lower(namespace || '/' || name), lower(?)) > 0)
                  OR deployment_id IN (SELECT id FROM deployments WHERE instr(lower(name), lower(?)) > 0))",
                [term; 5],
            ));
        }
        if let Some(from) = scope.created_from {
            stmt.and_where(Expr::col(FlowRunsCol::CreatedAt).gte(encode_ts(from)));
        }
        if let Some(before) = scope.created_before {
            stmt.and_where(Expr::col(FlowRunsCol::CreatedAt).lt(encode_ts(before)));
        }

        stmt.order_by(FlowRunsCol::CreatedAt, Order::Desc)
            .order_by(FlowRunsCol::Id, Order::Desc)
            .limit(u64::from(pagination.limit))
            .offset(u64::from(pagination.offset));

        let (sql, values) = stmt.build_sqlx(SqliteQueryBuilder);
        let rows = sqlx::query_with(AssertSqlSafe(sql), values)
            .fetch_all(self.read_pool())
            .await
            .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_flow_run).collect()
    }

    async fn apply_flow_run_state(&self, cmd: ApplyFlowRunState) -> Result<FlowRun> {
        self.transition_with_origin(cmd, crate::TransitionOrigin::Standard)
            .await
    }

    async fn transition_with_origin(
        &self,
        cmd: ApplyFlowRunState,
        origin: crate::TransitionOrigin,
    ) -> Result<FlowRun> {
        let mut tx = self.write_pool().begin().await.map_err(map_sqlx_err)?;
        let id_str = encode_uuid(cmd.flow_run_id.into_uuid());

        let current = sqlx::query(
            "SELECT state_type, version, start_time, end_time, worker_id, worker_session_id FROM flow_runs WHERE id = ?1",
        )
        .bind(&id_str)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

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
        let existing_start: Option<i64> = current.get("start_time");
        let existing_end: Option<i64> = current.get("end_time");
        let existing_worker_id: Option<String> = current.get("worker_id");
        let existing_worker_session_id: Option<String> = current.get("worker_session_id");

        let now = encode_ts(now_utc());
        let details_json = encode_json(&cmd.state.details)?;
        let scheduled_start_time = cmd.state.scheduled_time.map(encode_ts);
        let (start_time, worker_id, worker_session_id) =
            if cmd.state.state_type == StateType::Scheduled {
                (None, None, None)
            } else {
                (
                    existing_start
                        .or_else(|| (cmd.state.state_type == StateType::Running).then_some(now)),
                    existing_worker_id,
                    existing_worker_session_id,
                )
            };
        let end_time = if cmd.state.state_type.is_terminal() {
            existing_end.or(Some(now))
        } else {
            existing_end
        };

        let updated = sqlx::query(
            r#"
            UPDATE flow_runs
            SET state_type = ?1,
                state_name = ?2,
                state_message = ?3,
                state_data_ref = COALESCE(?4, state_data_ref),
                state_details_json = ?5,
                scheduled_start_time = COALESCE(?6, scheduled_start_time),
                start_time = ?7,
                end_time = ?8,
                worker_id = ?9,
                worker_session_id = ?10,
                version = version + 1,
                updated_at = ?11
            WHERE id = ?12 AND version = ?13
            RETURNING
                id, flow_id, deployment_id, work_pool_id, work_queue_id, worker_id, worker_session_id, orphan_requeue_count, skip_late_expiration, parent_task_run_id, root_flow_run_id,
                name, state_type, state_name, state_message, state_data_ref, state_details_json, parameters_json,
                idempotency_key, scheduled_start_time, start_time, end_time, version, created_at, updated_at
            "#,
        )
        .bind(cmd.state.state_type.as_str())
        .bind(&cmd.state.name)
        .bind(&cmd.state.message)
        .bind(&cmd.state.data_ref)
        .bind(&details_json)
        .bind(scheduled_start_time)
        .bind(start_time)
        .bind(end_time)
        .bind(worker_id)
        .bind(worker_session_id)
        .bind(now)
        .bind(&id_str)
        .bind(cmd.expected_version)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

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
            INSERT INTO state_transitions (id, run_kind, run_id, from_state, to_state, state_name, reason, details_json, occurred_at)
            VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
            "#,
        )
        .bind(encode_uuid(StateTransitionId::new().into_uuid()))
        .bind(RunKind::Flow.as_str())
        .bind(&id_str)
        .bind(from_state_raw)
        .bind(cmd.state.state_type.as_str())
        .bind(&cmd.state.name)
        .bind(cmd.reason.as_deref().or(cmd.state.message.as_deref()))
        .bind(&details_json)
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        let run = row_to_flow_run(&updated)?;
        let event = crate::delivery::flow_event(&run, cmd.reason.as_deref(), origin);
        super::events::insert_event(&mut tx, &event).await?;
        tx.commit().await.map_err(map_sqlx_err)?;
        Ok(run)
    }

    async fn list_state_transitions(
        &self,
        run_kind: RunKind,
        run_id: Uuid,
    ) -> Result<Vec<StateTransition>> {
        let rows = sqlx::query(
            r#"
            SELECT id, run_kind, run_id, from_state, to_state, state_name, reason, details_json, occurred_at
            FROM state_transitions
            WHERE run_kind = ?1 AND run_id = ?2
            ORDER BY occurred_at ASC, CASE WHEN from_state IS NULL THEN 0 ELSE 1 END ASC, id ASC
            "#,
        )
        .bind(run_kind.as_str())
        .bind(encode_uuid(run_id))
        .fetch_all(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_transition).collect()
    }

    async fn list_active_runs_by_deployment(
        &self,
        deployment_id: DeploymentId,
    ) -> Result<Vec<FlowRun>> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, flow_id, deployment_id, work_pool_id, work_queue_id, worker_id, worker_session_id, orphan_requeue_count, skip_late_expiration, parent_task_run_id, root_flow_run_id,
                name, state_type, state_name, state_message, state_data_ref, state_details_json, parameters_json,
                idempotency_key, scheduled_start_time, start_time, end_time, version, created_at, updated_at
            FROM flow_runs
            WHERE deployment_id = ?1 AND state_type IN ('pending', 'running', 'cancelling')
            ORDER BY created_at ASC, id ASC
            "#,
        )
        .bind(encode_uuid(deployment_id.into_uuid()))
        .fetch_all(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_flow_run).collect()
    }

    async fn deployment_at_capacity(
        &self,
        deployment_id: DeploymentId,
        limit: i64,
    ) -> Result<bool> {
        if limit <= 0 {
            return Ok(true);
        }
        // Stop at the cap and avoid fetching or decoding the parameters of active runs.
        sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM flow_runs
             WHERE deployment_id = ?1 AND state_type IN ('pending', 'running')
             LIMIT 1 OFFSET ?2)",
        )
        .bind(encode_uuid(deployment_id.into_uuid()))
        .bind(limit - 1)
        .fetch_one(self.read_pool())
        .await
        .map_err(map_sqlx_err)
    }

    async fn superseded_runs(
        &self,
        deployment_id: DeploymentId,
        limit: i64,
        scheduled: Option<ScheduledTrigger>,
    ) -> Result<Vec<SupersededRun>> {
        // Count every pending/running slot in the same snapshot, then select
        // only eligible older runs. Newer slots count toward capacity but can
        // never be cancelled by an earlier scheduled trigger.
        let rows = sqlx::query(
            r#"
            SELECT id, version FROM flow_runs
            WHERE deployment_id = ?1 AND state_type IN ('pending', 'running')
              AND (?3 IS NULL
                   OR COALESCE(scheduled_start_time, created_at) < ?3
                   OR (COALESCE(scheduled_start_time, created_at) = ?3
                       AND (?4 IS NULL OR created_at <= ?4)))
            ORDER BY created_at ASC, id ASC
            LIMIT (SELECT MAX(COUNT(*) - ?2 + 1, 0)
                   FROM flow_runs
                   WHERE deployment_id = ?1 AND state_type IN ('pending', 'running'))
            "#,
        )
        .bind(encode_uuid(deployment_id.into_uuid()))
        .bind(Ord::max(limit, 1))
        .bind(scheduled.map(|s| encode_ts(s.scheduled_at)))
        .bind(scheduled.and_then(|s| s.created_at).map(encode_ts))
        .fetch_all(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;
        rows.into_iter()
            .map(|row| {
                Ok(SupersededRun {
                    id: FlowRunId::from_uuid(decode_uuid(row.get("id"), "flow_runs.id")?),
                    version: row.get("version"),
                })
            })
            .collect()
    }

    async fn list_due_scheduled_runs_by_deployment(
        &self,
        deployment_id: DeploymentId,
        cutoff: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<FlowRun>> {
        let limit = limit.clamp(1, rustflow_core::MAX_PAGE_LIMIT);
        let rows = sqlx::query(
            r#"
            SELECT
                id, flow_id, deployment_id, work_pool_id, work_queue_id, worker_id, worker_session_id, orphan_requeue_count, skip_late_expiration, parent_task_run_id, root_flow_run_id,
                name, state_type, state_name, state_message, state_data_ref, state_details_json, parameters_json,
                idempotency_key, scheduled_start_time, start_time, end_time, version, created_at, updated_at
            FROM flow_runs
            WHERE deployment_id = ?1
              AND state_type = 'scheduled'
              AND (scheduled_start_time IS NULL OR scheduled_start_time <= ?2)
            ORDER BY COALESCE(scheduled_start_time, created_at) ASC, id ASC
            LIMIT ?3
            "#,
        )
        .bind(encode_uuid(deployment_id.into_uuid()))
        .bind(encode_ts(cutoff))
        .bind(i64::from(limit))
        .fetch_all(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_flow_run).collect()
    }

    async fn claim_pending_flow_runs_for_worker_session(
        &self,
        work_pool_id: WorkPoolId,
        worker_id: Option<WorkerId>,
        session_id: Option<Uuid>,
        limit: u32,
        now: DateTime<Utc>,
    ) -> Result<Vec<FlowRun>> {
        self.claim_pending_flow_runs_with_capacity(
            work_pool_id,
            worker_id,
            session_id,
            limit,
            None,
            now,
        )
        .await
    }

    async fn claim_pending_flow_runs_with_capacity(
        &self,
        work_pool_id: WorkPoolId,
        worker_id: Option<WorkerId>,
        session_id: Option<Uuid>,
        limit: u32,
        max_active: Option<u32>,
        now: DateTime<Utc>,
    ) -> Result<Vec<FlowRun>> {
        self.claim_work(
            WorkClaim {
                work_pool_id,
                deployment_id: None,
                worker_id,
                session_id,
                limit,
                max_active,
            },
            now,
        )
        .await
    }

    async fn claim_work(&self, claim: WorkClaim, now: DateTime<Utc>) -> Result<Vec<FlowRun>> {
        self.claim_native_work(claim, now, None).await
    }

    async fn claim_native_work(
        &self,
        claim: WorkClaim,
        now: DateTime<Utc>,
        gpu: Option<rustflow_core::gpu::GpuRequest>,
    ) -> Result<Vec<FlowRun>> {
        if gpu.is_some()
            && (claim.worker_id.is_none() || claim.session_id.is_none() || claim.limit != 1)
        {
            return Err(RustflowError::InvalidInput(
                "GPU claims require one run and a registered session".into(),
            ));
        }
        let mut devices = Vec::new();
        let WorkClaim {
            work_pool_id,
            deployment_id,
            worker_id,
            session_id,
            limit,
            max_active,
        } = claim;
        let deployment_filter = deployment_id.map(|id| encode_uuid(id.into_uuid()));
        const MAX_CLAIM_LIMIT: u32 = 1_000;
        let mut limit = Ord::min(limit, MAX_CLAIM_LIMIT);
        if limit == 0 {
            return Ok(Vec::new());
        }

        let mut tx = self.write_pool().begin().await.map_err(map_sqlx_err)?;
        let cutoff_us = encode_ts(now);
        let retry_before = now
            .checked_sub_signed(RunState::DEPLOYMENT_RETRY_DELAY)
            .unwrap_or(DateTime::<Utc>::MIN_UTC);
        let committed_us = encode_ts(now_utc());
        let pool_id_str = encode_uuid(work_pool_id.into_uuid());

        let (resolved_worker_id, resolved_session_id) = if let Some(wid) = worker_id {
            let wid_str = encode_uuid(wid.into_uuid());
            let row = sqlx::query(
                "SELECT work_pool_id, status, session_id, metadata_json FROM workers WHERE id = ?1",
            )
            .bind(&wid_str)
            .fetch_optional(&mut *tx)
            .await
            .map_err(map_sqlx_err)?;
            match row {
                Some(r) => {
                    if r.get::<&str, _>("work_pool_id") != pool_id_str {
                        return Err(RustflowError::InvalidInput(
                            "worker is not registered in the requested work pool".to_string(),
                        ));
                    }
                    let status: String = r.get("status");
                    let db_session: Option<String> = r.get("session_id");
                    if let Some(expected_sid) = session_id {
                        let expected_str = encode_uuid(expected_sid);
                        if db_session.as_deref() != Some(expected_str.as_str()) {
                            return Err(RustflowError::Conflict(
                                "worker session superseded".to_string(),
                            ));
                        }
                    }
                    if let Some(request) = &gpu {
                        let metadata: serde_json::Value =
                            decode_json(r.get("metadata_json"), "workers.metadata_json")?;
                        devices = crate::gpu::available(&metadata, now)?;
                        if devices.len() < request.count as usize {
                            return Ok(Vec::new());
                        }
                    }
                    if status != "online" {
                        tx.commit().await.map_err(map_sqlx_err)?;
                        return Ok(Vec::new());
                    }
                    (Some(wid_str), db_session)
                }
                None => {
                    tx.commit().await.map_err(map_sqlx_err)?;
                    return Ok(Vec::new());
                }
            }
        } else if session_id.is_some() {
            return Err(RustflowError::InvalidInput(
                "session_id requires worker_id".to_string(),
            ));
        } else {
            (None, None)
        };

        // The single writer serializes this check with the subsequent state changes.
        if let (Some(wid), Some(cap)) = (&resolved_worker_id, max_active) {
            let active: i64 = sqlx::query_scalar(COUNT_ACTIVE_FOR_WORKER)
                .bind(wid)
                .fetch_one(&mut *tx)
                .await
                .map_err(map_sqlx_err)?;
            let remaining = cap.saturating_sub(u32::try_from(active).unwrap_or(u32::MAX));
            limit = Ord::min(limit, remaining);
            if limit == 0 {
                tx.commit().await.map_err(map_sqlx_err)?;
                return Ok(Vec::new());
            }
        }

        // The covering (queue/deployment, state) indexes let SQLite count active
        // runs without transferring a row per run to the worker poller.
        let queue_rows = sqlx::query(
            r#"
            SELECT q.id, q.concurrency_limit - (
                SELECT COUNT(*) FROM flow_runs
                WHERE work_queue_id = q.id AND state_type IN ('pending', 'running', 'cancelling')
            ) AS remaining
            FROM work_queues q
            WHERE q.work_pool_id = ?1 AND q.concurrency_limit IS NOT NULL
            "#,
        )
        .bind(&pool_id_str)
        .fetch_all(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;
        let mut queue_remaining: HashMap<String, i64> = queue_rows
            .iter()
            .map(|row| (row.get("id"), row.get("remaining")))
            .collect();

        // A deployment may be used from multiple pools. Count all active runs
        // for each relevant deployment, even when the run's pool differs.
        let dep_rows = sqlx::query(
            r#"
            SELECT d.id, d.concurrency_limit - (
                SELECT COUNT(*) FROM flow_runs
                WHERE deployment_id = d.id AND state_type IN ('pending', 'running', 'cancelling')
            ) AS remaining
            FROM deployments d
            WHERE d.concurrency_limit IS NOT NULL
              AND (?2 IS NULL OR d.id = ?2)
              AND (
                d.work_pool_id = ?1
                OR d.id IN (
                    SELECT deployment_id FROM flow_runs
                    WHERE work_pool_id = ?1
                      AND state_type = 'scheduled'
                      AND deployment_id IS NOT NULL
                )
              )
            "#,
        )
        .bind(&pool_id_str)
        .bind(deployment_filter.as_deref())
        .fetch_all(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;
        let mut dep_remaining: HashMap<String, i64> = dep_rows
            .iter()
            .map(|row| (row.get("id"), row.get("remaining")))
            .collect();

        let page_size = if queue_remaining.is_empty() && dep_remaining.is_empty() {
            i64::from(limit)
        } else {
            (i64::from(limit) * 4).clamp(16, 256)
        };
        const MAX_NOT_IN: usize = 400;
        let mut offset = 0i64;
        let mut prev_saturated: (Vec<String>, Vec<String>) = (Vec::new(), Vec::new());
        let mut claimed = Vec::with_capacity(limit as usize);

        while claimed.len() < limit as usize {
            let mut saturated_queues: Vec<String> = queue_remaining
                .iter()
                .filter(|(_, remaining)| **remaining <= 0)
                .map(|(q, _)| q.clone())
                .collect();
            saturated_queues.sort();
            saturated_queues.truncate(MAX_NOT_IN);

            let mut saturated_deps: Vec<String> = dep_remaining
                .iter()
                .filter(|(_, remaining)| **remaining <= 0)
                .map(|(d, _)| d.clone())
                .collect();
            saturated_deps.sort();
            saturated_deps.truncate(MAX_NOT_IN);

            if (&saturated_queues, &saturated_deps) != (&prev_saturated.0, &prev_saturated.1) {
                offset = 0;
                prev_saturated = (saturated_queues.clone(), saturated_deps.clone());
            }
            let remaining = (limit as usize - claimed.len()) as i64;
            let fetch_limit = if queue_remaining.is_empty() && dep_remaining.is_empty() {
                remaining
            } else {
                page_size
            };

            let mut sql = String::from(
                r#"
                SELECT fr.id, fr.work_queue_id, fr.deployment_id
                FROM flow_runs fr
                LEFT JOIN work_queues q ON q.id = fr.work_queue_id
                WHERE fr.work_pool_id = ?1
                  AND EXISTS (SELECT 1 FROM work_pools WHERE id = ?1 AND paused = 0 AND (json_type(base_job_template_json, '$.gpu') IS NOT NULL) = ?7)
                  AND fr.state_type = 'scheduled'
                  AND (fr.scheduled_start_time IS NULL OR fr.scheduled_start_time <= ?2)
                  AND (fr.state_name <> ?5 OR fr.updated_at <= ?6)
                  AND (q.id IS NULL OR q.paused = 0)
                "#,
            );
            let mut next_idx = 8usize;
            if deployment_filter.is_some() {
                sql.push_str(" AND fr.deployment_id = ?8");
                next_idx += 1;
            }
            if !saturated_queues.is_empty() {
                sql.push_str(" AND (fr.work_queue_id IS NULL OR fr.work_queue_id NOT IN (");
                for i in 0..saturated_queues.len() {
                    if i > 0 {
                        sql.push(',');
                    }
                    sql.push('?');
                    sql.push_str(&(next_idx + i).to_string());
                }
                sql.push_str("))");
                next_idx += saturated_queues.len();
            }
            if !saturated_deps.is_empty() {
                sql.push_str(" AND (fr.deployment_id IS NULL OR fr.deployment_id NOT IN (");
                for i in 0..saturated_deps.len() {
                    if i > 0 {
                        sql.push(',');
                    }
                    sql.push('?');
                    sql.push_str(&(next_idx + i).to_string());
                }
                sql.push_str("))");
            }
            sql.push_str(
                " ORDER BY COALESCE(q.priority, 1000) ASC, COALESCE(fr.scheduled_start_time, fr.created_at) ASC, fr.id ASC LIMIT ?3 OFFSET ?4",
            );

            let mut query = sqlx::query(AssertSqlSafe(sql))
                .bind(&pool_id_str)
                .bind(cutoff_us)
                .bind(fetch_limit)
                .bind(offset)
                .bind(RunState::AWAITING_DEPLOYMENT)
                .bind(encode_ts(retry_before))
                .bind(gpu.is_some());
            if let Some(deployment) = &deployment_filter {
                query = query.bind(deployment.as_str());
            }
            for q in &saturated_queues {
                query = query.bind(q.as_str());
            }
            for d in &saturated_deps {
                query = query.bind(d.as_str());
            }
            let candidate_rows = query.fetch_all(&mut *tx).await.map_err(map_sqlx_err)?;

            if candidate_rows.is_empty() {
                break;
            }
            let fetched = candidate_rows.len();
            let mut claimed_in_page = 0usize;
            let mut skipped_in_page = 0i64;

            for candidate in candidate_rows {
                if claimed.len() >= limit as usize {
                    break;
                }
                let id_str: String = candidate.get("id");
                let qid: Option<String> = candidate.get("work_queue_id");
                let did: Option<String> = candidate.get("deployment_id");

                if let Some(ref q) = qid
                    && queue_remaining.get(q).is_some_and(|&slots| slots <= 0)
                {
                    skipped_in_page += 1;
                    continue;
                }
                if let Some(ref d) = did
                    && dep_remaining.get(d).is_some_and(|&slots| slots <= 0)
                {
                    skipped_in_page += 1;
                    continue;
                }

                let updated = sqlx::query(
                    r#"
                    UPDATE flow_runs
                    SET state_type = 'pending',
                        state_name = 'Pending',
                        state_message = 'claimed by worker pool',
                        worker_id = ?3,
                        worker_session_id = ?4,
                        version = version + 1,
                        updated_at = ?1
                    WHERE id = ?2 AND state_type = 'scheduled'
                    RETURNING
                        id, flow_id, deployment_id, work_pool_id, work_queue_id, worker_id, worker_session_id, orphan_requeue_count, skip_late_expiration, parent_task_run_id, root_flow_run_id,
                        name, state_type, state_name, state_message, state_data_ref, state_details_json, parameters_json,
                        idempotency_key, scheduled_start_time, start_time, end_time, version, created_at, updated_at
                    "#,
                )
                .bind(committed_us)
                .bind(&id_str)
                .bind(&resolved_worker_id)
                .bind(&resolved_session_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(map_sqlx_err)?;

                if let Some(row) = updated {
                    sqlx::query(
                        r#"
                        INSERT INTO state_transitions (id, run_kind, run_id, from_state, to_state, state_name, reason, details_json, occurred_at)
                        VALUES (?1, 'flow', ?2, 'scheduled', 'pending', 'Pending', 'claimed by worker pool', '{}', ?3)
                        "#,
                    )
                    .bind(encode_uuid(StateTransitionId::new().into_uuid()))
                    .bind(&id_str)
                    .bind(committed_us)
                    .execute(&mut *tx)
                    .await
                    .map_err(map_sqlx_err)?;

                    if let Some(slots) = qid.and_then(|id| queue_remaining.get_mut(&id)) {
                        *slots -= 1;
                    }
                    if let Some(slots) = did.and_then(|id| dep_remaining.get_mut(&id)) {
                        *slots -= 1;
                    }
                    claimed_in_page += 1;
                    claimed.push(row_to_flow_run(&row)?);
                }
            }

            if fetched < fetch_limit as usize || (claimed_in_page == 0 && skipped_in_page == 0) {
                break;
            }
            offset += skipped_in_page;
        }

        if let (Some(run), Some(request), Some(worker_id), Some(session_id)) =
            (claimed.first(), gpu, worker_id, session_id)
        {
            let raw: String =
                sqlx::query_scalar("SELECT base_job_template_json FROM work_pools WHERE id = ?1")
                    .bind(&pool_id_str)
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(map_sqlx_err)?;
            let template = decode_json(&raw, "work_pools.base_job_template_json")?;
            // Guard all legacy pollers and races with concurrent template edits.
            if rustflow_core::gpu::GpuRequest::from_template(&template)?.as_ref() != Some(&request)
            {
                tx.rollback().await.map_err(map_sqlx_err)?;
                return Ok(Vec::new());
            }
            let owner = crate::GpuOwner {
                run_id: run.id,
                worker_id,
                session_id,
                claim_version: run.version,
            };
            if !Self::reserve_gpus(&mut tx, owner, request, devices, now).await? {
                tx.rollback().await.map_err(map_sqlx_err)?;
                return Ok(Vec::new());
            }
        }
        tx.commit().await.map_err(map_sqlx_err)?;
        Ok(claimed)
    }

    async fn list_stale_pending_flow_runs(
        &self,
        updated_before: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<FlowRun>> {
        let limit = limit.clamp(1, 1_000);
        let rows = sqlx::query(
            r#"
            SELECT
                id, flow_id, deployment_id, work_pool_id, work_queue_id, worker_id, worker_session_id, orphan_requeue_count, skip_late_expiration, parent_task_run_id, root_flow_run_id,
                name, state_type, state_name, state_message, state_data_ref, state_details_json, parameters_json,
                idempotency_key, scheduled_start_time, start_time, end_time, version, created_at, updated_at
            FROM flow_runs
            WHERE state_type = 'pending' AND updated_at <= ?1
            ORDER BY updated_at ASC, id ASC
            LIMIT ?2
            "#,
        )
        .bind(encode_ts(updated_before))
        .bind(i64::from(limit))
        .fetch_all(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_flow_run).collect()
    }

    async fn list_active_runs_with_stale_worker(&self, limit: u32) -> Result<Vec<FlowRun>> {
        let limit = limit.clamp(1, 1_000);
        let rows = sqlx::query(
            r#"
            SELECT
                fr.id, fr.flow_id, fr.deployment_id, fr.work_pool_id, fr.work_queue_id, fr.worker_id, fr.worker_session_id,
                fr.orphan_requeue_count, fr.skip_late_expiration,
                fr.parent_task_run_id, fr.root_flow_run_id, fr.name, fr.state_type, fr.state_name,
                fr.state_message, fr.state_data_ref, fr.state_details_json, fr.parameters_json,
                fr.idempotency_key, fr.scheduled_start_time, fr.start_time, fr.end_time, fr.version,
                fr.created_at, fr.updated_at
            FROM flow_runs fr
            INNER JOIN workers w ON w.id = fr.worker_id
            WHERE fr.state_type IN ('pending', 'running', 'cancelling')
              AND (
                w.status = 'offline'
                OR (fr.worker_session_id IS NOT NULL AND w.session_id IS NOT NULL AND fr.worker_session_id != w.session_id)
                OR (fr.worker_session_id IS NULL AND w.session_id IS NOT NULL)
              )
            ORDER BY fr.updated_at ASC, fr.id ASC
            LIMIT ?1
            "#,
        )
        .bind(i64::from(limit))
        .fetch_all(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_flow_run).collect()
    }

    async fn list_overdue_scheduled_runs(
        &self,
        before: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<FlowRun>> {
        let limit = limit.clamp(1, 1_000);
        let rows = sqlx::query(
            r#"
            SELECT
                id, flow_id, deployment_id, work_pool_id, work_queue_id, worker_id, worker_session_id, orphan_requeue_count, skip_late_expiration, parent_task_run_id, root_flow_run_id,
                name, state_type, state_name, state_message, state_data_ref, state_details_json, parameters_json,
                idempotency_key, scheduled_start_time, start_time, end_time, version, created_at, updated_at
            FROM flow_runs
            WHERE state_type = 'scheduled'
              AND skip_late_expiration = 0
              AND scheduled_start_time IS NOT NULL
              AND scheduled_start_time < ?1
            ORDER BY scheduled_start_time ASC, id ASC
            LIMIT ?2
            "#,
        )
        .bind(encode_ts(before))
        .bind(i64::from(limit))
        .fetch_all(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_flow_run).collect()
    }

    async fn list_expirable_scheduled_runs(
        &self,
        now: DateTime<Utc>,
        default_expiration_secs: Option<i64>,
        limit: u32,
    ) -> Result<Vec<FlowRun>> {
        let limit = limit.clamp(1, 1_000);
        let default_exp =
            default_expiration_secs.map(|s| s.clamp(0, rustflow_core::MAX_SCHEDULE_WINDOW_SECS));
        let rows = sqlx::query(
            r#"
            SELECT
                fr.id, fr.flow_id, fr.deployment_id, fr.work_pool_id, fr.work_queue_id, fr.worker_id, fr.worker_session_id,
                fr.orphan_requeue_count, fr.skip_late_expiration,
                fr.parent_task_run_id, fr.root_flow_run_id, fr.name, fr.state_type, fr.state_name,
                fr.state_message, fr.state_data_ref, fr.state_details_json, fr.parameters_json,
                fr.idempotency_key, fr.scheduled_start_time, fr.start_time, fr.end_time, fr.version,
                fr.created_at, fr.updated_at
            FROM flow_runs fr
            LEFT JOIN deployments d ON d.id = fr.deployment_id
            WHERE fr.state_type = 'scheduled'
              AND fr.skip_late_expiration = 0
              AND fr.scheduled_start_time IS NOT NULL
              AND COALESCE(d.late_run_expiration_secs, ?2) > 0
              AND fr.scheduled_start_time <= (?1 - MIN(COALESCE(d.late_run_expiration_secs, ?2), ?3) * 1000000)
            ORDER BY fr.scheduled_start_time ASC, fr.id ASC
            LIMIT ?4
            "#,
        )
        .bind(encode_ts(now))
        .bind(default_exp)
        .bind(rustflow_core::MAX_SCHEDULE_WINDOW_SECS)
        .bind(i64::from(limit))
        .fetch_all(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_flow_run).collect()
    }

    async fn requeue_orphan_flow_run(
        &self,
        flow_run_id: FlowRunId,
        expected_version: i64,
        scheduled_start_time: Option<DateTime<Utc>>,
        reason: String,
        details: serde_json::Value,
    ) -> Result<FlowRun> {
        let mut tx = self.write_pool().begin().await.map_err(map_sqlx_err)?;
        let id_str = encode_uuid(flow_run_id.into_uuid());

        let current = sqlx::query("SELECT state_type, version FROM flow_runs WHERE id = ?1")
            .bind(&id_str)
            .fetch_optional(&mut *tx)
            .await
            .map_err(map_sqlx_err)?;
        let Some(current) = current else {
            return Err(RustflowError::NotFound {
                entity: "flow_run",
                id: flow_run_id.to_string(),
            });
        };
        let actual_version: i64 = current.get("version");
        if actual_version != expected_version {
            return Err(RustflowError::VersionMismatch {
                entity: "flow_run",
                id: flow_run_id.to_string(),
                expected: expected_version,
                actual: actual_version,
            });
        }
        let from_state_raw: String = current.get("state_type");
        let now = encode_ts(now_utc());
        let details_json = encode_json(&details)?;
        let sched_ts = scheduled_start_time.map(encode_ts);

        let updated = sqlx::query(
            r#"
            UPDATE flow_runs
            SET state_type = 'scheduled',
                state_name = 'Scheduled',
                state_message = ?1,
                state_details_json = ?2,
                scheduled_start_time = COALESCE(?3, scheduled_start_time),
                start_time = NULL,
                worker_id = NULL,
                worker_session_id = NULL,
                orphan_requeue_count = orphan_requeue_count + 1,
                version = version + 1,
                updated_at = ?4
            WHERE id = ?5 AND version = ?6
            RETURNING
                id, flow_id, deployment_id, work_pool_id, work_queue_id, worker_id, worker_session_id, orphan_requeue_count, skip_late_expiration, parent_task_run_id, root_flow_run_id,
                name, state_type, state_name, state_message, state_data_ref, state_details_json, parameters_json,
                idempotency_key, scheduled_start_time, start_time, end_time, version, created_at, updated_at
            "#,
        )
        .bind(&reason)
        .bind(&details_json)
        .bind(sched_ts)
        .bind(now)
        .bind(&id_str)
        .bind(expected_version)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        let Some(updated) = updated else {
            return Err(RustflowError::VersionMismatch {
                entity: "flow_run",
                id: flow_run_id.to_string(),
                expected: expected_version,
                actual: actual_version,
            });
        };

        sqlx::query(
            r#"
            INSERT INTO state_transitions (id, run_kind, run_id, from_state, to_state, state_name, reason, details_json, occurred_at)
            VALUES (?1, 'flow', ?2, ?3, 'scheduled', 'Scheduled', ?4, ?5, ?6)
            "#,
        )
        .bind(encode_uuid(StateTransitionId::new().into_uuid()))
        .bind(&id_str)
        .bind(from_state_raw)
        .bind(&reason)
        .bind(&details_json)
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        tx.commit().await.map_err(map_sqlx_err)?;
        row_to_flow_run(&updated)
    }

    async fn count_active_runs_for_worker(&self, worker_id: WorkerId) -> Result<u32> {
        let count: i64 = sqlx::query_scalar(COUNT_ACTIVE_FOR_WORKER)
            .bind(encode_uuid(worker_id.into_uuid()))
            .fetch_one(self.read_pool())
            .await
            .map_err(map_sqlx_err)?;
        Ok(u32::try_from(Ord::max(count, 0)).unwrap_or(u32::MAX))
    }

    async fn list_existing_idempotency_keys(
        &self,
        keys: &[String],
    ) -> Result<std::collections::HashSet<String>> {
        let mut found = std::collections::HashSet::new();
        if keys.is_empty() {
            return Ok(found);
        }
        for chunk in keys.chunks(400) {
            let mut stmt = Query::select();
            stmt.column(FlowRunsCol::IdempotencyKey)
                .from(FlowRunsCol::Table)
                .and_where(Expr::col(FlowRunsCol::IdempotencyKey).is_in(chunk.iter().cloned()));
            let (sql, values) = stmt.build_sqlx(SqliteQueryBuilder);
            let rows = sqlx::query_with(AssertSqlSafe(sql), values)
                .fetch_all(self.read_pool())
                .await
                .map_err(map_sqlx_err)?;
            for row in rows {
                if let Some(k) = row.get::<Option<String>, _>("idempotency_key") {
                    found.insert(k);
                }
            }
        }
        Ok(found)
    }
}
