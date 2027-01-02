use std::collections::HashMap;
use std::str::FromStr;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustflow_core::{
    ApplyFlowRunState, CreateFlowRun, DeploymentId, FlowId, FlowRun, FlowRunFilter, FlowRunId,
    Pagination, Result, RunKind, RunState, RustflowError, StateTransition, StateTransitionId,
    StateType, TaskRunId, WorkPoolId, WorkQueueId, WorkerId, now_utc, truncate_micros,
};
use sea_query::{Expr, ExprTrait, Order, PostgresQueryBuilder, Query};
use sea_query_sqlx::SqlxBinder;
use sqlx::postgres::PgRow;
use sqlx::{AssertSqlSafe, Row};
use uuid::Uuid;

use super::{PostgresStorage, map_pg_err};
use crate::query::FlowRunsCol;
use crate::traits::{FlowRunCreation, FlowRunRepo, WorkClaim};
use crate::{ScheduledTrigger, SupersededRun};

const COUNT_ACTIVE_FOR_WORKER: &str = "SELECT COUNT(*) FROM flow_runs WHERE worker_id = $1 AND state_type IN ('pending', 'running', 'cancelling')";

const QUEUE_LOCK_DOMAIN: u64 = 0x5155_4555_0000_0001;
const DEPLOYMENT_LOCK_DOMAIN: u64 = 0x4445_504c_0000_0002;
fn advisory_lock_key(domain_tag: u64, id: Uuid) -> i64 {
    let v = id.as_u128();
    let lo = v as u64;
    let hi = (v >> 64) as u64;
    (domain_tag ^ lo ^ hi.rotate_left(17)) as i64
}

// Claims can wait for an advisory lock while the configured limits change.
// Never loosen an observed cap within a claim. Newly capped resources need
// a non-blocking lock and a fresh count before they can admit work.
async fn has_capacity(
    conn: &mut sqlx::PgConnection,
    domain: u64,
    id: Uuid,
    current_cap: Option<i64>,
    limits: &mut HashMap<Uuid, i64>,
    active: &mut HashMap<Uuid, i64>,
) -> Result<bool> {
    if let Some(cap) = current_cap {
        match limits.entry(id) {
            std::collections::hash_map::Entry::Occupied(mut entry) => {
                *entry.get_mut() = Ord::min(*entry.get(), cap);
            }
            std::collections::hash_map::Entry::Vacant(entry) => {
                let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
                    .bind(advisory_lock_key(domain, id))
                    .fetch_one(&mut *conn)
                    .await
                    .map_err(map_pg_err)?;
                if !locked {
                    // Exclude the whole resource on subsequent pages. SKIP LOCKED
                    // does not skip rows held by this same transaction.
                    entry.insert(0);
                    return Ok(false);
                }
                let count = if domain == QUEUE_LOCK_DOMAIN {
                    "SELECT COUNT(*) FROM flow_runs WHERE work_queue_id = $1 AND state_type IN ('pending', 'running', 'cancelling')"
                } else {
                    "SELECT COUNT(*) FROM flow_runs WHERE deployment_id = $1 AND state_type IN ('pending', 'running', 'cancelling')"
                };
                let used = sqlx::query_scalar(count)
                    .bind(id)
                    .fetch_one(conn)
                    .await
                    .map_err(map_pg_err)?;
                active.insert(id, used);
                entry.insert(cap);
            }
        }
    }
    Ok(limits
        .get(&id)
        .is_none_or(|cap| active.get(&id).unwrap_or(&0) < cap))
}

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
        work_queue_id: row
            .get::<Option<Uuid>, _>("work_queue_id")
            .map(WorkQueueId::from_uuid),
        worker_id: row
            .get::<Option<Uuid>, _>("worker_id")
            .map(WorkerId::from_uuid),
        worker_session_id: row.get::<Option<Uuid>, _>("worker_session_id"),
        orphan_requeue_count: u32::try_from(Ord::max(row.get::<i32, _>("orphan_requeue_count"), 0))
            .unwrap_or(u32::MAX),
        skip_late_expiration: row.get("skip_late_expiration"),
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
        let mut tx = self.pool().begin().await.map_err(map_pg_err)?;

        let now = now_utc();
        let id = FlowRunId::new().into_uuid();
        let scheduled_start_time = cmd.initial_state.scheduled_time.map(truncate_micros);
        let start_time = (cmd.initial_state.state_type == StateType::Running).then_some(now);
        let end_time = cmd.initial_state.state_type.is_terminal().then_some(now);

        let inserted = sqlx::query(
            r#"
            INSERT INTO flow_runs (
                id, flow_id, deployment_id, work_pool_id, work_queue_id, parent_task_run_id, root_flow_run_id,
                name, state_type, state_name, state_message, state_data_ref, state_details, parameters,
                idempotency_key, scheduled_start_time, start_time, end_time, skip_late_expiration, version, created_at, updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $20, 1, $19, $19)
            ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
            RETURNING
                id, flow_id, deployment_id, work_pool_id, work_queue_id, worker_id, worker_session_id, orphan_requeue_count, skip_late_expiration, parent_task_run_id, root_flow_run_id,
                name, state_type, state_name, state_message, state_data_ref, state_details, parameters,
                idempotency_key, scheduled_start_time, start_time, end_time, version, created_at, updated_at
            "#,
        )
        .bind(id)
        .bind(cmd.flow_id.into_uuid())
        .bind(cmd.deployment_id.map(|v| v.into_uuid()))
        .bind(cmd.work_pool_id.map(|v| v.into_uuid()))
        .bind(cmd.work_queue_id.map(|v| v.into_uuid()))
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
        .bind(cmd.skip_late_expiration)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_pg_err)?;
        let created = inserted.is_some();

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
                        id, flow_id, deployment_id, work_pool_id, work_queue_id, worker_id, worker_session_id, orphan_requeue_count, skip_late_expiration, parent_task_run_id, root_flow_run_id,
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

        let run = row_to_flow_run(&row)?;
        if created && let Some(backfill) = backfill {
            let event = crate::delivery::flow_event(
                &run,
                None,
                crate::TransitionOrigin::Creation { backfill },
            );
            super::events::insert_event(&mut tx, &event).await?;
        }
        tx.commit().await.map_err(map_pg_err)?;
        Ok(if created {
            FlowRunCreation::Created(run)
        } else {
            FlowRunCreation::Existing(run)
        })
    }

    async fn get_flow_run(&self, id: FlowRunId) -> Result<FlowRun> {
        let row = sqlx::query(
            r#"
            SELECT
                id, flow_id, deployment_id, work_pool_id, work_queue_id, worker_id, worker_session_id, orphan_requeue_count, skip_late_expiration, parent_task_run_id, root_flow_run_id,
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

    async fn get_flow_run_by_idempotency_key(&self, key: &str) -> Result<Option<FlowRun>> {
        let row = sqlx::query(
            r#"
            SELECT
                id, flow_id, deployment_id, work_pool_id, work_queue_id, worker_id, worker_session_id, orphan_requeue_count, skip_late_expiration, parent_task_run_id, root_flow_run_id,
                name, state_type, state_name, state_message, state_data_ref, state_details, parameters,
                idempotency_key, scheduled_start_time, start_time, end_time, version, created_at, updated_at
            FROM flow_runs
            WHERE idempotency_key = $1
            "#,
        )
        .bind(key)
        .fetch_optional(self.pool())
        .await
        .map_err(map_pg_err)?;

        row.as_ref().map(row_to_flow_run).transpose()
    }

    async fn finished_page(
        &self,
        before: DateTime<Utc>,
        after: Option<(DateTime<Utc>, FlowRunId)>,
    ) -> Result<Vec<FlowRun>> {
        let rows = sqlx::query(
            "SELECT * FROM flow_runs
             WHERE end_time IS NOT NULL AND end_time < $1
               AND state_type IN ('completed','failed','cancelled','crashed')
               AND ($2::timestamptz IS NULL OR (end_time,id) > ($2,$3::uuid))
             ORDER BY end_time,id LIMIT 256",
        )
        .bind(truncate_micros(before))
        .bind(after.map(|(t, _)| truncate_micros(t)))
        .bind(after.map(|(_, id)| id.into_uuid()))
        .fetch_all(self.pool())
        .await
        .map_err(map_pg_err)?;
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
                let earliest: Option<DateTime<Utc>> = sqlx::query_scalar(
                    "SELECT MIN(created_at) FROM flow_runs WHERE created_at < $1",
                )
                .bind(truncate_micros(before))
                .fetch_one(self.pool())
                .await
                .map_err(map_pg_err)?;
                earliest.unwrap_or(before - chrono::Duration::minutes(1))
            }
        };
        let activity = crate::RunActivity::new(from, before)?;
        let rows = sqlx::query_as(
            "SELECT (EXTRACT(EPOCH FROM (created_at - $1::timestamptz)) * 1000000)::bigint / $3::bigint, state_type, COUNT(*)
             FROM flow_runs WHERE created_at >= $1 AND created_at < $2 GROUP BY 1, 2",
        ).bind(truncate_micros(from)).bind(truncate_micros(before)).bind(activity.bucket_us)
            .fetch_all(self.pool()).await.map_err(map_pg_err)?;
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
        if let Some(deployment_id) = filter.deployment_id {
            stmt.and_where(Expr::col(FlowRunsCol::DeploymentId).eq(deployment_id.into_uuid()));
        }
        if let Some(work_pool_id) = filter.work_pool_id {
            stmt.and_where(Expr::col(FlowRunsCol::WorkPoolId).eq(work_pool_id.into_uuid()));
        }
        if let Some(work_queue_id) = filter.work_queue_id {
            stmt.and_where(Expr::col(FlowRunsCol::WorkQueueId).eq(work_queue_id.into_uuid()));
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
        if let Some(term) = scope
            .search
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            // Bound literal substrings keep underscores and percent signs searchable.
            stmt.and_where(Expr::cust_with_values(
                "(strpos(lower(name), lower($1)) > 0
                  OR strpos(id::text, lower($2)) > 0
                  OR strpos(lower(parameters->>'execution_id'), lower($3)) > 0
                  OR flow_id IN (SELECT id FROM flows WHERE strpos(lower(namespace || '/' || name), lower($4)) > 0)
                  OR deployment_id IN (SELECT id FROM deployments WHERE strpos(lower(name), lower($5)) > 0))",
                [term; 5],
            ));
        }
        if let Some(from) = scope.created_from {
            stmt.and_where(Expr::col(FlowRunsCol::CreatedAt).gte(truncate_micros(from)));
        }
        if let Some(before) = scope.created_before {
            stmt.and_where(Expr::col(FlowRunsCol::CreatedAt).lt(truncate_micros(before)));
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
        self.transition_with_origin(cmd, crate::TransitionOrigin::Standard)
            .await
    }

    async fn transition_with_origin(
        &self,
        cmd: ApplyFlowRunState,
        origin: crate::TransitionOrigin,
    ) -> Result<FlowRun> {
        let mut tx = self.pool().begin().await.map_err(map_pg_err)?;
        let id = cmd.flow_run_id.into_uuid();

        let current = sqlx::query(
            "SELECT state_type, version, start_time, end_time, worker_id, worker_session_id FROM flow_runs WHERE id = $1 FOR UPDATE",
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
        let existing_worker_id: Option<Uuid> = current.get("worker_id");
        let existing_worker_session_id: Option<Uuid> = current.get("worker_session_id");

        let now = now_utc();
        let scheduled_start_time = cmd.state.scheduled_time.map(truncate_micros);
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
            SET state_type = $1,
                state_name = $2,
                state_message = $3,
                state_data_ref = COALESCE($4, state_data_ref),
                state_details = $5,
                scheduled_start_time = COALESCE($6, scheduled_start_time),
                start_time = $7,
                end_time = $8,
                worker_id = $9,
                worker_session_id = $10,
                version = version + 1,
                updated_at = $11
            WHERE id = $12 AND version = $13
            RETURNING
                id, flow_id, deployment_id, work_pool_id, work_queue_id, worker_id, worker_session_id, orphan_requeue_count, skip_late_expiration, parent_task_run_id, root_flow_run_id,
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
        .bind(worker_id)
        .bind(worker_session_id)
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

        let run = row_to_flow_run(&updated)?;
        let event = crate::delivery::flow_event(&run, cmd.reason.as_deref(), origin);
        super::events::insert_event(&mut tx, &event).await?;
        tx.commit().await.map_err(map_pg_err)?;
        Ok(run)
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

    async fn list_active_runs_by_deployment(
        &self,
        deployment_id: DeploymentId,
    ) -> Result<Vec<FlowRun>> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, flow_id, deployment_id, work_pool_id, work_queue_id, worker_id, worker_session_id, orphan_requeue_count, skip_late_expiration, parent_task_run_id, root_flow_run_id,
                name, state_type, state_name, state_message, state_data_ref, state_details, parameters,
                idempotency_key, scheduled_start_time, start_time, end_time, version, created_at, updated_at
            FROM flow_runs
            WHERE deployment_id = $1 AND state_type IN ('pending', 'running', 'cancelling')
            ORDER BY created_at ASC, id ASC
            "#,
        )
        .bind(deployment_id.into_uuid())
        .fetch_all(self.pool())
        .await
        .map_err(map_pg_err)?;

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
             WHERE deployment_id = $1 AND state_type IN ('pending', 'running')
             LIMIT 1 OFFSET $2)",
        )
        .bind(deployment_id.into_uuid())
        .bind(limit - 1)
        .fetch_one(self.pool())
        .await
        .map_err(map_pg_err)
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
            WHERE deployment_id = $1 AND state_type IN ('pending', 'running')
              AND ($3::timestamptz IS NULL
                   OR COALESCE(scheduled_start_time, created_at) < $3
                   OR (COALESCE(scheduled_start_time, created_at) = $3
                       AND ($4::timestamptz IS NULL OR created_at <= $4)))
            ORDER BY created_at ASC, id ASC
            LIMIT (SELECT GREATEST(COUNT(*) - $2::bigint + 1, 0)
                   FROM flow_runs
                   WHERE deployment_id = $1 AND state_type IN ('pending', 'running'))
            "#,
        )
        .bind(deployment_id.into_uuid())
        .bind(Ord::max(limit, 1))
        .bind(scheduled.map(|s| truncate_micros(s.scheduled_at)))
        .bind(scheduled.and_then(|s| s.created_at).map(truncate_micros))
        .fetch_all(self.pool())
        .await
        .map_err(map_pg_err)?;
        Ok(rows
            .into_iter()
            .map(|row| SupersededRun {
                id: FlowRunId::from_uuid(row.get("id")),
                version: row.get("version"),
            })
            .collect())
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
                name, state_type, state_name, state_message, state_data_ref, state_details, parameters,
                idempotency_key, scheduled_start_time, start_time, end_time, version, created_at, updated_at
            FROM flow_runs
            WHERE deployment_id = $1
              AND state_type = 'scheduled'
              AND (scheduled_start_time IS NULL OR scheduled_start_time <= $2)
            ORDER BY COALESCE(scheduled_start_time, created_at) ASC, id ASC
            LIMIT $3
            "#,
        )
        .bind(deployment_id.into_uuid())
        .bind(truncate_micros(cutoff))
        .bind(i64::from(limit))
        .fetch_all(self.pool())
        .await
        .map_err(map_pg_err)?;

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
        let deployment_filter = deployment_id.map(|id| id.into_uuid());
        const MAX_CLAIM_LIMIT: u32 = 1_000;
        let mut limit = Ord::min(limit, MAX_CLAIM_LIMIT);
        if limit == 0 {
            return Ok(Vec::new());
        }

        let mut tx = self.pool().begin().await.map_err(map_pg_err)?;
        let pool_uuid = work_pool_id.into_uuid();
        let cutoff_ts = truncate_micros(now);
        let retry_before = cutoff_ts
            .checked_sub_signed(RunState::DEPLOYMENT_RETRY_DELAY)
            .unwrap_or(DateTime::<Utc>::MIN_UTC);
        let committed_ts = now_utc();

        let (resolved_worker_id, resolved_session_id) = if let Some(wid) = worker_id {
            let wid_uuid = wid.into_uuid();
            let row = sqlx::query(
                "SELECT work_pool_id, status, session_id, metadata FROM workers WHERE id = $1 FOR NO KEY UPDATE",
            )
            .bind(wid_uuid)
            .fetch_optional(&mut *tx)
            .await
            .map_err(map_pg_err)?;
            match row {
                Some(r) => {
                    if r.get::<Uuid, _>("work_pool_id") != pool_uuid {
                        return Err(RustflowError::InvalidInput(
                            "worker is not registered in the requested work pool".to_string(),
                        ));
                    }
                    let status: String = r.get("status");
                    let db_session: Option<Uuid> = r.get("session_id");
                    if let Some(expected_sid) = session_id
                        && db_session != Some(expected_sid)
                    {
                        return Err(RustflowError::Conflict(
                            "worker session superseded".to_string(),
                        ));
                    }
                    if let Some(request) = &gpu {
                        let metadata: serde_json::Value = r.get("metadata");
                        devices = crate::gpu::available(&metadata, now)?;
                        if devices.len() < request.count as usize {
                            return Ok(Vec::new());
                        }
                    }
                    if status != "online" {
                        tx.commit().await.map_err(map_pg_err)?;
                        return Ok(Vec::new());
                    }
                    (Some(wid_uuid), db_session)
                }
                None => {
                    tx.commit().await.map_err(map_pg_err)?;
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

        // Take a fresh READ COMMITTED snapshot *after* obtaining the worker lock.
        if let (Some(wid), Some(cap)) = (&resolved_worker_id, max_active) {
            let active: i64 = sqlx::query_scalar(COUNT_ACTIVE_FOR_WORKER)
                .bind(wid)
                .fetch_one(&mut *tx)
                .await
                .map_err(map_pg_err)?;
            let remaining = cap.saturating_sub(u32::try_from(active).unwrap_or(u32::MAX));
            limit = Ord::min(limit, remaining);
            if limit == 0 {
                tx.commit().await.map_err(map_pg_err)?;
                return Ok(Vec::new());
            }
        }

        // Acquire deterministic transaction-scoped advisory locks ONLY for capped queues and
        // deployments so uncapped rows stay lock-free (full SKIP LOCKED parallelism) and claim
        // never takes row-level FOR UPDATE locks on work_queues/deployments after locking flow_runs
        // (preventing worker-vs-worker and claim-vs-delete AB-BA deadlocks).
        let resources = sqlx::query(
            r#"
            SELECT TRUE AS is_queue,id,concurrency_limit FROM work_queues
            WHERE work_pool_id = $1 AND concurrency_limit IS NOT NULL
            UNION ALL
            SELECT FALSE,id,concurrency_limit
            FROM deployments
            WHERE concurrency_limit IS NOT NULL
              AND ($2::uuid IS NULL OR id = $2)
              AND (
                work_pool_id = $1
                OR id IN (
                    SELECT DISTINCT deployment_id
                    FROM flow_runs
                    WHERE work_pool_id = $1
                      AND state_type = 'scheduled'
                      AND deployment_id IS NOT NULL
                )
              )
            "#,
        )
        .bind(pool_uuid)
        .bind(deployment_filter)
        .fetch_all(&mut *tx)
        .await
        .map_err(map_pg_err)?;

        let mut lock_keys = Vec::with_capacity(resources.len());
        let mut queue_limits = HashMap::new();
        let mut dep_limits = HashMap::new();
        for row in resources {
            let id: Uuid = row.get("id");
            let (limits, domain) = if row.get::<bool, _>("is_queue") {
                (&mut queue_limits, QUEUE_LOCK_DOMAIN)
            } else {
                (&mut dep_limits, DEPLOYMENT_LOCK_DOMAIN)
            };
            limits.insert(id, row.get::<i64, _>("concurrency_limit"));
            lock_keys.push(advisory_lock_key(domain, id));
        }

        if !lock_keys.is_empty() {
            // Keep one global acquisition order without a round trip per cap.
            // Counts below still run in a new snapshot after the locks are held.
            sqlx::query(
                "SELECT pg_advisory_xact_lock(lock_key)
                 FROM (SELECT DISTINCT lock_key FROM unnest($1::bigint[]) AS caps(lock_key)
                       ORDER BY lock_key) AS ordered_caps",
            )
            .bind(&lock_keys)
            .execute(&mut *tx)
            .await
            .map_err(map_pg_err)?;
        }

        // Counts must come from a fresh snapshot *after* the advisory locks.
        let mut queue_active = HashMap::new();
        let mut dep_active = HashMap::new();
        if !lock_keys.is_empty() {
            let rows = sqlx::query(
                "SELECT TRUE AS is_queue,work_queue_id AS id,COUNT(*) AS active FROM flow_runs
                 WHERE work_queue_id=ANY($1) AND state_type IN ('pending','running','cancelling')
                 GROUP BY work_queue_id
                 UNION ALL
                 SELECT FALSE,deployment_id,COUNT(*) FROM flow_runs
                 WHERE deployment_id=ANY($2) AND state_type IN ('pending','running','cancelling')
                 GROUP BY deployment_id",
            )
            .bind(queue_limits.keys().copied().collect::<Vec<_>>())
            .bind(dep_limits.keys().copied().collect::<Vec<_>>())
            .fetch_all(&mut *tx)
            .await
            .map_err(map_pg_err)?;
            for row in rows {
                let active = if row.get::<bool, _>("is_queue") {
                    &mut queue_active
                } else {
                    &mut dep_active
                };
                active.insert(row.get::<Uuid, _>("id"), row.get::<i64, _>("active"));
            }
        }

        let page_size = if queue_limits.is_empty() && dep_limits.is_empty() {
            i64::from(limit)
        } else {
            (i64::from(limit) * 4).clamp(16, 256)
        };
        let mut claimed = Vec::with_capacity(limit as usize);

        while claimed.len() < limit as usize {
            let saturated_queues: Vec<Uuid> = queue_limits
                .iter()
                .filter(|(q, cap)| *queue_active.get(*q).unwrap_or(&0) >= **cap)
                .map(|(q, _)| *q)
                .collect();
            let saturated_deps: Vec<Uuid> = dep_limits
                .iter()
                .filter(|(d, cap)| *dep_active.get(*d).unwrap_or(&0) >= **cap)
                .map(|(d, _)| *d)
                .collect();
            let remaining = (limit as usize - claimed.len()) as i64;
            let fetch_limit = if queue_limits.is_empty() && dep_limits.is_empty() {
                remaining
            } else {
                page_size
            };

            let candidate_rows = sqlx::query(
                r#"
                SELECT fr.id, fr.work_queue_id, fr.deployment_id,
                       q.concurrency_limit AS queue_cap, d.concurrency_limit AS deployment_cap
                FROM flow_runs fr
                LEFT JOIN work_queues q ON q.id = fr.work_queue_id
                LEFT JOIN deployments d ON d.id = fr.deployment_id
                WHERE fr.work_pool_id = $1
                  AND EXISTS (SELECT 1 FROM work_pools WHERE id = $1 AND NOT paused AND (base_job_template ? 'gpu') = $9)
                  AND fr.state_type = 'scheduled'
                  AND (fr.scheduled_start_time IS NULL OR fr.scheduled_start_time <= $2)
                  AND (q.id IS NULL OR q.paused = FALSE)
                  AND (fr.work_queue_id IS NULL OR NOT (fr.work_queue_id = ANY($4)))
                  AND (fr.deployment_id IS NULL OR NOT (fr.deployment_id = ANY($5)))
                  AND ($6::uuid IS NULL OR fr.deployment_id = $6)
                  AND (fr.state_name <> $7 OR fr.updated_at <= $8)
                ORDER BY COALESCE(q.priority, 1000) ASC, COALESCE(fr.scheduled_start_time, fr.created_at) ASC, fr.id ASC
                LIMIT $3
                FOR UPDATE OF fr SKIP LOCKED
                "#,
            )
            .bind(pool_uuid)
            .bind(cutoff_ts)
            .bind(fetch_limit)
            .bind(&saturated_queues)
            .bind(&saturated_deps)
            .bind(deployment_filter)
            .bind(RunState::AWAITING_DEPLOYMENT)
            .bind(retry_before)
            .bind(gpu.is_some())
            .fetch_all(&mut *tx)
            .await
            .map_err(map_pg_err)?;

            if candidate_rows.is_empty() {
                break;
            }
            let fetched = candidate_rows.len();
            let mut selected = Vec::with_capacity(fetched);
            let mut skipped_in_page = 0usize;

            for candidate in candidate_rows {
                if claimed.len() + selected.len() >= limit as usize {
                    break;
                }
                let id: Uuid = candidate.get("id");
                let qid: Option<Uuid> = candidate.get("work_queue_id");
                let did: Option<Uuid> = candidate.get("deployment_id");

                if let Some(q) = qid
                    && !has_capacity(
                        &mut tx,
                        QUEUE_LOCK_DOMAIN,
                        q,
                        candidate.get("queue_cap"),
                        &mut queue_limits,
                        &mut queue_active,
                    )
                    .await?
                {
                    skipped_in_page += 1;
                    continue;
                }
                if let Some(d) = did
                    && !has_capacity(
                        &mut tx,
                        DEPLOYMENT_LOCK_DOMAIN,
                        d,
                        candidate.get("deployment_cap"),
                        &mut dep_limits,
                        &mut dep_active,
                    )
                    .await?
                {
                    skipped_in_page += 1;
                    continue;
                }

                // Capacity reservations are visible to subsequent candidates
                // in this same locked page before we issue the bulk update.
                selected.push(id);
                if let Some(q) = qid {
                    *queue_active.entry(q).or_insert(0) += 1;
                }
                if let Some(d) = did {
                    *dep_active.entry(d).or_insert(0) += 1;
                }
            }
            let claimed_in_page = selected.len();
            if claimed_in_page > 0 {
                let transitions = selected
                    .iter()
                    .map(|_| StateTransitionId::new().into_uuid())
                    .collect::<Vec<_>>();
                let updated=sqlx::query(
                    r#"
                    WITH chosen AS (
                        SELECT * FROM unnest($1::uuid[],$2::uuid[]) WITH ORDINALITY
                        AS input(run_id,transition_id,pos)
                    ), moved AS (
                        UPDATE flow_runs f
                        SET state_type='pending',state_name='Pending',
                            state_message='claimed by worker pool',
                            worker_id=$3,worker_session_id=$4,
                            version=version+1,updated_at=$5
                        FROM chosen c
                        WHERE f.id=c.run_id AND f.state_type='scheduled'
                        RETURNING f.*,c.transition_id,c.pos
                    ), audited AS (
                        INSERT INTO state_transitions
                            (id,run_kind,run_id,from_state,to_state,state_name,reason,details,occurred_at)
                        SELECT transition_id,'flow',id,'scheduled','pending','Pending',
                               'claimed by worker pool','{}'::jsonb,$5
                        FROM moved RETURNING run_id
                    )
                    SELECT moved.* FROM moved JOIN audited ON moved.id=audited.run_id
                    ORDER BY moved.pos
                    "#,
                )
                .bind(&selected).bind(transitions)
                .bind(resolved_worker_id).bind(resolved_session_id).bind(committed_ts)
                .fetch_all(&mut *tx).await.map_err(map_pg_err)?;
                if updated.len() != claimed_in_page {
                    return Err(RustflowError::Conflict(
                        "locked claim page changed before audit".into(),
                    ));
                }
                for row in &updated {
                    claimed.push(row_to_flow_run(row)?);
                }
            }

            if fetched < fetch_limit as usize || (claimed_in_page == 0 && skipped_in_page == 0) {
                break;
            }
        }

        if let (Some(run), Some(request), Some(worker_id), Some(session_id)) =
            (claimed.first(), gpu, worker_id, session_id)
        {
            let raw: serde_json::Value = sqlx::query_scalar(
                "SELECT base_job_template FROM work_pools WHERE id = $1 FOR SHARE",
            )
            .bind(pool_uuid)
            .fetch_one(&mut *tx)
            .await
            .map_err(map_pg_err)?;
            let template = raw;
            // Guard all legacy pollers and races with concurrent template edits.
            if rustflow_core::gpu::GpuRequest::from_template(&template)?.as_ref() != Some(&request)
            {
                tx.rollback().await.map_err(map_pg_err)?;
                return Ok(Vec::new());
            }
            let owner = crate::GpuOwner {
                run_id: run.id,
                worker_id,
                session_id,
                claim_version: run.version,
            };
            if !Self::reserve_gpus(&mut tx, owner, request, devices, now).await? {
                tx.rollback().await.map_err(map_pg_err)?;
                return Ok(Vec::new());
            }
        }
        tx.commit().await.map_err(map_pg_err)?;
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
                name, state_type, state_name, state_message, state_data_ref, state_details, parameters,
                idempotency_key, scheduled_start_time, start_time, end_time, version, created_at, updated_at
            FROM flow_runs
            WHERE state_type = 'pending' AND updated_at <= $1
            ORDER BY updated_at ASC, id ASC
            LIMIT $2
            "#,
        )
        .bind(truncate_micros(updated_before))
        .bind(i64::from(limit))
        .fetch_all(self.pool())
        .await
        .map_err(map_pg_err)?;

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
                fr.state_message, fr.state_data_ref, fr.state_details, fr.parameters,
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
            LIMIT $1
            "#,
        )
        .bind(i64::from(limit))
        .fetch_all(self.pool())
        .await
        .map_err(map_pg_err)?;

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
                name, state_type, state_name, state_message, state_data_ref, state_details, parameters,
                idempotency_key, scheduled_start_time, start_time, end_time, version, created_at, updated_at
            FROM flow_runs
            WHERE state_type = 'scheduled'
              AND skip_late_expiration = FALSE
              AND scheduled_start_time IS NOT NULL
              AND scheduled_start_time < $1
            ORDER BY scheduled_start_time ASC, id ASC
            LIMIT $2
            "#,
        )
        .bind(truncate_micros(before))
        .bind(i64::from(limit))
        .fetch_all(self.pool())
        .await
        .map_err(map_pg_err)?;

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
                fr.state_message, fr.state_data_ref, fr.state_details, fr.parameters,
                fr.idempotency_key, fr.scheduled_start_time, fr.start_time, fr.end_time, fr.version,
                fr.created_at, fr.updated_at
            FROM flow_runs fr
            LEFT JOIN deployments d ON d.id = fr.deployment_id
            WHERE fr.state_type = 'scheduled'
              AND fr.skip_late_expiration = FALSE
              AND fr.scheduled_start_time IS NOT NULL
              AND COALESCE(d.late_run_expiration_secs, $2) > 0
              AND fr.scheduled_start_time <= ($1 - (LEAST(COALESCE(d.late_run_expiration_secs, $2), $3)::double precision * INTERVAL '1 second'))
            ORDER BY fr.scheduled_start_time ASC, fr.id ASC
            LIMIT $4
            "#,
        )
        .bind(truncate_micros(now))
        .bind(default_exp)
        .bind(rustflow_core::MAX_SCHEDULE_WINDOW_SECS)
        .bind(i64::from(limit))
        .fetch_all(self.pool())
        .await
        .map_err(map_pg_err)?;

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
        let mut tx = self.pool().begin().await.map_err(map_pg_err)?;
        let id = flow_run_id.into_uuid();

        let current =
            sqlx::query("SELECT state_type, version FROM flow_runs WHERE id = $1 FOR UPDATE")
                .bind(id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(map_pg_err)?;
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
        let now = now_utc();
        let sched_ts = scheduled_start_time.map(truncate_micros);

        let updated = sqlx::query(
            r#"
            UPDATE flow_runs
            SET state_type = 'scheduled',
                state_name = 'Scheduled',
                state_message = $1,
                state_details = $2,
                scheduled_start_time = COALESCE($3, scheduled_start_time),
                start_time = NULL,
                worker_id = NULL,
                worker_session_id = NULL,
                orphan_requeue_count = orphan_requeue_count + 1,
                version = version + 1,
                updated_at = $4
            WHERE id = $5 AND version = $6
            RETURNING
                id, flow_id, deployment_id, work_pool_id, work_queue_id, worker_id, worker_session_id, orphan_requeue_count, skip_late_expiration, parent_task_run_id, root_flow_run_id,
                name, state_type, state_name, state_message, state_data_ref, state_details, parameters,
                idempotency_key, scheduled_start_time, start_time, end_time, version, created_at, updated_at
            "#,
        )
        .bind(&reason)
        .bind(&details)
        .bind(sched_ts)
        .bind(now)
        .bind(id)
        .bind(expected_version)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_pg_err)?;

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
            INSERT INTO state_transitions (id, run_kind, run_id, from_state, to_state, state_name, reason, details, occurred_at)
            VALUES ($1, 'flow', $2, $3, 'scheduled', 'Scheduled', $4, $5, $6)
            "#,
        )
        .bind(StateTransitionId::new().into_uuid())
        .bind(id)
        .bind(from_state_raw)
        .bind(&reason)
        .bind(&details)
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(map_pg_err)?;

        tx.commit().await.map_err(map_pg_err)?;
        row_to_flow_run(&updated)
    }

    async fn count_active_runs_for_worker(&self, worker_id: WorkerId) -> Result<u32> {
        let count: i64 = sqlx::query_scalar(COUNT_ACTIVE_FOR_WORKER)
            .bind(worker_id.into_uuid())
            .fetch_one(self.pool())
            .await
            .map_err(map_pg_err)?;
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
        let rows =
            sqlx::query("SELECT idempotency_key FROM flow_runs WHERE idempotency_key = ANY($1)")
                .bind(keys)
                .fetch_all(self.pool())
                .await
                .map_err(map_pg_err)?;
        for row in rows {
            if let Some(k) = row.get::<Option<String>, _>("idempotency_key") {
                found.insert(k);
            }
        }
        Ok(found)
    }
}
