//! Stateful coordinator bridging storage, the pure orchestration rule pipeline,
//! and live control signal broadcasting.

use std::sync::Arc;

use rustflow_core::{
    AcquireLeaseOutcome, AcquireLeaseRequest, ApplyFlowRunState, ApplyTaskRunState, Event, EventId,
    FlowRun, FlowRunId, LeaseId, Result, RunKind, RunState, RustflowError, StateType, TaskRunId,
    TransitionDecision, now_utc,
};
use rustflow_events::EventIngestor;
use rustflow_orchestration::{LeaseCheckResult, RetryPolicy, RulePipeline, TransitionContext};
use rustflow_proto::convert::datetime_to_proto;
use rustflow_proto::v1;
use rustflow_storage::StorageBackend;
use serde_json::json;
use uuid::Uuid;

use crate::metrics::MetricsRegistry;
use crate::signals::SignalHub;

const DEFAULT_RETRY_DELAY_MS: u64 = 1_000;
const DEFAULT_MAX_RETRY_DELAY_MS: u64 = 60_000;
const DEFAULT_CONCURRENCY_SLOTS: i64 = 1;
const DEFAULT_CONCURRENCY_TTL_MS: i64 = 30_000;
const DEFAULT_CONCURRENCY_RETRY_AFTER_MS: u64 = 100;

/// Orchestration coordinator executed by both gRPC and HTTP handlers.
#[derive(Clone, Debug)]
pub struct OrchestrationCoordinator {
    storage: Arc<dyn StorageBackend>,
    pipeline: Arc<RulePipeline>,
    signals: Arc<SignalHub>,
    events: Option<Arc<EventIngestor>>,
    metrics: Option<Arc<MetricsRegistry>>,
}

struct ConcurrencySpec {
    tag: String,
    slots: i64,
    ttl_ms: i64,
    retry_after_ms: u64,
}

fn parse_retry_policy(details: &serde_json::Value) -> Result<Option<RetryPolicy>> {
    let Some(raw) = details.get("max_retries").filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    // Task attempts are stored as a signed 32-bit integer, including attempt one.
    let max_retries = raw
        .as_u64()
        .and_then(|v| u32::try_from(v).ok())
        .filter(|&v| v < i32::MAX as u32)
        .ok_or_else(|| {
            RustflowError::InvalidInput(
                "max_retries must be an integer between 0 and 2147483646".into(),
            )
        })?;
    if max_retries == 0 {
        return Ok(None);
    }
    let base_delay_ms = details
        .get("retry_delay_ms")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(DEFAULT_RETRY_DELAY_MS);
    let max_delay_ms = details
        .get("max_retry_delay_ms")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(DEFAULT_MAX_RETRY_DELAY_MS.max(base_delay_ms));
    Ok(Some(RetryPolicy::new(
        max_retries,
        base_delay_ms,
        max_delay_ms,
    )))
}

fn parse_concurrency_spec(details: &serde_json::Value) -> Option<ConcurrencySpec> {
    let tag = details
        .get("concurrency_tag")
        .and_then(serde_json::Value::as_str)?
        .trim();
    if tag.is_empty() {
        return None;
    }
    let slots = details
        .get("concurrency_slots")
        .and_then(serde_json::Value::as_i64)
        .unwrap_or(DEFAULT_CONCURRENCY_SLOTS)
        .max(1);
    let ttl_ms = details
        .get("concurrency_ttl_ms")
        .and_then(serde_json::Value::as_i64)
        .unwrap_or(DEFAULT_CONCURRENCY_TTL_MS)
        .clamp(100, rustflow_core::MAX_LEASE_TTL_MS);
    let retry_after_ms = details
        .get("concurrency_retry_after_ms")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(DEFAULT_CONCURRENCY_RETRY_AFTER_MS)
        .max(10);

    Some(ConcurrencySpec {
        tag: tag.to_string(),
        slots,
        ttl_ms,
        retry_after_ms,
    })
}

fn resolve_attempt(
    current: StateType,
    current_details: &serde_json::Value,
    stored_attempt: i32,
    proposed: &mut RunState,
) -> Result<Option<i32>> {
    let positive_attempt =
        |value: &serde_json::Value| i32::try_from(value.as_u64()?).ok().filter(|&v| v > 0);
    let explicit = proposed
        .details
        .get("attempt")
        .filter(|v| !v.is_null())
        .map(|v| {
            positive_attempt(v).ok_or_else(|| {
                RustflowError::InvalidInput(
                    "attempt must be an integer between 1 and 2147483647".into(),
                )
            })
        })
        .transpose()?;
    // Flow runs have no separate attempt column. Carry next_attempt across
    // AwaitingRetry -> Running, then use it even when the client omits it on failure.
    let previous = match (current, proposed.state_type) {
        (StateType::AwaitingRetry, StateType::Running) => current_details.get("next_attempt"),
        (StateType::Running, StateType::Running | StateType::Failed) => {
            current_details.get("attempt")
        }
        _ => None,
    }
    .and_then(positive_attempt);
    let attempt = explicit.max(previous).map(|a| a.max(stored_attempt));
    if let Some(n) = attempt {
        if proposed.details.is_null() {
            proposed.details = json!({});
        }
        let details = proposed.details.as_object_mut().ok_or_else(|| {
            RustflowError::InvalidInput("retry state details must be a JSON object".into())
        })?;
        details.insert("attempt".into(), json!(n));
    }
    Ok(attempt)
}

impl OrchestrationCoordinator {
    #[must_use]
    pub fn new(
        storage: Arc<dyn StorageBackend>,
        pipeline: Arc<RulePipeline>,
        signals: Arc<SignalHub>,
    ) -> Self {
        Self {
            storage,
            pipeline,
            signals,
            events: None,
            metrics: None,
        }
    }

    #[must_use]
    pub fn with_events(mut self, events: Arc<EventIngestor>) -> Self {
        self.events = Some(events);
        self
    }

    #[must_use]
    pub fn with_metrics(mut self, metrics: Arc<MetricsRegistry>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    #[must_use]
    pub fn storage(&self) -> &Arc<dyn StorageBackend> {
        &self.storage
    }

    #[must_use]
    pub fn signals(&self) -> &Arc<SignalHub> {
        &self.signals
    }

    #[must_use]
    pub fn metrics(&self) -> Option<&Arc<MetricsRegistry>> {
        self.metrics.as_ref()
    }

    pub async fn emit_domain_event(
        &self,
        name: String,
        resource_id: String,
        resource_kind: &str,
        payload: serde_json::Value,
    ) {
        let Some(ref ingestor) = self.events else {
            return;
        };
        let now = now_utc();
        let event = Event {
            id: EventId::new(),
            name,
            resource_id,
            resource_kind: resource_kind.to_string(),
            payload,
            occurred_at: now,
            received_at: now,
        };
        if let Err(err) = ingestor.ingest(event).await {
            tracing::warn!(error = %err, "failed to emit domain event");
        }
    }

    async fn try_acquire_concurrency(
        &self,
        proposed_state: &RunState,
        holder_id: String,
    ) -> Result<(LeaseCheckResult, Option<LeaseId>)> {
        if proposed_state.state_type != StateType::Running {
            return Ok((LeaseCheckResult::NotRequired, None));
        }
        let Some(spec) = parse_concurrency_spec(&proposed_state.details) else {
            return Ok((LeaseCheckResult::NotRequired, None));
        };

        let req = AcquireLeaseRequest {
            tag: spec.tag,
            holder_id,
            slots: spec.slots,
            ttl_ms: spec.ttl_ms,
        };
        match self.storage.leases().acquire_lease(req, now_utc()).await? {
            AcquireLeaseOutcome::Acquired(lease) => {
                let lease_id = lease.id;
                Ok((
                    LeaseCheckResult::Acquired {
                        lease_id,
                        expires_at: lease.expires_at,
                        ttl_ms: spec.ttl_ms,
                    },
                    Some(lease_id),
                ))
            }
            AcquireLeaseOutcome::Exhausted {
                active_slots,
                max_slots,
            } => Ok((
                LeaseCheckResult::Exhausted {
                    retry_after_ms: spec.retry_after_ms,
                    active_slots,
                    max_slots,
                },
                None,
            )),
            AcquireLeaseOutcome::Inactive => Ok((LeaseCheckResult::Inactive, None)),
            AcquireLeaseOutcome::NotFound => Ok((LeaseCheckResult::NotRequired, None)),
        }
    }

    async fn release_lease_best_effort(&self, lease_id: LeaseId) {
        if let Err(err) = self.storage.leases().release_lease(lease_id).await {
            tracing::warn!(%lease_id, error = %err, "failed to release unused concurrency lease");
        }
    }

    fn emit_cancel_signal(&self, flow_run_id: FlowRunId, reason: &str) {
        let signal = v1::ControlSignal {
            signal_id: Uuid::now_v7().to_string(),
            flow_run_id: flow_run_id.to_string(),
            signal_type: "cancel".to_string(),
            reason: reason.to_string(),
            emitted_at: Some(datetime_to_proto(now_utc())),
        };
        self.signals.publish(flow_run_id, signal);
    }

    /// Evaluates and persists a proposed state transition for a flow run.
    pub async fn propose_flow_run_state(
        &self,
        flow_run_id: FlowRunId,
        expected_version: i64,
        mut proposed_state: RunState,
        reason: Option<String>,
    ) -> Result<(TransitionDecision, i64)> {
        let flow_run = self.storage.flow_runs().get_flow_run(flow_run_id).await?;
        if flow_run.version != expected_version {
            return Err(RustflowError::VersionMismatch {
                entity: "flow_run",
                id: flow_run_id.to_string(),
                expected: expected_version,
                actual: flow_run.version,
            });
        }

        let retry_policy = parse_retry_policy(&proposed_state.details)?;
        let attempt = resolve_attempt(
            flow_run.state_type,
            &flow_run.state_details,
            1,
            &mut proposed_state,
        )?;
        let (lease_check, acquired_lease) =
            if flow_run.state_type.is_terminal() || flow_run.state_type == StateType::Cancelling {
                (LeaseCheckResult::NotRequired, None)
            } else {
                self.try_acquire_concurrency(&proposed_state, format!("flow_run:{flow_run_id}"))
                    .await?
            };

        let mut ctx = TransitionContext::new(
            RunKind::Flow,
            flow_run_id.into_uuid(),
            flow_run.state_type,
            proposed_state,
            now_utc(),
        );
        ctx.attempt = attempt.unwrap_or(1) as u32;
        ctx.retry_policy = retry_policy;
        ctx.lease_check = lease_check;

        let outcome = self.pipeline.evaluate(&mut ctx);

        if let Some(lease_id) = acquired_lease
            && !matches!(outcome.decision, TransitionDecision::Accept { .. })
        {
            self.release_lease_best_effort(lease_id).await;
        }

        let (state_to_persist, persist_reason) = match &outcome.decision {
            TransitionDecision::Accept { state } => (state.clone(), reason),
            TransitionDecision::Reject {
                replacement,
                reason: reject_reason,
            } => (replacement.clone(), Some(reject_reason.clone())),
            TransitionDecision::Delay { .. } | TransitionDecision::Abort { .. } => {
                return Ok((outcome.decision, flow_run.version));
            }
        };

        let updated = match self
            .storage
            .flow_runs()
            .apply_flow_run_state(ApplyFlowRunState {
                flow_run_id,
                expected_version,
                state: state_to_persist,
                reason: persist_reason,
            })
            .await
        {
            Ok(run) => run,
            Err(err) => {
                if let Some(lease_id) = acquired_lease {
                    self.release_lease_best_effort(lease_id).await;
                }
                return Err(err);
            }
        };

        if matches!(
            updated.state_type,
            StateType::Cancelling | StateType::Cancelled
        ) {
            self.emit_cancel_signal(
                flow_run_id,
                updated
                    .state_message
                    .as_deref()
                    .unwrap_or("flow run cancellation requested"),
            );
        }

        if let Some(ref metrics) = self.metrics {
            metrics.inc_flow_run_state(updated.state_type);
        }
        self.emit_domain_event(
            format!("rustflow.flow-run.{}", updated.state_type.as_str()),
            flow_run_id.to_string(),
            "flow_run",
            json!({
                "flow_id": updated.flow_id,
                "state_type": updated.state_type,
                "state_name": updated.state_name,
                "message": updated.state_message,
                "version": updated.version,
            }),
        )
        .await;

        Ok((outcome.decision, updated.version))
    }

    /// Evaluates and persists a proposed state transition for a task run.
    pub async fn propose_task_run_state(
        &self,
        task_run_id: TaskRunId,
        expected_version: i64,
        mut proposed_state: RunState,
        reason: Option<String>,
    ) -> Result<(TransitionDecision, i64)> {
        let task_run = self.storage.task_runs().get_task_run(task_run_id).await?;
        if task_run.version != expected_version {
            return Err(RustflowError::VersionMismatch {
                entity: "task_run",
                id: task_run_id.to_string(),
                expected: expected_version,
                actual: task_run.version,
            });
        }

        let retry_policy = parse_retry_policy(&proposed_state.details)?;
        let attempt_override = resolve_attempt(
            task_run.state_type,
            &task_run.state_details,
            task_run.attempt,
            &mut proposed_state,
        )?;
        let parent_flow = self
            .storage
            .flow_runs()
            .get_flow_run(task_run.flow_run_id)
            .await?;

        let parent_cancelled = matches!(
            parent_flow.state_type,
            StateType::Cancelling | StateType::Cancelled
        );

        let cached_result_ref = if !task_run.state_type.is_terminal()
            && !parent_cancelled
            && proposed_state.state_type == StateType::Running
            && let Some(ref cache_key) = task_run.cache_key
        {
            self.storage
                .task_runs()
                .find_completed_task_by_cache_key(cache_key)
                .await?
                .filter(|hit| hit.id != task_run.id)
                .and_then(|hit| hit.state_data_ref)
        } else {
            None
        };

        let (lease_check, acquired_lease) = if task_run.state_type.is_terminal()
            || task_run.state_type == StateType::Cancelling
            || parent_cancelled
            || cached_result_ref.is_some()
        {
            (LeaseCheckResult::NotRequired, None)
        } else {
            self.try_acquire_concurrency(&proposed_state, format!("task_run:{task_run_id}"))
                .await?
        };

        let current_attempt = attempt_override.unwrap_or(task_run.attempt).max(1) as u32;

        let mut ctx = TransitionContext::new(
            RunKind::Task,
            task_run_id.into_uuid(),
            task_run.state_type,
            proposed_state,
            now_utc(),
        );
        ctx.attempt = current_attempt;
        ctx.retry_policy = retry_policy;
        ctx.parent_flow_state = Some(parent_flow.state_type);
        ctx.cached_result_ref = cached_result_ref;
        ctx.lease_check = lease_check;

        let outcome = self.pipeline.evaluate(&mut ctx);

        if let Some(lease_id) = acquired_lease
            && !matches!(outcome.decision, TransitionDecision::Accept { .. })
        {
            self.release_lease_best_effort(lease_id).await;
        }

        let (state_to_persist, persist_reason) = match &outcome.decision {
            TransitionDecision::Accept { state } => (state.clone(), reason),
            TransitionDecision::Reject {
                replacement,
                reason: reject_reason,
            } => (replacement.clone(), Some(reject_reason.clone())),
            TransitionDecision::Delay { .. } | TransitionDecision::Abort { .. } => {
                return Ok((outcome.decision, task_run.version));
            }
        };

        let updated = match self
            .storage
            .task_runs()
            .apply_task_run_state(ApplyTaskRunState {
                task_run_id,
                expected_version,
                state: state_to_persist,
                reason: persist_reason,
                attempt: attempt_override,
            })
            .await
        {
            Ok(task) => task,
            Err(err) => {
                if let Some(lease_id) = acquired_lease {
                    self.release_lease_best_effort(lease_id).await;
                }
                return Err(err);
            }
        };

        if let Some(ref metrics) = self.metrics {
            metrics.inc_task_run_state(updated.state_type);
        }
        self.emit_domain_event(
            format!("rustflow.task-run.{}", updated.state_type.as_str()),
            task_run_id.to_string(),
            "task_run",
            json!({
                "flow_run_id": updated.flow_run_id,
                "task_key": updated.task_key,
                "state_type": updated.state_type,
                "attempt": updated.attempt,
                "version": updated.version,
            }),
        )
        .await;

        Ok((outcome.decision, updated.version))
    }

    /// Requests cancellation for a flow run and broadcasts a live `"cancel"` signal.
    pub async fn cancel_flow_run(&self, flow_run_id: FlowRunId, reason: String) -> Result<FlowRun> {
        let current = self.storage.flow_runs().get_flow_run(flow_run_id).await?;
        if current.state_type.is_terminal() {
            return Ok(current);
        }
        if current.state_type == StateType::Cancelling {
            self.emit_cancel_signal(flow_run_id, &reason);
            return Ok(current);
        }

        let is_active_execution =
            matches!(current.state_type, StateType::Pending | StateType::Running);
        self.apply_cancellation(flow_run_id, current.version, is_active_execution, reason)
            .await
    }

    /// Collision plans select a specific active attempt. A retry or a new
    /// claim after that snapshot must not receive the old attempt's signal.
    pub(crate) async fn cancel_superseded_run(
        &self,
        run: rustflow_storage::SupersededRun,
        reason: String,
    ) -> Result<FlowRun> {
        self.apply_cancellation(run.id, run.version, true, reason)
            .await
    }

    async fn apply_cancellation(
        &self,
        flow_run_id: FlowRunId,
        expected_version: i64,
        is_active_execution: bool,
        reason: String,
    ) -> Result<FlowRun> {
        let target_state = if is_active_execution {
            RunState::cancelling().with_message(reason.clone())
        } else {
            RunState::cancelled().with_message(reason.clone())
        };

        let updated = self
            .storage
            .flow_runs()
            .apply_flow_run_state(ApplyFlowRunState {
                flow_run_id,
                expected_version,
                state: target_state,
                reason: Some(reason.clone()),
            })
            .await?;

        if is_active_execution {
            self.emit_cancel_signal(flow_run_id, &reason);
        } else if let Some(ref metrics) = self.metrics {
            metrics.inc_flow_run_state(updated.state_type);
        }
        self.emit_domain_event(
            format!("rustflow.flow-run.{}", updated.state_type.as_str()),
            flow_run_id.to_string(),
            "flow_run",
            json!({
                "flow_id": updated.flow_id,
                "reason": reason,
                "version": updated.version,
            }),
        )
        .await;
        Ok(updated)
    }
}
