//! `OrchestrationService` Tonic gRPC server implementation.

use std::str::FromStr;

use std::sync::Arc;

use chrono::Duration;
use rustflow_core::{
    AcquireLeaseOutcome, AcquireLeaseRequest, CreateFlowRun, CreateTaskRun, DeploymentId, Flow,
    FlowId, FlowRun, FlowRunFilter, FlowRunId, LeaseId, LogEntry, Pagination, RunState,
    RustflowError, StateType, TaskRun, TaskRunId, UpsertFlow, WorkPoolId, now_utc,
};
use rustflow_proto::convert::{datetime_to_proto, proto_to_datetime};
use rustflow_proto::v1;
use rustflow_proto::v1::orchestration_service_server::OrchestrationService;
use rustflow_storage::FlowRunCreation;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;

use crate::coordinator::OrchestrationCoordinator;
use crate::log_hub::LogHub;
use crate::work_hub::WorkNotifyHub;

const LOG_BATCH_SIZE: usize = 128;
const LOG_BATCH_TEXT_BYTES: usize = 2 * 1024 * 1024;
const LOG_FLUSH_INTERVAL: std::time::Duration = std::time::Duration::from_millis(100);

/// Tonic handler implementing all 12 RPCs of `rustflow.v1.OrchestrationService`.
#[derive(Clone, Debug)]
pub struct OrchestrationGrpcService {
    coordinator: OrchestrationCoordinator,
    work_hub: Arc<WorkNotifyHub>,
    log_hub: Arc<LogHub>,
    shutdown: CancellationToken,
}

impl OrchestrationGrpcService {
    #[must_use]
    pub fn new(coordinator: OrchestrationCoordinator, work_hub: Arc<WorkNotifyHub>) -> Self {
        Self {
            coordinator,
            work_hub,
            log_hub: Arc::new(LogHub::default()),
            shutdown: CancellationToken::new(),
        }
    }

    #[must_use]
    pub fn with_log_hub(mut self, log_hub: Arc<LogHub>) -> Self {
        self.log_hub = log_hub;
        self
    }

    async fn flush_logs(&self, buffer: &mut Vec<LogEntry>) -> Result<u64, Status> {
        if buffer.is_empty() {
            return Ok(0);
        }
        let mut inserted = self
            .coordinator
            .storage()
            .logs()
            .insert_logs_returning_ids(buffer)
            .await
            .map_err(map_err_to_status)?;
        let accepted = inserted.len() as u64;
        // Preserve input order even when the database returns IDs out of
        // order. Removing the ID also suppresses repeats within this batch.
        for entry in buffer.drain(..) {
            if inserted.remove(&entry.id) {
                self.log_hub.publish(entry);
            }
        }
        Ok(accepted)
    }

    #[must_use]
    pub fn with_shutdown(mut self, shutdown: CancellationToken) -> Self {
        self.shutdown = shutdown;
        self
    }
}

pub(crate) fn map_err_to_status(err: RustflowError) -> Status {
    match err {
        RustflowError::NotFound { .. } => Status::not_found(err.to_string()),
        RustflowError::InvalidInput(_) | RustflowError::Serialization(_) => {
            Status::invalid_argument(err.to_string())
        }
        RustflowError::VersionMismatch { .. } | RustflowError::InvalidStateTransition(_) => {
            Status::failed_precondition(err.to_string())
        }
        RustflowError::Conflict(_) => Status::aborted(err.to_string()),
        RustflowError::ConcurrencyLimitExceeded { .. } => {
            Status::resource_exhausted(err.to_string())
        }
        RustflowError::Config(_) | RustflowError::Database(_) | RustflowError::Internal(_) => {
            Status::internal(err.to_string())
        }
    }
}

fn parse_id<T>(raw: &str, field: &str) -> Result<T, Status>
where
    T: FromStr,
    T::Err: std::fmt::Display,
{
    T::from_str(raw).map_err(|err| Status::invalid_argument(format!("invalid {field}: {err}")))
}

fn parse_opt_id<T>(raw: Option<String>, field: &str) -> Result<Option<T>, Status>
where
    T: FromStr,
    T::Err: std::fmt::Display,
{
    match raw {
        Some(s) if !s.trim().is_empty() => parse_id(&s, field).map(Some),
        _ => Ok(None),
    }
}

fn parse_json_object(raw: &str, field: &str) -> Result<serde_json::Value, Status> {
    if raw.trim().is_empty() {
        return Ok(serde_json::Value::Object(serde_json::Map::new()));
    }
    let value: serde_json::Value = serde_json::from_str(raw)
        .map_err(|err| Status::invalid_argument(format!("invalid JSON in {field}: {err}")))?;
    if !value.is_object() {
        return Err(Status::invalid_argument(format!(
            "{field} must be a JSON object"
        )));
    }
    Ok(value)
}

fn flow_to_proto(flow: Flow) -> v1::FlowMessage {
    v1::FlowMessage {
        id: flow.id.to_string(),
        namespace: flow.namespace,
        name: flow.name,
        labels_json: serde_json::to_string(&flow.labels).unwrap_or_else(|_| "{}".to_string()),
        created_at: Some(datetime_to_proto(flow.created_at)),
        updated_at: Some(datetime_to_proto(flow.updated_at)),
    }
}

pub(crate) fn flow_run_to_proto(run: FlowRun) -> v1::FlowRunMessage {
    let state = RunState {
        state_type: run.state_type,
        name: run.state_name,
        message: run.state_message,
        scheduled_time: run.scheduled_start_time,
        timestamp: run.updated_at,
        data_ref: run.state_data_ref,
        details: run.state_details,
    };

    v1::FlowRunMessage {
        id: run.id.to_string(),
        flow_id: run.flow_id.to_string(),
        deployment_id: run.deployment_id.map(|id| id.to_string()),
        work_pool_id: run.work_pool_id.map(|id| id.to_string()),
        parent_task_run_id: run.parent_task_run_id.map(|id| id.to_string()),
        root_flow_run_id: run.root_flow_run_id.map(|id| id.to_string()),
        name: run.name,
        state: Some(state.into()),
        parameters_json: serde_json::to_string(&run.parameters)
            .unwrap_or_else(|_| "{}".to_string()),
        idempotency_key: run.idempotency_key,
        scheduled_start_time: run.scheduled_start_time.map(datetime_to_proto),
        start_time: run.start_time.map(datetime_to_proto),
        end_time: run.end_time.map(datetime_to_proto),
        version: run.version,
        created_at: Some(datetime_to_proto(run.created_at)),
        updated_at: Some(datetime_to_proto(run.updated_at)),
    }
}

fn task_run_to_proto(task: TaskRun) -> v1::TaskRunMessage {
    let state = RunState {
        state_type: task.state_type,
        name: task.state_name,
        message: task.state_message,
        scheduled_time: None,
        timestamp: task.updated_at,
        data_ref: task.state_data_ref,
        details: task.state_details,
    };

    v1::TaskRunMessage {
        id: task.id.to_string(),
        flow_run_id: task.flow_run_id.to_string(),
        task_key: task.task_key,
        name: task.name,
        cache_key: task.cache_key,
        state: Some(state.into()),
        attempt: task.attempt,
        start_time: task.start_time.map(datetime_to_proto),
        end_time: task.end_time.map(datetime_to_proto),
        version: task.version,
        created_at: Some(datetime_to_proto(task.created_at)),
        updated_at: Some(datetime_to_proto(task.updated_at)),
        upstream_task_run_ids: task
            .upstream_task_run_ids
            .into_iter()
            .map(|id| id.to_string())
            .collect(),
    }
}

fn lease_to_proto(lease: rustflow_core::ConcurrencyLease) -> v1::ConcurrencyLeaseMessage {
    v1::ConcurrencyLeaseMessage {
        id: lease.id.to_string(),
        limit_id: lease.limit_id.to_string(),
        holder_id: lease.holder_id,
        slots: lease.slots,
        acquired_at: Some(datetime_to_proto(lease.acquired_at)),
        expires_at: Some(datetime_to_proto(lease.expires_at)),
    }
}

#[tonic::async_trait]
impl OrchestrationService for OrchestrationGrpcService {
    type SubscribeSignalsStream = ReceiverStream<Result<v1::ControlSignal, Status>>;

    async fn upsert_flow(
        &self,
        request: Request<v1::UpsertFlowRequest>,
    ) -> Result<Response<v1::FlowMessage>, Status> {
        let req = request.into_inner();
        let namespace = req.namespace.trim();
        let name = req.name.trim();
        if namespace.is_empty() || name.is_empty() {
            return Err(Status::invalid_argument(
                "flow namespace and name must not be empty",
            ));
        }
        let flows = self.coordinator.storage().flows();
        let flow = if req.labels_json.trim().is_empty() {
            flows.get_or_create_flow(namespace, name).await
        } else {
            let labels = parse_json_object(&req.labels_json, "labels_json")?;
            flows
                .upsert_flow(UpsertFlow::new(namespace, name).with_labels(labels))
                .await
        }
        .map_err(map_err_to_status)?;
        Ok(Response::new(flow_to_proto(flow)))
    }

    async fn create_flow_run(
        &self,
        request: Request<v1::CreateFlowRunRequest>,
    ) -> Result<Response<v1::FlowRunMessage>, Status> {
        let req = request.into_inner();
        let flow_id: FlowId = parse_id(&req.flow_id, "flow_id")?;
        let deployment_id: Option<DeploymentId> = parse_opt_id(req.deployment_id, "deployment_id")?;
        let work_pool_id: Option<WorkPoolId> = parse_opt_id(req.work_pool_id, "work_pool_id")?;
        let parent_task_run_id: Option<TaskRunId> =
            parse_opt_id(req.parent_task_run_id, "parent_task_run_id")?;
        let root_flow_run_id: Option<FlowRunId> =
            parse_opt_id(req.root_flow_run_id, "root_flow_run_id")?;
        let initial_state = match req.initial_state {
            Some(state) => RunState::try_from(state).map_err(map_err_to_status)?,
            None => RunState::pending(),
        };
        let parameters = parse_json_object(&req.parameters_json, "parameters_json")?;
        if req
            .idempotency_key
            .as_deref()
            .is_some_and(|key| key.trim().is_empty())
        {
            return Err(Status::invalid_argument(
                "idempotency_key must not be blank",
            ));
        }

        let outcome = self
            .coordinator
            .storage()
            .flow_runs()
            .create_flow_run_with_outcome(CreateFlowRun {
                flow_id,
                deployment_id,
                work_pool_id,
                work_queue_id: None,
                parent_task_run_id,
                root_flow_run_id,
                name: req.name,
                initial_state,
                parameters,
                idempotency_key: req.idempotency_key,
                skip_late_expiration: false,
            })
            .await
            .map_err(map_err_to_status)?;
        let run = match outcome {
            FlowRunCreation::Created(run) => run,
            FlowRunCreation::Existing(run) => {
                // Keys are globally unique. Never return another flow's data
                // on a collision. Re-parse only on a replay to avoid cloning
                // large inputs on the normal insert path.
                if run.flow_id != flow_id
                    || run.deployment_id != deployment_id
                    || run.work_pool_id != work_pool_id
                    || run.work_queue_id.is_some()
                    || run.parent_task_run_id != parent_task_run_id
                    || run.root_flow_run_id != root_flow_run_id
                    || run.parameters != parse_json_object(&req.parameters_json, "parameters_json")?
                {
                    return Err(Status::failed_precondition(
                        "idempotency_key was already used for a different flow invocation",
                    ));
                }
                return Ok(Response::new(flow_run_to_proto(run)));
            }
        };

        if run.state_type == StateType::Scheduled
            && run.scheduled_start_time.is_none_or(|ts| ts <= now_utc())
            && let Some(pool_id) = run.work_pool_id
        {
            self.work_hub.notify_pool(pool_id);
        }

        if let Some(metrics) = self.coordinator.metrics() {
            metrics.inc_flow_runs_created();
        }
        self.coordinator
            .emit_domain_event(
                format!("rustflow.flow-run.{}", run.state_type.as_str()),
                run.id.to_string(),
                "flow_run",
                serde_json::json!({
                    "flow_id": run.flow_id,
                    "name": run.name,
                    "state_type": run.state_type,
                    "version": run.version,
                }),
            )
            .await;

        Ok(Response::new(flow_run_to_proto(run)))
    }

    async fn get_flow_run(
        &self,
        request: Request<v1::GetFlowRunRequest>,
    ) -> Result<Response<v1::FlowRunMessage>, Status> {
        let flow_run_id: FlowRunId = parse_id(&request.into_inner().flow_run_id, "flow_run_id")?;
        let run = self
            .coordinator
            .storage()
            .flow_runs()
            .get_flow_run(flow_run_id)
            .await
            .map_err(map_err_to_status)?;
        Ok(Response::new(flow_run_to_proto(run)))
    }

    async fn list_flow_runs(
        &self,
        request: Request<v1::ListFlowRunsRequest>,
    ) -> Result<Response<v1::ListFlowRunsResponse>, Status> {
        let req = request.into_inner();
        let state_types = if req.state_types.is_empty() {
            None
        } else {
            let mut states = Vec::with_capacity(req.state_types.len());
            for tag in req.state_types {
                let proto_state = v1::StateType::try_from(tag)
                    .map_err(|_| Status::invalid_argument(format!("unknown state_type: {tag}")))?;
                states.push(StateType::try_from(proto_state).map_err(map_err_to_status)?);
            }
            Some(states)
        };
        let scheduled_before = req
            .scheduled_before
            .map(proto_to_datetime)
            .transpose()
            .map_err(map_err_to_status)?;
        let pagination = req
            .pagination
            .map(|p| Pagination::new(p.limit.max(1), p.offset))
            .unwrap_or_default();

        let filter = FlowRunFilter {
            flow_id: parse_opt_id(req.flow_id, "flow_id")?,
            deployment_id: None,
            work_pool_id: parse_opt_id(req.work_pool_id, "work_pool_id")?,
            work_queue_id: None,
            root_flow_run_id: parse_opt_id(req.root_flow_run_id, "root_flow_run_id")?,
            state_types,
            scheduled_before,
        };

        let runs = self
            .coordinator
            .storage()
            .flow_runs()
            .list_flow_runs(&filter, pagination)
            .await
            .map_err(map_err_to_status)?;

        Ok(Response::new(v1::ListFlowRunsResponse {
            flow_runs: runs.into_iter().map(flow_run_to_proto).collect(),
        }))
    }

    async fn create_task_run(
        &self,
        request: Request<v1::CreateTaskRunRequest>,
    ) -> Result<Response<v1::TaskRunMessage>, Status> {
        let req = request.into_inner();
        let flow_run_id: FlowRunId = parse_id(&req.flow_run_id, "flow_run_id")?;
        let initial_state = match req.initial_state {
            Some(state) => RunState::try_from(state).map_err(map_err_to_status)?,
            None => RunState::pending(),
        };
        let mut upstream_task_run_ids = Vec::with_capacity(req.upstream_task_run_ids.len());
        for raw_id in req.upstream_task_run_ids {
            upstream_task_run_ids.push(parse_id::<TaskRunId>(&raw_id, "upstream_task_run_ids")?);
        }
        let task = self
            .coordinator
            .storage()
            .task_runs()
            .create_task_run(CreateTaskRun {
                flow_run_id,
                task_key: req.task_key,
                name: req.name,
                cache_key: req.cache_key,
                upstream_task_run_ids,
                initial_state,
                attempt: req.attempt.max(1),
            })
            .await
            .map_err(map_err_to_status)?;

        if let Some(metrics) = self.coordinator.metrics() {
            metrics.inc_task_runs_created();
        }

        Ok(Response::new(task_run_to_proto(task)))
    }

    async fn propose_flow_run_state(
        &self,
        request: Request<v1::ProposeFlowRunStateRequest>,
    ) -> Result<Response<v1::ProposeStateResponse>, Status> {
        let req = request.into_inner();
        let flow_run_id: FlowRunId = parse_id(&req.flow_run_id, "flow_run_id")?;
        let state = req
            .state
            .ok_or_else(|| Status::invalid_argument("state is required"))?;
        let proposed = RunState::try_from(state).map_err(map_err_to_status)?;

        let (decision, new_version) = self
            .coordinator
            .propose_flow_run_state(flow_run_id, req.expected_version, proposed, req.reason)
            .await
            .map_err(map_err_to_status)?;

        Ok(Response::new(v1::ProposeStateResponse {
            decision: Some(decision.into()),
            new_version,
        }))
    }

    async fn propose_task_run_state(
        &self,
        request: Request<v1::ProposeTaskRunStateRequest>,
    ) -> Result<Response<v1::ProposeStateResponse>, Status> {
        let req = request.into_inner();
        let task_run_id: TaskRunId = parse_id(&req.task_run_id, "task_run_id")?;
        let state = req
            .state
            .ok_or_else(|| Status::invalid_argument("state is required"))?;
        let proposed = RunState::try_from(state).map_err(map_err_to_status)?;

        let (decision, new_version) = self
            .coordinator
            .propose_task_run_state(task_run_id, req.expected_version, proposed, req.reason)
            .await
            .map_err(map_err_to_status)?;

        Ok(Response::new(v1::ProposeStateResponse {
            decision: Some(decision.into()),
            new_version,
        }))
    }

    async fn acquire_concurrency_lease(
        &self,
        request: Request<v1::AcquireConcurrencyLeaseRequest>,
    ) -> Result<Response<v1::AcquireConcurrencyLeaseResponse>, Status> {
        let req = request.into_inner();
        let outcome = self
            .coordinator
            .storage()
            .leases()
            .acquire_lease(
                AcquireLeaseRequest {
                    tag: req.tag,
                    holder_id: req.holder_id,
                    slots: req.slots,
                    ttl_ms: req.ttl_ms,
                },
                now_utc(),
            )
            .await
            .map_err(map_err_to_status)?;

        let resp = match outcome {
            AcquireLeaseOutcome::Acquired(lease) => v1::AcquireConcurrencyLeaseResponse {
                acquired: true,
                lease: Some(lease_to_proto(lease)),
                active_slots: 0,
                max_slots: 0,
                status: "acquired".to_string(),
            },
            AcquireLeaseOutcome::Exhausted {
                active_slots,
                max_slots,
            } => v1::AcquireConcurrencyLeaseResponse {
                acquired: false,
                lease: None,
                active_slots,
                max_slots,
                status: "exhausted".to_string(),
            },
            AcquireLeaseOutcome::Inactive => v1::AcquireConcurrencyLeaseResponse {
                acquired: false,
                lease: None,
                active_slots: 0,
                max_slots: 0,
                status: "inactive".to_string(),
            },
            AcquireLeaseOutcome::NotFound => v1::AcquireConcurrencyLeaseResponse {
                acquired: false,
                lease: None,
                active_slots: 0,
                max_slots: 0,
                status: "not_found".to_string(),
            },
        };
        Ok(Response::new(resp))
    }

    async fn renew_concurrency_lease(
        &self,
        request: Request<v1::RenewConcurrencyLeaseRequest>,
    ) -> Result<Response<v1::ConcurrencyLeaseMessage>, Status> {
        let req = request.into_inner();
        let lease_id: LeaseId = parse_id(&req.lease_id, "lease_id")?;
        if req.extend_ttl_ms <= 0 || req.extend_ttl_ms > rustflow_core::MAX_LEASE_TTL_MS {
            return Err(Status::invalid_argument(format!(
                "extend_ttl_ms must be within 1..={}",
                rustflow_core::MAX_LEASE_TTL_MS
            )));
        }
        let extend_dur = Duration::try_milliseconds(req.extend_ttl_ms)
            .ok_or_else(|| Status::invalid_argument("extend_ttl_ms is out of bounds"))?;
        let now = now_utc();
        let new_expires_at = now
            .checked_add_signed(extend_dur)
            .ok_or_else(|| Status::invalid_argument("extend_ttl_ms overflows timestamp"))?;
        let lease = self
            .coordinator
            .storage()
            .leases()
            .renew_lease(lease_id, new_expires_at, now)
            .await
            .map_err(map_err_to_status)?;
        Ok(Response::new(lease_to_proto(lease)))
    }

    async fn release_concurrency_lease(
        &self,
        request: Request<v1::ReleaseConcurrencyLeaseRequest>,
    ) -> Result<Response<v1::ReleaseConcurrencyLeaseResponse>, Status> {
        let lease_id: LeaseId = parse_id(&request.into_inner().lease_id, "lease_id")?;
        let released = self
            .coordinator
            .storage()
            .leases()
            .release_lease(lease_id)
            .await
            .map_err(map_err_to_status)?;
        Ok(Response::new(v1::ReleaseConcurrencyLeaseResponse {
            released,
        }))
    }

    async fn stream_logs(
        &self,
        request: Request<Streaming<v1::LogEntryMessage>>,
    ) -> Result<Response<v1::StreamLogsResponse>, Status> {
        let mut stream = request.into_inner();
        let mut buffer = Vec::with_capacity(LOG_BATCH_SIZE);
        let mut text_bytes = 0;
        let flush_deadline = tokio::time::sleep(LOG_FLUSH_INTERVAL);
        tokio::pin!(flush_deadline);
        let mut accepted = 0u64;
        let shutdown = self.shutdown.clone();

        loop {
            let next_msg = tokio::select! {
                biased;
                () = shutdown.cancelled() => {
                    // A normal response tells clients that the entire stream
                    // arrived. Flush our prefix and let them replay stable IDs.
                    self.flush_logs(&mut buffer).await?;
                    return Err(Status::unavailable("shutdown interrupted the log stream"));
                }
                () = &mut flush_deadline, if !buffer.is_empty() => {
                    accepted += self.flush_logs(&mut buffer).await?;
                    text_bytes = 0;
                    continue;
                }
                res = stream.message() => res,
            };
            let msg = match next_msg {
                Ok(Some(msg)) => msg,
                Ok(None) => break,
                Err(err) => {
                    if let Err(flush_err) = self.flush_logs(&mut buffer).await {
                        tracing::warn!(error = %flush_err, "failed to flush interrupted log stream");
                    }
                    return Err(err);
                }
            };
            let id = if msg.id.trim().is_empty() {
                Uuid::now_v7()
            } else {
                parse_id(&msg.id, "log.id")?
            };
            let timestamp = match msg.timestamp {
                Some(ts) => proto_to_datetime(ts).map_err(map_err_to_status)?,
                None => now_utc(),
            };
            let mut entry = LogEntry {
                id,
                flow_run_id: parse_opt_id(msg.flow_run_id, "log.flow_run_id")?,
                task_run_id: parse_opt_id(msg.task_run_id, "log.task_run_id")?,
                level: msg.level,
                message: msg.message,
                logger_name: msg.logger_name,
                timestamp,
            };
            crate::log_hub::normalize_log_entry(
                self.coordinator.storage().backend_name(),
                &mut entry,
            );
            let bytes = entry.level.len() + entry.message.len() + entry.logger_name.len();
            if !buffer.is_empty() && text_bytes + bytes > LOG_BATCH_TEXT_BYTES {
                accepted += self.flush_logs(&mut buffer).await?;
                text_bytes = 0;
            }
            if buffer.is_empty() {
                // Start at the first buffered message. Later entries must not
                // postpone visibility, and idle streams should not wake up.
                flush_deadline
                    .as_mut()
                    .reset(tokio::time::Instant::now() + LOG_FLUSH_INTERVAL);
            }
            text_bytes += bytes;
            buffer.push(entry);

            if buffer.len() >= LOG_BATCH_SIZE || text_bytes >= LOG_BATCH_TEXT_BYTES {
                accepted += self.flush_logs(&mut buffer).await?;
                text_bytes = 0;
            }
        }

        accepted += self.flush_logs(&mut buffer).await?;
        Ok(Response::new(v1::StreamLogsResponse { accepted }))
    }

    async fn subscribe_signals(
        &self,
        request: Request<v1::SubscribeSignalsRequest>,
    ) -> Result<Response<Self::SubscribeSignalsStream>, Status> {
        let flow_run_id: FlowRunId = parse_id(&request.into_inner().flow_run_id, "flow_run_id")?;

        // Subscribe BEFORE inspecting DB state so concurrent cancellation signals are never lost.
        // Own `rx` inside the guard so Drop releases `rx` BEFORE checking `receiver_count() == 0`
        // even if the spawned task is aborted.
        struct SignalCleanupGuard {
            rx: Option<tokio::sync::broadcast::Receiver<v1::ControlSignal>>,
            signals: Arc<crate::signals::SignalHub>,
            flow_run_id: FlowRunId,
        }
        impl Drop for SignalCleanupGuard {
            fn drop(&mut self) {
                self.rx.take();
                self.signals.cleanup_if_unused(self.flow_run_id);
            }
        }

        let mut cleanup_guard = SignalCleanupGuard {
            rx: Some(self.coordinator.signals().subscribe(flow_run_id)),
            signals: self.coordinator.signals().clone(),
            flow_run_id,
        };

        let run = match self
            .coordinator
            .storage()
            .flow_runs()
            .get_flow_run(flow_run_id)
            .await
        {
            Ok(run) => run,
            Err(err) => {
                drop(cleanup_guard);
                return Err(map_err_to_status(err));
            }
        };

        let (tx, stream_rx) = mpsc::channel(32);

        if matches!(run.state_type, StateType::Cancelling | StateType::Cancelled) {
            let initial_signal = v1::ControlSignal {
                signal_id: Uuid::now_v7().to_string(),
                flow_run_id: flow_run_id.to_string(),
                signal_type: "cancel".to_string(),
                reason: run
                    .state_message
                    .unwrap_or_else(|| "flow run already cancelled".to_string()),
                emitted_at: Some(datetime_to_proto(now_utc())),
            };
            let _ = tx.send(Ok(initial_signal)).await;
        }

        let shutdown = self.shutdown.clone();
        tokio::spawn(async move {
            loop {
                let rx = cleanup_guard.rx.as_mut().expect("rx present while alive");
                tokio::select! {
                    () = shutdown.cancelled() => break,
                    () = tx.closed() => break,
                    msg = rx.recv() => {
                        match msg {
                            Ok(signal) => {
                                if tx.send(Ok(signal)).await.is_err() {
                                    break;
                                }
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                        }
                    }
                }
            }
            drop(cleanup_guard);
        });

        Ok(Response::new(ReceiverStream::new(stream_rx)))
    }
}
