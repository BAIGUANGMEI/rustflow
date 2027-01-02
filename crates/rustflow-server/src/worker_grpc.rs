//! `WorkerService` Tonic gRPC server implementation (Hybrid Push+Pull dispatch).

use std::collections::{HashMap, hash_map::Entry};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use rustflow_core::{
    ApplyFlowRunState, DeploymentId, Event, EventId, FlowRun, FlowRunId, RegisterWorker, RunState,
    StateType, WorkerId, now_utc,
};
use rustflow_events::EventIngestor;
use rustflow_proto::convert::datetime_to_proto;
use rustflow_proto::v1;
use rustflow_proto::v1::worker_service_server::WorkerService;
use rustflow_storage::{GpuOwner, StorageBackend, WorkClaim};
use serde_json::json;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status};
use uuid::Uuid;

use crate::grpc::{flow_run_to_proto, map_err_to_status};
use crate::metrics::MetricsRegistry;
use crate::work_hub::WorkNotifyHub;

const DEFAULT_HEARTBEAT_INTERVAL_MS: u64 = 5_000;
const STREAM_PULL_FALLBACK_INTERVAL: Duration = Duration::from_millis(250);
const MAX_WORK_CLAIM_LIMIT: u32 = 1_000;

/// Tonic handler implementing `rustflow.v1.WorkerService`.
#[derive(Clone, Debug)]
pub struct WorkerGrpcService {
    storage: Arc<dyn StorageBackend>,
    work_hub: Arc<WorkNotifyHub>,
    events: Option<Arc<EventIngestor>>,
    metrics: Option<Arc<MetricsRegistry>>,
    shutdown: CancellationToken,
}

impl WorkerGrpcService {
    #[must_use]
    pub fn new(storage: Arc<dyn StorageBackend>, work_hub: Arc<WorkNotifyHub>) -> Self {
        Self {
            storage,
            work_hub,
            events: None,
            metrics: None,
            shutdown: CancellationToken::new(),
        }
    }

    #[must_use]
    pub fn with_shutdown(mut self, shutdown: CancellationToken) -> Self {
        self.shutdown = shutdown;
        self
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

    async fn run_for_infra_event(
        &self,
        flow_run_id: FlowRunId,
        worker_id: Option<WorkerId>,
        session_id: Option<Uuid>,
        expected_version: Option<i64>,
    ) -> Result<FlowRun, Status> {
        let run = self
            .storage
            .flow_runs()
            .get_flow_run(flow_run_id)
            .await
            .map_err(map_err_to_status)?;
        // Older workers omit the session, but still report their worker ID.
        // An anonymous claim can only report on an unowned, dispatched run.
        if run.state_type == StateType::Scheduled
            || run.worker_id != worker_id
            || (session_id.is_some() && run.worker_session_id != session_id)
            || expected_version.is_some_and(|version| version != run.version)
        {
            return Err(Status::failed_precondition(
                "worker/session no longer owns flow run",
            ));
        }
        Ok(run)
    }

    async fn poll_claim(&self, claim: WorkClaim) -> Result<Response<v1::PollWorkResponse>, Status> {
        let pool = self
            .storage
            .work_pools()
            .get_work_pool(claim.work_pool_id)
            .await
            .map_err(map_err_to_status)?;
        if pool.paused {
            return Ok(Response::new(v1::PollWorkResponse {
                assignments: Vec::new(),
            }));
        }
        let template_json =
            serde_json::to_string(&pool.base_job_template).unwrap_or_else(|_| "{}".to_string());

        let runs = self
            .storage
            .flow_runs()
            .claim_work(claim, now_utc())
            .await
            .map_err(map_err_to_status)?;

        let mut assignments = Vec::with_capacity(runs.len());
        let mut last_error = None;
        // Keep metadata only for this batch, including failed reads. A later poll
        // must see a repaired deployment and any changes to the entrypoint.
        let mut sources = HashMap::new();
        for run in runs {
            let source = if let Some(id) = run.deployment_id {
                let result = match sources.entry(id) {
                    Entry::Occupied(entry) => entry.into_mut(),
                    Entry::Vacant(entry) => {
                        entry.insert(AssignmentSource::load(self.storage.as_ref(), id).await)
                    }
                };
                match result {
                    Ok(source) => source.clone(),
                    Err(status) => {
                        requeue_undelivered(
                            self.storage.as_ref(),
                            run,
                            DeliveryFailure::SourceUnavailable,
                        )
                        .await;
                        last_error = Some(status.clone());
                        continue;
                    }
                }
            } else {
                AssignmentSource::default()
            };
            assignments.push(source.assign(run, &template_json));
        }
        // Returning an RPC error discards the entire batch, including any valid claims.
        if assignments.is_empty()
            && let Some(status) = last_error
        {
            return Err(status);
        }

        Ok(Response::new(v1::PollWorkResponse { assignments }))
    }

    async fn emit_event(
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
            tracing::warn!(error = %err, "failed to emit worker domain event");
        }
    }
}

fn gpu_owner(req: v1::GpuClaimRequest) -> Result<GpuOwner, Status> {
    Ok(GpuOwner {
        worker_id: parse_id(&req.worker_id, "worker_id")?,
        session_id: parse_id(&req.session_id, "session_id")?,
        run_id: parse_id(&req.flow_run_id, "flow_run_id")?,
        claim_version: req.claim_version,
    })
}

fn parse_id<T>(raw: &str, field: &str) -> Result<T, Status>
where
    T: FromStr,
    T::Err: std::fmt::Display,
{
    T::from_str(raw).map_err(|err| Status::invalid_argument(format!("invalid {field}: {err}")))
}

fn parse_opt_id<T>(raw: &str, field: &str) -> Result<Option<T>, Status>
where
    T: FromStr,
    T::Err: std::fmt::Display,
{
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    parse_id(trimmed, field).map(Some)
}

#[derive(Clone, Default)]
struct AssignmentSource {
    entrypoint: Option<String>,
    working_dir: Option<String>,
    pull_steps_json: Option<String>,
}

impl AssignmentSource {
    async fn load(storage: &dyn StorageBackend, id: DeploymentId) -> Result<Self, Status> {
        let dep = storage.deployments().get_deployment(id).await.map_err(|err| {
            tracing::warn!(deployment_id = %id, error = %err, "could not load assignment source");
            Status::unavailable(format!("could not prepare deployment {id}"))
        })?;
        let pull_steps_json = (!dep.pull_steps.is_empty())
            .then(|| serde_json::to_string(&dep.pull_steps))
            .transpose()
            .map_err(|_| Status::internal("could not encode deployment pull steps"))?;
        Ok(Self {
            entrypoint: dep.entrypoint,
            working_dir: dep.working_dir,
            pull_steps_json,
        })
    }

    fn assign(self, run: FlowRun, template_json: &str) -> v1::WorkAssignment {
        v1::WorkAssignment {
            flow_run: Some(flow_run_to_proto(run)),
            job_template_json: template_json.to_string(),
            assigned_at: Some(datetime_to_proto(now_utc())),
            entrypoint: self.entrypoint,
            working_dir: self.working_dir,
            pull_steps_json: self.pull_steps_json,
        }
    }
}

enum DeliveryFailure {
    SourceUnavailable,
    StreamClosed,
}

async fn requeue_undelivered(storage: &dyn StorageBackend, run: FlowRun, failure: DeliveryFailure) {
    let (state, reason) = match failure {
        DeliveryFailure::SourceUnavailable => (
            RunState::awaiting_deployment(run.scheduled_start_time),
            "requeued: deployment could not be prepared for delivery",
        ),
        DeliveryFailure::StreamClosed => (
            RunState::scheduled(run.scheduled_start_time),
            "requeued: worker stream closed before delivery",
        ),
    };
    // A concurrent cancellation or a newer claim must win over this failed delivery.
    if let Err(err) = storage
        .flow_runs()
        .apply_flow_run_state(ApplyFlowRunState {
            flow_run_id: run.id,
            expected_version: run.version,
            state: state.with_details(run.state_details).with_message(reason),
            reason: Some(reason.to_string()),
        })
        .await
    {
        tracing::warn!(flow_run_id = %run.id, error = %err, "could not requeue undelivered run");
    }
}

#[tonic::async_trait]
impl WorkerService for WorkerGrpcService {
    type StreamWorkStream = ReceiverStream<Result<v1::WorkAssignment, Status>>;

    async fn register_worker(
        &self,
        request: Request<v1::RegisterWorkerRequest>,
    ) -> Result<Response<v1::RegisterWorkerResponse>, Status> {
        let req = request.into_inner();
        let pool = self
            .storage
            .work_pools()
            .get_work_pool_by_name(&req.work_pool_name)
            .await
            .map_err(map_err_to_status)?
            .ok_or_else(|| {
                Status::not_found(format!("work pool not found: {}", req.work_pool_name))
            })?;

        let mut metadata: serde_json::Value = if req.metadata_json.trim().is_empty() {
            serde_json::Value::Object(serde_json::Map::new())
        } else {
            serde_json::from_str(&req.metadata_json)
                .map_err(|err| Status::invalid_argument(format!("invalid metadata_json: {err}")))?
        };

        if let Some(obj) = metadata.as_object_mut() {
            obj.remove("gpu_inventory");
        }
        let worker = self
            .storage
            .workers()
            .register_worker(
                RegisterWorker {
                    work_pool_id: pool.id,
                    name: req.worker_name,
                    metadata,
                },
                now_utc(),
            )
            .await
            .map_err(map_err_to_status)?;

        Ok(Response::new(v1::RegisterWorkerResponse {
            worker_id: worker.id.to_string(),
            work_pool_id: pool.id.to_string(),
            heartbeat_interval_ms: DEFAULT_HEARTBEAT_INTERVAL_MS,
            session_id: worker.session_id.map(|s| s.to_string()).unwrap_or_default(),
        }))
    }

    async fn activate_gpus(
        &self,
        request: Request<v1::GpuClaimRequest>,
    ) -> Result<Response<v1::GpuClaimResponse>, Status> {
        let owner = gpu_owner(request.into_inner())?;
        if !self
            .storage
            .can_start_flow_run(
                owner.run_id,
                owner.worker_id,
                owner.session_id,
                owner.claim_version,
            )
            .await
            .map_err(map_err_to_status)?
        {
            return Err(Status::failed_precondition(
                "GPU assignment no longer current",
            ));
        }
        let ids = self
            .storage
            .workers()
            .activate_gpus(owner)
            .await
            .map_err(map_err_to_status)?;
        if ids.is_empty() {
            return Err(Status::failed_precondition(
                "GPU claim missing or already activated",
            ));
        }
        Ok(Response::new(v1::GpuClaimResponse { device_uuids: ids }))
    }

    async fn release_gpus(
        &self,
        request: Request<v1::GpuClaimRequest>,
    ) -> Result<Response<v1::GpuClaimResponse>, Status> {
        // A draining session can still prove that its own process exited.
        let owner = gpu_owner(request.into_inner())?;
        let released = self
            .storage
            .workers()
            .release_gpus(owner)
            .await
            .map_err(map_err_to_status)?;
        tracing::info!(run=%owner.run_id,version=owner.claim_version,released,"GPU release acknowledged");
        Ok(Response::new(v1::GpuClaimResponse {
            device_uuids: vec![],
        }))
    }

    async fn heartbeat(
        &self,
        request: Request<v1::HeartbeatRequest>,
    ) -> Result<Response<v1::HeartbeatResponse>, Status> {
        let req = request.into_inner();
        let worker_id: WorkerId = parse_id(&req.worker_id, "worker_id")?;
        let session_id: Option<Uuid> = parse_opt_id(&req.session_id, "session_id")?;
        let now = now_utc();
        let status = if req.status.trim().is_empty() {
            "online".to_string()
        } else {
            req.status
        };
        let inventory = req
            .gpu_inventory_json
            .as_deref()
            .map(|raw| {
                if raw.len() > 128 * 1024 {
                    return Err(Status::invalid_argument("GPU inventory is too large"));
                }
                serde_json::from_str::<Vec<rustflow_core::gpu::GpuDevice>>(raw)
                    .map_err(|_| Status::invalid_argument("invalid GPU inventory"))
            })
            .transpose()?;
        self.storage
            .workers()
            .heartbeat_with_inventory(worker_id, session_id, &status, now, inventory.as_deref())
            .await
            .map_err(map_err_to_status)?;

        Ok(Response::new(v1::HeartbeatResponse {
            acknowledged: true,
            server_time: Some(datetime_to_proto(now)),
        }))
    }

    async fn poll_work(
        &self,
        request: Request<v1::PollWorkRequest>,
    ) -> Result<Response<v1::PollWorkResponse>, Status> {
        let req = request.into_inner();
        let pool_id = parse_id(&req.work_pool_id, "work_pool_id")?;
        let worker_id: Option<WorkerId> = parse_opt_id(&req.worker_id, "worker_id")?;
        let session_id: Option<Uuid> = parse_opt_id(&req.session_id, "session_id")?;
        self.poll_claim(WorkClaim {
            work_pool_id: pool_id,
            deployment_id: None,
            worker_id,
            session_id,
            limit: req.limit.clamp(1, MAX_WORK_CLAIM_LIMIT),
            max_active: None,
        })
        .await
    }

    async fn poll_deployment_work(
        &self,
        request: Request<v1::PollDeploymentWorkRequest>,
    ) -> Result<Response<v1::PollWorkResponse>, Status> {
        let req = request.into_inner();
        if req.limit == 0 || req.max_concurrent == 0 {
            return Err(Status::invalid_argument(
                "limit and max_concurrent must be positive",
            ));
        }
        self.poll_claim(WorkClaim {
            work_pool_id: parse_id(&req.work_pool_id, "work_pool_id")?,
            deployment_id: Some(parse_id(&req.deployment_id, "deployment_id")?),
            worker_id: Some(parse_id(&req.worker_id, "worker_id")?),
            session_id: Some(parse_id(&req.session_id, "session_id")?),
            limit: req.limit.min(MAX_WORK_CLAIM_LIMIT),
            max_active: Some(req.max_concurrent.min(MAX_WORK_CLAIM_LIMIT)),
        })
        .await
    }

    async fn stream_work(
        &self,
        request: Request<v1::StreamWorkRequest>,
    ) -> Result<Response<Self::StreamWorkStream>, Status> {
        let req = request.into_inner();
        let pool_id = parse_id(&req.work_pool_id, "work_pool_id")?;
        let worker_id: Option<WorkerId> = parse_opt_id(&req.worker_id, "worker_id")?;
        let session_id: Option<Uuid> = parse_opt_id(&req.session_id, "session_id")?;
        let _pool = self
            .storage
            .work_pools()
            .get_work_pool(pool_id)
            .await
            .map_err(map_err_to_status)?;
        let native_driver = req.native_gpu_driver;
        let max_concurrent = req.max_concurrent.clamp(1, MAX_WORK_CLAIM_LIMIT);

        let wakeup = self.work_hub.wakeup(pool_id);
        let work_hub = self.work_hub.clone();
        let storage = self.storage.clone();
        let shutdown = self.shutdown.clone();
        // Capacity 1 + reserve-before-claim prevents busy or disconnecting workers from hoarding Pending runs.
        let (tx, rx) = mpsc::channel(1);

        tokio::spawn(async move {
            let mut fallback = false;
            let mut last_full_check = tokio::time::Instant::now();
            loop {
                if shutdown.is_cancelled() || tx.is_closed() {
                    break;
                }

                let permit = tokio::select! {
                    () = shutdown.cancelled() => break,
                    res = tx.reserve() => match res {
                        Ok(p) => p,
                        Err(_) => break,
                    },
                };

                // Register notification waiter before checking paused state / capacity / claiming
                // so wake-ups during DB queries are never missed.
                let notified = wakeup.notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                // Initial, notification and follow-up claims always bypass idle hints.
                // Still check sessions periodically even if a pool stays empty.
                if !fallback
                    || last_full_check.elapsed()
                        >= Duration::from_millis(DEFAULT_HEARTBEAT_INTERVAL_MS)
                    || wakeup.due(storage.as_ref(), pool_id).await
                {
                    last_full_check = tokio::time::Instant::now();
                    let pool = match storage.work_pools().get_work_pool(pool_id).await {
                        Ok(p) => p,
                        Err(err) => {
                            permit.send(Err(map_err_to_status(err)));
                            break;
                        }
                    };
                    let gpu = match rustflow_core::gpu::GpuRequest::from_template(
                        &pool.base_job_template,
                    ) {
                        Ok(gpu) => gpu,
                        Err(err) => {
                            permit.send(Err(map_err_to_status(err)));
                            break;
                        }
                    };
                    let compatible = gpu.is_none()
                        || (worker_id.is_some()
                            && session_id.is_some()
                            && matches!(native_driver.as_str(), "process" | "docker")
                            && native_driver == pool.pool_type);
                    if !pool.paused && compatible {
                        match storage
                            .flow_runs()
                            .claim_native_work(
                                WorkClaim {
                                    work_pool_id: pool_id,
                                    worker_id,
                                    session_id,
                                    limit: 1,
                                    max_active: Some(max_concurrent),
                                    deployment_id: None,
                                },
                                now_utc(),
                                gpu,
                            )
                            .await
                        {
                            Ok(mut runs) if !runs.is_empty() => {
                                let run = runs.remove(0);
                                if !tx.is_closed() && !shutdown.is_cancelled() {
                                    let source = match run.deployment_id {
                                        Some(id) => {
                                            AssignmentSource::load(storage.as_ref(), id).await
                                        }
                                        None => Ok(AssignmentSource::default()),
                                    };
                                    let source = match source {
                                        Ok(source) => source,
                                        Err(status) => {
                                            requeue_undelivered(
                                                storage.as_ref(),
                                                run,
                                                DeliveryFailure::SourceUnavailable,
                                            )
                                            .await;
                                            permit.send(Err(status));
                                            break;
                                        }
                                    };
                                    if !tx.is_closed() && !shutdown.is_cancelled() {
                                        let template_json =
                                            serde_json::to_string(&pool.base_job_template)
                                                .unwrap_or_else(|_| "{}".to_string());
                                        fallback = false;
                                        permit.send(Ok(source.assign(run, &template_json)));
                                        continue;
                                    }
                                }
                                requeue_undelivered(
                                    storage.as_ref(),
                                    run,
                                    DeliveryFailure::StreamClosed,
                                )
                                .await;
                                work_hub.notify_pool(pool_id);
                                break;
                            }
                            Ok(_) => {}
                            Err(err) => {
                                permit.send(Err(map_err_to_status(err)));
                                break;
                            }
                        }
                    }
                }
                drop(permit);
                fallback = tokio::select! {
                    () = shutdown.cancelled() => break,
                    () = tx.closed() => break,
                    () = notified => false,
                    () = tokio::time::sleep(STREAM_PULL_FALLBACK_INTERVAL) => true,
                };
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn report_infra_event(
        &self,
        request: Request<v1::ReportInfraEventRequest>,
    ) -> Result<Response<v1::ReportInfraEventResponse>, Status> {
        let mut req = request.into_inner();
        crate::log_hub::normalize_diagnostic_text(self.storage.backend_name(), &mut req.message);
        let flow_run_id: FlowRunId = parse_id(&req.flow_run_id, "flow_run_id")?;
        let worker_id: Option<WorkerId> = parse_opt_id(&req.worker_id, "worker_id")?;
        let session_id: Option<Uuid> = parse_opt_id(&req.session_id, "session_id")?;
        if worker_id.is_none() && session_id.is_some() {
            return Err(Status::invalid_argument("session_id requires worker_id"));
        }

        match req.event_kind.as_str() {
            "process_cancelled" | "process_failed" | "crashed" => {
                const MAX_CAS_RETRIES: usize = 3;
                let mut last_err = None;
                let mut applied_type: Option<StateType> = None;

                for attempt in 0..MAX_CAS_RETRIES {
                    let run = self
                        .run_for_infra_event(
                            flow_run_id,
                            worker_id,
                            session_id,
                            req.expected_version,
                        )
                        .await?;

                    if run.state_type.is_terminal() || run.state_type == StateType::Paused {
                        applied_type = None;
                        last_err = None;
                        break;
                    }

                    let target_type = if req.event_kind == "process_cancelled"
                        || run.state_type == StateType::Cancelling
                    {
                        StateType::Cancelled
                    } else {
                        StateType::Crashed
                    };
                    let target_state = RunState::new(target_type).with_message(req.message.clone());

                    match self
                        .storage
                        .flow_runs()
                        .transition_with_origin(
                            ApplyFlowRunState {
                                flow_run_id,
                                expected_version: run.version,
                                state: target_state,
                                reason: Some(req.message.clone()),
                            },
                            rustflow_storage::TransitionOrigin::Worker(req.worker_id.clone()),
                        )
                        .await
                    {
                        Ok(_) => {
                            applied_type = Some(target_type);
                            last_err = None;
                            break;
                        }
                        Err(err @ rustflow_core::RustflowError::VersionMismatch { .. })
                            if attempt + 1 < MAX_CAS_RETRIES =>
                        {
                            last_err = Some(err);
                            continue;
                        }
                        Err(err) => return Err(map_err_to_status(err)),
                    }
                }

                if let Some(err) = last_err {
                    return Err(map_err_to_status(err));
                }
                if let Some(target_type) = applied_type
                    && let Some(ref metrics) = self.metrics
                {
                    metrics.inc_flow_run_state(target_type);
                }
            }
            "process_started" | "process_exited" => {
                if req.event_kind == "process_started"
                    && let Some(version) = req.expected_version
                {
                    let (Some(worker), Some(session)) = (worker_id, session_id) else {
                        return Err(Status::invalid_argument(
                            "a versioned start requires worker_id and session_id",
                        ));
                    };
                    if !self
                        .storage
                        .can_start_flow_run(flow_run_id, worker, session, version)
                        .await
                        .map_err(map_err_to_status)?
                    {
                        return Err(Status::failed_precondition(
                            "assignment is no longer current",
                        ));
                    }
                } else {
                    let run = self
                        .run_for_infra_event(
                            flow_run_id,
                            worker_id,
                            session_id,
                            req.expected_version,
                        )
                        .await?;
                    if req.event_kind == "process_started" && run.state_type != StateType::Pending {
                        return Err(Status::failed_precondition("run is no longer pending"));
                    }
                }
                tracing::info!(
                    worker_id = %req.worker_id,
                    %flow_run_id,
                    event_kind = %req.event_kind,
                    message = %req.message,
                    "worker infrastructure event recorded"
                );
                self.emit_event(
                    format!("rustflow.worker.{}", req.event_kind),
                    flow_run_id.to_string(),
                    "flow_run",
                    json!({
                        "worker_id": req.worker_id,
                        "message": req.message,
                    }),
                )
                .await;
            }
            other => {
                tracing::debug!(
                    worker_id = %req.worker_id,
                    %flow_run_id,
                    event_kind = %other,
                    message = %req.message,
                    "ignored unknown infra event kind"
                );
            }
        }

        Ok(Response::new(v1::ReportInfraEventResponse {
            acknowledged: true,
        }))
    }
}
