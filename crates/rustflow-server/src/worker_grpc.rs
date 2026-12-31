//! `WorkerService` Tonic gRPC server implementation (Hybrid Push+Pull dispatch).

use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use rustflow_core::{
    ApplyFlowRunState, Event, EventId, FlowRun, FlowRunId, RegisterWorker, RunState, StateType,
    WorkerId, now_utc,
};
use rustflow_events::EventIngestor;
use rustflow_proto::convert::datetime_to_proto;
use rustflow_proto::v1;
use rustflow_proto::v1::worker_service_server::WorkerService;
use rustflow_storage::StorageBackend;
use serde_json::json;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status};

use crate::grpc::{flow_run_to_proto, map_err_to_status};
use crate::metrics::MetricsRegistry;
use crate::work_hub::WorkNotifyHub;

const DEFAULT_HEARTBEAT_INTERVAL_MS: u64 = 5_000;
const STREAM_PULL_FALLBACK_INTERVAL: Duration = Duration::from_millis(250);
const MAX_WORK_CLAIM_LIMIT: u32 = 1_000;

/// Tonic handler implementing all 5 RPCs of `rustflow.v1.WorkerService`.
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

fn parse_id<T>(raw: &str, field: &str) -> Result<T, Status>
where
    T: FromStr,
    T::Err: std::fmt::Display,
{
    T::from_str(raw).map_err(|err| Status::invalid_argument(format!("invalid {field}: {err}")))
}

async fn build_work_assignment(
    storage: &dyn StorageBackend,
    run: FlowRun,
    template_json: &str,
) -> v1::WorkAssignment {
    let (entrypoint, working_dir, pull_steps_json) = if let Some(dep_id) = run.deployment_id {
        match storage.deployments().get_deployment(dep_id).await {
            Ok(dep) => {
                let pull_json = (!dep.pull_steps.is_empty())
                    .then(|| serde_json::to_string(&dep.pull_steps).ok())
                    .flatten();
                (dep.entrypoint, dep.working_dir, pull_json)
            }
            Err(_) => (None, None, None),
        }
    } else {
        (None, None, None)
    };
    v1::WorkAssignment {
        flow_run: Some(flow_run_to_proto(run)),
        job_template_json: template_json.to_string(),
        assigned_at: Some(datetime_to_proto(now_utc())),
        entrypoint,
        working_dir,
        pull_steps_json,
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

        let metadata: serde_json::Value = if req.metadata_json.trim().is_empty() {
            serde_json::Value::Object(serde_json::Map::new())
        } else {
            serde_json::from_str(&req.metadata_json)
                .map_err(|err| Status::invalid_argument(format!("invalid metadata_json: {err}")))?
        };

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
        }))
    }

    async fn heartbeat(
        &self,
        request: Request<v1::HeartbeatRequest>,
    ) -> Result<Response<v1::HeartbeatResponse>, Status> {
        let req = request.into_inner();
        let worker_id: WorkerId = parse_id(&req.worker_id, "worker_id")?;
        let now = now_utc();
        let status = if req.status.trim().is_empty() {
            "online".to_string()
        } else {
            req.status
        };
        let _ = self
            .storage
            .workers()
            .heartbeat_worker(worker_id, &status, now)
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
        let pool = self
            .storage
            .work_pools()
            .get_work_pool(pool_id)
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
            .claim_pending_flow_runs(pool_id, req.limit.clamp(1, MAX_WORK_CLAIM_LIMIT), now_utc())
            .await
            .map_err(map_err_to_status)?;

        let mut assignments = Vec::with_capacity(runs.len());
        for run in runs {
            assignments
                .push(build_work_assignment(self.storage.as_ref(), run, &template_json).await);
        }

        Ok(Response::new(v1::PollWorkResponse { assignments }))
    }

    async fn stream_work(
        &self,
        request: Request<v1::StreamWorkRequest>,
    ) -> Result<Response<Self::StreamWorkStream>, Status> {
        let req = request.into_inner();
        let pool_id = parse_id(&req.work_pool_id, "work_pool_id")?;
        let _pool = self
            .storage
            .work_pools()
            .get_work_pool(pool_id)
            .await
            .map_err(map_err_to_status)?;
        let batch_limit = req.max_concurrent.clamp(1, MAX_WORK_CLAIM_LIMIT);

        let notify = self.work_hub.notifier(pool_id);
        let storage = self.storage.clone();
        let shutdown = self.shutdown.clone();
        let (tx, rx) = mpsc::channel(batch_limit.max(8) as usize);

        tokio::spawn(async move {
            loop {
                if shutdown.is_cancelled() || tx.is_closed() {
                    break;
                }

                // Register notification waiter before checking paused state / claiming so wake-ups
                // during DB queries are never missed.
                let notified = notify.notified();
                let pool = match storage.work_pools().get_work_pool(pool_id).await {
                    Ok(p) => p,
                    Err(err) => {
                        let _ = tx.send(Err(map_err_to_status(err))).await;
                        break;
                    }
                };
                if !pool.paused {
                    let template_json = serde_json::to_string(&pool.base_job_template)
                        .unwrap_or_else(|_| "{}".to_string());
                    match storage
                        .flow_runs()
                        .claim_pending_flow_runs(pool_id, batch_limit, now_utc())
                        .await
                    {
                        Ok(runs) if !runs.is_empty() => {
                            for run in runs {
                                let assignment =
                                    build_work_assignment(storage.as_ref(), run, &template_json)
                                        .await;
                                if tx.send(Ok(assignment)).await.is_err() {
                                    return;
                                }
                            }
                            continue;
                        }
                        Ok(_) => {}
                        Err(err) => {
                            let _ = tx.send(Err(map_err_to_status(err))).await;
                            break;
                        }
                    }
                }

                tokio::select! {
                    () = shutdown.cancelled() => break,
                    () = tx.closed() => break,
                    () = notified => {}
                    () = tokio::time::sleep(STREAM_PULL_FALLBACK_INTERVAL) => {}
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn report_infra_event(
        &self,
        request: Request<v1::ReportInfraEventRequest>,
    ) -> Result<Response<v1::ReportInfraEventResponse>, Status> {
        let req = request.into_inner();
        let flow_run_id: FlowRunId = parse_id(&req.flow_run_id, "flow_run_id")?;

        match req.event_kind.as_str() {
            "process_cancelled" => {
                let run = self
                    .storage
                    .flow_runs()
                    .get_flow_run(flow_run_id)
                    .await
                    .map_err(map_err_to_status)?;
                if !run.state_type.is_terminal() {
                    let cancelled = RunState::cancelled().with_message(req.message.clone());
                    let _ = self
                        .storage
                        .flow_runs()
                        .apply_flow_run_state(ApplyFlowRunState {
                            flow_run_id,
                            expected_version: run.version,
                            state: cancelled,
                            reason: Some(req.message.clone()),
                        })
                        .await
                        .map_err(map_err_to_status)?;
                    if let Some(ref metrics) = self.metrics {
                        metrics.inc_flow_run_state(StateType::Cancelled);
                    }
                    self.emit_event(
                        "rustflow.flow-run.cancelled".to_string(),
                        flow_run_id.to_string(),
                        "flow_run",
                        json!({
                            "worker_id": req.worker_id,
                            "message": req.message,
                        }),
                    )
                    .await;
                }
            }
            "process_failed" | "crashed" => {
                let run = self
                    .storage
                    .flow_runs()
                    .get_flow_run(flow_run_id)
                    .await
                    .map_err(map_err_to_status)?;
                if !run.state_type.is_terminal() {
                    let target_type = if run.state_type == StateType::Cancelling {
                        StateType::Cancelled
                    } else {
                        StateType::Crashed
                    };
                    let target_state = RunState::new(target_type).with_message(req.message.clone());
                    let _ = self
                        .storage
                        .flow_runs()
                        .apply_flow_run_state(ApplyFlowRunState {
                            flow_run_id,
                            expected_version: run.version,
                            state: target_state,
                            reason: Some(req.message.clone()),
                        })
                        .await
                        .map_err(map_err_to_status)?;
                    if let Some(ref metrics) = self.metrics {
                        metrics.inc_flow_run_state(target_type);
                    }
                    self.emit_event(
                        format!("rustflow.flow-run.{}", target_type.as_str()),
                        flow_run_id.to_string(),
                        "flow_run",
                        json!({
                            "worker_id": req.worker_id,
                            "message": req.message,
                        }),
                    )
                    .await;
                }
            }
            "process_started" | "process_exited" => {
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
