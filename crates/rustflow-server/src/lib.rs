//! Single-port Axum (HTTP/1.1 + HTTP/2 JSON + SSE + Embedded Web UI) and Tonic (gRPC `h2c`) server for `rustflow`.

pub mod coordinator;
pub mod event_grpc;
pub mod grpc;
pub mod http;
pub mod metrics;
pub mod openapi;
pub mod signals;
pub mod work_hub;
pub mod worker_grpc;

use std::sync::Arc;

use axum::Router;
use rustflow_core::{Result, RustflowError};
use rustflow_events::{AutomationEngine, DefaultActionExecutor, EventIngestor};
use rustflow_messaging::{EventBroker, InMemoryBroker};
use rustflow_orchestration::RulePipeline;
use rustflow_proto::v1::event_service_server::EventServiceServer;
use rustflow_proto::v1::orchestration_service_server::OrchestrationServiceServer;
use rustflow_proto::v1::worker_service_server::WorkerServiceServer;
use rustflow_services::{LeaseReaperService, ReaperConfig, SchedulerConfig, SchedulerService};
use rustflow_storage::StorageBackend;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tonic::service::Routes;

pub use coordinator::OrchestrationCoordinator;
pub use event_grpc::EventGrpcService;
pub use grpc::OrchestrationGrpcService;
pub use metrics::MetricsRegistry;
pub use signals::SignalHub;
pub use work_hub::WorkNotifyHub;
pub use worker_grpc::WorkerGrpcService;

const DEFAULT_IN_MEMORY_CAPACITY: usize = 4_096;

/// Shared server dependencies assembled once at startup.
#[derive(Clone, Debug)]
pub struct ServerState {
    pub storage: Arc<dyn StorageBackend>,
    pub pipeline: Arc<RulePipeline>,
    pub signals: Arc<SignalHub>,
    pub work_hub: Arc<WorkNotifyHub>,
    pub broker: Arc<dyn EventBroker>,
    pub events: Arc<EventIngestor>,
    pub metrics: Arc<MetricsRegistry>,
    pub start_background_services: bool,
    pub scheduler_config: SchedulerConfig,
    pub reaper_config: ReaperConfig,
}

impl ServerState {
    #[must_use]
    pub fn new(storage: Arc<dyn StorageBackend>) -> Self {
        let metrics = Arc::new(MetricsRegistry::new());
        let broker: Arc<dyn EventBroker> =
            Arc::new(InMemoryBroker::new(DEFAULT_IN_MEMORY_CAPACITY));
        let metrics_hook = metrics.clone();
        let events = Arc::new(
            EventIngestor::new(storage.clone(), broker.clone())
                .with_ingested_hook(Arc::new(move |n| metrics_hook.inc_events_ingested(n))),
        );
        Self {
            storage,
            pipeline: Arc::new(RulePipeline::default_pipeline()),
            signals: Arc::new(SignalHub::new()),
            work_hub: Arc::new(WorkNotifyHub::new()),
            broker,
            events,
            metrics,
            start_background_services: true,
            scheduler_config: SchedulerConfig::default(),
            reaper_config: ReaperConfig::default(),
        }
    }

    #[must_use]
    pub fn with_broker(mut self, broker: Arc<dyn EventBroker>) -> Self {
        let metrics_hook = self.metrics.clone();
        self.events = Arc::new(
            EventIngestor::new(self.storage.clone(), broker.clone())
                .with_ingested_hook(Arc::new(move |n| metrics_hook.inc_events_ingested(n))),
        );
        self.broker = broker;
        self
    }

    #[must_use]
    pub fn with_pipeline(mut self, pipeline: Arc<RulePipeline>) -> Self {
        self.pipeline = pipeline;
        self
    }

    #[must_use]
    pub fn with_background_services(mut self, enabled: bool) -> Self {
        self.start_background_services = enabled;
        self
    }

    #[must_use]
    pub fn with_scheduler_config(mut self, config: SchedulerConfig) -> Self {
        self.scheduler_config = config;
        self
    }

    #[must_use]
    pub fn with_reaper_config(mut self, config: ReaperConfig) -> Self {
        self.reaper_config = config;
        self
    }

    #[must_use]
    pub fn coordinator(&self) -> OrchestrationCoordinator {
        OrchestrationCoordinator::new(
            self.storage.clone(),
            self.pipeline.clone(),
            self.signals.clone(),
        )
        .with_events(self.events.clone())
        .with_metrics(self.metrics.clone())
    }
}

/// Builds the multiplexed Axum + Tonic router listening on a single TCP port.
pub fn build_router(state: ServerState) -> Router {
    build_router_with_shutdown(state, CancellationToken::new())
}

/// Builds the multiplexed Axum + Tonic router wired to `shutdown` so long-lived
/// SSE and gRPC streams terminate promptly on graceful shutdown.
pub fn build_router_with_shutdown(state: ServerState, shutdown: CancellationToken) -> Router {
    let coordinator = state.coordinator();
    let http_router = http::build_http_router(
        coordinator.clone(),
        state.work_hub.clone(),
        state.broker.clone(),
        state.events.clone(),
        state.metrics.clone(),
        shutdown.child_token(),
    );

    let mut routes = Routes::builder();
    routes.add_service(OrchestrationServiceServer::new(
        OrchestrationGrpcService::new(coordinator, state.work_hub.clone())
            .with_shutdown(shutdown.child_token()),
    ));
    routes.add_service(WorkerServiceServer::new(
        WorkerGrpcService::new(state.storage, state.work_hub)
            .with_events(state.events.clone())
            .with_metrics(state.metrics)
            .with_shutdown(shutdown.child_token()),
    ));
    routes.add_service(EventServiceServer::new(
        EventGrpcService::new(state.events, state.broker).with_shutdown(shutdown),
    ));
    let grpc_router = routes.routes().prepare().into_axum_router();

    http_router.merge(grpc_router)
}

/// Serves gRPC (`OrchestrationService` + `WorkerService` + `EventService`), HTTP/JSON, SSE,
/// Prometheus `/metrics`, and the embedded Web UI on `listener` until `shutdown` is cancelled.
pub async fn serve(
    listener: TcpListener,
    state: ServerState,
    shutdown: CancellationToken,
) -> Result<()> {
    let bg_tasks = if state.start_background_services {
        let notify_hub = state.work_hub.clone();
        let scheduler = SchedulerService::new(state.storage.clone(), state.scheduler_config)
            .with_work_notifier(Arc::new(move |pool_id| notify_hub.notify_pool(pool_id)));
        let reaper = LeaseReaperService::new(state.storage.clone(), state.reaper_config);

        let action_work_hub = state.work_hub.clone();
        let action_signals = state.signals.clone();
        let executor = Arc::new(
            DefaultActionExecutor::new(state.storage.clone())
                .with_work_notifier(Arc::new(move |pool_id| {
                    action_work_hub.notify_pool(pool_id)
                }))
                .with_cancel_handler(Arc::new(move |flow_run_id, reason| {
                    let signal = rustflow_proto::v1::ControlSignal {
                        signal_id: uuid::Uuid::now_v7().to_string(),
                        flow_run_id: flow_run_id.to_string(),
                        signal_type: "cancel".to_string(),
                        reason,
                        emitted_at: Some(rustflow_proto::convert::datetime_to_proto(
                            rustflow_core::now_utc(),
                        )),
                    };
                    action_signals.publish(flow_run_id, signal);
                })),
        );
        let auto_metrics = state.metrics.clone();
        let automation_engine =
            AutomationEngine::new(state.storage.clone(), state.broker.clone(), executor)
                .with_triggered_hook(Arc::new(move || auto_metrics.inc_automations_triggered()));

        let sched_handle = tokio::spawn(scheduler.run(shutdown.child_token()));
        let reaper_handle = tokio::spawn(reaper.run(shutdown.child_token()));
        let auto_handle = tokio::spawn(automation_engine.run(shutdown.child_token()));
        Some((sched_handle, reaper_handle, auto_handle))
    } else {
        None
    };

    let router = build_router_with_shutdown(state, shutdown.child_token());
    let serve_result = axum::serve(listener, router)
        .with_graceful_shutdown(shutdown.cancelled_owned())
        .await
        .map_err(|err| RustflowError::Internal(format!("server error: {err}")));

    if let Some((sched_handle, reaper_handle, auto_handle)) = bg_tasks {
        let _ = sched_handle.await;
        let _ = reaper_handle.await;
        let _ = auto_handle.await;
    }

    serve_result
}
