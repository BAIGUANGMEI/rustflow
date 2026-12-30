//! Single-port Axum (HTTP/1.1 + HTTP/2 JSON) and Tonic (gRPC `h2c`) server for `rustflow`.

pub mod coordinator;
pub mod grpc;
pub mod http;
pub mod signals;
pub mod work_hub;
pub mod worker_grpc;

use std::sync::Arc;

use axum::Router;
use rustflow_core::{Result, RustflowError};
use rustflow_orchestration::RulePipeline;
use rustflow_proto::v1::orchestration_service_server::OrchestrationServiceServer;
use rustflow_proto::v1::worker_service_server::WorkerServiceServer;
use rustflow_services::{LeaseReaperService, ReaperConfig, SchedulerConfig, SchedulerService};
use rustflow_storage::StorageBackend;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tonic::service::Routes;

pub use coordinator::OrchestrationCoordinator;
pub use grpc::OrchestrationGrpcService;
pub use signals::SignalHub;
pub use work_hub::WorkNotifyHub;
pub use worker_grpc::WorkerGrpcService;

/// Shared server dependencies assembled once at startup.
#[derive(Clone, Debug)]
pub struct ServerState {
    pub storage: Arc<dyn StorageBackend>,
    pub pipeline: Arc<RulePipeline>,
    pub signals: Arc<SignalHub>,
    pub work_hub: Arc<WorkNotifyHub>,
    pub start_background_services: bool,
    pub scheduler_config: SchedulerConfig,
    pub reaper_config: ReaperConfig,
}

impl ServerState {
    #[must_use]
    pub fn new(storage: Arc<dyn StorageBackend>) -> Self {
        Self {
            storage,
            pipeline: Arc::new(RulePipeline::default_pipeline()),
            signals: Arc::new(SignalHub::new()),
            work_hub: Arc::new(WorkNotifyHub::new()),
            start_background_services: true,
            scheduler_config: SchedulerConfig::default(),
            reaper_config: ReaperConfig::default(),
        }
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
    }
}

/// Builds the multiplexed Axum + Tonic router listening on a single TCP port.
pub fn build_router(state: ServerState) -> Router {
    let coordinator = state.coordinator();
    let http_router = http::build_http_router(coordinator.clone(), state.work_hub.clone());

    let mut routes = Routes::builder();
    routes.add_service(OrchestrationServiceServer::new(
        OrchestrationGrpcService::new(coordinator, state.work_hub.clone()),
    ));
    routes.add_service(WorkerServiceServer::new(WorkerGrpcService::new(
        state.storage,
        state.work_hub,
    )));
    let grpc_router = routes.routes().prepare().into_axum_router();

    http_router.merge(grpc_router)
}

/// Serves gRPC (`OrchestrationService` + `WorkerService`) and HTTP/JSON on `listener`
/// until `shutdown` is cancelled, cleanly draining background services.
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

        let sched_handle = tokio::spawn(scheduler.run(shutdown.child_token()));
        let reaper_handle = tokio::spawn(reaper.run(shutdown.child_token()));
        Some((sched_handle, reaper_handle))
    } else {
        None
    };

    let router = build_router(state);
    let serve_result = axum::serve(listener, router)
        .with_graceful_shutdown(shutdown.cancelled_owned())
        .await
        .map_err(|err| RustflowError::Internal(format!("server error: {err}")));

    if let Some((sched_handle, reaper_handle)) = bg_tasks {
        let _ = sched_handle.await;
        let _ = reaper_handle.await;
    }

    serve_result
}
