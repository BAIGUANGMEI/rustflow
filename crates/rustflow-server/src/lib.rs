//! Single-port Axum (HTTP/1.1 + HTTP/2 JSON) and Tonic (gRPC `h2c`) server for `rustflow`.

pub mod coordinator;
pub mod grpc;
pub mod http;
pub mod signals;

use std::sync::Arc;

use axum::Router;
use rustflow_core::{Result, RustflowError};
use rustflow_orchestration::RulePipeline;
use rustflow_proto::v1::orchestration_service_server::OrchestrationServiceServer;
use rustflow_storage::StorageBackend;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tonic::service::Routes;

pub use coordinator::OrchestrationCoordinator;
pub use grpc::OrchestrationGrpcService;
pub use signals::SignalHub;

/// Shared server dependencies assembled once at startup.
#[derive(Clone, Debug)]
pub struct ServerState {
    pub storage: Arc<dyn StorageBackend>,
    pub pipeline: Arc<RulePipeline>,
    pub signals: Arc<SignalHub>,
}

impl ServerState {
    #[must_use]
    pub fn new(storage: Arc<dyn StorageBackend>) -> Self {
        Self {
            storage,
            pipeline: Arc::new(RulePipeline::default_pipeline()),
            signals: Arc::new(SignalHub::new()),
        }
    }

    #[must_use]
    pub fn with_pipeline(mut self, pipeline: Arc<RulePipeline>) -> Self {
        self.pipeline = pipeline;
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
    let http_router = http::build_http_router(coordinator.clone());
    let grpc_router = Routes::new(OrchestrationServiceServer::new(
        OrchestrationGrpcService::new(coordinator),
    ))
    .prepare()
    .into_axum_router();

    http_router.merge(grpc_router)
}

/// Serves both gRPC and HTTP/JSON on `listener` until `shutdown` is cancelled.
pub async fn serve(
    listener: TcpListener,
    state: ServerState,
    shutdown: CancellationToken,
) -> Result<()> {
    let router = build_router(state);
    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown.cancelled_owned())
        .await
        .map_err(|err| RustflowError::Internal(format!("server error: {err}")))
}
