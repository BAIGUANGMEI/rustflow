//! Single-port Axum (HTTP/1.1 + HTTP/2 JSON + SSE + Embedded Web UI) and Tonic (gRPC `h2c`) server for `rustflow`.

mod assets;
pub mod auth;
mod checkpoints;
pub mod coordinator;
pub mod event_grpc;
pub mod grpc;
pub mod http;
pub mod http_m7;
pub mod log_hub;
pub mod metrics;
pub mod openapi;
mod resume;
pub mod secrets;
pub mod signals;
mod telemetry;
mod waits;
pub mod work_hub;
pub mod worker_grpc;

use std::str::FromStr;
use std::sync::Arc;

use axum::Router;
use futures_util::StreamExt;
use rustflow_core::{
    BasicUserConfig, FlowRunId, Result, RustflowError, ScopedApiKeyConfig, ServerRole,
};
use rustflow_events::{AutomationEngine, DefaultActionExecutor, EventIngestor};
use rustflow_messaging::{EventBroker, InMemoryBroker};
use rustflow_orchestration::RulePipeline;
use rustflow_proto::v1::event_service_server::EventServiceServer;
use rustflow_proto::v1::orchestration_service_server::OrchestrationServiceServer;
use rustflow_proto::v1::worker_service_server::WorkerServiceServer;
use rustflow_services::{LeaseReaperService, SchedulerService};
use rustflow_storage::StorageBackend;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tonic::service::Routes;

pub use auth::{ApiAuth, AuthPrincipal, GrpcAuthInterceptor};
pub use coordinator::OrchestrationCoordinator;
pub use event_grpc::EventGrpcService;
pub use grpc::OrchestrationGrpcService;
pub use log_hub::LogHub;
pub use metrics::MetricsRegistry;
pub use rustflow_services::{ReaperConfig, SchedulerConfig};
pub use secrets::SecretCipher;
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
    pub log_hub: Arc<LogHub>,
    pub broker: Arc<dyn EventBroker>,
    pub events: Arc<EventIngestor>,
    pub metrics: Arc<MetricsRegistry>,
    pub trace_provider: Option<opentelemetry_sdk::trace::SdkTracerProvider>,
    pub start_background_services: bool,
    pub role: ServerRole,
    pub require_auth: bool,
    pub strict_workspace_isolation: bool,
    pub api_keys: Vec<String>,
    pub scoped_keys: Vec<ScopedApiKeyConfig>,
    pub basic_auth: Vec<BasicUserConfig>,
    pub secret_key: Option<String>,
    pub webhook_secrets: std::collections::BTreeMap<String, String>,
    pub allow_unauthenticated_webhooks: bool,
    pub allow_private_webhooks: bool,
    pub scheduler_config: SchedulerConfig,
    pub scheduler_sharding: bool,
    pub reaper_config: ReaperConfig,
    pub graceful_shutdown_timeout: std::time::Duration,
}

impl ServerState {
    #[must_use]
    pub fn new(storage: Arc<dyn StorageBackend>) -> Self {
        let metrics = Arc::new(MetricsRegistry::new());
        let broker: Arc<dyn EventBroker> =
            Arc::new(InMemoryBroker::new(DEFAULT_IN_MEMORY_CAPACITY));
        let failures = metrics.clone();
        let metrics_hook = metrics.clone();
        let events = Arc::new(
            EventIngestor::new(storage.clone(), broker.clone())
                .with_failure_hook(Arc::new(move || failures.inc_publish_failures()))
                .with_ingested_hook(Arc::new(move |n| metrics_hook.inc_events_ingested(n))),
        );
        Self {
            storage,
            pipeline: Arc::new(RulePipeline::default_pipeline()),
            signals: Arc::new(SignalHub::new()),
            work_hub: Arc::new(WorkNotifyHub::new()),
            log_hub: Arc::new(LogHub::default()),
            broker,
            events,
            metrics,
            trace_provider: None,
            start_background_services: true,
            role: ServerRole::All,
            require_auth: false,
            strict_workspace_isolation: false,
            api_keys: Vec::new(),
            scoped_keys: Vec::new(),
            basic_auth: Vec::new(),
            secret_key: None,
            webhook_secrets: std::collections::BTreeMap::new(),
            allow_unauthenticated_webhooks: false,
            allow_private_webhooks: false,
            scheduler_config: SchedulerConfig::default(),
            scheduler_sharding: false,
            reaper_config: ReaperConfig::default(),
            graceful_shutdown_timeout: std::time::Duration::from_secs(30),
        }
    }

    #[must_use]
    pub fn with_broker(mut self, broker: Arc<dyn EventBroker>) -> Self {
        let failures = self.metrics.clone();
        let metrics_hook = self.metrics.clone();
        self.events = Arc::new(
            EventIngestor::new(self.storage.clone(), broker.clone())
                .with_failure_hook(Arc::new(move || failures.inc_publish_failures()))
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
        self.role = if enabled {
            ServerRole::All
        } else {
            ServerRole::Api
        };
        self
    }

    #[must_use]
    pub fn with_role(mut self, role: ServerRole) -> Self {
        self.role = role;
        self.start_background_services = role.runs_background();
        self
    }

    #[must_use]
    pub fn with_api_keys(mut self, api_keys: Vec<String>) -> Self {
        self.api_keys = api_keys;
        self
    }

    #[must_use]
    pub fn with_scoped_keys(mut self, scoped_keys: Vec<ScopedApiKeyConfig>) -> Self {
        self.scoped_keys = scoped_keys;
        self
    }

    #[must_use]
    pub fn with_basic_auth(mut self, basic_auth: Vec<BasicUserConfig>) -> Self {
        self.basic_auth = basic_auth;
        self
    }

    #[must_use]
    pub fn with_secret_key(mut self, secret_key: Option<String>) -> Self {
        self.secret_key = secret_key;
        self
    }

    #[must_use]
    pub fn with_allow_private_webhooks(mut self, allow: bool) -> Self {
        self.allow_private_webhooks = allow;
        self
    }

    #[must_use]
    pub fn with_require_auth(mut self, require: bool) -> Self {
        self.require_auth = require;
        self
    }

    #[must_use]
    pub fn with_strict_workspace_isolation(mut self, strict: bool) -> Self {
        self.strict_workspace_isolation = strict;
        self
    }

    #[must_use]
    pub fn with_webhook_secrets(
        mut self,
        secrets: std::collections::BTreeMap<String, String>,
    ) -> Self {
        self.webhook_secrets = secrets;
        self
    }

    #[must_use]
    pub fn with_allow_unauthenticated_webhooks(mut self, allow: bool) -> Self {
        self.allow_unauthenticated_webhooks = allow;
        self
    }

    /// Configures batched OTLP/gRPC spans only when a collector is supplied.
    pub fn with_otlp_endpoint(mut self, endpoint: Option<&str>) -> Result<Self> {
        self.trace_provider = endpoint
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(telemetry::provider)
            .transpose()?;
        Ok(self)
    }

    #[must_use]
    pub fn with_scheduler_sharding(mut self, enabled: bool) -> Self {
        self.scheduler_sharding = enabled;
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
    pub fn with_graceful_shutdown_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.graceful_shutdown_timeout = timeout;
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
    let request_metrics = (
        state.metrics.clone(),
        state
            .trace_provider
            .as_ref()
            .map(telemetry::ServerTracer::new),
    );
    let coordinator = state.coordinator();
    let auth = ApiAuth::new(state.api_keys.clone())
        .with_scoped_keys(state.scoped_keys.clone())
        .with_basic_auth(state.basic_auth.clone())
        .with_require_auth(state.require_auth)
        .with_strict_workspace_isolation(state.strict_workspace_isolation)
        .with_storage(state.storage.clone());
    let cipher = SecretCipher::from_optional_key(state.secret_key.as_deref());
    let http_router = http::build_http_router(
        http::HttpState {
            coordinator: coordinator.clone(),
            work_hub: state.work_hub.clone(),
            log_hub: state.log_hub.clone(),
            broker: state.broker.clone(),
            events: state.events.clone(),
            metrics: state.metrics.clone(),
            cipher,
            auth: auth.clone(),
            webhook_secrets: Arc::new(state.webhook_secrets.clone()),
            allow_unauthenticated_webhooks: state.allow_unauthenticated_webhooks,
            shutdown: shutdown.child_token(),
        },
        auth.clone(),
    );

    let mut routes = Routes::builder();
    routes.add_service(OrchestrationServiceServer::new(
        OrchestrationGrpcService::new(coordinator, state.work_hub.clone())
            .with_log_hub(state.log_hub.clone())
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
    let grpc_router = routes.routes().prepare().into_axum_router().route_layer(
        axum::middleware::from_fn_with_state(auth, auth::grpc_auth_middleware),
    );

    http_router
        .merge(grpc_router)
        .layer(axum::middleware::from_fn_with_state(
            request_metrics,
            measure_request,
        ))
}

async fn measure_request(
    axum::extract::State((metrics, tracer)): axum::extract::State<(
        Arc<MetricsRegistry>,
        Option<telemetry::ServerTracer>,
    )>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let grpc = request
        .headers()
        .get(axum::http::header::CONTENT_TYPE)
        .is_some_and(|v| v.as_bytes().starts_with(b"application/grpc"));
    let histogram = if grpc {
        &metrics.grpc_latency
    } else {
        &metrics.http_latency
    };
    let start = std::time::Instant::now();
    let span = tracer.map(|t| t.start(&request, grpc));
    let response = next.run(request).await;
    histogram.observe(start.elapsed());
    if let Some(span) = span {
        telemetry::finish(span, &response);
    }
    response
}

fn spawn_background_services(
    state: &ServerState,
    shutdown: &CancellationToken,
) -> Vec<tokio::task::JoinHandle<()>> {
    let notify_hub = state.work_hub.clone();
    let sched_signals = state.signals.clone();
    let cancel_cb: Arc<dyn Fn(rustflow_core::FlowRunId, String) + Send + Sync> =
        Arc::new(move |flow_run_id, reason| {
            let signal = rustflow_proto::v1::ControlSignal {
                signal_id: uuid::Uuid::now_v7().to_string(),
                flow_run_id: flow_run_id.to_string(),
                signal_type: "cancel".to_string(),
                reason: reason.clone(),
                emitted_at: Some(rustflow_proto::convert::datetime_to_proto(
                    rustflow_core::now_utc(),
                )),
            };
            sched_signals.publish(flow_run_id, signal);
        });
    let scheduler = SchedulerService::new(state.storage.clone(), state.scheduler_config)
        .with_sharding(state.scheduler_sharding)
        .with_work_notifier(Arc::new(move |pool_id| notify_hub.notify_pool(pool_id)))
        .with_cancel_notifier(cancel_cb.clone());
    let reaper_notify_hub = state.work_hub.clone();
    let reaper_metrics = state.metrics.clone();
    let reaper = LeaseReaperService::new(state.storage.clone(), state.reaper_config)
        .with_work_notifier(Arc::new(move |pool_id| {
            reaper_notify_hub.notify_pool(pool_id)
        }))
        .with_state_change_hook(Arc::new(move |_, to_state, _| {
            reaper_metrics.inc_flow_run_state(to_state);
        }));

    let action_work_hub = state.work_hub.clone();
    let executor = Arc::new(
        DefaultActionExecutor::new(state.storage.clone())
            .with_allow_private_networks(state.allow_private_webhooks)
            .with_work_notifier(Arc::new(move |pool_id| {
                action_work_hub.notify_pool(pool_id)
            }))
            .with_cancel_handler(cancel_cb),
    );
    let action_handle = tokio::spawn(rustflow_events::run_action_worker(
        state.storage.clone(),
        executor.clone(),
        shutdown.child_token(),
    ));
    let auto_metrics = state.metrics.clone();
    let automation_engine =
        AutomationEngine::new(state.storage.clone(), state.broker.clone(), executor)
            .with_durable_inbox()
            .with_triggered_hook(Arc::new(move || auto_metrics.inc_automations_triggered()));

    let sched_handle = tokio::spawn(scheduler.run(shutdown.child_token()));
    let reaper_handle = tokio::spawn(reaper.run(shutdown.child_token()));
    let auto_shutdown = shutdown.child_token();
    let auto_handle = tokio::spawn(async move {
        if let Err(err) = automation_engine.run(auto_shutdown).await {
            tracing::error!(error = %err, "automation engine exited with error");
        }
    });
    let wait_handle = tokio::spawn(waits::wake_loop(
        state.metrics.clone(),
        state.storage.clone(),
        state.work_hub.clone(),
        shutdown.child_token(),
    ));
    vec![
        sched_handle,
        reaper_handle,
        auto_handle,
        action_handle,
        wait_handle,
    ]
}

fn spawn_cancel_relay(
    broker: Arc<dyn EventBroker>,
    signals: Arc<SignalHub>,
    shutdown: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut delay = std::time::Duration::from_millis(250);
        loop {
            let opened = tokio::select! {
                ()=shutdown.cancelled()=>return,
                result=broker.subscribe()=>result,
            };
            match opened {
                Ok(mut sub) => {
                    delay = std::time::Duration::from_millis(250);
                    loop {
                        tokio::select! {
                            () = shutdown.cancelled() => return,
                            maybe_ev = sub.next() => {
                                match maybe_ev {
                                    Some(ev) if ev.name == "rustflow.flow-run.cancelling" => {
                                        if let Ok(flow_run_id) = FlowRunId::from_str(&ev.resource_id) {
                                            let reason = ev
                                                .payload
                                                .get("reason")
                                                .and_then(serde_json::Value::as_str)
                                                .unwrap_or("cancelled remotely")
                                                .to_string();
                                            signals.publish(
                                                flow_run_id,
                                                rustflow_proto::v1::ControlSignal {
                                                    signal_id: ev.id.to_string(),
                                                    flow_run_id: ev.resource_id,
                                                    signal_type: "cancel".to_string(),
                                                    reason,
                                                    emitted_at: Some(rustflow_proto::convert::datetime_to_proto(
                                                        ev.occurred_at,
                                                    )),
                                                },
                                            );
                                        }
                                    }
                                    Some(_) => {}
                                    None => break,
                                }
                            }
                        }
                    }
                }
                Err(err) => tracing::warn!(error=%err,"cancel relay will retry its subscription"),
            }
            tokio::select! {
                ()=shutdown.cancelled()=>return,
                ()=tokio::time::sleep(delay)=>{}
            }
            delay = delay
                .saturating_mul(2)
                .min(std::time::Duration::from_secs(5));
        }
    })
}

async fn join_with_timeout(
    handles: Vec<tokio::task::JoinHandle<()>>,
    timeout: std::time::Duration,
) {
    let deadline = tokio::time::Instant::now() + timeout;
    for mut handle in handles {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            handle.abort();
            continue;
        }
        if tokio::time::timeout(remaining, &mut handle).await.is_err() {
            tracing::warn!(
                "background task did not exit before graceful shutdown timeout; aborting"
            );
            handle.abort();
        }
    }
}

/// Runs only the background services (`SchedulerService`, `LeaseReaperService`, `AutomationEngine`)
/// without binding an HTTP/gRPC listener (used for `--role background`).
pub async fn run_background_only(state: ServerState, shutdown: CancellationToken) -> Result<()> {
    let mut handles = spawn_background_services(&state, &shutdown);
    handles.push(tokio::spawn(
        state.events.clone().run_dispatcher(shutdown.child_token()),
    ));
    shutdown.cancelled().await;
    join_with_timeout(handles, state.graceful_shutdown_timeout).await;
    Ok(())
}

/// Serves gRPC (`OrchestrationService` + `WorkerService` + `EventService`), HTTP/JSON, SSE,
/// Prometheus `/metrics`, and the embedded Web UI on `listener` until `shutdown` is cancelled.
pub async fn serve(
    listener: TcpListener,
    state: ServerState,
    shutdown: CancellationToken,
) -> Result<()> {
    let shutdown_timeout = state.graceful_shutdown_timeout;
    let trace_provider = state.trace_provider.clone();
    let mut bg_handles = vec![tokio::spawn(
        state.events.clone().run_dispatcher(shutdown.child_token()),
    )];
    if state.role.runs_background() && state.start_background_services {
        bg_handles.extend(spawn_background_services(&state, &shutdown));
    }
    if state.role.runs_api() {
        bg_handles.push(spawn_cancel_relay(
            state.broker.clone(),
            state.signals.clone(),
            shutdown.child_token(),
        ));
    }

    let router = build_router_with_shutdown(state, shutdown.child_token());
    let serve_fut = std::future::IntoFuture::into_future(
        axum::serve(listener, router).with_graceful_shutdown(shutdown.clone().cancelled_owned()),
    );
    tokio::pin!(serve_fut);

    let serve_result = tokio::select! {
        res = &mut serve_fut => {
            res.map_err(|err| RustflowError::Internal(format!("server error: {err}")))
        }
        () = shutdown.cancelled() => {
            match tokio::time::timeout(shutdown_timeout, &mut serve_fut).await {
                Ok(res) => res.map_err(|err| RustflowError::Internal(format!("server error: {err}"))),
                Err(_) => {
                    tracing::warn!(
                        timeout_secs = shutdown_timeout.as_secs_f64(),
                        "HTTP/gRPC graceful shutdown timed out; forcing exit"
                    );
                    Ok(())
                }
            }
        }
    };

    join_with_timeout(bg_handles, shutdown_timeout).await;
    if let Some(provider) = trace_provider {
        // The tonic runtime must keep making progress during the final export.
        if !matches!(
            tokio::task::spawn_blocking(move || provider.shutdown()).await,
            Ok(Ok(()))
        ) {
            tracing::warn!("trace exporter shutdown did not complete cleanly");
        }
    }
    serve_result
}
