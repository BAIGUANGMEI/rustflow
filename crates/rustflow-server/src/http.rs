//! Axum HTTP/JSON inspection and control endpoints multiplexed on the same port as gRPC.

use std::convert::Infallible;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware;
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use futures_util::StreamExt;
use rustflow_core::{
    ActionSpec, CollisionStrategy, CreateFlowRun, DeploymentId, Event, EventFilter, EventId,
    FlowId, FlowRunFilter, FlowRunId, MisfirePolicy, Pagination, PullStep, RunKind, RunState,
    RustflowError, Schedule, StateType, TriggerSpec, UpsertAutomation, UpsertConcurrencyLimit,
    UpsertDeployment, UpsertFlow, UpsertVariable, UpsertWorkPool, UpsertWorkQueue, Variable,
    WorkPoolId, WorkQueueId, merge_parameters, now_utc, validate_run_parameters,
};
use rustflow_events::EventIngestor;
use rustflow_messaging::EventBroker;
use rustflow_services::upcoming_occurrences_anchored;
use rustflow_storage::{FlowRunCreation, plan_deployment_run};
use serde::Deserialize;
use serde_json::json;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;

use crate::auth::{ApiAuth, constant_time_eq, http_auth_middleware, verify_hmac_sha256_hex};
use crate::coordinator::OrchestrationCoordinator;
use crate::http_m7;
use crate::log_hub::LogHub;
use crate::metrics::MetricsRegistry;
use crate::secrets::SecretCipher;
use crate::work_hub::WorkNotifyHub;

const SSE_BUFFER: usize = 128;
const MAX_WEBHOOK_BODY_BYTES: usize = 256 * 1024;

#[derive(Clone, Debug)]
pub(crate) struct HttpState {
    pub(crate) coordinator: OrchestrationCoordinator,
    pub(crate) work_hub: Arc<WorkNotifyHub>,
    pub(crate) log_hub: Arc<LogHub>,
    pub(crate) broker: Arc<dyn EventBroker>,
    pub(crate) events: Arc<EventIngestor>,
    pub(crate) metrics: Arc<MetricsRegistry>,
    pub(crate) cipher: SecretCipher,
    pub(crate) auth: ApiAuth,
    pub(crate) webhook_secrets: Arc<std::collections::BTreeMap<String, String>>,
    pub(crate) allow_unauthenticated_webhooks: bool,
    pub(crate) shutdown: CancellationToken,
}

#[derive(Debug, Deserialize)]
struct ListFlowRunsQuery {
    q: Option<String>,
    created_from: Option<DateTime<Utc>>,
    created_before: Option<DateTime<Utc>>,
    flow_id: Option<String>,
    deployment_id: Option<String>,
    work_pool_id: Option<String>,
    work_queue_id: Option<String>,
    root_flow_run_id: Option<String>,
    state_type: Option<String>,
    state_types: Option<String>,
    phase: Option<String>,
    limit: Option<u32>,
    offset: Option<u32>,
}

#[derive(Debug, Deserialize)]
struct PaginationQuery {
    limit: Option<u32>,
    offset: Option<u32>,
}

#[derive(Debug, Deserialize)]
struct CancelRequest {
    reason: Option<String>,
}

#[derive(Debug, Deserialize)]
struct UpsertConcurrencyLimitRequest {
    tag: String,
    max_slots: i64,
    #[serde(default)]
    slot_decay_per_second: f64,
    #[serde(default = "default_active")]
    active: bool,
}

const fn default_active() -> bool {
    true
}

#[derive(Debug, Deserialize)]
struct WorkPoolQuery {
    name: Option<String>,
    #[serde(default)]
    summary: bool,
    limit: Option<u32>,
    offset: Option<u32>,
}

#[derive(Debug, Deserialize)]
struct WorkQueueQuery {
    name: Option<String>,
}

#[derive(Debug, Deserialize)]
struct UpsertWorkPoolRequest {
    name: String,
    pool_type: String,
    #[serde(default)]
    if_not_exists: bool,
    #[serde(default = "default_empty_obj")]
    base_job_template: serde_json::Value,
    #[serde(default)]
    paused: bool,
}

#[derive(Debug, Deserialize)]
struct UpsertWorkQueueRequest {
    name: String,
    #[serde(default)]
    if_not_exists: bool,
    #[serde(default = "default_priority")]
    priority: i32,
    concurrency_limit: Option<i64>,
    #[serde(default)]
    paused: bool,
    description: Option<String>,
}

const fn default_priority() -> i32 {
    1
}

#[derive(Debug, Deserialize)]
struct UpsertFlowRequest {
    #[serde(default = "default_namespace")]
    namespace: String,
    name: String,
    labels: Option<serde_json::Value>,
}

fn default_namespace() -> String {
    "default".to_string()
}

#[derive(Debug, Deserialize)]
struct UpsertDeploymentRequest {
    flow_id: String,
    work_pool_id: Option<String>,
    work_queue_id: Option<String>,
    name: String,
    schedule: Option<Schedule>,
    #[serde(default)]
    schedules: Vec<Schedule>,
    #[serde(default = "default_empty_obj")]
    parameters: serde_json::Value,
    #[serde(default = "default_empty_obj")]
    parameter_schema: serde_json::Value,
    concurrency_limit: Option<i64>,
    #[serde(default)]
    collision_strategy: CollisionStrategy,
    #[serde(default)]
    misfire_policy: MisfirePolicy,
    catchup_window_secs: Option<i64>,
    late_run_expiration_secs: Option<i64>,
    entrypoint: Option<String>,
    working_dir: Option<String>,
    #[serde(default)]
    pull_steps: Vec<PullStep>,
    #[serde(default)]
    paused: bool,
}

#[derive(Debug, Deserialize)]
struct TriggerDeploymentRequest {
    parameters: Option<serde_json::Value>,
    name: Option<String>,
}

#[derive(Debug, Deserialize)]
struct BackfillDeploymentRequest {
    start_time: DateTime<Utc>,
    end_time: DateTime<Utc>,
    max_runs: Option<usize>,
    parameters: Option<serde_json::Value>,
    name_prefix: Option<String>,
}

#[derive(Debug, Deserialize)]
struct UpcomingDeploymentsQuery {
    limit: Option<usize>,
    horizon_hours: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct PreviewSchedulesRequest {
    #[serde(default)]
    schedules: Vec<Schedule>,
    default_anchor: Option<DateTime<Utc>>,
    count: Option<usize>,
    horizon_hours: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct UpsertVariableRequest {
    key: String,
    value: serde_json::Value,
    #[serde(default)]
    is_secret: bool,
    description: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ListEventsQuery {
    name_prefix: Option<String>,
    resource_kind: Option<String>,
    resource_id: Option<String>,
    limit: Option<u32>,
    offset: Option<u32>,
}

#[derive(Debug, Deserialize)]
struct EventStreamQuery {
    name_prefix: Option<String>,
    resource_kind: Option<String>,
}

#[derive(Debug, Deserialize)]
struct UpsertAutomationRequest {
    name: String,
    #[serde(default = "default_active")]
    enabled: bool,
    trigger: TriggerSpec,
    actions: Vec<ActionSpec>,
}

fn default_empty_obj() -> serde_json::Value {
    serde_json::Value::Object(serde_json::Map::new())
}

pub(crate) fn error_response(err: RustflowError) -> Response {
    let status = match &err {
        RustflowError::NotFound { .. } => StatusCode::NOT_FOUND,
        RustflowError::InvalidInput(_) | RustflowError::Serialization(_) => StatusCode::BAD_REQUEST,
        RustflowError::Conflict(_)
        | RustflowError::VersionMismatch { .. }
        | RustflowError::InvalidStateTransition(_) => StatusCode::CONFLICT,
        RustflowError::ConcurrencyLimitExceeded { .. } => StatusCode::TOO_MANY_REQUESTS,
        RustflowError::Config(_) | RustflowError::Database(_) | RustflowError::Internal(_) => {
            StatusCode::INTERNAL_SERVER_ERROR
        }
    };
    (status, Json(json!({ "error": err.to_string() }))).into_response()
}

/// Builds the HTTP/JSON inspection, SSE, Prometheus, webhook, and embedded UI router.
///
/// NOTE: intentionally defines NO `.fallback(...)` so it can be merged cleanly
/// with Tonic's `Routes::into_axum_router()` on a single TCP port.
pub(crate) fn build_http_router(state: HttpState, auth: ApiAuth) -> Router {
    let public_routes = Router::new()
        .route("/", get(crate::assets::serve))
        .route("/docs", get(crate::assets::serve))
        .route("/openapi.json", get(openapi_json))
        .route("/assets/{*path}", get(crate::assets::serve))
        .route("/livez", get(livez))
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(prometheus_metrics))
        .route(
            "/webhooks/{slug}",
            post(receive_webhook).layer(DefaultBodyLimit::max(MAX_WEBHOOK_BODY_BYTES)),
        )
        .with_state(state.clone());

    let protected_routes = Router::new()
        .route("/api/v1/waits", get(crate::waits::list))
        .route("/api/v1/waits/summary", get(crate::waits::summary))
        .route(
            "/api/v1/waits/{execution}/{key}/cancel",
            post(crate::waits::cancel),
        )
        .route(
            "/api/v1/waits/{execution}/{key}/decision",
            post(crate::waits::decide),
        )
        .route(
            "/api/v1/waits/{execution}/{key}/signal",
            post(crate::waits::signal),
        )
        .route(
            "/api/v1/waits/{execution}/{key}",
            get(crate::waits::read).put(crate::waits::register),
        )
        .route(
            "/api/v1/checkpoints/{execution}",
            get(crate::checkpoints::list),
        )
        .route(
            "/api/v1/checkpoints/{execution}/{step}",
            get(crate::checkpoints::read).put(crate::checkpoints::write),
        )
        .route("/api/v1/stats", get(get_stats))
        .route("/api/v1/deliveries", get(list_deliveries))
        .route("/api/v1/deliveries/replay", post(replay_delivery))
        .route("/api/v1/overview", get(get_overview))
        .route("/api/v1/flows", get(list_flows).post(upsert_flow))
        .route("/api/v1/flow-runs", get(list_flow_runs))
        .route("/api/v1/flow-runs/activity", get(run_activity))
        .route("/api/v1/flow-runs/{id}", get(get_flow_run))
        .route(
            "/api/v1/flow-runs/{id}/transitions",
            get(list_flow_run_transitions),
        )
        .route("/api/v1/flow-runs/{id}/logs", get(list_flow_run_logs))
        .route("/api/v1/flow-runs/{id}/cancel", post(cancel_flow_run))
        .route("/api/v1/flow-runs/{id}/resume", post(crate::resume::resume))
        .route(
            "/api/v1/concurrency-limits",
            get(list_concurrency_limits).post(upsert_concurrency_limit),
        )
        .route(
            "/api/v1/work-pools",
            get(list_work_pools).post(upsert_work_pool),
        )
        .route("/api/v1/work-pools/{id}/workers", get(list_workers))
        .route(
            "/api/v1/work-pools/{id}/queues",
            get(list_work_queues).post(upsert_work_queue),
        )
        .route(
            "/api/v1/work-queues/{id}",
            get(get_work_queue).delete(delete_work_queue),
        )
        .route(
            "/api/v1/deployments",
            get(list_deployments).post(upsert_deployment),
        )
        .route(
            "/api/v1/deployments/upcoming",
            get(list_upcoming_deployments),
        )
        .route(
            "/api/v1/deployments/{id}",
            axum::routing::delete(delete_deployment),
        )
        .route("/api/v1/deployments/{id}/run", post(trigger_deployment))
        .route(
            "/api/v1/deployments/{id}/backfill",
            post(backfill_deployment),
        )
        .route("/api/v1/schedules/preview", post(preview_schedules))
        .route("/api/v1/events", get(list_events))
        .route("/api/v1/events/stream", get(stream_events))
        .route(
            "/api/v1/automations",
            get(list_automations).post(upsert_automation),
        )
        .route(
            "/api/v1/variables",
            get(list_variables).post(upsert_variable),
        )
        .route(
            "/api/v1/variables/{key}",
            get(get_variable).delete(delete_variable),
        )
        .route(
            "/api/v1/logs",
            get(http_m7::query_logs).post(http_m7::ingest_logs),
        )
        .route("/api/v1/logs/stream", get(http_m7::stream_logs_sse))
        .route(
            "/api/v1/artifacts",
            get(http_m7::list_artifacts).post(http_m7::create_artifact),
        )
        .route(
            "/api/v1/artifacts/{id}",
            get(http_m7::get_artifact).delete(http_m7::delete_artifact),
        )
        .route(
            "/api/v1/block-types",
            get(http_m7::list_block_types).post(http_m7::upsert_block_type),
        )
        .route(
            "/api/v1/blocks",
            get(http_m7::list_blocks).post(http_m7::upsert_block),
        )
        .route(
            "/api/v1/blocks/{type_slug}/{name}",
            get(http_m7::get_block).delete(http_m7::delete_block),
        )
        .route(
            "/api/v1/automations/{id}",
            axum::routing::delete(http_m7::delete_automation),
        )
        .route("/api/v1/auth/whoami", get(http_m7::whoami))
        .route(
            "/api/v1/auth/keys",
            get(http_m7::list_api_keys).post(http_m7::create_api_key),
        )
        .route(
            "/api/v1/auth/keys/{id}",
            axum::routing::delete(http_m7::revoke_api_key),
        )
        .route(
            "/api/v1/workspaces",
            get(http_m7::list_workspaces).post(http_m7::upsert_workspace),
        )
        .route(
            "/api/v1/workspaces/{name}",
            axum::routing::delete(http_m7::delete_workspace),
        )
        .route("/api/v1/audit-logs", get(http_m7::list_audit_logs))
        .with_state(state)
        .route_layer(middleware::from_fn_with_state(auth, http_auth_middleware));

    public_routes.merge(protected_routes)
}

async fn openapi_json() -> impl IntoResponse {
    (
        StatusCode::OK,
        Json(crate::openapi::openapi_document().clone()),
    )
}

/// Stay within the Helm probe timeout even when the pool or database stalls.
pub(crate) async fn probe<T>(
    query: impl std::future::Future<Output = rustflow_core::Result<T>>,
) -> Option<T> {
    tokio::time::timeout(std::time::Duration::from_secs(2), query)
        .await
        .ok()?
        .ok()
}

async fn depths(
    state: &HttpState,
) -> rustflow_core::Result<std::collections::BTreeMap<&'static str, rustflow_storage::QueueDepth>> {
    use rustflow_storage::Lane;
    let mut out = std::collections::BTreeMap::new();
    for lane in [Lane::Publish, Lane::Evaluate, Lane::Action] {
        out.insert(
            lane.name(),
            state
                .coordinator
                .storage()
                .events()
                .queue_depth(lane)
                .await?,
        );
    }
    Ok(out)
}

#[derive(serde::Deserialize)]
struct DeliveryQuery {
    #[serde(default)]
    after: i64,
    limit: Option<i64>,
}

async fn list_deliveries(
    State(state): State<HttpState>,
    axum::Extension(principal): axum::Extension<crate::auth::AuthPrincipal>,
    Query(query): Query<DeliveryQuery>,
) -> Response {
    if principal.workspace != "*" || principal.role != rustflow_core::Role::Admin {
        return StatusCode::FORBIDDEN.into_response();
    }
    let Ok(queues) = depths(&state).await else {
        return unavailable();
    };
    // Summary cards do not need job IDs or error details.
    if query.limit == Some(0) {
        return Json(json!({"queues":queues,"dead_letters":[]})).into_response();
    }
    match state
        .coordinator
        .storage()
        .events()
        .dead_letters(query.after, query.limit.unwrap_or(50))
        .await
    {
        Ok(letters) => Json(json!({"queues":queues,"dead_letters":letters})).into_response(),
        Err(_) => unavailable(),
    }
}

async fn replay_delivery(
    State(state): State<HttpState>,
    axum::Extension(principal): axum::Extension<crate::auth::AuthPrincipal>,
    Json(request): Json<rustflow_storage::ReplayRequest>,
) -> Response {
    if principal.workspace != "*" || principal.role != rustflow_core::Role::Admin {
        return StatusCode::FORBIDDEN.into_response();
    }
    match state
        .coordinator
        .storage()
        .events()
        .replay(&request, &principal.actor)
        .await
    {
        Ok(true) => (StatusCode::ACCEPTED, Json(json!({"queued":true}))).into_response(),
        Ok(false) => error_response(RustflowError::Conflict(
            "job changed or no longer in dead letters".into(),
        )),
        Err(err @ RustflowError::InvalidInput(_)) => error_response(err),
        Err(_) => unavailable(),
    }
}

async fn prometheus_metrics(State(state): State<HttpState>) -> impl IntoResponse {
    use std::fmt::Write;
    let mut out = state.metrics.render_prometheus();
    let (waits, delivery) = tokio::join!(
        probe(state.coordinator.storage().waits().wait_summary()),
        probe(depths(&state))
    );
    out.push_str("# TYPE rustflow_collector_up gauge\n");
    for (name, ok) in [("waits", waits.is_some()), ("delivery", delivery.is_some())] {
        let _ = writeln!(
            out,
            "rustflow_collector_up{{collector=\"{name}\"}} {}",
            u8::from(ok)
        );
    }
    if let Some(summary) = waits {
        out.push_str("# TYPE rustflow_wait_pending gauge\n");
        for (kind, count) in [
            ("timer", summary.timers),
            ("signal", summary.signals),
            ("approval", summary.approvals),
        ] {
            let _ = writeln!(out, "rustflow_wait_pending{{kind=\"{kind}\"}} {count}");
        }
        out.push_str("# TYPE rustflow_wait_oldest_pending_seconds gauge\n");
        let _ = writeln!(
            out,
            "rustflow_wait_oldest_pending_seconds {}",
            summary.oldest_pending_ms as f64 / 1000.
        );
        out.push_str("# TYPE rustflow_wait_wake_runs gauge\n");
        for (status, count) in [
            ("ready", summary.ready_runs),
            ("blocked", summary.blocked_runs),
        ] {
            let _ = writeln!(
                out,
                "rustflow_wait_wake_runs{{status=\"{status}\"}} {count}"
            );
        }
    }
    if let Some(usage) = state.coordinator.storage().primary_pool_usage() {
        for (label, value) in [
            ("size", usage.size as usize),
            ("idle", usage.idle),
            ("max", usage.maximum as usize),
        ] {
            let _ = writeln!(out, "# TYPE rustflow_db_pool_{label} gauge");
            let _ = writeln!(out, "rustflow_db_pool_{label} {value}");
        }
    }
    if let Some(queues) = delivery {
        out.push_str("# TYPE rustflow_delivery_pending gauge\n# TYPE rustflow_delivery_oldest_age_seconds gauge\n# TYPE rustflow_dead_letters gauge\n");
        for (lane, depth) in queues {
            let _ = writeln!(
                out,
                "rustflow_delivery_pending{{queue=\"{lane}\"}} {}",
                depth.pending
            );
            let _ = writeln!(
                out,
                "rustflow_delivery_oldest_age_seconds{{queue=\"{lane}\"}} {}",
                depth.oldest_age_ms as f64 / 1000.
            );
            let _ = writeln!(
                out,
                "rustflow_dead_letters{{queue=\"{lane}\"}} {}",
                depth.dead
            );
        }
    }
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        out,
    )
}

async fn get_stats(State(state): State<HttpState>) -> impl IntoResponse {
    (
        StatusCode::OK,
        Json(json!({
            "storage_backend": state.coordinator.storage().backend_name(),
            "messaging_broker": state.broker.broker_name(),
            "metrics": state.metrics.snapshot(),
        })),
    )
}

async fn get_overview(State(state): State<HttpState>) -> Response {
    match state.coordinator.storage().overview().await {
        Ok(snapshot) => Json(snapshot).into_response(),
        Err(err) => error_response(err),
    }
}

async fn healthz(State(state): State<HttpState>) -> impl IntoResponse {
    let failed = state.metrics.recently_failed();
    let connecting = state.broker.connecting();
    let Some(queues) = probe(depths(&state)).await else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"status":"unavailable","storage_ok":false})),
        );
    };
    let stalled = queues
        .values()
        .any(|d| d.dead > 0 || d.oldest_age_ms >= 60_000);
    (
        StatusCode::OK,
        Json(json!({
            "status":if failed || stalled || connecting {"degraded"}else{"ok"},
            "storage_ok":true, "broker_connecting":connecting,"recent_publish_failure":failed,"queues":queues
        })),
    )
}

async fn livez() -> impl IntoResponse {
    (StatusCode::OK, Json(json!({ "status": "ok" })))
}

async fn can_buffer(state: &HttpState) -> bool {
    use rustflow_storage::Lane;
    for kind in [Lane::Publish, Lane::Evaluate, Lane::Action] {
        match state.coordinator.storage().events().queue_depth(kind).await {
            Ok(depth) if depth.pending < 100_000 => (),
            _ => return false,
        }
    }
    true
}

fn unavailable() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({"status":"unavailable","error":"event storage unavailable or at capacity"})),
    )
        .into_response()
}

async fn readyz(State(state): State<HttpState>) -> Response {
    let ready = probe(async {
        state.coordinator.storage().health_check().await?;
        Ok(can_buffer(&state).await)
    })
    .await;
    if ready != Some(true) {
        return unavailable();
    }
    Json(json!({"status":"ready","backend":state.coordinator.storage().backend_name()}))
        .into_response()
}

async fn list_flows(State(state): State<HttpState>, Query(q): Query<PaginationQuery>) -> Response {
    let coord = state.coordinator;
    let pagination = Pagination::new(q.limit.unwrap_or(50), q.offset.unwrap_or(0));
    match coord.storage().flows().list_flows(pagination).await {
        Ok(flows) => (StatusCode::OK, Json(json!({ "flows": flows }))).into_response(),
        Err(err) => error_response(err),
    }
}

async fn upsert_flow(
    State(state): State<HttpState>,
    Json(req): Json<UpsertFlowRequest>,
) -> Response {
    let namespace = req.namespace.trim();
    let name = req.name.trim();
    if namespace.is_empty() || name.is_empty() {
        return error_response(RustflowError::InvalidInput(
            "flow namespace and name must not be empty".to_string(),
        ));
    }
    let flows = state.coordinator.storage().flows();
    let result = match req.labels {
        None => flows.get_or_create_flow(namespace, name).await,
        Some(labels) if labels.is_object() => {
            flows
                .upsert_flow(UpsertFlow::new(namespace, name).with_labels(labels))
                .await
        }
        Some(_) => Err(RustflowError::InvalidInput(
            "flow labels must be a JSON object".to_string(),
        )),
    };
    match result {
        Ok(flow) => (StatusCode::OK, Json(json!({ "flow": flow }))).into_response(),
        Err(err) => error_response(err),
    }
}

#[derive(Deserialize)]
struct ActivityQuery {
    window: String,
}

async fn run_activity(State(state): State<HttpState>, Query(q): Query<ActivityQuery>) -> Response {
    let until = now_utc();
    let hours = match q.window.as_str() {
        "1h" => Some(1),
        "6h" => Some(6),
        "24h" => Some(24),
        "7d" => Some(168),
        "all" => None,
        _ => {
            return error_response(RustflowError::InvalidInput(
                "invalid activity window".into(),
            ));
        }
    };
    let from = hours.map(|h| until - chrono::Duration::hours(h));
    match state
        .coordinator
        .storage()
        .flow_runs()
        .run_activity(from, until)
        .await
    {
        Ok(snapshot) => Json(snapshot).into_response(),
        Err(err) => error_response(err),
    }
}

async fn list_flow_runs(
    State(state): State<HttpState>,
    Query(q): Query<ListFlowRunsQuery>,
) -> Response {
    let coord = state.coordinator;
    let flow_id = match q.flow_id {
        Some(raw) => match FlowId::from_str(&raw) {
            Ok(id) => Some(id),
            Err(err) => {
                return error_response(RustflowError::InvalidInput(format!(
                    "invalid flow_id: {err}"
                )));
            }
        },
        None => None,
    };

    let deployment_id = match q.deployment_id {
        Some(raw) => match DeploymentId::from_str(&raw) {
            Ok(id) => Some(id),
            Err(err) => {
                return error_response(RustflowError::InvalidInput(format!(
                    "invalid deployment_id: {err}"
                )));
            }
        },
        None => None,
    };

    let work_pool_id = match q.work_pool_id {
        Some(raw) => match WorkPoolId::from_str(&raw) {
            Ok(id) => Some(id),
            Err(err) => {
                return error_response(RustflowError::InvalidInput(format!(
                    "invalid work_pool_id: {err}"
                )));
            }
        },
        None => None,
    };

    let work_queue_id = match q.work_queue_id {
        Some(raw) => match WorkQueueId::from_str(&raw) {
            Ok(id) => Some(id),
            Err(err) => {
                return error_response(RustflowError::InvalidInput(format!(
                    "invalid work_queue_id: {err}"
                )));
            }
        },
        None => None,
    };

    let root_flow_run_id = match q.root_flow_run_id {
        Some(raw) => match FlowRunId::from_str(&raw) {
            Ok(id) => Some(id),
            Err(err) => {
                return error_response(RustflowError::InvalidInput(format!(
                    "invalid root_flow_run_id: {err}"
                )));
            }
        },
        None => None,
    };

    let mut state_types: Option<Vec<StateType>> = None;

    if let Some(raw_single) = q.state_type.as_deref()
        && !raw_single.trim().is_empty()
    {
        match StateType::from_str(raw_single) {
            Ok(st) => state_types = Some(vec![st]),
            Err(err) => return error_response(err),
        }
    }

    if let Some(raw_multi) = q.state_types.as_deref()
        && !raw_multi.trim().is_empty()
    {
        let mut parsed = Vec::new();
        for seg in raw_multi.split(',') {
            let trimmed = seg.trim();
            if trimmed.is_empty() {
                continue;
            }
            match StateType::from_str(trimmed) {
                Ok(st) => {
                    if !parsed.contains(&st) {
                        parsed.push(st);
                    }
                }
                Err(err) => return error_response(err),
            }
        }
        if !parsed.is_empty() {
            state_types = Some(match state_types {
                Some(existing) => existing
                    .into_iter()
                    .filter(|s| parsed.contains(s))
                    .collect(),
                None => parsed,
            });
        }
    }

    if let Some(raw_phase) = q.phase.as_deref()
        && !raw_phase.trim().is_empty()
    {
        let phase_states: Vec<StateType> = match raw_phase.trim().to_ascii_lowercase().as_str() {
            "active" => vec![StateType::Running, StateType::Cancelling],
            "upcoming" => vec![
                StateType::Scheduled,
                StateType::Pending,
                StateType::Paused,
                StateType::AwaitingRetry,
                StateType::AwaitingConcurrencySlot,
            ],
            "past" => vec![
                StateType::Completed,
                StateType::Failed,
                StateType::Crashed,
                StateType::Cancelled,
            ],
            other => {
                return error_response(RustflowError::InvalidInput(format!(
                    "invalid phase `{other}` (expected active, upcoming, or past)"
                )));
            }
        };
        state_types = Some(match state_types {
            Some(existing) => existing
                .into_iter()
                .filter(|s| phase_states.contains(s))
                .collect(),
            None => phase_states,
        });
    }

    let search = q.q.map(|s| s.trim().to_owned()).filter(|s| !s.is_empty());
    if search
        .as_ref()
        .is_some_and(|s| s.chars().count() > 256 || s.contains('\0'))
    {
        return error_response(RustflowError::InvalidInput("invalid run search".into()));
    }
    let scope = rustflow_storage::HistoryScope {
        search,
        created_from: q.created_from,
        created_before: q.created_before,
    };
    if scope
        .created_from
        .zip(scope.created_before)
        .is_some_and(|(a, b)| a >= b)
    {
        return error_response(RustflowError::InvalidInput(
            "invalid creation window".into(),
        ));
    }
    let filter = FlowRunFilter {
        flow_id,
        deployment_id,
        work_pool_id,
        work_queue_id,
        root_flow_run_id,
        state_types,
        ..FlowRunFilter::default()
    };
    let pagination = Pagination::new(q.limit.unwrap_or(50), q.offset.unwrap_or(0));

    match coord
        .storage()
        .flow_runs()
        .history_page(&filter, pagination, &scope)
        .await
    {
        Ok(runs) => (StatusCode::OK, Json(json!({ "flow_runs": runs }))).into_response(),
        Err(err) => error_response(err),
    }
}

async fn get_flow_run(State(state): State<HttpState>, Path(id): Path<String>) -> Response {
    let coord = state.coordinator;
    let flow_run_id = match FlowRunId::from_str(&id) {
        Ok(id) => id,
        Err(err) => {
            return error_response(RustflowError::InvalidInput(format!(
                "invalid flow_run_id: {err}"
            )));
        }
    };

    let flow_run = match coord.storage().flow_runs().get_flow_run(flow_run_id).await {
        Ok(run) => run,
        Err(err) => return error_response(err),
    };
    let task_runs = match coord
        .storage()
        .task_runs()
        .list_task_runs_by_flow_run(flow_run_id)
        .await
    {
        Ok(tasks) => tasks,
        Err(err) => return error_response(err),
    };

    let artifacts = coord
        .storage()
        .artifacts()
        .list_artifacts(
            &rustflow_core::ArtifactFilter {
                flow_run_id: Some(flow_run_id),
                ..Default::default()
            },
            Pagination::new(100, 0),
        )
        .await
        .unwrap_or_default();

    (
        StatusCode::OK,
        Json(json!({ "flow_run": flow_run, "task_runs": task_runs, "artifacts": artifacts })),
    )
        .into_response()
}

async fn list_flow_run_transitions(
    State(state): State<HttpState>,
    Path(id): Path<String>,
) -> Response {
    let coord = state.coordinator;
    let flow_run_id = match FlowRunId::from_str(&id) {
        Ok(id) => id,
        Err(err) => {
            return error_response(RustflowError::InvalidInput(format!(
                "invalid flow_run_id: {err}"
            )));
        }
    };

    match coord
        .storage()
        .flow_runs()
        .list_state_transitions(RunKind::Flow, flow_run_id.into_uuid())
        .await
    {
        Ok(transitions) => {
            (StatusCode::OK, Json(json!({ "transitions": transitions }))).into_response()
        }
        Err(err) => error_response(err),
    }
}

async fn list_flow_run_logs(
    State(state): State<HttpState>,
    Path(id): Path<String>,
    Query(q): Query<http_m7::LogsQuery>,
) -> Response {
    let flow_run_id = match FlowRunId::from_str(&id) {
        Ok(id) => id,
        Err(err) => {
            return error_response(RustflowError::InvalidInput(format!(
                "invalid flow_run_id: {err}"
            )));
        }
    };
    http_m7::query_filtered_logs(state, q, Some(flow_run_id)).await
}

async fn cancel_flow_run(
    State(state): State<HttpState>,
    Path(id): Path<String>,
    body: Option<Json<CancelRequest>>,
) -> Response {
    let coord = state.coordinator;
    let flow_run_id = match FlowRunId::from_str(&id) {
        Ok(id) => id,
        Err(err) => {
            return error_response(RustflowError::InvalidInput(format!(
                "invalid flow_run_id: {err}"
            )));
        }
    };
    let reason = body
        .and_then(|Json(req)| req.reason)
        .unwrap_or_else(|| "cancelled via HTTP API".to_string());

    match coord.cancel_flow_run(flow_run_id, reason).await {
        Ok(run) => (StatusCode::OK, Json(json!({ "flow_run": run }))).into_response(),
        Err(err) => error_response(err),
    }
}

async fn list_concurrency_limits(
    State(state): State<HttpState>,
    Query(q): Query<PaginationQuery>,
) -> Response {
    let pagination = Pagination::new(q.limit.unwrap_or(100), q.offset.unwrap_or(0));
    match state
        .coordinator
        .storage()
        .leases()
        .list_concurrency_limits(pagination)
        .await
    {
        Ok(limits) => (StatusCode::OK, Json(json!({ "limits": limits }))).into_response(),
        Err(err) => error_response(err),
    }
}

async fn upsert_concurrency_limit(
    State(state): State<HttpState>,
    Json(req): Json<UpsertConcurrencyLimitRequest>,
) -> Response {
    let coord = state.coordinator;
    match coord
        .storage()
        .leases()
        .upsert_concurrency_limit(UpsertConcurrencyLimit {
            tag: req.tag,
            max_slots: req.max_slots,
            slot_decay_per_second: req.slot_decay_per_second,
            active: req.active,
        })
        .await
    {
        Ok(limit) => (StatusCode::OK, Json(json!({ "limit": limit }))).into_response(),
        Err(err) => error_response(err),
    }
}

async fn list_work_pools(
    State(state): State<HttpState>,
    Query(q): Query<WorkPoolQuery>,
) -> Response {
    let pagination = Pagination::new(q.limit.unwrap_or(50), q.offset.unwrap_or(0));
    let repo = state.coordinator.storage().work_pools();
    #[derive(serde::Serialize)]
    struct WorkPools<T> {
        work_pools: Vec<T>,
    }
    fn reply<T: serde::Serialize>(work_pools: Vec<T>) -> Response {
        Json(WorkPools { work_pools }).into_response()
    }

    let result = match q.name {
        Some(_) if pagination.offset > 0 => Ok(reply(Vec::<rustflow_core::WorkPool>::new())),
        Some(name) => repo.get_work_pool_by_name(&name).await.map(|pool| {
            if q.summary {
                reply(
                    pool.into_iter()
                        .map(rustflow_storage::WorkPoolSummary::from)
                        .collect(),
                )
            } else {
                reply(Vec::from_iter(pool))
            }
        }),
        None if q.summary => repo.list_work_pool_summaries(pagination).await.map(reply),
        None => repo.list_work_pools(pagination).await.map(reply),
    };
    result.unwrap_or_else(error_response)
}

async fn upsert_work_pool(
    State(state): State<HttpState>,
    Json(req): Json<UpsertWorkPoolRequest>,
) -> Response {
    let repo = state.coordinator.storage().work_pools();
    let cmd = UpsertWorkPool {
        name: req.name,
        pool_type: req.pool_type,
        base_job_template: req.base_job_template,
        paused: req.paused,
    };
    let result = if req.if_not_exists {
        repo.get_or_create_work_pool(cmd).await
    } else {
        repo.upsert_work_pool(cmd).await
    };
    match result {
        Ok(pool) => (StatusCode::OK, Json(json!({ "work_pool": pool }))).into_response(),
        Err(err) => error_response(err),
    }
}

async fn gpu_diagnostics(
    storage: &dyn rustflow_storage::StorageBackend,
    pool_id: WorkPoolId,
    workers: &[rustflow_core::Worker],
) -> rustflow_core::Result<serde_json::Value> {
    use rustflow_core::gpu::{GpuRequest, GpuSnapshot};
    if workers.is_empty() {
        return Ok(serde_json::Value::Null);
    }
    let pool = storage.work_pools().get_work_pool(pool_id).await?;
    let request = GpuRequest::from_template(&pool.base_job_template)?;
    if request.is_none()
        && workers
            .iter()
            .all(|w| w.metadata.get("gpu_inventory").is_none())
    {
        return Ok(serde_json::Value::Null);
    }
    let now = now_utc();
    let samples = workers
        .iter()
        .map(|w| {
            w.metadata
                .get("gpu_inventory")
                .and_then(|raw| serde_json::from_value::<GpuSnapshot>(raw.clone()).ok())
        })
        .collect::<Vec<_>>();
    let ids = samples
        .iter()
        .flatten()
        .flat_map(|s| s.devices.iter().map(|d| d.uuid.clone()))
        .collect();
    let leases = storage.workers().pool_gpu_leases(pool_id, ids).await?;
    let held = leases.iter().map(|l| l.device_uuid.clone()).collect();
    let mut reports = serde_json::Map::new();
    for (worker, sample) in workers.iter().zip(samples) {
        let devices = sample
            .as_ref()
            .map(|s| s.devices.as_slice())
            .unwrap_or_default();
        let placement = request
            .as_ref()
            .map(|req| rustflow_gpu_scheduler::plan(devices, &held, req))
            .transpose()?;
        let reason = if pool.paused {
            "paused"
        } else if worker.status != "online" {
            "offline"
        } else if sample
            .as_ref()
            .is_some_and(|s| (now - s.sampled_at).num_seconds().abs() >= 15)
        {
            "stale"
        } else if devices.is_empty() {
            "unavailable"
        } else if request.is_none() {
            "monitor"
        } else if worker.metadata["driver"] != pool.pool_type {
            "driver"
        } else if placement.as_ref().is_some_and(|p| p.selected.is_empty()) {
            "waiting"
        } else {
            "fits"
        };
        reports.insert(
            worker.id.to_string(),
            json!({"reason":reason,"placement":placement}),
        );
    }
    Ok(json!({"request":request,"workers":reports,"leases":leases}))
}

async fn list_workers(State(state): State<HttpState>, Path(id): Path<String>) -> Response {
    let pool_id = match WorkPoolId::from_str(&id) {
        Ok(id) => id,
        Err(err) => {
            return error_response(RustflowError::InvalidInput(format!(
                "invalid work_pool_id: {err}"
            )));
        }
    };
    match state
        .coordinator
        .storage()
        .workers()
        .list_workers_by_pool(pool_id)
        .await
    {
        Ok(mut workers) => {
            let reports = match gpu_diagnostics(
                state.coordinator.storage().as_ref(),
                pool_id,
                &workers,
            )
            .await
            {
                Ok(reports) => reports,
                Err(err) => return error_response(err),
            };
            for worker in &mut workers {
                worker.session_id = None;
            }
            (
                StatusCode::OK,
                Json(json!({ "workers": workers, "gpu":reports })),
            )
                .into_response()
        }
        Err(err) => error_response(err),
    }
}

async fn list_work_queues(
    State(state): State<HttpState>,
    Path(id): Path<String>,
    Query(q): Query<WorkQueueQuery>,
) -> Response {
    let pool_id = match WorkPoolId::from_str(&id) {
        Ok(id) => id,
        Err(err) => {
            return error_response(RustflowError::InvalidInput(format!(
                "invalid work_pool_id: {err}"
            )));
        }
    };
    let repo = state.coordinator.storage().work_queues();
    let result = match q.name {
        Some(name) => repo
            .get_work_queue_by_name(pool_id, name.trim())
            .await
            .map(Vec::from_iter),
        None => repo.list_work_queues_by_pool(pool_id).await,
    };
    match result {
        Ok(queues) => (StatusCode::OK, Json(json!({ "work_queues": queues }))).into_response(),
        Err(err) => error_response(err),
    }
}

async fn upsert_work_queue(
    State(state): State<HttpState>,
    Path(id): Path<String>,
    Json(req): Json<UpsertWorkQueueRequest>,
) -> Response {
    let pool_id = match WorkPoolId::from_str(&id) {
        Ok(id) => id,
        Err(err) => {
            return error_response(RustflowError::InvalidInput(format!(
                "invalid work_pool_id: {err}"
            )));
        }
    };
    if let Err(err) = state
        .coordinator
        .storage()
        .work_pools()
        .get_work_pool(pool_id)
        .await
    {
        return error_response(err);
    }

    let repo = state.coordinator.storage().work_queues();
    let cmd = UpsertWorkQueue {
        work_pool_id: pool_id,
        name: req.name,
        priority: req.priority,
        concurrency_limit: req.concurrency_limit,
        paused: req.paused,
        description: req.description,
    };
    let result = if req.if_not_exists {
        repo.get_or_create_work_queue(cmd).await
    } else {
        repo.upsert_work_queue(cmd).await
    };
    match result {
        Ok(queue) => (StatusCode::OK, Json(json!({ "work_queue": queue }))).into_response(),
        Err(err) => error_response(err),
    }
}

async fn get_work_queue(State(state): State<HttpState>, Path(id): Path<String>) -> Response {
    let queue_id = match WorkQueueId::from_str(&id) {
        Ok(id) => id,
        Err(err) => {
            return error_response(RustflowError::InvalidInput(format!(
                "invalid work_queue_id: {err}"
            )));
        }
    };
    match state
        .coordinator
        .storage()
        .work_queues()
        .get_work_queue(queue_id)
        .await
    {
        Ok(queue) => (StatusCode::OK, Json(json!({ "work_queue": queue }))).into_response(),
        Err(err) => error_response(err),
    }
}

async fn delete_work_queue(State(state): State<HttpState>, Path(id): Path<String>) -> Response {
    let queue_id = match WorkQueueId::from_str(&id) {
        Ok(id) => id,
        Err(err) => {
            return error_response(RustflowError::InvalidInput(format!(
                "invalid work_queue_id: {err}"
            )));
        }
    };
    match state
        .coordinator
        .storage()
        .work_queues()
        .delete_work_queue(queue_id)
        .await
    {
        Ok(deleted) => (StatusCode::OK, Json(json!({ "deleted": deleted }))).into_response(),
        Err(err) => error_response(err),
    }
}

async fn delete_deployment(State(state): State<HttpState>, Path(id): Path<String>) -> Response {
    let deployment_id = match DeploymentId::from_str(&id) {
        Ok(id) => id,
        Err(err) => {
            return error_response(RustflowError::InvalidInput(format!(
                "invalid deployment_id: {err}"
            )));
        }
    };
    match state
        .coordinator
        .storage()
        .deployments()
        .delete_deployment(deployment_id)
        .await
    {
        Ok(deleted) => (StatusCode::OK, Json(json!({ "deleted": deleted }))).into_response(),
        Err(err) => error_response(err),
    }
}

async fn list_deployments(
    State(state): State<HttpState>,
    Query(q): Query<PaginationQuery>,
) -> Response {
    let pagination = Pagination::new(q.limit.unwrap_or(50), q.offset.unwrap_or(0));
    match state
        .coordinator
        .storage()
        .deployments()
        .list_deployments(pagination)
        .await
    {
        Ok(deployments) => {
            (StatusCode::OK, Json(json!({ "deployments": deployments }))).into_response()
        }
        Err(err) => error_response(err),
    }
}

async fn upsert_deployment(
    State(state): State<HttpState>,
    Json(req): Json<UpsertDeploymentRequest>,
) -> Response {
    let flow_id = match FlowId::from_str(&req.flow_id) {
        Ok(id) => id,
        Err(err) => {
            return error_response(RustflowError::InvalidInput(format!(
                "invalid flow_id: {err}"
            )));
        }
    };
    let work_pool_id = match req.work_pool_id {
        Some(raw) => match WorkPoolId::from_str(&raw) {
            Ok(id) => Some(id),
            Err(err) => {
                return error_response(RustflowError::InvalidInput(format!(
                    "invalid work_pool_id: {err}"
                )));
            }
        },
        None => None,
    };
    let work_queue_id = match req.work_queue_id {
        Some(raw) => match WorkQueueId::from_str(&raw) {
            Ok(id) => Some(id),
            Err(err) => {
                return error_response(RustflowError::InvalidInput(format!(
                    "invalid work_queue_id: {err}"
                )));
            }
        },
        None => None,
    };
    if !req.parameter_schema.is_null() && !req.parameter_schema.is_object() {
        return error_response(RustflowError::InvalidInput(
            "parameter_schema must be a JSON object".to_string(),
        ));
    }

    match state
        .coordinator
        .storage()
        .deployments()
        .upsert_deployment(UpsertDeployment {
            flow_id,
            work_pool_id,
            work_queue_id,
            name: req.name,
            schedule: req.schedule,
            schedules: req.schedules,
            parameters: req.parameters,
            parameter_schema: req.parameter_schema,
            concurrency_limit: req.concurrency_limit,
            collision_strategy: req.collision_strategy,
            misfire_policy: req.misfire_policy,
            catchup_window_secs: req.catchup_window_secs,
            late_run_expiration_secs: req.late_run_expiration_secs,
            entrypoint: req.entrypoint.and_then(|s| {
                let t = s.trim().to_string();
                (!t.is_empty()).then_some(t)
            }),
            working_dir: req.working_dir.and_then(|s| {
                let t = s.trim().to_string();
                (!t.is_empty()).then_some(t)
            }),
            pull_steps: req.pull_steps,
            paused: req.paused,
        })
        .await
    {
        Ok(dep) => (StatusCode::OK, Json(json!({ "deployment": dep }))).into_response(),
        Err(err) => error_response(err),
    }
}

async fn trigger_deployment(
    State(state): State<HttpState>,
    Path(id): Path<String>,
    body: Option<Json<TriggerDeploymentRequest>>,
) -> Response {
    let deployment_id = match DeploymentId::from_str(&id) {
        Ok(id) => id,
        Err(err) => {
            return error_response(RustflowError::InvalidInput(format!(
                "invalid deployment_id: {err}"
            )));
        }
    };

    let dep = match state
        .coordinator
        .storage()
        .deployments()
        .get_deployment(deployment_id)
        .await
    {
        Ok(dep) => dep,
        Err(err) => return error_response(err),
    };

    let req = body.map(|Json(b)| b);
    let parameters = merge_parameters(
        &dep.parameters,
        req.as_ref().and_then(|r| r.parameters.as_ref()),
    );
    if let Err(err) = validate_run_parameters(&dep.parameter_schema, &parameters) {
        return error_response(err);
    }

    let run_name = req
        .and_then(|r| r.name)
        .unwrap_or_else(|| format!("{}-manual", dep.name));

    let plan = match plan_deployment_run(state.coordinator.storage().flow_runs(), &dep, None).await
    {
        Ok(plan) => plan,
        Err(err) => return error_response(err),
    };
    let cmd = CreateFlowRun {
        flow_id: dep.flow_id,
        deployment_id: Some(dep.id),
        work_pool_id: dep.work_pool_id,
        work_queue_id: dep.work_queue_id,
        parent_task_run_id: None,
        root_flow_run_id: None,
        name: run_name,
        initial_state: plan.initial_state,
        parameters,
        idempotency_key: None,
        skip_late_expiration: false,
    };

    match state
        .coordinator
        .storage()
        .flow_runs()
        .create_flow_run_announced(cmd, Some(false))
        .await
        .map(FlowRunCreation::into_run)
    {
        Ok(run) => {
            for old_run in plan.superseded {
                let reason =
                    "superseded by newer manual run (collision_strategy=cancel_old)".to_string();
                if let Err(err) = state
                    .coordinator
                    .cancel_superseded_run(old_run, reason)
                    .await
                {
                    tracing::warn!(flow_run_id = %old_run.id, error = %err, "failed to cancel superseded run");
                }
            }
            if run.state_type == StateType::Scheduled
                && let Some(pool_id) = run.work_pool_id
            {
                state.work_hub.notify_pool(pool_id);
            }
            state.metrics.inc_flow_runs_created();

            (StatusCode::CREATED, Json(json!({ "flow_run": run }))).into_response()
        }
        Err(err) => error_response(err),
    }
}

async fn backfill_deployment(
    State(state): State<HttpState>,
    Path(id): Path<String>,
    Json(req): Json<BackfillDeploymentRequest>,
) -> Response {
    let deployment_id = match DeploymentId::from_str(&id) {
        Ok(id) => id,
        Err(err) => {
            return error_response(RustflowError::InvalidInput(format!(
                "invalid deployment_id: {err}"
            )));
        }
    };
    if req.start_time > req.end_time {
        return error_response(RustflowError::InvalidInput(
            "start_time must be <= end_time".to_string(),
        ));
    }

    let dep = match state
        .coordinator
        .storage()
        .deployments()
        .get_deployment(deployment_id)
        .await
    {
        Ok(dep) => dep,
        Err(err) => return error_response(err),
    };

    let schedules = dep.effective_schedules_ref();
    if schedules.is_empty() {
        return error_response(RustflowError::InvalidInput(format!(
            "deployment `{}` has no schedule to backfill",
            dep.name
        )));
    }

    let params = merge_parameters(&dep.parameters, req.parameters.as_ref());
    if let Err(err) = validate_run_parameters(&dep.parameter_schema, &params) {
        return error_response(err);
    }

    let max_runs = req.max_runs.unwrap_or(50).clamp(1, 500);
    let mut merged_occurrences = std::collections::BTreeSet::new();
    for schedule in schedules {
        match upcoming_occurrences_anchored(
            schedule,
            req.start_time,
            req.end_time,
            max_runs,
            Some(dep.created_at),
        ) {
            Ok(occ) => {
                for ts in occ {
                    merged_occurrences.insert(ts);
                }
            }
            Err(err) => return error_response(err),
        }
    }

    let now = now_utc();
    let prefix = req
        .name_prefix
        .unwrap_or_else(|| format!("{}-backfill", dep.name));
    let mut created_runs = Vec::with_capacity(merged_occurrences.len().min(max_runs));

    for ts in merged_occurrences.into_iter().take(max_runs) {
        let idem_key = format!("schedule:{}:{}", dep.id, ts.timestamp_micros());
        let cmd = CreateFlowRun {
            flow_id: dep.flow_id,
            deployment_id: Some(dep.id),
            work_pool_id: dep.work_pool_id,
            work_queue_id: dep.work_queue_id,
            parent_task_run_id: None,
            root_flow_run_id: None,
            name: format!("{prefix}-{}", ts.format("%Y%m%dT%H%M%SZ")),
            initial_state: RunState::scheduled(Some(ts)),
            parameters: params.clone(),
            idempotency_key: Some(idem_key),
            skip_late_expiration: true,
        };
        match state
            .coordinator
            .storage()
            .flow_runs()
            .create_flow_run_announced(cmd, Some(true))
            .await
        {
            Ok(FlowRunCreation::Existing(run)) => created_runs.push(run),
            Ok(FlowRunCreation::Created(run)) => {
                if ts <= now
                    && run.state_type == StateType::Scheduled
                    && let Some(pool_id) = run.work_pool_id
                {
                    state.work_hub.notify_pool(pool_id);
                }
                state.metrics.inc_flow_runs_created();

                created_runs.push(run);
            }
            Err(err) => return error_response(err),
        }
    }

    (
        StatusCode::CREATED,
        Json(json!({ "flow_runs": created_runs, "count": created_runs.len() })),
    )
        .into_response()
}

async fn list_upcoming_deployments(
    State(state): State<HttpState>,
    Query(q): Query<UpcomingDeploymentsQuery>,
) -> Response {
    let limit = q.limit.unwrap_or(20).clamp(1, 100);
    let horizon_hours = q.horizon_hours.unwrap_or(168).clamp(1, 720);
    let now = now_utc();
    let end = now + chrono::Duration::hours(horizon_hours as i64);

    let deployments = match state
        .coordinator
        .storage()
        .deployments()
        .list_active_scheduled_deployments()
        .await
    {
        Ok(list) => list,
        Err(err) => return error_response(err),
    };

    // Active deployments are oldest first. Preserve the previous newest-first
    // tie break and coalesce matching rules only within the same deployment.
    let mut slots = std::collections::BTreeMap::new();
    for (index, dep) in deployments.iter().rev().enumerate() {
        for schedule in dep.effective_schedules_ref() {
            let Ok(occurrences) =
                upcoming_occurrences_anchored(schedule, now, end, limit, Some(dep.created_at))
            else {
                continue;
            };
            for ts in occurrences {
                let key = (ts, index);
                // Results for a single schedule are ordered. Once we have enough
                // earlier slots, this rule cannot contribute any more.
                if slots.len() == limit
                    && slots.last_key_value().is_some_and(|(last, _)| key >= *last)
                {
                    break;
                }
                slots.entry(key).or_insert((dep, schedule));
                if slots.len() > limit {
                    slots.pop_last();
                }
            }
        }
    }

    let upcoming: Vec<_> = slots
        .into_iter()
        .map(|((ts, _), (dep, schedule))| {
            json!({
                "deployment_id": dep.id,
                "deployment_name": dep.name,
                "flow_id": dep.flow_id,
                "work_pool_id": dep.work_pool_id,
                "work_queue_id": dep.work_queue_id,
                "scheduled_time": ts,
                "schedule": schedule,
            })
        })
        .collect();
    (StatusCode::OK, Json(json!({ "upcoming": upcoming }))).into_response()
}

async fn preview_schedules(Json(req): Json<PreviewSchedulesRequest>) -> Response {
    const MAX_PREVIEW_SCHEDULES: usize = 32;
    let count = req.count.unwrap_or(5).clamp(1, 25);
    let horizon_hours = req.horizon_hours.unwrap_or(720).clamp(1, 8_760);
    if req.schedules.len() > MAX_PREVIEW_SCHEDULES {
        return error_response(RustflowError::InvalidInput(format!(
            "too many schedules to preview (max {MAX_PREVIEW_SCHEDULES})"
        )));
    }
    if req.schedules.is_empty() {
        return (StatusCode::OK, Json(json!({ "occurrences": [] }))).into_response();
    }

    let now = now_utc();
    let end = now + chrono::Duration::hours(horizon_hours as i64);
    let anchor = req.default_anchor.unwrap_or(now);
    let mut merged = std::collections::BTreeSet::new();
    for schedule in &req.schedules {
        match upcoming_occurrences_anchored(schedule, now, end, count, Some(anchor)) {
            Ok(occ) => {
                for ts in occ {
                    merged.insert(ts);
                }
            }
            Err(err) => return error_response(err),
        }
    }

    let occurrences: Vec<DateTime<Utc>> = merged.into_iter().take(count).collect();
    (StatusCode::OK, Json(json!({ "occurrences": occurrences }))).into_response()
}

fn mask_if_secret(mut var: Variable) -> Variable {
    if var.is_secret {
        var.value = serde_json::Value::String("********".to_string());
    }
    var
}

async fn list_variables(
    State(state): State<HttpState>,
    Query(q): Query<PaginationQuery>,
) -> Response {
    let pagination = Pagination::new(q.limit.unwrap_or(100), q.offset.unwrap_or(0));
    match state
        .coordinator
        .storage()
        .variables()
        .list_variables(pagination)
        .await
    {
        Ok(vars) => {
            let masked: Vec<Variable> = vars.into_iter().map(mask_if_secret).collect();
            (StatusCode::OK, Json(json!({ "variables": masked }))).into_response()
        }
        Err(err) => error_response(err),
    }
}

async fn get_variable(State(state): State<HttpState>, Path(key): Path<String>) -> Response {
    match state
        .coordinator
        .storage()
        .variables()
        .get_variable(&key)
        .await
    {
        Ok(Some(mut var)) => {
            if var.is_secret {
                match state.cipher.decrypt_json(&var.value) {
                    Ok(plain) => var.value = plain,
                    Err(err) => return error_response(err),
                }
            }
            (StatusCode::OK, Json(json!({ "variable": var }))).into_response()
        }
        Ok(None) => error_response(RustflowError::NotFound {
            entity: "variable",
            id: key,
        }),
        Err(err) => error_response(err),
    }
}

async fn upsert_variable(
    State(state): State<HttpState>,
    Json(req): Json<UpsertVariableRequest>,
) -> Response {
    let stored_value = if req.is_secret {
        if req.value == json!("********") {
            match state
                .coordinator
                .storage()
                .variables()
                .get_variable(&req.key)
                .await
            {
                Ok(Some(existing)) if existing.is_secret => existing.value,
                Ok(_) => {
                    return error_response(RustflowError::InvalidInput(
                        "cannot store masked sentinel `********` as a new secret value".to_string(),
                    ));
                }
                Err(err) => return error_response(err),
            }
        } else {
            match state.cipher.encrypt_json(&req.value) {
                Ok(enc) => enc,
                Err(err) => return error_response(err),
            }
        }
    } else {
        req.value
    };
    match state
        .coordinator
        .storage()
        .variables()
        .upsert_variable(UpsertVariable {
            key: req.key,
            value: stored_value,
            is_secret: req.is_secret,
            description: req.description,
        })
        .await
    {
        Ok(var) => (
            StatusCode::OK,
            Json(json!({ "variable": mask_if_secret(var) })),
        )
            .into_response(),
        Err(err) => error_response(err),
    }
}

async fn delete_variable(State(state): State<HttpState>, Path(key): Path<String>) -> Response {
    match state
        .coordinator
        .storage()
        .variables()
        .delete_variable(&key)
        .await
    {
        Ok(true) => (StatusCode::OK, Json(json!({ "deleted": true }))).into_response(),
        Ok(false) => error_response(RustflowError::NotFound {
            entity: "variable",
            id: key,
        }),
        Err(err) => error_response(err),
    }
}

async fn list_events(State(state): State<HttpState>, Query(q): Query<ListEventsQuery>) -> Response {
    let filter = EventFilter {
        name_prefix: q.name_prefix,
        resource_kind: q.resource_kind,
        resource_id: q.resource_id,
        occurred_after: None,
        occurred_before: None,
    };
    let pagination = Pagination::new(q.limit.unwrap_or(100), q.offset.unwrap_or(0));
    match state
        .coordinator
        .storage()
        .events()
        .list_events(&filter, pagination)
        .await
    {
        Ok(events) => (StatusCode::OK, Json(json!({ "events": events }))).into_response(),
        Err(err) => error_response(err),
    }
}

async fn stream_events(
    State(state): State<HttpState>,
    Query(q): Query<EventStreamQuery>,
) -> Response {
    let mut sub = match state.broker.subscribe().await {
        Ok(s) => s,
        Err(err) => return error_response(err),
    };

    let (tx, rx) = mpsc::channel::<Result<SseEvent, Infallible>>(SSE_BUFFER);
    let name_prefix = q.name_prefix;
    let resource_kind = q.resource_kind;
    let shutdown = state.shutdown;

    tokio::spawn(async move {
        loop {
            tokio::select! {
                () = shutdown.cancelled() => break,
                () = tx.closed() => break,
                maybe_event = sub.next() => {
                    match maybe_event {
                        Some(event) => {
                            if let Some(ref prefix) = name_prefix
                                && !prefix.is_empty()
                                && prefix != "*"
                                && !event.name.starts_with(prefix)
                            {
                                continue;
                            }
                            if let Some(ref kind) = resource_kind
                                && !kind.is_empty()
                                && &event.resource_kind != kind
                            {
                                continue;
                            }
                            if let Ok(data) = serde_json::to_string(&event) {
                                // Emit default `message` event so browser `EventSource.onmessage`
                                // receives all dynamic event names without pre-registration.
                                let sse = SseEvent::default().id(event.id.to_string()).data(data);
                                if tx.send(Ok(sse)).await.is_err() {
                                    break;
                                }
                            }
                        }
                        None => break,
                    }
                }
            }
        }
    });

    let stream = ReceiverStream::new(rx);
    Sse::new(stream)
        .keep_alive(
            KeepAlive::new()
                .interval(Duration::from_secs(15))
                .text("ping"),
        )
        .into_response()
}

async fn receive_webhook(
    State(state): State<HttpState>,
    Path(slug): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if slug.trim().is_empty() {
        return error_response(RustflowError::InvalidInput(
            "webhook slug must not be empty".to_string(),
        ));
    }

    let req_path = format!("/webhooks/{slug}");
    let configured_secret = state
        .webhook_secrets
        .get(&slug)
        .or_else(|| state.webhook_secrets.get("*"));

    if let Some(secret) = configured_secret {
        let sig_ok = headers
            .get("x-rustflow-webhook-signature")
            .or_else(|| headers.get("x-rustflow-signature-256"))
            .and_then(|v| v.to_str().ok())
            .is_some_and(|sig| verify_hmac_sha256_hex(secret.as_bytes(), &body, sig));
        let token_ok = headers
            .get("x-rustflow-webhook-token")
            .and_then(|v| v.to_str().ok())
            .or_else(|| {
                headers
                    .get(header::AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|raw| {
                        raw.trim()
                            .strip_prefix("Bearer ")
                            .or_else(|| raw.trim().strip_prefix("bearer "))
                            .map(str::trim)
                    })
            })
            .is_some_and(|tok| constant_time_eq(tok.as_bytes(), secret.as_bytes()));
        if !sig_ok && !token_ok {
            state
                .auth
                .record_audit(crate::auth::AuditEvent {
                    actor: "webhook-caller".to_string(),
                    role: "none".to_string(),
                    workspace: "default".to_string(),
                    method: "POST".to_string(),
                    path: req_path,
                    status: StatusCode::UNAUTHORIZED,
                    detail: Some("missing or invalid webhook signature/token".to_string()),
                })
                .await;
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "error": "invalid or missing webhook signature or token" })),
            )
                .into_response();
        }
    } else if !state.allow_unauthenticated_webhooks {
        let req_workspace = headers
            .get("x-rustflow-workspace")
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("default")
            .to_string();
        match state.auth.is_any_auth_enabled().await {
            Ok(true) => {
                let Some(principal) = state.auth.authenticate_http_headers(&headers).await else {
                    state
                        .auth
                        .record_audit(crate::auth::AuditEvent {
                            actor: "unauthenticated".to_string(),
                            role: "none".to_string(),
                            workspace: req_workspace,
                            method: "POST".to_string(),
                            path: req_path,
                            status: StatusCode::UNAUTHORIZED,
                            detail: Some("missing or invalid webhook credentials".to_string()),
                        })
                        .await;
                    return (
                        StatusCode::UNAUTHORIZED,
                        Json(json!({ "error": "webhook authentication required" })),
                    )
                        .into_response();
                };
                if !principal.role.allows(rustflow_core::Role::Operator) {
                    let msg = "forbidden: webhook ingestion requires operator or admin role";
                    state
                        .auth
                        .record_audit(crate::auth::AuditEvent {
                            actor: principal.actor,
                            role: principal.role.as_str().to_string(),
                            workspace: req_workspace,
                            method: "POST".to_string(),
                            path: req_path,
                            status: StatusCode::FORBIDDEN,
                            detail: Some(msg.to_string()),
                        })
                        .await;
                    return (StatusCode::FORBIDDEN, Json(json!({ "error": msg }))).into_response();
                }
                if principal.workspace != "*" && principal.workspace != req_workspace {
                    let msg = format!(
                        "forbidden: principal restricted to workspace `{}`",
                        principal.workspace
                    );
                    state
                        .auth
                        .record_audit(crate::auth::AuditEvent {
                            actor: principal.actor,
                            role: principal.role.as_str().to_string(),
                            workspace: req_workspace,
                            method: "POST".to_string(),
                            path: req_path,
                            status: StatusCode::FORBIDDEN,
                            detail: Some(msg.clone()),
                        })
                        .await;
                    return (StatusCode::FORBIDDEN, Json(json!({ "error": msg }))).into_response();
                }
                if state.auth.strict_workspace_isolation() && principal.workspace != "*" {
                    let msg = "forbidden: strict_workspace_isolation is enabled and webhook ingestion is global per server instance; use a wildcard (*) credential or per-slug webhook secret";
                    state
                        .auth
                        .record_audit(crate::auth::AuditEvent {
                            actor: principal.actor,
                            role: principal.role.as_str().to_string(),
                            workspace: req_workspace,
                            method: "POST".to_string(),
                            path: req_path,
                            status: StatusCode::FORBIDDEN,
                            detail: Some(msg.to_string()),
                        })
                        .await;
                    return (StatusCode::FORBIDDEN, Json(json!({ "error": msg }))).into_response();
                }
                state
                    .auth
                    .record_audit(crate::auth::AuditEvent {
                        actor: principal.actor,
                        role: principal.role.as_str().to_string(),
                        workspace: req_workspace,
                        method: "POST".to_string(),
                        path: req_path,
                        status: StatusCode::ACCEPTED,
                        detail: Some("webhook accepted via API credentials".to_string()),
                    })
                    .await;
            }
            Ok(false) => {}
            Err(err) => {
                tracing::error!(error = %err, "failed to verify webhook authentication state");
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(json!({ "error": "authentication backend unavailable" })),
                )
                    .into_response();
            }
        }
    }

    let payload = if body.is_empty() {
        default_empty_obj()
    } else {
        match serde_json::from_slice::<serde_json::Value>(&body) {
            Ok(val) => val,
            Err(err) => {
                return error_response(RustflowError::InvalidInput(format!(
                    "invalid webhook JSON body: {err}"
                )));
            }
        }
    };

    if !can_buffer(&state).await {
        return unavailable();
    }
    state.metrics.inc_webhook_requests();
    let now = now_utc();
    let event = Event {
        id: EventId::new(),
        name: format!("rustflow.webhook.{slug}"),
        resource_id: slug,
        resource_kind: "webhook".to_string(),
        payload,
        occurred_at: now,
        received_at: now,
    };

    let mut keys = headers.get_all("idempotency-key").iter();
    let key = match keys.next() {
        None => None,
        Some(v) => match v.to_str() {
            Ok(key) if !key.trim().is_empty() && key.len() <= 256 && keys.next().is_none() => {
                Some(key)
            }
            _ => {
                return error_response(RustflowError::InvalidInput(
                    "provide one nonblank Idempotency-Key of at most 256 bytes".into(),
                ));
            }
        },
    };
    match state.events.webhook(event, key).await {
        Ok(saved) => (StatusCode::ACCEPTED, Json(json!({ "event": saved }))).into_response(),
        Err(RustflowError::Database(_)) => unavailable(),
        Err(err) => error_response(err),
    }
}

async fn list_automations(
    State(state): State<HttpState>,
    Query(q): Query<PaginationQuery>,
) -> Response {
    let pagination = Pagination::new(q.limit.unwrap_or(50), q.offset.unwrap_or(0));
    match state
        .coordinator
        .storage()
        .automations()
        .list_automations(pagination)
        .await
    {
        Ok(automations) => {
            (StatusCode::OK, Json(json!({ "automations": automations }))).into_response()
        }
        Err(err) => error_response(err),
    }
}

async fn upsert_automation(
    State(state): State<HttpState>,
    Json(req): Json<UpsertAutomationRequest>,
) -> Response {
    match state
        .coordinator
        .storage()
        .automations()
        .upsert_automation(UpsertAutomation {
            name: req.name,
            enabled: req.enabled,
            trigger: req.trigger,
            actions: req.actions,
        })
        .await
    {
        Ok(automation) => {
            (StatusCode::OK, Json(json!({ "automation": automation }))).into_response()
        }
        Err(err) => error_response(err),
    }
}
