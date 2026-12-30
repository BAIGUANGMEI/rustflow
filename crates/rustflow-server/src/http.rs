//! Axum HTTP/JSON inspection and control endpoints multiplexed on the same port as gRPC.

use std::str::FromStr;
use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use rustflow_core::{
    CreateFlowRun, DeploymentId, FlowId, FlowRunFilter, FlowRunId, Pagination, RunKind, RunState,
    RustflowError, Schedule, StateType, UpsertConcurrencyLimit, UpsertDeployment, UpsertWorkPool,
    WorkPoolId, now_utc,
};
use serde::Deserialize;
use serde_json::json;

use crate::coordinator::OrchestrationCoordinator;
use crate::work_hub::WorkNotifyHub;

#[derive(Clone, Debug)]
pub(crate) struct HttpState {
    pub(crate) coordinator: OrchestrationCoordinator,
    pub(crate) work_hub: Arc<WorkNotifyHub>,
}

#[derive(Debug, Deserialize)]
struct ListFlowRunsQuery {
    flow_id: Option<String>,
    state_type: Option<String>,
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
struct UpsertWorkPoolRequest {
    name: String,
    pool_type: String,
    #[serde(default = "default_empty_obj")]
    base_job_template: serde_json::Value,
    #[serde(default)]
    paused: bool,
}

#[derive(Debug, Deserialize)]
struct UpsertDeploymentRequest {
    flow_id: String,
    work_pool_id: Option<String>,
    name: String,
    schedule: Option<Schedule>,
    #[serde(default = "default_empty_obj")]
    parameters: serde_json::Value,
    #[serde(default)]
    paused: bool,
}

#[derive(Debug, Deserialize)]
struct TriggerDeploymentRequest {
    parameters: Option<serde_json::Value>,
    name: Option<String>,
}

fn default_empty_obj() -> serde_json::Value {
    serde_json::Value::Object(serde_json::Map::new())
}

fn error_response(err: RustflowError) -> Response {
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

/// Builds the HTTP/JSON inspection router.
///
/// NOTE: intentionally defines NO `.fallback(...)` so it can be merged cleanly
/// with Tonic's `Routes::into_axum_router()` on a single TCP port.
pub(crate) fn build_http_router(
    coordinator: OrchestrationCoordinator,
    work_hub: Arc<WorkNotifyHub>,
) -> Router {
    let state = HttpState {
        coordinator,
        work_hub,
    };
    Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/api/v1/flows", get(list_flows))
        .route("/api/v1/flow-runs", get(list_flow_runs))
        .route("/api/v1/flow-runs/{id}", get(get_flow_run))
        .route(
            "/api/v1/flow-runs/{id}/transitions",
            get(list_flow_run_transitions),
        )
        .route("/api/v1/flow-runs/{id}/logs", get(list_flow_run_logs))
        .route("/api/v1/flow-runs/{id}/cancel", post(cancel_flow_run))
        .route("/api/v1/concurrency-limits", post(upsert_concurrency_limit))
        .route(
            "/api/v1/work-pools",
            get(list_work_pools).post(upsert_work_pool),
        )
        .route("/api/v1/work-pools/{id}/workers", get(list_workers))
        .route(
            "/api/v1/deployments",
            get(list_deployments).post(upsert_deployment),
        )
        .route("/api/v1/deployments/{id}/run", post(trigger_deployment))
        .with_state(state)
}

async fn healthz() -> impl IntoResponse {
    (StatusCode::OK, Json(json!({ "status": "ok" })))
}

async fn readyz(State(state): State<HttpState>) -> Response {
    let coord = state.coordinator;
    match coord.storage().health_check().await {
        Ok(()) => (
            StatusCode::OK,
            Json(json!({
                "status": "ready",
                "backend": coord.storage().backend_name(),
            })),
        )
            .into_response(),
        Err(err) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "status": "unavailable", "error": err.to_string() })),
        )
            .into_response(),
    }
}

async fn list_flows(State(state): State<HttpState>, Query(q): Query<PaginationQuery>) -> Response {
    let coord = state.coordinator;
    let pagination = Pagination::new(q.limit.unwrap_or(50), q.offset.unwrap_or(0));
    match coord.storage().flows().list_flows(pagination).await {
        Ok(flows) => (StatusCode::OK, Json(json!({ "flows": flows }))).into_response(),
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

    let state_types = match q.state_type {
        Some(raw) => match StateType::from_str(&raw) {
            Ok(st) => Some(vec![st]),
            Err(err) => return error_response(err),
        },
        None => None,
    };

    let filter = FlowRunFilter {
        flow_id,
        state_types,
        ..FlowRunFilter::default()
    };
    let pagination = Pagination::new(q.limit.unwrap_or(50), q.offset.unwrap_or(0));

    match coord
        .storage()
        .flow_runs()
        .list_flow_runs(&filter, pagination)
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

    (
        StatusCode::OK,
        Json(json!({ "flow_run": flow_run, "task_runs": task_runs })),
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
    Query(q): Query<PaginationQuery>,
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
    let pagination = Pagination::new(q.limit.unwrap_or(200), q.offset.unwrap_or(0));

    match coord
        .storage()
        .logs()
        .list_logs_by_flow_run(flow_run_id, pagination)
        .await
    {
        Ok(logs) => (StatusCode::OK, Json(json!({ "logs": logs }))).into_response(),
        Err(err) => error_response(err),
    }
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
    Query(q): Query<PaginationQuery>,
) -> Response {
    let pagination = Pagination::new(q.limit.unwrap_or(50), q.offset.unwrap_or(0));
    match state
        .coordinator
        .storage()
        .work_pools()
        .list_work_pools(pagination)
        .await
    {
        Ok(pools) => (StatusCode::OK, Json(json!({ "work_pools": pools }))).into_response(),
        Err(err) => error_response(err),
    }
}

async fn upsert_work_pool(
    State(state): State<HttpState>,
    Json(req): Json<UpsertWorkPoolRequest>,
) -> Response {
    match state
        .coordinator
        .storage()
        .work_pools()
        .upsert_work_pool(UpsertWorkPool {
            name: req.name,
            pool_type: req.pool_type,
            base_job_template: req.base_job_template,
            paused: req.paused,
        })
        .await
    {
        Ok(pool) => (StatusCode::OK, Json(json!({ "work_pool": pool }))).into_response(),
        Err(err) => error_response(err),
    }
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
        Ok(workers) => (StatusCode::OK, Json(json!({ "workers": workers }))).into_response(),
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

    match state
        .coordinator
        .storage()
        .deployments()
        .upsert_deployment(UpsertDeployment {
            flow_id,
            work_pool_id,
            name: req.name,
            schedule: req.schedule,
            parameters: req.parameters,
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
    let parameters = req
        .as_ref()
        .and_then(|r| r.parameters.clone())
        .unwrap_or_else(|| dep.parameters.clone());
    let run_name = req
        .and_then(|r| r.name)
        .unwrap_or_else(|| format!("{}-manual", dep.name));

    let cmd = CreateFlowRun {
        flow_id: dep.flow_id,
        deployment_id: Some(dep.id),
        work_pool_id: dep.work_pool_id,
        parent_task_run_id: None,
        root_flow_run_id: None,
        name: run_name,
        initial_state: RunState::scheduled(Some(now_utc())),
        parameters,
        idempotency_key: None,
    };

    match state
        .coordinator
        .storage()
        .flow_runs()
        .create_flow_run(cmd)
        .await
    {
        Ok(run) => {
            if let Some(pool_id) = run.work_pool_id {
                state.work_hub.notify_pool(pool_id);
            }
            (StatusCode::CREATED, Json(json!({ "flow_run": run }))).into_response()
        }
        Err(err) => error_response(err),
    }
}
