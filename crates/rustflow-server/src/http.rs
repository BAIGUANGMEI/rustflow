//! Axum HTTP/JSON inspection and control endpoints multiplexed on the same port as gRPC.

use std::str::FromStr;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use rustflow_core::{
    FlowId, FlowRunFilter, FlowRunId, Pagination, RunKind, RustflowError, StateType,
    UpsertConcurrencyLimit,
};
use serde::Deserialize;
use serde_json::json;

use crate::coordinator::OrchestrationCoordinator;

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
pub(crate) fn build_http_router(coordinator: OrchestrationCoordinator) -> Router {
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
        .with_state(coordinator)
}

async fn healthz() -> impl IntoResponse {
    (StatusCode::OK, Json(json!({ "status": "ok" })))
}

async fn readyz(State(coord): State<OrchestrationCoordinator>) -> Response {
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

async fn list_flows(
    State(coord): State<OrchestrationCoordinator>,
    Query(q): Query<PaginationQuery>,
) -> Response {
    let pagination = Pagination::new(q.limit.unwrap_or(50), q.offset.unwrap_or(0));
    match coord.storage().flows().list_flows(pagination).await {
        Ok(flows) => (StatusCode::OK, Json(json!({ "flows": flows }))).into_response(),
        Err(err) => error_response(err),
    }
}

async fn list_flow_runs(
    State(coord): State<OrchestrationCoordinator>,
    Query(q): Query<ListFlowRunsQuery>,
) -> Response {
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

async fn get_flow_run(
    State(coord): State<OrchestrationCoordinator>,
    Path(id): Path<String>,
) -> Response {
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
    State(coord): State<OrchestrationCoordinator>,
    Path(id): Path<String>,
) -> Response {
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
    State(coord): State<OrchestrationCoordinator>,
    Path(id): Path<String>,
    Query(q): Query<PaginationQuery>,
) -> Response {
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
    State(coord): State<OrchestrationCoordinator>,
    Path(id): Path<String>,
    body: Option<Json<CancelRequest>>,
) -> Response {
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
    State(coord): State<OrchestrationCoordinator>,
    Json(req): Json<UpsertConcurrencyLimitRequest>,
) -> Response {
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
