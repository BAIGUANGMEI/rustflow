//! Operator-only durable waits. Requests are short even for long-running timers.
use axum::Json;
use axum::extract::{Path, State};
use axum::response::{IntoResponse, Response};
use rustflow_core::Result;
use rustflow_storage::{WaitRecord, WaitSpec};

use crate::http::{HttpState, error_response};

fn reply(result: Result<WaitRecord>) -> Response {
    match result {
        Ok(wait) => ([("cache-control", "no-store")], Json(wait)).into_response(),
        Err(e) => error_response(e),
    }
}

pub(crate) async fn register(
    State(state): State<HttpState>,
    Path((execution, key)): Path<(String, String)>,
    Json(spec): Json<WaitSpec>,
) -> Response {
    let repo = state.coordinator.storage().waits();
    reply(repo.register_wait(&execution, &key, &spec).await)
}

pub(crate) async fn read(
    State(state): State<HttpState>,
    Path((execution, key)): Path<(String, String)>,
) -> Response {
    let repo = state.coordinator.storage().waits();
    reply(repo.get_wait(&execution, &key).await)
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Signal {
    version: String,
    request_id: String,
    value: serde_json::Value,
}

pub(crate) async fn signal(
    State(state): State<HttpState>,
    axum::Extension(principal): axum::Extension<crate::auth::AuthPrincipal>,
    Path((execution, key)): Path<(String, String)>,
    Json(signal): Json<Signal>,
) -> Response {
    let result = rustflow_storage::WaitOutcome {
        status: rustflow_storage::WaitStatus::Signalled,
        request_id: signal.request_id,
        actor: principal.actor,
        value: signal.value,
        recorded_ms: None,
    };
    let repo = state.coordinator.storage().waits();
    reply(
        repo.finish_wait(&execution, &key, &signal.version, &result)
            .await,
    )
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Decision {
    version: String,
    request_id: String,
    approve: bool,
    comment: Option<String>,
}

pub(crate) async fn decide(
    State(state): State<HttpState>,
    axum::Extension(principal): axum::Extension<crate::auth::AuthPrincipal>,
    Path((execution, key)): Path<(String, String)>,
    Json(decision): Json<Decision>,
) -> Response {
    use rustflow_storage::WaitStatus;
    // Even in local open-admin mode a human decision requires an identity.
    if principal.is_anonymous {
        return (
            axum::http::StatusCode::FORBIDDEN,
            Json(serde_json::json!({"error":"authenticated reviewer required"})),
        )
            .into_response();
    }
    let result = rustflow_storage::WaitOutcome {
        status: if decision.approve {
            WaitStatus::Approved
        } else {
            WaitStatus::Rejected
        },
        request_id: decision.request_id,
        actor: principal.actor,
        value: serde_json::json!(decision.comment),
        recorded_ms: Some(rustflow_core::now_utc().timestamp_millis()),
    };
    let repo = state.coordinator.storage().waits();
    reply(
        repo.finish_wait(&execution, &key, &decision.version, &result)
            .await,
    )
}
