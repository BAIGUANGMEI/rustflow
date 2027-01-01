//! Checkpoint reads and conditional writes share the operator-only API.
use axum::Json;
use axum::extract::{Path, State};
use axum::response::{IntoResponse, Response};
use rustflow_core::RustflowError;
use serde::Deserialize;
use serde_json::Value;

use crate::http::{HttpState, error_response};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Write {
    expected_revision: i64,
    value: Value,
}

pub(crate) async fn read(
    State(state): State<HttpState>,
    Path((execution, step)): Path<(String, String)>,
) -> Response {
    let repo = state.coordinator.storage().checkpoints();
    match repo.checkpoint(&execution, &step).await {
        Ok(Some(record)) => ([("cache-control", "no-store")], Json(record)).into_response(),
        Ok(None) => error_response(RustflowError::NotFound {
            entity: "checkpoint",
            id: step,
        }),
        Err(e) => error_response(e),
    }
}

pub(crate) async fn write(
    State(state): State<HttpState>,
    Path((execution, step)): Path<(String, String)>,
    Json(body): Json<Write>,
) -> Response {
    let repo = state.coordinator.storage().checkpoints();
    match repo
        .save_checkpoint(&execution, &step, body.expected_revision, &body.value)
        .await
    {
        Ok(record) => Json(record).into_response(),
        Err(e) => error_response(e),
    }
}
