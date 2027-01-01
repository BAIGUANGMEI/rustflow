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

/// A replica may crash anywhere in this loop. The run stays discoverable
/// until its versioned transition commits. Pool notifications are hints.
pub(crate) async fn wake_loop(
    metrics: std::sync::Arc<crate::metrics::MetricsRegistry>,
    db: std::sync::Arc<dyn rustflow_storage::StorageBackend>,
    hub: std::sync::Arc<crate::work_hub::WorkNotifyHub>,
    shutdown: tokio_util::sync::CancellationToken,
) {
    use rustflow_core::{ApplyFlowRunState, RunState, RustflowError};
    use std::sync::atomic::Ordering::Relaxed;
    const PAGE: u32 = 128;
    const PAGES_PER_TICK: usize = 4;
    let mut after = None;
    let mut tick = tokio::time::interval(std::time::Duration::from_secs(1));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            () = shutdown.cancelled() => break,
            _ = tick.tick() => (),
        }
        for _ in 0..PAGES_PER_TICK {
            if shutdown.is_cancelled() {
                return;
            }
            let ready = match db.waits().ready_wait_runs_after(after, PAGE).await {
                Ok(ready) => ready,
                Err(err) => {
                    metrics.wait_wake_scan_errors.fetch_add(1, Relaxed);
                    tracing::warn!(%err, "failed to read due durable waits");
                    break;
                }
            };
            // A successful empty scan is still proof that this process is polling.
            metrics
                .wait_wake_last_scan
                .store(rustflow_core::now_utc().timestamp().max(0) as u64, Relaxed);
            // Advance past failures and CAS races too. Wrap only at the end
            // so a full page of failing transitions cannot hide later runs.
            let at_end = ready.len() < PAGE as usize;
            after = if at_end {
                None
            } else {
                ready.last().map(|row| row.0)
            };
            let mut first_failure = None;
            let mut failed = 0;
            for (id, version) in ready {
                if shutdown.is_cancelled() {
                    return;
                }
                let cmd = ApplyFlowRunState {
                    flow_run_id: id,
                    expected_version: version,
                    state: RunState::scheduled(None),
                    reason: Some("durable wait resolved".into()),
                };
                match db.flow_runs().apply_flow_run_state(cmd).await {
                    Ok(run) => {
                        metrics.wait_wake_scheduled.fetch_add(1, Relaxed);
                        if let Some(pool) = run.work_pool_id {
                            hub.notify_pool(pool);
                        }
                    }
                    Err(RustflowError::VersionMismatch { .. }) => {
                        metrics.wait_wake_conflicts.fetch_add(1, Relaxed);
                    }
                    Err(err) => {
                        metrics.wait_wake_failures.fetch_add(1, Relaxed);
                        failed += 1;
                        first_failure.get_or_insert((id, err));
                    }
                }
            }
            // Keep diagnostics bounded even when every write in a page fails.
            if let Some((id, err)) = first_failure {
                tracing::warn!(failed, first_run=%id, %err, "failed to schedule resolved waits in this page");
            }
            if at_end {
                break;
            }
        }
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Page {
    kind: Option<rustflow_storage::WaitKind>,
    limit: Option<u32>,
    after_execution: Option<String>,
    after_key: Option<String>,
}

pub(crate) async fn list(
    State(state): State<HttpState>,
    axum::extract::Query(page): axum::extract::Query<Page>,
) -> Response {
    let repo = state.coordinator.storage().waits();
    let cursor = match (page.after_execution.as_deref(), page.after_key.as_deref()) {
        (Some(id), Some(key)) => Some((id, key)),
        (None, None) => None,
        _ => {
            return error_response(rustflow_core::RustflowError::InvalidInput(
                "both after_execution and after_key are required".into(),
            ));
        }
    };
    match repo
        .pending_waits(page.kind, cursor, page.limit.unwrap_or(50))
        .await
    {
        Ok(waits) => (
            [("cache-control", "no-store")],
            Json(serde_json::json!({"waits":waits})),
        )
            .into_response(),
        Err(err) => error_response(err),
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Cancel {
    version: String,
    request_id: String,
    reason: String,
}

pub(crate) async fn cancel(
    State(state): State<HttpState>,
    axum::Extension(principal): axum::Extension<crate::auth::AuthPrincipal>,
    Path((execution, key)): Path<(String, String)>,
    Json(request): Json<Cancel>,
) -> Response {
    if principal.is_anonymous {
        return (
            axum::http::StatusCode::FORBIDDEN,
            Json(serde_json::json!({"error":"authenticated operator required"})),
        )
            .into_response();
    }
    let result = rustflow_storage::WaitOutcome {
        status: rustflow_storage::WaitStatus::Cancelled,
        request_id: request.request_id,
        actor: principal.actor,
        value: serde_json::Value::String(request.reason),
        recorded_ms: Some(rustflow_core::now_utc().timestamp_millis()),
    };
    let repo = state.coordinator.storage().waits();
    reply(
        repo.finish_wait(&execution, &key, &request.version, &result)
            .await,
    )
}

pub(crate) async fn summary(State(state): State<HttpState>) -> Response {
    match crate::http::probe(state.coordinator.storage().waits().wait_summary()).await {
        Some(snapshot) => ([("cache-control", "no-store")], Json(snapshot)).into_response(),
        None => (
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({"error":"wait summary unavailable"})),
        )
            .into_response(),
    }
}
