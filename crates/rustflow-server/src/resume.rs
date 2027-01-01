//! Re-enter a failed deployment as a new attempt with its exact stored parameters.
use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use rustflow_core::{
    CreateFlowRun, FlowRun, FlowRunId, Result, RustflowError, StateType, validate_run_parameters,
};
use rustflow_storage::{FlowRunCreation, plan_deployment_run};
use serde::Deserialize;
use serde_json::json;

use crate::http::{HttpState, error_response};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ResumeRequest {
    execution_id: String,
}

pub(crate) async fn resume(
    State(state): State<HttpState>,
    Path(id): Path<FlowRunId>,
    Json(req): Json<ResumeRequest>,
) -> Response {
    match create_attempt(&state, id, &req.execution_id).await {
        Ok(outcome) => {
            let (status, run) = match outcome {
                FlowRunCreation::Created(run) => (StatusCode::CREATED, run),
                FlowRunCreation::Existing(run) => (StatusCode::OK, run),
            };
            if run.state_type == StateType::Scheduled
                && let Some(pool) = run.work_pool_id
            {
                state.work_hub.notify_pool(pool);
            }
            (status, Json(json!({"flow_run":run, "resumed_from":id}))).into_response()
        }
        Err(err) => error_response(err),
    }
}

fn conflict(reason: &str) -> RustflowError {
    RustflowError::Conflict(reason.into())
}

fn existing(source: &FlowRun, attempt: FlowRun) -> Result<FlowRunCreation> {
    if attempt.flow_id != source.flow_id
        || attempt.deployment_id != source.deployment_id
        || attempt.parameters != source.parameters
        || attempt.root_flow_run_id != Some(source.root_flow_run_id.unwrap_or(source.id))
    {
        return Err(conflict("resume key is in use by another run"));
    }
    Ok(FlowRunCreation::Existing(attempt))
}

async fn create_attempt(
    state: &HttpState,
    id: FlowRunId,
    execution: &str,
) -> Result<FlowRunCreation> {
    let db = state.coordinator.storage();
    let runs = db.flow_runs();
    let source = runs.get_flow_run(id).await?;
    if !matches!(source.state_type, StateType::Failed | StateType::Crashed)
        || source.parent_task_run_id.is_some()
    {
        return Err(conflict(
            "only failed or crashed root deployments can be resumed",
        ));
    }
    let dep_id = source
        .deployment_id
        .ok_or_else(|| conflict("missing deployment"))?;
    if source
        .parameters
        .get("execution_id")
        .and_then(|v| v.as_str())
        != Some(execution)
    {
        return Err(conflict("execution_id must match the source parameters"));
    }
    let key = format!("rustflow:resume:{id}");
    if let Some(attempt) = runs.get_flow_run_by_idempotency_key(&key).await? {
        return existing(&source, attempt);
    }
    if db
        .checkpoints()
        .list_checkpoints(execution, None, 1)
        .await?
        .is_empty()
    {
        return Err(conflict("no checkpoint for this execution"));
    }
    let dep = db.deployments().get_deployment(dep_id).await?;
    if dep.paused
        || dep.flow_id != source.flow_id
        || dep.work_pool_id.is_none()
        || dep.work_pool_id != source.work_pool_id
        || dep.work_queue_id != source.work_queue_id
    {
        return Err(conflict("deployment paused or routing changed"));
    }
    validate_run_parameters(&dep.parameter_schema, &source.parameters)?;
    let plan = plan_deployment_run(runs, &dep, None).await?;
    // A recovery request must never cancel another active run or permanently
    // consume its one attempt key on a capacity rejection.
    if !plan.superseded.is_empty() || plan.initial_state.state_type != StateType::Scheduled {
        return Err(conflict(
            "deployment at capacity, retry after active runs finish",
        ));
    }
    let cmd = CreateFlowRun {
        flow_id: source.flow_id,
        deployment_id: Some(dep_id),
        work_pool_id: dep.work_pool_id,
        work_queue_id: dep.work_queue_id,
        parent_task_run_id: None,
        root_flow_run_id: Some(source.root_flow_run_id.unwrap_or(source.id)),
        name: format!("{}-resume", dep.name),
        initial_state: plan.initial_state,
        parameters: source.parameters.clone(),
        idempotency_key: Some(key),
        skip_late_expiration: false,
    };
    match runs.create_flow_run_announced(cmd, Some(false)).await? {
        FlowRunCreation::Existing(attempt) => existing(&source, attempt),
        outcome => Ok(outcome),
    }
}
