//! Persist the exact trigger and action definition rather than re-reading edited rules on retry.
use crate::{ActionContext, ActionExecutor};
use rustflow_core::{ActionSpec, Result, RustflowError, now_utc};
use rustflow_storage::{DeliveryJob, Lane, PendingAction, StorageBackend};
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

pub(crate) fn prepare(ctx: &ActionContext, actions: &[ActionSpec]) -> Result<Vec<PendingAction>> {
    // Reactive identities survive event redelivery. For timers the winning
    // transaction stores its new firing ID with the trigger marker.
    let firing = ctx
        .event
        .as_ref()
        .map(|e| e.id.to_string())
        .unwrap_or_else(|| uuid::Uuid::now_v7().to_string());
    actions
        .iter()
        .enumerate()
        .map(|(index, action)| {
            Ok(PendingAction {
                id: format!("rf:action:{}:{firing}:{index}", ctx.automation_id),
                snapshot: serde_json::to_string(&(ctx, action))
                    .map_err(|e| RustflowError::Serialization(e.to_string()))?,
            })
        })
        .collect()
}

async fn execute(job: &DeliveryJob, executor: &dyn ActionExecutor) -> Result<()> {
    let (ctx, action): (ActionContext, ActionSpec) =
        serde_json::from_str(job.body.as_deref().unwrap_or(""))
            .map_err(|err| RustflowError::Serialization(err.to_string()))?;
    tokio::time::timeout(
        Duration::from_secs(40),
        executor.execute_keyed(&action, &ctx, Some(&job.id)),
    )
    .await
    .map_err(|_| RustflowError::Internal("action timed out".into()))?
}

async fn attempt(
    storage: Arc<dyn StorageBackend>,
    executor: Arc<dyn ActionExecutor>,
    job: DeliveryJob,
) {
    let repo = storage.events();
    let result = match execute(&job, executor.as_ref()).await {
        Ok(()) => repo.finish_job(&job).await,
        Err(err) => {
            // Do not copy user payloads, headers or webhook URLs into diagnostics.
            let reason = match err {
                RustflowError::InvalidInput(_) => "invalid action configuration",
                RustflowError::Serialization(_) => "invalid action snapshot",
                RustflowError::NotFound { .. } => "action target not found",
                RustflowError::Database(_) => "action storage error",
                _ => "action execution failed or result unknown",
            };
            tracing::warn!(job_id=%job.id,attempt=job.attempts,reason,"automation action incomplete");
            repo.retry_job(
                &job,
                crate::ingestor::retry_at(&job),
                reason,
                job.attempts >= 8
                    || matches!(
                        err,
                        RustflowError::InvalidInput(_) | RustflowError::Serialization(_)
                    ),
            )
            .await
        }
    };
    if let Err(err) = result {
        tracing::error!(job_id=%job.id,error=%err,"failed to commit action result");
    }
}

/// A claim is taken only when execution capacity is available.
pub async fn run_action_worker(
    storage: Arc<dyn StorageBackend>,
    executor: Arc<dyn ActionExecutor>,
    shutdown: CancellationToken,
) {
    let mut tasks = JoinSet::new();
    let mut tick = tokio::time::interval(Duration::from_millis(50));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            ()=shutdown.cancelled()=>break,
            Some(result)=tasks.join_next(),if !tasks.is_empty()=>{
                if let Err(err)=result {tracing::warn!(error=%err,"action task stopped early");}
            }
            _=tick.tick(),if tasks.len()<32=>{
                match storage.events().claim_jobs(Lane::Action,now_utc().timestamp_millis(),(32-tasks.len()) as i64).await {
                    Ok(jobs)=>for job in jobs {
                        tasks.spawn(attempt(storage.clone(),executor.clone(),job));
                    },
                    Err(err)=>tracing::warn!(error=%err,"failed to claim automation actions"),
                }
            }
        }
    }
    while tasks.join_next().await.is_some() {}
}
