//! Idempotent deployment scheduler generating upcoming `Scheduled` flow runs.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration as StdDuration;

use chrono::{DateTime, Duration, Utc};
use rustflow_core::{
    ApplyFlowRunState, CollisionStrategy, CreateFlowRun, FlowRunId, Result, RunState, StateType,
    WorkPoolId, now_utc,
};
use rustflow_storage::StorageBackend;
use tokio_util::sync::CancellationToken;

use crate::schedule::upcoming_occurrences_anchored;

/// Callback invoked whenever a scheduled run is ready for immediate claiming on a work pool.
pub type WorkAvailableCallback = Arc<dyn Fn(WorkPoolId) + Send + Sync>;

/// Callback invoked when `collision_strategy = cancel_old` cancels an active run.
pub type RunCancelCallback = Arc<dyn Fn(FlowRunId, String) + Send + Sync>;

/// Timing configuration for [`SchedulerService`].
#[derive(Copy, Clone, Debug)]
pub struct SchedulerConfig {
    pub poll_interval: StdDuration,
    pub lookahead: Duration,
    pub max_runs_per_deployment: usize,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        Self {
            poll_interval: StdDuration::from_secs(5),
            lookahead: Duration::seconds(60),
            max_runs_per_deployment: 10,
        }
    }
}

/// Metrics returned by a single scheduler evaluation pass.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct SchedulerTickSummary {
    pub deployments_evaluated: usize,
    pub runs_created: usize,
}

/// Background service evaluating active deployment schedules idempotently.
#[derive(Clone)]
pub struct SchedulerService {
    storage: Arc<dyn StorageBackend>,
    config: SchedulerConfig,
    work_notifier: Option<WorkAvailableCallback>,
    cancel_notifier: Option<RunCancelCallback>,
}

impl std::fmt::Debug for SchedulerService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SchedulerService")
            .field("config", &self.config)
            .field("has_notifier", &self.work_notifier.is_some())
            .field("has_cancel_notifier", &self.cancel_notifier.is_some())
            .finish_non_exhaustive()
    }
}

impl SchedulerService {
    #[must_use]
    pub fn new(storage: Arc<dyn StorageBackend>, config: SchedulerConfig) -> Self {
        Self {
            storage,
            config,
            work_notifier: None,
            cancel_notifier: None,
        }
    }

    #[must_use]
    pub fn with_work_notifier(mut self, notifier: WorkAvailableCallback) -> Self {
        self.work_notifier = Some(notifier);
        self
    }

    #[must_use]
    pub fn with_cancel_notifier(mut self, notifier: RunCancelCallback) -> Self {
        self.cancel_notifier = Some(notifier);
        self
    }

    /// Evaluates every active scheduled deployment across `[now, now + lookahead]`.
    pub async fn tick(&self, now: DateTime<Utc>) -> Result<SchedulerTickSummary> {
        let deployments = self
            .storage
            .deployments()
            .list_active_scheduled_deployments()
            .await?;

        let until = now + self.config.lookahead;
        let mut summary = SchedulerTickSummary {
            deployments_evaluated: deployments.len(),
            runs_created: 0,
        };

        for dep in deployments {
            let schedules = dep.effective_schedules();
            if schedules.is_empty() {
                continue;
            }
            let mut merged_occurrences = BTreeSet::new();
            for schedule in &schedules {
                match upcoming_occurrences_anchored(
                    schedule,
                    now,
                    until,
                    self.config.max_runs_per_deployment,
                    Some(dep.created_at),
                ) {
                    Ok(occ) => {
                        for ts in occ {
                            merged_occurrences.insert(ts);
                        }
                    }
                    Err(err) => {
                        tracing::warn!(
                            deployment_id = %dep.id,
                            deployment_name = %dep.name,
                            error = %err,
                            "skipping invalid schedule on deployment"
                        );
                    }
                }
            }

            for ts in merged_occurrences
                .into_iter()
                .take(self.config.max_runs_per_deployment)
            {
                let idempotency_key = format!("schedule:{}:{}", dep.id, ts.timestamp_micros());
                let existed = self
                    .storage
                    .flow_runs()
                    .list_flow_runs(
                        &rustflow_core::FlowRunFilter {
                            deployment_id: Some(dep.id),
                            scheduled_before: Some(ts),
                            ..Default::default()
                        },
                        rustflow_core::Pagination::new(100, 0),
                    )
                    .await
                    .map(|runs| {
                        runs.iter()
                            .any(|r| r.idempotency_key.as_deref() == Some(idempotency_key.as_str()))
                    })
                    .unwrap_or(false);

                if existed {
                    continue;
                }

                let mut initial_state = RunState::scheduled(Some(ts));
                if let Some(limit) = dep.concurrency_limit {
                    let active = self
                        .storage
                        .flow_runs()
                        .list_active_runs_by_deployment(dep.id)
                        .await?;
                    if active.len() as i64 >= limit {
                        match dep.collision_strategy {
                            CollisionStrategy::Enqueue => {}
                            CollisionStrategy::CancelNew => {
                                initial_state = RunState::cancelled().with_message(
                                    "deployment concurrency limit reached (collision_strategy=cancel_new)",
                                );
                            }
                            CollisionStrategy::CancelOld => {
                                let to_cancel = (active.len() as i64 + 1 - limit).max(0) as usize;
                                for old_run in active.into_iter().take(to_cancel) {
                                    let reason = "superseded by newer scheduled run (collision_strategy=cancel_old)".to_string();
                                    let target_state = if old_run.state_type == StateType::Running {
                                        RunState::cancelling().with_message(&reason)
                                    } else {
                                        RunState::cancelled().with_message(&reason)
                                    };
                                    match self
                                        .storage
                                        .flow_runs()
                                        .apply_flow_run_state(ApplyFlowRunState {
                                            flow_run_id: old_run.id,
                                            expected_version: old_run.version,
                                            state: target_state,
                                            reason: Some(reason.clone()),
                                        })
                                        .await
                                    {
                                        Ok(_) => {
                                            if let Some(ref cb) = self.cancel_notifier {
                                                cb(old_run.id, reason);
                                            }
                                        }
                                        Err(err) => {
                                            tracing::warn!(
                                                flow_run_id = %old_run.id,
                                                error = %err,
                                                "failed to cancel superseded run"
                                            );
                                        }
                                    }
                                }
                            }
                        }
                    }
                }

                let cmd = CreateFlowRun {
                    flow_id: dep.flow_id,
                    deployment_id: Some(dep.id),
                    work_pool_id: dep.work_pool_id,
                    work_queue_id: dep.work_queue_id,
                    parent_task_run_id: None,
                    root_flow_run_id: None,
                    name: format!("{}-{}", dep.name, ts.format("%Y%m%dT%H%M%SZ")),
                    initial_state,
                    parameters: dep.parameters.clone(),
                    idempotency_key: Some(idempotency_key),
                };

                let run = self.storage.flow_runs().create_flow_run(cmd).await?;
                summary.runs_created += 1;
                if ts <= now
                    && run.state_type == StateType::Scheduled
                    && let Some(pool_id) = run.work_pool_id
                    && let Some(ref notify) = self.work_notifier
                {
                    notify(pool_id);
                }
            }
        }

        Ok(summary)
    }

    /// Runs the scheduler loop until `shutdown` is cancelled.
    pub async fn run(self, shutdown: CancellationToken) {
        let mut ticker = tokio::time::interval(self.config.poll_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                () = shutdown.cancelled() => {
                    tracing::info!("scheduler service stopped");
                    break;
                }
                _ = ticker.tick() => {
                    if let Err(err) = self.tick(now_utc()).await {
                        tracing::error!(error = %err, "scheduler tick failed");
                    }
                }
            }
        }
    }
}
