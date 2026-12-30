//! Idempotent deployment scheduler generating upcoming `Scheduled` flow runs.

use std::sync::Arc;
use std::time::Duration as StdDuration;

use chrono::{DateTime, Duration, Utc};
use rustflow_core::{CreateFlowRun, Result, RunState, StateType, WorkPoolId, now_utc};
use rustflow_storage::StorageBackend;
use tokio_util::sync::CancellationToken;

use crate::schedule::upcoming_occurrences_anchored;

/// Callback invoked whenever a scheduled run is ready for immediate claiming on a work pool.
pub type WorkAvailableCallback = Arc<dyn Fn(WorkPoolId) + Send + Sync>;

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
}

impl std::fmt::Debug for SchedulerService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SchedulerService")
            .field("config", &self.config)
            .field("has_notifier", &self.work_notifier.is_some())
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
        }
    }

    #[must_use]
    pub fn with_work_notifier(mut self, notifier: WorkAvailableCallback) -> Self {
        self.work_notifier = Some(notifier);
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
            let Some(ref schedule) = dep.schedule else {
                continue;
            };
            let occurrences = match upcoming_occurrences_anchored(
                schedule,
                now,
                until,
                self.config.max_runs_per_deployment,
                Some(dep.created_at),
            ) {
                Ok(occ) => occ,
                Err(err) => {
                    tracing::warn!(
                        deployment_id = %dep.id,
                        deployment_name = %dep.name,
                        error = %err,
                        "skipping deployment with invalid schedule"
                    );
                    continue;
                }
            };

            for ts in occurrences {
                let idempotency_key = format!("schedule:{}:{}", dep.id, ts.timestamp_micros());
                let existed = self
                    .storage
                    .flow_runs()
                    .list_flow_runs(
                        &rustflow_core::FlowRunFilter {
                            flow_id: Some(dep.flow_id),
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

                let cmd = CreateFlowRun {
                    flow_id: dep.flow_id,
                    deployment_id: Some(dep.id),
                    work_pool_id: dep.work_pool_id,
                    parent_task_run_id: None,
                    root_flow_run_id: None,
                    name: format!("{}-{}", dep.name, ts.format("%Y%m%dT%H%M%SZ")),
                    initial_state: RunState::scheduled(Some(ts)),
                    parameters: dep.parameters.clone(),
                    idempotency_key: Some(idempotency_key),
                };

                let run = self.storage.flow_runs().create_flow_run(cmd).await?;
                if !existed {
                    summary.runs_created += 1;
                }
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
