//! Idempotent deployment scheduler generating upcoming `Scheduled` flow runs.

use std::collections::{BTreeSet, HashSet};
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
        let mut pools_to_notify: HashSet<WorkPoolId> = HashSet::new();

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
                if let Some(existing) = self
                    .storage
                    .flow_runs()
                    .get_flow_run_by_idempotency_key(&idempotency_key)
                    .await?
                {
                    if ts <= now
                        && existing.state_type == StateType::Scheduled
                        && let Some(pool_id) = existing.work_pool_id
                    {
                        pools_to_notify.insert(pool_id);
                    }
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
                                let mut cancelled = RunState::cancelled().with_message(
                                    "deployment concurrency limit reached (collision_strategy=cancel_new)",
                                );
                                cancelled.scheduled_time = Some(ts);
                                initial_state = cancelled;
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
                {
                    pools_to_notify.insert(pool_id);
                }
            }
        }

        // Also wake pools that already have overdue lookahead-created runs ready to claim.
        if let Some(ref notify) = self.work_notifier {
            for pool_id in pools_to_notify {
                notify(pool_id);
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

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use rustflow_core::{Schedule, UpsertDeployment, UpsertFlow, UpsertWorkPool};
    use rustflow_storage::SqliteStorage;
    use serde_json::json;

    use super::*;

    #[tokio::test]
    async fn cancel_new_deduplicates_across_repeated_ticks() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("sched", "cancel-new"))
            .await
            .unwrap();
        let pool = storage
            .work_pools()
            .upsert_work_pool(UpsertWorkPool::new("sched-pool", "process"))
            .await
            .unwrap();
        let anchor = now_utc() - Duration::seconds(5);
        let dep = storage
            .deployments()
            .upsert_deployment(UpsertDeployment {
                flow_id: flow.id,
                work_pool_id: Some(pool.id),
                name: "cn-dep".to_string(),
                schedule: Some(Schedule::Interval {
                    seconds: 60,
                    anchor_time: Some(anchor),
                }),
                concurrency_limit: Some(1),
                collision_strategy: CollisionStrategy::CancelNew,
                ..UpsertDeployment::new(flow.id, "cn-dep")
            })
            .await
            .unwrap();

        // Active run blocks new scheduled runs under CancelNew.
        storage
            .flow_runs()
            .create_flow_run(CreateFlowRun {
                flow_id: flow.id,
                deployment_id: Some(dep.id),
                work_pool_id: Some(pool.id),
                work_queue_id: None,
                parent_task_run_id: None,
                root_flow_run_id: None,
                name: "active-run".to_string(),
                initial_state: RunState::running(),
                parameters: json!({}),
                idempotency_key: None,
            })
            .await
            .unwrap();

        let scheduler = SchedulerService::new(
            storage.clone(),
            SchedulerConfig {
                poll_interval: StdDuration::from_secs(5),
                lookahead: Duration::seconds(60),
                max_runs_per_deployment: 10,
            },
        );
        let now = anchor + Duration::seconds(50);
        let s1 = scheduler.tick(now).await.unwrap();
        assert_eq!(s1.runs_created, 1);

        let s2 = scheduler.tick(now).await.unwrap();
        assert_eq!(s2.runs_created, 0);
    }

    #[tokio::test]
    async fn cancel_old_does_not_cancel_active_run_after_100_newer_runs() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("sched", "cancel-old-many"))
            .await
            .unwrap();
        let pool = storage
            .work_pools()
            .upsert_work_pool(UpsertWorkPool::new("co-pool", "process"))
            .await
            .unwrap();
        let anchor = now_utc() - Duration::seconds(10);
        let dep = storage
            .deployments()
            .upsert_deployment(UpsertDeployment {
                flow_id: flow.id,
                work_pool_id: Some(pool.id),
                name: "co-dep".to_string(),
                schedule: Some(Schedule::Interval {
                    seconds: 300,
                    anchor_time: Some(anchor),
                }),
                concurrency_limit: Some(1),
                collision_strategy: CollisionStrategy::CancelOld,
                ..UpsertDeployment::new(flow.id, "co-dep")
            })
            .await
            .unwrap();

        let scheduler = SchedulerService::new(
            storage.clone(),
            SchedulerConfig {
                poll_interval: StdDuration::from_secs(5),
                lookahead: Duration::seconds(60),
                max_runs_per_deployment: 10,
            },
        );
        let tick_at = anchor + Duration::seconds(280);
        let s1 = scheduler.tick(tick_at).await.unwrap();
        assert_eq!(s1.runs_created, 1);

        // Insert 105 newer runs to push the scheduled slot past page 1 (limit=100).
        for i in 0..105 {
            storage
                .flow_runs()
                .create_flow_run(CreateFlowRun {
                    flow_id: flow.id,
                    deployment_id: Some(dep.id),
                    work_pool_id: Some(pool.id),
                    work_queue_id: None,
                    parent_task_run_id: None,
                    root_flow_run_id: None,
                    name: format!("filler-{i}"),
                    initial_state: RunState::completed(),
                    parameters: json!({}),
                    idempotency_key: None,
                })
                .await
                .unwrap();
        }
        let active = storage
            .flow_runs()
            .create_flow_run(CreateFlowRun {
                flow_id: flow.id,
                deployment_id: Some(dep.id),
                work_pool_id: Some(pool.id),
                work_queue_id: None,
                parent_task_run_id: None,
                root_flow_run_id: None,
                name: "live-run".to_string(),
                initial_state: RunState::running(),
                parameters: json!({}),
                idempotency_key: None,
            })
            .await
            .unwrap();

        let s2 = scheduler.tick(tick_at).await.unwrap();
        assert_eq!(s2.runs_created, 0);
        let still_running = storage.flow_runs().get_flow_run(active.id).await.unwrap();
        assert_eq!(still_running.state_type, StateType::Running);
    }

    #[tokio::test]
    async fn lookahead_created_run_notifies_work_pool_when_due() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("sched", "wakeup"))
            .await
            .unwrap();
        let pool = storage
            .work_pools()
            .upsert_work_pool(UpsertWorkPool::new("wake-pool", "process"))
            .await
            .unwrap();
        let t0 = now_utc();
        let due_at = t0 + Duration::seconds(10);
        storage
            .deployments()
            .upsert_deployment(UpsertDeployment {
                flow_id: flow.id,
                work_pool_id: Some(pool.id),
                name: "wake-dep".to_string(),
                schedule: Some(Schedule::Interval {
                    seconds: 300,
                    anchor_time: Some(due_at),
                }),
                ..UpsertDeployment::new(flow.id, "wake-dep")
            })
            .await
            .unwrap();

        let notified = Arc::new(Mutex::new(Vec::new()));
        let notified_clone = notified.clone();
        let scheduler = SchedulerService::new(
            storage,
            SchedulerConfig {
                poll_interval: StdDuration::from_secs(5),
                lookahead: Duration::seconds(30),
                max_runs_per_deployment: 5,
            },
        )
        .with_work_notifier(Arc::new(move |pid| {
            notified_clone.lock().unwrap().push(pid);
        }));

        let s1 = scheduler.tick(t0).await.unwrap();
        assert_eq!(s1.runs_created, 1);
        assert!(notified.lock().unwrap().is_empty());

        let s2 = scheduler.tick(due_at).await.unwrap();
        assert_eq!(s2.runs_created, 0);
        assert_eq!(*notified.lock().unwrap(), vec![pool.id]);
    }
}
