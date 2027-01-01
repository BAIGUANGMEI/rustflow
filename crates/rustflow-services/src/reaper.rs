//! Background reaper reclaiming expired concurrency leases, marking stale workers offline,
//! expiring overdue `Scheduled` runs, and recovering orphaned `Pending`/`Running` runs.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration as StdDuration;

use chrono::{DateTime, Duration, Utc};
use rustflow_core::{
    ApplyFlowRunState, DeploymentId, FlowRun, FlowRunId, MAX_SCHEDULE_WINDOW_SECS, OrphanRunAction,
    ReaperSettings, Result, RunState, RustflowError, StateType, now_utc,
};
use rustflow_storage::StorageBackend;
use serde_json::json;
use tokio_util::sync::CancellationToken;

use crate::scheduler::WorkAvailableCallback;

const REAPER_BATCH_LIMIT: u32 = 200;

/// Callback invoked whenever the reaper transitions a flow run (expire, requeue, or crash).
pub type ReaperStateChangeCallback = Arc<dyn Fn(FlowRun, StateType, String) + Send + Sync>;

/// Timing and recovery policy configuration for [`LeaseReaperService`].
#[derive(Copy, Clone, Debug)]
pub struct ReaperConfig {
    pub interval: StdDuration,
    pub worker_stale_after: Duration,
    pub startup_grace: Duration,
    pub pending_timeout: Duration,
    pub orphan_pending_action: OrphanRunAction,
    pub orphan_running_action: OrphanRunAction,
    pub max_orphan_requeues: u32,
    pub default_late_run_expiration: Option<Duration>,
}

impl Default for ReaperConfig {
    fn default() -> Self {
        Self {
            interval: StdDuration::from_secs(5),
            worker_stale_after: Duration::seconds(60),
            startup_grace: Duration::seconds(60),
            pending_timeout: Duration::seconds(120),
            orphan_pending_action: OrphanRunAction::Requeue,
            orphan_running_action: OrphanRunAction::Crash,
            max_orphan_requeues: 3,
            default_late_run_expiration: None,
        }
    }
}

fn safe_window_duration(secs: i64) -> Duration {
    Duration::seconds(secs.clamp(0, MAX_SCHEDULE_WINDOW_SECS))
}

impl From<&ReaperSettings> for ReaperConfig {
    fn from(s: &ReaperSettings) -> Self {
        Self {
            interval: StdDuration::from_secs(s.interval_secs.max(1)),
            worker_stale_after: safe_window_duration(
                i64::try_from(s.worker_stale_after_secs.max(1)).unwrap_or(60),
            ),
            startup_grace: safe_window_duration(i64::try_from(s.startup_grace_secs).unwrap_or(60)),
            pending_timeout: safe_window_duration(
                i64::try_from(s.pending_timeout_secs).unwrap_or(120),
            ),
            orphan_pending_action: s.orphan_pending_action,
            orphan_running_action: s.orphan_running_action,
            max_orphan_requeues: s.max_orphan_requeues,
            default_late_run_expiration: None,
        }
    }
}

/// Metrics returned by a single reaper sweep.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct ReaperTickSummary {
    pub reaped_leases: u64,
    pub released_slots: i64,
    pub workers_marked_offline: u64,
    pub expired_scheduled_runs: u64,
    pub orphan_runs_requeued: u64,
    pub orphan_runs_crashed: u64,
    pub orphan_runs_cancelled: u64,
}

/// Periodically reclaims expired TTL leases, detects offline workers, expires late runs,
/// and recovers orphaned active runs.
#[derive(Clone)]
pub struct LeaseReaperService {
    storage: Arc<dyn StorageBackend>,
    config: ReaperConfig,
    work_notifier: Option<WorkAvailableCallback>,
    state_change_hook: Option<ReaperStateChangeCallback>,
}

impl std::fmt::Debug for LeaseReaperService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LeaseReaperService")
            .field("config", &self.config)
            .field("has_notifier", &self.work_notifier.is_some())
            .field("has_state_change_hook", &self.state_change_hook.is_some())
            .finish_non_exhaustive()
    }
}

impl LeaseReaperService {
    #[must_use]
    pub fn new(storage: Arc<dyn StorageBackend>, config: ReaperConfig) -> Self {
        Self {
            storage,
            config,
            work_notifier: None,
            state_change_hook: None,
        }
    }

    #[must_use]
    pub fn with_work_notifier(mut self, notifier: WorkAvailableCallback) -> Self {
        self.work_notifier = Some(notifier);
        self
    }

    #[must_use]
    pub fn with_state_change_hook(mut self, hook: ReaperStateChangeCallback) -> Self {
        self.state_change_hook = Some(hook);
        self
    }

    /// Executes one synchronous sweep at `now`, including worker-liveness and orphan checks.
    pub async fn tick(&self, now: DateTime<Utc>) -> Result<ReaperTickSummary> {
        self.tick_with_worker_liveness(now, true).await
    }

    /// Executes one sweep at `now`. When `include_worker_liveness` is `false` (during server
    /// `startup_grace`), surviving workers have time to reconnect before liveness/orphan checks run.
    pub async fn tick_with_worker_liveness(
        &self,
        now: DateTime<Utc>,
        include_worker_liveness: bool,
    ) -> Result<ReaperTickSummary> {
        let lease_summary = self.storage.leases().reap_expired_leases(now).await?;
        let expired_scheduled_runs = self.expire_late_scheduled_runs(now).await?;

        let (
            workers_marked_offline,
            orphan_runs_requeued,
            orphan_runs_crashed,
            orphan_runs_cancelled,
        ) = if include_worker_liveness {
            let stale_after = safe_window_duration(self.config.worker_stale_after.num_seconds());
            let worker_cutoff = now.checked_sub_signed(stale_after).unwrap_or(now);
            let offline = self
                .storage
                .workers()
                .mark_stale_workers_offline(worker_cutoff)
                .await?;
            let (requeued, crashed, cancelled) = self.recover_orphan_runs(now).await?;
            (offline, requeued, crashed, cancelled)
        } else {
            (0, 0, 0, 0)
        };

        Ok(ReaperTickSummary {
            reaped_leases: lease_summary.reaped_leases,
            released_slots: lease_summary.released_slots,
            workers_marked_offline,
            expired_scheduled_runs,
            orphan_runs_requeued,
            orphan_runs_crashed,
            orphan_runs_cancelled,
        })
    }

    async fn expire_late_scheduled_runs(&self, now: DateTime<Utc>) -> Result<u64> {
        let default_exp_secs = self
            .config
            .default_late_run_expiration
            .map(|d| d.num_seconds().clamp(0, MAX_SCHEDULE_WINDOW_SECS))
            .filter(|&s| s > 0);
        let candidates = self
            .storage
            .flow_runs()
            .list_expirable_scheduled_runs(now, default_exp_secs, REAPER_BATCH_LIMIT)
            .await?;
        if candidates.is_empty() {
            return Ok(0);
        }

        let mut dep_exp_cache: HashMap<DeploymentId, Option<Duration>> = HashMap::new();
        let mut expired = 0u64;

        for run in candidates {
            let Some(scheduled_at) = run.scheduled_start_time else {
                continue;
            };
            if run.skip_late_expiration {
                continue;
            }
            let expiration = if let Some(dep_id) = run.deployment_id {
                if let Some(&cached) = dep_exp_cache.get(&dep_id) {
                    cached
                } else {
                    let resolved = match self.storage.deployments().get_deployment(dep_id).await {
                        Ok(dep) => match dep.late_run_expiration_secs {
                            Some(s) if s <= 0 => None,
                            Some(s) => Some(safe_window_duration(s)),
                            None => self.config.default_late_run_expiration,
                        },
                        Err(_) => self.config.default_late_run_expiration,
                    };
                    dep_exp_cache.insert(dep_id, resolved);
                    resolved
                }
            } else {
                self.config.default_late_run_expiration
            };

            let Some(exp) = expiration else {
                continue;
            };
            let Some(expires_at) = scheduled_at.checked_add_signed(exp) else {
                continue;
            };
            if exp <= Duration::zero() || expires_at > now {
                continue;
            }

            let reason = format!(
                "scheduled run expired ({}s late)",
                (now - scheduled_at).num_seconds()
            );
            let target = RunState::cancelled().with_message(&reason);
            match self
                .storage
                .flow_runs()
                .transition_with_origin(
                    ApplyFlowRunState {
                        flow_run_id: run.id,
                        expected_version: run.version,
                        state: target,
                        reason: Some(reason.clone()),
                    },
                    rustflow_storage::TransitionOrigin::Reaper,
                )
                .await
            {
                Ok(updated) => {
                    expired += 1;
                    if let Some(ref hook) = self.state_change_hook {
                        hook(updated, StateType::Cancelled, reason);
                    }
                }
                Err(RustflowError::VersionMismatch { .. }) => {}
                Err(err) => return Err(err),
            }
        }

        Ok(expired)
    }

    async fn recover_orphan_runs(&self, now: DateTime<Utc>) -> Result<(u64, u64, u64)> {
        let mut seen: HashSet<FlowRunId> = HashSet::new();
        let mut orphans: Vec<FlowRun> = Vec::new();

        for run in self
            .storage
            .flow_runs()
            .list_active_runs_with_stale_worker(REAPER_BATCH_LIMIT)
            .await?
        {
            if seen.insert(run.id) {
                orphans.push(run);
            }
        }

        if self.config.pending_timeout > Duration::zero() {
            let timeout = safe_window_duration(self.config.pending_timeout.num_seconds());
            let pending_cutoff = now.checked_sub_signed(timeout).unwrap_or(now);
            for run in self
                .storage
                .flow_runs()
                .list_stale_pending_flow_runs(pending_cutoff, REAPER_BATCH_LIMIT)
                .await?
            {
                if seen.insert(run.id) {
                    orphans.push(run);
                }
            }
        }

        let mut requeued = 0u64;
        let mut crashed = 0u64;
        let mut cancelled = 0u64;

        for run in orphans {
            if run.state_type == StateType::Cancelling {
                let reason =
                    "orphaned cancelling run finalized: worker offline or stale".to_string();
                let target = RunState::cancelled().with_message(&reason);
                match self
                    .storage
                    .flow_runs()
                    .transition_with_origin(
                        ApplyFlowRunState {
                            flow_run_id: run.id,
                            expected_version: run.version,
                            state: target,
                            reason: Some(reason.clone()),
                        },
                        rustflow_storage::TransitionOrigin::Reaper,
                    )
                    .await
                {
                    Ok(updated) => {
                        cancelled += 1;
                        if let Some(pool_id) = updated.work_pool_id
                            && let Some(ref notify) = self.work_notifier
                        {
                            notify(pool_id);
                        }
                        if let Some(ref hook) = self.state_change_hook {
                            hook(updated, StateType::Cancelled, reason);
                        }
                    }
                    Err(RustflowError::VersionMismatch { .. }) => {}
                    Err(err) => return Err(err),
                }
                continue;
            }

            let action = if run.state_type == StateType::Pending {
                self.config.orphan_pending_action
            } else {
                self.config.orphan_running_action
            };
            let requeue_count = run.orphan_requeue_count;

            if action == OrphanRunAction::Requeue && requeue_count < self.config.max_orphan_requeues
            {
                let next_count = requeue_count.saturating_add(1);
                let reason = format!(
                    "requeued orphaned {} run (attempt {}/{})",
                    run.state_type, next_count, self.config.max_orphan_requeues
                );
                let mut details = if run.state_details.is_object() {
                    run.state_details.clone()
                } else {
                    json!({})
                };
                if let Some(map) = details.as_object_mut() {
                    map.insert("requeue_count".to_string(), json!(next_count));
                    map.insert("last_recovered_at".to_string(), json!(now.to_rfc3339()));
                }

                match self
                    .storage
                    .flow_runs()
                    .requeue_orphan_flow_run(
                        run.id,
                        run.version,
                        run.scheduled_start_time,
                        reason.clone(),
                        details,
                    )
                    .await
                {
                    Ok(updated) => {
                        requeued += 1;
                        if let Some(pool_id) = updated.work_pool_id
                            && let Some(ref notify) = self.work_notifier
                        {
                            notify(pool_id);
                        }
                        if let Some(ref hook) = self.state_change_hook {
                            hook(updated, StateType::Scheduled, reason);
                        }
                    }
                    Err(RustflowError::VersionMismatch { .. }) => {}
                    Err(err) => return Err(err),
                }
            } else {
                let reason = if action == OrphanRunAction::Requeue {
                    format!(
                        "orphaned {} run exceeded max_orphan_requeues ({})",
                        run.state_type, self.config.max_orphan_requeues
                    )
                } else {
                    format!("orphaned {} run: worker offline or stale", run.state_type)
                };
                let mut details = if run.state_details.is_object() {
                    run.state_details.clone()
                } else {
                    json!({})
                };
                if let Some(map) = details.as_object_mut() {
                    map.insert("requeue_count".to_string(), json!(requeue_count));
                }
                let mut target = RunState::new(StateType::Crashed).with_message(&reason);
                target.details = details;

                match self
                    .storage
                    .flow_runs()
                    .transition_with_origin(
                        ApplyFlowRunState {
                            flow_run_id: run.id,
                            expected_version: run.version,
                            state: target,
                            reason: Some(reason.clone()),
                        },
                        rustflow_storage::TransitionOrigin::Reaper,
                    )
                    .await
                {
                    Ok(updated) => {
                        crashed += 1;
                        // Wake the pool because crashing releases deployment/queue concurrency slots.
                        if let Some(pool_id) = updated.work_pool_id
                            && let Some(ref notify) = self.work_notifier
                        {
                            notify(pool_id);
                        }
                        if let Some(ref hook) = self.state_change_hook {
                            hook(updated, StateType::Crashed, reason);
                        }
                    }
                    Err(RustflowError::VersionMismatch { .. }) => {}
                    Err(err) => return Err(err),
                }
            }
        }

        Ok((requeued, crashed, cancelled))
    }

    /// Runs the reaper loop until `shutdown` is cancelled.
    pub async fn run(self, shutdown: CancellationToken) {
        let started_at = tokio::time::Instant::now();
        let startup_grace = self
            .config
            .startup_grace
            .to_std()
            .unwrap_or(StdDuration::ZERO);
        let mut ticker = tokio::time::interval(self.config.interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                () = shutdown.cancelled() => {
                    tracing::info!("lease reaper service stopped");
                    break;
                }
                _ = ticker.tick() => {
                    let now = now_utc();
                    let include_worker_liveness = started_at.elapsed() >= startup_grace;
                    match self.tick_with_worker_liveness(now, include_worker_liveness).await {
                        Ok(summary)
                            if summary.reaped_leases > 0
                                || summary.workers_marked_offline > 0
                                || summary.expired_scheduled_runs > 0
                                || summary.orphan_runs_requeued > 0
                                || summary.orphan_runs_crashed > 0
                                || summary.orphan_runs_cancelled > 0 =>
                        {
                            tracing::info!(?summary, include_worker_liveness, "reaper sweep completed");
                        }
                        Ok(_) => {}
                        Err(err) => {
                            tracing::error!(error = %err, "lease reaper tick failed");
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use rustflow_core::{
        CreateFlowRun, RegisterWorker, UpsertDeployment, UpsertFlow, UpsertWorkPool,
    };
    use rustflow_storage::SqliteStorage;

    use super::*;

    #[tokio::test]
    async fn expires_overdue_scheduled_runs_respecting_deployment_override_and_zero_disable() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("reap", "expire"))
            .await
            .unwrap();
        let dep_inherit = storage
            .deployments()
            .upsert_deployment(UpsertDeployment::new(flow.id, "inherit"))
            .await
            .unwrap();
        let dep_never = storage
            .deployments()
            .upsert_deployment(UpsertDeployment {
                late_run_expiration_secs: Some(0),
                ..UpsertDeployment::new(flow.id, "never")
            })
            .await
            .unwrap();
        let dep_short = storage
            .deployments()
            .upsert_deployment(UpsertDeployment {
                late_run_expiration_secs: Some(30),
                ..UpsertDeployment::new(flow.id, "short")
            })
            .await
            .unwrap();

        let now = now_utc();
        let mk_run = |name: &str, dep_id, scheduled| CreateFlowRun {
            flow_id: flow.id,
            deployment_id: Some(dep_id),
            work_pool_id: None,
            work_queue_id: None,
            parent_task_run_id: None,
            root_flow_run_id: None,
            name: name.to_string(),
            initial_state: RunState::scheduled(Some(scheduled)),
            parameters: json!({}),
            idempotency_key: None,
            skip_late_expiration: false,
        };
        let r_inherit = storage
            .flow_runs()
            .create_flow_run(mk_run(
                "inherit-late",
                dep_inherit.id,
                now - Duration::seconds(120),
            ))
            .await
            .unwrap();
        let r_never = storage
            .flow_runs()
            .create_flow_run(mk_run(
                "never-late",
                dep_never.id,
                now - Duration::seconds(600),
            ))
            .await
            .unwrap();
        let r_short = storage
            .flow_runs()
            .create_flow_run(mk_run(
                "short-late",
                dep_short.id,
                now - Duration::seconds(45),
            ))
            .await
            .unwrap();

        let reaper = LeaseReaperService::new(
            storage.clone(),
            ReaperConfig {
                default_late_run_expiration: Some(Duration::seconds(90)),
                ..ReaperConfig::default()
            },
        );
        let summary = reaper.tick(now).await.unwrap();
        assert_eq!(summary.expired_scheduled_runs, 2);

        assert_eq!(
            storage
                .flow_runs()
                .get_flow_run(r_inherit.id)
                .await
                .unwrap()
                .state_type,
            StateType::Cancelled
        );
        assert_eq!(
            storage
                .flow_runs()
                .get_flow_run(r_short.id)
                .await
                .unwrap()
                .state_type,
            StateType::Cancelled
        );
        assert_eq!(
            storage
                .flow_runs()
                .get_flow_run(r_never.id)
                .await
                .unwrap()
                .state_type,
            StateType::Scheduled
        );
    }

    #[tokio::test]
    async fn recovers_stale_pending_run_via_requeue_and_crashes_after_max_requeues() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("reap", "pending"))
            .await
            .unwrap();
        let pool = storage
            .work_pools()
            .upsert_work_pool(UpsertWorkPool::new("rp-pool", "process"))
            .await
            .unwrap();
        let run = storage
            .flow_runs()
            .create_flow_run(CreateFlowRun {
                flow_id: flow.id,
                deployment_id: None,
                work_pool_id: Some(pool.id),
                work_queue_id: None,
                parent_task_run_id: None,
                root_flow_run_id: None,
                name: "stuck-pending".to_string(),
                initial_state: RunState::pending(),
                parameters: json!({}),
                idempotency_key: None,
                skip_late_expiration: false,
            })
            .await
            .unwrap();

        let notified = Arc::new(Mutex::new(Vec::new()));
        let notified_clone = notified.clone();
        let reaper = LeaseReaperService::new(
            storage.clone(),
            ReaperConfig {
                pending_timeout: Duration::seconds(30),
                max_orphan_requeues: 1,
                ..ReaperConfig::default()
            },
        )
        .with_work_notifier(Arc::new(move |pid| {
            notified_clone.lock().unwrap().push(pid);
        }));

        // First recovery: requeue back to Scheduled with requeue_count=1.
        let s1 = reaper
            .tick(now_utc() + Duration::seconds(60))
            .await
            .unwrap();
        assert_eq!(s1.orphan_runs_requeued, 1);
        assert_eq!(s1.orphan_runs_crashed, 0);
        let after_requeue = storage.flow_runs().get_flow_run(run.id).await.unwrap();
        assert_eq!(after_requeue.state_type, StateType::Scheduled);
        assert_eq!(after_requeue.state_details["requeue_count"], json!(1));
        assert_eq!(*notified.lock().unwrap(), vec![pool.id]);

        // Re-claim into Pending again and time out -> exceeds max_orphan_requeues=1 -> Crashed.
        let claimed = storage
            .flow_runs()
            .claim_pending_flow_runs(pool.id, 1, now_utc() + Duration::seconds(60))
            .await
            .unwrap();
        assert_eq!(claimed.len(), 1);

        let s2 = reaper
            .tick(now_utc() + Duration::seconds(180))
            .await
            .unwrap();
        assert_eq!(s2.orphan_runs_requeued, 0);
        assert_eq!(s2.orphan_runs_crashed, 1);
        assert_eq!(
            storage
                .flow_runs()
                .get_flow_run(run.id)
                .await
                .unwrap()
                .state_type,
            StateType::Crashed
        );
    }

    #[tokio::test]
    async fn crashes_orphan_running_run_when_worker_offline_and_notifies_pool() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("reap", "running-offline"))
            .await
            .unwrap();
        let pool = storage
            .work_pools()
            .upsert_work_pool(UpsertWorkPool::new("ro-pool", "process"))
            .await
            .unwrap();
        let t0 = now_utc() - Duration::seconds(120);
        let worker = storage
            .workers()
            .register_worker(RegisterWorker::new(pool.id, "w-dead"), t0)
            .await
            .unwrap();
        let run = storage
            .flow_runs()
            .create_flow_run(CreateFlowRun {
                flow_id: flow.id,
                deployment_id: None,
                work_pool_id: Some(pool.id),
                work_queue_id: None,
                parent_task_run_id: None,
                root_flow_run_id: None,
                name: "orphan-run".to_string(),
                initial_state: RunState::scheduled(Some(t0)),
                parameters: json!({}),
                idempotency_key: None,
                skip_late_expiration: false,
            })
            .await
            .unwrap();
        let claimed = storage
            .flow_runs()
            .claim_pending_flow_runs_for_worker(pool.id, Some(worker.id), 1, t0)
            .await
            .unwrap();
        storage
            .flow_runs()
            .apply_flow_run_state(ApplyFlowRunState {
                flow_run_id: run.id,
                expected_version: claimed[0].version,
                state: RunState::running(),
                reason: None,
            })
            .await
            .unwrap();

        let notified = Arc::new(Mutex::new(Vec::new()));
        let notified_clone = notified.clone();
        let reaper = LeaseReaperService::new(storage.clone(), ReaperConfig::default())
            .with_work_notifier(Arc::new(move |pid| {
                notified_clone.lock().unwrap().push(pid);
            }));

        let s = reaper.tick(now_utc()).await.unwrap();
        assert_eq!(s.workers_marked_offline, 1);
        assert_eq!(s.orphan_runs_crashed, 1);
        assert_eq!(
            storage
                .flow_runs()
                .get_flow_run(run.id)
                .await
                .unwrap()
                .state_type,
            StateType::Crashed
        );
        assert_eq!(*notified.lock().unwrap(), vec![pool.id]);
    }

    #[tokio::test]
    async fn recovers_orphan_running_run_when_worker_restarts_with_same_name() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("reap", "session-mismatch"))
            .await
            .unwrap();
        let pool = storage
            .work_pools()
            .upsert_work_pool(UpsertWorkPool::new("sm-pool", "process"))
            .await
            .unwrap();
        let now = now_utc();
        let worker = storage
            .workers()
            .register_worker(RegisterWorker::new(pool.id, "w-same"), now)
            .await
            .unwrap();
        let run = storage
            .flow_runs()
            .create_flow_run(CreateFlowRun {
                flow_id: flow.id,
                deployment_id: None,
                work_pool_id: Some(pool.id),
                work_queue_id: None,
                parent_task_run_id: None,
                root_flow_run_id: None,
                name: "old-session-run".to_string(),
                initial_state: RunState::scheduled(Some(now)),
                parameters: json!({}),
                idempotency_key: None,
                skip_late_expiration: false,
            })
            .await
            .unwrap();
        let claimed = storage
            .flow_runs()
            .claim_pending_flow_runs_for_worker(pool.id, Some(worker.id), 1, now)
            .await
            .unwrap();
        storage
            .flow_runs()
            .apply_flow_run_state(ApplyFlowRunState {
                flow_run_id: run.id,
                expected_version: claimed[0].version,
                state: RunState::running(),
                reason: None,
            })
            .await
            .unwrap();

        // Worker restarts with the exact same name -> gets a fresh session_id.
        storage
            .workers()
            .register_worker(RegisterWorker::new(pool.id, "w-same"), now)
            .await
            .unwrap();

        let reaper = LeaseReaperService::new(storage.clone(), ReaperConfig::default());
        let s = reaper.tick(now).await.unwrap();
        assert_eq!(s.workers_marked_offline, 0);
        assert_eq!(s.orphan_runs_crashed, 1);
        assert_eq!(
            storage
                .flow_runs()
                .get_flow_run(run.id)
                .await
                .unwrap()
                .state_type,
            StateType::Crashed
        );
    }

    #[tokio::test]
    async fn startup_grace_suppresses_worker_liveness_until_grace_elapses() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("reap", "grace"))
            .await
            .unwrap();
        let pool = storage
            .work_pools()
            .upsert_work_pool(UpsertWorkPool::new("gr-pool", "process"))
            .await
            .unwrap();
        let old = now_utc() - Duration::seconds(120);
        let worker = storage
            .workers()
            .register_worker(RegisterWorker::new(pool.id, "w-survive"), old)
            .await
            .unwrap();
        let run = storage
            .flow_runs()
            .create_flow_run(CreateFlowRun {
                flow_id: flow.id,
                deployment_id: None,
                work_pool_id: Some(pool.id),
                work_queue_id: None,
                parent_task_run_id: None,
                root_flow_run_id: None,
                name: "live-during-restart".to_string(),
                initial_state: RunState::scheduled(Some(old)),
                parameters: json!({}),
                idempotency_key: None,
                skip_late_expiration: false,
            })
            .await
            .unwrap();
        let claimed = storage
            .flow_runs()
            .claim_pending_flow_runs_for_worker(pool.id, Some(worker.id), 1, old)
            .await
            .unwrap();
        storage
            .flow_runs()
            .apply_flow_run_state(ApplyFlowRunState {
                flow_run_id: run.id,
                expected_version: claimed[0].version,
                state: RunState::running(),
                reason: None,
            })
            .await
            .unwrap();

        let reaper = LeaseReaperService::new(storage.clone(), ReaperConfig::default());
        let s_grace = reaper
            .tick_with_worker_liveness(now_utc(), false)
            .await
            .unwrap();
        assert_eq!(s_grace.workers_marked_offline, 0);
        assert_eq!(s_grace.orphan_runs_crashed, 0);
        assert_eq!(
            storage
                .flow_runs()
                .get_flow_run(run.id)
                .await
                .unwrap()
                .state_type,
            StateType::Running
        );

        let s_after = reaper
            .tick_with_worker_liveness(now_utc(), true)
            .await
            .unwrap();
        assert_eq!(s_after.workers_marked_offline, 1);
        assert_eq!(s_after.orphan_runs_crashed, 1);
    }

    #[tokio::test]
    async fn orphan_requeue_count_survives_running_and_preserves_scheduled_time() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        storage.migrate().await.unwrap();
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("reaper", "poison-pill"))
            .await
            .unwrap();
        let pool = storage
            .work_pools()
            .upsert_work_pool(UpsertWorkPool::new("p-poison", "process"))
            .await
            .unwrap();
        let worker = storage
            .workers()
            .register_worker(RegisterWorker::new(pool.id, "w-poison"), now_utc())
            .await
            .unwrap();

        let original_sched = now_utc() - Duration::seconds(300);
        let run = storage
            .flow_runs()
            .create_flow_run(CreateFlowRun {
                flow_id: flow.id,
                deployment_id: None,
                work_pool_id: Some(pool.id),
                work_queue_id: None,
                parent_task_run_id: None,
                root_flow_run_id: None,
                name: "poison-run".to_string(),
                initial_state: RunState::scheduled(Some(original_sched)),
                parameters: json!({}),
                idempotency_key: None,
                skip_late_expiration: false,
            })
            .await
            .unwrap();

        let reaper = LeaseReaperService::new(
            storage.clone(),
            ReaperConfig {
                worker_stale_after: Duration::seconds(1),
                pending_timeout: Duration::zero(),
                orphan_running_action: OrphanRunAction::Requeue,
                max_orphan_requeues: 2,
                ..ReaperConfig::default()
            },
        );

        for expected_requeues in 1..=2u32 {
            let claimed = storage
                .flow_runs()
                .claim_pending_flow_runs_for_worker(pool.id, Some(worker.id), 1, now_utc())
                .await
                .unwrap();
            storage
                .flow_runs()
                .apply_flow_run_state(ApplyFlowRunState {
                    flow_run_id: run.id,
                    expected_version: claimed[0].version,
                    // Empty state_details simulating SDK Pending -> Running transition.
                    state: RunState::running(),
                    reason: None,
                })
                .await
                .unwrap();
            storage
                .workers()
                .heartbeat_worker(worker.id, "offline", now_utc())
                .await
                .unwrap();

            let s = reaper.tick(now_utc()).await.unwrap();
            assert_eq!(s.orphan_runs_requeued, 1);
            let after = storage.flow_runs().get_flow_run(run.id).await.unwrap();
            assert_eq!(after.state_type, StateType::Scheduled);
            assert_eq!(after.orphan_requeue_count, expected_requeues);
            assert_eq!(after.scheduled_start_time, Some(original_sched));

            storage
                .workers()
                .heartbeat_worker(worker.id, "online", now_utc())
                .await
                .unwrap();
        }

        // Third crash after max_orphan_requeues=2 must crash rather than requeue infinitely.
        let claimed = storage
            .flow_runs()
            .claim_pending_flow_runs_for_worker(pool.id, Some(worker.id), 1, now_utc())
            .await
            .unwrap();
        storage
            .flow_runs()
            .apply_flow_run_state(ApplyFlowRunState {
                flow_run_id: run.id,
                expected_version: claimed[0].version,
                state: RunState::running(),
                reason: None,
            })
            .await
            .unwrap();
        storage
            .workers()
            .heartbeat_worker(worker.id, "offline", now_utc())
            .await
            .unwrap();
        let s3 = reaper.tick(now_utc()).await.unwrap();
        assert_eq!(s3.orphan_runs_requeued, 0);
        assert_eq!(s3.orphan_runs_crashed, 1);
        let final_run = storage.flow_runs().get_flow_run(run.id).await.unwrap();
        assert_eq!(final_run.state_type, StateType::Crashed);
        assert_eq!(final_run.orphan_requeue_count, 2);
    }

    #[tokio::test]
    async fn cancels_orphaned_cancelling_run_directly_without_requeue() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        storage.migrate().await.unwrap();
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("reaper", "cancelling-orphan"))
            .await
            .unwrap();
        let pool = storage
            .work_pools()
            .upsert_work_pool(UpsertWorkPool::new("p-cancel", "process"))
            .await
            .unwrap();
        let worker = storage
            .workers()
            .register_worker(RegisterWorker::new(pool.id, "w-cancel"), now_utc())
            .await
            .unwrap();
        let run = storage
            .flow_runs()
            .create_flow_run(CreateFlowRun {
                flow_id: flow.id,
                deployment_id: None,
                work_pool_id: Some(pool.id),
                work_queue_id: None,
                parent_task_run_id: None,
                root_flow_run_id: None,
                name: "orphan-cancelling".to_string(),
                initial_state: RunState::scheduled(Some(now_utc())),
                parameters: json!({}),
                idempotency_key: None,
                skip_late_expiration: false,
            })
            .await
            .unwrap();
        let claimed = storage
            .flow_runs()
            .claim_pending_flow_runs_for_worker(pool.id, Some(worker.id), 1, now_utc())
            .await
            .unwrap();
        storage
            .flow_runs()
            .apply_flow_run_state(ApplyFlowRunState {
                flow_run_id: run.id,
                expected_version: claimed[0].version,
                state: RunState::cancelling(),
                reason: Some("operator cancel".to_string()),
            })
            .await
            .unwrap();
        storage
            .workers()
            .heartbeat_worker(worker.id, "offline", now_utc())
            .await
            .unwrap();

        let reaper = LeaseReaperService::new(storage.clone(), ReaperConfig::default());
        let s = reaper.tick(now_utc()).await.unwrap();
        assert_eq!(s.orphan_runs_cancelled, 1);
        assert_eq!(s.orphan_runs_requeued, 0);
        assert_eq!(s.orphan_runs_crashed, 0);
        assert_eq!(
            storage
                .flow_runs()
                .get_flow_run(run.id)
                .await
                .unwrap()
                .state_type,
            StateType::Cancelled
        );
    }

    #[tokio::test]
    async fn late_expiration_skips_backfill_and_avoids_head_of_line_starvation() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        storage.migrate().await.unwrap();
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("reaper", "exp-hol"))
            .await
            .unwrap();

        let mut no_exp_cmd = UpsertDeployment::new(flow.id, "no-exp");
        no_exp_cmd.late_run_expiration_secs = Some(0);
        let no_exp = storage
            .deployments()
            .upsert_deployment(no_exp_cmd)
            .await
            .unwrap();

        let mut exp_cmd = UpsertDeployment::new(flow.id, "short-exp");
        exp_cmd.late_run_expiration_secs = Some(60);
        let exp = storage
            .deployments()
            .upsert_deployment(exp_cmd)
            .await
            .unwrap();

        let now = now_utc();
        // 220 older non-expiring overdue runs must NOT block expiring `short-exp`.
        for idx in 0..220i64 {
            storage
                .flow_runs()
                .create_flow_run(CreateFlowRun {
                    flow_id: flow.id,
                    deployment_id: Some(no_exp.id),
                    work_pool_id: None,
                    work_queue_id: None,
                    parent_task_run_id: None,
                    root_flow_run_id: None,
                    name: format!("old-non-exp-{idx}"),
                    initial_state: RunState::scheduled(Some(now - Duration::seconds(10_000 - idx))),
                    parameters: json!({}),
                    idempotency_key: None,
                    skip_late_expiration: false,
                })
                .await
                .unwrap();
        }
        let expirable = storage
            .flow_runs()
            .create_flow_run(CreateFlowRun {
                flow_id: flow.id,
                deployment_id: Some(exp.id),
                work_pool_id: None,
                work_queue_id: None,
                parent_task_run_id: None,
                root_flow_run_id: None,
                name: "newer-expirable".to_string(),
                initial_state: RunState::scheduled(Some(now - Duration::seconds(120))),
                parameters: json!({}),
                idempotency_key: None,
                skip_late_expiration: false,
            })
            .await
            .unwrap();
        let backfill = storage
            .flow_runs()
            .create_flow_run(CreateFlowRun {
                flow_id: flow.id,
                deployment_id: Some(exp.id),
                work_pool_id: None,
                work_queue_id: None,
                parent_task_run_id: None,
                root_flow_run_id: None,
                name: "historical-backfill".to_string(),
                initial_state: RunState::scheduled(Some(now - Duration::seconds(86_400))),
                parameters: json!({}),
                idempotency_key: None,
                skip_late_expiration: true,
            })
            .await
            .unwrap();

        let reaper = LeaseReaperService::new(storage.clone(), ReaperConfig::default());
        let s = reaper.tick_with_worker_liveness(now, false).await.unwrap();
        assert_eq!(s.expired_scheduled_runs, 1);
        assert_eq!(
            storage
                .flow_runs()
                .get_flow_run(expirable.id)
                .await
                .unwrap()
                .state_type,
            StateType::Cancelled
        );
        assert_eq!(
            storage
                .flow_runs()
                .get_flow_run(backfill.id)
                .await
                .unwrap()
                .state_type,
            StateType::Scheduled
        );
    }
}
