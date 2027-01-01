//! Idempotent deployment scheduler generating upcoming `Scheduled` flow runs and
//! recovering missed triggers according to each deployment's [`MisfirePolicy`].

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration as StdDuration;

use chrono::{DateTime, Duration, Utc};
use futures_util::StreamExt;
use rustflow_core::{
    ApplyFlowRunState, CreateFlowRun, Deployment, DeploymentId, FlowRun, FlowRunId,
    MAX_SCHEDULE_WINDOW_SECS, MisfirePolicy, Result, RunState, SchedulerSettings, StateType,
    WorkPoolId, now_utc, validate_run_parameters,
};
use rustflow_storage::{
    DeploymentRunPlan, FlowRunCreation, ScheduledTrigger, StorageBackend, SupersededRun,
    plan_deployment_run,
};
use tokio_util::sync::CancellationToken;

use crate::schedule::{latest_occurrence_anchored, upcoming_occurrences_anchored};

const MAX_CATCHUP_SCAN: usize = 512;
const MAX_CATCHUP_PAGES: usize = 20;

/// All slots in [window_from, resume_at) are backed by persisted idempotency
/// keys. Losing this in-memory hint on restart only costs a bounded rescan.
#[derive(Clone, Copy, Debug)]
struct CatchUpProgress {
    version: i64,
    window_from: DateTime<Utc>,
    resume_at: DateTime<Utc>,
}

/// Callback invoked whenever a scheduled run is ready for immediate claiming on a work pool.
pub type WorkAvailableCallback = Arc<dyn Fn(WorkPoolId) + Send + Sync>;

/// Callback invoked when `collision_strategy = cancel_old` cancels an active run.
pub type RunCancelCallback = Arc<dyn Fn(FlowRunId, String) + Send + Sync>;

/// Timing and catch-up configuration for [`SchedulerService`].
#[derive(Copy, Clone, Debug)]
pub struct SchedulerConfig {
    pub poll_interval: StdDuration,
    pub lookahead: Duration,
    pub max_runs_per_deployment: usize,
    pub default_catchup_window: Duration,
    pub default_late_run_expiration: Option<Duration>,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        Self {
            poll_interval: StdDuration::from_secs(5),
            lookahead: Duration::seconds(60),
            max_runs_per_deployment: 10,
            default_catchup_window: Duration::seconds(300),
            default_late_run_expiration: None,
        }
    }
}

fn safe_window_duration(secs: i64) -> Duration {
    Duration::seconds(secs.clamp(0, MAX_SCHEDULE_WINDOW_SECS))
}

impl From<&SchedulerSettings> for SchedulerConfig {
    fn from(s: &SchedulerSettings) -> Self {
        Self {
            poll_interval: StdDuration::from_secs(s.poll_interval_secs.max(1)),
            lookahead: safe_window_duration(i64::try_from(s.lookahead_secs.max(1)).unwrap_or(60)),
            max_runs_per_deployment: s.max_runs_per_deployment.max(1),
            default_catchup_window: safe_window_duration(
                i64::try_from(s.default_catchup_window_secs).unwrap_or(MAX_SCHEDULE_WINDOW_SECS),
            ),
            default_late_run_expiration: (s.default_late_run_expiration_secs > 0).then(|| {
                safe_window_duration(
                    i64::try_from(s.default_late_run_expiration_secs)
                        .unwrap_or(MAX_SCHEDULE_WINDOW_SECS),
                )
            }),
        }
    }
}

/// Metrics returned by a single scheduler evaluation pass.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct SchedulerTickSummary {
    pub deployments_evaluated: usize,
    pub runs_created: usize,
}

/// Per-replica timing hints. Never retain a deployment body across ticks.
/// A new service or a backwards clock rebuilds the index from durable data.
#[derive(Default)]
struct ScheduleCursor {
    partition: Option<(usize, usize)>,
    revision: Option<i64>,
    last_tick: Option<DateTime<Utc>>,
    deadlines: BTreeSet<(DateTime<Utc>, DeploymentId)>,
    by_id: HashMap<DeploymentId, DateTime<Utc>>,
}

impl ScheduleCursor {
    fn remove(&mut self, id: DeploymentId) {
        if let Some(old) = self.by_id.remove(&id) {
            self.deadlines.remove(&(old, id));
        }
    }
    fn schedule(&mut self, id: DeploymentId, at: DateTime<Utc>) {
        self.remove(id);
        self.deadlines.insert((at, id));
        self.by_id.insert(id, at);
    }
}

/// Only sleep when no slot can enter lookahead. Recheck difficult rules,
/// partial catch-up pages and in-window work at the next normal poll.
fn next_check(dep: &Deployment, now: DateTime<Utc>, lookahead: Duration) -> DateTime<Utc> {
    if dep.misfire_policy == MisfirePolicy::CatchUpAll {
        return now;
    }
    let mut check = now + Duration::hours(1);
    for schedule in dep.effective_schedules_ref() {
        match upcoming_occurrences_anchored(
            schedule,
            now,
            check + lookahead,
            1,
            Some(dep.created_at),
        ) {
            Err(_) => return now,
            Ok(times) => {
                if let Some(t) = times.first() {
                    check = check.min(*t - lookahead);
                }
            }
        }
        if check <= now {
            return now;
        }
    }
    check
}

// Leave room in the shared pool for the API, workers and event delivery.
// SQLite exposes its one writer. Unknown repositories remain serial.
fn evaluation_width(maximum: u32) -> usize {
    (maximum / 2).clamp(1, 8) as usize
}

/// Background service evaluating active deployment schedules idempotently.
#[derive(Clone)]
pub struct SchedulerService {
    storage: Arc<dyn StorageBackend>,
    config: SchedulerConfig,
    member: Option<rustflow_storage::traits::SchedulerMember>,
    cursor: Arc<tokio::sync::Mutex<ScheduleCursor>>,
    catchup_progress: Arc<tokio::sync::Mutex<HashMap<DeploymentId, CatchUpProgress>>>,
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
            member: None,
            cursor: Arc::default(),
            catchup_progress: Arc::default(),
            work_notifier: None,
            cancel_notifier: None,
        }
    }

    #[must_use]
    pub fn with_sharding(mut self, enabled: bool) -> Self {
        self.member = enabled.then(rustflow_storage::traits::SchedulerMember::default);
        self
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

    /// Both the idempotency lookup and the overdue scan can find the same slot.
    /// Use its current scheduled time, which can move when the run is retried.
    async fn evaluate_due_run(
        &self,
        dep: &Deployment,
        run: &FlowRun,
        pools_to_notify: &mut HashSet<WorkPoolId>,
    ) -> Result<()> {
        if dep.concurrency_limit.is_some() {
            let runs = self.storage.flow_runs();
            let plan = plan_deployment_run(
                runs,
                dep,
                Some(ScheduledTrigger {
                    scheduled_at: run.scheduled_start_time.unwrap_or(run.created_at),
                    created_at: Some(run.created_at),
                }),
            )
            .await?;
            if plan.initial_state.state_type == StateType::Cancelled {
                if let Err(err) = runs
                    .apply_flow_run_state(ApplyFlowRunState {
                        flow_run_id: run.id,
                        expected_version: run.version,
                        state: plan.initial_state,
                        reason: Some(
                            "deployment concurrency limit reached (collision_strategy=cancel_new)"
                                .to_string(),
                        ),
                    })
                    .await
                {
                    tracing::warn!(flow_run_id = %run.id, error = %err,
                        "failed to cancel due lookahead run under cancel_new");
                }
                return Ok(());
            }
            if !plan.superseded.is_empty() {
                // A worker can claim this slot between the due query and the
                // active-run snapshot. Never cancel it or others on its behalf.
                let current = runs.get_flow_run(run.id).await?;
                if current.version != run.version || current.state_type != StateType::Scheduled {
                    return Ok(());
                }
                self.cancel_superseded(plan.superseded).await;
            }
        }
        if let Some(pool_id) = run.work_pool_id {
            pools_to_notify.insert(pool_id);
        }
        Ok(())
    }

    async fn cancel_superseded(&self, superseded: Vec<SupersededRun>) {
        for old_run in superseded {
            let reason =
                "superseded by newer scheduled run (collision_strategy=cancel_old)".to_string();
            let target_state = RunState::cancelling().with_message(&reason);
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

    async fn schedule_occurrence(
        &self,
        dep: &Deployment,
        ts: DateTime<Utc>,
        now: DateTime<Utc>,
        pools_to_notify: &mut HashSet<WorkPoolId>,
        evaluated_due_ids: &mut HashSet<FlowRunId>,
    ) -> Result<bool> {
        let idempotency_key = format!("schedule:{}:{}", dep.id, ts.timestamp_micros());
        let is_due = ts <= now;
        if let Some(existing) = self
            .storage
            .flow_runs()
            .get_flow_run_by_idempotency_key(&idempotency_key)
            .await?
        {
            if is_due
                && existing.deployment_id == Some(dep.id)
                && existing.state_type == StateType::Scheduled
                && existing
                    .scheduled_start_time
                    .is_none_or(|start| start <= now)
            {
                evaluated_due_ids.insert(existing.id);
                self.evaluate_due_run(dep, &existing, pools_to_notify)
                    .await?;
            }
            return Ok(false);
        }

        // Defer CancelOld / CancelNew until the run is actually due (`ts <= now`) so lookahead
        // scheduling never prematurely cancels an active run or a future slot.
        let plan = if is_due {
            plan_deployment_run(
                self.storage.flow_runs(),
                dep,
                Some(ScheduledTrigger {
                    scheduled_at: ts,
                    created_at: None,
                }),
            )
            .await?
        } else {
            DeploymentRunPlan {
                initial_state: RunState::scheduled(Some(ts)),
                superseded: Vec::new(),
            }
        };

        let cmd = CreateFlowRun {
            flow_id: dep.flow_id,
            deployment_id: Some(dep.id),
            work_pool_id: dep.work_pool_id,
            work_queue_id: dep.work_queue_id,
            parent_task_run_id: None,
            root_flow_run_id: None,
            name: format!("{}-{}", dep.name, ts.format("%Y%m%dT%H%M%SZ")),
            initial_state: plan.initial_state,
            parameters: dep.parameters.clone(),
            idempotency_key: Some(idempotency_key),
            skip_late_expiration: false,
        };

        // Another scheduler or a manual backfill can win the insert between
        // the idempotency check and this write. Only the winner uses a slot
        // from this tick's creation budget.
        let outcome = self
            .storage
            .flow_runs()
            .create_flow_run_with_outcome(cmd)
            .await?;
        let created = matches!(outcome, FlowRunCreation::Created(_));
        let run = outcome.into_run();
        // Only a durable replacement can supersede live work. Replays must
        // not cancel a second set of runs from a competing scheduler's plan.
        if created {
            self.cancel_superseded(plan.superseded).await;
        }
        if is_due {
            evaluated_due_ids.insert(run.id);
            if run.state_type == StateType::Scheduled
                && let Some(pool_id) = run.work_pool_id
            {
                pools_to_notify.insert(pool_id);
            }
        }
        Ok(created)
    }

    async fn catch_up_all(
        &self,
        dep: &Deployment,
        schedules: &[rustflow_core::Schedule],
        catchup_from: DateTime<Utc>,
        now: DateTime<Utc>,
        pools_to_notify: &mut HashSet<WorkPoolId>,
        evaluated_due_ids: &mut HashSet<FlowRunId>,
    ) -> Result<usize> {
        let catchup_until = now - Duration::microseconds(1);
        let mut created_catchup = 0usize;
        let mut page_from = self
            .catchup_progress
            .lock()
            .await
            .get(&dep.id)
            .filter(|p| p.version == dep.version && p.window_from <= catchup_from)
            .map_or(catchup_from, |p| p.resume_at.max(catchup_from));
        let mut can_resume = true;
        for _ in 0..MAX_CATCHUP_PAGES {
            if page_from > catchup_until || created_catchup >= self.config.max_runs_per_deployment {
                break;
            }
            let mut merged_page = BTreeSet::new();
            let mut capped_frontier: Option<DateTime<Utc>> = None;
            for schedule in schedules {
                match upcoming_occurrences_anchored(
                    schedule,
                    page_from,
                    catchup_until,
                    MAX_CATCHUP_SCAN,
                    Some(dep.created_at),
                ) {
                    Ok(occ) => {
                        if occ.len() >= MAX_CATCHUP_SCAN
                            && let Some(&last) = occ.last()
                        {
                            capped_frontier =
                                Some(capped_frontier.map_or(last, |cur| cur.min(last)));
                        }
                        merged_page.extend(occ);
                    }
                    Err(err) => {
                        can_resume = false;
                        tracing::warn!(
                            deployment_id = %dep.id,
                            deployment_name = %dep.name,
                            error = %err,
                            "skipping invalid schedule during catch-up evaluation"
                        );
                    }
                }
            }
            if merged_page.is_empty() {
                break;
            }
            // Once one schedule reaches its page limit, later slots from
            // other schedules must wait until the next merged page.
            let page_ts = merged_page
                .iter()
                .take_while(|&&ts| capped_frontier.is_none_or(|frontier| ts <= frontier));
            let keys: Vec<String> = page_ts
                .clone()
                .map(|ts| format!("schedule:{}:{}", dep.id, ts.timestamp_micros()))
                .collect();
            let existing_keys = self
                .storage
                .flow_runs()
                .list_existing_idempotency_keys(&keys)
                .await?;

            for (&ts, key) in page_ts.zip(keys) {
                if created_catchup >= self.config.max_runs_per_deployment {
                    break;
                }
                if !existing_keys.contains(&key)
                    && self
                        .schedule_occurrence(dep, ts, now, pools_to_notify, evaluated_due_ids)
                        .await?
                {
                    created_catchup += 1;
                }
                // Never advance past an unprocessed slot when the
                // creation budget runs out halfway through a page.
                page_from = ts + Duration::microseconds(1);
            }

            if capped_frontier.is_none() {
                break;
            }
        }
        if can_resume && page_from > catchup_from {
            let mut progress = self.catchup_progress.lock().await;
            if progress.get(&dep.id).is_none_or(|prev| {
                prev.version < dep.version
                    || (prev.version == dep.version
                        && (prev.window_from > catchup_from || prev.resume_at < page_from))
            }) {
                progress.insert(
                    dep.id,
                    CatchUpProgress {
                        version: dep.version,
                        window_from: catchup_from,
                        resume_at: page_from,
                    },
                );
            }
        }
        Ok(created_catchup)
    }

    async fn tick_deployment(
        &self,
        has_due: bool,
        dep: &Deployment,
        now: DateTime<Utc>,
        until: DateTime<Utc>,
        pools_to_notify: &mut HashSet<WorkPoolId>,
    ) -> Result<usize> {
        let schedules = dep.effective_schedules_ref();
        if schedules.is_empty() {
            return Ok(0);
        }
        // Older deployments can predate validation at activation. Check once
        // before lookahead, catch-up, or applying any collision side effects.
        validate_run_parameters(&dep.parameter_schema, &dep.parameters)?;
        let mut runs_created = 0usize;
        let mut evaluated_due_ids: HashSet<FlowRunId> = HashSet::new();

        // Step 1: Lookahead [now, now + lookahead] always runs first so catch-up never starves it.
        let mut merged_occurrences = BTreeSet::new();
        for schedule in schedules {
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
            if self
                .schedule_occurrence(dep, ts, now, pools_to_notify, &mut evaluated_due_ids)
                .await?
            {
                runs_created += 1;
            }
        }

        // Step 2: Catch-up strictly after dep.created_at and before now.
        if dep.misfire_policy != MisfirePolicy::Skip {
            let effective_catchup_window = match dep.catchup_window_secs {
                Some(s) if s <= 0 => Duration::zero(),
                Some(s) => safe_window_duration(s),
                None => safe_window_duration(self.config.default_catchup_window.num_seconds()),
            };
            if effective_catchup_window > Duration::zero() {
                let effective_expiration = match dep.late_run_expiration_secs {
                    Some(s) if s <= 0 => None,
                    Some(s) => Some(safe_window_duration(s)),
                    None => self
                        .config
                        .default_late_run_expiration
                        .map(|d| safe_window_duration(d.num_seconds())),
                };

                let anchor_floor =
                    dep.schedule_resumed_at.unwrap_or(dep.created_at) + Duration::microseconds(1);
                let mut catchup_from = now
                    .checked_sub_signed(effective_catchup_window)
                    .map_or(anchor_floor, |t| t.max(anchor_floor));
                if let Some(exp) = effective_expiration
                    && exp > Duration::zero()
                    && let Some(exp_floor) = now.checked_sub_signed(exp)
                {
                    catchup_from = catchup_from.max(exp_floor + Duration::microseconds(1));
                }
                let catchup_until = now - Duration::microseconds(1);
                if catchup_from <= catchup_until {
                    match dep.misfire_policy {
                        MisfirePolicy::Skip => {}
                        MisfirePolicy::CatchUpLatest => {
                            let mut latest_ts: Option<DateTime<Utc>> = None;
                            for schedule in schedules {
                                match latest_occurrence_anchored(
                                    schedule,
                                    catchup_from,
                                    catchup_until,
                                    Some(dep.created_at),
                                ) {
                                    Ok(Some(ts)) => {
                                        latest_ts = Some(latest_ts.map_or(ts, |cur| cur.max(ts)));
                                    }
                                    Ok(None) => {}
                                    Err(err) => {
                                        tracing::warn!(
                                            deployment_id = %dep.id,
                                            deployment_name = %dep.name,
                                            error = %err,
                                            "skipping invalid schedule during catch-up latest evaluation"
                                        );
                                    }
                                }
                            }
                            if let Some(ts) = latest_ts
                                && self
                                    .schedule_occurrence(
                                        dep,
                                        ts,
                                        now,
                                        pools_to_notify,
                                        &mut evaluated_due_ids,
                                    )
                                    .await?
                            {
                                runs_created += 1;
                            }
                        }
                        MisfirePolicy::CatchUpAll => {
                            runs_created += self
                                .catch_up_all(
                                    dep,
                                    schedules,
                                    catchup_from,
                                    now,
                                    pools_to_notify,
                                    &mut evaluated_due_ids,
                                )
                                .await?;
                        }
                    }
                }
            }
        }

        // Step 3: Process due Scheduled runs (including lookahead-created runs whose
        // scheduled_start_time passed between scheduler ticks) independent of MisfirePolicy.
        if !has_due {
            return Ok(runs_created);
        }
        let due_limit =
            u32::try_from(self.config.max_runs_per_deployment.max(1)).unwrap_or(u32::MAX);
        let due_runs = self
            .storage
            .flow_runs()
            .list_due_scheduled_runs_by_deployment(dep.id, now, due_limit)
            .await?;
        for run in due_runs {
            if evaluated_due_ids.contains(&run.id) {
                continue;
            }
            self.evaluate_due_run(dep, &run, pools_to_notify).await?;
        }

        Ok(runs_created)
    }

    /// Evaluate new, edited, waking and due schedules. Updating the cursor
    /// only at the end also makes cancellation safe.
    pub async fn tick(&self, now: DateTime<Utc>) -> Result<SchedulerTickSummary> {
        let mut cursor = self.cursor.lock().await;
        let partition = if let Some(member) = self.member {
            let ttl = self
                .config
                .poll_interval
                .as_secs()
                .saturating_mul(3)
                .clamp(3, 86400);
            self.storage.scheduler_partition(member, ttl as i64).await?
        } else {
            (0, 1)
        };
        let (rank, total) = partition;
        if rank >= total {
            return Err(rustflow_core::RustflowError::Internal(
                "invalid scheduler membership".into(),
            ));
        }
        let owns = |id: &DeploymentId| id.into_uuid().as_u128() % total as u128 == rank as u128;
        let repo = self.storage.deployments();
        let revision = repo.scheduler_revision().await?;
        let mut due = repo.due_deployments(now).await?;
        if let Some(ids) = &mut due
            && total > 1
        {
            ids.retain(owns);
        }
        let incremental = cursor.partition == Some(partition)
            && matches!((cursor.revision,revision),(Some(old),Some(new)) if old<=new)
            && cursor.last_tick.is_some_and(|t| t <= now)
            && due.is_some();
        let mut wake: Vec<_> = cursor
            .deadlines
            .iter()
            .take_while(|(t, _)| *t <= now)
            .map(|(_, id)| *id)
            .collect();
        if let Some(ids) = &due {
            wake.extend(ids);
        }
        let mut deployments = if incremental {
            if wake.is_empty() && cursor.revision == revision {
                cursor.last_tick = Some(now);
                return Ok(SchedulerTickSummary::default());
            }
            repo.scheduler_candidates(cursor.revision.unwrap_or_default(), &wake)
                .await?
        } else {
            repo.list_active_scheduled_deployments().await?
        };
        // A change of rank or count forces a full pass. A former peer's
        // deadlines were never in this process's incremental cursor.
        if total > 1 {
            deployments.retain(|dep| owns(&dep.id));
        }
        let mut updates = Vec::with_capacity(deployments.len());
        let until = now + self.config.lookahead;
        {
            let mut progress = self.catchup_progress.lock().await;
            if !progress.is_empty() {
                let active: HashSet<_> = deployments
                    .iter()
                    .filter(|d| d.misfire_policy == MisfirePolicy::CatchUpAll)
                    .map(|d| (d.id, d.version))
                    .collect();
                progress.retain(|id, p| active.contains(&(*id, p.version)));
            }
        }
        let mut summary = SchedulerTickSummary {
            deployments_evaluated: deployments.len(),
            runs_created: 0,
        };
        let mut pools_to_notify: HashSet<WorkPoolId> = HashSet::new();

        // Only distinct deployments overlap. Each future evaluates all of
        // its own slots, collision decisions and catch-up pages in order.
        let width = evaluation_width(
            self.storage
                .primary_pool_usage()
                .map_or(1, |usage| usage.maximum),
        );
        let mut evaluated = futures_util::stream::iter(deployments)
            .map(|dep| {
                let has_due = due.as_ref().is_none_or(|ids| ids.contains(&dep.id));
                async move {
                    let mut pools = HashSet::new();
                    let result = self
                        .tick_deployment(has_due, &dep, now, until, &mut pools)
                        .await;
                    (dep, pools, result)
                }
            })
            .buffer_unordered(width);
        while let Some((dep, pools, result)) = evaluated.next().await {
            pools_to_notify.extend(pools);
            match result {
                Ok(created) => {
                    updates.push((dep.id, next_check(&dep, now, self.config.lookahead)));
                    summary.runs_created += created;
                }
                Err(err) => {
                    updates.push((dep.id, now));
                    tracing::error!(
                        deployment_id = %dep.id,
                        deployment_name = %dep.name,
                        error = %err,
                        "scheduler failed evaluating deployment; continuing with remaining deployments"
                    );
                }
            }
        }

        if !incremental {
            *cursor = ScheduleCursor::default();
        }
        for id in wake {
            cursor.remove(id);
        }
        for (id, at) in updates {
            cursor.schedule(id, at);
        }
        cursor.partition = Some(partition);
        cursor.revision = revision;
        cursor.last_tick = Some(now);
        drop(cursor);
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

    use rustflow_core::{
        CollisionStrategy, Pagination, Schedule, UpsertDeployment, UpsertFlow, UpsertWorkPool,
    };
    use rustflow_storage::SqliteStorage;
    use serde_json::json;

    use super::*;

    #[test]
    fn scheduling_budget_respects_small_pools_and_caps_parallelism() {
        for (maximum, expected) in [(1, 1), (2, 1), (7, 3), (16, 8), (200, 8)] {
            assert_eq!(evaluation_width(maximum), expected);
        }
    }

    #[tokio::test]
    async fn two_cursors_wake_for_edits_manual_work_and_clock_rollback() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5000, true).await.unwrap());
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("sched", "incremental"))
            .await
            .unwrap();
        let mut cmd = UpsertDeployment {
            schedule: Some(Schedule::Interval {
                seconds: 86400,
                anchor_time: Some(now_utc() + Duration::hours(5)),
            }),
            ..UpsertDeployment::new(flow.id, "daily")
        };
        let dep = storage
            .deployments()
            .upsert_deployment(cmd.clone())
            .await
            .unwrap();
        let now = dep.created_at + Duration::seconds(2);
        let schedulers = [
            SchedulerService::new(storage.clone(), SchedulerConfig::default()),
            SchedulerService::new(storage.clone(), SchedulerConfig::default()),
        ];
        for svc in &schedulers {
            assert_eq!(svc.tick(now).await.unwrap().deployments_evaluated, 1);
            assert_eq!(svc.tick(now).await.unwrap().deployments_evaluated, 0);
        }
        let mut manual = CreateFlowRun::new(flow.id, "manual", RunState::scheduled(Some(now)));
        manual.deployment_id = Some(dep.id);
        storage.flow_runs().create_flow_run(manual).await.unwrap();
        for svc in &schedulers {
            assert_eq!(svc.tick(now).await.unwrap().deployments_evaluated, 1);
        }
        cmd.paused = true;
        storage
            .deployments()
            .upsert_deployment(cmd.clone())
            .await
            .unwrap();
        for svc in &schedulers {
            assert_eq!(svc.tick(now).await.unwrap().deployments_evaluated, 0);
        }
        cmd.paused = false;
        cmd.schedule = Some(Schedule::Interval {
            seconds: 86400,
            anchor_time: Some(now + Duration::seconds(15)),
        });
        storage.deployments().upsert_deployment(cmd).await.unwrap();
        let (a, b) = tokio::join!(schedulers[0].tick(now), schedulers[1].tick(now));
        assert_eq!(a.unwrap().runs_created + b.unwrap().runs_created, 1);
        assert_eq!(
            schedulers[0]
                .tick(now - Duration::seconds(1))
                .await
                .unwrap()
                .runs_created,
            0
        );
        storage
            .deployments()
            .delete_deployment(dep.id)
            .await
            .unwrap();
        assert_eq!(
            schedulers[0].tick(now).await.unwrap().deployments_evaluated,
            0
        );
    }

    #[tokio::test]
    async fn legacy_schedule_with_invalid_defaults_cannot_create_runs() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("sched", "legacy"))
            .await
            .unwrap();
        let mut dep = storage
            .deployments()
            .upsert_deployment(UpsertDeployment {
                schedule: Some(Schedule::Interval {
                    seconds: 60,
                    anchor_time: None,
                }),
                parameter_schema: json!({"required": ["mode"]}),
                parameters: json!({"mode": "daily"}),
                ..UpsertDeployment::new(flow.id, "legacy")
            })
            .await
            .unwrap();
        let scheduler = SchedulerService::new(storage.clone(), SchedulerConfig::default());
        let now = dep.created_at + Duration::seconds(61);
        let until = now + Duration::seconds(60);
        let mut pools = HashSet::new();

        // Emulate a deployment read from a database created before validation at save time.
        dep.parameters = json!({});
        let err = scheduler
            .tick_deployment(true, &dep, now, until, &mut pools)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("mode"), "{err}");
        dep.parameter_schema = json!({});
        dep.parameters = json!([]);
        let err = scheduler
            .tick_deployment(true, &dep, now, until, &mut pools)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("JSON object"), "{err}");
        let runs = storage
            .flow_runs()
            .list_flow_runs(&Default::default(), Pagination::new(20, 0))
            .await
            .unwrap();
        assert!(runs.is_empty());
        // Correcting the input permits both normal lookahead and missed-run recovery.
        assert_eq!(scheduler.tick(now).await.unwrap().runs_created, 2);
    }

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
                misfire_policy: MisfirePolicy::Skip,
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
                skip_late_expiration: false,
            })
            .await
            .unwrap();

        let scheduler = SchedulerService::new(
            storage.clone(),
            SchedulerConfig {
                poll_interval: StdDuration::from_secs(5),
                lookahead: Duration::seconds(60),
                max_runs_per_deployment: 10,
                ..SchedulerConfig::default()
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
                misfire_policy: MisfirePolicy::Skip,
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
                ..SchedulerConfig::default()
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
                    skip_late_expiration: false,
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
                skip_late_expiration: false,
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
                misfire_policy: MisfirePolicy::Skip,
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
                ..SchedulerConfig::default()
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

    #[tokio::test]
    async fn long_running_rrule_recovers_latest_and_schedules_one_future_slot() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let flow = storage
            .flows()
            .get_or_create_flow("sched", "every-15-minutes")
            .await
            .unwrap();
        let dep = storage
            .deployments()
            .upsert_deployment(UpsertDeployment {
                schedule: Some(Schedule::RRule {
                    rrule: "FREQ=MINUTELY;INTERVAL=15".into(),
                    timezone: "UTC".into(),
                }),
                misfire_policy: MisfirePolicy::CatchUpLatest,
                catchup_window_secs: Some(3_600),
                ..UpsertDeployment::new(flow.id, "long-running")
            })
            .await
            .unwrap();
        let scheduler = SchedulerService::new(
            storage.clone(),
            SchedulerConfig {
                lookahead: Duration::minutes(15),
                ..SchedulerConfig::default()
            },
        );
        // RRULE's implicit DTSTART has whole-second precision.
        let start = DateTime::from_timestamp(dep.created_at.timestamp(), 0).unwrap();
        let latest = start + Duration::minutes(15 * 100_000);
        let now = latest + Duration::seconds(5);
        assert_eq!(scheduler.tick(now).await.unwrap().runs_created, 2);
        assert_eq!(scheduler.tick(now).await.unwrap().runs_created, 0);
        let runs = storage
            .flow_runs()
            .list_flow_runs(&Default::default(), Pagination::new(10, 0))
            .await
            .unwrap();
        assert_eq!(runs.len(), 2);
        let times: BTreeSet<_> = runs
            .into_iter()
            .map(|r| r.scheduled_start_time.unwrap())
            .collect();
        assert_eq!(
            times,
            BTreeSet::from([latest, latest + Duration::minutes(15)])
        );
    }

    #[tokio::test]
    async fn catch_up_latest_coalesces_multiple_missed_runs_after_outage() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("sched", "catchup-latest"))
            .await
            .unwrap();
        let pool = storage
            .work_pools()
            .upsert_work_pool(UpsertWorkPool::new("cl-pool", "process"))
            .await
            .unwrap();
        let dep = storage
            .deployments()
            .upsert_deployment(UpsertDeployment {
                flow_id: flow.id,
                work_pool_id: Some(pool.id),
                name: "cl-dep".to_string(),
                schedule: Some(Schedule::Interval {
                    seconds: 60,
                    anchor_time: None,
                }),
                misfire_policy: MisfirePolicy::CatchUpLatest,
                catchup_window_secs: Some(600),
                ..UpsertDeployment::new(flow.id, "cl-dep")
            })
            .await
            .unwrap();

        let notified = Arc::new(Mutex::new(Vec::new()));
        let notified_clone = notified.clone();
        let scheduler = SchedulerService::new(
            storage.clone(),
            SchedulerConfig {
                poll_interval: StdDuration::from_secs(5),
                lookahead: Duration::seconds(30),
                max_runs_per_deployment: 10,
                ..SchedulerConfig::default()
            },
        )
        .with_work_notifier(Arc::new(move |pid| {
            notified_clone.lock().unwrap().push(pid);
        }));

        // Outage from +0m to +4m10s -> 4 missed runs (+60s, +120s, +180s, +240s).
        let recover_at = dep.created_at + Duration::seconds(250);
        let s1 = scheduler.tick(recover_at).await.unwrap();
        assert_eq!(s1.runs_created, 1);
        assert_eq!(*notified.lock().unwrap(), vec![pool.id]);

        let runs = storage
            .flow_runs()
            .list_flow_runs(&Default::default(), Pagination::new(20, 0))
            .await
            .unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(
            runs[0].scheduled_start_time,
            Some(dep.created_at + Duration::seconds(240))
        );

        let s2 = scheduler.tick(recover_at).await.unwrap();
        assert_eq!(s2.runs_created, 0);
    }

    #[tokio::test]
    async fn catch_up_all_drains_missed_runs_without_starving_lookahead() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("sched", "catchup-all"))
            .await
            .unwrap();
        let pool = storage
            .work_pools()
            .upsert_work_pool(UpsertWorkPool::new("ca-pool", "process"))
            .await
            .unwrap();
        let dep = storage
            .deployments()
            .upsert_deployment(UpsertDeployment {
                flow_id: flow.id,
                work_pool_id: Some(pool.id),
                name: "ca-dep".to_string(),
                schedule: Some(Schedule::Interval {
                    seconds: 60,
                    anchor_time: None,
                }),
                misfire_policy: MisfirePolicy::CatchUpAll,
                catchup_window_secs: Some(600),
                ..UpsertDeployment::new(flow.id, "ca-dep")
            })
            .await
            .unwrap();

        let scheduler = SchedulerService::new(
            storage.clone(),
            SchedulerConfig {
                poll_interval: StdDuration::from_secs(5),
                lookahead: Duration::seconds(60),
                max_runs_per_deployment: 2,
                ..SchedulerConfig::default()
            },
        );

        // +30s..+270s has 4 missed runs (+60, +120, +180, +240) and 1 lookahead (+300).
        let recover_at = dep.created_at + Duration::seconds(250);
        let s1 = scheduler.tick(recover_at).await.unwrap();
        // 1 lookahead (+300) + 2 catch-up (+60, +120)
        assert_eq!(s1.runs_created, 3);
        let lookahead_key = format!(
            "schedule:{}:{}",
            dep.id,
            (dep.created_at + Duration::seconds(300)).timestamp_micros()
        );
        assert!(
            storage
                .flow_runs()
                .get_flow_run_by_idempotency_key(&lookahead_key)
                .await
                .unwrap()
                .is_some(),
            "lookahead run must not be starved by catch-up"
        );

        // Next tick drains the remaining 2 missed runs (+180, +240).
        let s2 = scheduler.tick(recover_at).await.unwrap();
        assert_eq!(s2.runs_created, 2);

        // Third tick creates 0 duplicates.
        let s3 = scheduler.tick(recover_at).await.unwrap();
        assert_eq!(s3.runs_created, 0);
    }

    #[tokio::test]
    async fn misfire_skip_and_zero_window_do_not_backfill_missed_runs() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("sched", "skip-flow"))
            .await
            .unwrap();
        let dep_skip = storage
            .deployments()
            .upsert_deployment(UpsertDeployment {
                flow_id: flow.id,
                name: "skip-dep".to_string(),
                schedule: Some(Schedule::Interval {
                    seconds: 60,
                    anchor_time: None,
                }),
                misfire_policy: MisfirePolicy::Skip,
                catchup_window_secs: Some(600),
                ..UpsertDeployment::new(flow.id, "skip-dep")
            })
            .await
            .unwrap();
        storage
            .deployments()
            .upsert_deployment(UpsertDeployment {
                flow_id: flow.id,
                name: "zero-win-dep".to_string(),
                schedule: Some(Schedule::Interval {
                    seconds: 60,
                    anchor_time: None,
                }),
                misfire_policy: MisfirePolicy::CatchUpAll,
                catchup_window_secs: Some(0),
                ..UpsertDeployment::new(flow.id, "zero-win-dep")
            })
            .await
            .unwrap();

        let scheduler = SchedulerService::new(
            storage,
            SchedulerConfig {
                poll_interval: StdDuration::from_secs(5),
                lookahead: Duration::seconds(10),
                max_runs_per_deployment: 10,
                ..SchedulerConfig::default()
            },
        );
        let recover_at = dep_skip.created_at + Duration::seconds(250);
        let s = scheduler.tick(recover_at).await.unwrap();
        assert_eq!(s.runs_created, 0);
    }

    #[tokio::test]
    async fn catch_up_never_fires_before_or_at_deployment_created_at() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("sched", "anchor-guard"))
            .await
            .unwrap();
        let dep = storage
            .deployments()
            .upsert_deployment(UpsertDeployment {
                flow_id: flow.id,
                name: "hourly-default".to_string(),
                schedule: Some(Schedule::Interval {
                    seconds: 3600,
                    anchor_time: None,
                }),
                misfire_policy: MisfirePolicy::CatchUpAll,
                catchup_window_secs: Some(3600),
                ..UpsertDeployment::new(flow.id, "hourly-default")
            })
            .await
            .unwrap();

        let scheduler = SchedulerService::new(storage, SchedulerConfig::default());
        let s = scheduler
            .tick(dep.created_at + Duration::seconds(2))
            .await
            .unwrap();
        assert_eq!(s.runs_created, 0);
    }

    #[tokio::test]
    async fn catch_up_respects_late_run_expiration_cutoff() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("sched", "expire-cutoff"))
            .await
            .unwrap();
        let dep = storage
            .deployments()
            .upsert_deployment(UpsertDeployment {
                flow_id: flow.id,
                name: "exp-dep".to_string(),
                schedule: Some(Schedule::Interval {
                    seconds: 60,
                    anchor_time: None,
                }),
                misfire_policy: MisfirePolicy::CatchUpAll,
                catchup_window_secs: Some(600),
                late_run_expiration_secs: Some(130),
                ..UpsertDeployment::new(flow.id, "exp-dep")
            })
            .await
            .unwrap();

        let scheduler = SchedulerService::new(
            storage.clone(),
            SchedulerConfig {
                poll_interval: StdDuration::from_secs(5),
                lookahead: Duration::seconds(10),
                max_runs_per_deployment: 10,
                ..SchedulerConfig::default()
            },
        );
        // Missed: +60, +120, +180, +240. At +250 with expiration 130s -> cutoff > +120, so only +180 and +240.
        let recover_at = dep.created_at + Duration::seconds(250);
        let s = scheduler.tick(recover_at).await.unwrap();
        assert_eq!(s.runs_created, 2);

        let runs = storage
            .flow_runs()
            .list_flow_runs(&Default::default(), Pagination::new(20, 0))
            .await
            .unwrap();
        let mut scheduled_times: Vec<_> =
            runs.iter().filter_map(|r| r.scheduled_start_time).collect();
        scheduled_times.sort();
        assert_eq!(
            scheduled_times,
            vec![
                dep.created_at + Duration::seconds(180),
                dep.created_at + Duration::seconds(240),
            ]
        );
    }

    #[tokio::test]
    async fn catch_up_respects_schedule_resumed_at_after_pause() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("sched", "resume-floor"))
            .await
            .unwrap();
        let dep = storage
            .deployments()
            .upsert_deployment(UpsertDeployment {
                flow_id: flow.id,
                name: "pause-resume-dep".to_string(),
                schedule: Some(Schedule::Interval {
                    seconds: 60,
                    anchor_time: Some(now_utc() - Duration::minutes(10)),
                }),
                misfire_policy: MisfirePolicy::CatchUpAll,
                catchup_window_secs: Some(3600),
                paused: true,
                ..UpsertDeployment::new(flow.id, "pause-resume-dep")
            })
            .await
            .unwrap();
        let resumed = storage
            .deployments()
            .upsert_deployment(UpsertDeployment {
                flow_id: flow.id,
                name: "pause-resume-dep".to_string(),
                schedule: dep.schedule.clone(),
                misfire_policy: MisfirePolicy::CatchUpAll,
                catchup_window_secs: Some(3600),
                paused: false,
                ..UpsertDeployment::new(flow.id, "pause-resume-dep")
            })
            .await
            .unwrap();
        let resumed_at = resumed
            .schedule_resumed_at
            .expect("schedule_resumed_at set");

        let scheduler = SchedulerService::new(
            storage.clone(),
            SchedulerConfig {
                poll_interval: StdDuration::from_secs(5),
                lookahead: Duration::seconds(10),
                max_runs_per_deployment: 50,
                ..SchedulerConfig::default()
            },
        );
        let summary = scheduler
            .tick(resumed_at + Duration::seconds(5))
            .await
            .unwrap();
        assert_eq!(summary.runs_created, 0);
    }

    #[tokio::test]
    async fn catch_up_latest_picks_true_latest_beyond_512_slots() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("sched", "latest-600"))
            .await
            .unwrap();
        let dep = storage
            .deployments()
            .upsert_deployment(UpsertDeployment {
                flow_id: flow.id,
                name: "latest-600-dep".to_string(),
                schedule: Some(Schedule::Interval {
                    seconds: 60,
                    anchor_time: None,
                }),
                misfire_policy: MisfirePolicy::CatchUpLatest,
                catchup_window_secs: Some(40_000),
                ..UpsertDeployment::new(flow.id, "latest-600-dep")
            })
            .await
            .unwrap();

        let scheduler = SchedulerService::new(
            storage.clone(),
            SchedulerConfig {
                poll_interval: StdDuration::from_secs(5),
                lookahead: Duration::seconds(10),
                max_runs_per_deployment: 5,
                ..SchedulerConfig::default()
            },
        );
        // 600 missed minute slots (+1m .. +600m)
        let recover_at = dep.created_at + Duration::minutes(600) + Duration::seconds(5);
        let s = scheduler.tick(recover_at).await.unwrap();
        assert_eq!(s.runs_created, 1);

        let runs = storage
            .flow_runs()
            .list_flow_runs(&Default::default(), Pagination::new(10, 0))
            .await
            .unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(
            runs[0].scheduled_start_time,
            Some(dep.created_at + Duration::minutes(600))
        );
    }

    #[tokio::test]
    async fn catch_up_all_resumes_after_the_scan_budget_and_mid_page() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("sched", "long-window"))
            .await
            .unwrap();
        let dep = storage
            .deployments()
            .upsert_deployment(UpsertDeployment {
                schedule: Some(Schedule::Interval {
                    seconds: 1,
                    anchor_time: None,
                }),
                misfire_policy: MisfirePolicy::CatchUpAll,
                catchup_window_secs: Some(86_400),
                ..UpsertDeployment::new(flow.id, "long-window")
            })
            .await
            .unwrap();
        let slots = i64::try_from(MAX_CATCHUP_SCAN * MAX_CATCHUP_PAGES).unwrap();
        let key = |s| {
            format!(
                "schedule:{}:{}",
                dep.id,
                (dep.created_at + Duration::seconds(s)).timestamp_micros()
            )
        };
        for s in 1..=slots {
            storage
                .flow_runs()
                .create_flow_run(CreateFlowRun {
                    flow_id: flow.id,
                    deployment_id: Some(dep.id),
                    work_pool_id: None,
                    work_queue_id: None,
                    parent_task_run_id: None,
                    root_flow_run_id: None,
                    name: format!("existing-{s}"),
                    initial_state: RunState::completed(),
                    parameters: json!({}),
                    idempotency_key: Some(key(s)),
                    skip_late_expiration: false,
                })
                .await
                .unwrap();
        }

        let scheduler = SchedulerService::new(
            storage.clone(),
            SchedulerConfig {
                lookahead: Duration::zero(),
                max_runs_per_deployment: 2,
                ..SchedulerConfig::default()
            },
        );
        let now = dep.created_at + Duration::seconds(slots + 3) + Duration::milliseconds(100);
        assert_eq!(scheduler.tick(now).await.unwrap().runs_created, 0);
        assert_eq!(scheduler.clone().tick(now).await.unwrap().runs_created, 2);
        assert_eq!(scheduler.tick(now).await.unwrap().runs_created, 1);
        assert_eq!(scheduler.tick(now).await.unwrap().runs_created, 0);
        for s in slots + 1..=slots + 3 {
            assert!(
                storage
                    .flow_runs()
                    .get_flow_run_by_idempotency_key(&key(s))
                    .await
                    .unwrap()
                    .is_some()
            );
        }
    }

    #[tokio::test]
    async fn catch_up_all_rechecks_earlier_windows_and_forgets_paused_deployments() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("sched", "move-window"))
            .await
            .unwrap();
        let mut cmd = UpsertDeployment {
            schedule: Some(Schedule::Interval {
                seconds: 1,
                anchor_time: None,
            }),
            misfire_policy: MisfirePolicy::CatchUpAll,
            catchup_window_secs: Some(4),
            ..UpsertDeployment::new(flow.id, "move-window")
        };
        let dep = storage
            .deployments()
            .upsert_deployment(cmd.clone())
            .await
            .unwrap();
        let scheduler = SchedulerService::new(
            storage.clone(),
            SchedulerConfig {
                lookahead: Duration::zero(),
                ..SchedulerConfig::default()
            },
        );
        let now = dep.created_at + Duration::milliseconds(10_500);
        // +7..=10, then +4..=6 after a clock rollback.
        assert_eq!(scheduler.tick(now).await.unwrap().runs_created, 4);
        assert_eq!(
            scheduler
                .tick(now - Duration::seconds(3))
                .await
                .unwrap()
                .runs_created,
            3
        );
        // Widening the configured window makes +1..=3 eligible as well.
        cmd.catchup_window_secs = Some(20);
        storage
            .deployments()
            .upsert_deployment(cmd.clone())
            .await
            .unwrap();
        assert_eq!(scheduler.tick(now).await.unwrap().runs_created, 3);
        assert_eq!(scheduler.catchup_progress.lock().await.len(), 1);
        cmd.paused = true;
        storage.deployments().upsert_deployment(cmd).await.unwrap();
        assert_eq!(scheduler.tick(now).await.unwrap().deployments_evaluated, 0);
        assert!(scheduler.catchup_progress.lock().await.is_empty());
    }

    #[tokio::test]
    async fn catch_up_all_progresses_past_512_existing_slots() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("sched", "all-515"))
            .await
            .unwrap();
        let dep = storage
            .deployments()
            .upsert_deployment(UpsertDeployment {
                flow_id: flow.id,
                name: "all-515-dep".to_string(),
                schedule: Some(Schedule::Interval {
                    seconds: 60,
                    anchor_time: None,
                }),
                misfire_policy: MisfirePolicy::CatchUpAll,
                catchup_window_secs: Some(40_000),
                ..UpsertDeployment::new(flow.id, "all-515-dep")
            })
            .await
            .unwrap();

        // Pre-populate the oldest 512 slots (+1m .. +512m).
        for m in 1..=512 {
            let ts = dep.created_at + Duration::minutes(m);
            storage
                .flow_runs()
                .create_flow_run(CreateFlowRun {
                    flow_id: flow.id,
                    deployment_id: Some(dep.id),
                    work_pool_id: None,
                    work_queue_id: None,
                    parent_task_run_id: None,
                    root_flow_run_id: None,
                    name: format!("existing-{m}"),
                    initial_state: RunState::completed(),
                    parameters: json!({}),
                    idempotency_key: Some(format!("schedule:{}:{}", dep.id, ts.timestamp_micros())),
                    skip_late_expiration: false,
                })
                .await
                .unwrap();
        }

        let scheduler = SchedulerService::new(
            storage.clone(),
            SchedulerConfig {
                poll_interval: StdDuration::from_secs(5),
                lookahead: Duration::seconds(10),
                max_runs_per_deployment: 5,
                ..SchedulerConfig::default()
            },
        );
        // 515 total missed slots -> must create +513m, +514m, +515m.
        let recover_at = dep.created_at + Duration::minutes(515) + Duration::seconds(5);
        let s = scheduler.tick(recover_at).await.unwrap();
        assert_eq!(s.runs_created, 3);
    }

    #[tokio::test]
    async fn collision_strategy_deferred_until_due_time() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("sched", "defer-collision"))
            .await
            .unwrap();
        let pool = storage
            .work_pools()
            .upsert_work_pool(UpsertWorkPool::new("defer-pool", "process"))
            .await
            .unwrap();
        let due_at = now_utc() + Duration::seconds(30);
        let dep_old = storage
            .deployments()
            .upsert_deployment(UpsertDeployment {
                flow_id: flow.id,
                work_pool_id: Some(pool.id),
                name: "defer-old".to_string(),
                schedule: Some(Schedule::Interval {
                    seconds: 300,
                    anchor_time: Some(due_at),
                }),
                concurrency_limit: Some(1),
                collision_strategy: CollisionStrategy::CancelOld,
                misfire_policy: MisfirePolicy::Skip,
                ..UpsertDeployment::new(flow.id, "defer-old")
            })
            .await
            .unwrap();
        let dep_new = storage
            .deployments()
            .upsert_deployment(UpsertDeployment {
                flow_id: flow.id,
                work_pool_id: Some(pool.id),
                name: "defer-new".to_string(),
                schedule: Some(Schedule::Interval {
                    seconds: 300,
                    anchor_time: Some(due_at),
                }),
                concurrency_limit: Some(1),
                collision_strategy: CollisionStrategy::CancelNew,
                misfire_policy: MisfirePolicy::Skip,
                ..UpsertDeployment::new(flow.id, "defer-new")
            })
            .await
            .unwrap();

        let active_old = storage
            .flow_runs()
            .create_flow_run(CreateFlowRun {
                flow_id: flow.id,
                deployment_id: Some(dep_old.id),
                work_pool_id: Some(pool.id),
                work_queue_id: None,
                parent_task_run_id: None,
                root_flow_run_id: None,
                name: "old-running".to_string(),
                initial_state: RunState::running(),
                parameters: json!({}),
                idempotency_key: None,
                skip_late_expiration: false,
            })
            .await
            .unwrap();
        let active_new = storage
            .flow_runs()
            .create_flow_run(CreateFlowRun {
                flow_id: flow.id,
                deployment_id: Some(dep_new.id),
                work_pool_id: Some(pool.id),
                work_queue_id: None,
                parent_task_run_id: None,
                root_flow_run_id: None,
                name: "new-running".to_string(),
                initial_state: RunState::running(),
                parameters: json!({}),
                idempotency_key: None,
                skip_late_expiration: false,
            })
            .await
            .unwrap();

        let scheduler = SchedulerService::new(
            storage.clone(),
            SchedulerConfig {
                poll_interval: StdDuration::from_secs(5),
                lookahead: Duration::seconds(60),
                max_runs_per_deployment: 5,
                ..SchedulerConfig::default()
            },
        );

        // During lookahead (before due_at), neither CancelOld nor CancelNew fires.
        let s1 = scheduler
            .tick(due_at - Duration::seconds(20))
            .await
            .unwrap();
        assert_eq!(s1.runs_created, 2);
        assert_eq!(
            storage
                .flow_runs()
                .get_flow_run(active_old.id)
                .await
                .unwrap()
                .state_type,
            StateType::Running
        );
        let new_lookahead_key = format!("schedule:{}:{}", dep_new.id, due_at.timestamp_micros());
        assert_eq!(
            storage
                .flow_runs()
                .get_flow_run_by_idempotency_key(&new_lookahead_key)
                .await
                .unwrap()
                .unwrap()
                .state_type,
            StateType::Scheduled
        );

        // Once due_at arrives, CancelOld marks active_old Cancelling and CancelNew cancels the due run.
        scheduler.tick(due_at).await.unwrap();
        assert_eq!(
            storage
                .flow_runs()
                .get_flow_run(active_old.id)
                .await
                .unwrap()
                .state_type,
            StateType::Cancelling
        );
        assert_eq!(
            storage
                .flow_runs()
                .get_flow_run(active_new.id)
                .await
                .unwrap()
                .state_type,
            StateType::Running
        );
        assert_eq!(
            storage
                .flow_runs()
                .get_flow_run_by_idempotency_key(&new_lookahead_key)
                .await
                .unwrap()
                .unwrap()
                .state_type,
            StateType::Cancelled
        );
    }

    #[tokio::test]
    async fn due_lookahead_run_enforces_cancel_new_and_wakes_pool_past_exact_due_time() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("ns", "lookahead-due-past"))
            .await
            .unwrap();
        let pool = storage
            .work_pools()
            .upsert_work_pool(UpsertWorkPool::new("pool-past", "process"))
            .await
            .unwrap();

        let due_at = now_utc() + Duration::seconds(30);

        for (name, policy) in [
            ("skip-dep", MisfirePolicy::Skip),
            ("catchup-all-dep", MisfirePolicy::CatchUpAll),
        ] {
            let dep_id = storage
                .deployments()
                .upsert_deployment(UpsertDeployment {
                    flow_id: flow.id,
                    work_pool_id: Some(pool.id),
                    name: name.to_string(),
                    schedule: Some(Schedule::Interval {
                        seconds: 60,
                        anchor_time: Some(due_at),
                    }),
                    concurrency_limit: Some(1),
                    collision_strategy: CollisionStrategy::CancelNew,
                    misfire_policy: policy,
                    ..UpsertDeployment::new(flow.id, name)
                })
                .await
                .unwrap()
                .id;

            let _active = storage
                .flow_runs()
                .create_flow_run(CreateFlowRun {
                    flow_id: flow.id,
                    deployment_id: Some(dep_id),
                    work_pool_id: Some(pool.id),
                    work_queue_id: None,
                    parent_task_run_id: None,
                    root_flow_run_id: None,
                    name: format!("{name}-active"),
                    initial_state: RunState::running(),
                    parameters: json!({}),
                    idempotency_key: None,
                    skip_late_expiration: false,
                })
                .await
                .unwrap();

            let notified = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let notify_clone = notified.clone();
            let scheduler = SchedulerService::new(
                storage.clone(),
                SchedulerConfig {
                    poll_interval: StdDuration::from_secs(5),
                    lookahead: Duration::seconds(90),
                    max_runs_per_deployment: 5,
                    ..SchedulerConfig::default()
                },
            )
            .with_work_notifier(Arc::new(move |_| {
                notify_clone.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }));

            // Lookahead creates the Scheduled run before due_at.
            scheduler
                .tick(due_at - Duration::seconds(20))
                .await
                .unwrap();
            let key = format!("schedule:{dep_id}:{}", due_at.timestamp_micros());
            assert_eq!(
                storage
                    .flow_runs()
                    .get_flow_run_by_idempotency_key(&key)
                    .await
                    .unwrap()
                    .unwrap()
                    .state_type,
                StateType::Scheduled
            );

            // Real-world tick fires 3 seconds AFTER due_at: CancelNew must still cancel the lookahead run.
            scheduler.tick(due_at + Duration::seconds(3)).await.unwrap();
            assert_eq!(
                storage
                    .flow_runs()
                    .get_flow_run_by_idempotency_key(&key)
                    .await
                    .unwrap()
                    .unwrap()
                    .state_type,
                StateType::Cancelled,
                "failed for policy {policy:?}"
            );
            assert_eq!(notified.load(std::sync::atomic::Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn overlapping_scheduler_ticks_count_only_the_winning_insert() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5000, true).await.unwrap());
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("ns", "tick-race"))
            .await
            .unwrap();
        let now = now_utc();
        let due = now + Duration::seconds(5);
        let dep = storage
            .deployments()
            .upsert_deployment(UpsertDeployment {
                schedule: Some(Schedule::Interval {
                    seconds: 600,
                    anchor_time: Some(due),
                }),
                misfire_policy: MisfirePolicy::Skip,
                ..UpsertDeployment::new(flow.id, "shared-slot")
            })
            .await
            .unwrap();
        let scheduler = SchedulerService::new(storage.clone(), SchedulerConfig::default());
        let (a, b, c, d) = tokio::join!(
            scheduler.tick(now),
            scheduler.tick(now),
            scheduler.tick(now),
            scheduler.tick(now),
        );
        let created: usize = [a, b, c, d]
            .into_iter()
            .map(|tick| tick.unwrap().runs_created)
            .sum();
        assert_eq!(created, 1);
        let key = format!("schedule:{}:{}", dep.id, due.timestamp_micros());
        let run = storage
            .flow_runs()
            .get_flow_run_by_idempotency_key(&key)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(run.state_type, StateType::Scheduled);
        assert_eq!(scheduler.tick(now).await.unwrap().runs_created, 0);
    }

    #[tokio::test]
    async fn cancel_old_does_not_cancel_a_slot_claimed_after_the_due_query() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("ns", "due-race"))
            .await
            .unwrap();
        let dep = storage
            .deployments()
            .upsert_deployment(UpsertDeployment {
                concurrency_limit: Some(1),
                collision_strategy: CollisionStrategy::CancelOld,
                ..UpsertDeployment::new(flow.id, "due-race")
            })
            .await
            .unwrap();
        let ts = dep.created_at + Duration::minutes(1);
        let due = storage
            .flow_runs()
            .create_flow_run(CreateFlowRun {
                deployment_id: Some(dep.id),
                ..CreateFlowRun::new(flow.id, "claimed", RunState::scheduled(Some(ts)))
            })
            .await
            .unwrap();
        // The worker claims the slot after we read it, before collision planning.
        let claimed = storage
            .flow_runs()
            .apply_flow_run_state(ApplyFlowRunState {
                flow_run_id: due.id,
                expected_version: due.version,
                state: RunState::pending(),
                reason: None,
            })
            .await
            .unwrap();
        let scheduler = SchedulerService::new(storage.clone(), SchedulerConfig::default());
        scheduler
            .evaluate_due_run(&dep, &due, &mut HashSet::new())
            .await
            .unwrap();
        let current = storage.flow_runs().get_flow_run(due.id).await.unwrap();
        assert_eq!(current.state_type, StateType::Pending);
        assert_eq!(current.version, claimed.version);
    }

    #[tokio::test]
    async fn a_deferred_slot_does_not_collide_until_its_new_due_time() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("ns", "deferred"))
            .await
            .unwrap();
        let dep = storage
            .deployments()
            .upsert_deployment(UpsertDeployment {
                concurrency_limit: Some(1),
                collision_strategy: CollisionStrategy::CancelNew,
                schedule: Some(Schedule::Interval {
                    seconds: 60,
                    anchor_time: None,
                }),
                misfire_policy: MisfirePolicy::Skip,
                ..UpsertDeployment::new(flow.id, "deferred")
            })
            .await
            .unwrap();
        storage
            .flow_runs()
            .create_flow_run(CreateFlowRun {
                deployment_id: Some(dep.id),
                ..CreateFlowRun::new(flow.id, "busy", RunState::running())
            })
            .await
            .unwrap();
        let ts = dep.created_at + Duration::seconds(60);
        let retry_at = ts + Duration::seconds(30);
        let deferred = storage
            .flow_runs()
            .create_flow_run(CreateFlowRun {
                deployment_id: Some(dep.id),
                idempotency_key: Some(format!("schedule:{}:{}", dep.id, ts.timestamp_micros())),
                ..CreateFlowRun::new(flow.id, "retry", RunState::scheduled(Some(retry_at)))
            })
            .await
            .unwrap();
        let scheduler = SchedulerService::new(
            storage.clone(),
            SchedulerConfig {
                lookahead: Duration::zero(),
                ..SchedulerConfig::default()
            },
        );
        scheduler.tick(ts).await.unwrap();
        let current = storage.flow_runs().get_flow_run(deferred.id).await.unwrap();
        assert_eq!(current.state_type, StateType::Scheduled);
        assert_eq!(current.scheduled_start_time, Some(retry_at));
        scheduler.tick(retry_at).await.unwrap();
        let current = storage.flow_runs().get_flow_run(deferred.id).await.unwrap();
        assert_eq!(current.state_type, StateType::Cancelled);
    }

    #[tokio::test]
    async fn cancel_old_skips_protected_runs_before_selecting_victims() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("ns", "out-of-order"))
            .await
            .unwrap();
        let dep = storage
            .deployments()
            .upsert_deployment(UpsertDeployment {
                concurrency_limit: Some(2),
                collision_strategy: CollisionStrategy::CancelOld,
                ..UpsertDeployment::new(flow.id, "out-of-order")
            })
            .await
            .unwrap();
        // Lookahead can create a newer scheduled slot before an older catch-up run.
        let ts = now_utc() - Duration::minutes(5);
        let mut ids = Vec::new();
        for offset in [1, -1] {
            let mut state = RunState::running();
            state.scheduled_time = Some(ts + Duration::seconds(offset));
            let mut cmd = CreateFlowRun::new(flow.id, format!("active-{offset}"), state);
            cmd.deployment_id = Some(dep.id);
            ids.push(storage.flow_runs().create_flow_run(cmd).await.unwrap().id);
        }
        let scheduler = SchedulerService::new(storage.clone(), SchedulerConfig::default());
        let created = scheduler
            .schedule_occurrence(&dep, ts, ts, &mut HashSet::new(), &mut HashSet::new())
            .await
            .unwrap();
        assert!(created);
        assert_eq!(
            storage
                .flow_runs()
                .get_flow_run(ids[0])
                .await
                .unwrap()
                .state_type,
            StateType::Running
        );
        assert_eq!(
            storage
                .flow_runs()
                .get_flow_run(ids[1])
                .await
                .unwrap()
                .state_type,
            StateType::Cancelling
        );
    }

    #[tokio::test]
    async fn cancel_old_transitions_pending_to_cancelling_and_preserves_existing_cancelling() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("ns", "cancel-old-states"))
            .await
            .unwrap();
        let pool = storage
            .work_pools()
            .upsert_work_pool(UpsertWorkPool::new("pool-co", "process"))
            .await
            .unwrap();
        let due_at = now_utc() + Duration::seconds(30);

        let dep = storage
            .deployments()
            .upsert_deployment(UpsertDeployment {
                flow_id: flow.id,
                work_pool_id: Some(pool.id),
                name: "co-dep".to_string(),
                schedule: Some(Schedule::Interval {
                    seconds: 60,
                    anchor_time: Some(due_at),
                }),
                concurrency_limit: Some(1),
                collision_strategy: CollisionStrategy::CancelOld,
                misfire_policy: MisfirePolicy::Skip,
                ..UpsertDeployment::new(flow.id, "co-dep")
            })
            .await
            .unwrap();

        let pending_run = storage
            .flow_runs()
            .create_flow_run(CreateFlowRun {
                flow_id: flow.id,
                deployment_id: Some(dep.id),
                work_pool_id: Some(pool.id),
                work_queue_id: None,
                parent_task_run_id: None,
                root_flow_run_id: None,
                name: "old-pending".to_string(),
                initial_state: RunState::pending(),
                parameters: json!({}),
                idempotency_key: None,
                skip_late_expiration: false,
            })
            .await
            .unwrap();

        let notified = Arc::new(std::sync::Mutex::new(Vec::new()));
        let notified_cb = notified.clone();
        let scheduler = SchedulerService::new(
            storage.clone(),
            SchedulerConfig {
                poll_interval: StdDuration::from_secs(5),
                lookahead: Duration::seconds(60),
                max_runs_per_deployment: 5,
                ..SchedulerConfig::default()
            },
        )
        .with_cancel_notifier(Arc::new(move |id, _reason| {
            notified_cb.lock().unwrap().push(id);
        }));

        // Lookahead creates the Scheduled run before due_at; real-world tick fires 2s AFTER due_at.
        scheduler
            .tick(due_at - Duration::seconds(10))
            .await
            .unwrap();
        scheduler.tick(due_at + Duration::seconds(2)).await.unwrap();
        assert_eq!(
            storage
                .flow_runs()
                .get_flow_run(pending_run.id)
                .await
                .unwrap()
                .state_type,
            StateType::Cancelling
        );
        assert_eq!(notified.lock().unwrap().len(), 1);

        // Second tick must keep the already-Cancelling run in Cancelling (not slam to Cancelled).
        scheduler.tick(due_at + Duration::seconds(4)).await.unwrap();
        assert_eq!(
            storage
                .flow_runs()
                .get_flow_run(pending_run.id)
                .await
                .unwrap()
                .state_type,
            StateType::Cancelling
        );
        assert_eq!(notified.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn catchup_all_multi_schedule_frontier_does_not_drop_faster_schedule_runs() {
        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("ns", "frontier-flow"))
            .await
            .unwrap();
        let pool = storage
            .work_pools()
            .upsert_work_pool(UpsertWorkPool::new("pool-frontier", "process"))
            .await
            .unwrap();
        let base = now_utc() + Duration::seconds(1);
        // 600 minutes = 600 fast (1m) occurrences > MAX_CATCHUP_SCAN (512), plus 10 slow (60m) occurrences.
        let now = base + Duration::minutes(601);

        let dep = storage
            .deployments()
            .upsert_deployment(UpsertDeployment {
                flow_id: flow.id,
                work_pool_id: Some(pool.id),
                name: "multi-frontier".to_string(),
                schedules: vec![
                    Schedule::Interval {
                        seconds: 60,
                        anchor_time: Some(base),
                    },
                    Schedule::Interval {
                        seconds: 3600,
                        anchor_time: Some(base),
                    },
                ],
                misfire_policy: MisfirePolicy::CatchUpAll,
                catchup_window_secs: Some(60 * 700),
                late_run_expiration_secs: Some(0),
                ..UpsertDeployment::new(flow.id, "multi-frontier")
            })
            .await
            .unwrap();

        let scheduler = SchedulerService::new(
            storage.clone(),
            SchedulerConfig {
                poll_interval: StdDuration::from_secs(5),
                lookahead: Duration::seconds(1),
                max_runs_per_deployment: 650,
                default_catchup_window: Duration::seconds(60 * 700),
                default_late_run_expiration: None,
            },
        );

        let summary = scheduler.tick(now).await.unwrap();
        // Catch-up creates base + 0m..=600m (601 runs) and Step 1 lookahead creates base + 601m (1 run) = 602 total.
        assert_eq!(summary.runs_created, 602);
        let minute_590 = base + Duration::minutes(590);
        let key_590 = format!("schedule:{}:{}", dep.id, minute_590.timestamp_micros());
        assert!(
            storage
                .flow_runs()
                .get_flow_run_by_idempotency_key(&key_590)
                .await
                .unwrap()
                .is_some(),
            "faster schedule occurrence past MAX_CATCHUP_SCAN must not be skipped"
        );
    }
}
