//! Dyn-compatible domain repository traits implemented by both SQLite and PostgreSQL backends.

use std::collections::HashSet;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustflow_core::{
    AcquireLeaseOutcome, AcquireLeaseRequest, ApiKeyId, ApiKeyRecord, ApplyFlowRunState,
    ApplyTaskRunState, Artifact, ArtifactFilter, ArtifactId, AuditLogEntry, AuditLogFilter,
    Automation, AutomationBucket, AutomationId, BlockDocument, BlockType, ConcurrencyLease,
    ConcurrencyLimit, CreateApiKeyRecord, CreateArtifact, CreateFlowRun, CreateTaskRun, Deployment,
    DeploymentId, Event, EventFilter, Flow, FlowId, FlowRun, FlowRunFilter, FlowRunId, LeaseId,
    LogEntry, LogFilter, Pagination, ReapLeasesSummary, RegisterWorker, Result, RunKind,
    StateTransition, TaskRun, TaskRunId, UpsertAutomation, UpsertBlockDocument, UpsertBlockType,
    UpsertConcurrencyLimit, UpsertDeployment, UpsertFlow, UpsertVariable, UpsertWorkPool,
    UpsertWorkQueue, UpsertWorkspace, Variable, WorkPool, WorkPoolId, WorkQueue, WorkQueueId,
    Worker, WorkerId, Workspace,
};
use uuid::Uuid;

use crate::collision::{ScheduledTrigger, SupersededRun, select_superseded};

/// One scheduler lifetime. A restarted process receives a fresh identity.
#[derive(Debug, Clone, Copy)]
pub struct SchedulerMember(pub(crate) Uuid);

impl Default for SchedulerMember {
    fn default() -> Self {
        Self(Uuid::now_v7())
    }
}

/// Instantaneous primary connection budget. SQLite reports the single
/// writer pool, including in-memory databases with one shared connection.
#[derive(Clone, Copy, Debug)]
pub struct PrimaryPoolUsage {
    pub size: u32,
    pub idle: usize,
    pub maximum: u32,
}

/// Unified storage backend facade held by orchestration services (`Arc<dyn StorageBackend>`).
#[async_trait]
pub trait StorageBackend: Send + Sync + std::fmt::Debug {
    /// Returns the short backend identifier (`"sqlite"` or `"postgres"`).
    fn backend_name(&self) -> &'static str;

    /// No connection is acquired to sample these counters.
    fn primary_pool_usage(&self) -> Option<PrimaryPoolUsage> {
        None
    }

    /// Verifies database connectivity with a lightweight probe.
    async fn health_check(&self) -> Result<()>;

    /// Applies any pending embedded schema migrations idempotently.
    async fn migrate(&self) -> Result<()>;

    /// Counts all pools, online workers, and enabled rules, plus a short pool preview.
    /// SQL backends override this portable fallback with a single consistent read.
    async fn overview(&self) -> Result<crate::Overview> {
        crate::overview::from_repositories(self).await
    }

    /// Refresh membership and return the local zero-based rank and live count.
    /// Local backends and custom repositories default to evaluating all deployments.
    async fn scheduler_partition(
        &self,
        _member: SchedulerMember,
        _ttl_secs: i64,
    ) -> Result<(usize, usize)> {
        Ok((0, 1))
    }

    /// Conservative hint for idle stream polling. True still requires a fenced claim.
    async fn pool_has_due_work(&self, _id: WorkPoolId, _now: DateTime<Utc>) -> Result<bool> {
        Ok(true)
    }

    /// Verifies a pending assignment immediately before launch. A draining
    /// worker may finish earlier assignments, but a superseded session may not.
    /// SQL backends check both records in a single snapshot.
    async fn can_start_flow_run(
        &self,
        flow_run_id: FlowRunId,
        worker_id: WorkerId,
        session_id: Uuid,
        version: i64,
    ) -> Result<bool> {
        let run = self.flow_runs().get_flow_run(flow_run_id).await?;
        let Some(pool_id) = run.work_pool_id else {
            return Ok(false);
        };
        if run.state_type != rustflow_core::StateType::Pending
            || run.version != version
            || run.worker_id != Some(worker_id)
            || run.worker_session_id != Some(session_id)
        {
            return Ok(false);
        }
        let workers = self.workers().list_workers_by_pool(pool_id).await?;
        Ok(workers.iter().any(|worker| {
            worker.id == worker_id
                && worker.session_id == Some(session_id)
                && matches!(worker.status.as_str(), "online" | "draining")
        }))
    }

    /// Flow metadata repository.
    fn flows(&self) -> &dyn FlowRepo;

    /// Work pool repository.
    fn work_pools(&self) -> &dyn WorkPoolRepo;

    /// Work queue repository scoped to work pools.
    fn work_queues(&self) -> &dyn WorkQueueRepo;

    /// Flow run lifecycle & atomic claiming repository.
    fn flow_runs(&self) -> &dyn FlowRunRepo;

    /// Task run lifecycle repository.
    fn task_runs(&self) -> &dyn TaskRunRepo;

    /// Concurrency limit & TTL lease repository.
    fn leases(&self) -> &dyn LeaseRepo;

    /// Structured execution log repository.
    fn logs(&self) -> &dyn LogRepo;

    /// Deployment & schedule repository.
    fn deployments(&self) -> &dyn DeploymentRepo;

    /// Worker registration & heartbeat repository.
    fn workers(&self) -> &dyn WorkerRepo;

    /// Domain event repository.
    fn events(&self) -> &dyn EventRepo;

    /// Automation rules and sliding-window/proactive bucket repository.
    fn automations(&self) -> &dyn AutomationRepo;

    /// Global variables and encrypted secrets repository.
    fn variables(&self) -> &dyn VariableRepo;

    /// Durable state addressed by logical execution and step.
    fn checkpoints(&self) -> &dyn crate::CheckpointRepo;

    /// Versioned waits survive changes in worker ownership.
    fn waits(&self) -> &dyn crate::WaitRepo;

    /// Visual artifacts repository.
    fn artifacts(&self) -> &dyn ArtifactRepo;

    /// Typed configuration blocks & custom block types repository.
    fn blocks(&self) -> &dyn BlockRepo;

    /// Governance repository (workspaces, API keys, audit logs).
    fn governance(&self) -> &dyn GovernanceRepo;
}

/// Flow definition persistence.
#[async_trait]
pub trait FlowRepo: Send + Sync {
    /// Inserts or updates a flow keyed by `(namespace, name)`.
    async fn upsert_flow(&self, cmd: UpsertFlow) -> Result<Flow>;

    /// Resolves a registration without modifying existing labels or timestamps.
    /// Backends with concurrent writers should override this fallback with a
    /// conflict-safe insert so a concurrent explicit update always wins.
    async fn get_or_create_flow(&self, namespace: &str, name: &str) -> Result<Flow> {
        match self.get_flow_by_name(namespace, name).await? {
            Some(flow) => Ok(flow),
            None => self.upsert_flow(UpsertFlow::new(namespace, name)).await,
        }
    }

    /// Retrieves a flow by its primary identifier.
    async fn get_flow(&self, id: FlowId) -> Result<Flow>;

    /// Retrieves a flow by `(namespace, name)`.
    async fn get_flow_by_name(&self, namespace: &str, name: &str) -> Result<Option<Flow>>;

    /// Lists flows ordered by `(namespace, name)`.
    async fn list_flows(&self, pagination: Pagination) -> Result<Vec<Flow>>;
}

/// Work pool persistence.
#[async_trait]
pub trait WorkPoolRepo: Send + Sync {
    /// Inserts or updates a work pool keyed by `name`.
    async fn upsert_work_pool(&self, cmd: UpsertWorkPool) -> Result<WorkPool>;

    /// Creates a missing pool without replacing a registered template or pause state.
    /// Concurrent backends should override this fallback with a conflict-safe insert.
    async fn get_or_create_work_pool(&self, cmd: UpsertWorkPool) -> Result<WorkPool> {
        match self.get_work_pool_by_name(&cmd.name).await? {
            Some(pool) => Ok(pool),
            None => self.upsert_work_pool(cmd).await,
        }
    }

    /// Retrieves a work pool by its primary identifier.
    async fn get_work_pool(&self, id: WorkPoolId) -> Result<WorkPool>;

    /// Retrieves a work pool by its unique name.
    async fn get_work_pool_by_name(&self, name: &str) -> Result<Option<WorkPool>>;

    /// Lists work pools ordered by `name`.
    async fn list_work_pools(&self, pagination: Pagination) -> Result<Vec<WorkPool>>;

    /// Lists the same page without job templates or timestamps.
    async fn list_work_pool_summaries(
        &self,
        pagination: Pagination,
    ) -> Result<Vec<crate::WorkPoolSummary>> {
        Ok(self
            .list_work_pools(pagination)
            .await?
            .into_iter()
            .map(Into::into)
            .collect())
    }
}

/// Priority/concurrency-limited work queue persistence scoped to a work pool.
#[async_trait]
pub trait WorkQueueRepo: Send + Sync {
    /// Creates or updates a work queue keyed by `(work_pool_id, name)`.
    async fn upsert_work_queue(&self, cmd: UpsertWorkQueue) -> Result<WorkQueue>;

    /// Resolves a queue without resetting its settings. Concurrent backends
    /// should override this fallback with a conflict-safe insert.
    async fn get_or_create_work_queue(&self, cmd: UpsertWorkQueue) -> Result<WorkQueue> {
        match self
            .get_work_queue_by_name(cmd.work_pool_id, cmd.name.trim())
            .await?
        {
            Some(queue) => Ok(queue),
            None => self.upsert_work_queue(cmd).await,
        }
    }

    /// Retrieves a work queue by its primary identifier.
    async fn get_work_queue(&self, id: WorkQueueId) -> Result<WorkQueue>;

    /// Retrieves a work queue by `(work_pool_id, name)`.
    async fn get_work_queue_by_name(
        &self,
        work_pool_id: WorkPoolId,
        name: &str,
    ) -> Result<Option<WorkQueue>>;

    /// Lists work queues belonging to `work_pool_id` ordered by `(priority ASC, name ASC)`.
    async fn list_work_queues_by_pool(&self, work_pool_id: WorkPoolId) -> Result<Vec<WorkQueue>>;

    /// Deletes a work queue by ID. Returns `true` if a row was deleted.
    async fn delete_work_queue(&self, id: WorkQueueId) -> Result<bool>;
}

/// Constraints checked in the same transaction as assigning a batch of ready runs.
#[derive(Debug, Clone, Copy)]
pub struct WorkClaim {
    /// Only consider runs queued in this pool.
    pub work_pool_id: WorkPoolId,
    /// When set, exclude both other deployments and runs without a deployment.
    pub deployment_id: Option<DeploymentId>,
    /// Owner of the claimed runs, if registered.
    pub worker_id: Option<WorkerId>,
    /// Reject claims from a superseded registration.
    pub session_id: Option<Uuid>,
    /// Maximum number of runs to return from this call.
    pub limit: u32,
    /// Maximum active runs for this worker across all its claims.
    pub max_active: Option<u32>,
}

/// Only the creator should count the new run or publish its initial lifecycle event.
#[derive(Debug)]
pub enum FlowRunCreation {
    Created(FlowRun),
    Existing(FlowRun),
}

impl FlowRunCreation {
    #[must_use]
    pub fn into_run(self) -> FlowRun {
        match self {
            Self::Created(run) | Self::Existing(run) => run,
        }
    }
}

/// Flow run persistence, atomic CAS transitions, and worker claiming.
#[async_trait]
pub trait FlowRunRepo: Send + Sync {
    /// Creates a flow run. If `idempotency_key` matches an existing run, returns that run.
    async fn create_flow_run(&self, cmd: CreateFlowRun) -> Result<FlowRun>;

    /// Distinguishes the winning insert from an idempotent replay. Built-in
    /// backends do this atomically. Custom backends can override this fallback
    /// to distinguish racing inserts in addition to sequential retries.
    async fn create_flow_run_with_outcome(&self, cmd: CreateFlowRun) -> Result<FlowRunCreation> {
        if let Some(key) = &cmd.idempotency_key
            && let Some(run) = self.get_flow_run_by_idempotency_key(key).await?
        {
            return Ok(FlowRunCreation::Existing(run));
        }
        self.create_flow_run(cmd)
            .await
            .map(FlowRunCreation::Created)
    }

    /// An API creation emits a state event only for the winning insert.
    async fn create_flow_run_announced(
        &self,
        cmd: CreateFlowRun,
        backfill: Option<bool>,
    ) -> Result<FlowRunCreation>;

    /// Attach producer context to the event committed with a state transition.
    async fn transition_with_origin(
        &self,
        cmd: ApplyFlowRunState,
        origin: crate::TransitionOrigin,
    ) -> Result<FlowRun>;

    /// Retrieves a flow run by its primary identifier.
    async fn get_flow_run(&self, id: FlowRunId) -> Result<FlowRun>;

    /// Retrieves a flow run by its unique `idempotency_key`, if present.
    async fn get_flow_run_by_idempotency_key(&self, key: &str) -> Result<Option<FlowRun>>;

    /// Terminal history in ascending (end time, ID) order for bounded exports.
    async fn finished_page(
        &self,
        _before: DateTime<Utc>,
        _after: Option<(DateTime<Utc>, FlowRunId)>,
    ) -> Result<Vec<FlowRun>> {
        Err(rustflow_core::RustflowError::InvalidInput(
            "run archive unavailable".into(),
        ))
    }

    /// Lists flow runs matching dynamic filter criteria using parameterized `sea-query` SQL.
    async fn list_flow_runs(
        &self,
        filter: &FlowRunFilter,
        pagination: Pagination,
    ) -> Result<Vec<FlowRun>>;

    async fn history_page(
        &self,
        filter: &FlowRunFilter,
        pagination: Pagination,
        scope: &crate::HistoryScope,
    ) -> Result<Vec<FlowRun>> {
        if scope != &crate::HistoryScope::default() {
            return Err(rustflow_core::RustflowError::InvalidInput(
                "history filters unavailable".into(),
            ));
        }
        self.list_flow_runs(filter, pagination).await
    }

    async fn run_activity(
        &self,
        _from: Option<DateTime<Utc>>,
        _before: DateTime<Utc>,
    ) -> Result<crate::RunActivity> {
        Err(rustflow_core::RustflowError::InvalidInput(
            "run activity unavailable".into(),
        ))
    }

    /// Atomically transitions a flow run's state with optimistic concurrency control
    /// (`expected_version`) and appends an immutable `state_transitions` audit record.
    async fn apply_flow_run_state(&self, cmd: ApplyFlowRunState) -> Result<FlowRun>;

    /// Lists committed state transitions for a flow or task run in chronological order.
    async fn list_state_transitions(
        &self,
        run_kind: RunKind,
        run_id: Uuid,
    ) -> Result<Vec<StateTransition>>;

    /// Lists active (`pending`, `running`, or `cancelling`) flow runs belonging to a deployment, ordered oldest first.
    async fn list_active_runs_by_deployment(
        &self,
        deployment_id: DeploymentId,
    ) -> Result<Vec<FlowRun>>;

    /// Returns whether at least `limit` runs are pending or running. Cancelling
    /// runs still occupy worker slots, but do not drive new collision decisions.
    async fn deployment_at_capacity(
        &self,
        deployment_id: DeploymentId,
        limit: i64,
    ) -> Result<bool> {
        let active = self.list_active_runs_by_deployment(deployment_id).await?;
        Ok(active
            .iter()
            .filter(|run| {
                matches!(
                    run.state_type,
                    rustflow_core::StateType::Pending | rustflow_core::StateType::Running
                )
            })
            .count() as i64
            >= limit)
    }

    /// Return only runs eligible for cancellation, oldest first. The SQL
    /// backends calculate the number of victims and read their versions in
    /// one snapshot. Custom backends retain the in-memory selection fallback.
    async fn superseded_runs(
        &self,
        deployment_id: DeploymentId,
        limit: i64,
        scheduled: Option<ScheduledTrigger>,
    ) -> Result<Vec<SupersededRun>> {
        let active = self.list_active_runs_by_deployment(deployment_id).await?;
        Ok(select_superseded(active, limit, scheduled))
    }

    /// Lists due `Scheduled` flow runs belonging to a deployment whose `scheduled_start_time`
    /// is null or `<= cutoff`, ordered oldest first.
    async fn list_due_scheduled_runs_by_deployment(
        &self,
        deployment_id: DeploymentId,
        cutoff: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<FlowRun>>;

    /// Atomically claims up to `limit` ready `Scheduled` flow runs belonging to
    /// `work_pool_id`, transitioning them to `Pending` without duplicate assignment.
    async fn claim_pending_flow_runs(
        &self,
        work_pool_id: WorkPoolId,
        limit: u32,
        now: DateTime<Utc>,
    ) -> Result<Vec<FlowRun>> {
        self.claim_pending_flow_runs_for_worker(work_pool_id, None, limit, now)
            .await
    }

    /// Atomically claims up to `limit` ready `Scheduled` flow runs for a specific worker,
    /// recording the worker's ID and current registration session ID when present.
    async fn claim_pending_flow_runs_for_worker(
        &self,
        work_pool_id: WorkPoolId,
        worker_id: Option<WorkerId>,
        limit: u32,
        now: DateTime<Utc>,
    ) -> Result<Vec<FlowRun>> {
        self.claim_pending_flow_runs_for_worker_session(work_pool_id, worker_id, None, limit, now)
            .await
    }

    /// Atomically claims ready runs in an unpaused pool. A supplied worker must be
    /// online and registered in this pool. A session requires its matching worker.
    async fn claim_pending_flow_runs_for_worker_session(
        &self,
        work_pool_id: WorkPoolId,
        worker_id: Option<WorkerId>,
        session_id: Option<Uuid>,
        limit: u32,
        now: DateTime<Utc>,
    ) -> Result<Vec<FlowRun>>;

    /// Claims up to the worker's remaining capacity. Built-in backends serialize
    /// the count and claim for each worker in one transaction. The default keeps
    /// the previous best-effort behavior for third-party implementations.
    async fn claim_pending_flow_runs_with_capacity(
        &self,
        work_pool_id: WorkPoolId,
        worker_id: Option<WorkerId>,
        session_id: Option<Uuid>,
        limit: u32,
        max_active: Option<u32>,
        now: DateTime<Utc>,
    ) -> Result<Vec<FlowRun>> {
        let limit = match (worker_id, max_active) {
            (Some(worker), Some(cap)) => {
                let active = self.count_active_runs_for_worker(worker).await?;
                limit.min(cap.saturating_sub(active))
            }
            _ => limit,
        };
        self.claim_pending_flow_runs_for_worker_session(
            work_pool_id,
            worker_id,
            session_id,
            limit,
            now,
        )
        .await
    }

    /// Atomically applies the full set of claim constraints. Older backends can
    /// continue handling pool-wide claims, but must never silently widen a filter.
    async fn claim_work(&self, claim: WorkClaim, now: DateTime<Utc>) -> Result<Vec<FlowRun>> {
        if claim.deployment_id.is_some() {
            return Err(rustflow_core::RustflowError::Config(
                "this storage backend does not support deployment-scoped claims".into(),
            ));
        }
        self.claim_pending_flow_runs_with_capacity(
            claim.work_pool_id,
            claim.worker_id,
            claim.session_id,
            claim.limit,
            claim.max_active,
            now,
        )
        .await
    }

    /// Dispatch from a native worker with the exact pool requirement. Other
    /// backends fail closed instead of handing an unbound job to a CPU worker.
    async fn claim_native_work(
        &self,
        claim: WorkClaim,
        now: DateTime<Utc>,
        gpu: Option<rustflow_core::gpu::GpuRequest>,
    ) -> Result<Vec<FlowRun>> {
        if gpu.is_some() {
            return Err(rustflow_core::RustflowError::Config(
                "backend does not support GPU reservations".into(),
            ));
        }
        self.claim_work(claim, now).await
    }

    /// Counts active (`pending`, `running`, or `cancelling`) flow runs assigned to `worker_id`.
    async fn count_active_runs_for_worker(&self, worker_id: WorkerId) -> Result<u32>;

    /// Returns the subset of `keys` that already exist in `flow_runs.idempotency_key`.
    async fn list_existing_idempotency_keys(
        &self,
        keys: &[String],
    ) -> Result<std::collections::HashSet<String>>;

    /// Lists `Pending` flow runs whose `updated_at <= updated_before` ordered oldest first.
    async fn list_stale_pending_flow_runs(
        &self,
        updated_before: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<FlowRun>>;

    /// Lists `Pending` or `Running` flow runs owned by an offline worker or a stale worker session.
    async fn list_active_runs_with_stale_worker(&self, limit: u32) -> Result<Vec<FlowRun>>;

    /// Lists `Scheduled` flow runs with `scheduled_start_time < before` ordered oldest first.
    async fn list_overdue_scheduled_runs(
        &self,
        before: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<FlowRun>>;

    /// Lists `Scheduled` flow runs whose effective late-run expiration window has elapsed at `now`
    /// (excluding backfill/exempt runs and avoiding head-of-line blocking by non-expiring runs).
    async fn list_expirable_scheduled_runs(
        &self,
        now: DateTime<Utc>,
        default_expiration_secs: Option<i64>,
        limit: u32,
    ) -> Result<Vec<FlowRun>>;

    /// Atomically requeues an orphaned run back to `Scheduled`, incrementing persistent
    /// `orphan_requeue_count`, preserving `scheduled_start_time`, and clearing worker ownership.
    async fn requeue_orphan_flow_run(
        &self,
        flow_run_id: FlowRunId,
        expected_version: i64,
        scheduled_start_time: Option<DateTime<Utc>>,
        reason: String,
        details: serde_json::Value,
    ) -> Result<FlowRun>;
}

/// Task run persistence and atomic CAS transitions.
#[async_trait]
pub trait TaskRunRepo: Send + Sync {
    /// Creates a task run attached to an existing flow run.
    async fn create_task_run(&self, cmd: CreateTaskRun) -> Result<TaskRun>;

    /// Retrieves a task run by its primary identifier.
    async fn get_task_run(&self, id: TaskRunId) -> Result<TaskRun>;

    /// Lists all task runs belonging to a flow run ordered by creation time.
    async fn list_task_runs_by_flow_run(&self, flow_run_id: FlowRunId) -> Result<Vec<TaskRun>>;

    /// Atomically transitions a task run's state with optimistic concurrency control
    /// (`expected_version`) and appends an immutable `state_transitions` audit record.
    async fn apply_task_run_state(&self, cmd: ApplyTaskRunState) -> Result<TaskRun>;

    /// Looks up the most recently completed task run matching `cache_key`.
    async fn find_completed_task_by_cache_key(&self, cache_key: &str) -> Result<Option<TaskRun>>;
}

/// Structured execution log persistence.
#[async_trait]
pub trait LogRepo: Send + Sync {
    /// A bounded, oldest-first batch for runs that ended before the cutoff.
    async fn archive_candidates(
        &self,
        _before: DateTime<Utc>,
        _limit: u32,
    ) -> Result<Vec<LogEntry>> {
        Err(rustflow_core::RustflowError::InvalidInput(
            "log archive unavailable".into(),
        ))
    }

    /// Strip only the exact exported payloads. A conflict rolls back the whole batch.
    async fn prune_archived(&self, _before: DateTime<Utc>, _entries: &[LogEntry]) -> Result<()> {
        Err(rustflow_core::RustflowError::InvalidInput(
            "log pruning unavailable".into(),
        ))
    }

    /// Atomically persists a batch and returns the number of new records.
    /// Built-in repositories keep the first entry for each log ID on replay.
    async fn insert_logs_batch(&self, entries: &[LogEntry]) -> Result<u64>;

    /// Reports only IDs that were newly committed, so retries do not repeat
    /// live notifications. Backends supporting partial deduplication must
    /// override this all-or-nothing fallback.
    async fn insert_logs_returning_ids(&self, entries: &[LogEntry]) -> Result<HashSet<Uuid>> {
        let count = self.insert_logs_batch(entries).await?;
        if count == 0 {
            return Ok(HashSet::new());
        }
        if count != entries.len() as u64 {
            return Err(rustflow_core::RustflowError::Database(
                "partial log insert requires insert_logs_returning_ids".to_string(),
            ));
        }
        Ok(entries.iter().map(|entry| entry.id).collect())
    }

    /// Lists log entries belonging to a flow run in chronological order.
    async fn list_logs_by_flow_run(
        &self,
        flow_run_id: FlowRunId,
        pagination: Pagination,
    ) -> Result<Vec<LogEntry>>;

    /// Queries logs across runs using dynamic filter criteria.
    async fn query_logs(&self, filter: &LogFilter, pagination: Pagination)
    -> Result<Vec<LogEntry>>;
}

/// Deployment and schedule persistence.
#[async_trait]
pub trait DeploymentRepo: Send + Sync {
    /// Creates or updates a deployment keyed by `(flow_id, name)`, incrementing version on update.
    async fn upsert_deployment(&self, cmd: UpsertDeployment) -> Result<Deployment>;

    /// Retrieves a deployment by its primary identifier.
    async fn get_deployment(&self, id: DeploymentId) -> Result<Deployment>;

    /// Retrieves a deployment by `(flow_id, name)`.
    async fn get_deployment_by_name(
        &self,
        flow_id: FlowId,
        name: &str,
    ) -> Result<Option<Deployment>>;

    /// Lists deployments ordered by creation time.
    async fn list_deployments(&self, pagination: Pagination) -> Result<Vec<Deployment>>;

    /// Lists unpaused deployments that define a schedule.
    async fn list_active_scheduled_deployments(&self) -> Result<Vec<Deployment>>;

    /// Read before fetching deployments. Concurrent changes may be evaluated
    /// twice but a scheduler cannot advance past an uncommitted edit.
    async fn scheduler_revision(&self) -> Result<Option<i64>> {
        Ok(None)
    }

    /// Fetch active changes and timer wakeups in the original evaluation order.
    async fn scheduler_candidates(
        &self,
        _since: i64,
        _wake: &[DeploymentId],
    ) -> Result<Vec<Deployment>> {
        self.list_active_scheduled_deployments().await
    }

    /// Include manual schedules and rescheduled work even on idle deployments.
    /// None keeps the per-deployment fallback for custom repositories.
    async fn due_deployments(&self, _now: DateTime<Utc>) -> Result<Option<HashSet<DeploymentId>>> {
        Ok(None)
    }

    /// Deletes a deployment by ID. Returns `true` if a row was deleted.
    async fn delete_deployment(&self, id: DeploymentId) -> Result<bool>;
}

pub(crate) fn gpu_sample(
    devices: Option<&[rustflow_core::gpu::GpuDevice]>,
    session_id: Option<Uuid>,
    now: DateTime<Utc>,
) -> Result<Option<serde_json::Value>> {
    let Some(devices) = devices else {
        return Ok(None);
    };
    if session_id.is_none() {
        return Err(rustflow_core::RustflowError::InvalidInput(
            "GPU telemetry requires a worker session".into(),
        ));
    }
    rustflow_core::gpu::validate_inventory(devices)?;
    Ok(Some(
        serde_json::json!({"sampled_at":now,"devices":devices}),
    ))
}

/// Worker registration and heartbeat tracking.
#[async_trait]
pub trait WorkerRepo: Send + Sync + crate::GpuRepo {
    /// Registers or refreshes a worker keyed by `(work_pool_id, name)`.
    async fn register_worker(&self, cmd: RegisterWorker, now: DateTime<Utc>) -> Result<Worker>;

    /// Updates a worker's heartbeat timestamp and status.
    async fn heartbeat_worker(
        &self,
        worker_id: WorkerId,
        status: &str,
        now: DateTime<Utc>,
    ) -> Result<Worker> {
        self.heartbeat_worker_with_session(worker_id, None, status, now)
            .await
    }

    /// Updates a worker's heartbeat timestamp and status, enforcing `session_id` when supplied.
    async fn heartbeat_worker_with_session(
        &self,
        worker_id: WorkerId,
        session_id: Option<Uuid>,
        status: &str,
        now: DateTime<Utc>,
    ) -> Result<Worker> {
        self.heartbeat_with_inventory(worker_id, session_id, status, now, None)
            .await
    }

    /// Update a worker and optionally replace its native GPU snapshot atomically.
    async fn heartbeat_with_inventory(
        &self,
        worker_id: WorkerId,
        session_id: Option<Uuid>,
        status: &str,
        now: DateTime<Utc>,
        devices: Option<&[rustflow_core::gpu::GpuDevice]>,
    ) -> Result<Worker>;

    /// Lists workers belonging to `work_pool_id`.
    async fn list_workers_by_pool(&self, work_pool_id: WorkPoolId) -> Result<Vec<Worker>>;

    /// Marks online workers whose `last_heartbeat_at <= cutoff` as `'offline'`.
    async fn mark_stale_workers_offline(&self, cutoff: DateTime<Utc>) -> Result<u64>;
}

/// Global concurrency limits and TTL-bound leases.
#[async_trait]
pub trait LeaseRepo: Send + Sync {
    /// Creates or updates a concurrency limit keyed by `tag`.
    async fn upsert_concurrency_limit(
        &self,
        cmd: UpsertConcurrencyLimit,
    ) -> Result<ConcurrencyLimit>;

    /// Retrieves a concurrency limit by its unique `tag`.
    async fn get_concurrency_limit_by_tag(&self, tag: &str) -> Result<Option<ConcurrencyLimit>>;

    /// Lists global concurrency limits ordered by `tag`.
    async fn list_concurrency_limits(
        &self,
        pagination: Pagination,
    ) -> Result<Vec<ConcurrencyLimit>>;

    /// Atomically checks limit availability, records a lease expiring at `now + ttl_ms`,
    /// and increments `active_slots`.
    async fn acquire_lease(
        &self,
        req: AcquireLeaseRequest,
        now: DateTime<Utc>,
    ) -> Result<AcquireLeaseOutcome>;

    /// Extends a live lease without shortening it on a delayed or duplicate renewal.
    /// Returns `NotFound` if absent or `Conflict` if expired.
    async fn renew_lease(
        &self,
        lease_id: LeaseId,
        new_expires_at: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<ConcurrencyLease>;

    /// Releases a lease idempotently and decrements `active_slots`.
    /// Returns `Ok(true)` if the lease existed and was removed, `Ok(false)` otherwise.
    async fn release_lease(&self, lease_id: LeaseId) -> Result<bool>;

    /// Reaps all leases with `expires_at <= now` and restores their slots to the parent limits.
    async fn reap_expired_leases(&self, now: DateTime<Utc>) -> Result<ReapLeasesSummary>;
}

/// Domain event persistence and dynamic querying.
#[async_trait]
pub trait EventRepo: crate::DeliveryRepo + Send + Sync {
    /// Return the original event on retries. The boolean identifies a new insert.
    async fn accept_webhook(&self, event: &Event, key: &str) -> Result<(Event, bool)>;

    async fn get_event(&self, id: rustflow_core::EventId) -> Result<Event>;

    /// Fetch available event bodies for a claimed page. Callers reconcile
    /// by ID because backends may return rows in any order.
    async fn get_events(&self, ids: &[rustflow_core::EventId]) -> Result<Vec<Event>> {
        let mut rows = Vec::with_capacity(ids.len());
        for id in ids {
            rows.push(self.get_event(*id).await?);
        }
        Ok(rows)
    }

    /// Persists a batch of domain events inside a single transaction.
    async fn insert_events_batch(&self, events: &[Event]) -> Result<u64>;

    /// Lists events matching dynamic filter criteria ordered by `occurred_at DESC, id DESC`.
    async fn list_events(&self, filter: &EventFilter, pagination: Pagination)
    -> Result<Vec<Event>>;
}

/// Automation rule definitions and durable reactive/proactive bucket state.
#[async_trait]
pub trait AutomationRepo: Send + Sync {
    /// Creates or updates an automation rule keyed by `name`.
    async fn upsert_automation(&self, cmd: UpsertAutomation) -> Result<Automation>;

    /// Retrieves an automation rule by its primary identifier.
    async fn get_automation(&self, id: AutomationId) -> Result<Automation>;

    /// Lists automation rules ordered by creation time.
    async fn list_automations(&self, pagination: Pagination) -> Result<Vec<Automation>>;

    /// Lists all currently enabled automation rules.
    async fn list_enabled_automations(&self) -> Result<Vec<Automation>>;

    /// A transactionally maintained revision of rule definitions. Backends
    /// without change detection return None and reload enabled rules each time.
    async fn automation_revision(&self) -> Result<Option<i64>> {
        Ok(None)
    }

    /// Retrieves a specific bucket state for `(automation_id, bucket_key)`.
    async fn get_bucket(
        &self,
        automation_id: AutomationId,
        bucket_key: &str,
    ) -> Result<Option<AutomationBucket>>;

    /// Inserts or updates a bucket keyed by `(automation_id, bucket_key)`.
    async fn upsert_bucket(&self, bucket: &AutomationBucket) -> Result<AutomationBucket>;

    /// Atomically marks an unfired bucket as triggered. Returns `Ok(true)` only for the
    /// single caller that transitioned `triggered_at` from `NULL` to `triggered_at`.
    async fn mark_bucket_triggered(
        &self,
        automation_id: AutomationId,
        bucket_key: &str,
        triggered_at: DateTime<Utc>,
    ) -> Result<bool>;

    /// Atomically marks an unfired bucket as triggered only when `window_end <= now`.
    async fn mark_bucket_triggered_if_due(
        &self,
        automation_id: AutomationId,
        bucket_key: &str,
        now: DateTime<Utc>,
    ) -> Result<bool> {
        self.fire_due_with_actions(automation_id, bucket_key, now, &[])
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn fire_due_with_actions(
        &self,
        automation_id: AutomationId,
        bucket_key: &str,
        now: DateTime<Utc>,
        jobs: &[crate::PendingAction],
    ) -> Result<bool>;

    /// Deletes a bucket keyed by `(automation_id, bucket_key)`.
    async fn delete_bucket(&self, automation_id: AutomationId, bucket_key: &str) -> Result<bool>;

    /// Lists unfired buckets whose `bucket_key` starts with `key_prefix`, ordered by `window_end ASC`.
    async fn list_pending_buckets(&self, key_prefix: &str) -> Result<Vec<AutomationBucket>>;

    /// Atomically increments an active unfired reactive window bucket, or resets it to `count = 1`
    /// if the previous window expired (`now > window_end`) or was already triggered.
    async fn increment_or_reset_reactive_bucket(
        &self,
        automation_id: AutomationId,
        bucket_key: &str,
        now: DateTime<Utc>,
        window_end: DateTime<Utc>,
    ) -> Result<AutomationBucket> {
        self.increment_or_reset_reactive_bucket_dedup(
            automation_id,
            bucket_key,
            now,
            window_end,
            None,
        )
        .await
    }

    /// Same as [`Self::increment_or_reset_reactive_bucket`], but skips incrementing or resetting
    /// `triggered_at` when `event_id` matches the bucket's `last_event_id`.
    async fn increment_or_reset_reactive_bucket_dedup(
        &self,
        automation_id: AutomationId,
        bucket_key: &str,
        now: DateTime<Utc>,
        window_end: DateTime<Utc>,
        event_id: Option<&str>,
    ) -> Result<AutomationBucket>;

    /// Atomically deduplicates `(automation_id, event_id)`, increments or resets the reactive
    /// bucket window, and marks `triggered_at = now` inside the same database transaction when
    /// the updated count reaches `threshold`. Returns `Ok(true)` iff this event fired the rule.
    #[allow(clippy::too_many_arguments)]
    async fn record_reactive_event_and_maybe_trigger(
        &self,
        automation_id: AutomationId,
        bucket_key: &str,
        event_id: &str,
        now: DateTime<Utc>,
        window_end: DateTime<Utc>,
        threshold: i64,
        dedup_retention_secs: i64,
    ) -> Result<bool> {
        self.record_reactive_with_actions(
            automation_id,
            bucket_key,
            event_id,
            now,
            window_end,
            threshold,
            dedup_retention_secs,
            &[],
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn record_reactive_with_actions(
        &self,
        automation_id: AutomationId,
        bucket_key: &str,
        event_id: &str,
        now: DateTime<Utc>,
        window_end: DateTime<Utc>,
        threshold: i64,
        dedup_retention_secs: i64,
        jobs: &[crate::PendingAction],
    ) -> Result<bool>;

    /// Atomically records `(automation_id, event_id)`, pruning only this rule's stale rows.
    /// Returns `Ok(true)` when the event was not seen within the retention period (minimum 60s).
    async fn claim_automation_event_once(
        &self,
        automation_id: AutomationId,
        event_id: &str,
        now: DateTime<Utc>,
        dedup_retention_secs: i64,
    ) -> Result<bool>;

    /// Records one proactive event and arms or disarms its timer (`None` means disarm).
    /// Returns false on redelivery. SQLite and PostgreSQL commit both writes atomically.
    /// Custom backends should override this compatibility implementation for crash safety.
    async fn record_proactive_event(
        &self,
        automation_id: AutomationId,
        bucket_key: &str,
        event_id: &str,
        now: DateTime<Utc>,
        window_end: Option<DateTime<Utc>>,
        dedup_retention_secs: i64,
    ) -> Result<bool> {
        if !self
            .claim_automation_event_once(automation_id, event_id, now, dedup_retention_secs)
            .await?
        {
            return Ok(false);
        }
        if let Some(window_end) = window_end {
            self.upsert_bucket(&AutomationBucket {
                automation_id,
                bucket_key: bucket_key.to_owned(),
                count: 1,
                window_start: now,
                window_end,
                triggered_at: None,
            })
            .await?;
        } else {
            self.delete_bucket(automation_id, bucket_key).await?;
        }
        Ok(true)
    }

    /// Deletes an automation rule by ID. Returns `true` if removed.
    async fn delete_automation(&self, id: AutomationId) -> Result<bool>;
}

/// Global variables and encrypted secrets persistence.
#[async_trait]
pub trait VariableRepo: Send + Sync {
    /// Creates or updates a variable keyed by `key`.
    async fn upsert_variable(&self, cmd: UpsertVariable) -> Result<Variable>;

    /// Retrieves a variable by `key`.
    async fn get_variable(&self, key: &str) -> Result<Option<Variable>>;

    /// Lists variables ordered by `key`.
    async fn list_variables(&self, pagination: Pagination) -> Result<Vec<Variable>>;

    /// Deletes a variable by `key`. Returns `Ok(true)` if removed, `Ok(false)` otherwise.
    async fn delete_variable(&self, key: &str) -> Result<bool>;
}

/// Visual artifact persistence.
#[async_trait]
pub trait ArtifactRepo: Send + Sync {
    async fn create_artifact(&self, cmd: CreateArtifact) -> Result<Artifact>;
    async fn get_artifact(&self, id: ArtifactId) -> Result<Artifact>;
    async fn list_artifacts(
        &self,
        filter: &ArtifactFilter,
        pagination: Pagination,
    ) -> Result<Vec<Artifact>>;
    async fn delete_artifact(&self, id: ArtifactId) -> Result<bool>;
}

/// Typed Block registry and encrypted Block document persistence.
#[async_trait]
pub trait BlockRepo: Send + Sync {
    async fn upsert_block_type(&self, cmd: UpsertBlockType) -> Result<BlockType>;
    async fn list_custom_block_types(&self) -> Result<Vec<BlockType>>;
    async fn upsert_block_document(&self, cmd: UpsertBlockDocument) -> Result<BlockDocument>;
    async fn get_block_document(
        &self,
        block_type_slug: &str,
        name: &str,
    ) -> Result<Option<BlockDocument>>;
    async fn list_block_documents(
        &self,
        block_type_slug: Option<&str>,
        pagination: Pagination,
    ) -> Result<Vec<BlockDocument>>;
    async fn delete_block_document(&self, block_type_slug: &str, name: &str) -> Result<bool>;
}

/// Workspaces, scoped dynamic API keys, and audit logs persistence.
#[async_trait]
pub trait GovernanceRepo: Send + Sync {
    async fn upsert_workspace(&self, cmd: UpsertWorkspace) -> Result<Workspace>;
    async fn list_workspaces(&self) -> Result<Vec<Workspace>>;
    async fn delete_workspace(&self, name: &str) -> Result<bool>;
    async fn create_api_key(&self, cmd: CreateApiKeyRecord) -> Result<ApiKeyRecord>;
    async fn list_api_keys(&self) -> Result<Vec<ApiKeyRecord>>;
    async fn find_api_key_by_hash(&self, key_hash: &str) -> Result<Option<ApiKeyRecord>>;
    async fn has_active_api_keys(&self) -> Result<bool>;
    /// Returns `true` if any API key row exists (including revoked or expired rows),
    /// ensuring auth does not silently fail open when the last active key expires or is revoked.
    async fn has_any_api_keys(&self) -> Result<bool>;
    async fn revoke_api_key(&self, id: ApiKeyId) -> Result<bool>;
    /// Atomically revokes an API key inside a transaction while preventing revocation of the last
    /// active admin (or last active wildcard `"*"` admin) when `allow_zero_admins` is `false`.
    async fn revoke_api_key_guarded(&self, id: ApiKeyId, allow_zero_admins: bool) -> Result<bool>;
    async fn insert_audit_log(&self, entry: &AuditLogEntry) -> Result<()>;
    async fn list_audit_logs(
        &self,
        filter: &AuditLogFilter,
        pagination: Pagination,
    ) -> Result<Vec<AuditLogEntry>>;
}
