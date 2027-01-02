//! Domain entities and repository command/query DTOs.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::config::Role;
use crate::error::{Result, RustflowError};
use crate::id::{
    ApiKeyId, ArtifactId, AuditLogId, AutomationId, BlockId, ConcurrencyLimitId, DeploymentId,
    EventId, FlowId, FlowRunId, LeaseId, TaskRunId, WorkPoolId, WorkQueueId, WorkerId,
};
use crate::state::{RunState, StateType};

/// Registered workflow definition.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Flow {
    pub id: FlowId,
    pub namespace: String,
    pub name: String,
    pub labels: serde_json::Value,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Command to register or update a flow definition by `(namespace, name)`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UpsertFlow {
    pub namespace: String,
    pub name: String,
    pub labels: serde_json::Value,
}

impl UpsertFlow {
    #[must_use]
    pub fn new(namespace: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            namespace: namespace.into(),
            name: name.into(),
            labels: serde_json::Value::Object(serde_json::Map::new()),
        }
    }

    #[must_use]
    pub fn with_labels(mut self, labels: serde_json::Value) -> Self {
        self.labels = labels;
        self
    }
}

/// Execution infrastructure grouping template and pool metadata.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WorkPool {
    pub id: WorkPoolId,
    pub name: String,
    pub pool_type: String,
    pub base_job_template: serde_json::Value,
    pub paused: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Command to register or update a work pool by `name`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UpsertWorkPool {
    pub name: String,
    pub pool_type: String,
    pub base_job_template: serde_json::Value,
    pub paused: bool,
}

impl UpsertWorkPool {
    /// Pool keys and template shape are shared by both storage backends.
    pub fn validate(&self) -> Result<()> {
        if self.name.trim().is_empty() || self.pool_type.trim().is_empty() {
            return Err(RustflowError::InvalidInput(
                "work pool name and pool_type must not be empty".to_string(),
            ));
        }
        if !self.base_job_template.is_object() {
            return Err(RustflowError::InvalidInput(
                "base_job_template must be a JSON object".to_string(),
            ));
        }
        if crate::gpu::GpuRequest::from_template(&self.base_job_template)?.is_some()
            && !matches!(self.pool_type.as_str(), "process" | "docker")
        {
            return Err(RustflowError::InvalidInput(
                "native GPU pools require process or docker".into(),
            ));
        }
        Ok(())
    }

    #[must_use]
    pub fn new(name: impl Into<String>, pool_type: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            pool_type: pool_type.into(),
            base_job_template: serde_json::Value::Object(serde_json::Map::new()),
            paused: false,
        }
    }
}

/// Priority-ordered, concurrency-bounded queue scoped to a [`WorkPool`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkQueue {
    pub id: WorkQueueId,
    pub work_pool_id: WorkPoolId,
    pub name: String,
    pub priority: i32,
    pub concurrency_limit: Option<i64>,
    pub paused: bool,
    pub description: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Command to create or update a work queue keyed by `(work_pool_id, name)`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpsertWorkQueue {
    pub work_pool_id: WorkPoolId,
    pub name: String,
    pub priority: i32,
    pub concurrency_limit: Option<i64>,
    pub paused: bool,
    pub description: Option<String>,
}

impl UpsertWorkQueue {
    #[must_use]
    pub fn new(work_pool_id: WorkPoolId, name: impl Into<String>) -> Self {
        Self {
            work_pool_id,
            name: name.into(),
            priority: 1,
            concurrency_limit: None,
            paused: false,
            description: None,
        }
    }
}

/// Policy applied when a deployment reaches its `concurrency_limit`.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CollisionStrategy {
    /// Keep the new run scheduled until an active run finishes.
    #[default]
    Enqueue,
    /// Immediately mark the newly created run as cancelled.
    CancelNew,
    /// Cancel oldest active run(s) to make room for the new run.
    CancelOld,
}

impl CollisionStrategy {
    #[must_use]
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Enqueue => "enqueue",
            Self::CancelNew => "cancel_new",
            Self::CancelOld => "cancel_old",
        }
    }
}

impl std::str::FromStr for CollisionStrategy {
    type Err = RustflowError;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "enqueue" => Ok(Self::Enqueue),
            "cancel_new" => Ok(Self::CancelNew),
            "cancel_old" => Ok(Self::CancelOld),
            other => Err(RustflowError::InvalidInput(format!(
                "invalid collision_strategy `{other}` (expected enqueue, cancel_new, or cancel_old)"
            ))),
        }
    }
}

/// Policy applied when a deployment misses scheduled trigger times (e.g. during server downtime).
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MisfirePolicy {
    /// Do not backfill missed triggers; wait for the next future occurrence.
    Skip,
    /// Coalesce missed triggers inside the catch-up window into the single most recent run.
    #[default]
    CatchUpLatest,
    /// Backfill every missed trigger inside the catch-up window (bounded per tick).
    CatchUpAll,
}

impl MisfirePolicy {
    #[must_use]
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Skip => "skip",
            Self::CatchUpLatest => "catch_up_latest",
            Self::CatchUpAll => "catch_up_all",
        }
    }
}

impl std::fmt::Display for MisfirePolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for MisfirePolicy {
    type Err = RustflowError;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "skip" => Ok(Self::Skip),
            "catch_up_latest" => Ok(Self::CatchUpLatest),
            "catch_up_all" => Ok(Self::CatchUpAll),
            other => Err(RustflowError::InvalidInput(format!(
                "invalid misfire_policy `{other}` (expected skip, catch_up_latest, or catch_up_all)"
            ))),
        }
    }
}

/// Recovery action taken by the reaper when an active flow run is orphaned.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrphanRunAction {
    /// Move the run back to `Scheduled` so an available worker can claim it (up to `max_orphan_requeues`).
    #[default]
    Requeue,
    /// Mark the run `Crashed` immediately to release concurrency slots.
    Crash,
}

impl OrphanRunAction {
    #[must_use]
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Requeue => "requeue",
            Self::Crash => "crash",
        }
    }
}

impl std::fmt::Display for OrphanRunAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for OrphanRunAction {
    type Err = RustflowError;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "requeue" => Ok(Self::Requeue),
            "crash" => Ok(Self::Crash),
            other => Err(RustflowError::InvalidInput(format!(
                "invalid orphan run action `{other}` (expected requeue or crash)"
            ))),
        }
    }
}

/// Registered worker polling/streaming from a work pool.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Worker {
    pub id: WorkerId,
    pub work_pool_id: WorkPoolId,
    pub name: String,
    pub status: String,
    pub metadata: serde_json::Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<Uuid>,
    pub last_heartbeat_at: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Command to register or heartbeat-upsert a worker in a work pool.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RegisterWorker {
    pub work_pool_id: WorkPoolId,
    pub name: String,
    pub metadata: serde_json::Value,
}

impl RegisterWorker {
    #[must_use]
    pub fn new(work_pool_id: WorkPoolId, name: impl Into<String>) -> Self {
        Self {
            work_pool_id,
            name: name.into(),
            metadata: serde_json::Value::Object(serde_json::Map::new()),
        }
    }
}

/// Schedule specification attached to a deployment.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Schedule {
    Cron {
        expression: String,
        timezone: String,
    },
    Interval {
        seconds: u64,
        anchor_time: Option<DateTime<Utc>>,
    },
    #[serde(rename = "rrule", alias = "r_rule")]
    RRule { rrule: String, timezone: String },
}

/// Declarative code-retrieval step executed by Python runner before importing a deployment entrypoint.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PullStep {
    GitClone {
        repository: String,
        #[serde(default)]
        branch: Option<String>,
        #[serde(default)]
        commit: Option<String>,
        #[serde(default)]
        directory: Option<String>,
        #[serde(default)]
        credentials_block: Option<String>,
    },
    S3Pull {
        #[serde(default)]
        bucket: Option<String>,
        #[serde(default)]
        prefix: String,
        #[serde(default)]
        s3_bucket_block: Option<String>,
        #[serde(default)]
        credentials_block: Option<String>,
        #[serde(default)]
        directory: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_bytes: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_files: Option<u64>,
    },
    HttpArchive {
        url: String,
        #[serde(default)]
        credentials_block: Option<String>,
        #[serde(default)]
        directory: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_bytes: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_files: Option<u64>,
    },
    SetWorkingDirectory {
        directory: String,
    },
}

impl PullStep {
    /// Maximum downloaded bytes per HTTP or S3 step, across all S3 pages.
    pub const MAX_BYTES: u64 = 100 * 1024 * 1024;
    /// Maximum archive entries or S3 files per step.
    pub const MAX_FILES: u64 = 10_000;

    fn validate(&self, index: usize) -> Result<()> {
        let invalid =
            |message: &str| RustflowError::InvalidInput(format!("pull_steps[{index}] {message}"));
        let (max_bytes, max_files) = match self {
            Self::GitClone { repository, .. } => {
                if repository.trim().is_empty() {
                    return Err(invalid("requires a repository"));
                }
                return Ok(());
            }
            Self::SetWorkingDirectory { directory } => {
                if directory.trim().is_empty() {
                    return Err(invalid("requires a directory"));
                }
                return Ok(());
            }
            Self::S3Pull {
                bucket,
                s3_bucket_block,
                max_bytes,
                max_files,
                ..
            } => {
                if [bucket, s3_bucket_block]
                    .iter()
                    .all(|s| s.as_deref().is_none_or(|v| v.trim().is_empty()))
                {
                    return Err(invalid("requires a bucket or s3_bucket_block"));
                }
                (max_bytes, max_files)
            }
            Self::HttpArchive {
                url,
                max_bytes,
                max_files,
                ..
            } => {
                // A syntax check only. The runner enforces its network policy at download time.
                let valid = url.trim().parse::<http::Uri>().is_ok_and(|uri| {
                    matches!(uri.scheme_str(), Some("http" | "https"))
                        && uri.authority().is_some_and(|authority| {
                            // port_u16() returns None for both a missing and a malformed port.
                            let host = authority.host();
                            let host_port =
                                authority.as_str().rsplit('@').next().unwrap_or_default();
                            !host.is_empty()
                                && (host_port == host
                                    || authority.port_u16().is_some_and(|port| port > 0))
                        })
                });
                if !valid {
                    return Err(invalid("requires an HTTP(S) URL with a host"));
                }
                (max_bytes, max_files)
            }
        };
        for (field, value, limit) in [
            ("max_bytes", max_bytes, Self::MAX_BYTES),
            ("max_files", max_files, Self::MAX_FILES),
        ] {
            if value.is_some_and(|n| !(1..=limit).contains(&n)) {
                return Err(RustflowError::InvalidInput(format!(
                    "pull_steps[{index}].{field} must be within 1..={limit}"
                )));
            }
        }
        Ok(())
    }
}

/// Deployment binding a flow to a work pool, parameters, and schedule(s).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Deployment {
    pub id: DeploymentId,
    pub flow_id: FlowId,
    pub work_pool_id: Option<WorkPoolId>,
    #[serde(default)]
    pub work_queue_id: Option<WorkQueueId>,
    pub name: String,
    pub schedule: Option<Schedule>,
    #[serde(default)]
    pub schedules: Vec<Schedule>,
    pub parameters: serde_json::Value,
    #[serde(default = "default_empty_object")]
    pub parameter_schema: serde_json::Value,
    #[serde(default)]
    pub concurrency_limit: Option<i64>,
    #[serde(default)]
    pub collision_strategy: CollisionStrategy,
    #[serde(default)]
    pub misfire_policy: MisfirePolicy,
    #[serde(default)]
    pub catchup_window_secs: Option<i64>,
    #[serde(default)]
    pub late_run_expiration_secs: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule_resumed_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub entrypoint: Option<String>,
    #[serde(default)]
    pub working_dir: Option<String>,
    #[serde(default)]
    pub pull_steps: Vec<PullStep>,
    pub paused: bool,
    pub version: i64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl Deployment {
    /// Returns active schedules, preferring `schedules` and falling back to legacy `schedule`.
    #[must_use]
    pub fn effective_schedules(&self) -> Vec<Schedule> {
        self.effective_schedules_ref().to_vec()
    }

    /// Borrows the configured rules, including a legacy single schedule if present.
    #[must_use]
    pub fn effective_schedules_ref(&self) -> &[Schedule] {
        if self.schedules.is_empty() {
            self.schedule.as_slice()
        } else {
            &self.schedules
        }
    }
}

/// Command to create or update a deployment keyed by `(flow_id, name)`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UpsertDeployment {
    pub flow_id: FlowId,
    pub work_pool_id: Option<WorkPoolId>,
    #[serde(default)]
    pub work_queue_id: Option<WorkQueueId>,
    pub name: String,
    pub schedule: Option<Schedule>,
    #[serde(default)]
    pub schedules: Vec<Schedule>,
    pub parameters: serde_json::Value,
    #[serde(default = "default_empty_object")]
    pub parameter_schema: serde_json::Value,
    #[serde(default)]
    pub concurrency_limit: Option<i64>,
    #[serde(default)]
    pub collision_strategy: CollisionStrategy,
    #[serde(default)]
    pub misfire_policy: MisfirePolicy,
    #[serde(default)]
    pub catchup_window_secs: Option<i64>,
    #[serde(default)]
    pub late_run_expiration_secs: Option<i64>,
    #[serde(default)]
    pub entrypoint: Option<String>,
    #[serde(default)]
    pub working_dir: Option<String>,
    #[serde(default)]
    pub pull_steps: Vec<PullStep>,
    pub paused: bool,
}

impl UpsertDeployment {
    #[must_use]
    pub fn new(flow_id: FlowId, name: impl Into<String>) -> Self {
        Self {
            flow_id,
            work_pool_id: None,
            work_queue_id: None,
            name: name.into(),
            schedule: None,
            schedules: Vec::new(),
            parameters: serde_json::Value::Object(serde_json::Map::new()),
            parameter_schema: serde_json::Value::Object(serde_json::Map::new()),
            concurrency_limit: None,
            collision_strategy: CollisionStrategy::Enqueue,
            misfire_policy: MisfirePolicy::CatchUpLatest,
            catchup_window_secs: None,
            late_run_expiration_secs: None,
            entrypoint: None,
            working_dir: None,
            pull_steps: Vec::new(),
            paused: false,
        }
    }

    /// Validate both storage backends' deployment invariants before any write.
    pub fn validate(&self) -> Result<()> {
        if self.name.trim().is_empty() {
            return Err(RustflowError::InvalidInput(
                "deployment name must not be empty".to_string(),
            ));
        }
        if !self.parameter_schema.is_null() && !self.parameter_schema.is_object() {
            return Err(RustflowError::InvalidInput(
                "parameter_schema must be a JSON object".to_string(),
            ));
        }
        if self.concurrency_limit.is_some_and(|n| n < 1) {
            return Err(RustflowError::InvalidInput(
                "deployment concurrency_limit must be >= 1".to_string(),
            ));
        }
        for (field, value) in [
            ("catchup_window_secs", self.catchup_window_secs),
            ("late_run_expiration_secs", self.late_run_expiration_secs),
        ] {
            if value.is_some_and(|n| !(0..=MAX_SCHEDULE_WINDOW_SECS).contains(&n)) {
                return Err(RustflowError::InvalidInput(format!(
                    "deployment {field} must be within 0..={MAX_SCHEDULE_WINDOW_SECS}"
                )));
            }
        }
        for (index, step) in self.pull_steps.iter().enumerate() {
            step.validate(index)?;
        }
        // Only scheduled runs must be executable without caller-supplied overrides.
        // Paused deployments can be saved as drafts until their next activation.
        let schema = if !self.paused && (self.schedule.is_some() || !self.schedules.is_empty()) {
            &self.parameter_schema
        } else {
            &serde_json::Value::Null
        };
        crate::validate_run_parameters(schema, &self.parameters)
    }

    /// Returns normalized schedules list, preferring `schedules` and falling back to `schedule`.
    #[must_use]
    pub fn normalized_schedules(&self) -> Vec<Schedule> {
        if !self.schedules.is_empty() {
            self.schedules.clone()
        } else {
            self.schedule.iter().cloned().collect()
        }
    }
}

/// Persisted flow execution instance.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FlowRun {
    pub id: FlowRunId,
    pub flow_id: FlowId,
    pub deployment_id: Option<DeploymentId>,
    pub work_pool_id: Option<WorkPoolId>,
    #[serde(default)]
    pub work_queue_id: Option<WorkQueueId>,
    #[serde(default)]
    pub worker_id: Option<WorkerId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_session_id: Option<Uuid>,
    #[serde(default)]
    pub orphan_requeue_count: u32,
    #[serde(default)]
    pub skip_late_expiration: bool,
    pub parent_task_run_id: Option<TaskRunId>,
    pub root_flow_run_id: Option<FlowRunId>,
    pub name: String,
    pub state_type: StateType,
    pub state_name: String,
    pub state_message: Option<String>,
    pub state_data_ref: Option<String>,
    pub state_details: serde_json::Value,
    pub parameters: serde_json::Value,
    pub idempotency_key: Option<String>,
    pub scheduled_start_time: Option<DateTime<Utc>>,
    pub start_time: Option<DateTime<Utc>>,
    pub end_time: Option<DateTime<Utc>>,
    pub version: i64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Command to create a new flow run (idempotent when `idempotency_key` matches an existing run).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CreateFlowRun {
    pub flow_id: FlowId,
    pub deployment_id: Option<DeploymentId>,
    pub work_pool_id: Option<WorkPoolId>,
    #[serde(default)]
    pub work_queue_id: Option<WorkQueueId>,
    pub parent_task_run_id: Option<TaskRunId>,
    pub root_flow_run_id: Option<FlowRunId>,
    pub name: String,
    pub initial_state: RunState,
    pub parameters: serde_json::Value,
    pub idempotency_key: Option<String>,
    #[serde(default)]
    pub skip_late_expiration: bool,
}

impl CreateFlowRun {
    #[must_use]
    pub fn new(flow_id: FlowId, name: impl Into<String>, initial_state: RunState) -> Self {
        Self {
            flow_id,
            deployment_id: None,
            work_pool_id: None,
            work_queue_id: None,
            parent_task_run_id: None,
            root_flow_run_id: None,
            name: name.into(),
            initial_state,
            parameters: serde_json::Value::Object(serde_json::Map::new()),
            idempotency_key: None,
            skip_late_expiration: false,
        }
    }
}

/// Atomic CAS command to transition a flow run to a new state.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ApplyFlowRunState {
    pub flow_run_id: FlowRunId,
    pub expected_version: i64,
    pub state: RunState,
    pub reason: Option<String>,
}

/// Dynamic filter criteria for querying flow runs.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct FlowRunFilter {
    pub flow_id: Option<FlowId>,
    #[serde(default)]
    pub deployment_id: Option<DeploymentId>,
    pub work_pool_id: Option<WorkPoolId>,
    #[serde(default)]
    pub work_queue_id: Option<WorkQueueId>,
    pub root_flow_run_id: Option<FlowRunId>,
    pub state_types: Option<Vec<StateType>>,
    pub scheduled_before: Option<DateTime<Utc>>,
}

pub const MAX_PAGE_LIMIT: u32 = 1_000;

/// Offset-based pagination parameters.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pagination {
    pub limit: u32,
    pub offset: u32,
}

impl Default for Pagination {
    fn default() -> Self {
        Self {
            limit: 50,
            offset: 0,
        }
    }
}

impl Pagination {
    #[must_use]
    pub const fn new(limit: u32, offset: u32) -> Self {
        let clamped = if limit < 1 {
            1
        } else if limit > MAX_PAGE_LIMIT {
            MAX_PAGE_LIMIT
        } else {
            limit
        };
        Self {
            limit: clamped,
            offset,
        }
    }
}

/// Persisted task execution instance inside a flow run.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskRun {
    pub id: TaskRunId,
    pub flow_run_id: FlowRunId,
    pub task_key: String,
    pub name: String,
    pub cache_key: Option<String>,
    #[serde(default)]
    pub upstream_task_run_ids: Vec<TaskRunId>,
    pub state_type: StateType,
    pub state_name: String,
    pub state_message: Option<String>,
    pub state_data_ref: Option<String>,
    pub state_details: serde_json::Value,
    pub attempt: i32,
    pub start_time: Option<DateTime<Utc>>,
    pub end_time: Option<DateTime<Utc>>,
    pub version: i64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Command to create a task run belonging to a flow run.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CreateTaskRun {
    pub flow_run_id: FlowRunId,
    pub task_key: String,
    pub name: String,
    pub cache_key: Option<String>,
    #[serde(default)]
    pub upstream_task_run_ids: Vec<TaskRunId>,
    pub initial_state: RunState,
    pub attempt: i32,
}

impl CreateTaskRun {
    #[must_use]
    pub fn new(
        flow_run_id: FlowRunId,
        task_key: impl Into<String>,
        name: impl Into<String>,
        initial_state: RunState,
    ) -> Self {
        Self {
            flow_run_id,
            task_key: task_key.into(),
            name: name.into(),
            cache_key: None,
            upstream_task_run_ids: Vec::new(),
            initial_state,
            attempt: 1,
        }
    }
}

/// Atomic CAS command to transition a task run to a new state.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ApplyTaskRunState {
    pub task_run_id: TaskRunId,
    pub expected_version: i64,
    pub state: RunState,
    pub reason: Option<String>,
    pub attempt: Option<i32>,
}

/// Named global concurrency limit with optional token-bucket decay rate.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ConcurrencyLimit {
    pub id: ConcurrencyLimitId,
    pub tag: String,
    pub max_slots: i64,
    pub active_slots: i64,
    pub slot_decay_per_second: f64,
    pub active: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Command to create or update a concurrency limit by `tag`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UpsertConcurrencyLimit {
    pub tag: String,
    pub max_slots: i64,
    pub slot_decay_per_second: f64,
    pub active: bool,
}

impl UpsertConcurrencyLimit {
    #[must_use]
    pub fn new(tag: impl Into<String>, max_slots: i64) -> Self {
        Self {
            tag: tag.into(),
            max_slots,
            slot_decay_per_second: 0.0,
            active: true,
        }
    }
}

/// TTL-bound lease holding slots against a concurrency limit.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConcurrencyLease {
    pub id: LeaseId,
    pub limit_id: ConcurrencyLimitId,
    pub holder_id: String,
    pub slots: i64,
    pub acquired_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

/// Request to atomically acquire concurrency slots.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AcquireLeaseRequest {
    pub tag: String,
    pub holder_id: String,
    pub slots: i64,
    pub ttl_ms: i64,
}

/// Outcome of attempting to acquire a concurrency lease.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum AcquireLeaseOutcome {
    Acquired(ConcurrencyLease),
    Exhausted { active_slots: i64, max_slots: i64 },
    Inactive,
    NotFound,
}

/// Summary returned when expired leases are reaped.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReapLeasesSummary {
    pub reaped_leases: u64,
    pub released_slots: i64,
}

/// Domain event recorded for automations and observability.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Event {
    pub id: EventId,
    pub name: String,
    pub resource_id: String,
    pub resource_kind: String,
    pub payload: serde_json::Value,
    pub occurred_at: DateTime<Utc>,
    pub received_at: DateTime<Utc>,
}

/// Dynamic filter criteria for querying persisted events.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventFilter {
    pub name_prefix: Option<String>,
    pub resource_kind: Option<String>,
    pub resource_id: Option<String>,
    pub occurred_after: Option<DateTime<Utc>>,
    pub occurred_before: Option<DateTime<Utc>>,
}

const fn default_threshold() -> i64 {
    1
}

fn default_empty_object() -> serde_json::Value {
    serde_json::Value::Object(serde_json::Map::new())
}

/// Automation trigger definition (reactive threshold or proactive expectation timer).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TriggerSpec {
    Reactive {
        event_name_prefix: String,
        #[serde(default)]
        resource_kind: Option<String>,
        #[serde(default)]
        resource_id: Option<String>,
        #[serde(default = "default_threshold")]
        threshold: i64,
        within_ms: u64,
        #[serde(default)]
        group_by_resource: bool,
    },
    Proactive {
        after_event_prefix: String,
        expect_event_prefix: String,
        #[serde(default)]
        resource_kind: Option<String>,
        within_ms: u64,
    },
}

/// Maximum allowed trigger evaluation window (`within_ms`): 365 days.
pub const MAX_TRIGGER_WITHIN_MS: u64 = 365 * 24 * 60 * 60 * 1_000;

/// Maximum allowed scheduler/reaper window in seconds: 10 years.
pub const MAX_SCHEDULE_WINDOW_SECS: i64 = 365 * 24 * 60 * 60 * 10;

/// Maximum allowed concurrency lease TTL extension in milliseconds: 30 days.
pub const MAX_LEASE_TTL_MS: i64 = 30 * 24 * 60 * 60 * 1_000;

impl TriggerSpec {
    /// Validates trigger invariants before persisting or evaluating an automation.
    pub fn validate(&self) -> Result<()> {
        match self {
            Self::Reactive {
                event_name_prefix,
                threshold,
                within_ms,
                ..
            } => {
                if event_name_prefix.trim().is_empty() {
                    return Err(RustflowError::InvalidInput(
                        "reactive trigger event_name_prefix must not be empty".to_string(),
                    ));
                }
                if *threshold < 1 {
                    return Err(RustflowError::InvalidInput(
                        "reactive trigger threshold must be >= 1".to_string(),
                    ));
                }
                if *within_ms < 1 {
                    return Err(RustflowError::InvalidInput(
                        "reactive trigger within_ms must be >= 1".to_string(),
                    ));
                }
                if *within_ms > MAX_TRIGGER_WITHIN_MS {
                    return Err(RustflowError::InvalidInput(format!(
                        "reactive trigger within_ms must be <= {MAX_TRIGGER_WITHIN_MS}"
                    )));
                }
                Ok(())
            }
            Self::Proactive {
                after_event_prefix,
                expect_event_prefix,
                within_ms,
                ..
            } => {
                if after_event_prefix.trim().is_empty() {
                    return Err(RustflowError::InvalidInput(
                        "proactive trigger after_event_prefix must not be empty".to_string(),
                    ));
                }
                if expect_event_prefix.trim().is_empty() {
                    return Err(RustflowError::InvalidInput(
                        "proactive trigger expect_event_prefix must not be empty".to_string(),
                    ));
                }
                if *within_ms < 1 {
                    return Err(RustflowError::InvalidInput(
                        "proactive trigger within_ms must be >= 1".to_string(),
                    ));
                }
                if *within_ms > MAX_TRIGGER_WITHIN_MS {
                    return Err(RustflowError::InvalidInput(format!(
                        "proactive trigger within_ms must be <= {MAX_TRIGGER_WITHIN_MS}"
                    )));
                }
                Ok(())
            }
        }
    }
}

/// Action executed when an automation trigger fires.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ActionSpec {
    TriggerDeployment {
        deployment_id: DeploymentId,
        #[serde(default = "default_empty_object")]
        parameters: serde_json::Value,
        #[serde(default)]
        name_prefix: Option<String>,
    },
    CancelFlowRun {
        #[serde(default)]
        flow_run_id: Option<FlowRunId>,
        #[serde(default)]
        reason: Option<String>,
    },
    Webhook {
        url: String,
        #[serde(default)]
        headers: HashMap<String, String>,
    },
    LogAlert {
        level: String,
        message: String,
    },
}

/// Reactive or proactive automation rule definition.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Automation {
    pub id: AutomationId,
    pub name: String,
    pub enabled: bool,
    pub trigger_spec: serde_json::Value,
    pub actions_spec: serde_json::Value,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Command to create or update an automation rule keyed by `name`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UpsertAutomation {
    pub name: String,
    pub enabled: bool,
    pub trigger: TriggerSpec,
    pub actions: Vec<ActionSpec>,
}

/// Persisted sliding-window counter or proactive expectation timer bucket.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AutomationBucket {
    pub automation_id: AutomationId,
    pub bucket_key: String,
    pub count: i64,
    pub window_start: DateTime<Utc>,
    pub window_end: DateTime<Utc>,
    pub triggered_at: Option<DateTime<Utc>>,
}

/// Structured execution log entry.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LogEntry {
    pub id: Uuid,
    pub flow_run_id: Option<FlowRunId>,
    pub task_run_id: Option<TaskRunId>,
    pub level: String,
    pub message: String,
    pub logger_name: String,
    pub timestamp: DateTime<Utc>,
}

/// Dynamic filter criteria for cross-run log search.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogFilter {
    pub flow_run_id: Option<FlowRunId>,
    pub task_run_id: Option<TaskRunId>,
    pub level: Option<String>,
    pub search: Option<String>,
    pub since: Option<DateTime<Utc>>,
    pub until: Option<DateTime<Utc>>,
}

/// Kind of visual artifact attached to a flow or task run.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactKind {
    Markdown,
    Table,
    Link,
    Progress,
    Json,
}

impl ArtifactKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Markdown => "markdown",
            Self::Table => "table",
            Self::Link => "link",
            Self::Progress => "progress",
            Self::Json => "json",
        }
    }
}

impl std::str::FromStr for ArtifactKind {
    type Err = RustflowError;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "markdown" => Ok(Self::Markdown),
            "table" => Ok(Self::Table),
            "link" => Ok(Self::Link),
            "progress" => Ok(Self::Progress),
            "json" => Ok(Self::Json),
            other => Err(RustflowError::InvalidInput(format!(
                "invalid artifact kind `{other}` (expected markdown, table, link, progress, or json)"
            ))),
        }
    }
}

/// Persisted visual artifact produced by a flow or task run.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Artifact {
    pub id: ArtifactId,
    pub key: Option<String>,
    pub kind: ArtifactKind,
    pub flow_run_id: Option<FlowRunId>,
    pub task_run_id: Option<TaskRunId>,
    pub description: Option<String>,
    pub data: serde_json::Value,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Command to create an artifact.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CreateArtifact {
    pub key: Option<String>,
    pub kind: ArtifactKind,
    pub flow_run_id: Option<FlowRunId>,
    pub task_run_id: Option<TaskRunId>,
    pub description: Option<String>,
    pub data: serde_json::Value,
}

/// Dynamic filter criteria for querying artifacts.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactFilter {
    pub flow_run_id: Option<FlowRunId>,
    pub task_run_id: Option<TaskRunId>,
    pub key: Option<String>,
    pub kind: Option<ArtifactKind>,
}

/// Schema definition for a typed Block.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BlockType {
    pub slug: String,
    pub display_name: String,
    pub description: Option<String>,
    pub schema: serde_json::Value,
    #[serde(default)]
    pub secret_fields: Vec<String>,
    #[serde(default)]
    pub builtin: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Command to register or update a custom Block type.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UpsertBlockType {
    pub slug: String,
    pub display_name: String,
    pub description: Option<String>,
    pub schema: serde_json::Value,
    #[serde(default)]
    pub secret_fields: Vec<String>,
}

/// Persisted typed Block document (secret fields encrypted at rest when `secret_key` is set).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BlockDocument {
    pub id: BlockId,
    pub block_type_slug: String,
    pub name: String,
    pub data: serde_json::Value,
    pub description: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Command to upsert a typed Block document keyed by `(block_type_slug, name)`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UpsertBlockDocument {
    pub block_type_slug: String,
    pub name: String,
    pub data: serde_json::Value,
    pub description: Option<String>,
}

/// Logical workspace for RBAC scope isolation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Workspace {
    pub name: String,
    pub description: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Command to create or update a workspace.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpsertWorkspace {
    pub name: String,
    pub description: Option<String>,
}

/// Persisted scoped API key metadata (never stores plaintext secret).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApiKeyRecord {
    pub id: ApiKeyId,
    pub name: String,
    pub key_prefix: String,
    #[serde(skip_serializing)]
    pub key_hash: String,
    pub role: Role,
    pub workspace: String,
    pub revoked: bool,
    pub created_at: DateTime<Utc>,
    pub expires_at: Option<DateTime<Utc>>,
}

/// Command to persist a hashed API key record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateApiKeyRecord {
    pub name: String,
    pub key_prefix: String,
    pub key_hash: String,
    pub role: Role,
    pub workspace: String,
    pub expires_at: Option<DateTime<Utc>>,
}

/// Immutable security & mutation audit record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditLogEntry {
    pub id: AuditLogId,
    pub actor: String,
    pub role: String,
    pub workspace: String,
    pub method: String,
    pub path: String,
    pub status_code: i32,
    pub resource_kind: Option<String>,
    pub resource_id: Option<String>,
    pub detail: Option<String>,
    pub occurred_at: DateTime<Utc>,
}

/// Dynamic filter criteria for querying audit logs.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditLogFilter {
    pub actor: Option<String>,
    pub workspace: Option<String>,
    pub method: Option<String>,
    pub since: Option<DateTime<Utc>>,
    pub until: Option<DateTime<Utc>>,
}

/// Global variable or encrypted secret entry.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Variable {
    pub key: String,
    pub value: serde_json::Value,
    pub is_secret: bool,
    pub description: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Command to create or update a variable keyed by `key`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UpsertVariable {
    pub key: String,
    pub value: serde_json::Value,
    pub is_secret: bool,
    pub description: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn rrule_accepts_historical_spelling_and_serializes_the_public_kind() {
        let public = json!({"kind":"rrule","rrule":"FREQ=DAILY","timezone":"UTC"});
        for kind in ["rrule", "r_rule"] {
            let mut input = public.clone();
            input["kind"] = json!(kind);
            let schedule: Schedule = serde_json::from_value(input).unwrap();
            assert_eq!(serde_json::to_value(schedule).unwrap(), public);
        }
    }

    #[test]
    fn pull_urls_require_a_host_and_valid_port_without_resolving_it() {
        for (url, valid) in [
            ("https://example.org/get?ref=v1%2Fsrc", true),
            ("http://localhost:8080/v1", true),
            ("https://[::1]/code", true),
            ("https://[2001:db8::1]:443/code", true),
            ("https:///archive", false),
            ("file:///home/job", false),
            ("http://host:0/code", false),
            ("http://host:65536/code", false),
            ("http://host:notaport/code", false),
        ] {
            let step: PullStep =
                serde_json::from_value(json!({"kind":"http_archive","url":url})).unwrap();
            assert_eq!(step.validate(0).is_ok(), valid, "{url}");
        }
    }

    #[test]
    fn pull_limits_round_trip_without_changing_legacy_steps() {
        for mut input in [
            json!({"kind":"s3_pull","bucket":"data"}),
            json!({"kind":"http_archive","url":"https://example.org/source.zip"}),
        ] {
            let legacy: PullStep = serde_json::from_value(input.clone()).unwrap();
            let value = serde_json::to_value(legacy).unwrap();
            assert!(value.get("max_bytes").is_none() && value.get("max_files").is_none());
            for (field, ceiling) in [
                ("max_bytes", PullStep::MAX_BYTES),
                ("max_files", PullStep::MAX_FILES),
            ] {
                for n in [0, 1, ceiling, ceiling + 1] {
                    input[field] = json!(n);
                    let step: PullStep = serde_json::from_value(input.clone()).unwrap();
                    assert_eq!(serde_json::to_value(&step).unwrap()[field], n);
                    let mut cmd = UpsertDeployment::new(FlowId::new(), "test");
                    cmd.pull_steps.push(step);
                    assert_eq!(cmd.validate().is_ok(), (1..=ceiling).contains(&n));
                }
                for invalid in [json!(-1), json!(true), json!(0.5), json!("10")] {
                    input[field] = invalid;
                    assert!(serde_json::from_value::<PullStep>(input.clone()).is_err());
                }
                input[field] = serde_json::Value::Null;
            }
        }
    }

    #[test]
    fn trigger_spec_serde_and_validation() {
        let reactive = TriggerSpec::Reactive {
            event_name_prefix: "rustflow.flow-run.failed".to_string(),
            resource_kind: Some("flow_run".to_string()),
            resource_id: None,
            threshold: 2,
            within_ms: 10_000,
            group_by_resource: true,
        };
        assert!(reactive.validate().is_ok());
        let encoded = serde_json::to_string(&reactive).expect("serialize reactive");
        let decoded: TriggerSpec = serde_json::from_str(&encoded).expect("deserialize reactive");
        assert_eq!(decoded, reactive);

        let proactive = TriggerSpec::Proactive {
            after_event_prefix: "rustflow.flow-run.running".to_string(),
            expect_event_prefix: "rustflow.flow-run.completed".to_string(),
            resource_kind: Some("flow_run".to_string()),
            within_ms: 5_000,
        };
        assert!(proactive.validate().is_ok());
        let encoded = serde_json::to_string(&proactive).expect("serialize proactive");
        let decoded: TriggerSpec = serde_json::from_str(&encoded).expect("deserialize proactive");
        assert_eq!(decoded, proactive);

        let bad_reactive = TriggerSpec::Reactive {
            event_name_prefix: "rustflow.x".to_string(),
            resource_kind: None,
            resource_id: None,
            threshold: 0,
            within_ms: 1000,
            group_by_resource: false,
        };
        assert!(bad_reactive.validate().is_err());

        let bad_proactive = TriggerSpec::Proactive {
            after_event_prefix: String::new(),
            expect_event_prefix: "ok".to_string(),
            resource_kind: None,
            within_ms: 1000,
        };
        assert!(bad_proactive.validate().is_err());

        let too_large_reactive = TriggerSpec::Reactive {
            event_name_prefix: "rustflow.x".to_string(),
            resource_kind: None,
            resource_id: None,
            threshold: 1,
            within_ms: MAX_TRIGGER_WITHIN_MS + 1,
            group_by_resource: false,
        };
        assert!(too_large_reactive.validate().is_err());

        let max_u64_proactive = TriggerSpec::Proactive {
            after_event_prefix: "a".to_string(),
            expect_event_prefix: "b".to_string(),
            resource_kind: None,
            within_ms: u64::MAX,
        };
        assert!(max_u64_proactive.validate().is_err());
    }

    #[test]
    fn action_spec_and_event_filter_serde_roundtrip() {
        let dep_id = DeploymentId::new();
        let actions = vec![
            ActionSpec::TriggerDeployment {
                deployment_id: dep_id,
                parameters: json!({ "retry": true }),
                name_prefix: Some("auto".to_string()),
            },
            ActionSpec::CancelFlowRun {
                flow_run_id: None,
                reason: Some("sla exceeded".to_string()),
            },
            ActionSpec::Webhook {
                url: "http://127.0.0.1:8080/hook".to_string(),
                headers: HashMap::from([("x-token".to_string(), "abc".to_string())]),
            },
            ActionSpec::LogAlert {
                level: "warn".to_string(),
                message: "threshold reached".to_string(),
            },
        ];

        let encoded = serde_json::to_string(&actions).expect("serialize actions");
        let decoded: Vec<ActionSpec> = serde_json::from_str(&encoded).expect("deserialize actions");
        assert_eq!(decoded, actions);

        let filter = EventFilter {
            name_prefix: Some("custom.".to_string()),
            resource_kind: Some("order".to_string()),
            resource_id: Some("ord-1".to_string()),
            occurred_after: None,
            occurred_before: None,
        };
        let encoded_filter = serde_json::to_string(&filter).expect("serialize filter");
        let decoded_filter: EventFilter =
            serde_json::from_str(&encoded_filter).expect("deserialize filter");
        assert_eq!(decoded_filter, filter);
    }

    #[test]
    fn pagination_clamps_to_bounds() {
        assert_eq!(Pagination::new(0, 5).limit, 1);
        assert_eq!(Pagination::new(0, 5).offset, 5);
        assert_eq!(Pagination::new(50, 10).limit, 50);
        assert_eq!(Pagination::new(u32::MAX, 0).limit, MAX_PAGE_LIMIT);
    }
}
