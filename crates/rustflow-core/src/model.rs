//! Domain entities and repository command/query DTOs.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::id::{
    AutomationId, ConcurrencyLimitId, DeploymentId, EventId, FlowId, FlowRunId, LeaseId, TaskRunId,
    WorkPoolId, WorkerId,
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

/// Registered worker polling/streaming from a work pool.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Worker {
    pub id: WorkerId,
    pub work_pool_id: WorkPoolId,
    pub name: String,
    pub status: String,
    pub metadata: serde_json::Value,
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
    RRule {
        rrule: String,
        timezone: String,
    },
}

/// Deployment binding a flow to a work pool, parameters, and schedule.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Deployment {
    pub id: DeploymentId,
    pub flow_id: FlowId,
    pub work_pool_id: Option<WorkPoolId>,
    pub name: String,
    pub schedule: Option<Schedule>,
    pub parameters: serde_json::Value,
    pub paused: bool,
    pub version: i64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Command to create or update a deployment keyed by `(flow_id, name)`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UpsertDeployment {
    pub flow_id: FlowId,
    pub work_pool_id: Option<WorkPoolId>,
    pub name: String,
    pub schedule: Option<Schedule>,
    pub parameters: serde_json::Value,
    pub paused: bool,
}

impl UpsertDeployment {
    #[must_use]
    pub fn new(flow_id: FlowId, name: impl Into<String>) -> Self {
        Self {
            flow_id,
            work_pool_id: None,
            name: name.into(),
            schedule: None,
            parameters: serde_json::Value::Object(serde_json::Map::new()),
            paused: false,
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
    pub parent_task_run_id: Option<TaskRunId>,
    pub root_flow_run_id: Option<FlowRunId>,
    pub name: String,
    pub initial_state: RunState,
    pub parameters: serde_json::Value,
    pub idempotency_key: Option<String>,
}

impl CreateFlowRun {
    #[must_use]
    pub fn new(flow_id: FlowId, name: impl Into<String>, initial_state: RunState) -> Self {
        Self {
            flow_id,
            deployment_id: None,
            work_pool_id: None,
            parent_task_run_id: None,
            root_flow_run_id: None,
            name: name.into(),
            initial_state,
            parameters: serde_json::Value::Object(serde_json::Map::new()),
            idempotency_key: None,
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
    pub work_pool_id: Option<WorkPoolId>,
    pub root_flow_run_id: Option<FlowRunId>,
    pub state_types: Option<Vec<StateType>>,
    pub scheduled_before: Option<DateTime<Utc>>,
}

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
        Self { limit, offset }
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
