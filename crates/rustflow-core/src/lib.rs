//! Core domain model, strongly-typed identifiers, state machine contracts,
//! error types, and layered configuration for `rustflow`.

pub mod config;
pub mod error;
pub mod id;
pub mod model;
pub mod schema;
pub mod state;
pub mod time;

pub use config::{
    LogFormat, MessagingConfig, ObservabilityConfig, RustflowConfig, ServerConfig, ServerRole,
    StorageConfig,
};
pub use error::{Result, RustflowError};
pub use id::{
    AutomationId, ConcurrencyLimitId, DeploymentId, EventId, FlowId, FlowRunId, LeaseId,
    StateTransitionId, TaskRunId, WorkPoolId, WorkQueueId, WorkerId,
};
pub use model::{
    AcquireLeaseOutcome, AcquireLeaseRequest, ActionSpec, ApplyFlowRunState, ApplyTaskRunState,
    Automation, AutomationBucket, CollisionStrategy, ConcurrencyLease, ConcurrencyLimit,
    CreateFlowRun, CreateTaskRun, Deployment, Event, EventFilter, Flow, FlowRun, FlowRunFilter,
    LogEntry, Pagination, ReapLeasesSummary, RegisterWorker, Schedule, TaskRun, TriggerSpec,
    UpsertAutomation, UpsertConcurrencyLimit, UpsertDeployment, UpsertFlow, UpsertVariable,
    UpsertWorkPool, UpsertWorkQueue, Variable, WorkPool, WorkQueue, Worker,
};
pub use schema::{merge_parameters, validate_parameters};
pub use state::{RunKind, RunState, StateTransition, StateType, TransitionDecision};
pub use time::{now_utc, truncate_micros};
