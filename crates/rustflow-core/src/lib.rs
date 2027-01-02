//! Core domain model, strongly-typed identifiers, state machine contracts,
//! error types, and layered configuration for `rustflow`.

pub mod blocks;
pub mod config;
pub mod dag;
pub mod error;
pub mod gpu;
pub mod id;
pub mod model;
pub mod schema;
pub mod state;
pub mod time;

pub use blocks::{builtin_block_types, mask_block_data};
pub use config::{
    BasicUserConfig, LogFormat, MessagingConfig, ObservabilityConfig, ReaperSettings, Role,
    RustflowConfig, SchedulerSettings, ScopedApiKeyConfig, ServerConfig, ServerRole, StorageConfig,
};
pub use dag::DagScheduler;
pub use error::{Result, RustflowError};
pub use id::{
    ApiKeyId, ArtifactId, AuditLogId, AutomationId, BlockId, ConcurrencyLimitId, DeploymentId,
    EventId, FlowId, FlowRunId, LeaseId, StateTransitionId, TaskRunId, WorkPoolId, WorkQueueId,
    WorkerId,
};
pub use model::{
    AcquireLeaseOutcome, AcquireLeaseRequest, ActionSpec, ApiKeyRecord, ApplyFlowRunState,
    ApplyTaskRunState, Artifact, ArtifactFilter, ArtifactKind, AuditLogEntry, AuditLogFilter,
    Automation, AutomationBucket, BlockDocument, BlockType, CollisionStrategy, ConcurrencyLease,
    ConcurrencyLimit, CreateApiKeyRecord, CreateArtifact, CreateFlowRun, CreateTaskRun, Deployment,
    Event, EventFilter, Flow, FlowRun, FlowRunFilter, LogEntry, LogFilter, MAX_LEASE_TTL_MS,
    MAX_PAGE_LIMIT, MAX_SCHEDULE_WINDOW_SECS, MAX_TRIGGER_WITHIN_MS, MisfirePolicy,
    OrphanRunAction, Pagination, PullStep, ReapLeasesSummary, RegisterWorker, Schedule, TaskRun,
    TriggerSpec, UpsertAutomation, UpsertBlockDocument, UpsertBlockType, UpsertConcurrencyLimit,
    UpsertDeployment, UpsertFlow, UpsertVariable, UpsertWorkPool, UpsertWorkQueue, UpsertWorkspace,
    Variable, WorkPool, WorkQueue, Worker, Workspace,
};
pub use schema::{merge_parameters, validate_parameters, validate_run_parameters};
pub use state::{RunKind, RunState, StateTransition, StateType, TransitionDecision};
pub use time::{now_utc, truncate_micros};
