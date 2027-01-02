//! Dual-engine storage abstraction (`SQLite` + `PostgreSQL`) for `rustflow`.
//!
//! Repository traits expose atomic domain primitives rather than generic CRUD
//! so each backend can use its idiomatic concurrency controls:
//! - SQLite: physical read/write pool split (`WAL`, single-connection writer).
//! - PostgreSQL: row-level locking and `SELECT ... FOR UPDATE SKIP LOCKED`.

mod activity;
pub use activity::{HistoryScope, RunActivity};
mod checkpoints;
mod waits;
pub use checkpoints::{Checkpoint, CheckpointInfo, CheckpointRepo};
pub use waits::{
    WaitInfo, WaitKind, WaitOutcome, WaitRecord, WaitRepo, WaitSpec, WaitStatus, WaitSummary,
};
mod collision;
mod delivery;
pub use delivery::{DeadLetter, ReplayRequest};
pub use delivery::{DeliveryJob, DeliveryRepo, Lane, QueueDepth};
pub use delivery::{PendingAction, TransitionOrigin};
pub mod factory;
mod gpu;
pub use gpu::{GpuLease, GpuOwner, GpuRepo};
mod lease_policy;
mod migrations;
mod overview;
pub mod postgres;
pub mod query;
mod schedules;
pub mod sqlite;
pub mod traits;

pub use collision::{DeploymentRunPlan, ScheduledTrigger, SupersededRun, plan_deployment_run};
pub use factory::open_storage;
pub use overview::{Overview, WorkPoolHealth, WorkPoolSummary};
pub use postgres::PostgresStorage;
pub use sqlite::SqliteStorage;
pub use traits::{
    ArtifactRepo, AutomationRepo, BlockRepo, DeploymentRepo, EventRepo, FlowRepo, FlowRunCreation,
    FlowRunRepo, GovernanceRepo, LeaseRepo, LogRepo, StorageBackend, TaskRunRepo, VariableRepo,
    WorkClaim, WorkPoolRepo, WorkQueueRepo, WorkerRepo,
};
