//! Dual-engine storage abstraction (`SQLite` + `PostgreSQL`) for `rustflow`.
//!
//! Repository traits expose atomic domain primitives rather than generic CRUD
//! so each backend can use its idiomatic concurrency controls:
//! - SQLite: physical read/write pool split (`WAL`, single-connection writer).
//! - PostgreSQL: row-level locking and `SELECT ... FOR UPDATE SKIP LOCKED`.

pub mod factory;
pub mod postgres;
pub mod query;
pub mod sqlite;
pub mod traits;

pub use factory::open_storage;
pub use postgres::PostgresStorage;
pub use sqlite::SqliteStorage;
pub use traits::{
    AutomationRepo, DeploymentRepo, EventRepo, FlowRepo, FlowRunRepo, LeaseRepo, LogRepo,
    StorageBackend, TaskRunRepo, VariableRepo, WorkPoolRepo, WorkQueueRepo, WorkerRepo,
};
