//! Unified error model for `rustflow`.

use thiserror::Error;

/// Crate-wide result alias.
pub type Result<T> = std::result::Result<T, RustflowError>;

/// Structured domain and infrastructure error variants for `rustflow`.
#[derive(Debug, Error)]
pub enum RustflowError {
    /// Requested entity does not exist.
    #[error("{entity} not found: {id}")]
    NotFound {
        /// Entity type label (e.g., `flow`, `flow_run`, `concurrency_lease`).
        entity: &'static str,
        /// Entity identifier or lookup key.
        id: String,
    },

    /// Operation conflicted with current persisted state (e.g., expired lease or duplicate key).
    #[error("conflict: {0}")]
    Conflict(String),

    /// Optimistic concurrency control version check failed.
    #[error("version mismatch on {entity} {id}: expected {expected}, actual {actual}")]
    VersionMismatch {
        /// Entity type label.
        entity: &'static str,
        /// Entity identifier.
        id: String,
        /// Caller-supplied expected version.
        expected: i64,
        /// Current persisted version.
        actual: i64,
    },

    /// Proposed state transition violates orchestration rules.
    #[error("invalid state transition: {0}")]
    InvalidStateTransition(String),

    /// Concurrency limit has insufficient free slots.
    #[error("concurrency limit exceeded for tag `{tag}`: active={active}, max={max}")]
    ConcurrencyLimitExceeded {
        /// Limit tag name.
        tag: String,
        /// Currently held slots.
        active: i64,
        /// Maximum allowed slots.
        max: i64,
    },

    /// Caller supplied invalid input data.
    #[error("invalid input: {0}")]
    InvalidInput(String),

    /// Configuration loading or validation failed.
    #[error("configuration error: {0}")]
    Config(String),

    /// Underlying storage backend error.
    #[error("database error: {0}")]
    Database(String),

    /// JSON/Protobuf serialization or deserialization error.
    #[error("serialization error: {0}")]
    Serialization(String),

    /// Unexpected internal error.
    #[error("internal error: {0}")]
    Internal(String),
}
