//! Error types returned by the Rust SDK.

use rustflow_core::RustflowError;
use thiserror::Error;

/// High-level SDK error variants.
#[derive(Debug, Error)]
pub enum SdkError {
    /// Transport or server-side orchestration error.
    #[error("client error: {0}")]
    Client(#[from] RustflowError),

    /// A task exhausted all retries and entered `Failed`.
    #[error("task `{task_name}` failed: {message}")]
    TaskFailed { task_name: String, message: String },

    /// The server orchestration pipeline aborted a proposed transition.
    #[error("transition aborted: {0}")]
    Aborted(String),

    /// Execution was cancelled via a live control signal.
    #[error("execution cancelled: {0}")]
    Cancelled(String),
}
