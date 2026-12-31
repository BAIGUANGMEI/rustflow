//! Workflow state machine primitives and immutable transition audit types.

use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::RustflowError;
use crate::id::StateTransitionId;
use crate::time::now_utc;

/// Lifecycle classification for flow runs and task runs.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StateType {
    Scheduled,
    Pending,
    Running,
    Paused,
    AwaitingRetry,
    AwaitingConcurrencySlot,
    Cancelling,
    Completed,
    Failed,
    Crashed,
    Cancelled,
}

impl StateType {
    /// Returns `true` if no further execution transitions should occur automatically.
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Failed | Self::Crashed | Self::Cancelled
        )
    }

    /// Returns `true` if the run is actively executing or in the process of stopping.
    #[must_use]
    pub const fn is_active(self) -> bool {
        matches!(self, Self::Running | Self::Cancelling)
    }

    /// Returns the canonical snake_case storage string.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Scheduled => "scheduled",
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Paused => "paused",
            Self::AwaitingRetry => "awaiting_retry",
            Self::AwaitingConcurrencySlot => "awaiting_concurrency_slot",
            Self::Cancelling => "cancelling",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Crashed => "crashed",
            Self::Cancelled => "cancelled",
        }
    }

    /// Returns the default human-readable display name for this state type.
    #[must_use]
    pub const fn default_name(self) -> &'static str {
        match self {
            Self::Scheduled => "Scheduled",
            Self::Pending => "Pending",
            Self::Running => "Running",
            Self::Paused => "Paused",
            Self::AwaitingRetry => "AwaitingRetry",
            Self::AwaitingConcurrencySlot => "AwaitingConcurrencySlot",
            Self::Cancelling => "Cancelling",
            Self::Completed => "Completed",
            Self::Failed => "Failed",
            Self::Crashed => "Crashed",
            Self::Cancelled => "Cancelled",
        }
    }

    /// Returns all defined variants (useful for exhaustive tests and UI filters).
    #[must_use]
    pub const fn all() -> [Self; 11] {
        [
            Self::Scheduled,
            Self::Pending,
            Self::Running,
            Self::Paused,
            Self::AwaitingRetry,
            Self::AwaitingConcurrencySlot,
            Self::Cancelling,
            Self::Completed,
            Self::Failed,
            Self::Crashed,
            Self::Cancelled,
        ]
    }
}

impl fmt::Display for StateType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for StateType {
    type Err = RustflowError;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s {
            "scheduled" => Ok(Self::Scheduled),
            "pending" => Ok(Self::Pending),
            "running" => Ok(Self::Running),
            "paused" => Ok(Self::Paused),
            "awaiting_retry" => Ok(Self::AwaitingRetry),
            "awaiting_concurrency_slot" => Ok(Self::AwaitingConcurrencySlot),
            "cancelling" => Ok(Self::Cancelling),
            "completed" => Ok(Self::Completed),
            "failed" => Ok(Self::Failed),
            "crashed" => Ok(Self::Crashed),
            "cancelled" => Ok(Self::Cancelled),
            other => Err(RustflowError::InvalidInput(format!(
                "unknown state type: `{other}`"
            ))),
        }
    }
}

/// Discriminates whether a state transition belongs to a flow run or task run.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunKind {
    Flow,
    Task,
}

impl RunKind {
    /// Returns the canonical snake_case storage string.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Flow => "flow",
            Self::Task => "task",
        }
    }
}

impl fmt::Display for RunKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for RunKind {
    type Err = RustflowError;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s {
            "flow" => Ok(Self::Flow),
            "task" => Ok(Self::Task),
            other => Err(RustflowError::InvalidInput(format!(
                "unknown run kind: `{other}`"
            ))),
        }
    }
}

/// Complete state payload proposed to or accepted by the orchestration engine.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RunState {
    pub state_type: StateType,
    pub name: String,
    pub message: Option<String>,
    pub scheduled_time: Option<DateTime<Utc>>,
    pub timestamp: DateTime<Utc>,
    /// Opaque pointer to externally persisted return value / artifact payload.
    pub data_ref: Option<String>,
    pub details: serde_json::Value,
}

impl RunState {
    /// A scheduled run whose deployment could not be read for dispatch.
    pub const AWAITING_DEPLOYMENT: &'static str = "AwaitingDeployment";

    /// Leave time for other ready runs to be delivered before retrying a bad
    /// deployment. The original scheduled time still controls late expiration.
    pub const DEPLOYMENT_RETRY_DELAY: chrono::Duration = chrono::Duration::seconds(30);

    /// Creates a new state with default name, empty JSON object details, and current timestamp.
    #[must_use]
    pub fn new(state_type: StateType) -> Self {
        Self {
            state_type,
            name: state_type.default_name().to_string(),
            message: None,
            scheduled_time: None,
            timestamp: now_utc(),
            data_ref: None,
            details: serde_json::Value::Object(serde_json::Map::new()),
        }
    }

    #[must_use]
    pub fn scheduled(scheduled_time: Option<DateTime<Utc>>) -> Self {
        let mut s = Self::new(StateType::Scheduled);
        s.scheduled_time = scheduled_time;
        s
    }

    #[must_use]
    pub fn awaiting_deployment(scheduled_time: Option<DateTime<Utc>>) -> Self {
        let mut s = Self::scheduled(scheduled_time);
        s.name = Self::AWAITING_DEPLOYMENT.to_string();
        s
    }

    #[must_use]
    pub fn pending() -> Self {
        Self::new(StateType::Pending)
    }

    #[must_use]
    pub fn running() -> Self {
        Self::new(StateType::Running)
    }

    #[must_use]
    pub fn completed() -> Self {
        Self::new(StateType::Completed)
    }

    #[must_use]
    pub fn failed(message: impl Into<String>) -> Self {
        let mut s = Self::new(StateType::Failed);
        s.message = Some(message.into());
        s
    }

    #[must_use]
    pub fn cancelling() -> Self {
        Self::new(StateType::Cancelling)
    }

    #[must_use]
    pub fn cancelled() -> Self {
        Self::new(StateType::Cancelled)
    }

    #[must_use]
    pub fn awaiting_retry(scheduled_time: Option<DateTime<Utc>>) -> Self {
        let mut s = Self::new(StateType::AwaitingRetry);
        s.scheduled_time = scheduled_time;
        s
    }

    #[must_use]
    pub fn with_message(mut self, message: impl Into<String>) -> Self {
        self.message = Some(message.into());
        self
    }

    #[must_use]
    pub fn with_data_ref(mut self, data_ref: impl Into<String>) -> Self {
        self.data_ref = Some(data_ref.into());
        self
    }

    #[must_use]
    pub fn with_details(mut self, details: serde_json::Value) -> Self {
        self.details = details;
        self
    }
}

/// Orchestration rule pipeline verdict for a proposed state transition.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "decision", rename_all = "snake_case")]
pub enum TransitionDecision {
    /// Proposed transition accepted and persisted.
    Accept { state: RunState },
    /// Proposed transition replaced by an authoritative server state.
    Reject {
        replacement: RunState,
        reason: String,
    },
    /// Caller should retry proposing the transition after `retry_after_ms`.
    Delay { retry_after_ms: u64, reason: String },
    /// Execution must abort immediately.
    Abort { reason: String },
}

/// Immutable audit row recorded for every committed state transition.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StateTransition {
    pub id: StateTransitionId,
    pub run_kind: RunKind,
    pub run_id: Uuid,
    pub from_state: Option<StateType>,
    pub to_state: StateType,
    pub state_name: String,
    pub reason: Option<String>,
    pub details: serde_json::Value,
    pub occurred_at: DateTime<Utc>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn state_type_round_trips_and_terminal_semantics() {
        for state in StateType::all() {
            let parsed = StateType::from_str(state.as_str()).expect("parse state type");
            assert_eq!(parsed, state);
            assert!(!state.default_name().is_empty());
        }

        assert!(StateType::Completed.is_terminal());
        assert!(StateType::Failed.is_terminal());
        assert!(StateType::Crashed.is_terminal());
        assert!(StateType::Cancelled.is_terminal());
        assert!(!StateType::Scheduled.is_terminal());
        assert!(!StateType::Pending.is_terminal());
        assert!(!StateType::Running.is_terminal());
        assert!(!StateType::Cancelling.is_terminal());

        assert!(StateType::Running.is_active());
        assert!(StateType::Cancelling.is_active());
        assert!(!StateType::Pending.is_active());

        assert!(StateType::from_str("bogus").is_err());
    }
}
