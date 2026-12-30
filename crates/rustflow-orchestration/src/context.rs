//! Evaluation context passed through the pure orchestration rule pipeline.

use chrono::{DateTime, Utc};
use rustflow_core::{LeaseId, RunKind, RunState, StateType};
use uuid::Uuid;

/// Outcome of an atomic concurrency-lease check performed before entering the pure pipeline.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LeaseCheckResult {
    /// No concurrency tag was requested for this transition.
    NotRequired,
    /// A concurrency lease was acquired and must be released if the pipeline rejects/delays/aborts.
    Acquired {
        lease_id: LeaseId,
        expires_at: DateTime<Utc>,
        ttl_ms: i64,
    },
    /// Limit slots are currently exhausted; caller should retry after `retry_after_ms`.
    Exhausted {
        retry_after_ms: u64,
        active_slots: i64,
        max_slots: i64,
    },
    /// The referenced concurrency limit exists but is marked inactive.
    Inactive,
}

/// Exponential backoff retry policy evaluated on `Running -> Failed` transitions.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct RetryPolicy {
    /// Maximum number of retries after the initial attempt (e.g., `2` allows 3 total attempts).
    pub max_retries: u32,
    /// Initial retry backoff delay in milliseconds.
    pub base_delay_ms: u64,
    /// Upper bound on backoff delay in milliseconds.
    pub max_delay_ms: u64,
}

impl RetryPolicy {
    #[must_use]
    pub const fn new(max_retries: u32, base_delay_ms: u64, max_delay_ms: u64) -> Self {
        Self {
            max_retries,
            base_delay_ms,
            max_delay_ms,
        }
    }

    /// Computes capped exponential backoff for 1-indexed `attempt`.
    #[must_use]
    pub fn compute_delay_ms(self, attempt: u32) -> u64 {
        let shift = attempt.saturating_sub(1).min(30);
        let factor = 1u64.checked_shl(shift).unwrap_or(u64::MAX);
        self.base_delay_ms
            .saturating_mul(factor)
            .min(self.max_delay_ms.max(self.base_delay_ms))
    }
}

/// Pure, I/O-free input context for evaluating a proposed state transition.
#[derive(Clone, Debug)]
pub struct TransitionContext {
    pub run_kind: RunKind,
    pub run_id: Uuid,
    pub current_state: StateType,
    pub proposed_state: RunState,
    /// 1-indexed execution attempt number.
    pub attempt: u32,
    pub retry_policy: Option<RetryPolicy>,
    /// Parent flow run state when evaluating a task run or subflow transition.
    pub parent_flow_state: Option<StateType>,
    /// External result pointer discovered for the task's `cache_key`, if any.
    pub cached_result_ref: Option<String>,
    pub lease_check: LeaseCheckResult,
    pub now: DateTime<Utc>,
}

impl TransitionContext {
    /// Constructs a minimal context suitable for unit testing or simple proposals.
    #[must_use]
    pub fn new(
        run_kind: RunKind,
        run_id: Uuid,
        current_state: StateType,
        proposed_state: RunState,
        now: DateTime<Utc>,
    ) -> Self {
        Self {
            run_kind,
            run_id,
            current_state,
            proposed_state,
            attempt: 1,
            retry_policy: None,
            parent_flow_state: None,
            cached_result_ref: None,
            lease_check: LeaseCheckResult::NotRequired,
            now,
        }
    }
}
