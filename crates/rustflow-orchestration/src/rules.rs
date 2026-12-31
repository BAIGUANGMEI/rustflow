//! Built-in orchestration policy rules for `rustflow`.

use chrono::Duration;
use rustflow_core::{RunState, StateType, TransitionDecision};
use serde_json::json;

use crate::context::{LeaseCheckResult, TransitionContext};
use crate::rule::{OrchestrationRule, RuleVerdict};

/// Prevents any run from leaving a terminal state (`Completed`, `Failed`, `Crashed`, `Cancelled`).
#[derive(Copy, Clone, Debug, Default)]
pub struct TerminalStateGuardRule;

impl OrchestrationRule for TerminalStateGuardRule {
    fn name(&self) -> &'static str {
        "terminal_state_guard"
    }

    fn evaluate(&self, ctx: &mut TransitionContext) -> RuleVerdict {
        if ctx.current_state.is_terminal() {
            return RuleVerdict::ShortCircuit(TransitionDecision::Abort {
                reason: format!(
                    "cannot transition out of terminal state `{}`",
                    ctx.current_state
                ),
            });
        }
        RuleVerdict::Continue
    }
}

/// Blocks non-terminal transitions when a parent flow run is cancelling or cancelled.
#[derive(Copy, Clone, Debug, Default)]
pub struct CancellationPropagatorRule;

impl OrchestrationRule for CancellationPropagatorRule {
    fn name(&self) -> &'static str {
        "cancellation_propagator"
    }

    fn evaluate(&self, ctx: &mut TransitionContext) -> RuleVerdict {
        if ctx.current_state == StateType::Cancelling
            && !ctx.proposed_state.state_type.is_terminal()
        {
            return RuleVerdict::ShortCircuit(TransitionDecision::Abort {
                reason: "run is cancelling; only terminal transitions are allowed".to_string(),
            });
        }
        if matches!(
            ctx.parent_flow_state,
            Some(StateType::Cancelling | StateType::Cancelled)
        ) && !ctx.proposed_state.state_type.is_terminal()
        {
            return RuleVerdict::ShortCircuit(TransitionDecision::Abort {
                reason: "parent flow is cancelling or cancelled".to_string(),
            });
        }
        RuleVerdict::Continue
    }
}

/// Short-circuits `Running` proposals to `Completed` when a valid cached result pointer exists.
#[derive(Copy, Clone, Debug, Default)]
pub struct CacheLookupRule;

impl OrchestrationRule for CacheLookupRule {
    fn name(&self) -> &'static str {
        "cache_lookup"
    }

    fn matches(&self, _from: StateType, to: StateType) -> bool {
        to == StateType::Running
    }

    fn evaluate(&self, ctx: &mut TransitionContext) -> RuleVerdict {
        if let Some(uri) = ctx.cached_result_ref.take() {
            let replacement = RunState::completed()
                .with_data_ref(uri)
                .with_message("cache hit");
            return RuleVerdict::ShortCircuit(TransitionDecision::Reject {
                replacement,
                reason: "cache hit".to_string(),
            });
        }
        RuleVerdict::Continue
    }
}

/// Enforces pre-checked global concurrency leases on transitions into `Running`.
#[derive(Copy, Clone, Debug, Default)]
pub struct ConcurrencyGateRule;

impl OrchestrationRule for ConcurrencyGateRule {
    fn name(&self) -> &'static str {
        "concurrency_gate"
    }

    fn matches(&self, _from: StateType, to: StateType) -> bool {
        to == StateType::Running
    }

    fn evaluate(&self, ctx: &mut TransitionContext) -> RuleVerdict {
        match &ctx.lease_check {
            LeaseCheckResult::NotRequired | LeaseCheckResult::Inactive => RuleVerdict::Continue,
            LeaseCheckResult::Exhausted {
                retry_after_ms,
                active_slots,
                max_slots,
            } => RuleVerdict::ShortCircuit(TransitionDecision::Delay {
                retry_after_ms: *retry_after_ms,
                reason: format!("concurrency limit exhausted ({active_slots}/{max_slots})"),
            }),
            LeaseCheckResult::Acquired {
                lease_id,
                expires_at,
                ttl_ms,
            } => {
                let mut mutated = ctx.proposed_state.clone();
                if !mutated.details.is_object() {
                    mutated.details = json!({});
                }
                if let Some(map) = mutated.details.as_object_mut() {
                    map.insert("lease_id".to_string(), json!(lease_id.to_string()));
                    map.insert(
                        "lease_expires_at".to_string(),
                        json!(expires_at.to_rfc3339()),
                    );
                    map.insert("lease_ttl_ms".to_string(), json!(ttl_ms));
                }
                RuleVerdict::Mutate(mutated)
            }
        }
    }
}

const MAX_RETRY_DELAY_MS: u64 = 365 * 24 * 60 * 60 * 1_000;

/// Converts eligible `Running -> Failed` transitions into `AwaitingRetry` with exponential backoff.
#[derive(Copy, Clone, Debug, Default)]
pub struct RetryPolicyRule;

impl OrchestrationRule for RetryPolicyRule {
    fn name(&self) -> &'static str {
        "retry_policy"
    }

    fn matches(&self, from: StateType, to: StateType) -> bool {
        from == StateType::Running && to == StateType::Failed
    }

    fn evaluate(&self, ctx: &mut TransitionContext) -> RuleVerdict {
        if matches!(
            ctx.parent_flow_state,
            Some(StateType::Cancelling | StateType::Cancelled)
        ) {
            return RuleVerdict::Continue;
        }
        let Some(policy) = ctx.retry_policy else {
            return RuleVerdict::Continue;
        };
        if policy.max_retries == 0 || ctx.attempt > policy.max_retries {
            return RuleVerdict::Continue;
        }

        let delay_ms = policy.compute_delay_ms(ctx.attempt).min(MAX_RETRY_DELAY_MS);
        let clamped_ms = i64::try_from(delay_ms).unwrap_or(MAX_RETRY_DELAY_MS as i64);
        let retry_at = Duration::try_milliseconds(clamped_ms)
            .and_then(|d| ctx.now.checked_add_signed(d))
            .unwrap_or(ctx.now);
        let next_attempt = ctx.attempt.saturating_add(1);

        let mut replacement = RunState::awaiting_retry(Some(retry_at));
        replacement.message = ctx.proposed_state.message.clone();
        replacement.details = json!({
            "next_attempt": next_attempt,
            "retry_delay_ms": delay_ms,
            "max_retries": policy.max_retries,
        });

        RuleVerdict::ShortCircuit(TransitionDecision::Reject {
            replacement,
            reason: "scheduled for retry".to_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use rustflow_core::{RunKind, RunState, StateType, TransitionDecision, now_utc};
    use uuid::Uuid;

    use crate::{RetryPolicy, RulePipeline, TransitionContext};

    #[test]
    fn retry_policy_clamps_extreme_delay_without_panicking() {
        let now = now_utc();
        let mut ctx = TransitionContext::new(
            RunKind::Task,
            Uuid::now_v7(),
            StateType::Running,
            RunState::failed("boom"),
            now,
        );
        ctx.attempt = 1;
        ctx.retry_policy = Some(RetryPolicy::new(3, u64::MAX, u64::MAX));

        let outcome = RulePipeline::default_pipeline().evaluate(&mut ctx);
        match outcome.decision {
            TransitionDecision::Reject { replacement, .. } => {
                assert_eq!(replacement.state_type, StateType::AwaitingRetry);
                let scheduled = replacement.scheduled_time.expect("scheduled_time set");
                assert!(scheduled >= now);
                assert_eq!(
                    replacement.details["retry_delay_ms"].as_u64(),
                    Some(super::MAX_RETRY_DELAY_MS)
                );
            }
            other => panic!("expected Reject(AwaitingRetry), got {other:?}"),
        }
    }

    #[test]
    fn cancelling_blocks_non_terminal_and_allows_terminal() {
        let now = now_utc();
        let mut to_running = TransitionContext::new(
            RunKind::Flow,
            Uuid::now_v7(),
            StateType::Cancelling,
            RunState::running(),
            now,
        );
        to_running.cached_result_ref = Some("s3://cache/item".to_string());
        let running_out = RulePipeline::default_pipeline().evaluate(&mut to_running);
        assert!(
            matches!(running_out.decision, TransitionDecision::Abort { .. }),
            "expected Abort for Cancelling -> Running (even with cache hit), got {:?}",
            running_out.decision
        );

        let mut to_cancelled = TransitionContext::new(
            RunKind::Flow,
            Uuid::now_v7(),
            StateType::Cancelling,
            RunState::cancelled(),
            now,
        );
        let cancelled_out = RulePipeline::default_pipeline().evaluate(&mut to_cancelled);
        assert!(
            matches!(cancelled_out.decision, TransitionDecision::Accept { .. }),
            "expected Accept for Cancelling -> Cancelled, got {:?}",
            cancelled_out.decision
        );
    }

    #[test]
    fn retry_policy_does_not_rewrite_failed_when_parent_flow_is_cancelling_or_cancelled() {
        use crate::RetryPolicy;
        let now = now_utc();
        for parent_state in [StateType::Cancelling, StateType::Cancelled] {
            let mut ctx = TransitionContext::new(
                RunKind::Task,
                Uuid::now_v7(),
                StateType::Running,
                RunState::failed("boom"),
                now,
            );
            ctx.parent_flow_state = Some(parent_state);
            ctx.retry_policy = Some(RetryPolicy {
                max_retries: 3,
                base_delay_ms: 100,
                max_delay_ms: 5_000,
            });
            ctx.attempt = 1;
            let out = RulePipeline::default_pipeline().evaluate(&mut ctx);
            assert!(
                matches!(out.decision, TransitionDecision::Accept { .. }),
                "expected Accept(Failed) when parent is {parent_state:?}, got {:?}",
                out.decision
            );
        }
    }
}
