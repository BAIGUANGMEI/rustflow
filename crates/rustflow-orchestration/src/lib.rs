//! Pure, I/O-free orchestration rule pipeline for `rustflow`.

pub mod context;
pub mod pipeline;
pub mod rule;
pub mod rules;

pub use context::{LeaseCheckResult, RetryPolicy, TransitionContext};
pub use pipeline::{PipelineOutcome, RulePipeline, RulePipelineBuilder};
pub use rule::{OrchestrationRule, RuleVerdict};
pub use rules::{
    CacheLookupRule, CancellationPropagatorRule, ConcurrencyGateRule, RetryPolicyRule,
    TerminalStateGuardRule,
};

#[cfg(test)]
mod tests {
    use chrono::Duration;
    use proptest::prelude::*;
    use rustflow_core::{LeaseId, RunKind, RunState, StateType, TransitionDecision, now_utc};
    use serde_json::json;
    use uuid::Uuid;

    use super::*;

    fn state_strategy() -> impl Strategy<Value = StateType> {
        prop::sample::select(StateType::all().to_vec())
    }

    #[derive(Debug)]
    struct QuotaRejectRule;

    impl OrchestrationRule for QuotaRejectRule {
        fn name(&self) -> &'static str {
            "custom_quota_reject"
        }

        fn matches(&self, _from: StateType, to: StateType) -> bool {
            to == StateType::Running
        }

        fn evaluate(&self, ctx: &mut TransitionContext) -> RuleVerdict {
            if ctx.proposed_state.details.get("over_quota") == Some(&json!(true)) {
                return RuleVerdict::ShortCircuit(TransitionDecision::Abort {
                    reason: "quota exceeded".to_string(),
                });
            }
            RuleVerdict::Continue
        }
    }

    #[test]
    fn custom_rule_plugs_into_pipeline_builder() {
        let pipeline = RulePipeline::builder()
            .with_rule(TerminalStateGuardRule)
            .with_rule(QuotaRejectRule)
            .build();

        let mut ctx = TransitionContext::new(
            RunKind::Flow,
            Uuid::now_v7(),
            StateType::Pending,
            RunState::running().with_details(json!({ "over_quota": true })),
            now_utc(),
        );
        let outcome = pipeline.evaluate(&mut ctx);
        assert!(matches!(outcome.decision, TransitionDecision::Abort { .. }));
        assert_eq!(
            outcome.applied_rules,
            vec!["terminal_state_guard", "custom_quota_reject"]
        );
    }

    #[test]
    fn concurrency_gate_delays_when_exhausted_and_stamps_lease_when_acquired() {
        let pipeline = RulePipeline::default_pipeline();
        let now = now_utc();

        let mut exhausted_ctx = TransitionContext::new(
            RunKind::Task,
            Uuid::now_v7(),
            StateType::Pending,
            RunState::running(),
            now,
        );
        exhausted_ctx.lease_check = LeaseCheckResult::Exhausted {
            retry_after_ms: 250,
            active_slots: 3,
            max_slots: 3,
        };
        let exhausted = pipeline.evaluate(&mut exhausted_ctx);
        assert!(matches!(
            exhausted.decision,
            TransitionDecision::Delay {
                retry_after_ms: 250,
                ..
            }
        ));

        let lease_id = LeaseId::new();
        let expires_at = now + Duration::seconds(30);
        let mut acquired_ctx = TransitionContext::new(
            RunKind::Task,
            Uuid::now_v7(),
            StateType::Pending,
            RunState::running().with_details(json!({ "existing": 1 })),
            now,
        );
        acquired_ctx.lease_check = LeaseCheckResult::Acquired {
            lease_id,
            expires_at,
            ttl_ms: 30_000,
        };
        let acquired = pipeline.evaluate(&mut acquired_ctx);
        match acquired.decision {
            TransitionDecision::Accept { state } => {
                assert_eq!(state.details["existing"], json!(1));
                assert_eq!(state.details["lease_id"], json!(lease_id.to_string()));
                assert_eq!(state.details["lease_ttl_ms"], json!(30_000));
            }
            other => panic!("expected Accept, got {other:?}"),
        }
    }

    proptest! {
        #[test]
        fn prop_terminal_states_never_accept_transitions(
            from in state_strategy().prop_filter("terminal", |s| s.is_terminal()),
            to in state_strategy(),
        ) {
            let pipeline = RulePipeline::default_pipeline();
            let mut ctx = TransitionContext::new(
                RunKind::Flow,
                Uuid::now_v7(),
                from,
                RunState::new(to),
                now_utc(),
            );
            let outcome = pipeline.evaluate(&mut ctx);
            prop_assert!(
                matches!(outcome.decision, TransitionDecision::Abort { .. }),
                "expected Abort for terminal state {from:?} -> {to:?}, got {:?}",
                outcome.decision
            );
        }

        #[test]
        fn prop_parent_cancellation_blocks_non_terminal_child_transitions(
            from in state_strategy().prop_filter("non-terminal", |s| !s.is_terminal()),
            to in state_strategy().prop_filter("non-terminal", |s| !s.is_terminal()),
            parent_cancelling in any::<bool>(),
        ) {
            let pipeline = RulePipeline::default_pipeline();
            let mut ctx = TransitionContext::new(
                RunKind::Task,
                Uuid::now_v7(),
                from,
                RunState::new(to),
                now_utc(),
            );
            ctx.parent_flow_state = Some(if parent_cancelling {
                StateType::Cancelling
            } else {
                StateType::Cancelled
            });
            let outcome = pipeline.evaluate(&mut ctx);
            prop_assert!(
                matches!(outcome.decision, TransitionDecision::Abort { .. }),
                "expected Abort under cancelled parent, got {:?}",
                outcome.decision
            );
        }

        #[test]
        fn prop_retry_policy_respects_max_retries_bound(
            max_retries in 0u32..=8,
            base_delay_ms in 10u64..=500,
        ) {
            let pipeline = RulePipeline::default_pipeline();
            let now = now_utc();
            let policy = RetryPolicy::new(max_retries, base_delay_ms, 5_000);

            for attempt in 1..=max_retries {
                let mut ctx = TransitionContext::new(
                    RunKind::Task,
                    Uuid::now_v7(),
                    StateType::Running,
                    RunState::failed("boom"),
                    now,
                );
                ctx.attempt = attempt;
                ctx.retry_policy = Some(policy);
                let outcome = pipeline.evaluate(&mut ctx);
                match outcome.decision {
                    TransitionDecision::Reject { replacement, .. } => {
                        prop_assert_eq!(replacement.state_type, StateType::AwaitingRetry);
                        prop_assert!(replacement.scheduled_time.expect("scheduled time") >= now);
                        prop_assert_eq!(&replacement.details["next_attempt"], &json!(attempt + 1));
                    }
                    other => prop_assert!(false, "expected Reject(AwaitingRetry), got {other:?}"),
                }
            }

            let mut final_ctx = TransitionContext::new(
                RunKind::Task,
                Uuid::now_v7(),
                StateType::Running,
                RunState::failed("final failure"),
                now,
            );
            final_ctx.attempt = max_retries + 1;
            final_ctx.retry_policy = Some(policy);
            let final_outcome = pipeline.evaluate(&mut final_ctx);
            prop_assert!(
                matches!(
                    final_outcome.decision,
                    TransitionDecision::Accept { ref state } if state.state_type == StateType::Failed
                ),
                "expected Accept(Failed) after exhausting retries, got {:?}",
                final_outcome.decision
            );
        }

        #[test]
        fn prop_cache_hit_short_circuits_to_completed(
            from in state_strategy().prop_filter("non-terminal and not cancelling", |s| !s.is_terminal() && *s != StateType::Cancelling),
        ) {
            let pipeline = RulePipeline::default_pipeline();
            let mut ctx = TransitionContext::new(
                RunKind::Task,
                Uuid::now_v7(),
                from,
                RunState::running(),
                now_utc(),
            );
            ctx.cached_result_ref = Some("s3://cache/item".to_string());
            let outcome = pipeline.evaluate(&mut ctx);
            match outcome.decision {
                TransitionDecision::Reject { replacement, .. } => {
                    prop_assert_eq!(replacement.state_type, StateType::Completed);
                    prop_assert_eq!(replacement.data_ref.as_deref(), Some("s3://cache/item"));
                }
                other => prop_assert!(false, "expected Reject(Completed), got {other:?}"),
            }
        }
    }
}
