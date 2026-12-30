//! Extensible orchestration rule trait and per-rule verdict enum.

use std::fmt::Debug;

use rustflow_core::{RunState, StateType, TransitionDecision};

use crate::context::TransitionContext;

/// Action returned by an [`OrchestrationRule`] during pipeline evaluation.
#[derive(Clone, Debug, PartialEq)]
pub enum RuleVerdict {
    /// Leave the proposed state unchanged and continue to the next rule.
    Continue,
    /// Replace the proposed state in-flight and continue evaluating remaining rules.
    Mutate(RunState),
    /// Stop pipeline evaluation immediately and return `TransitionDecision`.
    ShortCircuit(TransitionDecision),
}

/// Pure, composable state transition policy rule.
pub trait OrchestrationRule: Send + Sync + Debug {
    /// Human-readable rule identifier recorded in `PipelineOutcome::applied_rules`.
    fn name(&self) -> &'static str;

    /// Returns whether this rule applies to a `(from, to)` state pair.
    fn matches(&self, from: StateType, to: StateType) -> bool {
        let _ = (from, to);
        true
    }

    /// Evaluates the transition context and returns a verdict.
    fn evaluate(&self, ctx: &mut TransitionContext) -> RuleVerdict;
}
