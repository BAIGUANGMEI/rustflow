//! Composable rule pipeline executing ordered [`OrchestrationRule`] stages.

use rustflow_core::TransitionDecision;

use crate::context::TransitionContext;
use crate::rule::{OrchestrationRule, RuleVerdict};
use crate::rules::{
    CacheLookupRule, CancellationPropagatorRule, ConcurrencyGateRule, RetryPolicyRule,
    TerminalStateGuardRule,
};

/// Result returned after evaluating a transition through a [`RulePipeline`].
#[derive(Clone, Debug, PartialEq)]
pub struct PipelineOutcome {
    pub decision: TransitionDecision,
    pub applied_rules: Vec<&'static str>,
}

/// Ordered chain of orchestration policy rules.
#[derive(Debug, Default)]
pub struct RulePipeline {
    rules: Vec<Box<dyn OrchestrationRule>>,
}

impl RulePipeline {
    /// Creates an empty builder for composing custom rule chains.
    #[must_use]
    pub fn builder() -> RulePipelineBuilder {
        RulePipelineBuilder { rules: Vec::new() }
    }

    /// Constructs the default `rustflow` orchestration rule chain:
    /// `TerminalStateGuard` -> `CancellationPropagator` -> `CacheLookup`
    /// -> `ConcurrencyGate` -> `RetryPolicy`.
    #[must_use]
    pub fn default_pipeline() -> Self {
        Self::builder()
            .with_rule(TerminalStateGuardRule)
            .with_rule(CancellationPropagatorRule)
            .with_rule(CacheLookupRule)
            .with_rule(ConcurrencyGateRule)
            .with_rule(RetryPolicyRule)
            .build()
    }

    /// Evaluates `ctx` against matching rules in registration order.
    #[must_use]
    pub fn evaluate(&self, ctx: &mut TransitionContext) -> PipelineOutcome {
        let mut applied_rules = Vec::new();

        for rule in &self.rules {
            let from = ctx.current_state;
            let to = ctx.proposed_state.state_type;
            if !rule.matches(from, to) {
                continue;
            }
            applied_rules.push(rule.name());
            match rule.evaluate(ctx) {
                RuleVerdict::Continue => {}
                RuleVerdict::Mutate(updated) => {
                    ctx.proposed_state = updated;
                }
                RuleVerdict::ShortCircuit(decision) => {
                    return PipelineOutcome {
                        decision,
                        applied_rules,
                    };
                }
            }
        }

        PipelineOutcome {
            decision: TransitionDecision::Accept {
                state: ctx.proposed_state.clone(),
            },
            applied_rules,
        }
    }
}

/// Fluent builder for constructing a [`RulePipeline`].
#[derive(Debug, Default)]
pub struct RulePipelineBuilder {
    rules: Vec<Box<dyn OrchestrationRule>>,
}

impl RulePipelineBuilder {
    #[must_use]
    pub fn with_rule(mut self, rule: impl OrchestrationRule + 'static) -> Self {
        self.rules.push(Box::new(rule));
        self
    }

    #[must_use]
    pub fn build(self) -> RulePipeline {
        RulePipeline { rules: self.rules }
    }
}
