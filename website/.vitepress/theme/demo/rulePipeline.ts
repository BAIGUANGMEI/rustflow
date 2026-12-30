/**
 * Pure, I/O-free TypeScript port of `rustflow-orchestration`'s `RulePipeline`
 * plus M6 fractional token-bucket concurrency decay (`slot_decay_per_second`).
 */

import {
  type ConcurrencyLimit,
  type PipelineEvaluationResult,
  type RetryPolicy,
  type RuleTraceEntry,
  type RunState,
  type StateType,
  TERMINAL_STATES,
} from './types'
import type { TransitionContext } from './types'

export function isTerminalState(state: StateType): boolean {
  return TERMINAL_STATES.has(state)
}

export function makeRunState(
  stateType: StateType,
  overrides: Partial<RunState> = {},
): RunState {
  const nameMap: Record<StateType, string> = {
    scheduled: 'Scheduled',
    pending: 'Pending',
    running: 'Running',
    paused: 'Paused',
    awaiting_retry: 'AwaitingRetry',
    awaiting_concurrency_slot: 'AwaitingConcurrencySlot',
    cancelling: 'Cancelling',
    completed: 'Completed',
    failed: 'Failed',
    crashed: 'Crashed',
    cancelled: 'Cancelled',
  }
  return {
    stateType,
    name: overrides.name ?? nameMap[stateType],
    message: overrides.message ?? '',
    dataRef: overrides.dataRef,
    timestampMs: overrides.timestampMs ?? Date.now(),
    scheduledTimeMs: overrides.scheduledTimeMs,
    details: overrides.details ? { ...overrides.details } : {},
  }
}

/** Computes bounded exponential retry backoff delay in milliseconds. */
export function computeRetryDelayMs(policy: RetryPolicy, attempt: number): number {
  const safeAttempt = Math.max(1, Math.floor(attempt))
  const exponent = safeAttempt - 1
  const factor = Number.isFinite(policy.backoffFactor) && policy.backoffFactor > 0
    ? policy.backoffFactor
    : 1
  const raw = policy.baseDelayMs * Math.pow(factor, exponent)
  if (!Number.isFinite(raw) || raw < 0) {
    return Math.max(0, Math.round(policy.maxDelayMs))
  }
  return Math.round(Math.min(raw, policy.maxDelayMs))
}

/**
 * Computes live active slots after applying M6 token-bucket decay.
 * Never returns negative values and safely ignores backwards clock skew.
 */
export function computeDecayedSlots(limit: ConcurrencyLimit, nowMs: number): number {
  if (limit.slotDecayPerSecond <= 0) {
    return Math.max(0, limit.activeSlots)
  }
  const elapsedSeconds = Math.max(0, (nowMs - limit.lastDecayAtMs) / 1000)
  const decayed = limit.activeSlots - elapsedSeconds * limit.slotDecayPerSecond
  return decayed <= 1e-9 ? 0 : Number(decayed.toFixed(4))
}

interface RuleDefinition {
  name: string
  matches: (from: StateType, to: StateType) => boolean
  evaluate: (
    ctx: TransitionContext,
    workingState: RunState,
  ) =>
    | { verdict: 'continue'; reason?: string }
    | { verdict: 'mutate'; state: RunState; reason: string }
    | { verdict: 'short_circuit'; decision: PipelineEvaluationResult['decision']; reason: string }
}

const BUILTIN_RULES: readonly RuleDefinition[] = [
  {
    name: 'terminal_state_guard',
    matches: () => true,
    evaluate: (ctx) => {
      if (isTerminalState(ctx.currentState)) {
        const reason = `cannot transition out of terminal state \`${ctx.currentState}\``
        return {
          verdict: 'short_circuit',
          reason,
          decision: { kind: 'abort', reason },
        }
      }
      return { verdict: 'continue', reason: `state \`${ctx.currentState}\` is non-terminal` }
    },
  },
  {
    name: 'cancellation_propagator',
    matches: () => true,
    evaluate: (ctx, workingState) => {
      const parentCancelling =
        ctx.parentFlowState === 'cancelling' || ctx.parentFlowState === 'cancelled'
      if (parentCancelling && !isTerminalState(workingState.stateType)) {
        const reason = 'parent flow is cancelling or cancelled'
        return {
          verdict: 'short_circuit',
          reason,
          decision: { kind: 'abort', reason },
        }
      }
      return { verdict: 'continue' }
    },
  },
  {
    name: 'cache_lookup',
    matches: (_from, to) => to === 'running',
    evaluate: (ctx, workingState) => {
      if (ctx.cachedResultRef) {
        const reason = 'cache hit'
        return {
          verdict: 'short_circuit',
          reason,
          decision: {
            kind: 'reject',
            reason,
            replacement: makeRunState('completed', {
              message: reason,
              dataRef: ctx.cachedResultRef,
              timestampMs: workingState.timestampMs,
              details: { cache_hit: true, data_ref: ctx.cachedResultRef },
            }),
          },
        }
      }
      return { verdict: 'continue', reason: 'no cached result' }
    },
  },
  {
    name: 'concurrency_gate',
    matches: (_from, to) => to === 'running',
    evaluate: (ctx, workingState) => {
      switch (ctx.leaseCheck.kind) {
        case 'not_required':
        case 'inactive':
          return { verdict: 'continue', reason: ctx.leaseCheck.kind }
        case 'exhausted': {
          const reason = `concurrency limit exhausted (${ctx.leaseCheck.activeSlots}/${ctx.leaseCheck.maxSlots})`
          return {
            verdict: 'short_circuit',
            reason,
            decision: {
              kind: 'delay',
              retryAfterMs: ctx.leaseCheck.retryAfterMs,
              reason,
            },
          }
        }
        case 'acquired': {
          const mutated: RunState = {
            ...workingState,
            details: {
              ...workingState.details,
              lease_id: ctx.leaseCheck.leaseId,
              lease_expires_at: new Date(ctx.leaseCheck.expiresAtMs).toISOString(),
              lease_ttl_ms: ctx.leaseCheck.ttlMs,
            },
          }
          return {
            verdict: 'mutate',
            state: mutated,
            reason: `lease ${ctx.leaseCheck.leaseId} acquired`,
          }
        }
      }
    },
  },
  {
    name: 'retry_policy',
    matches: (from, to) => from === 'running' && to === 'failed',
    evaluate: (ctx, workingState) => {
      const policy = ctx.retryPolicy
      if (!policy || policy.maxRetries <= 0 || ctx.attempt > policy.maxRetries) {
        return { verdict: 'continue', reason: 'retries exhausted or disabled' }
      }
      const retryDelayMs = computeRetryDelayMs(policy, ctx.attempt)
      const nextAttempt = ctx.attempt + 1
      const reason = 'scheduled for retry'
      return {
        verdict: 'short_circuit',
        reason,
        decision: {
          kind: 'reject',
          reason,
          replacement: makeRunState('awaiting_retry', {
            message: workingState.message || `Retry attempt ${nextAttempt}/${policy.maxRetries + 1}`,
            timestampMs: ctx.nowMs,
            scheduledTimeMs: ctx.nowMs + retryDelayMs,
            details: {
              next_attempt: nextAttempt,
              retry_delay_ms: retryDelayMs,
              max_retries: policy.maxRetries,
            },
          }),
        },
      }
    },
  },
]

/** Executes all 5 rustflow orchestration rules in canonical order with a step-by-step trace. */
export function evaluateRulePipeline(ctx: TransitionContext): PipelineEvaluationResult {
  const trace: RuleTraceEntry[] = []
  let workingState: RunState = {
    ...ctx.proposedState,
    details: { ...ctx.proposedState.details },
  }

  for (const rule of BUILTIN_RULES) {
    if (!rule.matches(ctx.currentState, workingState.stateType)) {
      trace.push({ ruleName: rule.name, verdict: 'skipped' })
      continue
    }

    const result = rule.evaluate(ctx, workingState)
    if (result.verdict === 'short_circuit') {
      trace.push({
        ruleName: rule.name,
        verdict: 'short_circuit',
        reason: result.reason,
      })
      return { decision: result.decision, trace }
    }
    if (result.verdict === 'mutate') {
      workingState = result.state
      trace.push({
        ruleName: rule.name,
        verdict: 'mutate',
        reason: result.reason,
      })
      continue
    }
    trace.push({
      ruleName: rule.name,
      verdict: 'continue',
      reason: result.reason,
    })
  }

  return {
    decision: { kind: 'accept', state: workingState },
    trace,
  }
}
