import { describe, expect, it } from 'vitest'
import {
  computeDecayedSlots,
  computeRetryDelayMs,
  evaluateRulePipeline,
  makeRunState,
} from '../.vitepress/theme/demo/rulePipeline'
import type { ConcurrencyLimit, StateType } from '../.vitepress/theme/demo/types'

describe('RulePipeline', () => {
  it('blocks leaving every terminal state via terminal_state_guard', () => {
    const terminals: StateType[] = ['completed', 'failed', 'crashed', 'cancelled']
    for (const currentState of terminals) {
      const result = evaluateRulePipeline({
        currentState,
        proposedState: makeRunState('running'),
        leaseCheck: { kind: 'not_required' },
        attempt: 1,
        nowMs: 1_000,
      })
      expect(result.decision.kind).toBe('abort')
      if (result.decision.kind === 'abort') {
        expect(result.decision.reason).toContain(currentState)
      }
      expect(result.trace).toHaveLength(1)
      expect(result.trace[0].ruleName).toBe('terminal_state_guard')
      expect(result.trace[0].verdict).toBe('short_circuit')
    }
  })

  it('aborts non-terminal transitions when parent flow is cancelling or cancelled', () => {
    for (const parentFlowState of ['cancelling', 'cancelled'] as const) {
      const blocked = evaluateRulePipeline({
        currentState: 'pending',
        proposedState: makeRunState('running'),
        parentFlowState,
        cachedResultRef: 's3://bucket/hit.json',
        leaseCheck: { kind: 'not_required' },
        attempt: 1,
        nowMs: 2_000,
      })
      expect(blocked.decision.kind).toBe('abort')
      expect(blocked.trace.map((t) => t.ruleName)).toEqual([
        'terminal_state_guard',
        'cancellation_propagator',
      ])

      const allowedTerminal = evaluateRulePipeline({
        currentState: 'running',
        proposedState: makeRunState('cancelled'),
        parentFlowState,
        leaseCheck: { kind: 'not_required' },
        attempt: 1,
        nowMs: 2_000,
      })
      expect(allowedTerminal.decision.kind).toBe('accept')
    }
  })

  it('short-circuits Running to Completed on cache hit and skips non-Running proposals', () => {
    const hit = evaluateRulePipeline({
      currentState: 'pending',
      proposedState: makeRunState('running'),
      cachedResultRef: 's3://rustflow-results/fx.json',
      leaseCheck: { kind: 'exhausted', retryAfterMs: 300, activeSlots: 2, maxSlots: 2 },
      attempt: 1,
      nowMs: 5_000,
    })
    expect(hit.decision.kind).toBe('reject')
    if (hit.decision.kind === 'reject') {
      expect(hit.decision.reason).toBe('cache hit')
      expect(hit.decision.replacement.stateType).toBe('completed')
      expect(hit.decision.replacement.dataRef).toBe('s3://rustflow-results/fx.json')
    }
    // Precedence: cache_lookup runs before concurrency_gate.
    expect(hit.trace.map((t) => t.ruleName)).toEqual([
      'terminal_state_guard',
      'cancellation_propagator',
      'cache_lookup',
    ])

    const nonRunning = evaluateRulePipeline({
      currentState: 'running',
      proposedState: makeRunState('completed'),
      cachedResultRef: 's3://rustflow-results/unused.json',
      leaseCheck: { kind: 'not_required' },
      attempt: 1,
      nowMs: 5_000,
    })
    expect(nonRunning.decision.kind).toBe('accept')
    const cacheTrace = nonRunning.trace.find((t) => t.ruleName === 'cache_lookup')
    expect(cacheTrace?.verdict).toBe('skipped')
  })

  it('delays exhausted concurrency gates and stamps lease metadata when acquired', () => {
    const delayed = evaluateRulePipeline({
      currentState: 'pending',
      proposedState: makeRunState('running'),
      leaseCheck: { kind: 'exhausted', retryAfterMs: 420, activeSlots: 2, maxSlots: 2 },
      attempt: 1,
      nowMs: 10_000,
    })
    expect(delayed.decision).toEqual({
      kind: 'delay',
      retryAfterMs: 420,
      reason: 'concurrency limit exhausted (2/2)',
    })

    const acquired = evaluateRulePipeline({
      currentState: 'pending',
      proposedState: makeRunState('running'),
      leaseCheck: { kind: 'acquired', leaseId: 'lease-42', expiresAtMs: 40_000, ttlMs: 30_000 },
      attempt: 1,
      nowMs: 10_000,
    })
    expect(acquired.decision.kind).toBe('accept')
    if (acquired.decision.kind === 'accept') {
      expect(acquired.decision.state.details.lease_id).toBe('lease-42')
      expect(acquired.decision.state.details.lease_ttl_ms).toBe(30_000)
    }

    const inactive = evaluateRulePipeline({
      currentState: 'pending',
      proposedState: makeRunState('running'),
      leaseCheck: { kind: 'inactive' },
      attempt: 1,
      nowMs: 10_000,
    })
    expect(inactive.decision.kind).toBe('accept')
  })

  it('schedules bounded exponential retry backoff and accepts Failed once exhausted', () => {
    const policy = {
      maxRetries: 2,
      baseDelayMs: 200,
      backoffFactor: 3,
      maxDelayMs: 500,
    }
    expect(computeRetryDelayMs(policy, 1)).toBe(200)
    expect(computeRetryDelayMs(policy, 2)).toBe(500) // 200 * 3 capped at 500

    const firstFail = evaluateRulePipeline({
      currentState: 'running',
      proposedState: makeRunState('failed', { message: 'timeout' }),
      leaseCheck: { kind: 'not_required' },
      retryPolicy: policy,
      attempt: 1,
      nowMs: 1_000,
    })
    expect(firstFail.decision.kind).toBe('reject')
    if (firstFail.decision.kind === 'reject') {
      expect(firstFail.decision.replacement.stateType).toBe('awaiting_retry')
      expect(firstFail.decision.replacement.details.next_attempt).toBe(2)
      expect(firstFail.decision.replacement.details.retry_delay_ms).toBe(200)
      expect(firstFail.decision.replacement.scheduledTimeMs).toBe(1_200)
    }

    const exhausted = evaluateRulePipeline({
      currentState: 'running',
      proposedState: makeRunState('failed', { message: 'permanent error' }),
      leaseCheck: { kind: 'not_required' },
      retryPolicy: policy,
      attempt: 3,
      nowMs: 2_000,
    })
    expect(exhausted.decision.kind).toBe('accept')
    if (exhausted.decision.kind === 'accept') {
      expect(exhausted.decision.state.stateType).toBe('failed')
    }
  })

  it('computes M6 token-bucket decay accurately without negative slots', () => {
    const baseLimit: ConcurrencyLimit = {
      tag: 'gpu-pool',
      maxSlots: 4,
      activeSlots: 3,
      slotDecayPerSecond: 0.5,
      active: true,
      lastDecayAtMs: 10_000,
    }
    expect(computeDecayedSlots(baseLimit, 12_000)).toBe(2)
    expect(computeDecayedSlots(baseLimit, 13_500)).toBe(1.25)
    expect(computeDecayedSlots(baseLimit, 30_000)).toBe(0)
    // Backwards clock skew is clamped safely.
    expect(computeDecayedSlots(baseLimit, 9_000)).toBe(3)
    // Zero decay keeps activeSlots untouched.
    expect(computeDecayedSlots({ ...baseLimit, slotDecayPerSecond: 0 }, 99_000)).toBe(3)
  })
})
