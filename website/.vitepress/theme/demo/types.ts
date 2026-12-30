/** Canonical domain types mirroring rustflow-core and rustflow-orchestration (M0–M7). */

export type StateType =
  | 'scheduled'
  | 'pending'
  | 'running'
  | 'paused'
  | 'awaiting_retry'
  | 'awaiting_concurrency_slot'
  | 'cancelling'
  | 'completed'
  | 'failed'
  | 'crashed'
  | 'cancelled'

export const TERMINAL_STATES: ReadonlySet<StateType> = new Set([
  'completed',
  'failed',
  'crashed',
  'cancelled',
])

export interface StateMeta {
  label: string
  color: string
  badgeClass: string
}

export const STATE_META: Record<StateType, StateMeta> = {
  scheduled: { label: 'Scheduled', color: '#38bdf8', badgeClass: 'rf-badge-info' },
  pending: { label: 'Pending', color: '#818cf8', badgeClass: 'rf-badge-violet' },
  running: { label: 'Running', color: '#f97316', badgeClass: 'rf-badge-brand' },
  paused: { label: 'Paused', color: '#94a3b8', badgeClass: 'rf-badge-neutral' },
  awaiting_retry: { label: 'AwaitingRetry', color: '#f59e0b', badgeClass: 'rf-badge-warn' },
  awaiting_concurrency_slot: { label: 'AwaitingSlot', color: '#eab308', badgeClass: 'rf-badge-warn' },
  cancelling: { label: 'Cancelling', color: '#fb7185', badgeClass: 'rf-badge-bad' },
  completed: { label: 'Completed', color: '#10b981', badgeClass: 'rf-badge-ok' },
  failed: { label: 'Failed', color: '#f43f5e', badgeClass: 'rf-badge-bad' },
  crashed: { label: 'Crashed', color: '#e11d48', badgeClass: 'rf-badge-bad' },
  cancelled: { label: 'Cancelled', color: '#64748b', badgeClass: 'rf-badge-neutral' },
}

export interface RunState {
  stateType: StateType
  name: string
  message: string
  dataRef?: string
  timestampMs: number
  scheduledTimeMs?: number
  details: Record<string, unknown>
}

export interface RetryPolicy {
  maxRetries: number
  baseDelayMs: number
  backoffFactor: number
  maxDelayMs: number
}

export type LeaseCheckResult =
  | { kind: 'not_required' }
  | { kind: 'inactive' }
  | { kind: 'acquired'; leaseId: string; expiresAtMs: number; ttlMs: number }
  | { kind: 'exhausted'; retryAfterMs: number; activeSlots: number; maxSlots: number }

export interface TransitionContext {
  currentState: StateType
  proposedState: RunState
  parentFlowState?: StateType
  cachedResultRef?: string
  leaseCheck: LeaseCheckResult
  retryPolicy?: RetryPolicy
  attempt: number
  nowMs: number
}

export type TransitionDecision =
  | { kind: 'accept'; state: RunState }
  | { kind: 'reject'; replacement: RunState; reason: string }
  | { kind: 'delay'; retryAfterMs: number; reason: string }
  | { kind: 'abort'; reason: string }

export type RuleVerdictKind = 'continue' | 'mutate' | 'short_circuit' | 'skipped'

export interface RuleTraceEntry {
  ruleName: string
  verdict: RuleVerdictKind
  reason?: string
}

export interface PipelineEvaluationResult {
  decision: TransitionDecision
  trace: RuleTraceEntry[]
}

export type CollisionStrategy = 'enqueue' | 'cancel_new' | 'cancel_old'

export interface Flow {
  id: string
  namespace: string
  name: string
  description: string
  labels: Record<string, string>
  createdAtMs: number
}

export interface Deployment {
  id: string
  flowId: string
  workPoolId: string
  workQueueId?: string
  name: string
  scheduleLabel: string
  parameters: Record<string, unknown>
  parameterSchema: Record<string, unknown>
  concurrencyLimit?: number
  collisionStrategy: CollisionStrategy
  paused: boolean
  updatedAtMs: number
}

export interface FlowRun {
  id: string
  flowId: string
  flowLabel: string
  deploymentId?: string
  deploymentName?: string
  name: string
  state: RunState
  version: number
  parameters: Record<string, unknown>
  createdAtMs: number
  startedAtMs?: number
  endedAtMs?: number
  scenarioKey?: ScenarioKey
}

export interface TaskRun {
  id: string
  flowRunId: string
  name: string
  state: RunState
  version: number
  attempt: number
  cacheKey?: string
  dataRef?: string
  upstreamTaskRunIds?: string[]
  startedAtMs?: number
  endedAtMs?: number
  offsetMs: number
  durationMs: number
  tags: string[]
}

export interface StateTransition {
  id: string
  entityKind: 'flow_run' | 'task_run'
  entityId: string
  entityName: string
  flowRunId: string
  fromState: StateType
  toState: StateType
  decisionKind: TransitionDecision['kind']
  reason: string
  versionAfter: number
  timestampMs: number
  ruleTrace: RuleTraceEntry[]
}

export interface LogEntry {
  id: string
  flowRunId: string
  taskRunId?: string
  level: 'INFO' | 'WARN' | 'ERROR'
  logger: string
  message: string
  timestampMs: number
}

export type ArtifactKind = 'markdown' | 'table' | 'link' | 'progress' | 'json'

export interface Artifact {
  id: string
  key?: string
  kind: ArtifactKind
  flowRunId?: string
  taskRunId?: string
  description?: string
  data: Record<string, unknown>
  createdAtMs: number
}

export interface BlockType {
  slug: string
  displayName: string
  description: string
  schema: Record<string, unknown>
  secretFields: string[]
  builtin: boolean
}

export interface BlockDocument {
  blockTypeSlug: string
  name: string
  data: Record<string, unknown>
  description?: string
  updatedAtMs: number
}

export type Role = 'viewer' | 'operator' | 'admin'

export interface AuthPrincipal {
  actor: string
  role: Role
  workspace: string
  authMethod: string
}

export interface ApiKeyRecord {
  id: string
  name: string
  prefix: string
  role: Role
  workspace: string
  revoked: boolean
  createdAtMs: number
}

export interface Workspace {
  name: string
  description: string
  createdAtMs: number
}

export interface AuditLogEntry {
  id: string
  actor: string
  role: Role
  workspace: string
  method: string
  path: string
  status: number
  timestampMs: number
}

export interface WorkPool {
  id: string
  name: string
  poolType: 'process' | 'docker' | 'kubernetes'
  paused: boolean
  activeWorkers: number
  baseJobTemplate: Record<string, unknown>
}

export interface WorkQueue {
  id: string
  workPoolId: string
  name: string
  priority: number
  concurrencyLimit?: number
  paused: boolean
  description: string
}

export interface ConcurrencyLimit {
  tag: string
  maxSlots: number
  activeSlots: number
  slotDecayPerSecond: number
  active: boolean
  lastDecayAtMs: number
}

export interface ReactiveTriggerSpec {
  kind: 'reactive'
  eventNamePrefix: string
  resourceKind?: string
  threshold: number
  withinMs: number
}

export interface ProactiveTriggerSpec {
  kind: 'proactive'
  afterEventPrefix: string
  expectEventPrefix: string
  resourceKind?: string
  withinMs: number
}

export type AutomationAction =
  | { kind: 'trigger_deployment'; deploymentId: string }
  | { kind: 'cancel_flow_run'; reason: string }
  | { kind: 'webhook'; url: string }
  | { kind: 'log_alert'; level: 'info' | 'warn' | 'error'; message: string }

export interface AutomationRule {
  id: string
  name: string
  enabled: boolean
  triggerSpec: ReactiveTriggerSpec | ProactiveTriggerSpec
  actionsSpec: AutomationAction[]
  fireCount: number
  lastFiredAtMs?: number
}

export interface ReactiveBucket {
  automationId: string
  count: number
  windowStartMs: number
  triggered: boolean
}

export interface ProactiveTimer {
  id: string
  automationId: string
  resourceId: string
  armedAtMs: number
  deadlineMs: number
  status: 'armed' | 'disarmed' | 'fired'
}

export interface DomainEvent {
  id: string
  name: string
  resourceKind: string
  resourceId: string
  payload: Record<string, unknown>
  occurredAtMs: number
}

export interface Variable {
  key: string
  value: unknown
  isSecret: boolean
  description: string
  updatedAtMs: number
}

export interface LocalizedText {
  en: string
  zh: string
}

export type ScenarioKey =
  | 'daily-etl'
  | 'ml-feature-pipeline'
  | 'order-saga-cancel'
  | 'backfill-schema-demo'

export interface ScenarioTaskPlan {
  name: string
  durationMs: number
  concurrencyTag?: string
  cacheKey?: string
  retryPolicy?: RetryPolicy
  transientFailFirstAttempt?: boolean
  dependsOn?: string[]
  lane: number
}

export interface ScenarioPreset {
  key: ScenarioKey
  deploymentId: string
  title: LocalizedText
  summary: LocalizedText
  badge: LocalizedText
  supportsFailureInject: boolean
  supportsCacheHit: boolean
  concurrencyTag?: string
  tasks: ScenarioTaskPlan[]
}

export interface HttpResponse {
  status: number
  headers: Record<string, string>
  body: unknown
  elapsedMs: number
}

export interface EndpointParameterDef {
  name: string
  in: 'path' | 'query'
  required?: boolean
  defaultValue?: string
  description: string
  options?: string[]
}

export interface RestEndpointDef {
  method: 'GET' | 'POST' | 'DELETE'
  path: string
  tag: string
  summary: string
  parameters?: EndpointParameterDef[]
  sampleBody?: Record<string, unknown>
}
