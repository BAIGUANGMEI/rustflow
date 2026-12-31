/**
 * In-browser virtual control plane mimicking `rustflow-server` (M0–M7).
 * Runs the real `evaluateRulePipeline`, `computeDecayedSlots`,
 * `validateParameters`, secret masking, and RBAC/audit enforcement with zero backend.
 */

import {
  computeDecayedSlots,
  evaluateRulePipeline,
  isTerminalState,
  makeRunState,
} from './rulePipeline'
import { BUILTIN_BLOCK_TYPES } from './scenarios'
import { mergeParameters, validateParameters } from './schemaValidator'
import type {
  ApiKeyRecord,
  Artifact,
  ArtifactKind,
  AuditLogEntry,
  AuthPrincipal,
  AutomationRule,
  BlockDocument,
  BlockType,
  CollisionStrategy,
  ConcurrencyLimit,
  Deployment,
  DomainEvent,
  Flow,
  FlowRun,
  HttpResponse,
  LeaseCheckResult,
  LogEntry,
  PipelineEvaluationResult,
  ProactiveTimer,
  ReactiveBucket,
  RetryPolicy,
  Role,
  RunState,
  StateTransition,
  StateType,
  TaskRun,
  Variable,
  WorkPool,
  WorkQueue,
  Workspace,
} from './types'

export interface TriggerDeploymentResult {
  ok: boolean
  status: number
  error?: string
  flowRun?: FlowRun
  cancelledRunIds: string[]
}

export interface ProposeStateResult {
  ok: boolean
  status: number
  error?: string
  evaluation?: PipelineEvaluationResult
  entityState?: RunState
  version?: number
  transition?: StateTransition
}

export interface LeaseAcquireOutcome {
  result: LeaseCheckResult
  limit?: ConcurrencyLimit
}

export interface WebhookOutcome {
  event: DomainEvent
  firedAutomations: Array<{
    automationId: string
    name: string
    triggeredFlowRunId?: string
    alertMessage?: string
  }>
  armedTimers: ProactiveTimer[]
  disarmedTimerIds: string[]
}

export interface ControlPlaneCounters {
  flowRunsCreated: number
  flowRunsCompleted: number
  flowRunsFailed: number
  flowRunsCancelled: number
  flowRunsCrashed: number
  taskRunsCreated: number
  taskRunsCompleted: number
  taskRunsFailed: number
  eventsIngested: number
  automationsTriggered: number
  webhookRequests: number
}

const ACTIVE_COLLISION_STATES: ReadonlySet<StateType> = new Set([
  'scheduled',
  'pending',
  'running',
  'awaiting_retry',
  'awaiting_concurrency_slot',
])

const ROLE_RANK: Record<Role, number> = {
  viewer: 1,
  operator: 2,
  admin: 3,
}

export function maskBlockData(
  data: Record<string, unknown>,
  secretFields: readonly string[],
): Record<string, unknown> {
  const masked: Record<string, unknown> = { ...data }
  for (const field of secretFields) {
    if (Object.prototype.hasOwnProperty.call(masked, field) && masked[field] !== null) {
      masked[field] = '********'
    }
  }
  return masked
}

function blockKey(slug: string, name: string): string {
  return `${slug}::${name}`
}

export class VirtualControlPlane {
  private seq = 1
  private nowFn: () => number

  flows: Flow[] = []
  deployments: Deployment[] = []
  flowRuns: FlowRun[] = []
  taskRuns: TaskRun[] = []
  transitions: StateTransition[] = []
  logs: LogEntry[] = []
  artifacts: Artifact[] = []
  blockTypes: BlockType[] = []
  blocks: Map<string, BlockDocument> = new Map()
  workspaces: Map<string, Workspace> = new Map()
  apiKeys: ApiKeyRecord[] = []
  auditLogs: AuditLogEntry[] = []
  activePrincipal: AuthPrincipal = {
    actor: 'local-admin',
    role: 'admin',
    workspace: 'default',
    authMethod: 'open_admin',
  }
  rbacEnforced = false
  workPools: WorkPool[] = []
  workQueues: WorkQueue[] = []
  concurrencyLimits: Map<string, ConcurrencyLimit> = new Map()
  automations: AutomationRule[] = []
  reactiveBuckets: Map<string, ReactiveBucket> = new Map()
  proactiveTimers: ProactiveTimer[] = []
  variables: Map<string, Variable> = new Map()
  events: DomainEvent[] = []
  counters: ControlPlaneCounters = {
    flowRunsCreated: 0,
    flowRunsCompleted: 0,
    flowRunsFailed: 0,
    flowRunsCancelled: 0,
    flowRunsCrashed: 0,
    taskRunsCreated: 0,
    taskRunsCompleted: 0,
    taskRunsFailed: 0,
    eventsIngested: 0,
    automationsTriggered: 0,
    webhookRequests: 0,
  }

  constructor(nowFn: () => number = () => Date.now()) {
    this.nowFn = nowFn
    this.reset()
  }

  private nextId(prefix: string): string {
    const num = this.seq++
    return `${prefix}-${num.toString(36).padStart(4, '0')}`
  }

  private now(): number {
    return this.nowFn()
  }

  reset(): void {
    this.seq = 1
    const base = this.now()

    this.activePrincipal = {
      actor: 'local-admin',
      role: 'admin',
      workspace: 'default',
      authMethod: 'open_admin',
    }
    this.rbacEnforced = false

    this.flows = [
      {
        id: 'flow-daily-etl',
        namespace: 'analytics',
        name: 'daily-etl',
        description: '5-step diamond e-commerce order ETL with retry, cache & artifacts',
        labels: { tier: 'gold', lang: 'python' },
        createdAtMs: base - 3600_000,
      },
      {
        id: 'flow-feature-pipeline',
        namespace: 'ml',
        name: 'feature-pipeline',
        description: 'Parallel GPU feature generation pipeline',
        labels: { team: 'ml-platform', pool: 'gpu' },
        createdAtMs: base - 3200_000,
      },
      {
        id: 'flow-order-saga',
        namespace: 'commerce',
        name: 'order-saga',
        description: 'Order payment and fulfillment saga',
        labels: { domain: 'checkout' },
        createdAtMs: base - 2400_000,
      },
      {
        id: 'flow-region-backfill',
        namespace: 'analytics',
        name: 'region-backfill',
        description: 'Schema-validated regional backfill job',
        labels: { schema: 'strict' },
        createdAtMs: base - 1800_000,
      },
    ]

    this.workPools = [
      {
        id: 'pool-process',
        name: 'py-process',
        poolType: 'process',
        paused: false,
        activeWorkers: 2,
        baseJobTemplate: {
          command: ['python', '{{ flow_run.parameters.script }}'],
          env: { RUSTFLOW_ENV: 'prod' },
        },
      },
      {
        id: 'pool-docker',
        name: 'docker-batch',
        poolType: 'docker',
        paused: false,
        activeWorkers: 1,
        baseJobTemplate: {
          image: 'python:3.12-slim',
          command: ['python', '-m', 'pipeline'],
        },
      },
      {
        id: 'pool-k8s',
        name: 'k8s-prod',
        poolType: 'kubernetes',
        paused: false,
        activeWorkers: 1,
        baseJobTemplate: {
          namespace: 'batch-prod',
          service_account: 'rustflow-runner',
          image: 'ghcr.io/example/rustflow-job:0.1.0',
        },
      },
    ]

    this.workQueues = [
      {
        id: 'queue-high',
        workPoolId: 'pool-process',
        name: 'high-priority',
        priority: 1,
        concurrencyLimit: 4,
        paused: false,
        description: 'Latency-sensitive order ETL runs',
      },
      {
        id: 'queue-backfill',
        workPoolId: 'pool-docker',
        name: 'backfill',
        priority: 10,
        concurrencyLimit: 2,
        paused: false,
        description: 'Historical replay & region backfills',
      },
    ]

    this.deployments = [
      {
        id: 'dep-daily-etl',
        flowId: 'flow-daily-etl',
        workPoolId: 'pool-process',
        workQueueId: 'queue-high',
        name: 'prod-hourly',
        scheduleLabel: 'cron: 0 * * * * (UTC)',
        parameters: { batch_size: 500, env: 'prod' },
        parameterSchema: {
          type: 'object',
          properties: {
            batch_size: { type: 'integer', minimum: 1, maximum: 10000 },
            env: { type: 'string', enum: ['dev', 'staging', 'prod'] },
          },
          required: ['batch_size'],
        },
        collisionStrategy: 'enqueue',
        paused: false,
        updatedAtMs: base - 600_000,
      },
      {
        id: 'dep-feature-pipeline',
        flowId: 'flow-feature-pipeline',
        workPoolId: 'pool-docker',
        name: 'gpu-features',
        scheduleLabel: 'interval: every 1800s',
        parameters: { model_version: 'v3', device: 'cuda' },
        parameterSchema: {
          type: 'object',
          properties: {
            model_version: { type: 'string', minLength: 2 },
            device: { type: 'string', enum: ['cpu', 'cuda'] },
          },
        },
        collisionStrategy: 'enqueue',
        paused: false,
        updatedAtMs: base - 500_000,
      },
      {
        id: 'dep-order-saga',
        flowId: 'flow-order-saga',
        workPoolId: 'pool-process',
        name: 'checkout-saga',
        scheduleLabel: 'event-driven webhook',
        parameters: { currency: 'USD', auto_capture: true },
        parameterSchema: {
          type: 'object',
          properties: {
            currency: { type: 'string', enum: ['USD', 'EUR', 'CNY'] },
            auto_capture: { type: 'boolean' },
          },
        },
        collisionStrategy: 'enqueue',
        paused: false,
        updatedAtMs: base - 450_000,
      },
      {
        id: 'dep-backfill-region',
        flowId: 'flow-region-backfill',
        workPoolId: 'pool-docker',
        workQueueId: 'queue-backfill',
        name: 'region-backfill',
        scheduleLabel: 'rrule: FREQ=DAILY;BYHOUR=2',
        parameters: { region: 'us-east-1', batch_size: 500, dry_run: false },
        parameterSchema: {
          type: 'object',
          additionalProperties: false,
          required: ['region', 'batch_size'],
          properties: {
            region: { type: 'string', enum: ['us-east-1', 'eu-west-1', 'ap-east-1'] },
            batch_size: { type: 'integer', minimum: 10, maximum: 5000 },
            dry_run: { type: 'boolean' },
          },
        },
        concurrencyLimit: 1,
        collisionStrategy: 'enqueue',
        paused: false,
        updatedAtMs: base - 300_000,
      },
    ]

    this.concurrencyLimits = new Map([
      [
        'gpu-pool',
        {
          tag: 'gpu-pool',
          maxSlots: 2,
          activeSlots: 0,
          slotDecayPerSecond: 0.5,
          active: true,
          lastDecayAtMs: base,
        },
      ],
      [
        'warehouse-writer',
        {
          tag: 'warehouse-writer',
          maxSlots: 4,
          activeSlots: 1,
          slotDecayPerSecond: 0,
          active: true,
          lastDecayAtMs: base,
        },
      ],
    ])

    this.automations = [
      {
        id: 'auto-webhook-deploy',
        name: 'webhook-trigger-etl',
        enabled: true,
        triggerSpec: {
          kind: 'reactive',
          eventNamePrefix: 'rustflow.webhook.deploy-trigger',
          threshold: 2,
          withinMs: 60_000,
        },
        actionsSpec: [
          { kind: 'trigger_deployment', deploymentId: 'dep-daily-etl' },
          { kind: 'log_alert', level: 'info', message: 'Webhook threshold (2/2) reached — triggered daily-etl' },
        ],
        fireCount: 0,
      },
      {
        id: 'auto-sla-watchdog',
        name: 'flow-sla-watchdog',
        enabled: true,
        triggerSpec: {
          kind: 'proactive',
          afterEventPrefix: 'rustflow.flow-run.running',
          expectEventPrefix: 'rustflow.flow-run.completed',
          resourceKind: 'flow_run',
          withinMs: 4000,
        },
        actionsSpec: [
          { kind: 'log_alert', level: 'warn', message: 'SLA watchdog expired before flow completed' },
        ],
        fireCount: 0,
      },
    ]

    this.reactiveBuckets = new Map()
    this.proactiveTimers = []

    this.variables = new Map([
      [
        'warehouse_dsn',
        {
          key: 'warehouse_dsn',
          value: 'postgres://readonly@analytics.internal:5432/mart',
          isSecret: true,
          description: 'Encrypted via AES-256-GCM when server.secret_key is set',
          updatedAtMs: base - 7200_000,
        },
      ],
      [
        'default_region',
        {
          key: 'default_region',
          value: 'us-east-1',
          isSecret: false,
          description: 'Fallback deployment region parameter',
          updatedAtMs: base - 5400_000,
        },
      ],
    ])

    // M7: Built-in block types + seeded typed encrypted blocks
    this.blockTypes = BUILTIN_BLOCK_TYPES.map((bt) => ({
      ...bt,
      secretFields: [...bt.secretFields],
    }))
    this.blocks = new Map([
      [
        blockKey('postgres-connector', 'analytics-dw'),
        {
          blockTypeSlug: 'postgres-connector',
          name: 'analytics-dw',
          description: 'Primary analytics PostgreSQL warehouse',
          data: {
            host: 'pg.analytics.internal',
            port: 5432,
            database: 'mart',
            username: 'rustflow_etl',
            password: 'super-secret-pg-password',
            ssl_mode: 'require',
          },
          updatedAtMs: base - 4800_000,
        },
      ],
      [
        blockKey('slack-webhook', 'ops-alerts'),
        {
          blockTypeSlug: 'slack-webhook',
          name: 'ops-alerts',
          description: 'SLA & failure alert channel',
          data: {
            url: 'https://hooks.slack.com/services/T000/B000/SECRET_TOKEN',
            channel: '#data-ops',
            username: 'rustflow-bot',
          },
          updatedAtMs: base - 3600_000,
        },
      ],
    ])

    // M7: Workspaces, dynamic API keys & audit logs
    this.workspaces = new Map([
      [
        'default',
        {
          name: 'default',
          description: 'Default workspace (protected from deletion)',
          createdAtMs: base - 86_400_000,
        },
      ],
      [
        'ml-prod',
        {
          name: 'ml-prod',
          description: 'Isolated workspace for ML feature pipelines',
          createdAtMs: base - 43_200_000,
        },
      ],
    ])

    this.apiKeys = [
      {
        id: 'key-seed-1',
        name: 'ci-readonly',
        prefix: 'rf_9a4c',
        role: 'viewer',
        workspace: 'default',
        revoked: false,
        createdAtMs: base - 10_800_000,
      },
    ]

    this.auditLogs = [
      {
        id: 'aud-seed-1',
        actor: 'local-admin',
        role: 'admin',
        workspace: 'default',
        method: 'POST',
        path: '/api/v1/blocks',
        status: 200,
        timestampMs: base - 4800_000,
      },
      {
        id: 'aud-seed-2',
        actor: 'local-admin',
        role: 'admin',
        workspace: 'default',
        method: 'POST',
        path: '/api/v1/auth/keys',
        status: 201,
        timestampMs: base - 10_800_000,
      },
    ]

    // Seed two runs so REST explorer, DAG view, and Artifacts panel are immediately populated.
    this.flowRuns = [
      {
        id: 'run-seed-etl',
        flowId: 'flow-daily-etl',
        flowLabel: 'analytics/daily-etl',
        deploymentId: 'dep-daily-etl',
        deploymentName: 'prod-hourly',
        name: 'daily-etl-seed-run',
        state: makeRunState('completed', { message: 'All 5 DAG steps finished', timestampMs: base - 120_000 }),
        version: 3,
        parameters: { batch_size: 500, env: 'prod' },
        createdAtMs: base - 120_895,
        startedAtMs: base - 120_895,
        endedAtMs: base - 120_000,
        scenarioKey: 'daily-etl',
      },
      {
        id: 'run-seed-scheduled',
        flowId: 'flow-feature-pipeline',
        flowLabel: 'ml/feature-pipeline',
        deploymentId: 'dep-feature-pipeline',
        deploymentName: 'gpu-features',
        name: 'feature-pipeline-queued',
        state: makeRunState('scheduled', { message: 'Waiting for worker claim', timestampMs: base - 15_000 }),
        version: 1,
        parameters: { model_version: 'v3', device: 'cuda' },
        createdAtMs: base - 15_000,
        scenarioKey: 'ml-feature-pipeline',
      },
    ]

    // Diamond DAG edges for run-seed-etl
    this.taskRuns = [
      {
        id: 'task-seed-1',
        flowRunId: 'run-seed-etl',
        name: 'extract-orders',
        state: makeRunState('completed', { timestampMs: base - 120_474 }),
        version: 4,
        attempt: 2,
        upstreamTaskRunIds: [],
        startedAtMs: base - 120_895,
        endedAtMs: base - 120_474,
        offsetMs: 0,
        durationMs: 421,
        tags: ['retry'],
      },
      {
        id: 'task-seed-2',
        flowRunId: 'run-seed-etl',
        name: 'validate-schema',
        state: makeRunState('completed', { timestampMs: base - 120_324 }),
        version: 2,
        attempt: 1,
        upstreamTaskRunIds: ['task-seed-1'],
        startedAtMs: base - 120_474,
        endedAtMs: base - 120_324,
        offsetMs: 421,
        durationMs: 150,
        tags: [],
      },
      {
        id: 'task-seed-3',
        flowRunId: 'run-seed-etl',
        name: 'enrich-fx-rates',
        state: makeRunState('completed', {
          message: 'cache hit',
          dataRef: 's3://rustflow-results/orders-fx-2026-12-30.json',
          timestampMs: base - 120_439,
        }),
        version: 2,
        attempt: 1,
        cacheKey: 'cache:orders-fx-2026-12-30',
        dataRef: 's3://rustflow-results/orders-fx-2026-12-30.json',
        upstreamTaskRunIds: ['task-seed-1'],
        startedAtMs: base - 120_474,
        endedAtMs: base - 120_439,
        offsetMs: 421,
        durationMs: 35,
        tags: ['cached'],
      },
      {
        id: 'task-seed-4',
        flowRunId: 'run-seed-etl',
        name: 'aggregate-regions',
        state: makeRunState('completed', { timestampMs: base - 120_124 }),
        version: 2,
        attempt: 1,
        upstreamTaskRunIds: ['task-seed-2', 'task-seed-3'],
        startedAtMs: base - 120_324,
        endedAtMs: base - 120_124,
        offsetMs: 571,
        durationMs: 200,
        tags: [],
      },
      {
        id: 'task-seed-5',
        flowRunId: 'run-seed-etl',
        name: 'publish-digest',
        state: makeRunState('completed', { timestampMs: base - 120_000 }),
        version: 2,
        attempt: 1,
        upstreamTaskRunIds: ['task-seed-4'],
        startedAtMs: base - 120_124,
        endedAtMs: base - 120_000,
        offsetMs: 771,
        durationMs: 124,
        tags: [],
      },
    ]

    this.artifacts = [
      {
        id: 'art-seed-1',
        key: 'etl-summary',
        kind: 'markdown',
        flowRunId: 'run-seed-etl',
        taskRunId: 'task-seed-5',
        description: 'Daily revenue reconciliation report',
        data: {
          markdown: '### Daily Order ETL Summary\n- Orders processed: **500**\n- FX cache hit: `enrich-fx-rates`\n- SHA-256 digest verified',
        },
        createdAtMs: base - 120_000,
      },
      {
        id: 'art-seed-2',
        key: 'regional-revenue',
        kind: 'table',
        flowRunId: 'run-seed-etl',
        taskRunId: 'task-seed-4',
        description: 'Aggregated orders by region',
        data: {
          rows: [
            { region: 'us-east-1', orders: 210, revenue_usd: '$48,210' },
            { region: 'eu-west-1', orders: 165, revenue_usd: '$36,940' },
            { region: 'ap-east-1', orders: 125, revenue_usd: '$29,480' },
          ],
        },
        createdAtMs: base - 120_120,
      },
      {
        id: 'art-seed-3',
        key: 'reconcile-progress',
        kind: 'progress',
        flowRunId: 'run-seed-etl',
        description: 'ETL completion progress',
        data: { progress: 100 },
        createdAtMs: base - 120_000,
      },
      {
        id: 'art-seed-4',
        key: 'digest-location',
        kind: 'link',
        flowRunId: 'run-seed-etl',
        description: 'Exported JSON digest reference',
        data: {
          link: 'https://github.com/BAIGUANGMEI/rustflow',
          link_text: 'rustflow repository (s3://rustflow-results/orders-fx-2026-12-30.json)',
        },
        createdAtMs: base - 120_000,
      },
    ]

    this.transitions = [
      {
        id: 'tr-seed-1',
        entityKind: 'flow_run',
        entityId: 'run-seed-etl',
        entityName: 'daily-etl-seed-run',
        flowRunId: 'run-seed-etl',
        fromState: 'scheduled',
        toState: 'running',
        decisionKind: 'accept',
        reason: 'accepted by RulePipeline',
        versionAfter: 2,
        timestampMs: base - 120_895,
        ruleTrace: [
          { ruleName: 'terminal_state_guard', verdict: 'continue', reason: 'state `scheduled` is non-terminal' },
          { ruleName: 'cancellation_propagator', verdict: 'continue' },
          { ruleName: 'cache_lookup', verdict: 'continue', reason: 'no cached result' },
          { ruleName: 'concurrency_gate', verdict: 'continue', reason: 'not_required' },
          { ruleName: 'retry_policy', verdict: 'skipped' },
        ],
      },
      {
        id: 'tr-seed-2',
        entityKind: 'task_run',
        entityId: 'task-seed-3',
        entityName: 'enrich-fx-rates',
        flowRunId: 'run-seed-etl',
        fromState: 'pending',
        toState: 'completed',
        decisionKind: 'reject',
        reason: 'cache hit',
        versionAfter: 2,
        timestampMs: base - 120_439,
        ruleTrace: [
          { ruleName: 'terminal_state_guard', verdict: 'continue', reason: 'state `pending` is non-terminal' },
          { ruleName: 'cancellation_propagator', verdict: 'continue' },
          { ruleName: 'cache_lookup', verdict: 'short_circuit', reason: 'cache hit' },
        ],
      },
      {
        id: 'tr-seed-3',
        entityKind: 'flow_run',
        entityId: 'run-seed-etl',
        entityName: 'daily-etl-seed-run',
        flowRunId: 'run-seed-etl',
        fromState: 'running',
        toState: 'completed',
        decisionKind: 'accept',
        reason: 'accepted by RulePipeline',
        versionAfter: 3,
        timestampMs: base - 120_000,
        ruleTrace: [
          { ruleName: 'terminal_state_guard', verdict: 'continue', reason: 'state `running` is non-terminal' },
          { ruleName: 'cancellation_propagator', verdict: 'continue' },
          { ruleName: 'cache_lookup', verdict: 'skipped' },
          { ruleName: 'concurrency_gate', verdict: 'skipped' },
          { ruleName: 'retry_policy', verdict: 'skipped' },
        ],
      },
    ]

    this.logs = [
      {
        id: 'log-seed-1',
        flowRunId: 'run-seed-etl',
        taskRunId: 'task-seed-1',
        level: 'WARN',
        logger: 'extract-orders',
        message: 'Transient timeout on attempt 1; RetryPolicyRule scheduled retry after 260ms',
        timestampMs: base - 120_650,
      },
      {
        id: 'log-seed-2',
        flowRunId: 'run-seed-etl',
        taskRunId: 'task-seed-3',
        level: 'INFO',
        logger: 'enrich-fx-rates',
        message: 'CacheLookupRule short-circuited to Completed (s3://rustflow-results/orders-fx-2026-12-30.json)',
        timestampMs: base - 120_439,
      },
      {
        id: 'log-seed-3',
        flowRunId: 'run-seed-etl',
        taskRunId: 'task-seed-5',
        level: 'INFO',
        logger: 'publish-digest',
        message: 'SHA-256 report digest written and 4 artifacts published',
        timestampMs: base - 120_002,
      },
    ]

    this.events = [
      {
        id: 'evt-seed-2',
        name: 'rustflow.flow-run.completed',
        resourceKind: 'flow_run',
        resourceId: 'run-seed-etl',
        payload: { flow: 'analytics/daily-etl', duration_ms: 895 },
        occurredAtMs: base - 120_000,
      },
      {
        id: 'evt-seed-1',
        name: 'rustflow.flow-run.scheduled',
        resourceKind: 'flow_run',
        resourceId: 'run-seed-scheduled',
        payload: { deployment: 'gpu-features' },
        occurredAtMs: base - 15_000,
      },
    ]

    this.counters = {
      flowRunsCreated: 2,
      flowRunsCompleted: 1,
      flowRunsFailed: 0,
      flowRunsCancelled: 0,
      flowRunsCrashed: 0,
      taskRunsCreated: 5,
      taskRunsCompleted: 5,
      taskRunsFailed: 0,
      eventsIngested: 2,
      automationsTriggered: 0,
      webhookRequests: 0,
    }
  }

  emitEvent(
    name: string,
    resourceKind: string,
    resourceId: string,
    payload: Record<string, unknown> = {},
  ): DomainEvent {
    const evt: DomainEvent = {
      id: this.nextId('evt'),
      name,
      resourceKind,
      resourceId,
      payload,
      occurredAtMs: this.now(),
    }
    this.events.unshift(evt)
    if (this.events.length > 200) {
      this.events.length = 200
    }
    this.counters.eventsIngested += 1
    return evt
  }

  appendLog(
    flowRunId: string,
    level: LogEntry['level'],
    logger: string,
    message: string,
    taskRunId?: string,
  ): LogEntry {
    const entry: LogEntry = {
      id: this.nextId('log'),
      flowRunId,
      taskRunId,
      level,
      logger,
      message,
      timestampMs: this.now(),
    }
    this.logs.push(entry)
    return entry
  }

  recordAudit(method: string, path: string, status: number): AuditLogEntry {
    const entry: AuditLogEntry = {
      id: this.nextId('aud'),
      actor: this.activePrincipal.actor,
      role: this.activePrincipal.role,
      workspace: this.activePrincipal.workspace,
      method,
      path,
      status,
      timestampMs: this.now(),
    }
    this.auditLogs.unshift(entry)
    if (this.auditLogs.length > 120) {
      this.auditLogs.length = 120
    }
    return entry
  }

  setRbacEnforced(enabled: boolean): void {
    this.rbacEnforced = enabled
  }

  setPrincipal(role: Role, workspace: string): void {
    this.activePrincipal = {
      actor: role === 'admin' ? 'local-admin' : role === 'operator' ? 'ops-user' : 'ci-viewer',
      role,
      workspace: this.workspaces.has(workspace) ? workspace : 'default',
      authMethod: this.rbacEnforced ? 'scoped_api_key' : 'open_admin',
    }
  }

  private checkRole(required: Role): { ok: true } | { ok: false; status: number; error: string } {
    if (!this.rbacEnforced) return { ok: true }
    if (ROLE_RANK[this.activePrincipal.role] >= ROLE_RANK[required]) {
      return { ok: true }
    }
    return {
      ok: false,
      status: 403,
      error: `forbidden: role \`${this.activePrincipal.role}\` requires \`${required}\``,
    }
  }

  private getFlowLabel(flowId: string): string {
    const flow = this.flows.find((f) => f.id === flowId)
    return flow ? `${flow.namespace}/${flow.name}` : flowId
  }

  setDeploymentPolicy(
    deploymentId: string,
    concurrencyLimit: number | undefined,
    collisionStrategy: CollisionStrategy,
  ): void {
    const dep = this.deployments.find((d) => d.id === deploymentId)
    if (!dep) return
    dep.concurrencyLimit = concurrencyLimit
    dep.collisionStrategy = collisionStrategy
    dep.updatedAtMs = this.now()
  }

  triggerDeployment(
    deploymentId: string,
    overrides?: unknown,
    name?: string,
  ): TriggerDeploymentResult {
    const dep = this.deployments.find((d) => d.id === deploymentId)
    if (!dep) {
      return { ok: false, status: 404, error: `deployment ${deploymentId} not found`, cancelledRunIds: [] }
    }

    const merged = mergeParameters(dep.parameters, overrides)
    const validation = validateParameters(dep.parameterSchema, merged)
    if (!validation.valid) {
      return {
        ok: false,
        status: 400,
        error: `parameter validation failed: ${validation.errors.join('; ')}`,
        cancelledRunIds: [],
      }
    }

    const cancelledRunIds: string[] = []
    if (typeof dep.concurrencyLimit === 'number' && dep.concurrencyLimit > 0) {
      const activeRuns = this.flowRuns.filter(
        (r) => r.deploymentId === dep.id && ACTIVE_COLLISION_STATES.has(r.state.stateType),
      )
      if (activeRuns.length >= dep.concurrencyLimit) {
        if (dep.collisionStrategy === 'cancel_new') {
          const cancelledRun = this.createFlowRunRecord(
            dep,
            (merged as Record<string, unknown>) ?? {},
            name,
            makeRunState('cancelled', {
              message: `cancelled by collision_strategy=cancel_new (limit ${dep.concurrencyLimit})`,
              timestampMs: this.now(),
            }),
          )
          this.counters.flowRunsCancelled += 1
          this.emitEvent('rustflow.flow-run.cancelled', 'flow_run', cancelledRun.id, {
            reason: 'collision_strategy: cancel_new',
          })
          return {
            ok: false,
            status: 409,
            error: `deployment concurrency limit (${dep.concurrencyLimit}) reached; new run cancelled`,
            flowRun: cancelledRun,
            cancelledRunIds: [cancelledRun.id],
          }
        }
        if (dep.collisionStrategy === 'cancel_old') {
          for (const oldRun of activeRuns) {
            const res = this.cancelFlowRun(oldRun.id, 'cancelled by collision_strategy=cancel_old')
            if (res.ok) cancelledRunIds.push(oldRun.id)
          }
        }
      }
    }

    const run = this.createFlowRunRecord(
      dep,
      (merged as Record<string, unknown>) ?? {},
      name,
      makeRunState('scheduled', {
        message: dep.concurrencyLimit ? `collision_strategy=${dep.collisionStrategy}` : 'Queued for execution',
        timestampMs: this.now(),
      }),
    )
    this.emitEvent('rustflow.flow-run.scheduled', 'flow_run', run.id, {
      deployment: dep.name,
      flow: run.flowLabel,
    })
    return { ok: true, status: 201, flowRun: run, cancelledRunIds }
  }

  private createFlowRunRecord(
    dep: Deployment,
    parameters: Record<string, unknown>,
    name: string | undefined,
    initialState: RunState,
  ): FlowRun {
    const now = this.now()
    const run: FlowRun = {
      id: this.nextId('run'),
      flowId: dep.flowId,
      flowLabel: this.getFlowLabel(dep.flowId),
      deploymentId: dep.id,
      deploymentName: dep.name,
      name: name?.trim() || `${dep.name}-${this.seq}`,
      state: initialState,
      version: 1,
      parameters,
      createdAtMs: now,
      endedAtMs: isTerminalState(initialState.stateType) ? now : undefined,
    }
    this.flowRuns.unshift(run)
    this.counters.flowRunsCreated += 1
    return run
  }

  createTaskRun(
    flowRunId: string,
    name: string,
    offsetMs = 0,
    tags: string[] = [],
    upstreamTaskRunIds: string[] = [],
  ): TaskRun | null {
    const run = this.flowRuns.find((r) => r.id === flowRunId)
    if (!run) return null
    const now = this.now()
    const task: TaskRun = {
      id: this.nextId('task'),
      flowRunId,
      name,
      state: makeRunState('pending', { timestampMs: now }),
      version: 1,
      attempt: 1,
      upstreamTaskRunIds: [...upstreamTaskRunIds],
      offsetMs,
      durationMs: 0,
      tags: [...tags],
    }
    this.taskRuns.push(task)
    this.counters.taskRunsCreated += 1
    return task
  }

  createArtifact(input: {
    key?: string
    kind: ArtifactKind
    flowRunId?: string
    taskRunId?: string
    description?: string
    data: Record<string, unknown>
  }): Artifact {
    const art: Artifact = {
      id: this.nextId('art'),
      key: input.key,
      kind: input.kind,
      flowRunId: input.flowRunId,
      taskRunId: input.taskRunId,
      description: input.description,
      data: { ...input.data },
      createdAtMs: this.now(),
    }
    this.artifacts.unshift(art)
    return art
  }

  listArtifacts(filter: { flowRunId?: string; kind?: string; key?: string } = {}): Artifact[] {
    return this.artifacts.filter((a) => {
      if (filter.flowRunId && a.flowRunId !== filter.flowRunId) return false
      if (filter.kind && a.kind !== filter.kind) return false
      if (filter.key && a.key !== filter.key) return false
      return true
    })
  }

  deleteArtifact(id: string): boolean {
    const idx = this.artifacts.findIndex((a) => a.id === id)
    if (idx === -1) return false
    this.artifacts.splice(idx, 1)
    return true
  }

  saveBlock(
    blockTypeSlug: string,
    name: string,
    data: Record<string, unknown>,
    description?: string,
  ): { ok: true; block: BlockDocument } | { ok: false; status: number; error: string } {
    const bt = this.blockTypes.find((t) => t.slug === blockTypeSlug)
    if (!bt) {
      return { ok: false, status: 404, error: `block_type \`${blockTypeSlug}\` not found` }
    }
    if (!name.trim()) {
      return { ok: false, status: 400, error: 'block name must not be empty' }
    }
    const validation = validateParameters(bt.schema, data)
    if (!validation.valid) {
      return {
        ok: false,
        status: 400,
        error: `block schema validation failed: ${validation.errors.join('; ')}`,
      }
    }
    const stored: BlockDocument = {
      blockTypeSlug,
      name: name.trim(),
      description,
      data: { ...data },
      updatedAtMs: this.now(),
    }
    this.blocks.set(blockKey(blockTypeSlug, stored.name), stored)
    return {
      ok: true,
      block: {
        ...stored,
        data: maskBlockData(stored.data, bt.secretFields),
      },
    }
  }

  listBlocks(blockTypeSlug?: string): BlockDocument[] {
    const results: BlockDocument[] = []
    for (const doc of this.blocks.values()) {
      if (blockTypeSlug && doc.blockTypeSlug !== blockTypeSlug) continue
      const bt = this.blockTypes.find((t) => t.slug === doc.blockTypeSlug)
      results.push({
        ...doc,
        data: maskBlockData(doc.data, bt?.secretFields ?? []),
      })
    }
    return results
  }

  loadBlock(blockTypeSlug: string, name: string): BlockDocument | undefined {
    const doc = this.blocks.get(blockKey(blockTypeSlug, name))
    return doc ? { ...doc, data: { ...doc.data } } : undefined
  }

  deleteBlock(blockTypeSlug: string, name: string): boolean {
    return this.blocks.delete(blockKey(blockTypeSlug, name))
  }

  deleteAutomation(id: string): boolean {
    const idx = this.automations.findIndex((a) => a.id === id)
    if (idx === -1) return false
    this.automations.splice(idx, 1)
    return true
  }

  createApiKey(
    name: string,
    role: Role = 'operator',
    workspace = 'default',
  ): { record: ApiKeyRecord; apiKey: string } {
    const suffix = `${Date.now().toString(36)}${this.seq.toString(36).padStart(4, '0')}`
    const prefix = `rf_${suffix.slice(-4)}`
    const plaintext = `${prefix}_${suffix}_sandbox`
    const record: ApiKeyRecord = {
      id: this.nextId('key'),
      name: name.trim() || 'unnamed-key',
      prefix,
      role,
      workspace,
      revoked: false,
      createdAtMs: this.now(),
    }
    this.apiKeys.unshift(record)
    return { record, apiKey: plaintext }
  }

  revokeApiKey(id: string): boolean {
    const key = this.apiKeys.find((k) => k.id === id)
    if (!key) return false
    key.revoked = true
    return true
  }

  upsertWorkspace(name: string, description = ''): { ok: true; workspace: Workspace } | { ok: false; status: number; error: string } {
    const trimmed = name.trim()
    if (!trimmed) {
      return { ok: false, status: 400, error: 'workspace name must not be empty' }
    }
    const ws: Workspace = {
      name: trimmed,
      description,
      createdAtMs: this.workspaces.get(trimmed)?.createdAtMs ?? this.now(),
    }
    this.workspaces.set(trimmed, ws)
    return { ok: true, workspace: ws }
  }

  deleteWorkspace(name: string): { ok: true; deleted: boolean } | { ok: false; status: number; error: string } {
    if (name === 'default') {
      return { ok: false, status: 400, error: 'default workspace cannot be deleted' }
    }
    return { ok: true, deleted: this.workspaces.delete(name) }
  }

  proposeFlowState(
    flowRunId: string,
    proposed: RunState,
    expectedVersion?: number,
  ): ProposeStateResult {
    const run = this.flowRuns.find((r) => r.id === flowRunId)
    if (!run) {
      return { ok: false, status: 404, error: `flow_run ${flowRunId} not found` }
    }
    if (expectedVersion !== undefined && run.version !== expectedVersion) {
      return {
        ok: false,
        status: 409,
        error: `version mismatch: expected ${expectedVersion}, actual ${run.version}`,
      }
    }

    const fromState = run.state.stateType
    const evaluation = evaluateRulePipeline({
      currentState: fromState,
      proposedState: proposed,
      leaseCheck: { kind: 'not_required' },
      attempt: 1,
      nowMs: this.now(),
    })

    const nextState =
      evaluation.decision.kind === 'accept'
        ? evaluation.decision.state
        : evaluation.decision.kind === 'reject'
          ? evaluation.decision.replacement
          : undefined

    const transition: StateTransition = {
      id: this.nextId('tr'),
      entityKind: 'flow_run',
      entityId: run.id,
      entityName: run.name,
      flowRunId: run.id,
      fromState,
      toState: nextState ? nextState.stateType : fromState,
      decisionKind: evaluation.decision.kind,
      reason:
        evaluation.decision.kind === 'accept'
          ? 'accepted by RulePipeline'
          : evaluation.decision.reason,
      versionAfter: nextState ? run.version + 1 : run.version,
      timestampMs: this.now(),
      ruleTrace: evaluation.trace,
    }
    this.transitions.push(transition)

    if (!nextState) {
      return {
        ok: false,
        status: 409,
        error: evaluation.decision.kind === 'accept' ? '' : evaluation.decision.reason,
        evaluation,
        entityState: run.state,
        version: run.version,
        transition,
      }
    }

    run.state = nextState
    run.version += 1
    if (nextState.stateType === 'running' && run.startedAtMs === undefined) {
      run.startedAtMs = this.now()
    }
    if (isTerminalState(nextState.stateType)) {
      run.endedAtMs = this.now()
      if (nextState.stateType === 'completed') this.counters.flowRunsCompleted += 1
      if (nextState.stateType === 'failed') this.counters.flowRunsFailed += 1
      if (nextState.stateType === 'cancelled') this.counters.flowRunsCancelled += 1
      if (nextState.stateType === 'crashed') this.counters.flowRunsCrashed += 1
    }

    const evtName = `rustflow.flow-run.${nextState.stateType.replace(/_/g, '-')}`
    this.emitEvent(evtName, 'flow_run', run.id, { flow: run.flowLabel, version: run.version })
    this.evaluateProactiveTriggersForEvent(evtName, run.id)

    return {
      ok: true,
      status: 200,
      evaluation,
      entityState: run.state,
      version: run.version,
      transition,
    }
  }

  proposeTaskState(
    taskRunId: string,
    proposed: RunState,
    options: {
      expectedVersion?: number
      cachedResultRef?: string
      leaseCheck?: LeaseCheckResult
      retryPolicy?: RetryPolicy
    } = {},
  ): ProposeStateResult {
    const task = this.taskRuns.find((t) => t.id === taskRunId)
    if (!task) {
      return { ok: false, status: 404, error: `task_run ${taskRunId} not found` }
    }
    if (options.expectedVersion !== undefined && task.version !== options.expectedVersion) {
      return {
        ok: false,
        status: 409,
        error: `version mismatch: expected ${options.expectedVersion}, actual ${task.version}`,
      }
    }
    const parent = this.flowRuns.find((r) => r.id === task.flowRunId)
    const fromState = task.state.stateType
    const evaluation = evaluateRulePipeline({
      currentState: fromState,
      proposedState: proposed,
      parentFlowState: parent?.state.stateType,
      cachedResultRef: options.cachedResultRef,
      leaseCheck: options.leaseCheck ?? { kind: 'not_required' },
      retryPolicy: options.retryPolicy,
      attempt: task.attempt,
      nowMs: this.now(),
    })

    const nextState =
      evaluation.decision.kind === 'accept'
        ? evaluation.decision.state
        : evaluation.decision.kind === 'reject'
          ? evaluation.decision.replacement
          : undefined

    const transition: StateTransition = {
      id: this.nextId('tr'),
      entityKind: 'task_run',
      entityId: task.id,
      entityName: task.name,
      flowRunId: task.flowRunId,
      fromState,
      toState: nextState ? nextState.stateType : fromState,
      decisionKind: evaluation.decision.kind,
      reason:
        evaluation.decision.kind === 'accept'
          ? 'accepted by RulePipeline'
          : evaluation.decision.reason,
      versionAfter: nextState ? task.version + 1 : task.version,
      timestampMs: this.now(),
      ruleTrace: evaluation.trace,
    }
    this.transitions.push(transition)

    if (!nextState) {
      if (evaluation.decision.kind === 'delay') {
        task.state = makeRunState('awaiting_concurrency_slot', {
          message: evaluation.decision.reason,
          timestampMs: this.now(),
        })
        if (!task.tags.includes('awaiting_slot')) task.tags.push('awaiting_slot')
      }
      if (evaluation.decision.kind === 'abort') {
        if (!task.tags.includes('aborted')) task.tags.push('aborted')
      }
      return {
        ok: false,
        status: evaluation.decision.kind === 'delay' ? 429 : 409,
        error: evaluation.decision.kind === 'accept' ? '' : evaluation.decision.reason,
        evaluation,
        entityState: task.state,
        version: task.version,
        transition,
      }
    }

    task.state = nextState
    task.version += 1
    if (nextState.dataRef) {
      task.dataRef = nextState.dataRef
      if (!task.tags.includes('cached')) task.tags.push('cached')
    }
    if (nextState.stateType === 'running' && task.startedAtMs === undefined) {
      task.startedAtMs = this.now()
    }
    if (nextState.stateType === 'awaiting_retry') {
      task.attempt += 1
      if (!task.tags.includes('retry')) task.tags.push('retry')
    }
    if (isTerminalState(nextState.stateType)) {
      task.endedAtMs = this.now()
      if (nextState.stateType === 'completed') this.counters.taskRunsCompleted += 1
      if (nextState.stateType === 'failed') this.counters.taskRunsFailed += 1
    }

    return {
      ok: true,
      status: 200,
      evaluation,
      entityState: task.state,
      version: task.version,
      transition,
    }
  }

  cancelFlowRun(flowRunId: string, reason = 'operator requested abort'): ProposeStateResult {
    const run = this.flowRuns.find((r) => r.id === flowRunId)
    if (!run) {
      return { ok: false, status: 404, error: `flow_run ${flowRunId} not found` }
    }
    if (isTerminalState(run.state.stateType)) {
      return this.proposeFlowState(
        flowRunId,
        makeRunState('cancelled', { message: reason, timestampMs: this.now() }),
      )
    }
    const res = this.proposeFlowState(
      flowRunId,
      makeRunState('cancelling', { message: reason, timestampMs: this.now() }),
    )
    if (!res.ok) return res
    this.appendLog(flowRunId, 'WARN', 'rustflow-server', `Cancellation requested: ${reason}`)
    return this.proposeFlowState(
      flowRunId,
      makeRunState('cancelled', { message: reason, timestampMs: this.now() }),
    )
  }

  upsertConcurrencyLimit(
    tag: string,
    maxSlots: number,
    slotDecayPerSecond = 0,
    active = true,
  ): ConcurrencyLimit {
    const now = this.now()
    const existing = this.concurrencyLimits.get(tag)
    const activeSlots = existing ? computeDecayedSlots(existing, now) : 0
    const next: ConcurrencyLimit = {
      tag,
      maxSlots: Math.max(0, Math.floor(maxSlots)),
      activeSlots,
      slotDecayPerSecond: Math.max(0, slotDecayPerSecond),
      active,
      lastDecayAtMs: now,
    }
    this.concurrencyLimits.set(tag, next)
    return next
  }

  getConcurrencyLimitSnapshot(tag: string): ConcurrencyLimit | undefined {
    const limit = this.concurrencyLimits.get(tag)
    if (!limit) return undefined
    const decayed = computeDecayedSlots(limit, this.now())
    return { ...limit, activeSlots: decayed }
  }

  acquireConcurrencyLease(tag: string, slots = 1, ttlMs = 30_000): LeaseAcquireOutcome {
    const limit = this.concurrencyLimits.get(tag)
    if (!limit || !limit.active) {
      return { result: { kind: limit ? 'inactive' : 'not_required' }, limit }
    }
    const now = this.now()
    const liveActive = computeDecayedSlots(limit, now)
    limit.activeSlots = liveActive
    limit.lastDecayAtMs = now

    if (liveActive + slots > limit.maxSlots + 1e-9) {
      const retryAfterMs = limit.slotDecayPerSecond > 0
        ? Math.max(150, Math.round(((liveActive + slots - limit.maxSlots) / limit.slotDecayPerSecond) * 1000))
        : 280
      return {
        result: {
          kind: 'exhausted',
          retryAfterMs,
          activeSlots: Number(liveActive.toFixed(2)),
          maxSlots: limit.maxSlots,
        },
        limit: { ...limit },
      }
    }

    limit.activeSlots = Number((liveActive + slots).toFixed(4))
    const leaseId = this.nextId('lease')
    return {
      result: {
        kind: 'acquired',
        leaseId,
        expiresAtMs: now + ttlMs,
        ttlMs,
      },
      limit: { ...limit },
    }
  }

  releaseConcurrencyLease(tag: string, slots = 1): void {
    const limit = this.concurrencyLimits.get(tag)
    if (!limit) return
    const now = this.now()
    const liveActive = computeDecayedSlots(limit, now)
    limit.lastDecayAtMs = now
    if (limit.slotDecayPerSecond <= 0) {
      limit.activeSlots = Math.max(0, Number((liveActive - slots).toFixed(4)))
    } else {
      limit.activeSlots = liveActive
    }
  }

  ingestWebhook(slug: string, payload: Record<string, unknown> = {}): WebhookOutcome {
    const now = this.now()
    this.counters.webhookRequests += 1
    const event = this.emitEvent(`rustflow.webhook.${slug}`, 'webhook', slug, payload)
    const firedAutomations: WebhookOutcome['firedAutomations'] = []

    for (const rule of this.automations) {
      if (!rule.enabled || rule.triggerSpec.kind !== 'reactive') continue
      if (!event.name.startsWith(rule.triggerSpec.eventNamePrefix)) continue
      if (rule.triggerSpec.resourceKind && event.resourceKind !== rule.triggerSpec.resourceKind) continue

      let bucket = this.reactiveBuckets.get(rule.id)
      if (!bucket || now - bucket.windowStartMs > rule.triggerSpec.withinMs) {
        bucket = { automationId: rule.id, count: 0, windowStartMs: now, triggered: false }
      }
      bucket.count += 1
      this.reactiveBuckets.set(rule.id, bucket)

      if (!bucket.triggered && bucket.count >= rule.triggerSpec.threshold) {
        bucket.triggered = true
        rule.fireCount += 1
        rule.lastFiredAtMs = now
        this.counters.automationsTriggered += 1

        let triggeredFlowRunId: string | undefined
        let alertMessage: string | undefined
        for (const action of rule.actionsSpec) {
          if (action.kind === 'trigger_deployment') {
            const res = this.triggerDeployment(
              action.deploymentId,
              undefined,
              `auto-triggered-${slug}`,
            )
            if (res.flowRun) triggeredFlowRunId = res.flowRun.id
          } else if (action.kind === 'log_alert') {
            alertMessage = action.message
            this.emitEvent('rustflow.automation.alert', 'automation', rule.id, {
              level: action.level,
              message: action.message,
              automation: rule.name,
            })
          }
        }
        firedAutomations.push({
          automationId: rule.id,
          name: rule.name,
          triggeredFlowRunId,
          alertMessage,
        })
        this.reactiveBuckets.set(rule.id, {
          automationId: rule.id,
          count: 0,
          windowStartMs: now,
          triggered: false,
        })
      }
    }

    const { armedTimers, disarmedTimerIds } = this.evaluateProactiveTriggersForEvent(event.name, event.resourceId)
    return { event, firedAutomations, armedTimers, disarmedTimerIds }
  }

  evaluateProactiveTriggersForEvent(
    eventName: string,
    resourceId: string,
  ): { armedTimers: ProactiveTimer[]; disarmedTimerIds: string[] } {
    const now = this.now()
    const armedTimers: ProactiveTimer[] = []
    const disarmedTimerIds: string[] = []

    for (const rule of this.automations) {
      if (!rule.enabled || rule.triggerSpec.kind !== 'proactive') continue
      const spec = rule.triggerSpec

      if (eventName.startsWith(spec.expectEventPrefix)) {
        for (const timer of this.proactiveTimers) {
          if (timer.automationId === rule.id && timer.resourceId === resourceId && timer.status === 'armed') {
            timer.status = 'disarmed'
            disarmedTimerIds.push(timer.id)
          }
        }
      } else if (eventName.startsWith(spec.afterEventPrefix)) {
        const timer: ProactiveTimer = {
          id: this.nextId('sla'),
          automationId: rule.id,
          resourceId,
          armedAtMs: now,
          deadlineMs: now + spec.withinMs,
          status: 'armed',
        }
        this.proactiveTimers.unshift(timer)
        armedTimers.push(timer)
      }
    }
    return { armedTimers, disarmedTimerIds }
  }

  armProactiveWatchdog(resourceId: string, windowMs = 4000): ProactiveTimer | null {
    const rule = this.automations.find((a) => a.triggerSpec.kind === 'proactive' && a.enabled)
    if (!rule) return null
    const now = this.now()
    const timer: ProactiveTimer = {
      id: this.nextId('sla'),
      automationId: rule.id,
      resourceId,
      armedAtMs: now,
      deadlineMs: now + windowMs,
      status: 'armed',
    }
    this.proactiveTimers.unshift(timer)
    this.emitEvent('rustflow.flow-run.running', 'flow_run', resourceId, {
      sla_window_ms: windowMs,
    })
    return timer
  }

  disarmProactiveWatchdog(resourceId: string): number {
    this.emitEvent('rustflow.flow-run.completed', 'flow_run', resourceId, {
      source: 'manual-completion',
    })
    const { disarmedTimerIds } = this.evaluateProactiveTriggersForEvent(
      'rustflow.flow-run.completed',
      resourceId,
    )
    return disarmedTimerIds.length
  }

  checkProactiveTimers(nowMs: number = this.now()): ProactiveTimer[] {
    const fired: ProactiveTimer[] = []
    for (const timer of this.proactiveTimers) {
      if (timer.status !== 'armed' || nowMs < timer.deadlineMs) continue
      timer.status = 'fired'
      const rule = this.automations.find((a) => a.id === timer.automationId)
      if (rule) {
        rule.fireCount += 1
        rule.lastFiredAtMs = nowMs
        this.counters.automationsTriggered += 1
        this.emitEvent('rustflow.automation.sla_breach', 'automation', rule.id, {
          resource_id: timer.resourceId,
          automation: rule.name,
          timer_id: timer.id,
        })
      }
      fired.push(timer)
    }
    return fired
  }

  getReactiveBucket(automationId: string): ReactiveBucket | undefined {
    const bucket = this.reactiveBuckets.get(automationId)
    if (!bucket) return undefined
    const rule = this.automations.find((a) => a.id === automationId)
    if (rule?.triggerSpec.kind === 'reactive' && this.now() - bucket.windowStartMs > rule.triggerSpec.withinMs) {
      return { ...bucket, count: 0, triggered: false }
    }
    return { ...bucket }
  }

  renderPrometheusMetrics(): string {
    const c = this.counters
    return [
      '# HELP rustflow_flow_runs_created_total Total flow runs created.',
      '# TYPE rustflow_flow_runs_created_total counter',
      `rustflow_flow_runs_created_total ${c.flowRunsCreated}`,
      `rustflow_flow_runs_completed_total ${c.flowRunsCompleted}`,
      `rustflow_flow_runs_failed_total ${c.flowRunsFailed}`,
      `rustflow_flow_runs_cancelled_total ${c.flowRunsCancelled}`,
      `rustflow_flow_runs_crashed_total ${c.flowRunsCrashed}`,
      `rustflow_task_runs_created_total ${c.taskRunsCreated}`,
      `rustflow_task_runs_completed_total ${c.taskRunsCompleted}`,
      `rustflow_task_runs_failed_total ${c.taskRunsFailed}`,
      `rustflow_events_ingested_total ${c.eventsIngested}`,
      `rustflow_automations_triggered_total ${c.automationsTriggered}`,
      `rustflow_webhook_requests_total ${c.webhookRequests}`,
    ].join('\n')
  }

  /** Virtual HTTP router backing the Interactive REST API Explorer and RBAC/Audit sandbox. */
  handleHttpRequest(
    method: 'GET' | 'POST' | 'DELETE',
    rawPath: string,
    body?: unknown,
  ): HttpResponse {
    const t0 = typeof performance !== 'undefined' ? performance.now() : Date.now()
    const [pathname, queryStr = ''] = rawPath.split('?')
    const query = new URLSearchParams(queryStr)
    const upperMethod = method.toUpperCase() as 'GET' | 'POST' | 'DELETE'
    const isMutation = upperMethod === 'POST' || upperMethod === 'DELETE'

    const finish = (
      status: number,
      payload: unknown,
      contentType = 'application/json',
      shouldAudit = false,
    ): HttpResponse => {
      if (shouldAudit && pathname.startsWith('/api/v1/')) {
        this.recordAudit(upperMethod, pathname, status)
      }
      const t1 = typeof performance !== 'undefined' ? performance.now() : Date.now()
      return {
        status,
        headers: { 'content-type': contentType },
        body: payload,
        elapsedMs: Math.max(0.1, Number((t1 - t0).toFixed(2))),
      }
    }

    // RBAC checks on protected /api/v1/* endpoints
    if (pathname.startsWith('/api/v1/')) {
      const isAdminRoute =
        pathname.startsWith('/api/v1/auth/keys') ||
        pathname === '/api/v1/audit-logs' ||
        (isMutation && pathname.startsWith('/api/v1/workspaces'))

      if (isAdminRoute) {
        const auth = this.checkRole('admin')
        if (!auth.ok) return finish(auth.status, { error: auth.error }, 'application/json', true)
      } else if (isMutation) {
        const auth = this.checkRole('operator')
        if (!auth.ok) return finish(auth.status, { error: auth.error }, 'application/json', true)
      }
    }

    if (upperMethod === 'GET' && pathname === '/healthz') {
      return finish(200, { status: 'ok' })
    }
    if (upperMethod === 'GET' && pathname === '/readyz') {
      return finish(200, { status: 'ready', storage_backend: 'in_memory_sandbox' })
    }
    if (upperMethod === 'GET' && pathname === '/metrics') {
      return finish(200, this.renderPrometheusMetrics(), 'text/plain; version=0.0.4')
    }
    if (upperMethod === 'GET' && pathname === '/api/v1/stats') {
      const c = this.counters
      return finish(200, {
        storage_backend: 'sqlite (simulated)',
        messaging_broker: 'in_memory',
        metrics: {
          flow_runs_created: c.flowRunsCreated,
          flow_runs_completed: c.flowRunsCompleted,
          flow_runs_failed: c.flowRunsFailed,
          flow_runs_cancelled: c.flowRunsCancelled,
          flow_runs_crashed: c.flowRunsCrashed,
          task_runs_created: c.taskRunsCreated,
          task_runs_completed: c.taskRunsCompleted,
          task_runs_failed: c.taskRunsFailed,
          events_ingested: c.eventsIngested,
          automations_triggered: c.automationsTriggered,
          webhook_requests: c.webhookRequests,
        },
      })
    }

    // Governance: auth / workspaces / audit logs
    if (upperMethod === 'GET' && pathname === '/api/v1/auth/whoami') {
      return finish(200, { principal: { ...this.activePrincipal } })
    }
    if (upperMethod === 'GET' && pathname === '/api/v1/auth/keys') {
      return finish(200, { api_keys: this.apiKeys })
    }
    if (upperMethod === 'POST' && pathname === '/api/v1/auth/keys') {
      const p = (body && typeof body === 'object' ? body : {}) as {
        name?: string
        role?: Role
        workspace?: string
      }
      const role: Role = p.role === 'viewer' || p.role === 'admin' ? p.role : 'operator'
      const issued = this.createApiKey(p.name ?? 'sandbox-key', role, p.workspace ?? 'default')
      return finish(201, { record: issued.record, api_key: issued.apiKey }, 'application/json', true)
    }
    const revokeMatch = pathname.match(/^\/api\/v1\/auth\/keys\/([^/]+)$/)
    if (upperMethod === 'DELETE' && revokeMatch) {
      const id = decodeURIComponent(revokeMatch[1])
      return finish(200, { revoked: this.revokeApiKey(id) }, 'application/json', true)
    }
    if (upperMethod === 'GET' && pathname === '/api/v1/workspaces') {
      return finish(200, { workspaces: [...this.workspaces.values()] })
    }
    if (upperMethod === 'POST' && pathname === '/api/v1/workspaces') {
      const p = (body && typeof body === 'object' ? body : {}) as { name?: string; description?: string }
      const res = this.upsertWorkspace(p.name ?? '', p.description ?? '')
      if (!res.ok) return finish(res.status, { error: res.error }, 'application/json', true)
      return finish(200, { workspace: res.workspace }, 'application/json', true)
    }
    const wsDelMatch = pathname.match(/^\/api\/v1\/workspaces\/([^/]+)$/)
    if (upperMethod === 'DELETE' && wsDelMatch) {
      const name = decodeURIComponent(wsDelMatch[1])
      const res = this.deleteWorkspace(name)
      if (!res.ok) return finish(res.status, { error: res.error }, 'application/json', true)
      return finish(200, { deleted: res.deleted }, 'application/json', true)
    }
    if (upperMethod === 'GET' && pathname === '/api/v1/audit-logs') {
      const methodFilter = query.get('method') || ''
      const limit = Number(query.get('limit') || '100')
      const filtered = methodFilter
        ? this.auditLogs.filter((a) => a.method === methodFilter)
        : this.auditLogs
      return finish(200, { audit_logs: filtered.slice(0, Number.isFinite(limit) ? limit : 100) })
    }

    // Flows & Runs
    if (upperMethod === 'GET' && pathname === '/api/v1/flows') {
      return finish(200, { flows: this.flows })
    }
    if (upperMethod === 'GET' && pathname === '/api/v1/flow-runs') {
      const stateType = query.get('state_type') || ''
      const limit = Number(query.get('limit') || '50')
      const filtered = stateType
        ? this.flowRuns.filter((r) => r.state.stateType === stateType)
        : this.flowRuns
      return finish(200, { flow_runs: filtered.slice(0, Number.isFinite(limit) ? limit : 50) })
    }
    const flowRunMatch = pathname.match(/^\/api\/v1\/flow-runs\/([^/]+)$/)
    if (upperMethod === 'GET' && flowRunMatch) {
      const id = decodeURIComponent(flowRunMatch[1])
      const run = this.flowRuns.find((r) => r.id === id)
      if (!run) return finish(404, { error: `entity flow_run with id ${id} not found` })
      return finish(200, {
        flow_run: run,
        task_runs: this.taskRuns.filter((t) => t.flowRunId === id),
        artifacts: this.artifacts.filter((a) => a.flowRunId === id),
      })
    }
    const trMatch = pathname.match(/^\/api\/v1\/flow-runs\/([^/]+)\/transitions$/)
    if (upperMethod === 'GET' && trMatch) {
      const id = decodeURIComponent(trMatch[1])
      if (!this.flowRuns.some((r) => r.id === id)) {
        return finish(404, { error: `entity flow_run with id ${id} not found` })
      }
      return finish(200, { transitions: this.transitions.filter((t) => t.flowRunId === id) })
    }
    const logsMatch = pathname.match(/^\/api\/v1\/flow-runs\/([^/]+)\/logs$/)
    if (upperMethod === 'GET' && logsMatch) {
      const id = decodeURIComponent(logsMatch[1])
      if (!this.flowRuns.some((r) => r.id === id)) {
        return finish(404, { error: `entity flow_run with id ${id} not found` })
      }
      return finish(200, { logs: this.logs.filter((l) => l.flowRunId === id) })
    }
    const cancelMatch = pathname.match(/^\/api\/v1\/flow-runs\/([^/]+)\/cancel$/)
    if (upperMethod === 'POST' && cancelMatch) {
      const id = decodeURIComponent(cancelMatch[1])
      const reason =
        body && typeof body === 'object' && 'reason' in body && typeof body.reason === 'string'
          ? body.reason
          : 'cancelled via API'
      const res = this.cancelFlowRun(id, reason)
      if (!res.ok) return finish(res.status, { error: res.error }, 'application/json', true)
      return finish(200, { flow_run: this.flowRuns.find((r) => r.id === id) }, 'application/json', true)
    }

    // M7: Global Logs
    if (upperMethod === 'GET' && pathname === '/api/v1/logs') {
      const flowRunId = query.get('flow_run_id') || ''
      const taskRunId = query.get('task_run_id') || ''
      const level = query.get('level') || ''
      const q = (query.get('q') || '').trim().toLowerCase()
      const limit = Number(query.get('limit') || '200')
      const filtered = this.logs.filter((l) => {
        if (flowRunId && l.flowRunId !== flowRunId) return false
        if (taskRunId && l.taskRunId !== taskRunId) return false
        if (level && l.level !== level.toUpperCase()) return false
        if (q && !l.message.toLowerCase().includes(q) && !l.logger.toLowerCase().includes(q)) return false
        return true
      })
      return finish(200, { logs: filtered.slice(0, Number.isFinite(limit) ? limit : 200) })
    }
    if (upperMethod === 'POST' && pathname === '/api/v1/logs') {
      const payload = (body && typeof body === 'object' ? body : {}) as {
        logs?: Array<{ flow_run_id?: string; task_run_id?: string; level?: LogEntry['level']; logger_name?: string; logger?: string; message?: string }>
        flow_run_id?: string
        task_run_id?: string
        level?: LogEntry['level']
        logger_name?: string
        logger?: string
        message?: string
      }
      const items = Array.isArray(payload.logs) ? payload.logs : [payload]
      let accepted = 0
      for (const item of items) {
        if (!item.flow_run_id || !item.message) continue
        this.appendLog(
          item.flow_run_id,
          item.level === 'WARN' || item.level === 'ERROR' ? item.level : 'INFO',
          item.logger_name || item.logger || 'api',
          item.message,
          item.task_run_id,
        )
        accepted += 1
      }
      return finish(201, { accepted }, 'application/json', true)
    }

    // M7: Artifacts
    if (upperMethod === 'GET' && pathname === '/api/v1/artifacts') {
      const filtered = this.listArtifacts({
        flowRunId: query.get('flow_run_id') || undefined,
        kind: query.get('kind') || undefined,
        key: query.get('key') || undefined,
      })
      return finish(200, { artifacts: filtered })
    }
    if (upperMethod === 'POST' && pathname === '/api/v1/artifacts') {
      const p = (body && typeof body === 'object' ? body : {}) as {
        key?: string
        kind?: ArtifactKind
        flow_run_id?: string
        task_run_id?: string
        description?: string
        data?: Record<string, unknown>
      }
      if (!p.kind || !p.data || typeof p.data !== 'object') {
        return finish(400, { error: 'kind and object data are required' }, 'application/json', true)
      }
      const art = this.createArtifact({
        key: p.key,
        kind: p.kind,
        flowRunId: p.flow_run_id,
        taskRunId: p.task_run_id,
        description: p.description,
        data: p.data,
      })
      return finish(201, { artifact: art }, 'application/json', true)
    }
    const artMatch = pathname.match(/^\/api\/v1\/artifacts\/([^/]+)$/)
    if (artMatch) {
      const id = decodeURIComponent(artMatch[1])
      if (upperMethod === 'GET') {
        const art = this.artifacts.find((a) => a.id === id)
        if (!art) return finish(404, { error: `artifact ${id} not found` })
        return finish(200, { artifact: art })
      }
      if (upperMethod === 'DELETE') {
        return finish(200, { deleted: this.deleteArtifact(id) }, 'application/json', true)
      }
    }

    // M7: Typed Blocks
    if (upperMethod === 'GET' && pathname === '/api/v1/block-types') {
      return finish(200, { block_types: this.blockTypes })
    }
    if (upperMethod === 'GET' && pathname === '/api/v1/blocks') {
      const slug = query.get('block_type_slug') || undefined
      return finish(200, { blocks: this.listBlocks(slug) })
    }
    if (upperMethod === 'POST' && pathname === '/api/v1/blocks') {
      const p = (body && typeof body === 'object' ? body : {}) as {
        block_type_slug?: string
        name?: string
        description?: string
        data?: Record<string, unknown>
      }
      if (!p.block_type_slug || !p.name || !p.data || typeof p.data !== 'object') {
        return finish(400, { error: 'block_type_slug, name, and object data are required' }, 'application/json', true)
      }
      const res = this.saveBlock(p.block_type_slug, p.name, p.data, p.description)
      if (!res.ok) return finish(res.status, { error: res.error }, 'application/json', true)
      return finish(200, { block: res.block }, 'application/json', true)
    }
    const blockDocMatch = pathname.match(/^\/api\/v1\/blocks\/([^/]+)\/([^/]+)$/)
    if (blockDocMatch) {
      const slug = decodeURIComponent(blockDocMatch[1])
      const name = decodeURIComponent(blockDocMatch[2])
      if (upperMethod === 'GET') {
        const auth = this.checkRole('operator')
        if (!auth.ok) return finish(auth.status, { error: auth.error }, 'application/json', true)
        const doc = this.loadBlock(slug, name)
        if (!doc) return finish(404, { error: `block ${slug}/${name} not found` }, 'application/json', true)
        return finish(200, { block: doc }, 'application/json', true)
      }
      if (upperMethod === 'DELETE') {
        return finish(200, { deleted: this.deleteBlock(slug, name) }, 'application/json', true)
      }
    }

    // Deployments
    if (upperMethod === 'GET' && pathname === '/api/v1/deployments') {
      return finish(200, { deployments: this.deployments })
    }
    const depRunMatch = pathname.match(/^\/api\/v1\/deployments\/([^/]+)\/run$/)
    if (upperMethod === 'POST' && depRunMatch) {
      const id = decodeURIComponent(depRunMatch[1])
      const payload = (body && typeof body === 'object' ? body : {}) as {
        parameters?: unknown
        name?: string
      }
      const res = this.triggerDeployment(id, payload.parameters, payload.name)
      if (!res.ok) return finish(res.status, { error: res.error, flow_run: res.flowRun }, 'application/json', true)
      return finish(201, { flow_run: res.flowRun, cancelled_run_ids: res.cancelledRunIds }, 'application/json', true)
    }

    // Concurrency limits
    if (upperMethod === 'GET' && pathname === '/api/v1/concurrency-limits') {
      const limits = [...this.concurrencyLimits.keys()].map((tag) =>
        this.getConcurrencyLimitSnapshot(tag),
      )
      return finish(200, { limits })
    }
    if (upperMethod === 'POST' && pathname === '/api/v1/concurrency-limits') {
      const payload = (body && typeof body === 'object' ? body : {}) as {
        tag?: string
        max_slots?: number
        slot_decay_per_second?: number
        active?: boolean
      }
      if (!payload.tag || typeof payload.max_slots !== 'number') {
        return finish(400, { error: 'tag and max_slots are required' }, 'application/json', true)
      }
      const updated = this.upsertConcurrencyLimit(
        payload.tag,
        payload.max_slots,
        payload.slot_decay_per_second ?? 0,
        payload.active ?? true,
      )
      return finish(200, { limit: updated }, 'application/json', true)
    }

    // Automations
    if (upperMethod === 'GET' && pathname === '/api/v1/automations') {
      return finish(200, {
        automations: this.automations.map((a) => ({
          id: a.id,
          name: a.name,
          enabled: a.enabled,
          trigger_spec: a.triggerSpec,
          actions_spec: a.actionsSpec,
          fire_count: a.fireCount,
          last_fired_at_ms: a.lastFiredAtMs,
        })),
      })
    }
    const autoDelMatch = pathname.match(/^\/api\/v1\/automations\/([^/]+)$/)
    if (upperMethod === 'DELETE' && autoDelMatch) {
      const id = decodeURIComponent(autoDelMatch[1])
      return finish(200, { deleted: this.deleteAutomation(id) }, 'application/json', true)
    }

    // Events & Webhooks
    if (upperMethod === 'GET' && pathname === '/api/v1/events') {
      const prefix = query.get('name_prefix') || ''
      const limit = Number(query.get('limit') || '100')
      const filtered = prefix
        ? this.events.filter((e) => e.name.startsWith(prefix))
        : this.events
      return finish(200, { events: filtered.slice(0, Number.isFinite(limit) ? limit : 100) })
    }
    const whMatch = pathname.match(/^\/webhooks\/([^/]+)$/)
    if (upperMethod === 'POST' && whMatch) {
      const slug = decodeURIComponent(whMatch[1])
      const payload = body && typeof body === 'object' ? (body as Record<string, unknown>) : {}
      const outcome = this.ingestWebhook(slug, payload)
      return finish(202, {
        event: outcome.event,
        fired_automations: outcome.firedAutomations,
      })
    }

    // Variables
    if (upperMethod === 'GET' && pathname === '/api/v1/variables') {
      return finish(200, {
        variables: [...this.variables.values()].map((v) => ({
          key: v.key,
          value: v.isSecret ? '********' : v.value,
          is_secret: v.isSecret,
          description: v.description,
        })),
      })
    }

    return finish(404, { error: `route ${upperMethod} ${pathname} not found` })
  }
}
