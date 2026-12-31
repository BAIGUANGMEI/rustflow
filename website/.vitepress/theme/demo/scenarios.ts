/**
 * Declarative preset scenarios, built-in Block types, and REST API catalog
 * powering the rustflow interactive browser sandbox (M0–M7).
 */

import type { BlockType, RestEndpointDef, ScenarioPreset } from './types'

export const BUILTIN_BLOCK_TYPES: readonly BlockType[] = [
  {
    slug: 'secret-credential',
    displayName: 'Secret Credential',
    description: 'Single encrypted credential or API token.',
    schema: {
      type: 'object',
      properties: {
        value: { type: 'string', minLength: 1 },
        notes: { type: ['string', 'null'] },
      },
      required: ['value'],
    },
    secretFields: ['value'],
    builtin: true,
  },
  {
    slug: 'postgres-connector',
    displayName: 'PostgreSQL Connector',
    description: 'Database connection block with encrypted password.',
    schema: {
      type: 'object',
      properties: {
        host: { type: 'string', minLength: 1 },
        port: { type: 'integer', minimum: 1, maximum: 65535 },
        database: { type: 'string', minLength: 1 },
        username: { type: 'string', minLength: 1 },
        password: { type: 'string', minLength: 1 },
        ssl_mode: {
          type: 'string',
          enum: ['disable', 'prefer', 'require', 'verify-full'],
        },
      },
      required: ['host', 'port', 'database', 'username', 'password'],
    },
    secretFields: ['password'],
    builtin: true,
  },
  {
    slug: 'aws-credentials',
    displayName: 'AWS Credentials',
    description: 'IAM keys and region for AWS/S3 workloads.',
    schema: {
      type: 'object',
      properties: {
        access_key_id: { type: 'string', minLength: 1 },
        secret_access_key: { type: 'string', minLength: 1 },
        session_token: { type: ['string', 'null'] },
        region: { type: 'string' },
      },
      required: ['access_key_id', 'secret_access_key', 'region'],
    },
    secretFields: ['secret_access_key', 'session_token'],
    builtin: true,
  },
  {
    slug: 'slack-webhook',
    displayName: 'Slack Webhook',
    description: 'Encrypted Slack incoming webhook URL for alerts.',
    schema: {
      type: 'object',
      properties: {
        url: { type: 'string', minLength: 1 },
        channel: { type: ['string', 'null'] },
        username: { type: ['string', 'null'] },
      },
      required: ['url'],
    },
    secretFields: ['url'],
    builtin: true,
  },
  {
    slug: 's3-bucket',
    displayName: 'S3 Bucket',
    description: 'Object storage target configuration (AWS S3 or MinIO).',
    schema: {
      type: 'object',
      properties: {
        bucket: { type: 'string', minLength: 1 },
        prefix: { type: 'string' },
        region: { type: 'string' },
        endpoint_url: { type: ['string', 'null'] },
      },
      required: ['bucket', 'region'],
    },
    secretFields: [],
    builtin: true,
  },
  {
    slug: 'http-webhook',
    displayName: 'HTTP Webhook',
    description: 'Outbound HTTP endpoint with optional encrypted bearer token.',
    schema: {
      type: 'object',
      properties: {
        url: { type: 'string', minLength: 1 },
        bearer_token: { type: ['string', 'null'] },
        headers: { type: 'object' },
      },
      required: ['url'],
    },
    secretFields: ['bearer_token'],
    builtin: true,
  },
]

export const SCENARIO_PRESETS: readonly ScenarioPreset[] = [
  {
    key: 'daily-etl',
    deploymentId: 'dep-daily-etl',
    title: {
      en: '5-Step Diamond Order ETL (DAG + Retry + Cache)',
      zh: '5 步菱形订单 ETL（DAG 拓扑 + 重试 + 缓存）',
    },
    summary: {
      en: 'Models a diamond DAG: extract-orders fans out to validate-schema & enrich-fx-rates in parallel, joins at aggregate-regions, then publishes visual Artifacts. Transient failure triggers RetryPolicyRule; cache hit short-circuits via CacheLookupRule.',
      zh: '演示菱形 DAG 拓扑：extract-orders 并行扇出至 validate-schema 与 enrich-fx-rates，在 aggregate-regions 汇聚后输出可视化 Artifacts。支持重试退避与缓存短路。',
    },
    badge: {
      en: 'DAG & Cache',
      zh: 'DAG 与缓存',
    },
    supportsFailureInject: true,
    supportsCacheHit: true,
    tasks: [
      {
        name: 'extract-orders',
        durationMs: 420,
        retryPolicy: {
          maxRetries: 2,
          baseDelayMs: 260,
          backoffFactor: 2,
          maxDelayMs: 1200,
        },
        transientFailFirstAttempt: true,
        lane: 0,
      },
      {
        name: 'validate-schema',
        durationMs: 260,
        dependsOn: ['extract-orders'],
        lane: 1,
      },
      {
        name: 'enrich-fx-rates',
        durationMs: 360,
        cacheKey: 'cache:orders-fx-2026-12-30',
        dependsOn: ['extract-orders'],
        lane: 1,
      },
      {
        name: 'aggregate-regions',
        durationMs: 300,
        dependsOn: ['validate-schema', 'enrich-fx-rates'],
        lane: 2,
      },
      {
        name: 'publish-digest',
        durationMs: 220,
        dependsOn: ['aggregate-regions'],
        lane: 3,
      },
    ],
  },
  {
    key: 'ml-feature-pipeline',
    deploymentId: 'dep-feature-pipeline',
    title: {
      en: 'Parallel Feature Pipeline (Concurrency Gate)',
      zh: '并发特征流水线（全局并发闸门 + 衰减）',
    },
    summary: {
      en: 'Four parallel feature tasks compete for the `gpu-pool` concurrency limit. Tasks exceeding max_slots are delayed into AwaitingConcurrencySlot by ConcurrencyGateRule until leases release or decay.',
      zh: '4 个并行特征任务争用 `gpu-pool` 并发限额。超出 max_slots 的任务会被 ConcurrencyGateRule 延迟至 AwaitingConcurrencySlot，直至租约释放或令牌桶衰减。',
    },
    badge: {
      en: 'Concurrency',
      zh: '并发控制',
    },
    supportsFailureInject: false,
    supportsCacheHit: false,
    concurrencyTag: 'gpu-pool',
    tasks: [
      { name: 'embed-users', durationMs: 680, concurrencyTag: 'gpu-pool', lane: 0 },
      { name: 'embed-items', durationMs: 640, concurrencyTag: 'gpu-pool', lane: 0 },
      { name: 'train-reranker', durationMs: 720, concurrencyTag: 'gpu-pool', lane: 0 },
      { name: 'eval-offline-ndcg', durationMs: 560, concurrencyTag: 'gpu-pool', lane: 0 },
    ],
  },
  {
    key: 'order-saga-cancel',
    deploymentId: 'dep-order-saga',
    title: {
      en: 'Order Saga (Mid-Run Cancellation)',
      zh: '订单 Saga 事务（运行中级联取消）',
    },
    summary: {
      en: 'Longer multi-step workflow built for testing mid-run cancellation. Click Cancel Active Flow to see CancellationPropagatorRule abort all non-terminal child task transitions immediately.',
      zh: '较长耗时多步流程，用于体验运行中取消。点击「取消运行中 Flow」即可看到 CancellationPropagatorRule 立即中止所有非终态子任务。',
    },
    badge: {
      en: 'Cancel Propagation',
      zh: '取消传播',
    },
    supportsFailureInject: false,
    supportsCacheHit: false,
    tasks: [
      { name: 'reserve-inventory', durationMs: 800, lane: 0 },
      { name: 'authorize-payment', durationMs: 1100, dependsOn: ['reserve-inventory'], lane: 1 },
      { name: 'book-carrier', durationMs: 1100, dependsOn: ['authorize-payment'], lane: 2 },
      { name: 'send-confirmation', durationMs: 700, dependsOn: ['book-carrier'], lane: 3 },
    ],
  },
  {
    key: 'backfill-schema-demo',
    deploymentId: 'dep-backfill-region',
    title: {
      en: 'Parameterized Backfill (JSON Schema + Collision)',
      zh: '参数化补数（JSON Schema 校验 + 冲突策略）',
    },
    summary: {
      en: 'Backed by a strict JSON Schema (`region` enum, `batch_size` 10..5000, `dry_run` boolean) and deployment collision strategy (`enqueue` / `cancel_new` / `cancel_old`). Try invalid values to trigger HTTP 400.',
      zh: '绑定严格 JSON Schema（`region` 枚举、`batch_size` 10..5000、`dry_run` 布尔值）与部署冲突策略（`enqueue` / `cancel_new` / `cancel_old`）。尝试输入非法参数可触发真实 400 校验错误。',
    },
    badge: {
      en: 'Schema & Policy',
      zh: 'Schema 与策略',
    },
    supportsFailureInject: false,
    supportsCacheHit: true,
    tasks: [
      { name: 'resolve-partitions', durationMs: 320, lane: 0 },
      { name: 'load-region-slice', durationMs: 460, cacheKey: 'cache:region-slice-v1', dependsOn: ['resolve-partitions'], lane: 1 },
      { name: 'reconcile-checksum', durationMs: 280, dependsOn: ['load-region-slice'], lane: 2 },
    ],
  },
]

export const REST_ENDPOINTS: readonly RestEndpointDef[] = [
  {
    method: 'GET',
    path: '/healthz',
    tag: 'System',
    summary: 'Liveness probe',
  },
  {
    method: 'GET',
    path: '/readyz',
    tag: 'System',
    summary: 'Readiness probe',
  },
  {
    method: 'GET',
    path: '/metrics',
    tag: 'System',
    summary: 'Prometheus text metrics (0.0.4)',
  },
  {
    method: 'GET',
    path: '/api/v1/stats',
    tag: 'System',
    summary: 'Runtime backend info & counter snapshot',
  },
  {
    method: 'GET',
    path: '/api/v1/flows',
    tag: 'Flows & Runs',
    summary: 'List registered flows',
  },
  {
    method: 'GET',
    path: '/api/v1/flow-runs',
    tag: 'Flows & Runs',
    summary: 'List flow runs (filter by state_type)',
    parameters: [
      {
        name: 'state_type',
        in: 'query',
        description: 'Filter by canonical StateType',
        options: ['', 'scheduled', 'pending', 'running', 'completed', 'failed', 'cancelled'],
      },
      {
        name: 'limit',
        in: 'query',
        defaultValue: '50',
        description: 'Maximum rows to return',
      },
    ],
  },
  {
    method: 'GET',
    path: '/api/v1/flow-runs/{id}',
    tag: 'Flows & Runs',
    summary: 'Get flow run, task runs, and artifacts',
    parameters: [
      {
        name: 'id',
        in: 'path',
        required: true,
        defaultValue: 'run-seed-etl',
        description: 'Flow run ID',
      },
    ],
  },
  {
    method: 'GET',
    path: '/api/v1/flow-runs/{id}/transitions',
    tag: 'Flows & Runs',
    summary: 'List state transition audit chain',
    parameters: [
      {
        name: 'id',
        in: 'path',
        required: true,
        defaultValue: 'run-seed-etl',
        description: 'Flow run ID',
      },
    ],
  },
  {
    method: 'GET',
    path: '/api/v1/flow-runs/{id}/logs',
    tag: 'Flows & Runs',
    summary: 'List execution logs for a flow run',
    parameters: [
      {
        name: 'id',
        in: 'path',
        required: true,
        defaultValue: 'run-seed-etl',
        description: 'Flow run ID',
      },
    ],
  },
  {
    method: 'POST',
    path: '/api/v1/flow-runs/{id}/cancel',
    tag: 'Flows & Runs',
    summary: 'Cancel a flow run',
    parameters: [
      {
        name: 'id',
        in: 'path',
        required: true,
        defaultValue: 'run-seed-scheduled',
        description: 'Flow run ID',
      },
    ],
    sampleBody: { reason: 'operator requested abort' },
  },
  {
    method: 'GET',
    path: '/api/v1/logs',
    tag: 'Logs & Artifacts',
    summary: 'Query global logs (LogHub)',
    parameters: [
      { name: 'level', in: 'query', description: 'Filter log level', options: ['', 'INFO', 'WARN', 'ERROR'] },
      { name: 'q', in: 'query', description: 'Substring search' },
      { name: 'limit', in: 'query', defaultValue: '50', description: 'Max logs' },
    ],
  },
  {
    method: 'POST',
    path: '/api/v1/logs',
    tag: 'Logs & Artifacts',
    summary: 'Ingest log entry into LogHub',
    sampleBody: {
      flow_run_id: 'run-seed-etl',
      level: 'INFO',
      logger_name: 'sandbox-cli',
      message: 'manual log broadcast test',
    },
  },
  {
    method: 'GET',
    path: '/api/v1/artifacts',
    tag: 'Logs & Artifacts',
    summary: 'List visual artifacts',
    parameters: [
      { name: 'flow_run_id', in: 'query', description: 'Filter by flow_run_id' },
      { name: 'kind', in: 'query', options: ['', 'markdown', 'table', 'link', 'progress', 'json'], description: 'Filter by kind' },
    ],
  },
  {
    method: 'POST',
    path: '/api/v1/artifacts',
    tag: 'Logs & Artifacts',
    summary: 'Create visual artifact',
    sampleBody: {
      key: 'manual-note',
      kind: 'markdown',
      flow_run_id: 'run-seed-etl',
      description: 'Created via REST API Explorer',
      data: { markdown: '### Sandbox Artifact\nAll **500** orders reconciled.' },
    },
  },
  {
    method: 'DELETE',
    path: '/api/v1/artifacts/{id}',
    tag: 'Logs & Artifacts',
    summary: 'Delete artifact by ID',
    parameters: [
      { name: 'id', in: 'path', required: true, defaultValue: 'art-seed-1', description: 'Artifact ID' },
    ],
  },
  {
    method: 'GET',
    path: '/api/v1/block-types',
    tag: 'Blocks & Secrets',
    summary: 'List built-in typed Block definitions',
  },
  {
    method: 'GET',
    path: '/api/v1/blocks',
    tag: 'Blocks & Secrets',
    summary: 'List block documents (secrets masked)',
    parameters: [
      { name: 'block_type_slug', in: 'query', description: 'Filter by block type slug' },
    ],
  },
  {
    method: 'POST',
    path: '/api/v1/blocks',
    tag: 'Blocks & Secrets',
    summary: 'Create/update typed Block (validates schema)',
    sampleBody: {
      block_type_slug: 's3-bucket',
      name: 'lake-exports',
      description: 'Daily report bucket',
      data: { bucket: 'rustflow-lake', prefix: 'etl/', region: 'us-east-1' },
    },
  },
  {
    method: 'GET',
    path: '/api/v1/blocks/{type_slug}/{name}',
    tag: 'Blocks & Secrets',
    summary: 'Load block document (decrypted secrets)',
    parameters: [
      { name: 'type_slug', in: 'path', required: true, defaultValue: 'postgres-connector', description: 'Block type slug' },
      { name: 'name', in: 'path', required: true, defaultValue: 'analytics-dw', description: 'Block name' },
    ],
  },
  {
    method: 'DELETE',
    path: '/api/v1/blocks/{type_slug}/{name}',
    tag: 'Blocks & Secrets',
    summary: 'Delete block document',
    parameters: [
      { name: 'type_slug', in: 'path', required: true, defaultValue: 's3-bucket', description: 'Block type slug' },
      { name: 'name', in: 'path', required: true, defaultValue: 'lake-exports', description: 'Block name' },
    ],
  },
  {
    method: 'GET',
    path: '/api/v1/variables',
    tag: 'Blocks & Secrets',
    summary: 'List variables (secret values masked)',
  },
  {
    method: 'GET',
    path: '/api/v1/deployments',
    tag: 'Deployments',
    summary: 'List deployments with parameter_schema',
  },
  {
    method: 'POST',
    path: '/api/v1/deployments/{id}/run',
    tag: 'Deployments',
    summary: 'Trigger deployment (validates JSON Schema)',
    parameters: [
      {
        name: 'id',
        in: 'path',
        required: true,
        defaultValue: 'dep-backfill-region',
        description: 'Deployment ID',
      },
    ],
    sampleBody: {
      name: 'sandbox-region-backfill',
      parameters: {
        region: 'ap-east-1',
        batch_size: 500,
        dry_run: false,
      },
    },
  },
  {
    method: 'GET',
    path: '/api/v1/concurrency-limits',
    tag: 'Concurrency',
    summary: 'List global concurrency limits (live decayed slots)',
  },
  {
    method: 'POST',
    path: '/api/v1/concurrency-limits',
    tag: 'Concurrency',
    summary: 'Create or update a concurrency limit',
    sampleBody: {
      tag: 'gpu-pool',
      max_slots: 2,
      slot_decay_per_second: 0.5,
      active: true,
    },
  },
  {
    method: 'GET',
    path: '/api/v1/automations',
    tag: 'Automations & Events',
    summary: 'List reactive & proactive automation rules',
  },
  {
    method: 'DELETE',
    path: '/api/v1/automations/{id}',
    tag: 'Automations & Events',
    summary: 'Delete automation rule by ID',
    parameters: [
      { name: 'id', in: 'path', required: true, defaultValue: 'auto-sla-watchdog', description: 'Automation ID' },
    ],
  },
  {
    method: 'GET',
    path: '/api/v1/events',
    tag: 'Automations & Events',
    summary: 'Query persisted domain events',
    parameters: [
      { name: 'name_prefix', in: 'query', description: 'Prefix filter (e.g. rustflow.webhook)' },
      { name: 'limit', in: 'query', defaultValue: '25', description: 'Maximum events to return' },
    ],
  },
  {
    method: 'POST',
    path: '/webhooks/{slug}',
    tag: 'Automations & Events',
    summary: 'Send inbound webhook event',
    parameters: [
      { name: 'slug', in: 'path', required: true, defaultValue: 'deploy-trigger', description: 'Webhook slug' },
    ],
    sampleBody: { source: 'github-actions', batch: 42 },
  },
  {
    method: 'GET',
    path: '/api/v1/auth/whoami',
    tag: 'Governance (RBAC)',
    summary: 'Inspect active principal, role & workspace',
  },
  {
    method: 'GET',
    path: '/api/v1/auth/keys',
    tag: 'Governance (RBAC)',
    summary: 'List dynamic API keys (Admin only)',
  },
  {
    method: 'POST',
    path: '/api/v1/auth/keys',
    tag: 'Governance (RBAC)',
    summary: 'Issue scoped rf_* API key (Admin only)',
    sampleBody: { name: 'ci-runner', role: 'operator', workspace: 'default' },
  },
  {
    method: 'DELETE',
    path: '/api/v1/auth/keys/{id}',
    tag: 'Governance (RBAC)',
    summary: 'Revoke dynamic API key (Admin only)',
    parameters: [
      { name: 'id', in: 'path', required: true, defaultValue: 'key-seed-1', description: 'API Key ID' },
    ],
  },
  {
    method: 'GET',
    path: '/api/v1/workspaces',
    tag: 'Governance (RBAC)',
    summary: 'List workspaces',
  },
  {
    method: 'POST',
    path: '/api/v1/workspaces',
    tag: 'Governance (RBAC)',
    summary: 'Create/update workspace (Admin only)',
    sampleBody: { name: 'analytics-staging', description: 'Staging isolation workspace' },
  },
  {
    method: 'DELETE',
    path: '/api/v1/workspaces/{name}',
    tag: 'Governance (RBAC)',
    summary: 'Delete workspace (Admin only, default protected)',
    parameters: [
      { name: 'name', in: 'path', required: true, defaultValue: 'ml-prod', description: 'Workspace name' },
    ],
  },
  {
    method: 'GET',
    path: '/api/v1/audit-logs',
    tag: 'Governance (RBAC)',
    summary: 'Query immutable security audit logs (Admin only)',
    parameters: [
      { name: 'method', in: 'query', options: ['', 'POST', 'DELETE'], description: 'Filter HTTP method' },
      { name: 'limit', in: 'query', defaultValue: '50', description: 'Max entries' },
    ],
  },
]
