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
  | 'cancelled';

export type CollisionStrategy = 'enqueue' | 'cancel_new' | 'cancel_old';

export type MisfirePolicy = 'skip' | 'catch_up_latest' | 'catch_up_all';

export type Role = 'viewer' | 'operator' | 'admin';

export type ArtifactKind = 'markdown' | 'table' | 'link' | 'progress' | 'json';

export type Schedule =
  | { kind: 'cron'; expression: string; timezone: string }
  | { kind: 'interval'; seconds: number; anchor_time: string | null }
  | { kind: 'rrule'; rrule: string; timezone: string };

export type PullStep =
  | {
      kind: 'git_clone';
      repository: string;
      branch?: string | null;
      commit?: string | null;
      directory?: string | null;
      credentials_block?: string | null;
    }
  | {
      kind: 's3_pull';
      max_bytes?: number | null;
      max_files?: number | null;
      bucket?: string | null;
      prefix?: string;
      s3_bucket_block?: string | null;
      credentials_block?: string | null;
      directory?: string | null;
    }
  | {
      kind: 'http_archive';
      max_bytes?: number | null;
      max_files?: number | null;
      url: string;
      credentials_block?: string | null;
      directory?: string | null;
    }
  | {
      kind: 'set_working_directory';
      directory: string;
    };

export interface Flow {
  id: string;
  namespace: string;
  name: string;
  labels: Record<string, unknown>;
  created_at: string;
  updated_at: string;
}

export interface Deployment {
  id: string;
  flow_id: string;
  work_pool_id: string | null;
  work_queue_id: string | null;
  name: string;
  schedule: Schedule | null;
  schedules: Schedule[];
  parameters: Record<string, unknown>;
  parameter_schema: Record<string, unknown>;
  concurrency_limit: number | null;
  collision_strategy: CollisionStrategy;
  misfire_policy?: MisfirePolicy;
  catchup_window_secs?: number | null;
  late_run_expiration_secs?: number | null;
  entrypoint: string | null;
  working_dir: string | null;
  pull_steps: PullStep[];
  paused: boolean;
  version: number;
  created_at: string;
  updated_at: string;
}

export interface UpcomingRun {
  deployment_id: string;
  deployment_name: string;
  flow_id: string;
  work_pool_id: string | null;
  work_queue_id: string | null;
  scheduled_time: string;
  schedule: Schedule;
}

export interface WorkPool {
  id: string;
  name: string;
  pool_type: string;
  base_job_template: Record<string, unknown>;
  paused: boolean;
  created_at: string;
  updated_at: string;
}

export type WorkPoolSummary = Pick<WorkPool, 'id' | 'name' | 'pool_type' | 'paused'>;

export interface WorkQueue {
  id: string;
  work_pool_id: string;
  name: string;
  priority: number;
  concurrency_limit: number | null;
  paused: boolean;
  description: string | null;
  created_at: string;
  updated_at: string;
}

export interface GpuDevice {
  uuid: string;
  name: string;
  total_bytes: number;
  free_bytes: number;
  utilization_pct: number | null;
  temperature_c: number | null;
  power_mw: number | null;
}

export interface GpuLease {
  device_uuid: string;
  run_id: string;
  worker_id: string;
  claim_version: number;
  reserved_at_us: number;
  active: boolean;
}

export interface GpuReport {
  request: { count: number } | null;
  leases: GpuLease[];
  workers: Record<string, {
    reason: 'offline' | 'stale' | 'paused' | 'fits' | 'monitor' | 'waiting' | 'unavailable' | 'driver';
    placement: Record<'eligible' | 'leased' | 'insufficient_capacity' | 'insufficient_free' | 'model_mismatch', number> | null;
  }>;
}

export interface Worker {
  id: string;
  work_pool_id: string;
  name: string;
  status: string;
  metadata: Record<string, unknown>;
  last_heartbeat_at: string;
  created_at: string;
  updated_at: string;
}

export interface FlowRun {
  id: string;
  flow_id: string;
  deployment_id: string | null;
  work_pool_id: string | null;
  work_queue_id: string | null;
  worker_id?: string | null;
  parent_task_run_id: string | null;
  root_flow_run_id: string | null;
  name: string;
  state_type: StateType;
  state_name: string;
  state_message: string | null;
  state_data_ref: string | null;
  state_details: Record<string, unknown>;
  parameters: Record<string, unknown>;
  idempotency_key: string | null;
  scheduled_start_time: string | null;
  start_time: string | null;
  end_time: string | null;
  version: number;
  created_at: string;
  updated_at: string;
}

export interface TaskRun {
  id: string;
  flow_run_id: string;
  task_key: string;
  name: string;
  cache_key: string | null;
  upstream_task_run_ids: string[];
  state_type: StateType;
  state_name: string;
  state_message: string | null;
  state_data_ref: string | null;
  state_details: Record<string, unknown>;
  attempt: number;
  start_time: string | null;
  end_time: string | null;
  version: number;
  created_at: string;
  updated_at: string;
}

export interface StateTransition {
  id: string;
  run_kind: 'flow' | 'task';
  run_id: string;
  from_state: StateType | null;
  to_state: StateType;
  state_name: string;
  reason: string | null;
  details: Record<string, unknown>;
  occurred_at: string;
}

export interface ConcurrencyLimit {
  id: string;
  tag: string;
  max_slots: number;
  active_slots: number;
  slot_decay_per_second: number;
  active: boolean;
  created_at: string;
  updated_at: string;
}

export type TriggerSpec =
  | {
      kind: 'reactive';
      event_name_prefix: string;
      resource_kind?: string | null;
      resource_id?: string | null;
      threshold: number;
      within_ms: number;
      group_by_resource?: boolean;
    }
  | {
      kind: 'proactive';
      after_event_prefix: string;
      expect_event_prefix: string;
      resource_kind?: string | null;
      within_ms: number;
    };

export type ActionSpec =
  | {
      kind: 'trigger_deployment';
      deployment_id: string;
      parameters?: Record<string, unknown>;
      name_prefix?: string | null;
    }
  | {
      kind: 'cancel_flow_run';
      flow_run_id?: string | null;
      reason?: string | null;
    }
  | {
      kind: 'webhook';
      url: string;
      headers?: Record<string, string>;
    }
  | {
      kind: 'log_alert';
      level: string;
      message: string;
    };

export interface Automation {
  id: string;
  name: string;
  enabled: boolean;
  trigger_spec: TriggerSpec;
  actions_spec: ActionSpec[];
  created_at: string;
  updated_at: string;
}

export interface EventRecord {
  id: string;
  name: string;
  resource_id: string;
  resource_kind: string;
  payload: Record<string, unknown>;
  occurred_at: string;
  received_at: string;
}

export interface LogEntry {
  id: string;
  flow_run_id: string | null;
  task_run_id: string | null;
  level: string;
  message: string;
  logger_name: string;
  timestamp: string;
}

export interface Artifact {
  id: string;
  key: string | null;
  kind: ArtifactKind;
  flow_run_id: string | null;
  task_run_id: string | null;
  description: string | null;
  data: unknown;
  created_at: string;
  updated_at: string;
}

export interface BlockType {
  slug: string;
  display_name: string;
  description: string | null;
  schema: Record<string, unknown>;
  secret_fields: string[];
  builtin: boolean;
  created_at: string;
  updated_at: string;
}

export interface BlockDocument {
  id: string;
  block_type_slug: string;
  name: string;
  data: Record<string, unknown>;
  description: string | null;
  created_at: string;
  updated_at: string;
}

export interface Variable {
  key: string;
  value: unknown;
  is_secret: boolean;
  description: string | null;
  created_at: string;
  updated_at: string;
}

export interface Workspace {
  name: string;
  description: string | null;
  created_at: string;
  updated_at: string;
}

export interface ApiKeyRecord {
  id: string;
  name: string;
  key_prefix: string;
  role: Role;
  workspace: string;
  revoked: boolean;
  created_at: string;
  expires_at: string | null;
}

export interface AuditLogEntry {
  id: string;
  actor: string;
  role: string;
  workspace: string;
  method: string;
  path: string;
  status_code: number;
  resource_kind: string | null;
  resource_id: string | null;
  detail: string | null;
  occurred_at: string;
}

export interface AuthPrincipal {
  actor: string;
  role: Role;
  workspace: string;
  is_anonymous: boolean;
}

export interface MetricsSnapshot {
  flow_runs_created: number;
  flow_runs_completed: number;
  flow_runs_failed: number;
  flow_runs_cancelled: number;
  flow_runs_crashed: number;
  task_runs_created: number;
  task_runs_completed: number;
  task_runs_failed: number;
  events_ingested: number;
  automations_triggered: number;
  webhook_requests: number;
}

export interface Overview {
  work_pool_count: number;
  online_worker_count: number;
  enabled_automation_count: number;
  work_pools: Array<WorkPoolSummary & {
    workers: number;
    online: number;
    draining: number;
  }>;
}

export interface StatsResponse {
  storage_backend: string;
  messaging_broker: string;
  metrics: MetricsSnapshot;
}

export interface FlowRunDetailResponse {
  flow_run: FlowRun;
  task_runs: TaskRun[];
  artifacts: Artifact[];
}

export interface RunActivity {
  created_from: string;
  created_before: string;
  bucket_us: number;
  buckets: Record<string, number>[];
}

export interface FlowRunsQueryParams {
  q?: string;
  created_from?: string;
  created_before?: string;
  flow_id?: string;
  deployment_id?: string;
  work_pool_id?: string;
  work_queue_id?: string;
  root_flow_run_id?: string;
  state_type?: StateType | '';
  state_types?: StateType[];
  phase?: 'active' | 'upcoming' | 'past';
  limit?: number;
  offset?: number;
}

export interface AuthConfig {
  mode: 'none' | 'bearer' | 'basic';
  apiKey: string;
  username: string;
  password: string;
  workspace: string;
}

export type RouteId =
  | 'overview'
  | 'runs'
  | 'waits'
  | 'artifacts'
  | 'logs'
  | 'events'
  | 'deployments'
  | 'pools'
  | 'concurrency'
  | 'automations'
  | 'blocks'
  | 'variables'
  | 'access';
