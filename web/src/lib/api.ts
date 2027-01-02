import type {
  ActionSpec,
  ApiKeyRecord,
  Artifact,
  ArtifactKind,
  AuditLogEntry,
  AuthConfig,
  AuthPrincipal,
  Automation,
  BlockDocument,
  BlockType,
  CollisionStrategy,
  ConcurrencyLimit,
  Deployment,
  EventRecord,
  Flow,
  FlowRun,
  FlowRunDetailResponse,
  FlowRunsQueryParams,
  RunActivity,
  LogEntry,
  MisfirePolicy,
  Overview,
  PullStep,
  Role,
  Schedule,
  StateTransition,
  StatsResponse,
  TriggerSpec,
  UpcomingRun,
  Variable,
  WorkPool,
  WorkQueue,
  Worker,
  GpuReport,
  Workspace,
} from '../types/api';

export class ApiError extends Error {
  status: number;
  constructor(message: string, status: number) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
  }
}

export function shouldPausePoll(authModalOpen: boolean, error: unknown): boolean {
  return (
    authModalOpen ||
    (error instanceof ApiError && (error.status === 401 || error.status === 403))
  );
}

export function utf8ToBase64(input: string): string {
  const bytes = new TextEncoder().encode(input);
  let binary = '';
  for (let i = 0; i < bytes.length; i += 1) {
    binary += String.fromCharCode(bytes[i]);
  }
  return btoa(binary);
}

export function buildAuthHeaders(auth: AuthConfig): Record<string, string> {
  const headers: Record<string, string> = {};
  if (auth.mode === 'bearer' && auth.apiKey.trim()) {
    headers['Authorization'] = `Bearer ${auth.apiKey.trim()}`;
  } else if (auth.mode === 'basic' && (auth.username.trim() || auth.password)) {
    headers['Authorization'] = `Basic ${utf8ToBase64(`${auth.username.trim()}:${auth.password}`)}`;
  }
  if (auth.workspace.trim()) {
    headers['X-Rustflow-Workspace'] = auth.workspace.trim();
  }
  return headers;
}

export const EMPTY_AUTH: AuthConfig = {
  mode: 'none',
  apiKey: '',
  username: '',
  password: '',
  workspace: '',
};

const AUTH_SESSION_KEY = 'rf_auth_session';
const WORKSPACE_PREF_KEY = 'rf_workspace_pref';

export function loadStoredAuth(): AuthConfig {
  try {
    const rawSession = sessionStorage.getItem(AUTH_SESSION_KEY);
    const savedWorkspace = localStorage.getItem(WORKSPACE_PREF_KEY) || '';
    if (rawSession) {
      const parsed = JSON.parse(rawSession) as Partial<AuthConfig>;
      const mode =
        parsed.mode === 'bearer' || parsed.mode === 'basic' || parsed.mode === 'none'
          ? parsed.mode
          : 'none';
      return {
        mode,
        apiKey: typeof parsed.apiKey === 'string' ? parsed.apiKey : '',
        username: typeof parsed.username === 'string' ? parsed.username : '',
        password: typeof parsed.password === 'string' ? parsed.password : '',
        workspace:
          typeof parsed.workspace === 'string' && parsed.workspace
            ? parsed.workspace
            : savedWorkspace,
      };
    }
    // Migrate non-sensitive workspace only from legacy localStorage; do not persist plaintext secrets in localStorage.
    const rawLegacy = localStorage.getItem('rf_auth_config');
    if (rawLegacy) {
      const parsed = JSON.parse(rawLegacy) as Partial<AuthConfig>;
      const ws = typeof parsed.workspace === 'string' ? parsed.workspace : savedWorkspace;
      if (ws) localStorage.setItem(WORKSPACE_PREF_KEY, ws);
      localStorage.removeItem('rf_auth_config');
      localStorage.removeItem('rf_api_key');
      localStorage.removeItem('rf_workspace');
      return {
        ...EMPTY_AUTH,
        workspace: ws,
      };
    }
    const legacyWs = localStorage.getItem('rf_workspace') || savedWorkspace;
    if (legacyWs) {
      return {
        ...EMPTY_AUTH,
        workspace: legacyWs,
      };
    }
  } catch {
    // ignore storage errors
  }
  return { ...EMPTY_AUTH };
}

export function saveStoredAuth(auth: AuthConfig): void {
  try {
    sessionStorage.setItem(
      AUTH_SESSION_KEY,
      JSON.stringify({
        mode: auth.mode,
        apiKey: auth.apiKey,
        username: auth.username,
        password: auth.password,
        workspace: auth.workspace,
      })
    );
    if (auth.workspace.trim()) {
      localStorage.setItem(WORKSPACE_PREF_KEY, auth.workspace.trim());
    } else {
      localStorage.removeItem(WORKSPACE_PREF_KEY);
    }
    // Always purge any legacy plaintext credentials from localStorage.
    localStorage.removeItem('rf_auth_config');
    localStorage.removeItem('rf_api_key');
    localStorage.removeItem('rf_workspace');
  } catch {
    // ignore storage errors
  }
}

let activeAuth: AuthConfig = EMPTY_AUTH;
let connection = new AbortController();
let onUnauthorizedHandler: (() => void) | null = null;

export function setApiClientAuth(auth: AuthConfig): void {
  const previous = connection;
  connection = new AbortController();
  activeAuth = auth;
  previous.abort();
}

export function getConnectionSignal(): AbortSignal {
  return connection.signal;
}

export function getApiClientAuth(): AuthConfig {
  return activeAuth;
}

export function setOnUnauthorized(handler: (() => void) | null): void {
  onUnauthorizedHandler = handler;
}

export async function apiRequest<T>(
  path: string,
  options: Omit<RequestInit, 'body'> & { body?: unknown } = {},
  authOverride?: AuthConfig
): Promise<T> {
  const headers: Record<string, string> = {
    ...buildAuthHeaders(authOverride ?? activeAuth),
    ...(options.headers as Record<string, string> | undefined),
  };
  let body: BodyInit | undefined;
  if (options.body !== undefined) {
    headers['Content-Type'] = headers['Content-Type'] || 'application/json';
    body = typeof options.body === 'string' ? options.body : JSON.stringify(options.body);
  }

  const session = getConnectionSignal();
  const signal = options.signal ? AbortSignal.any([session, options.signal]) : session;
  const resp = await fetch(path, { ...options, headers, body, signal });
  const text = await resp.text();
  // A buffered response may finish after a reconnect, including a stale 401.
  signal.throwIfAborted();
  let data: unknown = null;
  if (text) {
    try {
      data = JSON.parse(text);
    } catch {
      data = text;
    }
  }

  if (resp.status === 401 && onUnauthorizedHandler) {
    onUnauthorizedHandler();
  }

  if (!resp.ok) {
    const message =
      data && typeof data === 'object' && 'error' in data && typeof (data as { error: unknown }).error === 'string'
        ? (data as { error: string }).error
        : `${resp.status} ${resp.statusText}`;
    throw new ApiError(message, resp.status);
  }
  return data as T;
}

export interface UpsertDeploymentPayload {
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
}

export type DeliveryKind = 'publish' | 'evaluate' | 'action';
export interface DeadLetter {
  kind: DeliveryKind;
  seq: number;
  job_id: string;
  replays: number;
  attempts: number;
  created_ms: number;
  last_error: string | null;
}
export interface DeliveryStatus {
  queues: Record<DeliveryKind, { pending: number; dead: number; oldest_age_ms: number }>;
  dead_letters: DeadLetter[];
}

export const api = {
  deliveries: (after: number) =>
    apiRequest<DeliveryStatus>('/api/v1/deliveries?limit=25&after=' + after),
  replayDelivery: ({ kind, job_id, replays }: DeadLetter, reason: string) =>
    apiRequest<{ queued: boolean }>('/api/v1/deliveries/replay', {
      method: 'POST', body: { kind, job_id, replays, reason },
    }),
  stats: () => apiRequest<StatsResponse>('/api/v1/stats'),
  overview: () => apiRequest<Overview>('/api/v1/overview'),

  metricsText: async () => {
    const resp = await fetch('/metrics');
    if (!resp.ok) throw new ApiError(`${resp.status} ${resp.statusText}`, resp.status);
    return resp.text();
  },

  // Flows
  listFlows: (limit = 200) =>
    apiRequest<{ flows: Flow[] }>(`/api/v1/flows?limit=${limit}`),
  upsertFlow: (payload: { namespace: string; name: string; labels?: Record<string, unknown> }) =>
    apiRequest<{ flow: Flow }>('/api/v1/flows', { method: 'POST', body: payload }),

  // Flow Runs
  runActivity: (window: string) =>
    apiRequest<RunActivity>(`/api/v1/flow-runs/activity?window=${encodeURIComponent(window)}`),
  listFlowRuns: (params: FlowRunsQueryParams = {}) => {
    const qs = new URLSearchParams();
    if (params.flow_id) qs.set('flow_id', params.flow_id);
    if (params.deployment_id) qs.set('deployment_id', params.deployment_id);
    if (params.work_pool_id) qs.set('work_pool_id', params.work_pool_id);
    if (params.work_queue_id) qs.set('work_queue_id', params.work_queue_id);
    if (params.q?.trim()) qs.set('q', params.q.trim());
    if (params.created_from) qs.set('created_from', params.created_from);
    if (params.created_before) qs.set('created_before', params.created_before);
    if (params.root_flow_run_id) qs.set('root_flow_run_id', params.root_flow_run_id);
    if (params.state_type) qs.set('state_type', params.state_type);
    if (params.state_types && params.state_types.length > 0) {
      qs.set('state_types', params.state_types.join(','));
    }
    if (params.phase) qs.set('phase', params.phase);
    qs.set('limit', String(params.limit ?? 50));
    qs.set('offset', String(params.offset ?? 0));
    return apiRequest<{ flow_runs: FlowRun[] }>(`/api/v1/flow-runs?${qs.toString()}`);
  },
  getFlowRun: (id: string) =>
    apiRequest<FlowRunDetailResponse>(`/api/v1/flow-runs/${encodeURIComponent(id)}`),
  getFlowRunTransitions: (id: string) =>
    apiRequest<{ transitions: StateTransition[] }>(`/api/v1/flow-runs/${encodeURIComponent(id)}/transitions`),
  getFlowRunLogs: (id: string, params: { task_run_id?: string; level?: string; q?: string; limit?: number } = {}) => {
    const qs = new URLSearchParams({ limit: String(params.limit ?? 500) });
    if (params.task_run_id) qs.set('task_run_id', params.task_run_id);
    if (params.level) qs.set('level', params.level);
    if (params.q) qs.set('q', params.q);
    return apiRequest<{ logs: LogEntry[] }>(`/api/v1/flow-runs/${encodeURIComponent(id)}/logs?${qs.toString()}`);
  },
  listCheckpoints: (execution: string, limit: number, after?: string) => {
    const qs = new URLSearchParams({ limit: String(limit) });
    if (after) qs.set('after', after);
    return apiRequest<{ checkpoints: { step: string; revision: number; updated_at_ms: number }[] }>(
      `/api/v1/checkpoints/${encodeURIComponent(execution)}?${qs}`
    );
  },
  resumeFlowRun: (id: string, execution_id: string) =>
    apiRequest<{ flow_run: FlowRun; resumed_from: string }>(
      `/api/v1/flow-runs/${encodeURIComponent(id)}/resume`,
      { method: 'POST', body: { execution_id } }
    ),
  cancelFlowRun: (id: string, reason: string) =>
    apiRequest<{ flow_run: FlowRun }>(`/api/v1/flow-runs/${encodeURIComponent(id)}/cancel`, {
      method: 'POST',
      body: { reason },
    }),

  // Deployments & Schedules
  listDeployments: (limit = 200) =>
    apiRequest<{ deployments: Deployment[] }>(`/api/v1/deployments?limit=${limit}`),
  upsertDeployment: (payload: UpsertDeploymentPayload) =>
    apiRequest<{ deployment: Deployment }>('/api/v1/deployments', { method: 'POST', body: payload }),
  deleteDeployment: (id: string) =>
    apiRequest<{ deleted: boolean }>(`/api/v1/deployments/${encodeURIComponent(id)}`, { method: 'DELETE' }),
  triggerDeployment: (id: string, payload: { parameters?: Record<string, unknown>; name?: string }) =>
    apiRequest<{ flow_run: FlowRun }>(`/api/v1/deployments/${encodeURIComponent(id)}/run`, {
      method: 'POST',
      body: payload,
    }),
  backfillDeployment: (
    id: string,
    payload: { start_time: string; end_time: string; max_runs?: number; parameters?: Record<string, unknown>; name_prefix?: string }
  ) =>
    apiRequest<{ flow_runs: FlowRun[]; count: number }>(
      `/api/v1/deployments/${encodeURIComponent(id)}/backfill`,
      { method: 'POST', body: payload }
    ),
  listUpcomingDeployments: (limit = 12, horizonHours = 168) =>
    apiRequest<{ upcoming: UpcomingRun[] }>(
      `/api/v1/deployments/upcoming?limit=${limit}&horizon_hours=${horizonHours}`
    ),
  previewSchedules: (schedules: Schedule[], count = 5, defaultAnchor?: string, signal?: AbortSignal) =>
    apiRequest<{ occurrences: string[] }>('/api/v1/schedules/preview', {
      method: 'POST',
      body: { schedules, count, default_anchor: defaultAnchor },
      signal,
    }),

  // Work Pools, Queues, Workers
  listWorkPools: (limit = 100, offset = 0, name?: string, signal?: AbortSignal) => {
    const query = new URLSearchParams({ limit: String(limit), offset: String(offset) });
    if (name !== undefined) query.set('name', name);
    return apiRequest<{ work_pools: WorkPool[] }>(`/api/v1/work-pools?${query}`, { signal });
  },
  upsertWorkPool: (payload: {
    name: string;
    pool_type: string;
    base_job_template: Record<string, unknown>;
    paused: boolean;
  }) => apiRequest<{ work_pool: WorkPool }>('/api/v1/work-pools', { method: 'POST', body: payload }),
  listWorkers: (poolId: string, signal?: AbortSignal) =>
    apiRequest<{ workers: Worker[]; gpu?: GpuReport | null }>(`/api/v1/work-pools/${encodeURIComponent(poolId)}/workers`, { signal }),
  listWorkQueues: (poolId: string, signal?: AbortSignal) =>
    apiRequest<{ work_queues: WorkQueue[] }>(`/api/v1/work-pools/${encodeURIComponent(poolId)}/queues`, { signal }),
  upsertWorkQueue: (
    poolId: string,
    payload: {
      name: string;
      priority: number;
      concurrency_limit: number | null;
      paused: boolean;
      description: string | null;
    }
  ) =>
    apiRequest<{ work_queue: WorkQueue }>(
      `/api/v1/work-pools/${encodeURIComponent(poolId)}/queues`,
      { method: 'POST', body: payload }
    ),
  deleteWorkQueue: (id: string) =>
    apiRequest<{ deleted: boolean }>(`/api/v1/work-queues/${encodeURIComponent(id)}`, { method: 'DELETE' }),

  // Concurrency
  listConcurrencyLimits: (limit = 100) =>
    apiRequest<{ limits: ConcurrencyLimit[] }>(`/api/v1/concurrency-limits?limit=${limit}`),
  upsertConcurrencyLimit: (payload: {
    tag: string;
    max_slots: number;
    slot_decay_per_second: number;
    active: boolean;
  }) =>
    apiRequest<{ limit: ConcurrencyLimit }>('/api/v1/concurrency-limits', {
      method: 'POST',
      body: payload,
    }),

  // Automations & Events & Webhooks
  listAutomations: (limit = 100, offset = 0, signal?: AbortSignal) =>
    apiRequest<{ automations: Automation[] }>(`/api/v1/automations?limit=${limit}&offset=${offset}`, { signal }),
  upsertAutomation: (payload: {
    name: string;
    enabled: boolean;
    trigger: TriggerSpec;
    actions: ActionSpec[];
  }) => apiRequest<{ automation: Automation }>('/api/v1/automations', { method: 'POST', body: payload }),
  deleteAutomation: (id: string) =>
    apiRequest<{ deleted: boolean }>(`/api/v1/automations/${encodeURIComponent(id)}`, { method: 'DELETE' }),
  listEvents: (params: { name_prefix?: string; resource_kind?: string; resource_id?: string; limit?: number } = {}) => {
    const qs = new URLSearchParams({ limit: String(params.limit ?? 120) });
    if (params.name_prefix) qs.set('name_prefix', params.name_prefix);
    if (params.resource_kind) qs.set('resource_kind', params.resource_kind);
    if (params.resource_id) qs.set('resource_id', params.resource_id);
    return apiRequest<{ events: EventRecord[] }>(`/api/v1/events?${qs.toString()}`);
  },
  sendWebhook: (slug: string, payload: unknown) =>
    apiRequest<{ event: EventRecord }>(`/webhooks/${encodeURIComponent(slug)}`, {
      method: 'POST',
      body: payload,
    }),

  // Logs
  queryLogs: (params: { flow_run_id?: string; task_run_id?: string; level?: string; q?: string; limit?: number } = {}) => {
    const qs = new URLSearchParams({ limit: String(params.limit ?? 300) });
    if (params.flow_run_id) qs.set('flow_run_id', params.flow_run_id);
    if (params.task_run_id) qs.set('task_run_id', params.task_run_id);
    if (params.level) qs.set('level', params.level);
    if (params.q) qs.set('q', params.q);
    return apiRequest<{ logs: LogEntry[] }>(`/api/v1/logs?${qs.toString()}`);
  },

  // Artifacts
  listArtifacts: (params: { flow_run_id?: string; task_run_id?: string; key?: string; kind?: ArtifactKind | ''; limit?: number } = {}) => {
    const qs = new URLSearchParams({ limit: String(params.limit ?? 100) });
    if (params.flow_run_id) qs.set('flow_run_id', params.flow_run_id);
    if (params.task_run_id) qs.set('task_run_id', params.task_run_id);
    if (params.key) qs.set('key', params.key);
    if (params.kind) qs.set('kind', params.kind);
    return apiRequest<{ artifacts: Artifact[] }>(`/api/v1/artifacts?${qs.toString()}`);
  },
  createArtifact: (payload: {
    key?: string | null;
    kind: ArtifactKind;
    flow_run_id?: string | null;
    task_run_id?: string | null;
    description?: string | null;
    data: unknown;
  }) => apiRequest<{ artifact: Artifact }>('/api/v1/artifacts', { method: 'POST', body: payload }),
  deleteArtifact: (id: string) =>
    apiRequest<{ deleted: boolean }>(`/api/v1/artifacts/${encodeURIComponent(id)}`, { method: 'DELETE' }),

  // Blocks
  listBlockTypes: () => apiRequest<{ block_types: BlockType[] }>('/api/v1/block-types'),
  listBlocks: (limit = 200) => apiRequest<{ blocks: BlockDocument[] }>(`/api/v1/blocks?limit=${limit}`),
  getBlock: (typeSlug: string, name: string) =>
    apiRequest<{ block: BlockDocument }>(
      `/api/v1/blocks/${encodeURIComponent(typeSlug)}/${encodeURIComponent(name)}`
    ),
  upsertBlock: (payload: {
    block_type_slug: string;
    name: string;
    data: Record<string, unknown>;
    description?: string | null;
  }) => apiRequest<{ block: BlockDocument }>('/api/v1/blocks', { method: 'POST', body: payload }),
  deleteBlock: (typeSlug: string, name: string) =>
    apiRequest<{ deleted: boolean }>(
      `/api/v1/blocks/${encodeURIComponent(typeSlug)}/${encodeURIComponent(name)}`,
      { method: 'DELETE' }
    ),

  // Variables
  listVariables: (limit = 200) => apiRequest<{ variables: Variable[] }>(`/api/v1/variables?limit=${limit}`),
  getVariable: (key: string) =>
    apiRequest<{ variable: Variable }>(`/api/v1/variables/${encodeURIComponent(key)}`),
  upsertVariable: (payload: {
    key: string;
    value: unknown;
    is_secret: boolean;
    description?: string | null;
  }) => apiRequest<{ variable: Variable }>('/api/v1/variables', { method: 'POST', body: payload }),
  deleteVariable: (key: string) =>
    apiRequest<{ deleted: boolean }>(`/api/v1/variables/${encodeURIComponent(key)}`, { method: 'DELETE' }),

  // Governance / Access
  whoami: () => apiRequest<{ principal: AuthPrincipal }>('/api/v1/auth/whoami'),
  listWorkspaces: () => apiRequest<{ workspaces: Workspace[] }>('/api/v1/workspaces'),
  upsertWorkspace: (payload: { name: string; description?: string | null }) =>
    apiRequest<{ workspace: Workspace }>('/api/v1/workspaces', { method: 'POST', body: payload }),
  deleteWorkspace: (name: string) =>
    apiRequest<{ deleted: boolean }>(`/api/v1/workspaces/${encodeURIComponent(name)}`, { method: 'DELETE' }),
  listApiKeys: () => apiRequest<{ api_keys: ApiKeyRecord[] }>('/api/v1/auth/keys'),
  createApiKey: (payload: { name: string; role: Role; workspace: string; expires_at?: string | null }) =>
    apiRequest<{ record: ApiKeyRecord; api_key: string }>('/api/v1/auth/keys', {
      method: 'POST',
      body: payload,
    }),
  revokeApiKey: (id: string) =>
    apiRequest<{ revoked: boolean }>(`/api/v1/auth/keys/${encodeURIComponent(id)}`, { method: 'DELETE' }),
  listAuditLogs: (params: { actor?: string; workspace?: string; method?: string; limit?: number } = {}) => {
    const qs = new URLSearchParams({ limit: String(params.limit ?? 150) });
    if (params.actor) qs.set('actor', params.actor);
    if (params.workspace) qs.set('workspace', params.workspace);
    if (params.method) qs.set('method', params.method);
    return apiRequest<{ audit_logs: AuditLogEntry[] }>(`/api/v1/audit-logs?${qs.toString()}`);
  },
};
