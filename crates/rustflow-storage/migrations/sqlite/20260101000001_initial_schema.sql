-- Initial rustflow schema for SQLite.
-- Conventions:
--   * UUIDs are stored as canonical 36-char lowercase hyphenated TEXT (UUIDv7 sorts chronologically).
--   * Timestamps are stored as INTEGER UTC epoch microseconds (preserves exact numeric ordering).
--   * JSON payloads are stored as TEXT.
--   * Booleans are stored as INTEGER (0 / 1).

CREATE TABLE IF NOT EXISTS flows (
    id TEXT PRIMARY KEY NOT NULL,
    namespace TEXT NOT NULL,
    name TEXT NOT NULL,
    labels_json TEXT NOT NULL DEFAULT '{}',
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    UNIQUE (namespace, name)
);

CREATE TABLE IF NOT EXISTS work_pools (
    id TEXT PRIMARY KEY NOT NULL,
    name TEXT NOT NULL UNIQUE,
    pool_type TEXT NOT NULL,
    base_job_template_json TEXT NOT NULL DEFAULT '{}',
    paused INTEGER NOT NULL DEFAULT 0 CHECK (paused IN (0, 1)),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS workers (
    id TEXT PRIMARY KEY NOT NULL,
    work_pool_id TEXT NOT NULL REFERENCES work_pools(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    status TEXT NOT NULL,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    last_heartbeat_at INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    UNIQUE (work_pool_id, name)
);

CREATE TABLE IF NOT EXISTS deployments (
    id TEXT PRIMARY KEY NOT NULL,
    flow_id TEXT NOT NULL REFERENCES flows(id) ON DELETE CASCADE,
    work_pool_id TEXT REFERENCES work_pools(id) ON DELETE SET NULL,
    name TEXT NOT NULL,
    schedule_json TEXT,
    parameters_json TEXT NOT NULL DEFAULT '{}',
    paused INTEGER NOT NULL DEFAULT 0 CHECK (paused IN (0, 1)),
    version INTEGER NOT NULL DEFAULT 1,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    UNIQUE (flow_id, name)
);

-- NOTE: parent_task_run_id and root_flow_run_id intentionally omit DB-level circular FKs
-- because SQLite does not support ALTER TABLE ADD CONSTRAINT and task_runs references flow_runs.
CREATE TABLE IF NOT EXISTS flow_runs (
    id TEXT PRIMARY KEY NOT NULL,
    flow_id TEXT NOT NULL REFERENCES flows(id) ON DELETE CASCADE,
    deployment_id TEXT REFERENCES deployments(id) ON DELETE SET NULL,
    work_pool_id TEXT REFERENCES work_pools(id) ON DELETE SET NULL,
    parent_task_run_id TEXT,
    root_flow_run_id TEXT,
    name TEXT NOT NULL,
    state_type TEXT NOT NULL,
    state_name TEXT NOT NULL,
    state_message TEXT,
    state_details_json TEXT NOT NULL DEFAULT '{}',
    parameters_json TEXT NOT NULL DEFAULT '{}',
    idempotency_key TEXT,
    scheduled_start_time INTEGER,
    start_time INTEGER,
    end_time INTEGER,
    version INTEGER NOT NULL DEFAULT 1,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_flow_runs_idempotency_key
    ON flow_runs (idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_flow_runs_claim
    ON flow_runs (work_pool_id, state_type, scheduled_start_time);

CREATE INDEX IF NOT EXISTS idx_flow_runs_flow_created
    ON flow_runs (flow_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_flow_runs_root
    ON flow_runs (root_flow_run_id)
    WHERE root_flow_run_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS task_runs (
    id TEXT PRIMARY KEY NOT NULL,
    flow_run_id TEXT NOT NULL REFERENCES flow_runs(id) ON DELETE CASCADE,
    task_key TEXT NOT NULL,
    name TEXT NOT NULL,
    cache_key TEXT,
    state_type TEXT NOT NULL,
    state_name TEXT NOT NULL,
    state_message TEXT,
    state_details_json TEXT NOT NULL DEFAULT '{}',
    attempt INTEGER NOT NULL DEFAULT 1,
    start_time INTEGER,
    end_time INTEGER,
    version INTEGER NOT NULL DEFAULT 1,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_task_runs_flow_created
    ON task_runs (flow_run_id, created_at ASC);

CREATE INDEX IF NOT EXISTS idx_task_runs_cache_key
    ON task_runs (cache_key)
    WHERE cache_key IS NOT NULL;

CREATE TABLE IF NOT EXISTS state_transitions (
    id TEXT PRIMARY KEY NOT NULL,
    run_kind TEXT NOT NULL CHECK (run_kind IN ('flow', 'task')),
    run_id TEXT NOT NULL,
    from_state TEXT,
    to_state TEXT NOT NULL,
    state_name TEXT NOT NULL,
    reason TEXT,
    details_json TEXT NOT NULL DEFAULT '{}',
    occurred_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_state_transitions_run
    ON state_transitions (run_kind, run_id, occurred_at ASC, id ASC);

CREATE TABLE IF NOT EXISTS concurrency_limits (
    id TEXT PRIMARY KEY NOT NULL,
    tag TEXT NOT NULL UNIQUE,
    max_slots INTEGER NOT NULL CHECK (max_slots >= 0),
    active_slots INTEGER NOT NULL DEFAULT 0 CHECK (active_slots >= 0),
    slot_decay_per_second REAL NOT NULL DEFAULT 0.0,
    active INTEGER NOT NULL DEFAULT 1 CHECK (active IN (0, 1)),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS concurrency_leases (
    id TEXT PRIMARY KEY NOT NULL,
    limit_id TEXT NOT NULL REFERENCES concurrency_limits(id) ON DELETE CASCADE,
    holder_id TEXT NOT NULL,
    slots INTEGER NOT NULL CHECK (slots > 0),
    acquired_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_concurrency_leases_expires
    ON concurrency_leases (expires_at ASC);

CREATE INDEX IF NOT EXISTS idx_concurrency_leases_limit
    ON concurrency_leases (limit_id);

CREATE TABLE IF NOT EXISTS events (
    id TEXT PRIMARY KEY NOT NULL,
    name TEXT NOT NULL,
    resource_id TEXT NOT NULL,
    resource_kind TEXT NOT NULL,
    payload_json TEXT NOT NULL DEFAULT '{}',
    occurred_at INTEGER NOT NULL,
    received_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_events_name_occurred
    ON events (name, occurred_at DESC);

CREATE TABLE IF NOT EXISTS automations (
    id TEXT PRIMARY KEY NOT NULL,
    name TEXT NOT NULL UNIQUE,
    enabled INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
    trigger_spec_json TEXT NOT NULL,
    actions_spec_json TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS automation_buckets (
    automation_id TEXT NOT NULL REFERENCES automations(id) ON DELETE CASCADE,
    bucket_key TEXT NOT NULL,
    count INTEGER NOT NULL DEFAULT 0,
    window_start INTEGER NOT NULL,
    window_end INTEGER NOT NULL,
    triggered_at INTEGER,
    PRIMARY KEY (automation_id, bucket_key)
);

CREATE INDEX IF NOT EXISTS idx_automation_buckets_window_end
    ON automation_buckets (window_end ASC)
    WHERE triggered_at IS NULL;

CREATE TABLE IF NOT EXISTS logs (
    id TEXT PRIMARY KEY NOT NULL,
    flow_run_id TEXT REFERENCES flow_runs(id) ON DELETE CASCADE,
    task_run_id TEXT REFERENCES task_runs(id) ON DELETE CASCADE,
    level TEXT NOT NULL,
    message TEXT NOT NULL,
    logger_name TEXT NOT NULL,
    timestamp INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_logs_flow_run_ts
    ON logs (flow_run_id, timestamp ASC);

CREATE INDEX IF NOT EXISTS idx_logs_task_run_ts
    ON logs (task_run_id, timestamp ASC)
    WHERE task_run_id IS NOT NULL;
