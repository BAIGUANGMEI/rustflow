-- Initial rustflow schema for PostgreSQL.
-- Schema-relative DDL (no `public.` prefix) so tests and multi-tenant setups
-- can isolate via `search_path`.

CREATE TABLE IF NOT EXISTS flows (
    id UUID PRIMARY KEY,
    namespace TEXT NOT NULL,
    name TEXT NOT NULL,
    labels JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    UNIQUE (namespace, name)
);

CREATE TABLE IF NOT EXISTS work_pools (
    id UUID PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    pool_type TEXT NOT NULL,
    base_job_template JSONB NOT NULL DEFAULT '{}'::jsonb,
    paused BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS workers (
    id UUID PRIMARY KEY,
    work_pool_id UUID NOT NULL REFERENCES work_pools(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    status TEXT NOT NULL,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    last_heartbeat_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    UNIQUE (work_pool_id, name)
);

CREATE TABLE IF NOT EXISTS deployments (
    id UUID PRIMARY KEY,
    flow_id UUID NOT NULL REFERENCES flows(id) ON DELETE CASCADE,
    work_pool_id UUID REFERENCES work_pools(id) ON DELETE SET NULL,
    name TEXT NOT NULL,
    schedule JSONB,
    parameters JSONB NOT NULL DEFAULT '{}'::jsonb,
    paused BOOLEAN NOT NULL DEFAULT FALSE,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    UNIQUE (flow_id, name)
);

-- NOTE: parent_task_run_id and root_flow_run_id intentionally omit circular FKs
-- to mirror SQLite schema semantics and keep subflow deletion predictable.
CREATE TABLE IF NOT EXISTS flow_runs (
    id UUID PRIMARY KEY,
    flow_id UUID NOT NULL REFERENCES flows(id) ON DELETE CASCADE,
    deployment_id UUID REFERENCES deployments(id) ON DELETE SET NULL,
    work_pool_id UUID REFERENCES work_pools(id) ON DELETE SET NULL,
    parent_task_run_id UUID,
    root_flow_run_id UUID,
    name TEXT NOT NULL,
    state_type TEXT NOT NULL,
    state_name TEXT NOT NULL,
    state_message TEXT,
    state_details JSONB NOT NULL DEFAULT '{}'::jsonb,
    parameters JSONB NOT NULL DEFAULT '{}'::jsonb,
    idempotency_key TEXT,
    scheduled_start_time TIMESTAMPTZ,
    start_time TIMESTAMPTZ,
    end_time TIMESTAMPTZ,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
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
    id UUID PRIMARY KEY,
    flow_run_id UUID NOT NULL REFERENCES flow_runs(id) ON DELETE CASCADE,
    task_key TEXT NOT NULL,
    name TEXT NOT NULL,
    cache_key TEXT,
    state_type TEXT NOT NULL,
    state_name TEXT NOT NULL,
    state_message TEXT,
    state_details JSONB NOT NULL DEFAULT '{}'::jsonb,
    attempt INTEGER NOT NULL DEFAULT 1,
    start_time TIMESTAMPTZ,
    end_time TIMESTAMPTZ,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_task_runs_flow_created
    ON task_runs (flow_run_id, created_at ASC);

CREATE INDEX IF NOT EXISTS idx_task_runs_cache_key
    ON task_runs (cache_key)
    WHERE cache_key IS NOT NULL;

CREATE TABLE IF NOT EXISTS state_transitions (
    id UUID PRIMARY KEY,
    run_kind TEXT NOT NULL CHECK (run_kind IN ('flow', 'task')),
    run_id UUID NOT NULL,
    from_state TEXT,
    to_state TEXT NOT NULL,
    state_name TEXT NOT NULL,
    reason TEXT,
    details JSONB NOT NULL DEFAULT '{}'::jsonb,
    occurred_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_state_transitions_run
    ON state_transitions (run_kind, run_id, occurred_at ASC, id ASC);

CREATE TABLE IF NOT EXISTS concurrency_limits (
    id UUID PRIMARY KEY,
    tag TEXT NOT NULL UNIQUE,
    max_slots BIGINT NOT NULL CHECK (max_slots >= 0),
    active_slots BIGINT NOT NULL DEFAULT 0 CHECK (active_slots >= 0),
    slot_decay_per_second DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS concurrency_leases (
    id UUID PRIMARY KEY,
    limit_id UUID NOT NULL REFERENCES concurrency_limits(id) ON DELETE CASCADE,
    holder_id TEXT NOT NULL,
    slots BIGINT NOT NULL CHECK (slots > 0),
    acquired_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_concurrency_leases_expires
    ON concurrency_leases (expires_at ASC);

CREATE INDEX IF NOT EXISTS idx_concurrency_leases_limit
    ON concurrency_leases (limit_id);

CREATE TABLE IF NOT EXISTS events (
    id UUID PRIMARY KEY,
    name TEXT NOT NULL,
    resource_id TEXT NOT NULL,
    resource_kind TEXT NOT NULL,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    occurred_at TIMESTAMPTZ NOT NULL,
    received_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_events_name_occurred
    ON events (name, occurred_at DESC);

CREATE TABLE IF NOT EXISTS automations (
    id UUID PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    trigger_spec JSONB NOT NULL,
    actions_spec JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS automation_buckets (
    automation_id UUID NOT NULL REFERENCES automations(id) ON DELETE CASCADE,
    bucket_key TEXT NOT NULL,
    count BIGINT NOT NULL DEFAULT 0,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    triggered_at TIMESTAMPTZ,
    PRIMARY KEY (automation_id, bucket_key)
);

CREATE INDEX IF NOT EXISTS idx_automation_buckets_window_end
    ON automation_buckets (window_end ASC)
    WHERE triggered_at IS NULL;

CREATE TABLE IF NOT EXISTS logs (
    id UUID PRIMARY KEY,
    flow_run_id UUID REFERENCES flow_runs(id) ON DELETE CASCADE,
    task_run_id UUID REFERENCES task_runs(id) ON DELETE CASCADE,
    level TEXT NOT NULL,
    message TEXT NOT NULL,
    logger_name TEXT NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_logs_flow_run_ts
    ON logs (flow_run_id, timestamp ASC);

CREATE INDEX IF NOT EXISTS idx_logs_task_run_ts
    ON logs (task_run_id, timestamp ASC)
    WHERE task_run_id IS NOT NULL;
