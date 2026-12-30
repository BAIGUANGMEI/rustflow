ALTER TABLE task_runs ADD COLUMN IF NOT EXISTS upstream_task_run_ids JSONB NOT NULL DEFAULT '[]'::jsonb;

CREATE TABLE IF NOT EXISTS artifacts (
    id UUID PRIMARY KEY,
    key TEXT,
    kind TEXT NOT NULL,
    flow_run_id UUID REFERENCES flow_runs(id) ON DELETE CASCADE,
    task_run_id UUID REFERENCES task_runs(id) ON DELETE CASCADE,
    description TEXT,
    data JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_artifacts_flow_run ON artifacts (flow_run_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_artifacts_key ON artifacts (key, created_at DESC);

CREATE TABLE IF NOT EXISTS block_types (
    slug TEXT PRIMARY KEY,
    display_name TEXT NOT NULL,
    description TEXT,
    schema JSONB NOT NULL,
    secret_fields JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS blocks (
    id UUID PRIMARY KEY,
    block_type_slug TEXT NOT NULL,
    name TEXT NOT NULL,
    data JSONB NOT NULL,
    description TEXT,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    UNIQUE (block_type_slug, name)
);

CREATE TABLE IF NOT EXISTS workspaces (
    name TEXT PRIMARY KEY,
    description TEXT,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);
INSERT INTO workspaces (name, description, created_at, updated_at)
VALUES ('default', 'Default workspace', NOW(), NOW())
ON CONFLICT (name) DO NOTHING;

CREATE TABLE IF NOT EXISTS api_keys (
    id UUID PRIMARY KEY,
    name TEXT NOT NULL,
    key_prefix TEXT NOT NULL,
    key_hash TEXT NOT NULL UNIQUE,
    role TEXT NOT NULL DEFAULT 'operator',
    workspace TEXT NOT NULL DEFAULT 'default',
    revoked BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS audit_logs (
    id UUID PRIMARY KEY,
    actor TEXT NOT NULL,
    role TEXT NOT NULL,
    workspace TEXT NOT NULL,
    method TEXT NOT NULL,
    path TEXT NOT NULL,
    status_code INTEGER NOT NULL,
    resource_kind TEXT,
    resource_id TEXT,
    detail TEXT,
    occurred_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_audit_logs_occurred_at ON audit_logs (occurred_at DESC);

CREATE INDEX IF NOT EXISTS idx_logs_timestamp ON logs (timestamp DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_logs_task_run ON logs (task_run_id, timestamp ASC);
