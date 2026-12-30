ALTER TABLE task_runs ADD COLUMN upstream_task_run_ids_json TEXT NOT NULL DEFAULT '[]';

CREATE TABLE IF NOT EXISTS artifacts (
    id TEXT PRIMARY KEY,
    key TEXT,
    kind TEXT NOT NULL,
    flow_run_id TEXT REFERENCES flow_runs(id) ON DELETE CASCADE,
    task_run_id TEXT REFERENCES task_runs(id) ON DELETE CASCADE,
    description TEXT,
    data_json TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_artifacts_flow_run ON artifacts (flow_run_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_artifacts_key ON artifacts (key, created_at DESC);

CREATE TABLE IF NOT EXISTS block_types (
    slug TEXT PRIMARY KEY,
    display_name TEXT NOT NULL,
    description TEXT,
    schema_json TEXT NOT NULL,
    secret_fields_json TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS blocks (
    id TEXT PRIMARY KEY,
    block_type_slug TEXT NOT NULL,
    name TEXT NOT NULL,
    data_json TEXT NOT NULL,
    description TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    UNIQUE (block_type_slug, name)
);

CREATE TABLE IF NOT EXISTS workspaces (
    name TEXT PRIMARY KEY,
    description TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
INSERT OR IGNORE INTO workspaces (name, description, created_at, updated_at)
VALUES ('default', 'Default workspace', 0, 0);

CREATE TABLE IF NOT EXISTS api_keys (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    key_prefix TEXT NOT NULL,
    key_hash TEXT NOT NULL UNIQUE,
    role TEXT NOT NULL DEFAULT 'operator',
    workspace TEXT NOT NULL DEFAULT 'default',
    revoked INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    expires_at INTEGER
);

CREATE TABLE IF NOT EXISTS audit_logs (
    id TEXT PRIMARY KEY,
    actor TEXT NOT NULL,
    role TEXT NOT NULL,
    workspace TEXT NOT NULL,
    method TEXT NOT NULL,
    path TEXT NOT NULL,
    status_code INTEGER NOT NULL,
    resource_kind TEXT,
    resource_id TEXT,
    detail TEXT,
    occurred_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_audit_logs_occurred_at ON audit_logs (occurred_at DESC);

CREATE INDEX IF NOT EXISTS idx_logs_timestamp ON logs (timestamp DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_logs_task_run ON logs (task_run_id, timestamp ASC);
