-- M5: deployment JSON parameter schema and global variables / encrypted secrets table.
ALTER TABLE deployments ADD COLUMN IF NOT EXISTS parameter_schema JSONB NOT NULL DEFAULT '{}'::jsonb;

CREATE TABLE IF NOT EXISTS variables (
    key TEXT PRIMARY KEY,
    value JSONB NOT NULL,
    is_secret BOOLEAN NOT NULL DEFAULT FALSE,
    description TEXT,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);
