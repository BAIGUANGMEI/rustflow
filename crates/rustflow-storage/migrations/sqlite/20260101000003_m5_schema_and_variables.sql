-- M5: deployment JSON parameter schema and global variables / encrypted secrets table.
ALTER TABLE deployments ADD COLUMN parameter_schema_json TEXT NOT NULL DEFAULT '{}';

CREATE TABLE IF NOT EXISTS variables (
    key TEXT PRIMARY KEY,
    value_json TEXT NOT NULL,
    is_secret INTEGER NOT NULL DEFAULT 0,
    description TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
