-- A logical execution can span multiple flow runs and worker processes.
CREATE TABLE execution_checkpoints (
    execution_id TEXT NOT NULL,
    step_key TEXT NOT NULL,
    revision BIGINT NOT NULL CHECK (revision >= 1),
    value_json TEXT NOT NULL,
    updated_at_ms BIGINT NOT NULL,
    PRIMARY KEY (execution_id, step_key)
);
