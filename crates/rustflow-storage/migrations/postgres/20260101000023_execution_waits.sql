-- The first registration fixes the deadline across processes and restarts.
CREATE TABLE execution_waits (
    execution_id TEXT NOT NULL,
    wait_key TEXT NOT NULL,
    kind TEXT NOT NULL,
    spec_json TEXT NOT NULL,
    created_ms BIGINT NOT NULL,
    deadline_ms BIGINT,
    outcome_json TEXT,
    PRIMARY KEY (execution_id, wait_key)
);
CREATE INDEX execution_waits_deadlines ON execution_waits (deadline_ms)
    WHERE outcome_json IS NULL AND deadline_ms IS NOT NULL;
