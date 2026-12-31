ALTER TABLE flow_runs ADD COLUMN IF NOT EXISTS orphan_requeue_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE flow_runs ADD COLUMN IF NOT EXISTS skip_late_expiration BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE deployments ADD COLUMN IF NOT EXISTS schedule_resumed_at TIMESTAMPTZ;

DROP INDEX IF EXISTS idx_flow_runs_active_worker;
CREATE INDEX IF NOT EXISTS idx_flow_runs_active_worker
    ON flow_runs (state_type, worker_id, updated_at)
    WHERE state_type IN ('pending', 'running', 'cancelling');
