ALTER TABLE flow_runs ADD COLUMN orphan_requeue_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE flow_runs ADD COLUMN skip_late_expiration INTEGER NOT NULL DEFAULT 0;
ALTER TABLE deployments ADD COLUMN schedule_resumed_at INTEGER;

DROP INDEX IF EXISTS idx_flow_runs_active_worker;
CREATE INDEX IF NOT EXISTS idx_flow_runs_active_worker
    ON flow_runs (state_type, worker_id, updated_at)
    WHERE state_type IN ('pending', 'running', 'cancelling');
