ALTER TABLE deployments ADD COLUMN misfire_policy TEXT NOT NULL DEFAULT 'catch_up_latest';
ALTER TABLE deployments ADD COLUMN catchup_window_secs INTEGER;
ALTER TABLE deployments ADD COLUMN late_run_expiration_secs INTEGER;

ALTER TABLE workers ADD COLUMN session_id TEXT;

ALTER TABLE flow_runs ADD COLUMN worker_id TEXT REFERENCES workers(id) ON DELETE SET NULL;
ALTER TABLE flow_runs ADD COLUMN worker_session_id TEXT;

CREATE INDEX IF NOT EXISTS idx_flow_runs_active_worker
    ON flow_runs (state_type, worker_id, updated_at)
    WHERE state_type IN ('pending', 'running');

CREATE INDEX IF NOT EXISTS idx_flow_runs_scheduled_due
    ON flow_runs (state_type, scheduled_start_time)
    WHERE state_type = 'scheduled' AND scheduled_start_time IS NOT NULL;
