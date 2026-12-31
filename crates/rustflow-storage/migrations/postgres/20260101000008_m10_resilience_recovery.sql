ALTER TABLE deployments ADD COLUMN IF NOT EXISTS misfire_policy TEXT NOT NULL DEFAULT 'catch_up_latest';
ALTER TABLE deployments ADD COLUMN IF NOT EXISTS catchup_window_secs BIGINT;
ALTER TABLE deployments ADD COLUMN IF NOT EXISTS late_run_expiration_secs BIGINT;

ALTER TABLE workers ADD COLUMN IF NOT EXISTS session_id UUID;

ALTER TABLE flow_runs ADD COLUMN IF NOT EXISTS worker_id UUID REFERENCES workers(id) ON DELETE SET NULL;
ALTER TABLE flow_runs ADD COLUMN IF NOT EXISTS worker_session_id UUID;

CREATE INDEX IF NOT EXISTS idx_flow_runs_active_worker
    ON flow_runs (state_type, worker_id, updated_at)
    WHERE state_type IN ('pending', 'running');

CREATE INDEX IF NOT EXISTS idx_flow_runs_scheduled_due
    ON flow_runs (state_type, scheduled_start_time)
    WHERE state_type = 'scheduled' AND scheduled_start_time IS NOT NULL;
