CREATE TABLE IF NOT EXISTS work_queues (
    id UUID PRIMARY KEY,
    work_pool_id UUID NOT NULL REFERENCES work_pools(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    priority INTEGER NOT NULL DEFAULT 1,
    concurrency_limit BIGINT,
    paused BOOLEAN NOT NULL DEFAULT FALSE,
    description TEXT,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    UNIQUE (work_pool_id, name)
);
CREATE INDEX IF NOT EXISTS idx_work_queues_pool_priority ON work_queues (work_pool_id, priority ASC, name ASC);

ALTER TABLE deployments ADD COLUMN IF NOT EXISTS work_queue_id UUID REFERENCES work_queues(id) ON DELETE SET NULL;
ALTER TABLE deployments ADD COLUMN IF NOT EXISTS schedules JSONB NOT NULL DEFAULT '[]'::jsonb;
ALTER TABLE deployments ADD COLUMN IF NOT EXISTS concurrency_limit BIGINT;
ALTER TABLE deployments ADD COLUMN IF NOT EXISTS collision_strategy TEXT NOT NULL DEFAULT 'enqueue';

ALTER TABLE flow_runs ADD COLUMN IF NOT EXISTS work_queue_id UUID REFERENCES work_queues(id) ON DELETE SET NULL;
CREATE INDEX IF NOT EXISTS idx_flow_runs_work_queue_state ON flow_runs (work_queue_id, state_type);
CREATE INDEX IF NOT EXISTS idx_flow_runs_deployment_state ON flow_runs (deployment_id, state_type);

ALTER TABLE concurrency_limits ADD COLUMN IF NOT EXISTS decay_slots DOUBLE PRECISION NOT NULL DEFAULT 0.0;
ALTER TABLE concurrency_limits ADD COLUMN IF NOT EXISTS last_decay_at TIMESTAMPTZ;
