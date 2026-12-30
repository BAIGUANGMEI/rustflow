CREATE TABLE IF NOT EXISTS work_queues (
    id TEXT PRIMARY KEY,
    work_pool_id TEXT NOT NULL REFERENCES work_pools(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    priority INTEGER NOT NULL DEFAULT 1,
    concurrency_limit INTEGER,
    paused INTEGER NOT NULL DEFAULT 0,
    description TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    UNIQUE (work_pool_id, name)
);
CREATE INDEX IF NOT EXISTS idx_work_queues_pool_priority ON work_queues (work_pool_id, priority ASC, name ASC);

ALTER TABLE deployments ADD COLUMN work_queue_id TEXT REFERENCES work_queues(id) ON DELETE SET NULL;
ALTER TABLE deployments ADD COLUMN schedules_json TEXT NOT NULL DEFAULT '[]';
ALTER TABLE deployments ADD COLUMN concurrency_limit INTEGER;
ALTER TABLE deployments ADD COLUMN collision_strategy TEXT NOT NULL DEFAULT 'enqueue';

ALTER TABLE flow_runs ADD COLUMN work_queue_id TEXT REFERENCES work_queues(id) ON DELETE SET NULL;
CREATE INDEX IF NOT EXISTS idx_flow_runs_work_queue_state ON flow_runs (work_queue_id, state_type);
CREATE INDEX IF NOT EXISTS idx_flow_runs_deployment_state ON flow_runs (deployment_id, state_type);

ALTER TABLE concurrency_limits ADD COLUMN decay_slots REAL NOT NULL DEFAULT 0.0;
ALTER TABLE concurrency_limits ADD COLUMN last_decay_at INTEGER;
