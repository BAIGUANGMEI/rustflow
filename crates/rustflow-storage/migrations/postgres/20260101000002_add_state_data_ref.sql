-- Add opaque state_data_ref column to persist external result pointers for caching & inspection.
ALTER TABLE flow_runs ADD COLUMN IF NOT EXISTS state_data_ref TEXT;
ALTER TABLE task_runs ADD COLUMN IF NOT EXISTS state_data_ref TEXT;
