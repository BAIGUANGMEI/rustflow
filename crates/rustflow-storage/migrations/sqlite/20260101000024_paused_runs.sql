-- The wake scanner and wait backlog probe need only top-level paused runs.
CREATE INDEX flow_runs_paused_wake ON flow_runs (id)
    WHERE state_type = 'paused' AND parent_task_run_id IS NULL;
