-- Serve the same stable order used for both full and filtered history pages.
CREATE INDEX flow_runs_recent ON flow_runs(created_at DESC, id DESC);
CREATE INDEX flow_runs_state_recent ON flow_runs(state_type, created_at DESC, id DESC);
CREATE INDEX flow_runs_deployment_recent ON flow_runs(deployment_id, created_at DESC, id DESC)
    WHERE deployment_id IS NOT NULL;
