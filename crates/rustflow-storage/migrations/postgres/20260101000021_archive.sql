-- Preserve log IDs as replay fences when exported payloads are pruned.
ALTER TABLE logs ADD COLUMN archived BOOLEAN NOT NULL DEFAULT FALSE;
CREATE INDEX logs_archive_candidates ON logs(timestamp, id)
    WHERE archived = FALSE AND flow_run_id IS NOT NULL;
CREATE INDEX flow_runs_finished ON flow_runs(end_time, id)
    WHERE end_time IS NOT NULL AND state_type IN ('completed','failed','cancelled','crashed');
