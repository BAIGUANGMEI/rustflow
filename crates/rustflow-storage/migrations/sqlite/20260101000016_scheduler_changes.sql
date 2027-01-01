-- The revision row serializes deployment edits in commit order. The change
-- index keeps only the latest revision for each live deployment.
CREATE TABLE scheduler_clock (id INTEGER PRIMARY KEY CHECK (id = 1), revision BIGINT NOT NULL);
INSERT INTO scheduler_clock VALUES (1, 0);
CREATE TABLE scheduler_changes (
    deployment_id TEXT PRIMARY KEY NOT NULL REFERENCES deployments(id) ON DELETE CASCADE,
    revision BIGINT NOT NULL
);
CREATE INDEX scheduler_changes_revision ON scheduler_changes(revision);
CREATE INDEX scheduler_due_deployments ON flow_runs(scheduled_start_time, deployment_id)
    WHERE state_type = 'scheduled' AND deployment_id IS NOT NULL;
CREATE TRIGGER record_schedule_insert AFTER INSERT ON deployments
BEGIN
    UPDATE scheduler_clock SET revision = revision + 1 WHERE id = 1;
    INSERT INTO scheduler_changes(deployment_id, revision)
    VALUES (NEW.id, (SELECT revision FROM scheduler_clock WHERE id = 1))
    ON CONFLICT(deployment_id) DO UPDATE SET revision = excluded.revision;
END;
CREATE TRIGGER record_schedule_update AFTER UPDATE ON deployments
BEGIN
    UPDATE scheduler_clock SET revision = revision + 1 WHERE id = 1;
    INSERT INTO scheduler_changes(deployment_id, revision)
    VALUES (NEW.id, (SELECT revision FROM scheduler_clock WHERE id = 1))
    ON CONFLICT(deployment_id) DO UPDATE SET revision = excluded.revision;
END;
