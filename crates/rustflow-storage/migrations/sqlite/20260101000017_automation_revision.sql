-- Only definition edits invalidate the rule index. Event and bucket writes
-- never touch this counter. Rollback also rolls back the revision.
CREATE TABLE automation_clock (id INTEGER PRIMARY KEY CHECK (id = 1), revision BIGINT NOT NULL);
INSERT INTO automation_clock VALUES (1, 0);
CREATE TRIGGER automation_revision_insert AFTER INSERT ON automations
BEGIN
    UPDATE automation_clock SET revision = revision + 1 WHERE id = 1;
END;
CREATE TRIGGER automation_revision_update AFTER UPDATE ON automations
BEGIN
    UPDATE automation_clock SET revision = revision + 1 WHERE id = 1;
END;
CREATE TRIGGER automation_revision_delete AFTER DELETE ON automations
BEGIN
    UPDATE automation_clock SET revision = revision + 1 WHERE id = 1;
END;
