-- Only definition edits invalidate the rule index. Event and bucket writes
-- never touch this counter. Rollback also rolls back the revision.
CREATE TABLE automation_clock (id INTEGER PRIMARY KEY CHECK (id = 1), revision BIGINT NOT NULL);
INSERT INTO automation_clock VALUES (1, 0);
CREATE FUNCTION rustflow_bump_rule_revision() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE automation_clock SET revision = revision + 1 WHERE id = 1;
    RETURN NULL;
END;
$$;
CREATE TRIGGER bump_rule_revision AFTER INSERT OR UPDATE OR DELETE OR TRUNCATE ON automations
    FOR EACH STATEMENT EXECUTE FUNCTION rustflow_bump_rule_revision();
