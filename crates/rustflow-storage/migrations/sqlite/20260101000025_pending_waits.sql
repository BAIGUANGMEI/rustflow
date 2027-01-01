-- Cover pending wait counts and age without reading resolved payloads.
CREATE INDEX execution_waits_pending ON execution_waits (kind, deadline_ms, created_ms)
    WHERE outcome_json IS NULL;
