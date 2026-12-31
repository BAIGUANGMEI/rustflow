CREATE TABLE IF NOT EXISTS automation_event_dedup (
    automation_id UUID NOT NULL REFERENCES automations(id) ON DELETE CASCADE,
    event_id TEXT NOT NULL,
    seen_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (automation_id, event_id)
);
CREATE INDEX IF NOT EXISTS idx_automation_event_dedup_seen_at ON automation_event_dedup (seen_at);
