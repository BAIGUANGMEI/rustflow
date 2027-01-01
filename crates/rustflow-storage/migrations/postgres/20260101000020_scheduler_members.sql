-- Ephemeral coordinator membership. Run keys still arbitrate overlapping ticks.
CREATE TABLE scheduler_members (
    id UUID PRIMARY KEY,
    expires_at TIMESTAMPTZ NOT NULL
);
