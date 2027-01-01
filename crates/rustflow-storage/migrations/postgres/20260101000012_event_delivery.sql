-- The event body stays in events. Action jobs keep their own immutable snapshot.
CREATE TABLE delivery_jobs (
    seq BIGSERIAL PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('publish','evaluate','action')),
    job_id TEXT NOT NULL,
    body TEXT,
    created_ms BIGINT NOT NULL,
    ready_ms BIGINT NOT NULL,
    lease TEXT,
    attempts BIGINT NOT NULL DEFAULT 0,
    dead INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    UNIQUE (kind, job_id)
);
CREATE INDEX delivery_due ON delivery_jobs (kind, ready_ms, seq) WHERE dead = 0;
CREATE INDEX delivery_age ON delivery_jobs (kind, created_ms);
