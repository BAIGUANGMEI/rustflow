ALTER TABLE delivery_jobs ADD COLUMN replays BIGINT NOT NULL DEFAULT 0;
CREATE INDEX delivery_dead ON delivery_jobs(seq) WHERE dead=1;
CREATE TABLE delivery_replays (
    kind TEXT NOT NULL,
    job_id TEXT NOT NULL,
    generation BIGINT NOT NULL,
    attempts BIGINT NOT NULL,
    actor TEXT NOT NULL,
    reason TEXT NOT NULL,
    replayed_ms BIGINT NOT NULL,
    PRIMARY KEY(kind,job_id,generation)
);
