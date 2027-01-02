-- Global physical identity, including when several agents report the same board.
-- No cascading delete or TTL: an active job can outlive its worker registration.
CREATE TABLE gpu_leases (
    device_uuid TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    worker_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    claim_version BIGINT NOT NULL,
    reserved_at_us BIGINT NOT NULL,
    active BOOLEAN NOT NULL DEFAULT FALSE
);
CREATE INDEX gpu_leases_run ON gpu_leases(run_id);
CREATE INDEX gpu_leases_worker ON gpu_leases(worker_id);

CREATE FUNCTION release_unused_gpu() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM gpu_leases WHERE run_id=OLD.id::text AND claim_version=OLD.version AND NOT active;
    RETURN NEW;
END;
$$;
CREATE TRIGGER release_unused_gpu AFTER UPDATE OF version ON flow_runs
FOR EACH ROW WHEN (OLD.state_type='pending' AND OLD.version <> NEW.version)
EXECUTE FUNCTION release_unused_gpu();
