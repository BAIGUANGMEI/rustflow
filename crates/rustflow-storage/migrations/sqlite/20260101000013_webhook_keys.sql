CREATE TABLE webhook_keys (
    slug TEXT NOT NULL,
    request_key TEXT NOT NULL,
    event_id TEXT NOT NULL REFERENCES events(id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
    PRIMARY KEY (slug, request_key)
);
