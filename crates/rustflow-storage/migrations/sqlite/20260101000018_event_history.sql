-- Follow the stable order of list_events, including equal timestamps.
CREATE INDEX events_recent ON events(occurred_at DESC,id DESC);
-- Resource IDs are unbounded text. PostgreSQL only needs equality lookup.
CREATE INDEX events_resource_lookup ON events (resource_id,occurred_at DESC,id DESC);
