# Event delivery and incident review

## Upgrading to 0.4.0

Stop old writers and background services together, back up the database and
let one upgraded server migrate it before starting the others. Avoid mixing
broker-driven and inbox-driven automation engines. Old events are deliberately
excluded. Review earlier incidents separately.

Webhooks return 202 once the event, broker outbox and automation inbox commit.
Send one nonblank `Idempotency-Key` (up to 256 ASCII bytes) per business request.
Retries with the same slug, key and equivalent JSON return the original event.
Changed JSON returns 409. Use an opaque key without secrets. Without a key each
request creates a new event. Store the response ID. A failed storage check or
an observed backlog of 100,000 pending jobs in any queue returns 503 for new
webhooks. The threshold is an admission check, so concurrent requests can
slightly exceed it. The readiness probe follows this check. A broker outage
alone degrades health but permits durable intake while capacity remains.

Every server drains publication jobs with expiring claims and backoff. A
background or all-role server must be running to process the automation inbox.
The database drives rule evaluation even during Redis downtime or stream
trimming. SSE and gRPC subscriptions are live feeds and can see duplicates or
out-of-order events. Correlate by event ID. Use the same distributed broker
configuration on every replica. The in-memory broker is local to one process.
Standalone Rust users of EventIngestor must run its dispatcher. The server
starts it automatically. Automation actions in 0.4.0 still execute in memory.

## Earlier incidents

Use the event ID returned by a webhook or recorded in a publication warning.
For incidents before reliable dispatch, restrict the search to the affected IDs,
an automation that was enabled at the time and a verified incident window.
The following read-only query works with both SQLite and PostgreSQL. Replace
the two sample UUIDs with the incident's automation and event IDs.

```sql
SELECT e.id, e.name, e.received_at, d.seen_at
FROM events e
LEFT JOIN automation_event_dedup d
  ON d.event_id = CAST(e.id AS TEXT)
 AND d.automation_id = '00000000-0000-0000-0000-000000000001'
WHERE e.id IN ('00000000-0000-0000-0000-000000000002')
ORDER BY e.received_at, e.id;
```

A missing receipt is a candidate for review. It can also mean no match, a
disabled rule or expired deduplication data (normally seven days). A receipt
proves rule evaluation only. Compare the actual deployment runs, threshold,
parameters and external business records before compensating. Record the
operator, incident, original event ID and outcome. Never resubmit all stored
events against today's rules.

In 0.3.6, a 202 can still mean storage succeeded but publication failed.
Alert on increases in `rustflow_event_publish_failures_total`. After a failure,
`/healthz` reports degraded and `/readyz` returns 503 for 30 seconds on that
process. This cooldown allows new requests to probe recovery. Use `/livez`
for process liveness. The diagnostic endpoints do not expose payloads.

## Durable actions since 0.4.1

Upgrade all servers together. The winning rule transaction stores the action
list and context. A retry uses the original snapshot even after rule edits.
Keep the database and backups protected because snapshots can contain webhook
headers. Deployments are resolved at execution. Each action waits for its
predecessor. Unrelated rules can proceed concurrently. Unfinished leases can be
reclaimed after 60 seconds. The `rf:action:` run key prefix is reserved.

Deployment creation reuses its stored action identity across attempts. Every
outbound automation webhook carries that identity in `Idempotency-Key`,
overriding custom values for this header. The receiver must deduplicate the
key with its own side effects. Timeouts can occur after a receiver commits.
Log alerts can repeat. A unique flow run by itself does not make arbitrary
business effects inside the run idempotent.

## Dead letters and replay since 0.4.2

Open **Events → Delivery** as a global admin. With authentication disabled
the server runs in local anonymous admin mode. Enable authentication before
exposing the server. Workspace-scoped keys cannot review or requeue jobs.
The three separate queues are broker publication, automatic rule evaluation
and individual actions. Publication failures are quarantined after 64 attempts,
evaluation failures after 12 and action failures after 8. Invalid action
input or an unreadable snapshot goes straight to dead letters. Later actions
in that firing wait for the previous one to finish. Other firings continue.

Use the event or job ID to verify the business result, especially for a
timed-out external webhook. Resolve the cause first. A replay executes the
saved action again using the same key. Replaying a publication only repeats
broker fanout. Evaluation retries use current rules and existing dedup records.
Rule changes can affect the result. Do not put credentials into a replay reason.

- GET /api/v1/deliveries?after=0&limit=25 returns queue depths and summaries.
  Advance after to the final seq on each page. Payloads and headers are omitted.
- POST /api/v1/deliveries/replay accepts kind, job_id, replays and a nonempty
  reason up to 512 bytes. Copy the first three fields from the selected entry.
  A 202 means queued. A stale generation or a job no longer dead returns 409.
  The server records the actor, reason, job ID, generation and attempts in
  delivery_replays in the same database transaction.

Monitor rustflow_delivery_pending, rustflow_delivery_oldest_age_seconds and
rustflow_dead_letters by queue. Health degrades after 60 seconds of outstanding
work, while any dead letters remain, or for 30 seconds after a publish failure.

## Release verification since 0.4.3

A server can start while the configured remote broker is unreachable. It
reports degraded health and retries the original broker. An invalid Redis URL
or unavailable build feature remains a configuration error. Start a background
instance as well if using API-only roles.

Run the same drill as CI with Docker, Python 3.11+ and local copies of
postgres:17-alpine, redis:7-alpine and nats:2-alpine.

    cargo build --locked -p rustflow-cli --features rustflow-messaging/nats
    python scripts/test_delivery_recovery.py target/debug/rustflow

Use target/debug/rustflow.exe on Windows. The harness creates private containers,
binds ephemeral loopback ports, starts its own servers and removes them on exit.
It simulates a Redis write refusal, database rollback, live-stream trimming,
a cold start during broker downtime, lost acknowledgements, process termination,
a database restart, concurrent retries on two replicas and a JetStream pause.
The lost-ack case waits for the original 60-second leases to expire.
The assertions compare ten distinct accepted business keys against their own
deployment run keys. They check creation, queue recovery and broker delivery.
Worker execution, downstream business effects, failover to another database
host, throughput and long-duration availability need separate qualification.
