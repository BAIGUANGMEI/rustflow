# Event delivery and incident review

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
