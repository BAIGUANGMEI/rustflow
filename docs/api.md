# rustflow API Reference

`rustflow-server` serves **HTTP/1.1 + HTTP/2 JSON REST, SSE, Prometheus metrics, webhooks, the embedded Web UI, and gRPC (`h2c`)** on a **single TCP port** (default: `http://127.0.0.1:4200`).

- **Interactive API Explorer**: `GET http://127.0.0.1:4200/docs` (zero-CDN UI backed by live `/openapi.json`)
- **OpenAPI 3.1.0 Spec**: `GET http://127.0.0.1:4200/openapi.json`
- **Operations Workbench**: `GET http://127.0.0.1:4200/`
- **Prometheus Metrics**: `GET http://127.0.0.1:4200/metrics`
- **Protobuf / gRPC Contracts**: [`proto/rustflow/v1/`](../proto/rustflow/v1/)

---

## 1. Error Format & HTTP Status Mapping

All JSON error responses use:

```json
{
  "error": "entity flow_run with id ... not found"
}
```

| `RustflowError` Variant | HTTP Status | Meaning |
| --- | --- | --- |
| `InvalidInput`, `Serialization` | `400 Bad Request` | Invalid UUID, enum value, filter, or malformed JSON |
| `NotFound` | `404 Not Found` | Requested entity does not exist |
| `Conflict`, `VersionMismatch`, `InvalidStateTransition` | `409 Conflict` | Optimistic CAS mismatch or invalid lifecycle transition |
| `ConcurrencyLimitExceeded` | `429 Too Many Requests` | Concurrency slot budget exhausted |
| `Config`, `Database`, `Internal` | `500 Internal Server Error` | Server or storage backend failure |
| Storage probe failure on `GET /readyz` | `503 Service Unavailable` | Database health check failed |

---

## 2. HTTP / JSON REST, SSE & Webhook API

Source of truth: [`crates/rustflow-server/src/http.rs`](../crates/rustflow-server/src/http.rs) and [`crates/rustflow-server/src/openapi.rs`](../crates/rustflow-server/src/openapi.rs).

### System & Observability

| Method & Path | Query | Description |
| --- | --- | --- |
| `GET /livez` | — | Process liveness, independent of storage and brokers. |
| `GET /healthz` | — | HTTP 200 for ok or degraded delivery, HTTP 503 when the queue snapshot fails or exceeds two seconds. |
| `GET /readyz` | — | Storage and durable delivery capacity with a two-second budget. HTTP 503 on error, timeout or saturation. |
| `GET /metrics` | — | Prometheus 0.0.4 counters, histograms and gauges. Concurrent storage collectors each have a two-second budget. |
| `GET /openapi.json` | — | OpenAPI 3.1.0 specification document |
| `GET /api/v1/stats` | — | `storage_backend`, `messaging_broker`, and atomic counter snapshot |
| `GET /api/v1/overview` | — | `work_pool_count`, `online_worker_count` and `enabled_automation_count` count the entire database, including paused pools. `work_pools` previews the first five pools ordered by name with per-pool `workers` (all statuses), `online` and `draining` counts. |

### Flows & Flow Runs

| Method & Path | Parameters / Body | Response |
| --- | --- | --- |
| `GET /api/v1/flows` | `?limit=50&offset=0` | `200 { "flows": Flow[] }` |
| `POST /api/v1/flows` | `{ namespace?, name, labels? }` | `200 { "flow": Flow }` (upsert by `(namespace, name)`) |
| `GET /api/v1/flow-runs` | `?flow_id&deployment_id&work_pool_id&work_queue_id&root_flow_run_id&state_type&state_types&phase&limit=50&offset=0` | `200 { "flow_runs": FlowRun[] }` |
| `GET /api/v1/flow-runs/{id}` | Path `id` (UUID) | `200 { "flow_run": FlowRun, "task_runs": TaskRun[], "artifacts": Artifact[] }` |
| `GET /api/v1/flow-runs/{id}/transitions` | Path `id` (UUID) | `200 { "transitions": StateTransition[] }` |
| `GET /api/v1/flow-runs/{id}/logs` | Path `id` (UUID), `?task_run_id&level&q&since&until&limit=200&offset=0` | `200 { "logs": LogEntry[] }` |
| `POST /api/v1/flow-runs/{id}/cancel` | Optional `{ "reason": "..." }` | `200 { "flow_run": FlowRun }` |

**Registering the same flow again.** Since v0.2.3, a request for the same `namespace` and `name` preserves labels and the update timestamp when you omit `labels` or send HTTP `null`. New flows default to `{}`. An object replaces the entire set of labels. Send `{}` to clear them. In the workbench, leave the labels field blank to keep its current value.

gRPC callers may omit `UpsertFlow.labels_json` or send an empty string. Nonempty `labels_json` and `CreateFlowRun.parameters_json` must encode JSON objects. The Rust SDK uses `FlowOptions::with_labels` for explicit replacement. Upgrade all servers before SDKs and workers. Old clients can still send an explicit `{}`.

**Idempotent run creation.** `CreateFlowRun.idempotency_key` is optional. A supplied key must be nonblank and globally unique within the storage backend. Retries must match the original flow, deployment, pool, parent task and root run IDs and parameter values. JSON object order is immaterial. A mismatch returns `FailedPrecondition`. A match returns the original run.

Canonical `StateType` values (from `rustflow_core::StateType`):

`scheduled`, `pending`, `running`, `paused`, `awaiting_retry`, `awaiting_concurrency_slot`, `cancelling`, `completed`, `failed`, `crashed`, `cancelled`.

```bash
# Filter failed runs
curl "http://127.0.0.1:4200/api/v1/flow-runs?state_type=failed&limit=20"

# Cancel a running flow run
curl -X POST "http://127.0.0.1:4200/api/v1/flow-runs/<RUN_ID>/cancel" \
  -H "Content-Type: application/json" \
  -d '{"reason":"operator requested abort"}'
```

### Deployments

| Method & Path | Parameters / Body | Response |
| --- | --- | --- |
| `GET /api/v1/deployments` | `?limit=50&offset=0` | `200 { "deployments": Deployment[] }` |
| `GET /api/v1/deployments/upcoming` | `?limit=20&horizon_hours=168` (`limit` 1–100, `horizon_hours` 1–720) | `200 { "upcoming": UpcomingRun[] }` (active deployments merged & sorted ascending) |
| `POST /api/v1/deployments` | `{ flow_id, work_pool_id?, work_queue_id?, name, schedule?, schedules?, parameters?, parameter_schema?, concurrency_limit?, collision_strategy?, misfire_policy?, catchup_window_secs?, late_run_expiration_secs?, entrypoint?, working_dir?, pull_steps?, paused? }` | `200 { "deployment": Deployment }` (upsert by `(flow_id, name)`) |
| `DELETE /api/v1/deployments/{id}` | Path `id` (UUID) | `200 { "deleted": boolean }` |
| `POST /api/v1/deployments/{id}/run` | Optional `{ parameters?, name? }` (merged & validated against `parameter_schema`; enforces `concurrency_limit` + `collision_strategy`) | `201 { "flow_run": FlowRun }` |
| `POST /api/v1/deployments/{id}/backfill` | `{ start_time, end_time, max_runs?, parameters?, name_prefix? }` (evaluates all `schedules` deduplicated; validates merged parameters) | `201 { "flow_runs": FlowRun[], "count": number }` |
| `POST /api/v1/schedules/preview` | `{ schedules: Schedule[], default_anchor?: string, count?: 5, horizon_hours?: 720 }` (`count` 1–25) | `200 { "occurrences": string[] }` (`400` on invalid cron/rrule) |

#### Deployment pull steps

`pull_steps` is an ordered array. Use `git_clone` with a nonblank `repository`, `set_working_directory` with a nonblank `directory`, `http_archive` with an HTTP(S) `url`, or `s3_pull` with a `bucket` or `s3_bucket_block` name. Block references use the exact document name. The step determines the block type.

HTTP archives and S3 steps accept optional integer `max_bytes` (1–104857600) and `max_files` (1–10000). Omit a field or send `null` for its maximum. File counts include archive directories. S3 prefix downloads share limits across pages. The separate extraction limit is 512 MiB per archive. Older servers discard both fields, so upgrade all servers and runner environments before using them.

```json
[
  {"kind": "http_archive", "url": "https://example.org/jobs.zip", "max_bytes": 8388608, "max_files": 120},
  {"kind": "set_working_directory", "directory": "jobs"}
]
```

### Resume a deployment

`POST /api/v1/flow-runs/{id}/resume` requires an operator and the exact body
`{"execution_id":"batch-42"}`. The ID must match the original execution_id
parameter and have at least one checkpoint. A failed or crashed top-level
deployment gets a new scheduled attempt (HTTP 201). Repeating the request
for that same source returns its existing attempt (HTTP 200). Both responses
contain `flow_run` and `resumed_from`.

The server validates the original parameters against the current schema and
rejects paused deployments, changed routing, and collisions that would cancel
work. It leaves the source run unchanged. See the
[recovery procedure](durable-execution.md#resume-a-deployment) before re-entry.

### Probe behavior

Use `/livez` to restart an unresponsive process and `/readyz` to drain traffic.
Set the caller timeout above two seconds. Since v0.10.2, `/healthz` returns HTTP 503
if delivery storage cannot be read. A disconnected broker or recent publish
failure can still yield HTTP 200 with `status=degraded` while durable buffering
remains available. Inspect dead letters and backlog before restarting a server.

A scrape continues to return HTTP 200 with process metrics during database
outages. Alert on `rustflow_collector_up{collector=~"delivery|waits"} == 0`.
The server omits unavailable gauges to avoid showing a false zero. The operator
wait summary also returns HTTP 503 if its two-second budget expires.

### Durable waits

Operators can call `GET /api/v1/waits/summary` for a database snapshot. Counts for
`timers`, `signals` and `approvals` exclude elapsed deadlines and recorded outcomes.
`oldest_pending_ms` is the age of the earliest pending registration, or zero.
`ready_runs` and `blocked_runs` count paused root runs with resolved waits. Check for
a missing, paused or rerouted deployment if the blocked count is nonzero.

Prometheus exposes these as `rustflow_wait_pending{kind}`,
`rustflow_wait_oldest_pending_seconds` and `rustflow_wait_wake_runs{status}`.
Use max across replicas for shared database gauges. Sum rates across replicas for
the process counters `rustflow_wait_wake_{scheduled,conflicts,failures,scan_errors}_total`.
Conflicts can be normal during concurrent recovery. Investigate sustained failures
or scan errors. No prompt, payload or execution ID is used as a metric label.

For a process that runs the wake loop, check the age of
`rustflow_wait_wake_last_scan_timestamp_seconds`. Every successful scan advances
this Unix timestamp, including an empty page. A value of zero means the process
has yet to complete a scan. API-only replicas keep it at zero. Investigate a
stale timestamp together with scan errors and backlog. Logs show one example
failure per page while the counters include each failed transition.

See [durable waits](durable-waits.md) for registration, signal delivery,
approval, cancellation, pending cursors and deployment suspension. The HTTP
contract is also available in `/openapi.json` under `/api/v1/waits`.

### Durable checkpoints

See the [Python checkpoint guide](durable-execution.md) for cursor handling and recovery.

List metadata with `GET /api/v1/checkpoints/{execution}?limit=50&after=step1`.
Omit `after` for the first page. The `checkpoints` array has step keys, revisions
and update timestamps only. Limit is 1–200. Continue with the last returned
step as an exclusive cursor until a short or empty page. Concurrent changes
are visible between requests.

Use `/api/v1/checkpoints/{execution}/{step}` with an operator or admin credential.
Choose a stable execution ID across retries and a different ID for independent
runs. Both identifiers match `[A-Za-z0-9][A-Za-z0-9._:-]{0,159}`. Keys are
instance-wide. Keep secrets and personal data out of keys and payloads.

- `GET` returns `{"revision":1,"updated_at_ms":1700000000000,"value":null}`
  or HTTP 404 for an absent step. A stored JSON null is a real checkpoint.
- `PUT` with `{"expected_revision":0,"value":{"offset":12}}` creates a record.
  Supply the last observed positive revision to replace the record. Each
  successful write returns HTTP 200 and the new record. A revision conflict
  returns HTTP 409 without changing the stored value. Read after an ambiguous
  network failure before deciding whether to retry.

SQLite and PostgreSQL keep one current JSON value per key (up to 1 MiB after
compact serialization). Use a durable object reference for larger outputs.
Checkpoints outlive individual flow runs and are not automatically expired.
The database transaction covers the checkpoint only. External side effects
still need an idempotency key or reconciliation with their target system.

### Variables & Secrets

| Method & Path | Parameters / Body | Response |
| --- | --- | --- |
| `GET /api/v1/variables` | `?limit=100&offset=0` | `200 { "variables": Variable[] }` (`is_secret=true` values masked as `"********"`) |
| `GET /api/v1/variables/{key}` | Path `key` | `200 { "variable": Variable }` (decrypts secrets when `server.secret_key` is set) |
| `POST /api/v1/variables` | `{ key, value, is_secret?, description? }` | `200 { "variable": Variable }` (secret value masked in response) |
| `DELETE /api/v1/variables/{key}` | Path `key` | `200 { "deleted": true }` |

### Authentication, RBAC, Workspaces & Audit Logs

When any static credential (`server.api_keys`, `server.scoped_keys`, `server.basic_auth`), `server.require_auth = true`, or any database API key record exists (including after the last key is revoked or expires, preventing fail-open), all `/api/v1/*` HTTP endpoints and all gRPC services require authentication via `Authorization: Bearer <key>`, `x-api-key: <key>`, `Authorization: Basic <base64(user:pass)>`, or `?api_key=<key>` (for browser SSE `EventSource`). Without `require_auth`, static credentials, or DB keys, the server stays in open-admin local mode.

Role matrix: `viewer` (read-only), `operator` (read + operational writes), `admin` (full access including API keys, workspaces, and audit logs). Use `X-Rustflow-Workspace: <name>` to scope governance requests (`auth/keys`, `workspaces`, and `audit-logs`). Business data tables (`flows`, `flow_runs`, `deployments`, `variables`, `blocks`, `artifacts`, `automations`) are currently shared per server instance; full per-row multi-tenant isolation is planned for M12. Set `server.strict_workspace_isolation = true` to block cross-tenant workspace bypass on shared operational routes until M12 ships. `/healthz`, `/readyz`, `/metrics`, `/openapi.json`, `/docs`, `/`, and `/assets/*` remain accessible without a token. `POST /webhooks/{slug}` verifies per-slug HMAC-SHA256 (`server.webhook_secrets` via `X-Rustflow-Webhook-Signature: sha256=<hex>`, alias `X-Rustflow-Signature-256`, or `X-Rustflow-Webhook-Token`) when configured; otherwise it requires authentication when auth is enabled unless `server.allow_unauthenticated_webhooks = true`.

| Method & Path | Parameters / Body | Response |
| --- | --- | --- |
| `GET /api/v1/auth/whoami` | — | `200 { "principal": AuthPrincipal }` |
| `GET /api/v1/auth/keys` | Admin only | `200 { "api_keys": ApiKeyRecord[] }` (prefix + metadata only; hashes omitted) |
| `POST /api/v1/auth/keys` | Admin only `{ name, role?, workspace?, expires_at? }` | `201 { "record": ApiKeyRecord, "api_key": string }` (`api_key` returned once) |
| `DELETE /api/v1/auth/keys/{id}` | Admin only | `200 { "revoked": boolean }` |
| `GET /api/v1/workspaces` | — | `200 { "workspaces": Workspace[] }` |
| `POST /api/v1/workspaces` | Admin only `{ name, description? }` | `200 { "workspace": Workspace }` |
| `DELETE /api/v1/workspaces/{name}` | Admin only (`default` cannot be deleted) | `200 { "deleted": boolean }` |
| `GET /api/v1/audit-logs` | Admin only `?actor&workspace&method&since&until&limit=100&offset=0` | `200 { "audit_logs": AuditLogEntry[] }` |

### Global Logs & Live Log Stream

| Method & Path | Parameters / Body | Response |
| --- | --- | --- |
| `GET /api/v1/logs` | `?flow_run_id&task_run_id&level&q&since&until&limit=200&offset=0` | `200 { "logs": LogEntry[] }` |
| `POST /api/v1/logs` | Single log item or `{ "logs": LogItem[] }` | `201 { "accepted": number }` |
| `GET /api/v1/logs/stream` | `?flow_run_id&task_run_id&level&q&since&until&report_gaps=false` | `200 text/event-stream` (`LogEntry` JSON events) |

- `WARN` and `WARNING` match either spelling. The text filter `q` searches the message or logger name as a literal substring, ignoring ASCII case. Both RFC 3339 time bounds are inclusive at microsecond precision.
- History is oldest first within a flow run and newest first across runs, with the log UUID breaking timestamp ties. Page with `offset` and `limit` (up to 1,000). REST ingestion generates new IDs on every request, including retries.
- The SSE stream only includes new writes on the connected server. It has no replay cursor. With `report_gaps=true`, a slow consumer receives `event: gap` with `data: {}` if the shared buffer overruns. This can include unrelated records. Refresh history on a gap or reconnect and merge by ID. The default stream sends only log records.

### Artifacts

| Method & Path | Parameters / Body | Response |
| --- | --- | --- |
| `GET /api/v1/artifacts` | `?flow_run_id&task_run_id&key&kind&limit=100&offset=0` | `200 { "artifacts": Artifact[] }` |
| `POST /api/v1/artifacts` | `{ key?, kind, flow_run_id?, task_run_id?, description?, data }` (`kind`: `markdown` \| `table` \| `link` \| `progress` \| `json`) | `201 { "artifact": Artifact }` |
| `GET /api/v1/artifacts/{id}` | Path `id` (UUID) | `200 { "artifact": Artifact }` |
| `DELETE /api/v1/artifacts/{id}` | Path `id` (UUID) | `200 { "deleted": boolean }` |

### Typed Blocks & Encrypted Connectors

Built-in types: `secret-credential`, `postgres-connector`, `aws-credentials`, `slack-webhook`, `s3-bucket`, `http-webhook`. Secret fields are validated against JSON Schema, encrypted at rest with AES-256-GCM when `server.secret_key` is set, masked in list/upsert responses, and decrypted on `GET /api/v1/blocks/{type_slug}/{name}`.

| Method & Path | Parameters / Body | Response |
| --- | --- | --- |
| `GET /api/v1/block-types` | — | `200 { "block_types": BlockType[] }` |
| `POST /api/v1/block-types` | `{ slug, display_name, description?, schema, secret_fields? }` | `200 { "block_type": BlockType }` |
| `GET /api/v1/blocks` | `?block_type_slug&limit=100&offset=0` | `200 { "blocks": BlockDocument[] }` (`secret_fields` masked) |
| `POST /api/v1/blocks` | `{ block_type_slug, name, data, description? }` | `200 { "block": BlockDocument }` (`secret_fields` masked) |
| `GET /api/v1/blocks/{type_slug}/{name}` | Path `type_slug`, `name` | `200 { "block": BlockDocument }` (decrypted secrets) |
| `DELETE /api/v1/blocks/{type_slug}/{name}` | Path `type_slug`, `name` | `200 { "deleted": boolean }` |

Supported `schedule` variants (`Schedule` tagged enum):
- `{"kind": "cron", "expression": "0 2 * * *", "timezone": "UTC"}`
- `{"kind": "interval", "seconds": 3600, "anchor_time": null}`
- `{"kind": "rrule", "rrule": "FREQ=DAILY;BYHOUR=9", "timezone": "UTC"}`

The API accepts the historical `r_rule` spelling as input and returns `rrule`. Both databases retain the original encoding for compatibility with earlier servers. Upgrade every API server before using `rrule` clients in a rolling deployment.

When editing an existing deployment, pass its `created_at` as `default_anchor` (RFC 3339) to `POST /api/v1/schedules/preview`. An explicit interval `anchor_time` or RRULE `DTSTART` takes precedence. Omit the anchor for a new deployment to preview relative to the current time.

```json
{
  "default_anchor": "2020-01-01T00:05:07Z",
  "schedules": [
    {"kind": "rrule", "rrule": "FREQ=MINUTELY;INTERVAL=15", "timezone": "Asia/Shanghai"}
  ],
  "count": 3
}
```

This rule fires at minutes 05, 20, 35 and 50, at seven seconds past the minute. The preview accepts up to 32 rules, a count of 1–25 and a horizon of 1–8,760 hours (default 720). An empty result means no occurrences in that window. `GET /api/v1/deployments/upcoming` considers all active scheduled deployments before applying `limit`. Matching times are merged within a deployment. Different deployments can share a time.

```bash
curl -X POST "http://127.0.0.1:4200/api/v1/deployments/<DEPLOYMENT_ID>/run" \
  -H "Content-Type: application/json" \
  -d '{"name":"manual-backfill","parameters":{"partition":"2026-12-30"}}'
```

### Work Pools, Work Queues & Workers

Use `name` for an exact pool or queue lookup. GET still returns an array. Queue names are trimmed. POST creates or updates by name by default. Deployment clients can send `if_not_exists: true` to create only missing records. Existing or concurrently created records are returned with their pause state, template, priority and concurrency settings intact. Upgrade all servers first because older servers ignore this flag.

| Method & Path | Parameters / Body | Response |
| --- | --- | --- |
| `GET /api/v1/work-pools` | `?name&summary=false&limit=50&offset=0` | `200 { "work_pools": WorkPool[] }` Full pools by default. `summary=true` returns only `id`, `name`, `pool_type` and `paused` with the same name and pagination filters. |
| `POST /api/v1/work-pools` | `{ name, pool_type, base_job_template?, paused?, if_not_exists? }` | `200 { "work_pool": WorkPool }` (upsert by `name`) |
| `GET /api/v1/work-pools/{id}/workers` | Path `id` (UUID) | `200 { "workers": Worker[] }` |
| `GET /api/v1/work-pools/{id}/queues` | Path `id` (UUID), `?name` | `200 { "work_queues": WorkQueue[] }` (ordered by `priority ASC, name ASC`) |
| `POST /api/v1/work-pools/{id}/queues` | `{ name, priority?, concurrency_limit?, paused?, description?, if_not_exists? }` | `200 { "work_queue": WorkQueue }` (upsert by `(work_pool_id, name)`) |
| `GET /api/v1/work-queues/{id}` | Path `id` (UUID) | `200 { "work_queue": WorkQueue }` |
| `DELETE /api/v1/work-queues/{id}` | Path `id` (UUID) | `200 { "deleted": boolean }` |

```bash
curl -X POST "http://127.0.0.1:4200/api/v1/work-pools" \
  -H "Content-Type: application/json" \
  -d '{"name":"docker-batch","pool_type":"docker","base_job_template":{"image":"python:3.12-slim","command":["python","-m","pipeline"]},"paused":false}'
```

### Concurrency Limits

| Method & Path | Parameters / Body | Response |
| --- | --- | --- |
| `GET /api/v1/concurrency-limits` | `?limit=100&offset=0` | `200 { "limits": ConcurrencyLimit[] }` |
| `POST /api/v1/concurrency-limits` | `{ tag, max_slots, slot_decay_per_second?, active? }` | `200 { "limit": ConcurrencyLimit }` (upsert by `tag`) |

```bash
curl -X POST "http://127.0.0.1:4200/api/v1/concurrency-limits" \
  -H "Content-Type: application/json" \
  -d '{"tag":"gpu-pool","max_slots":4,"slot_decay_per_second":0.0,"active":true}'
```

### Events, SSE & Webhooks

| Method & Path | Parameters / Body | Response |
| --- | --- | --- |
| `GET /api/v1/events` | `?name_prefix&resource_kind&resource_id&limit=100&offset=0` | `200 { "events": Event[] }` |
| `GET /api/v1/events/stream` | `?name_prefix&resource_kind` | `200 text/event-stream` (default `message` events containing `Event` JSON) |
| `POST /webhooks/{slug}` | Arbitrary JSON object | `202 { "event": Event }` (`name = "rustflow.webhook.{slug}"`) |

```bash
# Subscribe to real-time webhook events
curl -N "http://127.0.0.1:4200/api/v1/events/stream?name_prefix=rustflow.webhook"

# Send an inbound webhook event
curl -X POST "http://127.0.0.1:4200/webhooks/deploy-trigger" \
  -H "Content-Type: application/json" \
  -d '{"batch":1}'
```

### Automations

| Method & Path | Parameters / Body | Response |
| --- | --- | --- |
| `GET /api/v1/automations` | `?limit=50&offset=0` | `200 { "automations": Automation[] }` |
| `POST /api/v1/automations` | `{ name, enabled?, trigger, actions }` | `200 { "automation": Automation }` (upsert by `name`) |
| `DELETE /api/v1/automations/{id}` | Path `id` (UUID) | `200 { "deleted": boolean }` |

> **Field name note**: `POST /api/v1/automations` expects `trigger` and `actions`, while `GET /api/v1/automations` returns persisted records with `trigger_spec` and `actions_spec`.

```bash
# Reactive rule: trigger log alert after 2 matching webhooks within 60s
curl -X POST "http://127.0.0.1:4200/api/v1/automations" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "webhook-alert",
    "enabled": true,
    "trigger": {
      "kind": "reactive",
      "event_name_prefix": "rustflow.webhook.deploy-trigger",
      "threshold": 2,
      "within_ms": 60000
    },
    "actions": [
      { "kind": "log_alert", "level": "info", "message": "threshold reached" }
    ]
  }'
```

Supported `actions` kinds: `trigger_deployment`, `cancel_flow_run`, `webhook` (`http://` or `https://`), `log_alert`.

---

## 3. gRPC API (`rustflow.v1`, Single-Port `h2c`)

All SDK and Worker hot paths use Tonic gRPC on the same port (`http://127.0.0.1:4200`). Shared types live in [`common.proto`](../proto/rustflow/v1/common.proto).

### `OrchestrationService` ([`orchestration.proto`](../proto/rustflow/v1/orchestration.proto))

| RPC | Kind | Purpose |
| --- | --- | --- |
| `UpsertFlow` | Unary | Register/update flow metadata by `(namespace, name)` |
| `CreateFlowRun` | Unary | Create a flow run (idempotent with `idempotency_key`) |
| `GetFlowRun` | Unary | Fetch a flow run by ID |
| `ListFlowRuns` | Unary | Query flow runs by flow, pool, root run, state types, time, pagination |
| `CreateTaskRun` | Unary | Create a task run attached to a flow run |
| `ProposeFlowRunState` | Unary | Evaluate `RulePipeline` and atomically CAS flow run state (`expected_version`) |
| `ProposeTaskRunState` | Unary | Evaluate `RulePipeline` and atomically CAS task run state (`expected_version`) |
| `AcquireConcurrencyLease` | Unary | Acquire TTL-bound concurrency slot lease |
| `RenewConcurrencyLease` | Unary | Extend expiry of an active lease |
| `ReleaseConcurrencyLease` | Unary | Release lease idempotently |
| `StreamLogs` | Client stream | Batch-ingest structured logs |
| `SubscribeSignals` | Server stream | Receive live cancellation control signals |

### `WorkerService` ([`worker.proto`](../proto/rustflow/v1/worker.proto))

| RPC | Kind | Purpose |
| --- | --- | --- |
| `RegisterWorker` | Unary | Register/refresh worker in a work pool |
| `Heartbeat` | Unary | Update worker status and heartbeat timestamp |
| `StreamWork` | Server stream | Push-based work assignment stream |
| `PollWork` | Unary | Pull-based fallback work claim |
| `PollDeploymentWork` | Unary | Claim only the specified deployment with a registered worker, current session, positive batch limit and worker capacity |
| `ReportInfraEvent` | Unary | Report worker/infrastructure lifecycle events |

`ReportInfraEventRequest.expected_version` is optional. A mismatch returns `FailedPrecondition`. A versioned `process_started` requires both `worker_id` and `session_id`. The run must be pending at the assigned version and belong to the registered online or draining session in its pool. An acknowledgement records the worker's intent to launch. It does not move the run to `Running` or guarantee that the driver has started.

To report a pre-launch template error, send `process_failed` with the assignment version. If the pending run moved directly to `Cancelling`, use that new version for `process_cancelled`. These updates use optimistic concurrency control. Clients that omit the field keep the legacy ownership checks. In Rust, set `expected_version: None` in existing request literals to preserve that behavior. Upgrade servers before workers because older servers ignore the new field.

### `EventService` ([`events.proto`](../proto/rustflow/v1/events.proto))

| RPC | Kind | Purpose |
| --- | --- | --- |
| `IngestEvents` | Unary | Persist-before-fanout batch ingestion of domain events |
| `SubscribeEvents` | Server stream | Real-time filtered event subscription |

### Example with `grpcurl`

Since gRPC reflection is not enabled by default, pass the `.proto` path explicitly:

```bash
grpcurl -plaintext \
  -import-path proto \
  -proto rustflow/v1/orchestration.proto \
  -d '{"namespace":"analytics","name":"demo-flow"}' \
  127.0.0.1:4200 rustflow.v1.OrchestrationService/UpsertFlow
```

For Python integration using the native PyO3 SDK, see [`crates/rustflow-sdk-python/`](../crates/rustflow-sdk-python/).

### Reliable webhook intake

See [Event delivery and incident review](event-recovery.md) for the 0.4.0
acceptance contract, optional Idempotency-Key header, and recovery procedures.

Global admins can inspect GET /api/v1/deliveries and use POST
/api/v1/deliveries/replay. See [the recovery procedure](event-recovery.md)
before retrying an action with external effects.
