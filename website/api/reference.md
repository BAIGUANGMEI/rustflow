# API Reference

`rustflow-server` serves **HTTP/1.1 + HTTP/2 JSON REST, SSE, Prometheus metrics, webhooks, the embedded Web UI, and gRPC (`h2c`)** on a **single TCP port** (default: `http://127.0.0.1:4200`).

- Live interactive explorer when running locally: `GET http://127.0.0.1:4200/docs`
- OpenAPI 3.1.0 spec: `GET http://127.0.0.1:4200/openapi.json`
- In-browser virtual explorer: [Interactive Demo → REST API Explorer](/demo)

## Authentication, RBAC & Error Format

When any static credential (`server.api_keys`, `server.scoped_keys`, `server.basic_auth`), `server.require_auth = true`, or any database API key record exists (including after the last key is revoked or expires, preventing fail-open), all `/api/v1/*` routes and gRPC services require authentication via `Authorization: Bearer <key>`, `x-api-key: <key>`, `Authorization: Basic <base64(user:pass)>`, or `?api_key=<key>` (for browser SSE). Without `require_auth`, static credentials, or DB keys, the server stays in open-admin local mode.

Role matrix: `viewer` (read-only), `operator` (read + operational writes), `admin` (full access including API keys, workspaces, and audit logs). Use `X-Rustflow-Workspace: <name>` to scope governance endpoints (`auth/keys`, `workspaces`, `audit-logs`); operational data tables remain shared per server instance until M12 row-level isolation. Set `server.strict_workspace_isolation = true` to reject cross-tenant bypass on shared operational routes. `/healthz`, `/readyz`, `/metrics`, `/openapi.json`, `/docs`, `/`, and `/assets/*` remain accessible without a token. `POST /webhooks/{slug}` verifies per-slug HMAC-SHA256 (`server.webhook_secrets`) when configured, and otherwise requires authentication when auth is enabled unless `server.allow_unauthenticated_webhooks = true`.

Errors return `{ "error": "..." }` with standard HTTP mapping:

| `RustflowError` | HTTP Status |
| --- | --- |
| `InvalidInput`, `Serialization` | `400 Bad Request` |
| `NotFound` | `404 Not Found` |
| `Conflict`, `VersionMismatch`, `InvalidStateTransition` | `409 Conflict` |
| `ConcurrencyLimitExceeded` | `429 Too Many Requests` |
| `Config`, `Database`, `Internal` | `500 Internal Server Error` |
| Readiness probe failure (`/readyz`) | `503 Service Unavailable` |

## REST, SSE & Webhook Endpoints

### System & Observability

| Method & Path | Description |
| --- | --- |
| `GET /healthz` | Liveness probe (`{"status":"ok"}`) |
| `GET /readyz` | Readiness probe verifying DB connectivity (`200` / `503`) |
| `GET /metrics` | Prometheus text counters (`0.0.4`) |
| `GET /openapi.json` | OpenAPI 3.1.0 document |
| `GET /api/v1/stats` | `storage_backend`, `messaging_broker`, and atomic counter snapshot |
| `GET /api/v1/overview` | `work_pool_count`, `online_worker_count` and `enabled_automation_count` count the entire database, including paused pools. `work_pools` previews the first five pools ordered by name with per-pool `workers` (all statuses), `online` and `draining` counts. |

### Flows & Flow Runs

| Method & Path | Parameters / Body | Response |
| --- | --- | --- |
| `GET /api/v1/flows` | `?limit=50&offset=0` | `200 { "flows": Flow[] }` |
| `POST /api/v1/flows` | `{ namespace?, name, labels? }` | `200 { "flow": Flow }` |
| `GET /api/v1/flow-runs` | `?flow_id&deployment_id&work_pool_id&work_queue_id&root_flow_run_id&state_type&state_types&phase&limit=50&offset=0` | `200 { "flow_runs": FlowRun[] }` |
| `GET /api/v1/flow-runs/{id}` | Path `id` (UUID) | `200 { "flow_run": FlowRun, "task_runs": TaskRun[], "artifacts": Artifact[] }` |
| `GET /api/v1/flow-runs/{id}/transitions` | Path `id` (UUID) | `200 { "transitions": StateTransition[] }` |
| `GET /api/v1/flow-runs/{id}/logs` | Path `id` (UUID), `?task_run_id&level&q&since&until&limit=200&offset=0` | `200 { "logs": LogEntry[] }` |
| `POST /api/v1/flow-runs/{id}/cancel` | Optional `{ "reason": "..." }` | `200 { "flow_run": FlowRun }` |

**Registering the same flow again.** Since v0.2.3, a request for the same `namespace` and `name` preserves labels and the update timestamp when you omit `labels` or send HTTP `null`. New flows default to `{}`. An object replaces the entire set of labels. Send `{}` to clear them. In the workbench, leave the labels field blank to keep its current value.

gRPC callers may omit `UpsertFlow.labels_json` or send an empty string. Nonempty `labels_json` and `CreateFlowRun.parameters_json` must encode JSON objects. The Rust SDK uses `FlowOptions::with_labels` for explicit replacement. Upgrade all servers before SDKs and workers. Old clients can still send an explicit `{}`.

**Idempotent run creation.** `CreateFlowRun.idempotency_key` is optional. A supplied key must be nonblank and globally unique within the storage backend. Retries must match the original flow, deployment, pool, parent task and root run IDs and parameter values. JSON object order is immaterial. A mismatch returns `FailedPrecondition`. A match returns the original run.

Canonical `StateType` values: `scheduled`, `pending`, `running`, `paused`, `awaiting_retry`, `awaiting_concurrency_slot`, `cancelling`, `completed`, `failed`, `crashed`, `cancelled`.

### Deployments

| Method & Path | Body | Response |
| --- | --- | --- |
| `GET /api/v1/deployments` | `?limit=50&offset=0` | `200 { "deployments": Deployment[] }` |
| `GET /api/v1/deployments/upcoming` | `?limit=20&horizon_hours=168` (`limit` 1–100, `horizon_hours` 1–720) | `200 { "upcoming": UpcomingRun[] }` |
| `POST /api/v1/deployments` | `{ flow_id, work_pool_id?, work_queue_id?, name, schedule?, schedules?, parameters?, parameter_schema?, concurrency_limit?, collision_strategy?, misfire_policy?, catchup_window_secs?, late_run_expiration_secs?, entrypoint?, working_dir?, pull_steps?, paused? }` | `200 { "deployment": Deployment }` |
| `DELETE /api/v1/deployments/{id}` | Path `id` (UUID) | `200 { "deleted": boolean }` |
| `POST /api/v1/deployments/{id}/run` | Optional `{ parameters?, name? }` (merged & schema-validated) | `201 { "flow_run": FlowRun }` |
| `POST /api/v1/deployments/{id}/backfill` | `{ start_time, end_time, max_runs?, parameters?, name_prefix? }` | `201 { "flow_runs": FlowRun[], "count": number }` |
| `POST /api/v1/schedules/preview` | `{ schedules: Schedule[], default_anchor?: string, count?: 5, horizon_hours?: 720 }` | `200 { "occurrences": string[] }` (`400` on invalid cron/rrule) |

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

#### Deployment pull steps

`pull_steps` is an ordered array. Use `git_clone` with a nonblank `repository`, `set_working_directory` with a nonblank `directory`, `http_archive` with an HTTP(S) `url`, or `s3_pull` with a `bucket` or `s3_bucket_block` name. Block references use the exact document name. The step determines the block type.

HTTP archives and S3 steps accept optional integer `max_bytes` (1–104857600) and `max_files` (1–10000). Omit a field or send `null` for its maximum. File counts include archive directories. S3 prefix downloads share limits across pages. The separate extraction limit is 512 MiB per archive. Older servers discard both fields, so upgrade all servers and runner environments before using them.

```json
[
  {"kind": "http_archive", "url": "https://example.org/jobs.zip", "max_bytes": 8388608, "max_files": 120},
  {"kind": "set_working_directory", "directory": "jobs"}
]
```

### Work Pools, Work Queues, Workers & Concurrency

Use `name` for an exact pool or queue lookup. GET still returns an array. Queue names are trimmed. POST creates or updates by name by default. Deployment clients can send `if_not_exists: true` to create only missing records. Existing or concurrently created records are returned with their pause state, template, priority and concurrency settings intact. Upgrade all servers first because older servers ignore this flag.

| Method & Path | Body / Query | Response |
| --- | --- | --- |
| `GET /api/v1/work-pools` | `?name&summary=false&limit=50&offset=0` | `200 { "work_pools": WorkPool[] }` Full pools by default. `summary=true` returns only `id`, `name`, `pool_type` and `paused` with the same name and pagination filters. |
| `POST /api/v1/work-pools` | `{ name, pool_type, base_job_template?, paused?, if_not_exists? }` | `200 { "work_pool": WorkPool }` |
| `GET /api/v1/work-pools/{id}/workers` | Path `id` | `200 { "workers": Worker[] }` |
| `GET /api/v1/work-pools/{id}/queues` | Path `id`, `?name` | `200 { "work_queues": WorkQueue[] }` |
| `POST /api/v1/work-pools/{id}/queues` | `{ name, priority?, concurrency_limit?, paused?, description?, if_not_exists? }` | `200 { "work_queue": WorkQueue }` |
| `GET /api/v1/work-queues/{id}` | Path `id` | `200 { "work_queue": WorkQueue }` |
| `DELETE /api/v1/work-queues/{id}` | Path `id` | `200 { "deleted": boolean }` |
| `GET /api/v1/concurrency-limits` | `?limit=100&offset=0` | `200 { "limits": ConcurrencyLimit[] }` |
| `POST /api/v1/concurrency-limits` | `{ tag, max_slots, slot_decay_per_second?, active? }` | `200 { "limit": ConcurrencyLimit }` |

### Authentication, RBAC, Workspaces & Audit Logs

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

### Global Logs & Live Log Stream (`LogHub`)

| Method & Path | Parameters / Body | Response |
| --- | --- | --- |
| `GET /api/v1/logs` | `?flow_run_id&task_run_id&level&q&since&until&limit=200&offset=0` | `200 { "logs": LogEntry[] }` |
| `POST /api/v1/logs` | Single log item or `{ "logs": LogItem[] }` | `201 { "accepted": number }` |
| `GET /api/v1/logs/stream` | `?flow_run_id&task_run_id&level&q` | `200 text/event-stream` (`LogEntry` JSON events) |

### Artifacts

| Method & Path | Parameters / Body | Response |
| --- | --- | --- |
| `GET /api/v1/artifacts` | `?flow_run_id&task_run_id&key&kind&limit=100&offset=0` | `200 { "artifacts": Artifact[] }` |
| `POST /api/v1/artifacts` | `{ key?, kind, flow_run_id?, task_run_id?, description?, data }` (`markdown` \| `table` \| `link` \| `progress` \| `json`) | `201 { "artifact": Artifact }` |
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

### Variables, Events, Webhooks & Automations

| Method & Path | Body / Query | Response |
| --- | --- | --- |
| `GET /api/v1/variables` | `?limit=100&offset=0` | `200 { "variables": Variable[] }` (secrets masked as `"********"`) |
| `GET /api/v1/variables/{key}` | Path `key` | `200 { "variable": Variable }` (decrypted if `secret_key` set) |
| `POST /api/v1/variables` | `{ key, value, is_secret?, description? }` | `200 { "variable": Variable }` |
| `DELETE /api/v1/variables/{key}` | Path `key` | `200 { "deleted": true }` |
| `GET /api/v1/events` | `?name_prefix&resource_kind&resource_id&limit=100&offset=0` | `200 { "events": Event[] }` |
| `GET /api/v1/events/stream` | `?name_prefix&resource_kind` | `200 text/event-stream` |
| `POST /webhooks/{slug}` | Arbitrary JSON object | `202 { "event": Event }` |
| `GET /api/v1/automations` | `?limit=50&offset=0` | `200 { "automations": Automation[] }` |
| `POST /api/v1/automations` | `{ name, enabled?, trigger, actions }` | `200 { "automation": Automation }` |
| `DELETE /api/v1/automations/{id}` | Path `id` (UUID) | `200 { "deleted": boolean }` |

## gRPC Services (`rustflow.v1`, Single-Port `h2c`)

- **`OrchestrationService`**: `UpsertFlow`, `CreateFlowRun`, `GetFlowRun`, `ListFlowRuns`, `CreateTaskRun`, `ProposeFlowRunState`, `ProposeTaskRunState`, `AcquireConcurrencyLease`, `RenewConcurrencyLease`, `ReleaseConcurrencyLease`, `StreamLogs` (client stream), `SubscribeSignals` (server stream).
- **`WorkerService`**: `RegisterWorker`, `Heartbeat`, `StreamWork` (server stream), `PollWork`, `PollDeploymentWork`, `ReportInfraEvent`.
- **`EventService`**: `IngestEvents`, `SubscribeEvents` (server stream).

```bash
grpcurl -plaintext \
  -import-path proto \
  -proto rustflow/v1/orchestration.proto \
  -d '{"namespace":"analytics","name":"demo-flow"}' \
  127.0.0.1:4200 rustflow.v1.OrchestrationService/UpsertFlow
```
