# Deployment Guide

## Local archives and log retention

Apply migration 21 before using either command. Store exports in a private,
backed-up directory. Log messages and run parameters can contain secrets.
Each output must be a **new** path. A failed export can leave a partial file.
Choose an exclusive UTC cutoff that matches the retention period.

```sh
rustflow db archive-runs --before 2026-01-01T00:00:00Z --output finished.jsonl
rustflow db archive-logs --before 2026-01-01T00:00:00Z --output preview.jsonl --limit 256
```

Run export walks terminal records in pages of 256 by end time and ID.
It leaves online history intact. It does not export task rows, transitions,
or a transactionally frozen snapshot. Use database backups for recovery.

Log export selects up to 1,000 rows per call (default 256), oldest first.
The log and its terminal parent run must both predate the cutoff. Logs
without a parent flow run are skipped. Without pruning, repeats can return
the same rows. To retire payloads, explicitly append `--prune` and use a
new output path for each batch until zero rows are exported. The CLI syncs
and verifies each file before clearing the exact batch in a transaction.
A changed row aborts the entire batch. Cleared IDs and timestamps remain
in the database for deduplication. The normal log API hides those rows.
Back up the output files before removing local copies. No cleanup runs
automatically on upgrade or on a timer.

## Request telemetry

The HTTP and gRPC histograms record time to response headers in seconds.
Long-lived stream duration and trailer-only gRPC errors are outside this
measurement. For example, calculate the five-minute HTTP p99 across replicas
with the following PromQL expression.

```promql
histogram_quantile(0.99, sum by (le) (rate(rustflow_http_response_seconds_bucket[5m])))
```

Use `rustflow_grpc_response_seconds_bucket` for the gRPC equivalent.
The two histograms have fixed buckets and no user-controlled labels.

Optional inbound server spans use the OpenTelemetry Rust SDK. Configure
`otlp_endpoint = "http://127.0.0.1:4317"` in `[observability]` to export
to a local OTLP/gRPC collector. Omission disables export. For a remote
collector use an HTTPS origin with a publicly trusted certificate. Do not
embed credentials, paths or query parameters in the origin. Batches are
flushed at graceful shutdown. A slow or unavailable collector can lose
telemetry without blocking request processing.

Incoming W3C trace context supplies the parent. Spans describe the route
template, method and HTTP status. They omit raw URLs, bodies and request
headers. This measures the server boundary. Background work and external
job execution have separate lifetimes.

## PostgreSQL scheduler replicas

For two or more background or all-in-one replicas using the same PostgreSQL
database, set `sharding = true` under `[scheduler]` on **all** of them
(or set `RUSTFLOW_SCHEDULER__SHARDING=true`). Use the same timing settings.
SQLite and API-only replicas do not participate. The default is off.

PostgreSQL migration 20 stores ephemeral membership. Each tick renews the
local member using database time. The lease spans three poll intervals,
clamped to 3 seconds through 24 hours. Replicas rank active members by ID
and split deployment evaluation by UUID modulo the member count. Discovery
queries are still shared across the whole deployment set. Membership
changes rebuild the affected timing caches, including unchanged deployments
that were previously owned elsewhere.

Allow for lease expiry plus polling and scan time after failure. Keep the
catch-up window longer than this interval if the business requires missed
slots to run. Slow ticks or membership changes can cause overlapping
evaluations, so the persistent schedule keys remain essential. Sharding
does not grant exclusive execution of arbitrary external side effects.
Run `python scripts/test_scheduler_failover.py target/debug/rustflow` with
a cached postgres:17-alpine image to exercise a crash, takeover and rejoin.

## 1. Single-Binary Local Mode (SQLite WAL)

```bash
rustflow init-config --output rustflow.toml
rustflow db migrate --config rustflow.toml
rustflow server start --config rustflow.toml
```

By default, the server binds `127.0.0.1:4200`, enables SQLite WAL with read/write pool separation, uses `InMemoryBroker`, and serves:

- Web UI: `http://127.0.0.1:4200/`
- Use `/livez` for process liveness, `/readyz` for traffic and `/healthz` for delivery diagnostics.
- Prometheus metrics: `http://127.0.0.1:4200/metrics`
- SSE event stream: `http://127.0.0.1:4200/api/v1/events/stream`
- Inbound webhooks: `POST http://127.0.0.1:4200/webhooks/{slug}`
- gRPC (`OrchestrationService`, `WorkerService`, `EventService`): `http://127.0.0.1:4200`

## 2. Production Cluster Mode (PostgreSQL + Redis / NATS)

Configuration layers (lowest → highest precedence): defaults → `--config <toml>` → `RUSTFLOW_*` env vars (`__` nesting separator).

```bash
export RUSTFLOW_SERVER__HOST=0.0.0.0
export RUSTFLOW_SERVER__PORT=4200
export RUSTFLOW_STORAGE__BACKEND=postgres
export RUSTFLOW_STORAGE__URL=postgres://rustflow:secret@pg:5432/rustflow
export RUSTFLOW_STORAGE__MAX_CONNECTIONS=20
export RUSTFLOW_STORAGE__MIN_CONNECTIONS=2
export RUSTFLOW_STORAGE__ACQUIRE_TIMEOUT_SECS=10
export RUSTFLOW_MESSAGING__BACKEND=redis
export RUSTFLOW_MESSAGING__URL=redis://redis:6379
export RUSTFLOW_MESSAGING__STREAM_PREFIX=rustflow:events
export RUSTFLOW_OBSERVABILITY__LOG_FORMAT=json

rustflow server start
```

To use NATS JetStream instead of Redis, build with `--features rustflow-messaging/nats` and set:

```toml
[messaging]
backend = "nats"
url = "nats://nats:4222"
stream_name = "RUSTFLOW_EVENTS"
```

Or run the stack via Docker Compose:

```bash
docker compose --profile app up -d --build
# With NATS:
docker compose --profile nats up -d nats
```

## 3. Worker Deployment & Job Templates

### Process Worker

```bash
rustflow worker start --pool py-process --name worker-1 --api-url http://127.0.0.1:4200 --max-concurrent 4
```

### Docker Worker

```bash
rustflow worker start --pool docker-pool --driver docker --default-image python:3.12-slim --api-url http://127.0.0.1:4200
```

Example work pool `base_job_template`:

```json
{
  "image": "python:{{ flow_run.parameters.py_tag | default('3.12-slim') }}",
  "command": ["python", "-c", "print('hello from docker')"],
  "env": {
    "TARGET_ENV": "{{ flow_run.parameters.env | default('prod') }}"
  }
}
```

### Kubernetes Worker

The [Helm chart](../deploy/helm/rustflow/README.md) includes an optional Kubernetes worker, namespace-scoped permissions, Secret references and a local cluster test.

Build with `--features kubernetes`:

```bash
cargo build --release -p rustflow-cli --features kubernetes
rustflow worker start \
  --pool k8s-pool \
  --driver kubernetes \
  --namespace batch-prod \
  --default-image ghcr.io/example/rustflow-job:0.1.0 \
  --api-url http://rustflow-server:4200
```

Example Kubernetes `base_job_template`:

```json
{
  "image": "ghcr.io/example/rustflow-job:{{ flow_run.parameters.tag | default('0.1.0') }}",
  "namespace": "batch-{{ flow_run.parameters.env | default('prod') }}",
  "service_account": "rustflow-runner",
  "command": ["python", "flow.py"]
}
```

In each target namespace, grant the worker ServiceAccount `create` and `delete` on `jobs` and `get` on `jobs/status` in the `batch` API group. For logs, it needs `list` on `pods` and `get` on `pods/log` in the core API group.

### Worker launch checks

Upgrade every server before restarting CLI workers. For each assignment the worker subscribes to cancellation signals, reads the run and checks that it is still `Pending` at the assigned version. Before invoking the driver it waits for the server to acknowledge `process_started`. The server checks the version, pool, owner and current worker session together. A draining worker can finish an existing assignment.

A transient `Unavailable` or `DeadlineExceeded` can trigger two more attempts to open the subscription, read state or report a versioned pre-launch failure or cancellation. Each operation has one 15-second budget across all attempts. Workers skip launch when a check fails or the control stream closes before acknowledgement. They do not replay a start event if its response is lost. A skipped run that stays pending can be recovered by the reaper according to `pending_timeout_secs` and the orphan policy.

A cancellation can still race process creation. The worker listens for cancellation during the start request and while the driver runs. Make workloads idempotent if they perform external actions.

### Worker output and shutdown

Restart workers after upgrading the CLI. Process and Docker workers forward stdout and stderr as the job runs. They strip LF or CRLF and split long lines into UTF-8 fragments of at most 64 KiB. A saturated queue can drop fragments. The driver keeps the last 4 KiB per stream for diagnostics independently of the queue. Use a durable log sink if you need every line.

- **Process** waits up to 500 ms for output after the direct child exits. Redirect stdout and stderr for any background processes that outlive it. Later output may be lost.
- **Docker** attaches to raw output before startup. If attachment fails or takes more than 5 seconds, it falls back to the Docker log API. The logging driver may already have replaced characters at record boundaries. The worker waits up to 2 seconds for remaining output after container exit. Cancellation during creation skips startup once the container ID arrives. The worker requests forced removal using that ID.
- **Kubernetes** fetches combined pod output after the Job finishes, up to 200 lines and 64 KiB. It allows 5 seconds for pod lookup and log retrieval. Success maps to INFO and failure to ERROR. A log timeout preserves the Job result. Create and status requests each allow 30 seconds. After three consecutive status errors the worker reports a failure and attempts cleanup. Deletion is best effort with a 10-second timeout. Check the cluster if cleanup fails.

The worker gives queued log batches up to 5 seconds to finish sending before reporting the final infrastructure event.

## 4. Monitoring & Key Prometheus Metrics

Scrape `GET /metrics` (`text/plain; version=0.0.4`):

- `rustflow_flow_runs_created_total`
- `rustflow_flow_runs_completed_total`
- `rustflow_flow_runs_failed_total`
- `rustflow_flow_runs_cancelled_total`
- `rustflow_flow_runs_crashed_total`
- `rustflow_task_runs_created_total`
- `rustflow_task_runs_completed_total`
- `rustflow_task_runs_failed_total`
- `rustflow_events_ingested_total`
- `rustflow_automations_triggered_total`
- `rustflow_webhook_requests_total`

### Wait recovery and probes

Use `/livez` for process liveness. Route traffic only when `/readyz` returns
200. The readiness check covers storage and durable queue capacity.
`/healthz` can report `degraded` while a disconnected broker catches up.
It returns 503 if the delivery snapshot fails or exceeds two seconds. Set
probe timeouts above that budget.

Open **Waits** in the workbench with an operator or admin key. The inbox
shows unresolved timers, signals and approvals. **Find wait** looks up a
specific execution ID and key even after the wait has closed. From a paused
deployment run, select **Inspect wait** to open its request in place.

| Symptom | What to check |
| --- | --- |
| `rustflow_collector_up == 0` | Check database latency, locks and connection pool usage. A failed collector omits its gauges. Other metrics are still served. |
| `rustflow_wait_wake_runs{status="blocked"} > 0` | A resolved wait has a paused, missing or rerouted deployment. Check its work pool and queue before resuming the deployment. |
| `rustflow_wait_wake_runs{status="ready"}` stays high | Check the background service and the rates of `rustflow_wait_wake_failures_total` and `rustflow_wait_wake_scan_errors_total`. |
| `rustflow_wait_pending{kind="approval"}` grows | Inspect deadlines and the oldest pending age. A long approval can be intentional. |

On processes running background services, inspect
`rustflow_wait_wake_last_scan_timestamp_seconds`. Even an empty successful
page updates this timestamp. API-only processes keep it at zero.

For replicas of one database, take the maximum of the shared backlog gauges.
For process counters, sum their rates. Monitor scrape failures separately.
The scanner attempts up to four pages of 128 runs per tick. A failed
transition is retried on a later pass. Version checks protect the transition
when replicas race. External side effects still need idempotency keys.

## 5. Restart Resilience & Graceful Drain

- **Misfire Catch-Up & Late-Run Expiration (`[scheduler]` + per-deployment settings)**:
  - Configure `poll_interval_secs` (default `5`), `lookahead_secs` (default `60`), `max_runs_per_deployment` (default `10`), `default_catchup_window_secs` (default `300`), and `default_late_run_expiration_secs` (default `0`, disabled).
  - Each deployment sets `misfire_policy` (`skip` | `catch_up_latest` | `catch_up_all`), optional `catchup_window_secs`, and optional `late_run_expiration_secs`.
  - `catch_up_all` scans a bounded number of pages per tick. Each scheduler remembers confirmed slots in memory and resumes at the first unprocessed slot after hitting a scan or creation limit. A restart or deployment update rechecks the eligible window. Database idempotency keys prevent duplicate runs.
- **Orphan Run Recovery (`[reaper]`)**:
  - Configure `interval_secs` (default `5`), `worker_stale_after_secs` (default `60`), `startup_grace_secs` (default `60`), `pending_timeout_secs` (default `120`), `orphan_pending_action` (default `requeue`), `orphan_running_action` (default `crash`), and `max_orphan_requeues` (default `3`).
  - Workers emit `draining` / `offline` heartbeats and are tracked by `session_id`, so restarted or offline worker orphans are safely requeued or marked `Crashed` without interrupting healthy workers during startup grace.
- **Graceful Shutdown**:
  - Send `SIGTERM` / `Ctrl+C` to stop accepting new connections, cancel open SSE and gRPC streams via the shared `CancellationToken`, and drain `SchedulerService`, `LeaseReaperService`, and `AutomationEngine` (bounded by `server.graceful_shutdown_secs`, default `30`).
  - Workers accept `--drain-timeout-secs` (default `30`, env `RUSTFLOW_WORKER_DRAIN_TIMEOUT_SECS`) to let in-flight runs finish before cancelling them.
  - Omit `--name` on `rustflow worker start` to auto-generate a unique per-process worker name when scaling multiple workers on the same host.

## 6. Workspace Scoping Limitations

- Workspace scoping (`X-Rustflow-Workspace` / `RUSTFLOW_WORKSPACE`) currently isolates **governance endpoints** (`GET/POST/DELETE /api/v1/auth/keys`, `/api/v1/workspaces`, and `/api/v1/audit-logs`) and prevents workspace-scoped admins from escalating to `*` or accessing other workspaces' keys/audit logs.
- Operational tables (`flows`, `flow_runs`, `deployments`, `work_pools`, `variables`, `blocks`, `artifacts`, `automations`) remain shared within a single server instance. For hard tenant isolation, deploy separate server instances and databases per tenant.
