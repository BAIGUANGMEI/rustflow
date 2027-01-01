# Deployment & Configuration

Configuration layers follow `figment` precedence (**lowest → highest**):

1. Built-in defaults
2. TOML file passed via `--config`
3. Environment variables prefixed with `RUSTFLOW_` using `__` as nesting separator

## 1. Example Configuration (`config/rustflow.example.toml`)

```toml
[server]
host = "127.0.0.1"
port = 4200
graceful_shutdown_secs = 30
role = "all" # "all" | "api" | "background"
# api_keys = ["replace-with-strong-token"]
# secret_key = "replace-with-master-encryption-key"

[storage]
backend = "sqlite"
path = "./rustflow.db"
max_read_connections = 4
busy_timeout_ms = 5000

[messaging]
backend = "in_memory"
channel_capacity = 4096

[scheduler]
poll_interval_secs = 5
lookahead_secs = 60
max_runs_per_deployment = 10
default_catchup_window_secs = 300
default_late_run_expiration_secs = 0

[reaper]
interval_secs = 5
worker_stale_after_secs = 60
startup_grace_secs = 60
pending_timeout_secs = 120
orphan_pending_action = "requeue" # "requeue" | "crash"
orphan_running_action = "crash"   # "requeue" | "crash"
max_orphan_requeues = 3

[observability]
log_level = "info"
log_format = "pretty" # "pretty" | "json"
```

## 2. Deploy a cluster {#cluster}

Start with PostgreSQL and a shared Redis Streams or NATS JetStream broker. For Kubernetes, the [Helm chart](https://github.com/BAIGUANGMEI/rustflow/tree/main/deploy/helm/rustflow) deploys a server and an optional worker.

To split scheduling across replicas, set `RUSTFLOW_SCHEDULER__SHARDING=true` on every scheduler connected to the same PostgreSQL database. Keep their timing settings identical. Sharding is off by default.

Switch backends without recompiling binaries:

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

Release binaries include NATS support. For source builds, enable `--features rustflow-messaging/nats`.

```toml
[messaging]
backend = "nats"
url = "nats://nats:4222"
stream_name = "RUSTFLOW_EVENTS"
```

Or launch the full stack with Docker Compose:

```bash
docker compose --profile app up -d --build
# Optional NATS JetStream
docker compose --profile nats up -d nats
```

## 3. Worker Deployment & MiniJinja Job Templates

### Docker Work Pool Template

```json
{
  "image": "python:{{ flow_run.parameters.py_tag | default('3.12-slim') }}",
  "command": ["python", "-c", "print('hello from docker')"],
  "env": {
    "TARGET_ENV": "{{ flow_run.parameters.env | default('prod') }}"
  }
}
```

### Kubernetes Worker (`--features kubernetes`)

```bash
cargo build --release -p rustflow-cli --features kubernetes
rustflow worker start \
  --pool k8s-pool \
  --driver kubernetes \
  --namespace batch-prod \
  --default-image ghcr.io/example/rustflow-job:0.1.0 \
  --api-url http://rustflow-server:4200
```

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

## 4. Security, RBAC, Workspaces & Multi-Active Controls

- **Open-Admin Local Mode**: When no static credentials (`server.api_keys`, `server.scoped_keys`, `server.basic_auth`), `server.require_auth = true`, and no database API keys exist, local requests operate transparently in open-admin mode. Once any DB key record has existed, auth stays fail-closed even after the last key expires or is revoked.
- **RBAC (`viewer` / `operator` / `admin`)**: Once enabled, `/api/v1/*` and gRPC services enforce constant-time checks via `Authorization: Bearer <key>`, `x-api-key: <key>`, `Authorization: Basic <base64(user:pass)>`, or `?api_key=<key>` (SSE). `viewer` is read-only; `operator` performs operational writes; `admin` manages API keys, workspaces, and audit logs.
- **Scoped Static Keys & Basic Auth**: Configure `server.scoped_keys` (name, key, role, workspace) and `server.basic_auth` (username, password, role, workspace), or issue revocable SHA-256 hashed DB keys (`rf_*`) via `POST /api/v1/auth/keys` or `rustflow auth key create`.
- **Workspaces & Audit Logs**: Scope governance requests with `X-Rustflow-Workspace: <name>` (default: `default`). Mutations and governance actions are recorded automatically in `audit_logs` (`GET /api/v1/audit-logs`). Operational tables (`flows`, `flow_runs`, `deployments`, `variables`, `blocks`, `artifacts`, `automations`) remain shared per server instance until M12 per-row tenant isolation; set `server.strict_workspace_isolation = true` to reject cross-tenant bypass on shared operational routes.
- **Webhook Authentication**: Configure per-slug HMAC-SHA256 secrets under `[server.webhook_secrets]` (`X-Rustflow-Webhook-Signature: sha256=<hex>`, alias `X-Rustflow-Signature-256`, or `X-Rustflow-Webhook-Token`), or authenticate webhook calls when auth is enabled unless `server.allow_unauthenticated_webhooks = true`.
- **At-Rest Secret Encryption**: Set `server.secret_key` to enable AES-256-GCM encryption for secret Variables (`is_secret = true`) and typed Block `secret_fields`.
- **Multi-Active Process Roles**: Run dedicated `--role api` replicas behind a load balancer and `--role background` replicas for scheduler, reaper, and automation duties; cancellation signals relay across nodes over `EventBroker`.

## 5. Restart Resilience & Graceful Drain

- **Misfire Policy (`[scheduler]` & per-deployment)**: Supports `skip`, `catch_up_latest`, and `catch_up_all`, bounded by `catchup_window_secs` (default `300s`) and optional `late_run_expiration_secs` (`0` = disabled). Lookahead runs are scheduled first so catch-up bursts never starve upcoming ticks.
  - `catch_up_all` scans a bounded number of pages per tick. Each scheduler remembers confirmed slots in memory and resumes at the first unprocessed slot after hitting a scan or creation limit. A restart or deployment update rechecks the eligible window. Database idempotency keys prevent duplicate runs.
- **Orphan Run Recovery (`[reaper]`)**: Tracks each worker by `session_id` and pauses recovery during `startup_grace_secs` (default `60s`). Pending orphans default to `requeue` (up to `max_orphan_requeues = 3`), and running orphans default to `crash`.
- **Worker Graceful Drain**: Start workers with `--drain-timeout-secs <seconds>` (default `30`, env `RUSTFLOW_WORKER_DRAIN_TIMEOUT_SECS`). On `SIGTERM` / `Ctrl+C`, the worker reports `draining`, waits for active runs to complete, and transitions to `offline`.

### Checking schedules before activation

Save a deployment as paused to prepare unfinished schedules. Activation validates every rule in the non-empty `schedules` list, falling back to `schedule` for older clients. A rejected update leaves the stored version unchanged. Check the reported array index (zero-based), fix the draft and retry. Use a whole number of seconds from 1 through 9,223,372,036,854 for intervals.

In the workbench, keep `DTSTART` and `RRULE` on separate lines. Remove a row explicitly to delete a rule. Removing the last rule makes the deployment manual. When previewing outside the workbench, pass the original creation time as [the default anchor](../api/reference.md#deployments).

For long-running schedules, prefer an interval for elapsed time or a simple RRULE for local wall-clock time. For example, `FREQ=MINUTELY;INTERVAL=15` preserves the original minute and second across edits. Plain UTC and fixed `Etc/` rules from secondly to weekly can skip old occurrences, including those with `COUNT` or `UNTIL`. In other time zones this optimization requires a step of at least one minute and no `COUNT`. Calendar filters, additional or excluded dates and multiple RRULEs can still exceed the 50,000-step scan limit. A valid definition can reach this limit during evaluation. Check the preview for your intended window.

## 6. Prometheus Metrics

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
