# Deployment Guide

## 1. Single-Binary Local Mode (SQLite WAL)

```bash
rustflow init-config --output rustflow.toml
rustflow db migrate --config rustflow.toml
rustflow server start --config rustflow.toml
```

By default, the server binds `127.0.0.1:4200`, enables SQLite WAL with read/write pool separation, uses `InMemoryBroker`, and serves:

- Web UI: `http://127.0.0.1:4200/`
- Health / Readiness: `/healthz`, `/readyz`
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

Ensure the worker's ServiceAccount has RBAC permissions for `batch/jobs` (`create`, `get`, `delete`, `list`) and `pods` / `pods/log` (`list`, `get`) in target namespaces.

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
