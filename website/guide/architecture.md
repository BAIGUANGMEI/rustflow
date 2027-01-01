# Architecture

`rustflow` is a dynamic, code-first workflow orchestration engine written in Rust (`edition = "2024"`, `unsafe_code = "forbid"`). It exposes unified gRPC (`h2c`), HTTP/JSON REST, SSE, and an embedded Web UI on a single TCP port while supporting both single-binary SQLite deployments and horizontally scaled PostgreSQL clusters.

<ArchitectureDiagram />

## Workspace Layout

```text
rustflow/
├── proto/rustflow/v1/          # Unified Protobuf / gRPC contracts
├── config/                     # Example configuration (rustflow.example.toml)
├── docs/                       # Architecture, deployment, benchmarks & visual assets
└── crates/
    ├── rustflow-core/          # Domain models, UUIDv7 IDs, state machine, figment config
    ├── rustflow-proto/         # Tonic/Prost bindings (vendored protoc) + conversions
    ├── rustflow-storage/       # Repository traits + SQLite WAL & PostgreSQL backends
    ├── rustflow-orchestration/ # Pure RulePipeline + proptest invariants + criterion bench
    ├── rustflow-schedule/      # Cron, interval and RRULE parsing and occurrence calculation
    ├── rustflow-services/      # Cron/Interval/RRule scheduler + LeaseReaperService
    ├── rustflow-messaging/     # InMemory / Redis Streams / optional NATS JetStream broker
    ├── rustflow-events/        # EventIngestor, HTTP/HTTPS ActionExecutor, AutomationEngine
    ├── rustflow-worker/        # MiniJinja renderer + Process / Docker / Kubernetes drivers
    ├── rustflow-server/        # Single-port Axum 0.8 + Tonic 0.14 + SSE + Prometheus + UI
    ├── rustflow-sdk-core/      # Shared gRPC client, LeaseGuard, LogBatcher
    ├── rustflow-sdk-rust/      # Async Rust SDK (FlowRunner / FlowContext / TaskContext)
    ├── rustflow-sdk-python/    # PyO3 0.30 + maturin Python SDK (@flow / @task / logging)
    ├── rustflow-bench/         # End-to-end throughput & p50/p95/p99 latency benchmark CLI
    └── rustflow-cli/           # Single binary (server / worker / db / management commands)
```

## Single-Port Multiplexing & Graceful Shutdown

`rustflow-server` merges an Axum 0.8 HTTP router (explicitly without `.fallback(...)`) with Tonic 0.14's `Routes::into_axum_router()` over HTTP/1.1 + HTTP/2 (`h2c`):

- **gRPC**: `OrchestrationService` (12 RPCs), `WorkerService` (5 RPCs), `EventService` (2 RPCs).
- **HTTP**: `GET /`, `GET /docs`, `GET /openapi.json`, `GET /healthz`, `GET /readyz`, `GET /metrics`, `GET /api/v1/stats`, `POST /webhooks/{slug}`, `GET /api/v1/events`, `GET /api/v1/events/stream` (SSE), broadcast **`LogHub`** (`GET/POST /api/v1/logs`, SSE `GET /api/v1/logs/stream`), plus CRUD/control routes for flows, runs, artifacts, typed blocks, deployments, work pools, work queues, concurrency limits, variables, automations, API keys, workspaces, and audit logs.
- **Auth & Governance Middleware**: Optional `Admin`/`Operator`/`Viewer` RBAC supporting static `api_keys`, `scoped_keys`, HTTP `basic_auth`, dynamic SHA-256 hashed DB `api_keys` (`rf_*`), `X-Rustflow-Workspace` scoping, and automatic immutable `audit_logs` recording.

A shared `CancellationToken` drains SSE, `SubscribeEvents`, `StreamWork`, `SubscribeSignals`, and background services (`SchedulerService`, `LeaseReaperService`, `AutomationEngine`) promptly on shutdown.

## Dual-Engine Storage Model

| Aspect | SQLite (Single-Binary Default) | PostgreSQL 17 (Production Cluster) |
| --- | --- | --- |
| Concurrency | WAL mode + physical split (`write_pool` max=1 + concurrent `read_only` `read_pool`) | Native MVCC + `FOR UPDATE` / `FOR UPDATE SKIP LOCKED` |
| UUIDs | Canonical 36-char lowercase hyphenated `TEXT` (UUIDv7 sorts chronologically) | Native `UUID` |
| Timestamps | `INTEGER` UTC epoch microseconds | Native `TIMESTAMPTZ` (microsecond-truncated in Rust) |
| JSON | `TEXT` | Native `JSONB` |
| Dynamic Filters | `sea-query` parameterized SQL + literal `LIKE ... ESCAPE '\'` | `sea-query` parameterized SQL + literal `LIKE ... ESCAPE '\'` |

An identical 19-scenario conformance suite (`crates/rustflow-storage/tests/conformance.rs`) covering all 15 repository traits executes against SQLite `:memory:`, SQLite file WAL, and PostgreSQL 17.

Through **M11 (`0011` migrations)**, both SQLite and PostgreSQL added `task_runs.upstream_task_run_ids(_json)` for DAG lineage, `artifacts`, `block_types`, `blocks`, `workspaces` (seeded with `default`), `api_keys` (SHA-256 hashed), `audit_logs`, `LogRepo::query_logs` (escaped `LIKE`), `AutomationRepo::delete_automation`, deployment `entrypoint`/`working_dir`/`pull_steps`/misfire policies, worker session tracking, and `automation_event_dedup` (plus `automation_buckets.last_event_id`) event deduplication.

## Log delivery and recovery

| Producer | Queue capacity | Flush trigger | Retries after a transient error |
| --- | ---: | --- | --- |
| Rust and Python SDKs, by default | 4,096 | 64 entries or a 100 ms tick | Up to 3 |
| Worker, per assignment | 2,048 | 32 entries or a 100 ms tick | 2, after 50 ms and 150 ms |

Both producers retry gRPC `Unavailable` and `DeadlineExceeded` with the original log IDs and timestamps. Close the SDK session to drain the queue while the runtime is available. The worker allows up to 5 seconds for delivery after the job exits. A full queue, an exhausted retry budget or a forced shutdown can lose logs. The SDK's `LogSender::emit` splits oversized messages at UTF-8 boundaries and requires room for all fragments. Low-level `StreamLogs` clients must fit each encoded entry within 4 MiB.

The server writes a batch at 128 entries, after 100 ms from the first buffered entry, or when it reaches the 2 MiB text target. A larger valid entry is stored on its own. SQLite and PostgreSQL keep the first committed record for each UUID. Only new records trigger live events and count towards `accepted` in that response. A retry after a lost response can return zero for a fully stored batch. Empty gRPC IDs and REST submissions receive fresh IDs on each request. PostgreSQL displays NUL bytes in logs and worker diagnostics as `␀` (U+2400). SQLite retains the original text.

`GET /api/v1/logs/stream` delivers new writes on the connected server. For recovery, subscribe with `report_gaps=true`, read history with `GET /api/v1/logs` and merge by ID. Repeat the history read after a reconnect or a `gap` event. The shared broadcast buffer may have dropped records outside the current filter. In a multi-server deployment, refresh history periodically for records written on other instances.

## Pure Orchestration Rule Pipeline

`rustflow-orchestration` performs zero I/O. Every state proposal passes sequentially through:

1. `TerminalStateGuardRule`: blocks leaving `Completed`, `Failed`, `Crashed`, or `Cancelled`.
2. `CancellationPropagatorRule`: aborts non-terminal child task transitions when the parent flow is `Cancelling` or `Cancelled`.
3. `CacheLookupRule`: short-circuits `Running` proposals to `Completed` when a prior completed run matches `cache_key`.
4. `ConcurrencyGateRule`: delays transitions when slots are exhausted; stamps lease metadata when acquired.
5. `RetryPolicyRule`: converts `Failed` proposals to `AwaitingRetry` with bounded exponential backoff up to `max_retries`.

The stateful `OrchestrationCoordinator` acquires/rolls back leases, enforces optimistic CAS (`expected_version`), emits domain events, broadcasts cancellation signals, and increments atomic Prometheus counters.

## Hybrid Push+Pull Worker Execution

`WorkerService::StreamWork` combines low-latency `WorkNotifyHub` push notifications with a 250 ms pull fallback timer, backed by atomic `claim_pending_flow_runs` and priority-ordered work queue claiming so workers never claim the same run twice.

If the server cannot read a deployment after claiming a run, it returns the run to `scheduled` with the name `AwaitingDeployment`. Workers can claim other ready runs during the 30-second retry delay. The original scheduled time still determines late expiration. If this state persists, check the server logs and the deployment’s entrypoint and pull steps.

- **`ProcessDriver`**: local OS subprocess with bounded stdout/stderr tail capture and `kill_on_drop`.
- **`DockerDriver`** (default feature `docker`): `bollard 0.22` ephemeral containers, `auto_remove=false` for reliable log collection, exit-code decoding, and forced cleanup.
- **`KubernetesDriver`** (feature `kubernetes`): `kube 5.3` + `k8s-openapi 0.29` Batch v1 `Job` manifests with `backoff_limit = 0`, `restart_policy = "Never"`, RFC-1123 sanitized labels, post-completion pod logs (up to 200 lines and 64 KiB), and best-effort background deletion.

## Event Bus & Automation Engine

`EventIngestor` persists events transactionally before publishing to `EventBroker` (`InMemoryBroker`, `RedisStreamsBroker`, or optional `NatsBroker`).

- **Reactive**: sliding-window counter per automation using atomic SQL `increment_or_reset_reactive_bucket_dedup` (eliminating multi-replica races and duplicate `event_id` double-counting).
- **Proactive**: arms a `tokio_util::time::DelayQueue` timer on `after_event_prefix`; disarms if `expect_event_prefix` arrives in time; reloads unfired buckets via `recover_pending_buckets()` on server restart.
