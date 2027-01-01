# rustflow Architecture

`rustflow` is a dynamic, code-first workflow orchestration engine written in Rust (`edition = "2024"`, `unsafe_code = "forbid"`). It exposes unified gRPC (`h2c`) and HTTP/JSON + SSE + embedded Web UI endpoints on a single TCP port while supporting both single-binary SQLite deployments and horizontally scaled PostgreSQL clusters.

## Crate Dependency Graph

```text
rustflow-core           (domain types, UUIDv7 IDs, state machine, figment config)
  ├── rustflow-proto    (Protobuf/Tonic bindings via vendored protoc + conversions)
  ├── rustflow-orchestration (pure I/O-free RulePipeline)
  ├── rustflow-schedule (I/O-free Cron, interval and RRULE evaluation)
  ├── rustflow-storage  (dyn-compatible Repository traits: SQLite WAL + PostgreSQL)
  │     └── rustflow-services (Cron/Interval/RRule scheduler + LeaseReaperService)
  ├── rustflow-messaging (EventBroker: InMemory, Redis Streams, optional NATS JetStream)
  │     └── rustflow-events (EventIngestor, HTTP/HTTPS ActionExecutor, AutomationEngine)
  ├── rustflow-worker   (MiniJinja job template renderer + Process / Docker / Kubernetes drivers)
  ├── rustflow-sdk-core (shared gRPC client, LeaseGuard, LogBatcher)
  │     ├── rustflow-sdk-rust   (async FlowRunner / FlowContext / TaskContext)
  │     └── rustflow-sdk-python (PyO3 0.30 abi3-py311 wrapper + @flow/@task decorators)
  ├── rustflow-server   (single-port Axum 0.8 + Tonic 0.14 control plane + Web UI)
  ├── rustflow-bench    (end-to-end throughput & p50/p95/p99 latency benchmark CLI)
  └── rustflow-cli      (single binary: init-config, db, server start, worker start, version)
```

## Single-Port Multiplexing & Graceful Shutdown

`rustflow-server` merges an Axum 0.8 HTTP router (explicitly **without** `.fallback(...)`) with Tonic 0.14's `Routes::into_axum_router()` over HTTP/1.1 + HTTP/2 (`h2c`):

- **gRPC**: `OrchestrationService` (12 RPCs), `WorkerService` (5 RPCs), `EventService` (2 RPCs)
- **HTTP**: `GET /` (embedded zero-CDN Web UI), `GET /healthz`, `GET /readyz`, `GET /metrics` (Prometheus text), `GET /api/v1/stats`, `POST /webhooks/{slug}`, `GET /api/v1/events`, `GET /api/v1/events/stream` (SSE), plus full REST inspection/control routes for flows, flow runs, transitions, logs, work pools, workers, deployments, concurrency limits, and automations.

A shared `CancellationToken` is threaded into `stream_events` (SSE), `EventGrpcService::subscribe_events`, `WorkerGrpcService::stream_work`, `OrchestrationGrpcService::subscribe_signals`, and the background daemon services (`SchedulerService`, `LeaseReaperService`, `AutomationEngine`). Cancelling shutdown drains open streams promptly instead of hanging indefinitely.

## Dual-Engine Storage Model

All storage access flows through `Arc<dyn StorageBackend>` with 15 atomic repository traits (`FlowRepo`, `WorkPoolRepo`, `WorkQueueRepo`, `FlowRunRepo`, `TaskRunRepo`, `LogRepo`, `DeploymentRepo`, `WorkerRepo`, `LeaseRepo`, `EventRepo`, `AutomationRepo`, `VariableRepo`, `ArtifactRepo`, `BlockRepo`, `GovernanceRepo`).

| Aspect | SQLite (Single-Binary Default) | PostgreSQL (Production Cluster) |
| --- | --- | --- |
| Concurrency | WAL mode + physical split (`write_pool` max=1 + concurrent `read_only` `read_pool`) | Native MVCC + `FOR UPDATE` / `FOR UPDATE SKIP LOCKED` |
| UUIDs | Canonical 36-char lowercase hyphenated `TEXT` (UUIDv7 sorts chronologically) | Native `UUID` |
| Timestamps | `INTEGER` UTC epoch microseconds | Native `TIMESTAMPTZ` (microsecond-truncated in Rust) |
| JSON | `TEXT` | Native `JSONB` |
| Dynamic Filters | `sea-query` parameterized SQL + literal `LIKE ... ESCAPE '\'` | `sea-query` parameterized SQL + literal `LIKE ... ESCAPE '\'` |

An identical 19-scenario conformance suite (`crates/rustflow-storage/tests/conformance.rs`) executes against SQLite `:memory:`, SQLite file WAL, and PostgreSQL 17.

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

1. `TerminalStateGuardRule`: blocks leaving `Completed`, `Failed`, `Crashed`, `Cancelled`.
2. `CancellationPropagatorRule`: aborts non-terminal child task transitions when the parent flow is `Cancelling` / `Cancelled`.
3. `CacheLookupRule`: short-circuits `Running` proposals to `Completed` when a prior completed run matches `cache_key`.
4. `ConcurrencyGateRule`: delays transitions when slots are exhausted; stamps lease metadata when acquired.
5. `RetryPolicyRule`: converts `Failed` proposals to `AwaitingRetry` with bounded exponential backoff up to `max_retries`.

The stateful `OrchestrationCoordinator` acquires/rolls back leases, enforces optimistic locking CAS (`expected_version`), emits domain events, broadcasts cancellation signals, and increments atomic Prometheus counters.

## Hybrid Push+Pull Worker Execution

`WorkerService::StreamWork` combines low-latency `WorkNotifyHub` push notifications with a 250 ms pull fallback timer, backed by atomic `claim_pending_flow_runs` so multiple workers never claim the same run twice.

If the server cannot read a deployment after claiming a run, it returns the run to `scheduled` with the name `AwaitingDeployment`. Workers can claim other ready runs during the 30-second retry delay. The original scheduled time still determines late expiration. If this state persists, check the server logs and the deployment’s entrypoint and pull steps.

Each worker renders the work pool's `base_job_template` with MiniJinja (`command`, `working_dir`, `env`, `image`, `network_mode`, `namespace`, `service_account`) and executes via a pluggable `InfraDriver`:

- **`ProcessDriver`**: local OS subprocess with bounded stdout/stderr tail capture and `kill_on_drop`.
- **`DockerDriver`** (default feature `docker`): `bollard 0.22` ephemeral containers, `auto_remove=false` for reliable log collection, `DockerContainerWaitError` non-zero exit decoding, and forced container cleanup on finish or cancellation.
- **`KubernetesDriver`** (feature `kubernetes`): `kube 5.3` + `k8s-openapi 0.29` Batch v1 `Job` manifests with `backoff_limit = 0`, `restart_policy = "Never"`, sorted env vars, RFC-1123 sanitized labels, post-completion pod logs (up to 200 lines and 64 KiB), and best-effort background deletion.

## Event Bus & Automation Engine

`EventIngestor` persists events transactionally before publishing to `EventBroker`:

- `InMemoryBroker` (`tokio::sync::broadcast`, single-binary default)
- `RedisStreamsBroker` (`redis 1.8`, race-free `XREVRANGE` tail capture before returning from `subscribe()`, dedicated connection per blocking `XREAD` subscriber)
- `NatsBroker` (feature `nats`, `async-nats 0.53` JetStream)

`AutomationEngine` evaluates two trigger classes durably using `automation_buckets`:

- **Reactive**: sliding-window counter per automation (or per resource when `group_by_resource = true`), firing actions once when `count >= threshold` via atomic `mark_bucket_triggered`.
- **Proactive**: arms a `tokio_util::time::DelayQueue` timer on `after_event_prefix`; disarms and deletes the bucket if `expect_event_prefix` arrives in time; reloads unfired buckets via `recover_pending_buckets()` on server startup.

`DefaultActionExecutor` implements `TriggerDeployment`, `CancelFlowRun`, `Webhook` (HTTP/1.1 + HTTPS/TLS via `rustls` + `webpki-roots`), and `LogAlert`.
