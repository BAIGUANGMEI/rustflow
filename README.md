# rustflow

A dynamic, code-first workflow orchestration engine written in Rust—inspired by Prefect's developer experience, engineered as a single binary for local SQLite development and horizontally scalable PostgreSQL clusters.

## Architecture Overview

```text
rustflow/
├── proto/rustflow/v1/          # Unified Protobuf / gRPC contracts
├── config/                     # Example configuration files
└── crates/
    ├── rustflow-core/          # Domain models, UUIDv7 IDs, state types, errors, layered config
    ├── rustflow-proto/         # Compiled Tonic/Prost bindings (vendored protoc) + domain conversions
    ├── rustflow-storage/       # Dyn-compatible Repository traits + SQLite (WAL) & PostgreSQL adapters
    ├── rustflow-orchestration/ # Pure I/O-free OrchestrationRule pipeline + proptest invariants
    ├── rustflow-services/      # Cron/Interval/RRule evaluator, SchedulerService, LeaseReaperService
    ├── rustflow-messaging/     # Pluggable EventBroker (InMemory, Redis Streams, optional NATS)
    ├── rustflow-events/        # EventIngestor, ActionExecutor, Reactive & Proactive AutomationEngine
    ├── rustflow-worker/        # MiniJinja job renderer, Process / Docker / Kubernetes drivers
    ├── rustflow-server/        # Single-port Axum (HTTP/JSON + SSE + Web UI + /metrics) + Tonic gRPC
    ├── rustflow-sdk-core/      # Shared cross-language gRPC client, LeaseGuard, LogBatcher
    ├── rustflow-sdk-rust/      # Ergonomic async Rust SDK (FlowRunner, FlowContext, TaskContext)
    ├── rustflow-sdk-python/    # Thin PyO3 0.30 + maturin Python SDK (@flow, @task, get_run_logger)
    ├── rustflow-bench/         # End-to-end throughput & p50/p95/p99 latency benchmark CLI
    └── rustflow-cli/           # Single binary CLI (init-config, db, server start, worker start, version)
```

## M0 Deliverables

- **Workspace & Tooling**: Rust Edition 2024 (`rustc >= 1.95`), `unsafe_code = "forbid"`, CI matrix for `fmt`, `clippy`, SQLite, PostgreSQL 17, Redis 7, NATS 2 JetStream, and Python SDK E2E.
- **`rustflow-core`**:
  - Monotonic `UUIDv7` strongly-typed IDs (`FlowId`, `FlowRunId`, `TaskRunId`, `LeaseId`, etc.).
  - Microsecond-normalized UTC timestamps so SQLite and PostgreSQL preserve identical precision.
  - Exhaustive `StateType`, `RunState`, `TransitionDecision`, `StateTransition`, and domain DTOs.
  - Layered `figment` configuration (`defaults -> TOML -> RUSTFLOW_* env vars -> validate()`).
- **`rustflow-proto`**:
  - `common.proto`, `orchestration.proto`, `worker.proto`, `events.proto`.
  - Self-contained code generation via `protoc-bin-vendored` (no system `protoc` required).
  - Lossless bidirectional conversions between `rustflow-core` and `rustflow_proto::v1`.
- **`rustflow-storage`**:
  - Full 9-group initial schema migrations for both SQLite (`INTEGER` epoch-microsecond timestamps, canonical 36-char `TEXT` UUIDv7) and PostgreSQL (`TIMESTAMPTZ`, `UUID`, `JSONB`, schema-relative DDL).
  - Physical SQLite read/write pool split (`max_connections = 1` writer in `WAL` mode + concurrent `read_only` reader pool).
  - PostgreSQL `FOR UPDATE SKIP LOCKED` atomic work claiming and row-locked concurrency leases.
  - Dynamic `flow_runs` filtering powered by `sea-query` + `sea-query-sqlx`.
  - Shared **Conformance Test Suite** covering high-contention concurrency leases, optimistic locking CAS conflicts, lease renewal/reaping, idempotency, and concurrent work claiming.
- **`rustflow-cli`**:
  - `rustflow init-config`, `rustflow db migrate`, `rustflow db status`, `rustflow version`.

## M1 Deliverables

- **`rustflow-orchestration`**: Pure, I/O-free rule pipeline with `TerminalStateGuardRule`, `CancellationPropagatorRule`, `CacheLookupRule`, `ConcurrencyGateRule`, and `RetryPolicyRule`, verified by `proptest` property tests.
- **`rustflow-server`**: Single-port multiplexed Axum HTTP/JSON + Tonic gRPC (`h2c`) server implementing all 12 `OrchestrationService` RPCs, live `SignalHub` cancellation streaming, lease rollback on rejected/conflicted proposals, and REST inspection/control endpoints (`/healthz`, `/readyz`, `/api/v1/flows`, `/api/v1/flow-runs`, `/api/v1/flow-runs/{id}/cancel`, `/api/v1/concurrency-limits`).
- **`rustflow-sdk-core` & `rustflow-sdk-rust`**: Shared gRPC client with transient retry backoff, automatic `LeaseGuard` renewal, buffered `LogBatcher` streaming, and ergonomic `FlowRunner` / `FlowContext::run_task`.
- **Storage Migration #2**: Added `state_data_ref`, atomic task `attempt` updates, `find_completed_task_by_cache_key`, and `LogRepo` batch writes across SQLite and PostgreSQL.
- **CLI**: Added `rustflow server start [--config <path>] [--host <ip>] [--port <port>]`.

## M2 Deliverables

- **Storage (`DeploymentRepo` & `WorkerRepo`)**: Full SQLite and PostgreSQL implementations with deployment schedule round-tripping, worker registration/heartbeat tracking, and stale worker detection (conformance suite expanded to **9 scenarios**).
- **`rustflow-services`**: Pure schedule evaluator (`croner 5.1`, `chrono-tz 0.10`, `rrule 0.14`, anchored `Interval`), idempotent `SchedulerService`, and `LeaseReaperService` (reclaims expired TTL leases and marks stale workers offline).
- **`rustflow-server` Extensions**: Added `WorkerService` gRPC server with Hybrid Push+Pull `StreamWork` (`WorkNotifyHub`), `report_infra_event` crash handling, REST routes (`/api/v1/work-pools`, `/api/v1/work-pools/{id}/workers`, `/api/v1/deployments`, `/api/v1/deployments/{id}/run`), and background scheduler/reaper lifecycle management.
- **`rustflow-worker` & CLI**: Pluggable `InfraDriver` trait, MiniJinja `base_job_template` renderer, `ProcessDriver`, `RustflowWorker` with heartbeat & concurrency semaphore, and `rustflow worker start`.
- **`rustflow-sdk-python` (`PyO3 0.30` + `maturin`)**: Thin Rust-backed Python SDK (`abi3-py311`) with GIL-releasing `py.detach`, `@flow`/`@task` decorators, `CachedResult`, `get_run_logger()`, retry/concurrency/lease-guard support, and seamless attachment to Worker-spawned `RUSTFLOW_FLOW_RUN_ID`.

## M3 Deliverables

- **Storage (`EventRepo` & `AutomationRepo`)**: Dual SQLite and PostgreSQL implementations with dynamic `sea-query` event filtering (including literal `LIKE` escaping), automation rules, and durable `automation_buckets` with atomic `mark_bucket_triggered` CAS semantics (conformance suite expanded to **10 scenarios**).
- **`rustflow-messaging`**: Dyn-compatible `EventBroker` trait with `InMemoryBroker` (default), `RedisStreamsBroker` (`XADD`/`XREVRANGE`/`XREAD`, race-free subscriber tail capture, live Redis 7 test), and feature-gated `NatsBroker` (JetStream, `--features nats`).
- **`rustflow-events`**: Durable `EventIngestor`, `ActionExecutor` (`TriggerDeployment`, `CancelFlowRun`, real HTTP `Webhook`, `LogAlert`), and `AutomationEngine` supporting sliding-window **Reactive** triggers and `DelayQueue`-backed **Proactive** SLA timers with crash recovery via `recover_pending_buckets()`.
- **`rustflow-server` Observability, Events & Web UI**: Single-port `EventService` gRPC (`IngestEvents` / `SubscribeEvents`), `POST /webhooks/{slug}`, `GET /api/v1/events`, `GET /api/v1/events/stream` (SSE), `GET/POST /api/v1/automations`, `GET /metrics` (Prometheus text exposition), `GET /api/v1/stats`, and zero-CDN embedded dark-mode Web UI (`GET /`).
- **`rustflow-worker` & CLI**: Added `DockerDriver` via `bollard 0.22` (MiniJinja `image` & `network_mode` rendering, bounded stdout/stderr log capture, guaranteed container cleanup), `--driver process|docker` and `--default-image` flags on `rustflow worker start`, and `open_broker(&cfg.messaging)` wiring in `rustflow server start`.

## M4 Deliverables (`v0.1.0` Release Readiness)

- **Graceful Stream Shutdown**: Coordinated `CancellationToken` shutdown threaded into SSE (`GET /api/v1/events/stream`), `EventService::SubscribeEvents`, `WorkerService::StreamWork`, and `OrchestrationService::SubscribeSignals`, verified by live E2E test.
- **HTTPS / TLS Outbound Webhooks**: `DefaultActionExecutor` now supports `https://` webhooks via `rustls` (`ring` + `webpki-roots`) alongside `http://`, with unit tests covering TLS config init, scheme validation, and HTTP status handling.
- **Kubernetes Driver (`--features kubernetes`)**: Added `KubernetesDriver` (`kube 5.3` + `k8s-openapi 0.29`) with MiniJinja `namespace`/`service_account` rendering, `build_job_manifest`, `evaluate_job_status`, pod log tailing, cleanup deletion, and CLI `--driver kubernetes` / `--namespace` flags.
- **NATS JetStream Integration Test**: Added live test in `crates/rustflow-messaging/tests/nats_integration.rs` and wired into `.github/workflows/ci.yml`.
- **Benchmarks**: Added `criterion` micro-benchmarks (`rustflow-orchestration`, `rustflow-services`) and end-to-end async benchmark CLI `rustflow-bench` (real measured results in [docs/benchmarks.md](docs/benchmarks.md)).
- **Open-Source Packaging**: Multi-stage `Dockerfile`, updated `docker-compose.yml`, `LICENSE-MIT`, `LICENSE-APACHE`, [docs/architecture.md](docs/architecture.md), [docs/deployment.md](docs/deployment.md), [CHANGELOG.md](CHANGELOG.md), [CONTRIBUTING.md](CONTRIBUTING.md), and cross-platform [release.yml](.github/workflows/release.yml).

## Quickstart

### Build & Run Unit, Property, SQLite Conformance, and E2E Tests

```bash
cargo test --workspace
```

### Run PostgreSQL 17 Conformance Tests

```bash
docker compose up -d postgres
RUSTFLOW_TEST_POSTGRES_URL=postgres://rustflow:rustflow@127.0.0.1:5432/rustflow_test \
  cargo test -p rustflow-storage --test conformance postgres_conformance -- --ignored --nocapture
```

### CLI Usage

```bash
cargo run -p rustflow-cli -- init-config --output rustflow.toml
cargo run -p rustflow-cli -- db migrate --config rustflow.toml
cargo run -p rustflow-cli -- server start --config rustflow.toml
cargo run -p rustflow-cli -- worker start --pool py-process --api-url http://127.0.0.1:4200
cargo run -p rustflow-cli -- worker start --pool docker-pool --driver docker --default-image python:3.12-slim --api-url http://127.0.0.1:4200
```

### Run Live Redis Streams & Docker Driver Tests

```bash
RUSTFLOW_TEST_REDIS_URL=redis://127.0.0.1:6379 \
  cargo test -p rustflow-messaging --test redis_integration -- --ignored --nocapture
cargo test -p rustflow-worker --test docker_driver -- --ignored --nocapture
```

### Python SDK Quickstart & E2E Tests

```bash
cargo build -p rustflow-cli
cd crates/rustflow-sdk-python
uv venv --python 3.12 .venv
uv pip install --python .venv/Scripts/python.exe maturin pytest
maturin develop
pytest -v
```

```python
from rustflow import flow, task, get_run_logger

@task(retries=2, retry_delay_seconds=0.5, cache_key="daily-v1")
def extract():
    get_run_logger().info("extracting data")
    return {"rows": 42}

@flow(name="daily-etl", namespace="analytics")
def pipeline():
    return extract()
```

## Roadmap

- **M0 (Done)**: Workspace foundation, Protobuf contracts, config system, dual-engine SQLite/PostgreSQL storage & conformance suite.
- **M1 (Done)**: `rustflow-orchestration` rule pipeline, single-port gRPC/HTTP server, `rustflow-sdk-core` & `rustflow-sdk-rust`, full E2E closure.
- **M2 (Done)**: Deployments, Scheduler (Cron/Interval/RRule), LeaseReaper, `WorkerService` Hybrid Push+Pull, `ProcessDriver` Worker, and PyO3 Python SDK.
- **M3 (Done)**: EventBus (InMemory + Redis Streams + optional NATS), Reactive/Proactive Automations with crash recovery, `EventService` gRPC, Webhooks, SSE, Prometheus `/metrics`, embedded Web UI, and `DockerDriver`.
- **M4 (Done)**: Graceful stream shutdown, HTTPS webhooks, `KubernetesDriver`, NATS integration test, `criterion` & `rustflow-bench` benchmarks, Docker packaging, documentation, and `v0.1.0` release workflow.

## Documentation

- [Architecture](docs/architecture.md)
- [Deployment Guide](docs/deployment.md)
- [Benchmarks](docs/benchmarks.md)
- [Changelog](CHANGELOG.md)
- [Contributing](CONTRIBUTING.md)

## License

Dual-licensed under [Apache-2.0](LICENSE-APACHE) OR [MIT](LICENSE-MIT).
