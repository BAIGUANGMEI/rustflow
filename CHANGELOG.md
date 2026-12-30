# Changelog

All notable changes to `rustflow` are documented in this file.

## [0.1.0] - 2026-12-30

### Added
- **M0 — Foundation & Dual-Engine Storage**:
  - Rust Edition 2024 workspace with `unsafe_code = "forbid"` and strict clippy lints.
  - `rustflow-core`: monotonic UUIDv7 IDs, microsecond-normalized UTC timestamps, state machine types, and layered `figment` config.
  - `rustflow-proto`: Protobuf/gRPC contracts (`OrchestrationService`, `WorkerService`, `EventService`) compiled via vendored `protoc`.
  - `rustflow-storage`: Dual SQLite (WAL read/write pool split) and PostgreSQL (`FOR UPDATE SKIP LOCKED`, `JSONB`, `TIMESTAMPTZ`) backends with `sea-query` dynamic filtering and shared conformance suite.
  - `rustflow-cli`: `init-config`, `db migrate`, `db status`, `version`.
- **M1 — Orchestration Engine, Control Plane & Rust SDK**:
  - `rustflow-orchestration`: pure I/O-free `RulePipeline` (`TerminalStateGuardRule`, `CancellationPropagatorRule`, `CacheLookupRule`, `ConcurrencyGateRule`, `RetryPolicyRule`) verified with `proptest`.
  - `rustflow-server`: single-port Axum 0.8 + Tonic 0.14 (`h2c`) server, optimistic CAS state transitions, lease rollback, live `SignalHub` cancellation streaming, and REST inspection/control routes.
  - `rustflow-sdk-core` & `rustflow-sdk-rust`: gRPC client with retry backoff, `LeaseGuard`, `LogBatcher`, and `FlowRunner`.
- **M2 — Scheduling, Workers & Python SDK**:
  - `rustflow-services`: Cron (`croner` + `chrono-tz`), anchored Interval, and RFC 5545 RRule evaluator, idempotent `SchedulerService`, and `LeaseReaperService`.
  - `rustflow-worker`: Hybrid Push+Pull `WorkerService` consumer, MiniJinja `base_job_template` renderer, and `ProcessDriver`.
  - `rustflow-sdk-python`: PyO3 0.30 (`abi3-py311`) GIL-releasing Python SDK with `@flow`, `@task`, `CachedResult`, and `get_run_logger()`.
- **M3 — Events, Automations, Observability UI & Docker Driver**:
  - `rustflow-messaging`: pluggable `EventBroker` (`InMemoryBroker`, `RedisStreamsBroker`, optional `NatsBroker` JetStream).
  - `rustflow-events`: durable `EventIngestor`, `ActionExecutor`, reactive sliding-window triggers, and proactive `DelayQueue` SLA timers with crash recovery.
  - `rustflow-server`: `EventService` gRPC, `POST /webhooks/{slug}`, `GET /api/v1/events`, SSE `GET /api/v1/events/stream`, `GET/POST /api/v1/automations`, Prometheus `GET /metrics`, `GET /api/v1/stats`, and zero-CDN embedded dark-mode Web UI.
  - `DockerDriver` (`bollard 0.22`) with log tail capture and forced container cleanup.
- **M4 — Production Hardening, Kubernetes Driver, Benchmarks & Release Readiness**:
  - Coordinated `CancellationToken` graceful shutdown across SSE, `SubscribeEvents`, `StreamWork`, and `SubscribeSignals`.
  - HTTPS/TLS outbound webhook support in `DefaultActionExecutor` via `rustls` (`ring` + `webpki-roots`).
  - `KubernetesDriver` (feature-gated `kubernetes`, `kube 5.3` + `k8s-openapi 0.29`) with MiniJinja `namespace` and `service_account` rendering, `build_job_manifest`, `evaluate_job_status`, and CLI `--driver kubernetes` / `--namespace`.
  - Live NATS JetStream integration test (`crates/rustflow-messaging/tests/nats_integration.rs`).
  - `criterion` micro-benchmarks (`rustflow-orchestration`, `rustflow-services`) and end-to-end `rustflow-bench` CLI measuring throughput and `p50`/`p95`/`p99` latencies.
  - Multi-stage `Dockerfile`, updated `docker-compose.yml`, `LICENSE-MIT`, `LICENSE-APACHE`, `docs/` (`architecture.md`, `deployment.md`, `benchmarks.md`), `CONTRIBUTING.md`, and `.github/workflows/release.yml`.
