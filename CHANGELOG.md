# Changelog

All notable changes to `rustflow` are documented in this file.

## [0.1.0] - 2026-12-30

### Added
- **M6 — P1 Scheduling, Queues & Runtime Control Parity**:
  - **Work Queues**: Added `work_queues` table (`0004` SQLite/PostgreSQL migrations), `WorkQueueRepo`, `GET/POST /api/v1/work-pools/{id}/queues`, `GET/DELETE /api/v1/work-queues/{id}`, priority-ordered atomic claiming with queue-level `concurrency_limit` & `paused` skipping (zero head-of-line blocking), and `work-queue` CLI subcommands.
  - **Rate-Limit Decay**: Implemented fractional token-bucket `slot_decay_per_second` decay in both SQLite and PostgreSQL `LeaseRepo` (with live decayed `active_slots` reporting and non-bypassable `release_lease` / `reap_expired_leases` when decay > 0).
  - **JSON Schema Validation**: Added zero-dependency `rustflow_core::schema` validator (`$defs`/`$ref`, `anyOf`/`oneOf`/`allOf`, `enum`/`const`, bounds, lengths, arrays, `additionalProperties`) enforced server-side on deployment trigger & backfill with object parameter merging; upgraded Python `build_parameter_schema` (`Optional`, `Literal`, `Enum`, Pydantic `BaseModel`) and Web UI client-side validation + `<select>` enum controls.
  - **Deployment Concurrency & Multi-Schedules**: Added `concurrency_limit`, `collision_strategy` (`enqueue` | `cancel_new` | `cancel_old`), `schedules: Vec<Schedule>` (backward-compatible with `schedule`), `DELETE /api/v1/deployments/{id}`, scheduler + trigger + backfill enforcement, `flow.serve(...)` options, `deployment pause|resume|delete` CLI commands, and Web UI editors.
- **M5 — Prefect Parity Essentials (SDK Concurrency, `serve`, Auth/Multi-Active, Results/Secrets, Management CLI)**:
  - **Storage & Atomic Buckets**: Added `0003` migrations for `deployments.parameter_schema` and `variables` table (`VariableRepo` across SQLite & PostgreSQL), plus atomic SQL `increment_or_reset_reactive_bucket` eliminating multi-replica counter races.
  - **Security & Multi-Active Controls**: Optional constant-time Bearer / `x-api-key` / `?api_key=` auth on `/api/v1/*` and all gRPC services (`server.api_keys`), AES-256-GCM at-rest secret encryption (`server.secret_key` via `ring`), `ServerRole` (`all` / `api` / `background` + `--role` CLI), cross-node cancellation relay over `EventBroker`, and `WorkPool.paused` enforcement in `PollWork`/`StreamWork`.
  - **Backfill & Variables API**: Added `POST /api/v1/deployments/{id}/backfill`, `GET/POST /api/v1/variables`, `GET/DELETE /api/v1/variables/{key}`, `root_flow_run_id` filter on `GET /api/v1/flow-runs`, and updated OpenAPI 3.1.0 spec & `/docs`.
  - **Python SDK Upgrades**: Added `async def` `@flow`/`@task`, `.submit()` / `.map()` concurrent execution (`TaskFuture` with context propagation), nested subflow lineage (`root_flow_run_id` / `parent_task_run_id`), pluggable `LocalResultStore` / `S3ResultStore` automatic caching & hydration, `get_variable` / `set_variable` / `delete_variable`, `build_parameter_schema`, and `flow.serve(...)`.
  - **Management CLI & Workbench UI**: Added `flow`, `run`, `deployment` (`list`/`trigger`/`backfill`), `work-pool` (`list`/`create`/`pause`/`resume`), `concurrency`, and `variable` CLI commands with HTTP/HTTPS + Bearer auth; upgraded Web UI with API Key prompt, Variables & Secrets view, dynamic schema-driven trigger forms, Backfill modal, and Subflows drill-down.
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
