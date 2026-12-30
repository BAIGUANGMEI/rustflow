# Changelog

All notable changes to `rustflow` are documented here (matching repository `CHANGELOG.md`).

## [0.1.0] — 2026-12-30

### M7 — P2 Security Governance, Artifacts, DAG Topology, Live Logs, Typed Blocks & CLI
- **Core, Proto & Dual-Engine Storage (`0005` migrations)**: Added `task_runs.upstream_task_run_ids(_json)` (proto fields + SQLite/PostgreSQL), `artifacts`, `block_types`, `blocks`, `workspaces` (seeded `default`), `api_keys` (SHA-256 hashed), `audit_logs`, `LogRepo::query_logs` (escaped `LIKE`), and `AutomationRepo::delete_automation` with conformance coverage.
- **Server `LogHub`, RBAC, Basic Auth & Governance**: Added broadcast `LogHub` + `GET/POST /api/v1/logs` + live SSE `GET /api/v1/logs/stream`; upgraded `ApiAuth` with `Admin`/`Operator`/`Viewer` RBAC, static `scoped_keys`, HTTP `basic_auth`, dynamic DB `api_keys` (`rf_*`), `X-Rustflow-Workspace` enforcement, and automatic `audit_logs` recording while keeping open-admin local mode transparent.
- **Artifacts, Typed Blocks & Automation Delete**: Added `builtin_block_types()` (`secret-credential`, `postgres-connector`, `aws-credentials`, `slack-webhook`, `s3-bucket`, `http-webhook`), schema validation + AES-256-GCM secret-field encryption + response masking, `/api/v1/artifacts*`, `/api/v1/block-types`, `/api/v1/blocks*`, and `DELETE /api/v1/automations/{id}`.
- **Python SDK & Management CLI**: Added `wait_for=` and automatic recursive `upstream_task_run_ids` capture in `.submit()`, `create_markdown_artifact`/`create_table_artifact`/`create_link_artifact`/`create_progress_artifact`/`list_artifacts`, typed `Block` classes (`SecretCredential`, `PostgresConnector`, `AwsCredentials`, `SlackWebhook`, `S3Bucket`), CLI `profiles.json`, `--workspace`, `run logs --follow`, `artifact`, `block`, `automation`, `auth`, `audit`, and `profile` subcommands.
- **Web UI Workbench**: Added global **Logs** (`#logs`), **Blocks** (`#blocks`), and **Access & Audit** (`#access`) views; upgraded Run Inspector drawer with **Gantt / DAG** SVG topology toggle, **Artifacts** renderer, task-filtered live SSE log streaming, and Workspace selector in the Auth modal.

### M6 — P1 Scheduling, Queues & Runtime Control Parity
- **Work Queues**: Added `work_queues` table (`0004` SQLite/PostgreSQL migrations), `WorkQueueRepo`, `GET/POST /api/v1/work-pools/{id}/queues`, `GET/DELETE /api/v1/work-queues/{id}`, priority-ordered atomic claiming with queue-level `concurrency_limit` & `paused` skipping (zero head-of-line blocking), and `work-queue` CLI subcommands.
- **Rate-Limit Decay**: Implemented fractional token-bucket `slot_decay_per_second` decay in both SQLite and PostgreSQL `LeaseRepo` with live decayed `active_slots` reporting.
- **JSON Schema Validation**: Added zero-dependency `rustflow_core::schema` validator (`$defs`/`$ref`, `anyOf`/`oneOf`/`allOf`, `enum`/`const`, bounds, lengths, arrays, `additionalProperties`) enforced server-side on deployment trigger & backfill; upgraded Python `build_parameter_schema` and Web UI dynamic forms.
- **Deployment Concurrency & Multi-Schedules**: Added `concurrency_limit`, `collision_strategy` (`enqueue` | `cancel_new` | `cancel_old`), `schedules: Vec<Schedule>`, `DELETE /api/v1/deployments/{id}`, scheduler/trigger/backfill enforcement, `flow.serve(...)` options, and CLI commands.

### M5 — Prefect Parity Essentials
- **Storage & Atomic Buckets**: Added `0003` migrations for `deployments.parameter_schema` and `variables` table, plus atomic SQL `increment_or_reset_reactive_bucket`.
- **Security & Multi-Active Controls**: Optional constant-time Bearer / `x-api-key` / `?api_key=` auth (`server.api_keys`), AES-256-GCM secret encryption (`server.secret_key`), `ServerRole` (`all` / `api` / `background` + `--role`), cross-node cancellation relay, and `WorkPool.paused` enforcement.
- **Backfill & Variables API**: `POST /api/v1/deployments/{id}/backfill`, `/api/v1/variables`, `root_flow_run_id` filter, updated OpenAPI 3.1.0 & `/docs`.
- **Python SDK Upgrades**: `async def` `@flow`/`@task`, `.submit()` / `.map()`, nested subflows, `LocalResultStore` / `S3ResultStore`, variables helpers, `build_parameter_schema`, and `flow.serve(...)`.
- **Management CLI & Workbench UI**: Added `flow`, `run`, `deployment`, `work-pool`, `concurrency`, and `variable` CLI commands; upgraded Web UI with API Key prompt, Variables & Secrets view, schema-driven trigger forms, Backfill modal, and Subflows drill-down.

### M4 — Production Hardening, Kubernetes Driver, Benchmarks & Release Readiness
- Coordinated `CancellationToken` graceful shutdown across SSE and gRPC streams.
- HTTPS/TLS outbound webhooks via `rustls` (`ring` + `webpki-roots`).
- Feature-gated `KubernetesDriver` (`kube 5.3` + `k8s-openapi 0.29`).
- Live NATS JetStream integration test, `criterion` micro-benchmarks, and `rustflow-bench` CLI.
- Multi-stage `Dockerfile`, `docker-compose.yml`, dual licenses (`Apache-2.0 OR MIT`), and `.github/workflows/release.yml`.

### M3 — Events, Automations, Observability UI & Docker Driver
- Pluggable `EventBroker` (`InMemoryBroker`, `RedisStreamsBroker`, optional `NatsBroker`).
- Durable `EventIngestor`, reactive sliding-window triggers, proactive `DelayQueue` SLA timers with crash recovery.
- `EventService` gRPC, `POST /webhooks/{slug}`, SSE `/api/v1/events/stream`, Prometheus `/metrics`, zero-CDN embedded Web UI, and `DockerDriver` (`bollard 0.22`).

### M2 — Scheduling, Workers & Python SDK
- Cron (`croner` + `chrono-tz`), anchored Interval, and RFC 5545 RRule evaluator, idempotent `SchedulerService`, and `LeaseReaperService`.
- Hybrid Push+Pull `WorkerService` consumer, MiniJinja template renderer, and `ProcessDriver`.
- PyO3 0.30 (`abi3-py311`) Python SDK with `@flow`, `@task`, `CachedResult`, and `get_run_logger()`.

### M1 — Orchestration Engine, Control Plane & Rust SDK
- Pure I/O-free `RulePipeline` verified with `proptest`.
- Single-port Axum 0.8 + Tonic 0.14 (`h2c`) server, CAS transitions, live `SignalHub` cancellation streaming.
- `rustflow-sdk-core` & `rustflow-sdk-rust`.

### M0 — Foundation & Dual-Engine Storage
- Rust Edition 2024 workspace with `unsafe_code = "forbid"`, UUIDv7 IDs, `figment` config, vendored `protoc` contracts, and dual SQLite WAL / PostgreSQL backends with shared conformance suite.
