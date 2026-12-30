# Getting Started

**rustflow** is an open-source, dynamic workflow orchestration engine written in Rust (`edition = "2024"`, `unsafe_code = "forbid"`). It removes static DAG compilation constraints and avoids heavy multi-service prerequisites:

- **Local Development**: One `rustflow` binary + SQLite WAL file launches the full control plane, scheduler, automation engine, gRPC API, and embedded Web UI in seconds.
- **Production Clusters**: Switch seamlessly via TOML config or `RUSTFLOW_*` environment variables to PostgreSQL 17 and Redis Streams / NATS JetStream, executing workloads on Process, Docker, or Kubernetes workers.
- **Cross-Language Ergonomics**: State machine rules, leases, log batching, and concurrency control live in Rust, while Python developers enjoy GIL-releasing `@flow` / `@task` decorators powered by `PyO3`.

## Core Capabilities

| Capability | Details |
| --- | --- |
| **Single Binary, Single Port** | Serves gRPC (`OrchestrationService`, `WorkerService`, `EventService` over `h2c`), HTTP/JSON REST, SSE streams, Prometheus `/metrics`, OpenAPI `/docs`, and the embedded Web UI on one TCP port |
| **Dual Storage Engines** | **SQLite WAL** (physical single-writer + concurrent read-only pool split) and **PostgreSQL 17** (native `UUID`/`JSONB`/`TIMESTAMPTZ` + `FOR UPDATE SKIP LOCKED`), sharing a 10-scenario conformance suite |
| **Sub-Microsecond Rule Pipeline** | Pure, I/O-free `RulePipeline` enforcing terminal-state guards, cancellation propagation, cache hits, concurrency gates, and exponential retry backoff—verified with `proptest` |
| **Hybrid Push+Pull Workers** | Low-latency `WorkNotifyHub` push notifications with 250 ms pull fallback, MiniJinja `base_job_template` rendering, and pluggable **Process**, **Docker**, and **Kubernetes** (`--features kubernetes`) drivers |
| **Event-Driven Automations** | Durable-before-fanout `EventIngestor`; sliding-window **Reactive** triggers and `DelayQueue`-backed **Proactive** SLA timers with crash recovery |
| **Governance & Parity (M5–M7)** | Priority work queues, `slot_decay_per_second` decay, JSON Schema validation, multi-schedules, collision strategies, **Artifacts**, **Task DAG topology**, global & live SSE **Logs**, typed encrypted **Blocks**, **RBAC / Basic Auth / DB API Keys / Workspaces / Audit Logs**, and CLI **profiles** |

## Embedded Web UI

Start the server and open `http://127.0.0.1:4200/` for the zero-CDN **Orchestration Workbench** (Dark/Light themes and EN / 中文 switcher):

- **Monitor**: Overview Dashboard, Flow Runs (with **Gantt / DAG** SVG topology toggle, **Artifacts** renderer, and task-filtered live SSE logs), Event Stream, and **Global Logs**.
- **Operate**: Flows & Deployments, Work Pools & Queues, Concurrency, Automations, **Blocks** (typed encrypted connectors), Variables & Secrets, and **Access & Audit** (API keys, workspaces, and audit logs).

![rustflow embedded Web UI Overview dashboard](/assets/webui-dashboard.png)

![rustflow Slide-Over Run Inspector with Task Gantt timeline](/assets/webui-inspector.png)

## Verification & Known Boundaries

- **10-Scenario Dual-Backend Conformance**: Verified on SQLite `:memory:`, SQLite file WAL, and PostgreSQL 17.
- **Live Infrastructure Integration**: Passed against Redis 7 Streams, NATS 2 JetStream, Docker (`python:3.12-slim`), and PyO3 Python SDK E2E tests.
- **Known Gaps**: `KubernetesDriver` is verified by compilation, template rendering, `build_job_manifest`, and status evaluation unit tests (not yet run against a live K8s cluster); HTTPS webhook delivery is verified for `rustls` config initialization, scheme validation, and local HTTP round-trips (not yet tested against a live trusted-certificate HTTPS receiver).

## Next Steps

- Follow the [Quickstart](/guide/quickstart) to start a server and run your first flow.
- Explore the [Interactive Demo](/demo) directly in your browser without installing anything.
- Review [Architecture](/guide/architecture) and [API Reference](/api/reference).
