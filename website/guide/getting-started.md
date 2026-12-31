# Getting Started

**rustflow** is an open-source, dynamic workflow orchestration engine written in Rust (`edition = "2024"`, `unsafe_code = "forbid"`). It removes static DAG compilation constraints and avoids heavy multi-service prerequisites:

- **Local Development**: One `rustflow` binary + SQLite WAL file launches the full control plane, scheduler, automation engine, gRPC API, and embedded Web UI in seconds.
- **Production Clusters**: Switch seamlessly via TOML config or `RUSTFLOW_*` environment variables to PostgreSQL 17 and Redis Streams / NATS JetStream, executing workloads on Process, Docker, or Kubernetes workers.
- **Cross-Language Ergonomics**: State machine rules, leases, log batching, and concurrency control live in Rust, while Python developers enjoy GIL-releasing `@flow` / `@task` decorators powered by `PyO3`.

## Core Capabilities

| Capability | Details |
| --- | --- |
| **Single Binary, Single Port** | Serves gRPC (`OrchestrationService`, `WorkerService`, `EventService` over `h2c`), HTTP/JSON REST, SSE streams, Prometheus `/metrics`, OpenAPI `/docs`, and the embedded Web UI on one TCP port |
| **Dual Storage Engines** | **SQLite WAL** (physical single-writer + concurrent read-only pool split) and **PostgreSQL 17** (native `UUID`/`JSONB`/`TIMESTAMPTZ` + `FOR UPDATE SKIP LOCKED`), sharing a 19-scenario conformance suite across 15 repository traits |
| **Sub-Microsecond Rule Pipeline** | Pure, I/O-free `RulePipeline` enforcing terminal-state guards, cancellation propagation, cache hits, concurrency gates, and exponential retry backoff—verified with `proptest` |
| **Hybrid Push+Pull Workers** | Low-latency `WorkNotifyHub` push notifications with 250 ms pull fallback, MiniJinja `base_job_template` rendering, and pluggable **Process**, **Docker**, and **Kubernetes** (`--features kubernetes`) drivers |
| **Event-Driven Automations** | Durable-before-fanout `EventIngestor`; sliding-window **Reactive** triggers and `DelayQueue`-backed **Proactive** SLA timers with crash recovery |
| **Governance, Resilience & Python Closed Loop (M5–M11)** | Priority work queues, `slot_decay_per_second` decay, JSON Schema validation, multi-schedules, collision strategies, restart resilience (`misfire_policy`, late-run expiration, orphan recovery, `--drain-timeout-secs` graceful drain), `flow.deploy()`, atomic `flow.serve()`, `python -m rustflow execute`, `pull_steps`, live worker `stdout`/`stderr` streaming, **Artifacts**, interactive **Task DAG**, global SSE **Logs**, typed encrypted **Blocks**, **RBAC / Basic Auth / DB API Keys / Workspaces / Audit Logs**, CLI **profiles**, and embedded **React 19 Workbench** |

## Embedded Web UI

Start the server and open `http://127.0.0.1:4200/` for the zero-CDN **Orchestration Workbench**—built with **React 19 + TypeScript + Vite 6 + Tailwind v4 + TanStack Query v5 + `@xyflow/react`** under `web/` and embedded directly inside the single binary (pure `cargo build` requires no Node; includes Dark/Light themes, **EN / 中文** switcher, and `Ctrl/Cmd+K` Command Palette):

- **Monitor**: Overview Dashboard (time-window throughput, configurable display timezone switcher, state donut, upcoming scheduled runs, pool health with `draining`/`offline` status), Flow Runs (`Active` / `Upcoming` / `Past` phase grouping, multi-facet filters, bulk cancel, expandable Run Inspector with interactive **Task DAG**, Gantt, Follow Tail live logs, and safe GFM Markdown **Artifacts**), top-level **Artifacts Gallery**, **Global Logs**, and Event Stream.
- **Operate**: Flows & Deployments (multi-schedules, live **Next 5 Scheduled Runs Preview**, visual **`Pull Steps`** builder), Work Pools & Queues, Concurrency, Automations (visual Trigger/Action builder + presets), **Blocks**, Variables & Secrets, and **Access & Audit** (with Open / Bearer / Basic Auth modal).

### Serving the workbench behind a proxy

Forward `/`, `/assets/*` and `/docs` to the same server version. The workbench loads additional scripts when you open a view, inspect a task graph or display Markdown. If a tab was open during an upgrade and a script is unavailable, save any edits before reloading that tab.

Honor `Vary: Accept-Encoding` and pass through `ETag` and `If-None-Match`. The server can serve precompressed gzip files. Only the versioned `/assets/chunk-*.js` scripts are immutable. Revalidate the HTML, `app.js` and `app.css` on each visit. Keep this cache policy separate from API calls, SSE and gRPC.

![rustflow embedded Web UI Overview dashboard](/assets/webui-dashboard.png)

![rustflow Slide-Over Run Inspector with Interactive Task DAG](/assets/webui-inspector.png)

## Verification & Known Boundaries

- **19-Scenario Dual-Backend Conformance**: Verified on SQLite `:memory:` and SQLite file WAL (PostgreSQL 17 harness runs in CI or locally via `--ignored` with `RUSTFLOW_TEST_POSTGRES_URL`).
- **Live Infrastructure Integration**: Passed against Redis 7 Streams, NATS 2 JetStream, Docker (`python:3.12-slim`), and PyO3 Python SDK E2E tests.
- **Known Gaps**: `KubernetesDriver` is verified by compilation, template rendering, `build_job_manifest`, and status evaluation unit tests (not yet run against a live K8s cluster); HTTPS webhook delivery is verified for `rustls` config initialization, scheme validation, and local HTTP round-trips (not yet tested against a live trusted-certificate HTTPS receiver).

## Next Steps

- Follow the [Quickstart](/guide/quickstart) to start a server and run your first flow.
- Explore the [Interactive Demo](/demo) directly in your browser without installing anything.
- Review [Architecture](/guide/architecture) and [API Reference](/api/reference).
