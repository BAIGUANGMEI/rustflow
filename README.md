<div align="center">

# rustflow

**A high-performance dynamic workflow orchestration engine built in Rust**

Inspired by Prefect's code-first ergonomics—engineered for both **single-binary SQLite out-of-the-box** and **PostgreSQL + Redis/NATS production clusters**

<p>
  <b>English</b> | <a href="README.zh-CN.md">简体中文</a>
</p>

<p>
  <img alt="Rust 1.95+" src="https://img.shields.io/badge/Rust-1.95%2B-orange?logo=rust&logoColor=white" />
  <img alt="Edition 2024" src="https://img.shields.io/badge/Edition-2024-blue" />
  <img alt="unsafe_code forbid" src="https://img.shields.io/badge/unsafe__code-forbid-success" />
  <img alt="Release v0.6.6" src="https://img.shields.io/badge/version-v0.6.6-informational" />
  <img alt="License" src="https://img.shields.io/badge/license-Apache--2.0%20OR%20MIT-green" />
</p>

<p>
  <a href="#features">Features</a> ·
  <a href="#embedded-web-ui">Web UI</a> ·
  <a href="#architecture">Architecture</a> ·
  <a href="#quickstart">Quickstart</a> ·
  <a href="#performance--benchmarks">Benchmarks</a> ·
  <a href="https://baiguangmei.github.io/rustflow/">Docs Site</a> ·
  <a href="#documentation">Docs</a>
</p>

</div>

---

## Overview

**rustflow** is an open-source workflow orchestration engine for data engineering, ML pipelines, and distributed task execution. It removes static DAG compilation constraints and avoids heavy multi-service prerequisites:

- **Local Development**: One `rustflow` binary + SQLite WAL file launches the full control plane, scheduler, automation engine, gRPC API, and Web UI in seconds.
- **Production Clusters**: Switch seamlessly via config or `RUSTFLOW_*` env vars to PostgreSQL 17 and Redis Streams / NATS JetStream, executing workloads on Process, Docker, or Kubernetes workers.
- **Cross-Language Ergonomics**: State machine rules, leases, log batching, and concurrency control live in Rust, while Python developers enjoy GIL-releasing `@flow` / `@task` decorators powered by `PyO3`.

## Features

| Capability | Details |
| --- | --- |
| **Single Binary, Single Port** | Serves gRPC (`OrchestrationService`, `WorkerService`, `EventService` over `h2c`), HTTP/JSON REST, SSE streams, Prometheus `/metrics`, OpenAPI `/docs`, and the embedded Web UI on one TCP port |
| **Dual Storage Engines** | **SQLite WAL** (physical single-writer + concurrent read-only pool split) and **PostgreSQL 17** (native `UUID`/`JSONB`/`TIMESTAMPTZ` + `FOR UPDATE SKIP LOCKED`), sharing a 19-scenario conformance suite |
| **Sub-Microsecond Rule Pipeline** | Pure, I/O-free `RulePipeline` enforcing terminal-state guards, cancellation propagation, cache hits, concurrency gates, and exponential retry backoff—verified with `proptest` |
| **Scheduling, Queues & Decay** | Cron (`chrono-tz`), anchored Interval, and RRule schedules; multi-schedule deployments with `concurrency_limit`, collision strategies (`enqueue` / `cancel_new` / `cancel_old`), `misfire_policy` (`skip` / `catch_up_latest` / `catch_up_all`), and late-run expiration; priority **Work Queues**; fractional token-bucket `slot_decay_per_second`; JSON Schema parameter validation |
| **Python Closed Loop (M8–M9)** | PyO3 `flow.deploy()` (no daemon required), atomic concurrent `flow.serve()`, `python -m rustflow execute`, declarative `pull_steps` (`git_clone`, `s3_pull`, `http_archive`, `set_working_directory`), and real-time Worker child `stdout`/`stderr` log streaming over gRPC `StreamLogs` |
| **Hybrid Push+Pull Workers** | Low-latency `WorkNotifyHub` push notifications with 250 ms pull fallback, live cancel-signal termination, worker session tracking & orphan run recovery, graceful drain (`--drain-timeout-secs`), MiniJinja `base_job_template` rendering, and pluggable **Process**, **Docker**, and **Kubernetes** (`--features kubernetes`) drivers |
| **Event-Driven Automations** | Durable-before-fanout `EventIngestor`; sliding-window **Reactive** triggers and `DelayQueue`-backed **Proactive** SLA timers with crash recovery, firing deployments, cancellations, HTTP/HTTPS webhooks, or log alerts |
| **Governance & Observability** | **Artifacts** (`markdown`, `table`, `link`, `progress`, `json`), interactive **Task DAG** topology, global live SSE **Logs**, typed AES-256-GCM encrypted **Blocks** & **Variables**, **RBAC** (`Admin`/`Operator`/`Viewer`), Basic Auth / scoped DB API keys, **Workspaces**, and **Audit Logs** |
| **Graceful Shutdown & Safety** | Shared `CancellationToken` drains SSE, gRPC streams, and background services cleanly; outbound HTTPS webhooks use `rustls` + `webpki-roots`; workspace enforces `unsafe_code = "forbid"` |

## Embedded Web UI

Start the server and open `http://127.0.0.1:4200/` for the zero-CDN **Orchestration Workbench**—built with **React 19 + TypeScript + Vite 6 + Tailwind CSS v4 + TanStack Query v5 + `@xyflow/react`** under `web/` and embedded directly into the single binary (pure `cargo build` requires no Node toolchain; includes Dark/Light themes, **EN / 中文** switcher, and `Ctrl/Cmd+K` Command Palette):

![rustflow embedded Web UI Overview dashboard](docs/assets/webui-dashboard.png)

![rustflow Slide-Over Run Inspector with Interactive Task DAG](docs/assets/webui-inspector.png)

- **12 Views, Zero-Flicker Data Layer**: View-scoped TanStack Query fetching with `keepPreviousData` and fetch-based SSE (`Bearer`, `Basic Auth`, and `X-Rustflow-Workspace` headers) across Monitor (`Overview`, `Flow Runs`, `Artifacts`, `Global Logs`, `Event Stream`) and Operate (`Flows & Deployments`, `Work Pools`, `Concurrency`, `Automations`, `Blocks`, `Variables & Secrets`, `Access & Audit`).
- **Overview & Flow Runs**: Time-window selector (`1H / 6H / 24H / 7D / ALL`), configurable display **timezone switcher** (`Local` / `UTC` / IANA), stacked execution throughput chart, clickable **State Distribution Donut**, **Run Duration Timeline**, **Upcoming Scheduled Runs** (`GET /api/v1/deployments/upcoming`), pool health summary (with `draining` / `offline` worker badges), and Flow Runs **Active / Upcoming / Past** phase grouping, multi-facet filtering (`Flow`, `Deployment`, `Work Pool`, cascaded `Work Queue`), and **multi-select bulk cancel**.
- **Run Inspector & Interactive DAG**: Expandable slide-over drawer featuring an interactive `@xyflow/react` **Task DAG** (pan/zoom, fullscreen, `LR`/`TB` layout toggle, upstream/downstream lineage highlight, MiniMap for ≥8 nodes), **Task Gantt**, **Follow Tail Log Console**, safe GFM **Markdown/Table/Link/Progress/JSON Artifacts** (`marked` + `DOMPurify`), state transition deltas, and subflows.
- **Visual Builders & Access Control**: Top-level **Artifacts Gallery**; Deployment modal with **visual `Pull Steps` builder**, **misfire/recovery policies**, and live **Next 5 Scheduled Runs Preview** (`POST /api/v1/schedules/preview`); **visual Automation Trigger/Action builder** with presets; Radix UI select/switch controls and schema-driven dynamic trigger forms; and **Open / API Key (Bearer) / Basic Auth** modal alongside Workspaces, API Keys, and Audit Logs.

## Architecture

```mermaid
flowchart LR
    subgraph Clients["Clients & Event Sources"]
        PY["Python SDK (PyO3)"]
        RS["Rust SDK"]
        WH["HTTP / HTTPS Webhooks"]
        UI["Browser Web UI (SSE)"]
    end

    subgraph Server["rustflow-server (Single-Port gRPC + HTTP)"]
        API["Axum HTTP + Tonic gRPC"]
        PIPE["RulePipeline (In-Memory)"]
        SCHED["Scheduler & LeaseReaper"]
        AUTO["AutomationEngine (DelayQueue)"]
        MET["Prometheus /metrics"]
    end

    subgraph Infra["Storage & Event Bus"]
        DB["SQLite WAL / PostgreSQL 17"]
        BUS["InMemory / Redis Streams / NATS"]
    end

    subgraph Workers["Workers (Hybrid Push + Pull)"]
        W1["ProcessDriver"]
        W2["DockerDriver"]
        W3["KubernetesDriver"]
    end

    PY --> API
    RS --> API
    WH --> API
    UI --> API
    API --> PIPE
    API --> DB
    API --> BUS
    API --> MET
    SCHED --> DB
    BUS --> AUTO
    AUTO --> DB
    AUTO --> WH
    API <--> W1
    API <--> W2
    API <--> W3
```

<details>
<summary><b>Expand Workspace Layout</b></summary>

```text
rustflow/
├── proto/rustflow/v1/          # Unified Protobuf / gRPC contracts
├── config/                     # Example configuration (rustflow.example.toml)
├── web/                        # React 19 + TS + Vite 6 + Tailwind v4 Workbench source
├── website/                    # Bilingual VitePress docs site & interactive browser sandbox
├── docs/                       # Architecture, deployment, benchmarks & visual assets
└── crates/
    ├── rustflow-core/          # Domain models, UUIDv7 IDs, state machine, figment config, JSON Schema
    ├── rustflow-proto/         # Tonic/Prost bindings (vendored protoc) + conversions
    ├── rustflow-storage/       # 15 repository traits + SQLite WAL & PostgreSQL backends
    ├── rustflow-orchestration/ # Pure RulePipeline + proptest invariants + criterion bench
    ├── rustflow-schedule/      # Cron, interval and RRULE parsing and occurrence calculation
    ├── rustflow-services/      # Cron/Interval/RRule scheduler + LeaseReaperService
    ├── rustflow-messaging/     # InMemory / Redis Streams / optional NATS JetStream broker
    ├── rustflow-events/        # EventIngestor, HTTP/HTTPS ActionExecutor, AutomationEngine
    ├── rustflow-worker/        # MiniJinja renderer, live log streaming + Process / Docker / K8s drivers
    ├── rustflow-server/        # Single-port Axum 0.8 + Tonic 0.14 + SSE + OpenAPI + embedded UI
    ├── rustflow-sdk-core/      # Shared gRPC client, LeaseGuard, LogBatcher
    ├── rustflow-sdk-rust/      # Async Rust SDK (FlowRunner / FlowContext / TaskContext)
    ├── rustflow-sdk-python/    # PyO3 0.30 + maturin Python SDK (@flow / @task / deploy / pull)
    ├── rustflow-bench/         # End-to-end throughput & p50/p95/p99 latency benchmark CLI
    └── rustflow-cli/           # Single binary (init-config / db / server / worker / full admin CLI)
```

</details>

## Quickstart

### 1. Install & Run Single-Binary Local Mode (SQLite WAL)

Download a pre-built `v0.6.6` single binary from [GitHub Releases](https://github.com/BAIGUANGMEI/rustflow/releases/tag/v0.6.6) (bundles the embedded Web UI, SQLite/PostgreSQL, Redis/NATS, and Process/Docker/Kubernetes drivers—zero external dependencies):

**Linux (`x86_64`)**

```bash
VERSION=v0.6.6
TARGET=x86_64-unknown-linux-gnu
curl -fsSLO "https://github.com/BAIGUANGMEI/rustflow/releases/download/${VERSION}/rustflow-${VERSION}-${TARGET}.tar.gz"
curl -fsSLO "https://github.com/BAIGUANGMEI/rustflow/releases/download/${VERSION}/rustflow-${VERSION}-${TARGET}.tar.gz.sha256"
sha256sum -c "rustflow-${VERSION}-${TARGET}.tar.gz.sha256"
tar -xzf "rustflow-${VERSION}-${TARGET}.tar.gz"
sudo install -m 0755 rustflow /usr/local/bin/rustflow
```

**macOS (`aarch64` / Apple Silicon)**

```bash
VERSION=v0.6.6
TARGET=aarch64-apple-darwin
curl -fsSLO "https://github.com/BAIGUANGMEI/rustflow/releases/download/${VERSION}/rustflow-${VERSION}-${TARGET}.tar.gz"
curl -fsSLO "https://github.com/BAIGUANGMEI/rustflow/releases/download/${VERSION}/rustflow-${VERSION}-${TARGET}.tar.gz.sha256"
shasum -a 256 -c "rustflow-${VERSION}-${TARGET}.tar.gz.sha256"
tar -xzf "rustflow-${VERSION}-${TARGET}.tar.gz"
# If Gatekeeper flags the unsigned binary: xattr -d com.apple.quarantine ./rustflow
sudo install -m 0755 rustflow /usr/local/bin/rustflow
```

**Windows (`x64` / PowerShell)**

```powershell
$Version = "v0.6.6"
$Zip = "rustflow-$Version-x86_64-pc-windows-msvc.zip"
Invoke-WebRequest "https://github.com/BAIGUANGMEI/rustflow/releases/download/$Version/$Zip" -OutFile $Zip
Invoke-WebRequest "https://github.com/BAIGUANGMEI/rustflow/releases/download/$Version/$Zip.sha256" -OutFile "$Zip.sha256"
$Expected = (Get-Content "$Zip.sha256").Split(" ")[0].ToLower()
$Actual = (Get-FileHash $Zip -Algorithm SHA256).Hash.ToLower()
if ($Expected -ne $Actual) { throw "SHA256 mismatch: $Actual != $Expected" }
Expand-Archive -Path $Zip -DestinationPath "$HOME\.local\bin" -Force
# Add $HOME\.local\bin to PATH, then verify with: rustflow version
```

Start the server:

```bash
rustflow version
rustflow init-config --output rustflow.toml
rustflow db migrate --config rustflow.toml
rustflow server start --config rustflow.toml
```

<details>
<summary><b>Or build from source (Rust 1.95+)</b></summary>

```bash
cargo run -p rustflow-cli -- init-config --output rustflow.toml
cargo run -p rustflow-cli -- db migrate --config rustflow.toml
cargo run -p rustflow-cli -- server start --config rustflow.toml
```

</details>

Endpoints on the single port:
- Web UI: `http://127.0.0.1:4200/`
- Interactive OpenAPI 3.1.0 Explorer: `http://127.0.0.1:4200/docs` (`/openapi.json`)
- Prometheus metrics: `http://127.0.0.1:4200/metrics`
- SSE event & log streams: `/api/v1/events/stream`, `/api/v1/logs/stream`
- Health checks: `/healthz`, `/readyz`

### 2. Run Your First Workflow with the Python SDK

Install the pre-built `abi3-py311` wheel (Python `>= 3.11`, **no Rust toolchain required**) downloaded from [GitHub Releases](https://github.com/BAIGUANGMEI/rustflow/releases/tag/v0.6.6):

```bash
python -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\Activate.ps1
pip install ./rustflow-0.6.6-cp311-abi3-*.whl
```

<details>
<summary><b>Or build the Python SDK from source</b></summary>

```bash
cargo build -p rustflow-cli
cd crates/rustflow-sdk-python
python -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\Activate.ps1
pip install maturin pytest
maturin develop
```

</details>

```python
from rustflow import flow, task, get_run_logger

@task(retries=2, retry_delay_seconds=0.5, cache_key="daily-v1")
def extract():
    get_run_logger().info("extracting data")
    return {"rows": 42}

@flow(name="daily-etl", namespace="analytics", api_url="http://127.0.0.1:4200")
def pipeline():
    return extract()

if __name__ == "__main__":
    print(pipeline())
```

Deploy to a worker pool with declarative `pull_steps` (workers execute `python -m rustflow execute` and stream live `stdout`/`stderr` into SSE & Run Logs):

```python
from rustflow import git_clone_step

pipeline.deploy(
    "nightly-etl",
    work_pool="py-process",
    cron="0 2 * * *",
    entrypoint="flows/etl.py:pipeline",
    pull_steps=[git_clone_step("https://github.com/org/flows.git", branch="main")],
    misfire_policy="catch_up_latest",
    deploy_api_url="http://127.0.0.1:4200",
)
```

<details>
<summary><b>Show Rust SDK Minimal Example</b></summary>

```rust
use std::time::Duration;
use rustflow_sdk_rust::{ClientConfig, FlowOptions, FlowRunner, TaskOptions};

let client = rustflow_sdk_rust::RustflowClient::connect(
    ClientConfig::new("http://127.0.0.1:4200"),
).await?;

let exec = FlowRunner::run(
    &client,
    FlowOptions::new("analytics", "daily-etl"),
    |ctx| async move {
        ctx.run_task(
            TaskOptions::new("extract").with_retries(2, Duration::from_millis(200)),
            |tctx| async move {
                tctx.log_info("extracting rows");
                Ok::<_, String>(42u32)
            },
        )
        .await
    },
).await?;
```

</details>

### 3. Start Workers Across Execution Drivers

```bash
# Local subprocess worker (drains in-flight runs up to 30s on SIGTERM/Ctrl+C)
rustflow worker start --pool py-process --api-url http://127.0.0.1:4200 --drain-timeout-secs 30

# Docker container worker (`docker` feature enabled by default)
rustflow worker start --pool docker-pool --driver docker \
  --default-image python:3.12-slim --api-url http://127.0.0.1:4200

# Kubernetes Job worker (requires `--features kubernetes`)
cargo build --release -p rustflow-cli --features kubernetes
rustflow worker start --pool k8s-pool --driver kubernetes \
  --namespace batch-prod --default-image ghcr.io/example/rustflow-job:0.1.0 \
  --api-url http://rustflow-server:4200
```

### 4. Production Cluster via Docker Compose

```bash
# Start PostgreSQL 17 + Redis 7 + rustflow-server + rustflow-worker
docker compose --profile app up -d --build

# Optionally add NATS JetStream
docker compose --profile nats up -d nats
```

## Performance & Benchmarks

### Order processing on five workflow services

Each service ran **1,008 workflows** on one Linux Docker host with a fresh
PostgreSQL 17 database. Each workflow processed 1,000 synthetic orders in five
dependent Python tasks. All 5,040 measured workflows passed the output digest
check. The database counts matched the expected runs and tasks.

![Median workflow throughput at 1, 4 and 16 clients and empirical completion times at 16 clients](docs/assets/order-etl-066.svg)

<!-- scale:services -->

| Service | 1 client (flows/s) | 4 clients (flows/s) | 16 clients (flows/s) | 16-client p50 (ms) | 16-client p95 (ms) |
|---|---:|---:|---:|---:|---:|
| Windmill 1.924.2 | 3.33 | 12.63 | 41.36 | 422.8 | 438.9 |
| rustflow 0.6.6 | 3.19 | 10.89 | 39.32 | 418.5 | 533.6 |
| Apache Airflow 3.4.1 | 0.66 | 2.27 | 3.90 | 4,084.2 | 5,053.5 |
| Dagster 1.13.35 | 0.72 | 2.51 | 3.84 | 4,063.1 | 5,392.5 |
| Prefect 3.10.0 | 0.55 | 1.89 | 3.83 | 4,107.4 | 4,964.7 |

At 16 clients, Windmill completed **41.36 workflows/s** and rustflow completed
**39.32 workflows/s**. Their p95 times to confirmed completion were **439 ms**
and **534 ms**. The three-trial throughput ranges of Airflow, Dagster and
Prefect overlapped. The [serial Python reference](docs/performance/0.6.6-scale/summary.csv)
ran the shared logic in a median of 2.72 ms per batch.

Rates show the median of three trials. Whiskers show their full range.
Latency includes submission, queueing, execution and waiting to observe
success. Panel b shows all 720 observations per service at 16 clients.
Polling every 100 ms creates visible bands in some distributions.

Each service and its workers used eight logical CPUs. PostgreSQL and the
driver used separate sets of four and two CPUs. Scheduling, data transfer
between tasks and polling affect these single-host measurements. They do
not predict multi-node capacity.

### rustflow v0.6.6 under load

![Median wall time and range for seven fixed workloads on SQLite WAL and PostgreSQL 17](docs/assets/storage-stress-066.svg)

The native release benchmark ran on Windows. SQLite used a local file and
PostgreSQL ran in Docker over loopback. On PostgreSQL, 128 concurrent
clients claimed **17,888 runs/s**. In a separate test at concurrency 64,
1,000 two-task gRPC workflows finished in **8.68 s**. Total time from the
start through background delivery was **17.13 s**.

<details>
<summary>State transition and schedule microbenchmarks</summary>

![Samples and 95% bootstrap intervals for the mean of 13 in-memory benchmarks](docs/assets/hotpaths-066.svg)

Each case has 100 Criterion samples. These timings exclude storage and network
traffic.

</details>

[Detailed results and limits](docs/benchmarks.md) · [Raw measurements](docs/performance/0.6.6-scale/) · [Reproduction commands](benchmarks/scale/README.md)

### Architectural Positioning

| Dimension | `rustflow` | Typical Python Orchestrator | Typical JVM Orchestrator |
| --- | --- | --- | --- |
| **Deployment** | Single native binary (optional Docker / K8s) | Python runtime + multiple processes | JVM with heavier memory & startup footprint |
| **Local Setup** | Zero external deps (SQLite WAL + in-memory bus + embedded UI) | Virtualenv + larger package tree | Often requires DB or container stack |
| **Control-Plane Protocol** | Single-port gRPC (`h2c`) + HTTP/JSON + SSE | Primarily REST/HTTP | Typically gRPC or REST |
| **Concurrency Model** | Tokio async + R/W pool split / `SKIP LOCKED` | Bounded by GIL & coroutine/process model | Thread/coroutine pools with higher RAM cost |
| **State & SLA Evaluation** | Sub-µs pure `RulePipeline` + durable `DelayQueue` | Often coupled to DB polling & service I/O | Relies on external polling timers or queues |

*This comparison highlights architectural trade-offs only and intentionally omits unmeasured third-party benchmark numbers.*

## Verification & Known Boundaries

- **19-Scenario Dual-Backend Conformance**: Verified on SQLite `:memory:` and SQLite file WAL (PostgreSQL 17 harness is in CI and run via `--ignored` when `RUSTFLOW_TEST_POSTGRES_URL` is provided).
- **Live Infrastructure Integration**: Passed against Redis 7 Streams, NATS 2 JetStream, Docker (`python:3.12-slim`), and PyO3 Python SDK E2E tests.
- **Known Gaps**: `KubernetesDriver` tests cover manifests, status polling, cancellation, logs and cleanup using the real Kubernetes client with an in-memory API. Live cluster behavior remains unverified. Webhook tests cover `rustls` initialization, scheme validation and local HTTP requests. A live HTTPS receiver with a trusted certificate is still untested.

## Roadmap

- [x] **M0** — Workspace foundation, Protobuf contracts, `figment` config, dual SQLite/PostgreSQL storage & conformance suite
- [x] **M1** — Pure `RulePipeline`, single-port gRPC+HTTP server, `rustflow-sdk-core` & `rustflow-sdk-rust`
- [x] **M2** — Deployments, Cron/Interval/RRule scheduler, `LeaseReaperService`, Hybrid Push+Pull Worker, PyO3 Python SDK
- [x] **M3** — `InMemory`/`Redis`/`NATS` event bus, Reactive/Proactive automations, SSE, Prometheus `/metrics`, embedded Web UI, `DockerDriver`
- [x] **M4** — Graceful stream shutdown, HTTPS webhooks, `KubernetesDriver`, live NATS test, `criterion` & `rustflow-bench` benchmarks, `v0.1.0` packaging & docs
- [x] **M5** — Python `async`/`submit`/`map`/subflows/`ResultStore`/`flow.serve()`, API Key auth, AES-256-GCM secrets & Variables, `parameter_schema` forms, Backfill, multi-active `--role`/cancel relay/atomic buckets, paused work pools, and full management CLI
- [x] **M6** — P1 Work Queues (priority + queue cap), token-bucket `slot_decay_per_second` decay, JSON Schema validator + dynamic forms, deployment `concurrency_limit` / `collision_strategy`, and multi-schedules
- [x] **M7** — P2 Artifacts, Task DAG topology view, global & live SSE log streaming, typed encrypted Blocks, RBAC / Basic Auth / DB API Keys / Workspaces / Audit Logs, and CLI profiles + full subcommands
- [x] **M8** — Python closed loop: `POST /api/v1/flows`, Deployment `entrypoint`/`working_dir`, `python -m rustflow execute` with stdlib `logging` bridge & parameter coercion, `flow.deploy(...)`, atomic concurrent `flow.serve(...)`, and live Worker cancel-signal termination
- [x] **M9** — Deployment `pull_steps` (`git_clone`, `s3_pull`, `http_archive`, `set_working_directory` with Block credentials & Zip Slip guards) and real-time Worker child `stdout`/`stderr` line streaming over gRPC `StreamLogs` into SSE & Run Logs
- [x] **M10** — Modern embedded Web UI workbench (`web/` React 19 + TypeScript + Vite 6 + Tailwind v4 + TanStack Query v5 + `@xyflow/react`): 12 views incl. Artifacts Gallery, interactive Task DAG, `Ctrl/Cmd+K` Command Palette, visual `Pull Steps` & `Automations` builders, live schedule preview API (`GET /api/v1/deployments/upcoming`, `POST /api/v1/schedules/preview`), multi-facet run filtering & bulk cancel, Basic + Bearer fetch-SSE auth, Vitest suite, and CI `web-ui` job
- [x] **M11** — Restart resilience (`misfire_policy`, `catchup_window_secs`, `late_run_expiration_secs`, `[scheduler]`/`[reaper]` config, worker session tracking, orphan run recovery, `StreamWork` backpressure requeue, `--drain-timeout-secs` graceful drain), configurable display timezone, `Active` / `Upcoming` / `Past` run-phase grouping, Radix UI form primitives, and full-stack audit hardening

## Documentation

- [Documentation Site & Interactive Demo (GitHub Pages)](https://baiguangmei.github.io/rustflow/)
- [API Reference](docs/api.md) (plus live `/docs` & `/openapi.json` when the server is running)
- [Architecture](docs/architecture.md)
- [Deployment Guide](docs/deployment.md)
- [Benchmark Report](docs/benchmarks.md)
- [Changelog](CHANGELOG.md)
- [Contributing](CONTRIBUTING.md)

## License

Dual-licensed under [Apache-2.0](LICENSE-APACHE) OR [MIT](LICENSE-MIT).
