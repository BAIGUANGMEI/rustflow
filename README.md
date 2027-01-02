<h1 align="center">
  <img src="docs/assets/rustflow.svg" alt="rustflow" width="100%" />
</h1>

<p align="center">
  <strong>Orchestrate Python and Rust workflows on CPU and NVIDIA GPU workers.</strong><br />
  One Rust binary serves the scheduler, API and web dashboard.
</p>

<p align="center">
  <a href="https://github.com/BAIGUANGMEI/rustflow/releases/latest"><img src="https://img.shields.io/github/v/release/BAIGUANGMEI/rustflow?color=ef6412&amp;label=rustflow" alt="Latest release" /></a>
  <a href="https://github.com/BAIGUANGMEI/rustflow/actions/workflows/ci.yml"><img src="https://github.com/BAIGUANGMEI/rustflow/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI" /></a>
  <a href="#license"><img src="https://img.shields.io/badge/Apache--2.0%20OR%20MIT-356083" alt="Apache-2.0 OR MIT" /></a>
</p>

<p align="center">
  <a href="#why-rustflow">Why rustflow</a> ·
  <a href="#quickstart">Quickstart</a> ·
  <a href="#architecture">Architecture</a> ·
  <a href="#performance--benchmarks">Benchmarks</a> ·
  <a href="README.zh-CN.md">简体中文</a>
</p>

<picture>
  <source media="(prefers-reduced-motion: reduce)" srcset="docs/assets/orders-en.png" />
  <img src="docs/assets/orders-en.gif" width="100%" alt="The daily orders run in the workbench. The graph shows two branches, the Gantt chart shows a retry, and the report lists three sales channels." />
</picture>

<p align="center">
  After a retry, two tasks calculate sales and order counts in parallel for 120 sample orders.<br />
  <a href="examples/orders.py">Source code</a> · <a href="docs/assets/orders-en.gif">Recording (15s)</a> · <a href="https://baiguangmei.github.io/rustflow/demo">Playground</a>
</p>

## Why rustflow

- **Choose compute per deployment.** Send short jobs to a CPU pool and batch
  GPU work in another. Even if two workers report the same card, a shared
  database grants only one [whole-device lease](docs/gpu.md) at a time.
  [Compare CPU and GPU timings](#cpu-and-gpu-workers).
- **Keep completed work after a failure.** Save a cursor or record a
  [durable step](docs/durable-execution.md). A new attempt can reuse confirmed
  results. Check any uncertain side effects before `rustflow run resume`.
- **Free a worker while waiting.** With `suspend_on_wait=True`, deployed flows
  can wait for a [timer, signal or approval](docs/durable-waits.md) and resume
  under the same run ID. See pending decisions in **Waits** or run
  `rustflow wait list --kind approval`.
- **Build the graph as data arrives.** Use upstream results to choose branches,
  fan out tasks and run bounded loops in a [dynamic DAG](docs/dynamic-dag.md).
  Export a [Mermaid snapshot](docs/dynamic-dag.md#diagram-snapshots) between stages.

## Quickstart

### Start the server

Download the CLI archive and Python wheel for your platform from
[the v0.12.6 release](https://github.com/BAIGUANGMEI/rustflow/releases/tag/v0.12.6).
The archive includes the web UI and SQLite. The wheel requires Python 3.11 or later.

<details>
<summary>Downloads and SHA-256 checksums for Linux, macOS and Windows</summary>

| Platform | CLI and dashboard | Python SDK |
| --- | --- | --- |
| Linux x86_64 | [tar.gz](https://github.com/BAIGUANGMEI/rustflow/releases/download/v0.12.6/rustflow-v0.12.6-x86_64-unknown-linux-gnu.tar.gz) · [SHA256](https://github.com/BAIGUANGMEI/rustflow/releases/download/v0.12.6/rustflow-v0.12.6-x86_64-unknown-linux-gnu.tar.gz.sha256) | [wheel](https://github.com/BAIGUANGMEI/rustflow/releases/download/v0.12.6/rustflow-0.12.6-cp311-abi3-manylinux_2_28_x86_64.whl) · [SHA256](https://github.com/BAIGUANGMEI/rustflow/releases/download/v0.12.6/rustflow-0.12.6-cp311-abi3-manylinux_2_28_x86_64.whl.sha256) |
| macOS arm64 | [tar.gz](https://github.com/BAIGUANGMEI/rustflow/releases/download/v0.12.6/rustflow-v0.12.6-aarch64-apple-darwin.tar.gz) · [SHA256](https://github.com/BAIGUANGMEI/rustflow/releases/download/v0.12.6/rustflow-v0.12.6-aarch64-apple-darwin.tar.gz.sha256) | [wheel](https://github.com/BAIGUANGMEI/rustflow/releases/download/v0.12.6/rustflow-0.12.6-cp311-abi3-macosx_11_0_arm64.whl) · [SHA256](https://github.com/BAIGUANGMEI/rustflow/releases/download/v0.12.6/rustflow-0.12.6-cp311-abi3-macosx_11_0_arm64.whl.sha256) |
| Windows x64 | [ZIP](https://github.com/BAIGUANGMEI/rustflow/releases/download/v0.12.6/rustflow-v0.12.6-x86_64-pc-windows-msvc.zip) · [SHA256](https://github.com/BAIGUANGMEI/rustflow/releases/download/v0.12.6/rustflow-v0.12.6-x86_64-pc-windows-msvc.zip.sha256) | [wheel](https://github.com/BAIGUANGMEI/rustflow/releases/download/v0.12.6/rustflow-0.12.6-cp311-abi3-win_amd64.whl) · [SHA256](https://github.com/BAIGUANGMEI/rustflow/releases/download/v0.12.6/rustflow-0.12.6-cp311-abi3-win_amd64.whl.sha256) |

See the [installation guide](https://baiguangmei.github.io/rustflow/guide/quickstart)
for checksum verification, installation on your PATH and building from source.

</details>

Extract the archive into a writable directory and start the server from there.

```sh
./rustflow server start
```

In Windows PowerShell, use `.\rustflow.exe server start`. Open the
[dashboard](http://127.0.0.1:4200/) and leave the server running.
It creates `rustflow.db` in the current directory.

### Run a Python workflow

Open a second terminal in the directory containing the downloaded wheel.
On Linux or macOS, install it in a virtual environment.

```sh
python -m venv .venv
source .venv/bin/activate
python -m pip install ./rustflow-0.12.6-cp311-abi3-*.whl
```

<details>
<summary>Windows PowerShell</summary>

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install .\rustflow-0.12.6-cp311-abi3-win_amd64.whl
```

</details>

Save this as `sales.py`. The flow submits one task per channel with
`.submit()` and collects the three results with `.result()`.

```python
from rustflow import flow, task


@task
def subtotal(orders, price):
    return orders * price


@flow
def daily_revenue():
    web = subtotal.submit(72, 25)
    app = subtotal.submit(36, 30)
    store = subtotal.submit(12, 45)
    return web.result() + app.result() + store.result()


print(daily_revenue())
```

Run `python sales.py`. It prints **3420**. Open **Flow Runs** in the dashboard
and select `daily_revenue-run` to inspect the three tasks. This example runs
in your Python process and needs no separate worker.

To reproduce the recording, save [orders.py](examples/orders.py) and run
`python orders.py`. Open `daily_orders-run` and select **Artifacts** to see the report.

## Architecture

![The SDKs, web UI and webhooks share one server port. Workers receive work over gRPC. The server persists state in a database and distributes live events through a broker.](docs/assets/architecture-en.svg)

- **Schedule runs** with cron, intervals or recurrence rules. Set concurrency
  limits and choose which missed runs to catch up after downtime.
- **Trigger workflows from webhooks.** Before sending `202`, rustflow saves the
  event, the broker outbox entry and the automation inbox entry in one transaction.
  The automation engine can keep processing events during a broker outage. [Event delivery and recovery](docs/event-recovery.md)
- **Distribute work** across workers that launch processes, Docker containers
  or Kubernetes Jobs. Use PostgreSQL and a shared broker for
  multiple server replicas. [Deployment guide](docs/deployment.md) · [Helm chart](deploy/helm/rustflow/)
- **Schedule native GPU runs** on Process and local Docker workers. Inspect
  devices with `rustflow gpu list` and preview placement with `rustflow gpu plan`.
  If a worker disappears, its active lease stays in place until the original
  job is confirmed stopped. [Inspect and recover a lease](docs/gpu.md#recover-a-held-device-after-worker-loss)

Workspaces share operational data. Use separate instances for teams that require data isolation.

## Performance & Benchmarks

### CPU and GPU workers

**One matrix multiplication finished sooner on the CPU. Batches of 8 and 32
finished sooner on the GPU.** With 32 calls in one flow, median time from
submission to confirmed completion fell **63%**, from **1,812.8 ms** on a
Ryzen 9 9950X to **669.9 ms** on a GeForce RTX 5080.

![CPU and GPU Process workers on rustflow v0.12.6. Median end-to-end time for one multiplication was 474.9 ms on CPU and 621.2 ms on GPU. At eight calls it was 765.5 and 623.7 ms.](docs/assets/workers-0126.svg)

The **v0.12.6** CLI and Python SDK ran the same flow on two Process pools on
one Windows host with PostgreSQL 17. Each run started a fresh Python process.
The flow used MKL (16 threads) or cuBLAS to multiply the same 3,072 × 3,072 FP32
matrices. Rustflow reserved the GPU, bound the process to its UUID and released
it after exit. All 240 measured runs passed, with no GPU leases left behind.

<details>
<summary>Worker timings in milliseconds, including the no-op control</summary>

Each combination has 30 measured runs after two warmups. The end-to-end timer
includes startup, data transfers and observing completion. The loop timer
includes the first library call and GPU synchronization. The no-op control
exercises dispatch and process startup without calling either math library.

<!-- workers:v0.12.6 -->

| Calls per flow | CPU total P50 / P95 | GPU total P50 / P95 | CPU loop P50 | GPU loop P50 |
| --- | ---: | ---: | ---: | ---: |
| No-op | 197.4 / 230.2 | 229.9 / 254.8 | — | — |
| 1 | 474.9 / 575.7 | 621.2 / 677.6 | 48.6 | 145.6 |
| 8 | 765.5 / 798.1 | 623.7 / 652.2 | 347.8 | 156.4 |
| 32 | 1,812.8 / 1,905.7 | 669.9 / 779.7 | 1,384.0 | 193.4 |

The client submitted one flow at a time. These timings describe this workload
and hardware. They include the cost of the application and its libraries, so
they cannot isolate scheduler overhead or predict cluster throughput.

</details>

[Reproduce the worker benchmark](benchmarks/workers/README.md) · [Raw timings and output digests](docs/performance/0.12.6-workers/runs.json) · [GPU setup](docs/gpu.md)

### Order processing on five workflow services (rustflow v0.6.6)

Each service ran **1,008 workflows** on one Linux Docker host with a fresh
PostgreSQL 17 database. Each workflow processed 1,000 synthetic orders in five
dependent Python tasks. All 5,040 measured workflows passed the output digest
check. The database counts matched the expected runs and tasks.

![Median workflow throughput at 1, 4 and 16 clients and empirical completion times at 16 clients](docs/assets/order-etl-066.svg)

At 16 clients, Windmill completed **41.36 workflows/s** and rustflow completed
**39.32 workflows/s**. Their p95 times to confirmed completion were **439 ms**
and **534 ms**. The three-trial throughput ranges of Airflow, Dagster and
Prefect overlapped. The [serial Python reference](docs/performance/0.6.6-scale/summary.csv)
ran the shared logic in a median of 2.72 ms per batch.

Each service and its workers used eight logical CPUs. PostgreSQL and the
driver used separate sets of four and two CPUs. Scheduling, data transfer
between tasks and polling affect these single-host measurements. They do
not predict multi-node capacity.

<details>
<summary>Throughput by concurrency, latency percentiles and how to read the plots</summary>

<!-- scale:services -->

| Service | 1 client (flows/s) | 4 clients (flows/s) | 16 clients (flows/s) | 16-client p50 (ms) | 16-client p95 (ms) |
|---|---:|---:|---:|---:|---:|
| Windmill 1.924.2 | 3.33 | 12.63 | 41.36 | 422.8 | 438.9 |
| rustflow 0.6.6 | 3.19 | 10.89 | 39.32 | 418.5 | 533.6 |
| Apache Airflow 3.4.1 | 0.66 | 2.27 | 3.90 | 4,084.2 | 5,053.5 |
| Dagster 1.13.35 | 0.72 | 2.51 | 3.84 | 4,063.1 | 5,392.5 |
| Prefect 3.10.0 | 0.55 | 1.89 | 3.83 | 4,107.4 | 4,964.7 |

Rates show the median of three trials. Whiskers show their full range.
Latency includes submission, queueing, execution and waiting to observe
success. Panel b shows all 720 observations per service at 16 clients.
Polling every 100 ms creates visible bands in some distributions.

</details>

<details>
<summary>rustflow v0.6.6 stress tests on SQLite, PostgreSQL and gRPC</summary>

![Median wall time and range for seven fixed workloads on SQLite WAL and PostgreSQL 17](docs/assets/storage-stress-066.svg)

The native release benchmark ran on Windows. SQLite used a local file and
PostgreSQL ran in Docker over loopback. On PostgreSQL, 128 concurrent
clients claimed **17,888 runs/s**. In a separate test at concurrency 64,
1,000 two-task gRPC workflows finished in **8.68 s**. Total time from the
start through background delivery was **17.13 s**.

</details>

<details>
<summary>State transition and schedule microbenchmarks</summary>

![Samples and 95% bootstrap intervals for the mean of 13 in-memory benchmarks](docs/assets/hotpaths-066.svg)

Each case has 100 Criterion samples. These timings exclude storage and network
traffic.

</details>

[Detailed results and limits](docs/benchmarks.md) · [Raw measurements](docs/performance/0.6.6-scale/) · [Reproduction commands](benchmarks/scale/README.md)

## Documentation

- [Documentation site](https://baiguangmei.github.io/rustflow/) · [Python SDK](https://baiguangmei.github.io/rustflow/guide/sdk-python) · [Rust SDK and CLI](https://baiguangmei.github.io/rustflow/guide/sdk-rust-cli) · [API reference](docs/api.md)
- [Architecture](docs/architecture.md) · [Docker Compose](docker-compose.yml) · [Health probes](docs/api.md#probe-behavior) · [Recovery drills and soak tests](docs/soak.md)
- [Changelog](CHANGELOG.md) · [Contributing](CONTRIBUTING.md) · [Report an issue](https://github.com/BAIGUANGMEI/rustflow/issues)

## License

Choose either [Apache-2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT).
