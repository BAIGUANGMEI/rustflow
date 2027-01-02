# Benchmarks

See [Endurance and recovery verification](soak.md) for the separate timed
Webhook-to-Worker workload and failure drills.

## v0.12.6 CPU and GPU Process workers

One deployment used a Ryzen 9 9950X with 16 BLAS threads. The other reserved
one RTX 5080. Each run started a fresh Python process on Windows with a local
PostgreSQL 17.12 container. With one FP32 matrix multiplication per run, the
CPU finished sooner in all 30 pairs. With 8 or 32 calls, the GPU finished
sooner in all 30 pairs at each batch size.

![Observed flow completion and synchronized matrix loop timings in milliseconds](assets/workers-0126.svg)

At 32 calls the ratio of CPU to GPU medians was **7.16** for the multiplication
loop and **2.71** from submission to confirmed completion. The latter includes
Python startup, library setup, data transfers, hashing and polling. The no-op
control still launches a process and the GPU worker still reserves a board.
This serial, single-host experiment does not measure concurrent scheduling capacity.

[Method and reproduction](../benchmarks/workers/README.md) · [Raw records including warmups](performance/0.12.6-workers/runs.json) · [P50 and P95 table](../README.md#cpu-and-gpu-workers)

## v0.8.6 dynamic DAGs

These checks ran on Windows x86-64 with an AMD Ryzen 9 9950X (32 logical
processors). Other release checks ran on the same host. Use these numbers
as regression references. They do not predict cluster capacity.

### Readiness scheduler

The optimized Rust example ran five samples per shape. Each column reports
the median of that phase. The chain starts from an existing dependency list.
The fan adds leaves and a final join to a running root. Dispatch includes
claiming and completing nodes without executing tasks or writing records.

| Shape | Nodes | Edges | Plan (ms) | Dispatch (ms) |
| --- | ---: | ---: | ---: | ---: |
| Chain | 1,000,000 | 999,999 | 72.023 | 42.260 |
| Dynamic fan and join | 1,000,002 | 2,000,000 | 55.132 | 45.386 |

### SDK and server

Python 3.12.7 called the locally built debug CLI and wheel, using 16 task
threads, 16 submission slots and a reduction fan-in of 16. Each row is one
timed flow, including task recording, without per-node checkpoints.
PostgreSQL 17.12 ran in a disposable local Docker container on tmpfs.
SQLite used a local file. Each run checked the final sum and every task's
completion state after the timed section.

| Backend | Inputs | Recorded tasks | Flow duration (s) | Tasks/s |
| --- | ---: | ---: | ---: | ---: |
| SQLite | 1,000 | 1,069 | 2.563 | 417.02 |
| PostgreSQL | 1,000 | 1,069 | 5.208 | 205.26 |
| SQLite | 10,000 | 10,670 | 27.569 | 387.04 |
| PostgreSQL | 10,000 | 10,670 | 50.670 | 210.58 |

The [reproduction guide](dynamic-dag.md#reproduce-the-scale-and-recovery-checks)
also describes the independent crash drill with checkpoints enabled. On both
backends a fresh worker resumed a partially completed map after reconciliation
of one uncertain item. Its execution trace contained each of the four items
once. External side effects still require idempotency or reconciliation.

## v0.6.6 order processing across five services

The January 1, 2027 test submitted the same [five-stage order workload](../benchmarks/workloads.py)
to five running installations. The 16-client medians for Windmill and rustflow were
41.36 and 39.32 completed workflows per second. Windmill also had a shorter
time to confirmed completion at p95, 439 ms compared with 534 ms. On one client,
the three-trial throughput ranges of the two services overlap. At 16 clients, the ranges for
Airflow, Prefect and Dagster also overlap. Three trials on a single host
do not establish a general ranking.

![Throughput and empirical time to confirmation](assets/order-etl-066.svg)

### Trial results

The Flows/s column gives the median across three trials and the range gives the
smallest and largest rates. Quantiles use the nearest rank over all measured
workflows at that client count. At one client there are 60 observations per
engine, so p99 is the maximum. The slowest completions stay in the sample.

<!-- scale:services -->

| Service | Clients | Runs | Flows/s | Range (flows/s) | p50 (ms) | p95 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Windmill 1.924.2 | 1 | 60 | 3.33 | 2.99–3.46 | 315.4 | 332.7 | 429.3 |
| Windmill 1.924.2 | 4 | 228 | 12.63 | 12.38–12.66 | 316.2 | 322.8 | 330.1 |
| Windmill 1.924.2 | 16 | 720 | 41.36 | 39.82–41.40 | 422.8 | 438.9 | 448.4 |
| rustflow 0.6.6 | 1 | 60 | 3.19 | 3.16–3.35 | 313.6 | 318.6 | 427.7 |
| rustflow 0.6.6 | 4 | 228 | 10.89 | 10.88–11.04 | 314.6 | 418.4 | 519.9 |
| rustflow 0.6.6 | 16 | 720 | 39.32 | 38.69–39.43 | 418.5 | 533.6 | 544.2 |
| Apache Airflow 3.4.1 | 1 | 60 | 0.66 | 0.65–0.66 | 1,530.3 | 1,641.2 | 1,745.0 |
| Apache Airflow 3.4.1 | 4 | 228 | 2.27 | 2.26–2.30 | 1,730.3 | 1,886.4 | 2,132.5 |
| Apache Airflow 3.4.1 | 16 | 720 | 3.90 | 3.78–4.01 | 4,084.2 | 5,053.5 | 5,432.3 |
| Dagster 1.13.35 | 1 | 60 | 0.72 | 0.70–0.73 | 1,400.4 | 1,510.2 | 1,969.2 |
| Dagster 1.13.35 | 4 | 228 | 2.51 | 2.50–2.54 | 1,543.4 | 1,725.9 | 2,021.0 |
| Dagster 1.13.35 | 16 | 720 | 3.84 | 3.81–3.90 | 4,063.1 | 5,392.5 | 5,789.3 |
| Prefect 3.10.0 | 1 | 60 | 0.55 | 0.53–0.55 | 1,911.1 | 2,232.4 | 2,368.1 |
| Prefect 3.10.0 | 4 | 228 | 1.89 | 1.87–1.93 | 2,100.8 | 2,503.9 | 2,694.7 |
| Prefect 3.10.0 | 16 | 720 | 3.83 | 3.78–3.92 | 4,107.4 | 4,964.7 | 5,278.5 |

The [serial Python reference](performance/0.6.6-scale/python.jsonl) processed the same
1,008 batches at 360.46 batches/s with a median batch time of 2.72 ms.
It executes the five functions in one interpreter and excludes scheduling,
storage and transport.

### What was measured

- The host used an AMD Ryzen 9 9950X and Docker 29.10.2 on WSL2 Linux x86-64.
  Docker could see 32 logical CPUs and about 30 GiB of memory. The five
  installations ran one after another, with CPUs 0–7 for the engine and its
  workers, 8–11 for its PostgreSQL 17.12 database and 12–13 for the Python
  load generator. CPU affinity does not prevent other host activity.
- Each installation processed 1,008,000 synthetic order records. A workflow
  generated and parsed 1,000 JSON orders, validated them, converted currencies,
  aggregated by region and tier, then checked a deterministic report digest.
  The driver computed the expected digest outside the timed interval.
  The first task generated the data again inside that interval.
- The two warm-ups per service are excluded. Each measured run required a
  distinct run ID and a successful terminal state. The final database check
  counted exactly 1,010 successful runs and 5,050 successful task records per
  service including warm-ups. All five installations passed. The three
  client counts rotated through the first, second and third positions.
- Each client submitted its next run after observing the previous completion.
  Each rate divides verified completions by the time from dispatch to the
  last confirmation in that group. The client slept 100 ms before each
  status request. The distribution therefore includes polling delay and
  stair steps. A faster polling loop would also impose a different API load.
- All five deployments used Python 3.12 for the order logic. rustflow used
  the released Linux binary and SDK with a process worker. Windmill used
  a deployed OpenFlow with 16 worker containers. Airflow used LocalExecutor
  and XCom. Prefect used a server and a served flow. Dagster launched each
  run through GraphQL with an in-process step executor. The service controls
  when to spawn processes, how to move intermediate values and how to persist
  logs and state. These differences contribute to the times.
- The workload has a short dependency chain with no deliberate retries,
  external business APIs or cache hits. It does not measure cold startup,
  a multi-node deployment, or sustained peak capacity. The v0.1.0 single-process
  and mixed-backend results below used another protocol and are unsuitable
  for estimating speedup across releases.

[Reproduce the test](../benchmarks/scale/README.md) · [Summary](performance/0.6.6-scale/summary.csv) · [Database checks](performance/0.6.6-scale/verification.txt) ·
[Per-run data](performance/0.6.6-scale/)

## v0.6.6 native stress tests

The following experiments ran separately on the Windows host using the
v0.6.6 release profile built by rustc 1.101.0. Each suite used a fresh
local SQLite WAL file or a fresh PostgreSQL 17.12 database in Docker over
loopback. Three runs per back end used the same stress profile. Storage
location and the network hop affect the comparison.

![Wall time for each fixed workload](assets/storage-stress-066.svg)

<!-- scale:native -->

| Workload | Unit | SQLite WAL | PostgreSQL 17 |
|---|---|---:|---:|
| Cold scan of 10,000 schedules | ms | 77.04 | 58.29 |
| Idle scan, p95 of 100 ticks | ms | 0.11 | 2.20 |
| 1,000 simultaneous due slots | ms | 529.53 | 804.62 |
| 10,000 claims, 128 clients | runs/s | 6,864.55 | 17,888.04 |
| 10,000 events | events/s | 10,587.18 | 1,046.13 |
| 1,000 two-task workflows | flows/s | 228.32 | 115.27 |
| gRPC latency, p99 | ms | 387.25 | 631.57 |
| gRPC through delivery drain | ms | 4,725.17 | 17,126.95 |
| 10,000 events through both queues | ms | 963.37 | 13,055.93 |

Each entry is the median of three trial statistics. For example, gRPC p99
is the median of three within-trial p99 values. The burst creates one
run per due deployment among 10,000 schedules and checks for duplicate
slots on an immediate repeat. Claims use batches of up to 16, 128 async
claimers and a 16-connection PostgreSQL pool. Publication uses batches
of ten events. The two-task gRPC workload runs at concurrency 64 with
1,000 idle deployments and 1,000 unrelated rules. Its drain time is
cumulative from the same start. The backlog fixture loads two delivery
lanes for 10,000 events. The broker is in memory. No Python worker
runs in these storage benchmarks.

[SQLite samples](performance/0.6.6-scale/sqlite.json) · [PostgreSQL samples](performance/0.6.6-scale/postgres.json)

## v0.6.6 in-memory benchmarks

The points in the two panels below show measured time divided by the
number of iterations in each of 100 samples. Criterion 0.8.2 estimates
the mean and its 95% bootstrap confidence interval. Each case used a
three-second warm-up, a five-second measurement target and 100,000
resamples. Times exclude database I/O, queuing and RPCs. The long-history
cases start in January 2020 and query a window starting in December 2026.

![In-memory rule and schedule timings](assets/hotpaths-066.svg)

<!-- scale:criterion -->

| Benchmark | Mean (ns) | 95% interval (ns) |
|---|---:|---:|
| `pipeline/accept_pending_to_running` | 135.48 | 134.69–136.32 |
| `pipeline/cache_hit_short_circuit` | 241.23 | 240.52–242.02 |
| `pipeline/retry_policy_reject` | 356.12 | 355.21–357.17 |
| `pipeline/parent_cancelled_abort` | 125.51 | 124.96–126.07 |
| `pipeline/concurrency_gate_exhausted` | 163.93 | 162.95–165.02 |
| `schedule/cron_utc_20_runs` | 4,872.21 | 4,859.04–4,886.48 |
| `schedule/cron_asia_shanghai_7_runs` | 3,344.77 | 3,249.02–3,448.28 |
| `schedule/interval_anchored_20_runs` | 279.26 | 278.41–280.30 |
| `schedule/rrule_20_runs` | 2,260.53 | 2,199.50–2,332.78 |
| `schedule/rrule_six_years_20_runs` | 2,437.71 | 2,358.01–2,514.25 |
| `schedule/rrule_six_years_latest` | 1,811.32 | 1,752.75–1,869.13 |
| `schedule/rrule_local_six_years_20_runs` | 21,729.39 | 21,673.60–21,793.23 |
| `schedule/rrule_local_six_years_latest` | 18,472.51 | 18,362.88–18,619.20 |

[Sample times, iteration counts and estimates](performance/0.6.6-scale/criterion.json)

## v0.6.6 candidate recheck

The [history samples](performance/0.6.6-history.json) repeat the v0.6.0
protocol on a second disposable database, now upgrading directly from
v0.5.6 through migration 21. The endurance run was active on this host.
The two debug CLIs used the same million rows. Reported times include
loopback and client overhead and are sensitive to Windows timer resolution.

| Query, 50 per page | v0.5.6 p50 ms | v0.6.6 p50 ms | v0.5.6 p95 ms | v0.6.6 p95 ms |
|---|---:|---:|---:|
| Latest | 123.55 | 16.29 | 147.40 | 30.68 |
| Offset 500,003 | 269.00 | 62.32 | 351.38 | 78.55 |
| Failed | 45.79 | 15.36 | 47.83 | 30.37 |
| One deployment | 29.98 | 15.78 | 31.28 | 30.88 |
| Active (empty) | 15.15 | 15.36 | 27.70 | 27.84 |

The flow_runs relation with indexes grew from 287.5 to 477.4 MiB,
including the new archive index. Keep this storage and write cost in mind.

One [fleet rerun](performance/0.6.6-fleet.json) verified all 1,000 distinct
launches. With 4 worker processes and 16 database connections it measured
814.15 idle commits/s, 2.78 seconds to assign every run and 4.56 seconds
until every intentional failure had been recorded. Full assignment took
longer than in the v0.6.1 trials. This sample does not measure the time to
run 1,000 external jobs or multi-host throughput.

## v0.6.1 Worker fleet

Four processes run 250 RustflowWorker instances each against one local
API-only server, 16 primary connections and disposable PostgreSQL 17.
These are debug builds on Windows. Each worker has its own registration,
session, heartbeats and gRPC channels. A probe driver holds one slot
until all workers have pending assignments, then reports a deliberate
failure. The test verifies every launch ID, terminal state and offline
status. No external job commands run.

[Three alternating trials](performance/0.6.1.json), medians below.
The 10-second idle window includes heartbeats and reads. Commit counts
come from pg_stat_database, including read transactions. Inserting all
runs directly into PostgreSQL tests discovery without local wakeups.
Both completion times start at insertion, including the polling delay.

| Measurement | v0.6.0 | v0.6.1 |
|---|---:|---:|
| Register 1,000 sessions (s) | 1.89 | 1.59 |
| Idle database commits/s | 3234.79 | 817.42 |
| All pending (s) | 1.86 | 2.25 |
| All failure reports persisted (s) | 6.33 | 4.33 |

Idle traffic dropped, but time to assign the last run increased in this
sample. A shared hint is valid for 75 ms. Fallback polls continue at
250 ms and periodically recheck sessions even on empty pools. Local
wakeups always bypass this hint. Keep capacity and session checks in
the authoritative database claim.

```sh
cargo build --locked -p rustflow-worker --example fleet
python scripts/bench_fleet.py target/debug/rustflow target/debug/examples/fleet --workers 1000 --output target/fleet.json
```

Use a host with enough open files and loopback ports for at least 2,000
connections per server and a local postgres:17-alpine Docker image.

## v0.6.0 million-run history

The [raw samples](performance/0.6.0.json) compare v0.5.6 and v0.6.0
debug CLI binaries on Windows, PostgreSQL 17 in local Docker. Both use
the same database, upgraded between runs. Setup, index creation and a
warm-up request per query are excluded. Each group of ten records has
a common timestamp. The client checks the expected IDs in order for
every response, including ties, a non-aligned page boundary and an
empty active set. Timings cover 30 sequential loopback HTTP requests
per case including JSON parsing. At this sample size p99 is the maximum.

| Query, 50 per page | Old p50 ms | New p50 ms | Old p95 ms | New p95 ms |
|---|---:|---:|---:|---:|
| Latest | 123.74 | 29.97 | 129.34 | 33.35 |
| Offset 500,003 | 266.75 | 76.75 | 339.36 | 80.20 |
| Failed | 30.48 | 16.00 | 34.11 | 30.94 |
| One of 1,000 deployments | 30.46 | 15.61 | 31.41 | 30.62 |
| Active (empty) | 15.34 | 15.29 | 28.02 | 28.22 |

The flow_runs table with indexes grew from 287.5 to 438.7 MiB.
Migration 19 builds three indexes and can block writes. Plan space and
maintenance time. Deep offset still walks earlier entries. Results for
short requests vary with client timing. This fixture has synthetic runs,
no child tasks and no competing writers.

```sh
python scripts/bench_history.py target/debug/rustflow --before /path/to/v0.5.6/rustflow --output target/history.json
```

Omit `--before` for a single binary. Use a local postgres:17-alpine
image. The harness creates and removes an isolated container.

## v0.5.6 stress and regression checks

The two reports are single observations on the same Windows host (32 logical
processors available to the CLI, rustc 1.101.0, release build, PostgreSQL 17
in Docker on loopback). Each workload gets a new database. Setup is excluded.
The [first run](performance/0.5.6-serial.json) uses sequential deployment
evaluation. The [release run](performance/0.5.6.json) overlaps independent
deployments, up to half the primary connection limit and at most eight.
A single writer or an unknown backend remains serial. A deployment's slots,
collisions and catch-up pages are evaluated in order. Each replica has its
own budget. Leave room for API, worker and delivery traffic.

| Measurement | Before bounded parallelism | Release run |
| --- | ---: | ---: |
| 10,000 schedules, cold scan (ms) | 55.81 | 59.22 |
| 100 idle scans, p50 (ms) | 2.14 | 2.17 |
| 100 idle scans, p95 (ms) | 2.26 | 2.66 |
| 100 idle scans, p99 (ms) | 2.42 | 2.93 |
| 1,000 simultaneous schedules, total (ms) | 4,977.36 | 779.15 |
| 10,000 claims (runs/s) | 16,680.74 | 18,331.38 |
| Claim batches, p99 (ms) | 155.18 | 146.20 |
| 10,000 published events (events/s) | 1,091.16 | 1,081.96 |
| Ten-event batches, p99 (ms) | 11.14 | 11.62 |
| 1,000 gRPC workflows (flows/s) | 114.79 | 114.88 |
| gRPC latency, p99 (ms) | 619.12 | 633.51 |
| gRPC time including drain (ms) | 17,183.59 | 17,311.04 |
| 10,000 events, time through both queues (ms) | 13,154.13 | 13,249.26 |

The burst benefits most from overlapping independent work. Cold scan time
and idle p95 increased slightly in this pair. The other workloads are checks
for regressions, and small changes in a single trial may reflect host load.

The burst warms 9,000 idle and 1,000 soon-due schedules, then jumps the clock
to their common deadline. The measured tick must create exactly 1,000 runs,
with a persisted key for each slot and none on an immediate repeat. This
covers scheduling, excluding execution by workers. A full burst contributes
one wall-clock sample. Its percentile fields equal that sample.

Claims use 128 asynchronous clients, 16 database connections and a limit
of 16 runs per batch. The server workload runs two tasks per flow at
concurrency 64 with 1,000 idle deployments and 1,000 unrelated rules.
The backlog starts with 10,000 jobs in each of two queues and 1,000
unrelated rules. Both delivery workloads use the in-memory broker. Separate
CI drills exercise Redis 7 and NATS JetStream failures. Do not infer
multi-host capacity, service availability or a 72-hour soak from this run.

### Repeat the measurements

Use Python 3.11 or newer. For PostgreSQL, cache the Docker image locally
first. The harness binds an ephemeral loopback port and removes its own
container on exit. Without `--postgres` it uses isolated SQLite files.
The default smoke profile runs in CI and checks counts, positive timings
and percentile ordering without enforcing a hardware-dependent speed.

```sh
cargo build --locked --release -p rustflow-bench
docker pull postgres:17-alpine
python scripts/check_performance.py target/release/rustflow-bench --postgres --profile stress --repeat 3 --output target/before.json
# Rebuild the revision to compare, keeping the same host and profile.
python scripts/check_performance.py target/release/rustflow-bench --postgres --profile stress --repeat 3 --output target/after.json --baseline target/before.json --max-slowdown 0.20
```

On Windows append `.exe` to the binary name. The last command reports any
increase over the example 20% tolerance in median elapsed time, including
a separate gRPC drain check. Use a locally calibrated tolerance. Review
the per-run p95 and p99 samples even when the median is stable.

## v0.5.5 delivery recovery

The PostgreSQL comparison used the same commands as v0.5.0. Fanout reached
1087.4 events/s with 10.11 ms per ten-event batch at p95. The 120 gRPC
flows finished in 1496.7 ms and drained in 1705.3 ms. The p99 request
latency was 147.30 ms versus 136.51 ms in the original sample.

With `--suite backlog --iterations 10000`, both durable lanes initially held
10,000 jobs. The in-memory subscriber saw 99% of IDs within 2094.45 ms of
consumer startup. Complete publication and evaluation took 13284.6 ms with
no dead letters. A separate SQLite run with 1,000 events took 133.6 ms.
Backlog percentiles measure time from consumer start to receipt. The total
includes evaluation and polling for drain. No matching rules were installed.

## v0.5.4 work claims

The PostgreSQL 17 workloads below use the v0.5.3 commands. All requested
runs were claimed exactly once. Single-run p99 increased in this sample.
The largest gains were for batches. Client counts are async claimers,
not separately deployed worker processes.

| Clients / connections / batch | v0.5.3 runs/s | v0.5.4 runs/s | p95 ms before / after | p99 ms before / after |
| --- | ---: | ---: | ---: | ---: |
| 16 / 16 / 1 | 1796.6 | 2065.7 | 9.90 / 8.64 | 24.75 / 29.55 |
| 16 / 8 / 16 | 4311.4 | 14771.6 | 65.45 / 20.88 | 76.14 / 28.78 |
| 32 / 4 / 8 | 1968.6 | 4572.4 | 123.23 / 52.09 | 136.46 / 60.15 |

## v0.5.3 PostgreSQL event batches

The same 1,000-event fanout benchmark (100 batches of ten) went from 395.3
events/s on v0.5.0 to 650.6 events/s, with p95 batch latency of 20.12 ms.
One local PostgreSQL 17 EXPLAIN ANALYZE trial with 100,000 synthetic events
and 1,000 resource IDs switched the latest 50 events from a sequential scan
and sort to an ordered index scan. An equality filter on one resource used
a bitmap index scan. Writes now maintain these indexes. Plan migration time
for large event histories.

For the claim comparison, run the v0.5.0 claims command, then repeat on
separate empty databases with 2,000 runs, 16 clients, `--pool-size 8
--claim-batch 16` and with 1,000 runs, 32 clients, `--pool-size 4
--claim-batch 8`. Throughput counts runs. Latencies count successful batches.

## v0.5.2 rule matching

Use the gRPC command below with 100 deployments and vary `--rules`.
For 120 two-task flows at concurrency 8 on local PostgreSQL 17, total time
through queue drain was 4547, 4546 and 4559 ms at 100, 1,000 and 10,000
unrelated rules. The v0.5.1 binary took 8018 ms at 1,000 rules in a separate
run on this host. Setup, including rule insertion, is excluded. Matching
rules that take actions will add work. These are single observations.

## v0.5.1 incremental scheduling

Using the v0.5.0 commands on the same host, the PostgreSQL 17 cold pass at
1,000 schedules took 11.60 ms. The median of 12 idle ticks fell from
1099.76 ms to 2.14 ms. SQLite took 14.17 ms cold and 0.055 ms median idle.
With `--deployments 10000 --iterations 100`, PostgreSQL took 56.36 ms cold,
then 2.05 ms median, 2.43 ms p95 and 3.05 ms p99. The sentinel passed.
Most idle polls now read only the change revision and due deployment IDs.
These figures do not describe simultaneous firing. The gRPC comparison was
70.3 flows/s versus 71.6 on v0.5.0, with no meaningful gain there.

## v0.5.0 baseline

Use a fresh empty database for **each** PostgreSQL invocation. Set
`RUSTFLOW_BENCH_POSTGRES_URL` in the process environment or omit it to
use an isolated temporary SQLite database. Background services can consume
jobs and execute automations, so never point this tool at an application DB.
The harness rejects pre-existing PostgreSQL user tables before migration.

```sh
cargo build --release --locked -p rustflow-bench
target/release/rustflow-bench --suite scheduler --deployments 1000 --iterations 12 --format json
target/release/rustflow-bench --suite grpc --iterations 120 --concurrency 8 --rules 100 --deployments 100 --format json
target/release/rustflow-bench --suite claims --iterations 1000 --concurrency 16 --format json
target/release/rustflow-bench --suite events --iterations 1000 --format json
```

Measured on Windows with rustc 1.101.0 and PostgreSQL 17 on Docker loopback.
Each row is one run. Setup is excluded. Small samples are diagnostic and
tail percentiles need larger repeated runs for capacity planning.

| Workload | Unit | Ops/s | p50 ms | p95 ms | p99 ms |
| --- | --- | ---: | ---: | ---: | ---: |
| PostgreSQL scheduler idle | tick | 0.90 | 1099.76 | 1169.80 | 1192.06 |
| SQLite scheduler idle | tick | 17.7 | 57.87 | 66.96 | 70.64 |
| PostgreSQL gRPC | two-task flow | 71.6 | 112.63 | 128.83 | 136.51 |
| PostgreSQL claims | run | 1787.5 | 8.51 | 10.08 | 24.56 |
| PostgreSQL fanout | event, latency per ten | 395.3 | 24.63 | 27.96 | 29.61 |

The scheduler measures a cold pass separately (1098.14 ms PostgreSQL,
64.93 ms SQLite), then advances simulated time four seconds per idle tick
across active daily schedules. It verifies a newly inserted deployment
creates one run across two subsequent passes. This measures sparse work.

The gRPC suite runs the server with scheduler, automation, reaper and
dispatch services enabled, an in-memory broker and nonmatching reactive
rules. Request completion took 1676.1 ms. Total time including delivery
drain was 4854.9 ms (`drained_ms`). Dead letters and drain timeouts fail the
run. Standalone storage and fanout suites exclude background processing.
The earlier gRPC and publication measurements below used different semantics.

## Historical measurements before durable delivery

All numbers below were measured directly from real `--release` executions on the local workstation (`Microsoft Windows 10.0.26100`, 14 logical CPUs, `rustc 1.96.0`).

## Reproducing

```bash
# Criterion micro-benchmarks
cargo bench -p rustflow-orchestration --bench pipeline_bench -- --quick
cargo bench -p rustflow-services --bench schedule_bench -- --quick

# End-to-end SQLite WAL benchmark
cargo run --release -p rustflow-bench -- --iterations 200 --concurrency 8 --format markdown

# End-to-end PostgreSQL 17 benchmark
cargo run --release -p rustflow-bench \
  -- --postgres-url postgres://rustflow:rustflow@127.0.0.1:5432/rustflow_test \
  --iterations 100 --concurrency 8 --format markdown
```

## Criterion Micro-Benchmarks

### Orchestration Rule Pipeline (`rustflow-orchestration`)

| Benchmark | Lower Bound | Estimate | Upper Bound |
| --- | ---: | ---: | ---: |
| `pipeline/accept_pending_to_running` | 156.49 ns | 156.60 ns | 157.01 ns |
| `pipeline/cache_hit_short_circuit` | 303.88 ns | 309.01 ns | 310.29 ns |
| `pipeline/retry_policy_reject` | 448.45 ns | 453.29 ns | 454.50 ns |
| `pipeline/parent_cancelled_abort` | 147.97 ns | 149.26 ns | 149.59 ns |
| `pipeline/concurrency_gate_exhausted` | 174.64 ns | 175.23 ns | 175.38 ns |

### Schedule Evaluator (`rustflow-services`)

| Benchmark | Lower Bound | Estimate | Upper Bound |
| --- | ---: | ---: | ---: |
| `schedule/cron_utc_20_runs` | 6.3476 µs | 6.6431 µs | 6.7169 µs |
| `schedule/cron_asia_shanghai_7_runs` | 4.1913 µs | 4.1920 µs | 4.1947 µs |
| `schedule/interval_anchored_20_runs` | 462.97 ns | 466.66 ns | 467.58 ns |
| `schedule/rrule_20_runs` | 8.2175 µs | 8.3056 µs | 8.6579 µs |

## End-to-End Benchmarks (`rustflow-bench`)

### SQLite WAL (`--iterations 200 --concurrency 8`)

| Suite | Backend | Ops | Conc | Elapsed (ms) | Ops/s | p50 (ms) | p95 (ms) | p99 (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `flow_run_lifecycle` | `sqlite` | 200 | 8 | 291.6 | 685.9 | 6.56 | 35.03 | 38.76 |
| `work_claiming_contention` | `sqlite` | 200 | 8 | 63.0 | 3176.0 | 1.41 | 3.25 | 26.05 |
| `concurrency_lease_contention` | `sqlite` | 200 | 8 | 53.0 | 3773.8 | 1.06 | 1.90 | 28.09 |
| `event_ingest_and_fanout` | `sqlite` | 200 | 1 | 31.3 | 6380.3 | 0.25 | 1.65 | 25.05 |
| `grpc_end_to_end` | `sqlite` | 200 | 8 | 1627.3 | 122.9 | 63.19 | 109.19 | 149.45 |

### PostgreSQL 17 (`postgres:17-alpine` local Docker container, `--iterations 100 --concurrency 8`)

| Suite | Backend | Ops | Conc | Elapsed (ms) | Ops/s | p50 (ms) | p95 (ms) | p99 (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `flow_run_lifecycle` | `postgres` | 100 | 8 | 313.9 | 318.6 | 22.99 | 41.48 | 53.58 |
| `work_claiming_contention` | `postgres` | 100 | 8 | 87.8 | 1138.8 | 6.01 | 10.64 | 11.21 |
| `concurrency_lease_contention` | `postgres` | 100 | 8 | 383.5 | 260.8 | 30.40 | 50.97 | 70.05 |
| `event_ingest_and_fanout` | `postgres` | 100 | 1 | 75.9 | 1316.7 | 7.68 | 9.26 | 9.26 |
| `grpc_end_to_end` | `postgres` | 100 | 8 | 1375.3 | 72.7 | 102.14 | 138.61 | 151.61 |

## Methodology Notes

- `flow_run_lifecycle` executes full `create_flow_run` + `Scheduled -> Pending -> Running -> Completed` CAS transitions per operation (4 writes + 4 audit rows).
- `work_claiming_contention` seeds `Ops` ready runs and runs `Conc` workers concurrently calling `claim_pending_flow_runs`, asserting zero duplicate claims.
- `concurrency_lease_contention` runs `acquire_lease` + `release_lease` against `max_slots = 4` and asserts the slot limit is never breached.
- `event_ingest_and_fanout` ingests batches of 10 events into storage and verifies every event arrives at an active `InMemoryBroker` subscriber; `Ops/s` reports events/sec while `p50`/`p95`/`p99` report latency per 10-event batch.
- `grpc_end_to_end` starts a real single-port `rustflow-server` on `127.0.0.1:0` and executes concurrent `FlowRunner` workflows over gRPC (`h2c`), each containing 2 tasks and async batched logs.
- SQLite WAL runs directly on local SSD with zero network hop; PostgreSQL 17 runs inside Docker Desktop over loopback TCP, which accounts for the per-roundtrip latency delta in single-host tests.

---

## Real-Business Orchestrator Comparison (`rustflow` vs Prefect 3 vs Dagster)

All orchestrators executed the **exact same Python business workload** (`benchmarks/workloads.py`, 500 JSON e-commerce order records per flow, JSON parse/validation, deterministic FX enrichment, region/tier aggregation, and SHA-256 report digest) inside isolated Python `3.12.12` virtualenvs on the same machine (`Microsoft Windows 10.0.26100`, 14 logical CPUs, `rustc 1.96.0`).

![Real-Business ETL Comparison Chart](assets/bench-orchestrators.svg)

### Dedicated Server Startup & Memory Footprint

| Orchestrator | Version | Execution Mode | Cold Start (ms) | Idle RSS (MB) | Peak RSS (MB) |
| --- | --- | --- | ---: | ---: | ---: |
| `python_baseline` | `3.12.12` | `in_process_no_persistence` | — | — | — |
| **`rustflow`** | `0.1.0` (`--release`) | `server_grpc_h2c_sqlite_wal` | **576.8** | **16.12** | **21.79** |
| `prefect` | `3.9.9` | `server_http_sqlite` | 8,509.6 | 226.44 | 248.51 |
| `dagster` | `1.13.35` | `in_process_sqlite_direct` | — | — | — |

### Workload 1: 5-Step Sequential Order ETL (2 warmup + 20 timed flows, 500 JSON orders/flow)

| Orchestrator | Succeeded / Failed | Flows/s | Tasks/s | p50 (ms) | p95 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `python_baseline` | 20 / 0 | 570.01 | 2,850.04 | 1.64 | 2.22 | 2.23 |
| **`rustflow`** | **20 / 0** | **34.92** | **174.61** | **29.94** | **57.20** | **63.61** |
| `prefect` | 20 / 0 | 1.60 | 8.02 | 194.48 | 2,531.11 | 2,534.35 |
| `dagster` | 20 / 0 | 0.43 | 2.16 | 2,321.19 | 2,470.53 | 2,500.60 |

### Workload 2: 4-Worker Concurrent 4-Step ETL (24 flows across 4 threads)

| Orchestrator | Succeeded / Failed | Flows/s | Tasks/s | p50 (ms) | p95 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `python_baseline` | 24 / 0 | 547.64 | 2,190.55 | 1.60 | 2.22 | 17.00 |
| **`rustflow`** | **24 / 0** | **86.08** | **344.34** | **50.54** | **73.63** | **75.22** |
| `prefect` | 24 / 0 | 1.56 | 6.22 | 229.86 | 13,643.22 | 15,428.17 |
| `dagster` | 24 / 0 | 0.90 | 3.61 | 4,326.62 | 5,539.23 | 5,578.24 |

### Workload 3: Retry (1 fail → succeed) & Cache Recovery (10 iterations)

| Orchestrator | Succeeded / Failed | Flows/s | Tasks/s | p50 (ms) | p95 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `python_baseline` | 10 / 0 | 106,044.52 | 318,133.55 | 0.00 | 0.03 | 0.03 |
| **`rustflow`** | **10 / 0** | **22.99** | **68.97** | **43.94** | **62.47** | **62.47** |
| `prefect` | 10 / 0 | 1.49 | 4.48 | 251.48 | 2,622.15 | 2,622.15 |
| `dagster`* | 10 / 0 | 0.32 | 0.64 | 3,097.80 | 3,379.32 | 3,379.32 |

### Fairness & Caveats

- **`python_baseline`**: executes raw Python functions with zero persistence, retries, logging API, or network hop; serves solely as the compute floor (~1.6 ms/flow).
- **`rustflow` (`0.1.0`)**: spawns the `--release` `rustflow.exe` server against a fresh SQLite WAL DB and drives it via the `--release` PyO3 Python SDK over loopback gRPC (`h2c`) with `LogBatcher` persisting logs.
- **`Prefect` (`3.9.9`)**: spawns a single dedicated `uvicorn --factory prefect.server.api.server:create_app` process against a fresh SQLite DB (`sqlite+aiosqlite`) with `PREFECT_SERVER_EPHEMERAL_ENABLED=false` (verified 0 temporary servers spawned) and `PREFECT_LOGGING_TO_API_ENABLED=true`. Note that Prefect 3 offers a broader mature feature ecosystem (Cloud sync, artifact schemas, rich UI plugins).
- **`Dagster` (`1.13.35`)**: uses `execute_in_process()` directly against a local file-backed SQLite `DagsterInstance` (no client-server HTTP/gRPC hop). In Workload 3 (*), Dagster benchmarks its native `RetryPolicy` + op execution (2 tasks/flow) without cross-run cache lookup, whereas `rustflow` and `Prefect` both verify 1 failure → retry → cache write → cross-flow cache hit skipping the task body.
- **Reproducing**:

```bash
cargo build --release -p rustflow-cli
maturin build --release --manifest-path crates/rustflow-sdk-python/Cargo.toml --out /tmp/wheels
python benchmarks/compare_orchestrators.py \
  --rustflow-python /path/to/venv_rustflow/bin/python \
  --prefect-python /path/to/venv_prefect/bin/python \
  --dagster-python /path/to/venv_dagster/bin/python \
  --rustflow-bin target/release/rustflow \
  --output-json /tmp/comparison_results.json
```

*Windows note*: install Prefect into a short directory path (e.g., `%TEMP%\rfb\vp`) to avoid Windows `MAX_PATH` (260-char) errors inside Prefect's alembic SQLite migration filenames.
