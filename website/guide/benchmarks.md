---
description: Compare measured workflow throughput and latency across rustflow, Windmill, Apache Airflow, Dagster and Prefect. Explore SQLite, PostgreSQL and scheduler benchmarks.
---

# Benchmarks

On January 1, 2027, we ran five workflow services in turn on one Linux Docker
host. Each service ran **1,008 workflows**. Each workflow processed 1,000
synthetic orders in five dependent Python tasks. All **5,040 timed workflows**
passed the output digest check. Database counts matched the expected runs and tasks.

## Order processing on five services {#services}

Select a client count and a metric. Throughput counts confirmed workflows per
second. Latency starts when the client submits the workflow.

<BenchmarkShowcase />

At 16 clients, Windmill and rustflow v0.6.6 completed **41.36** and **39.32
workflows/s**, with p95 latencies of **438.9** and **533.6 ms**, respectively.
Their throughput ranges overlap at one client. The ranges for Airflow, Dagster
and Prefect overlap at 16 clients.

<BenchmarkFigure figure="services" alt="Throughput at 1, 4 and 16 clients alongside 720 completion times per platform at 16 clients">Whiskers span three trials. The right panel includes every observation at 16 clients. Polling every 100 ms produces bands in the distribution. Open the figure for a full-size view.</BenchmarkFigure>

### Method and limits {#method}

- **Resources.** Each service and its workers shared eight logical CPUs on a
  Ryzen 9 9950X. A fresh PostgreSQL 17.12 database used four other CPUs and
  the load generator used two.
- **Workload.** Each workflow generated and parsed orders, validated them,
  converted currencies, aggregated by region and tier, and checked the report
  digest. Each service had two untimed warm-ups.
- **Sampling.** Three trials per client count yielded 60, 228 and 720 samples
  at 1, 4 and 16 clients. Percentiles use nearest ranks on the pooled samples.
  With 60 samples, p99 is the maximum.
- **Scope.** Clients polled every 100 ms and waited for confirmation before
  submitting another workflow. Scheduling, data transfer and process startup
  affect the results. These measurements cannot predict multi-node capacity.

The serial Python reference took a median of 2.72 ms per batch. It excludes
orchestration, storage and network costs and appears separately in the
[summary CSV](https://github.com/BAIGUANGMEI/rustflow/blob/main/docs/performance/0.6.6-scale/summary.csv).

## SQLite and PostgreSQL stress tests {#storage}

The v0.6.6 release build ran separately on Windows. SQLite WAL used a local
file. PostgreSQL 17.12 ran in Docker over loopback. Both used the in-memory
broker and ran without Python workers.

<BenchmarkFigure figure="storage" alt="Median wall time and three-trial range for seven fixed workloads across two storage backends">Shorter times indicate faster completion of the same workload. Database placement and the loopback connection affect these results.</BenchmarkFigure>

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

## State transitions and schedule calculations {#memory}

<BenchmarkFigure figure="memory" alt="Individual samples and means with 95% confidence intervals for rule and schedule calculations">Criterion collected 100 samples per case and estimated 95% confidence intervals for the mean with 100,000 bootstrap resamples. Timings exclude database access, queuing and RPCs.</BenchmarkFigure>

::: details All 13 in-memory benchmarks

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

## History and recovery {#recovery}

- With **one million runs** in PostgreSQL, querying the latest 50 took
  16.29 ms at p50 and 30.68 ms at p95 on a local debug build.
  [Query results and storage costs](https://github.com/BAIGUANGMEI/rustflow/blob/main/docs/benchmarks.md)
- The Webhook smoke test passed. The **72-hour test stopped early** after
  about 2 hours and 12 minutes. At that point, 794 distinct keys had produced
  794 completed runs. [Test scope and recovery drills](https://github.com/BAIGUANGMEI/rustflow/blob/main/docs/soak.md)

## Reproduce the measurements {#reproduce}

[Setup and commands](https://github.com/BAIGUANGMEI/rustflow/tree/main/benchmarks/scale) · [Raw samples](https://github.com/BAIGUANGMEI/rustflow/tree/main/docs/performance/0.6.6-scale) · [Full report](https://github.com/BAIGUANGMEI/rustflow/blob/main/docs/benchmarks.md)

From the repository root, verify the statistics and both translations of the
published tables against the saved samples.

```sh
python benchmarks/scale/results.py
python benchmarks/scale/tables.py
```
