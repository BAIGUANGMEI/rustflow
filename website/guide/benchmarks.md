# Benchmarks

## v0.6.6 verification

- On a local debug build, querying the latest 50 runs from **one million PostgreSQL records** took 16.29 ms at p50 and 30.68 ms at p95. [Test setup and storage costs](https://github.com/BAIGUANGMEI/rustflow/blob/main/docs/benchmarks.md)
- The Webhook smoke test passed. The **72-hour test stopped early** after about 2 hours and 12 minutes. At that point, 794 distinct keys had produced 794 completed runs. [Test scope and recovery drills](https://github.com/BAIGUANGMEI/rustflow/blob/main/docs/soak.md)

## Earlier benchmarks

The following comparison uses rustflow **v0.1.0**. These release builds ran on Windows 10.0.26100 with 14 logical CPUs, Rust 1.96.0 and Python 3.12.12.

<BenchmarkShowcase />

## Real-Business Orchestrator Comparison (`rustflow` vs Prefect 3 vs Dagster)

All orchestrators executed the **exact same Python e-commerce ETL workload** (`benchmarks/workloads.py`: 500 JSON orders per flow, validation, FX enrichment, region/tier aggregation, and SHA-256 report digest) in isolated Python `3.12.12` virtualenvs.

| Metric | Python Baseline | **`rustflow 0.1.0`** | Prefect `3.9.9` | Dagster `1.13.35`† |
| --- | ---: | ---: | ---: | ---: |
| **Execution Mode** | In-process (no DB) | Live gRPC (`h2c`) + SQLite WAL | Live HTTP + SQLite | In-process SQLite direct |
| **Cold Server Startup** | — | **576.8 ms** | 8,509.6 ms (`14.8x` slower) | — |
| **Idle / Peak Server RSS** | — | **16.1 / 21.8 MB** | 226.4 / 248.5 MB (`11.4x` peak) | — |
| **5-Step ETL p50 / p95 (ms)** | 1.64 / 2.22 | **29.94 / 57.20** | 194.48 / 2,531.11 | 2,321.19 / 2,470.53 |
| **5-Step ETL Throughput** | 2,850.0 tasks/s | **174.61 tasks/s** | 8.02 tasks/s (`21.8x` lower) | 2.16 tasks/s (`80.8x` lower) |
| **4-Worker Conc p50 / p95 (ms)** | 1.60 / 2.22 | **50.54 / 73.63** | 229.86 / 13,643.22 | 4,326.62 / 5,539.23 |
| **4-Worker Conc Throughput** | 2,190.6 tasks/s | **344.34 tasks/s** | 6.22 tasks/s (`55.4x` lower) | 3.61 tasks/s (`95.4x` lower) |
| **Retry + Cache p50 / p95 (ms)** | 0.00 / 0.03 | **43.94 / 62.47** | 251.48 / 2,622.15 | 3,097.80 / 3,379.32\* |

![Real-business ETL comparison chart](/assets/bench-orchestrators.svg)

## End-to-End Throughput: SQLite WAL vs PostgreSQL 17

| Suite | SQLite WAL (Ops/s) | SQLite p50 / p95 / p99 (ms) | PostgreSQL 17 (Ops/s) | PG 17 p50 / p95 / p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| `event_ingest_and_fanout` | **6,380.3** | 0.25 / 1.65 / 25.05 | **1,316.7** | 7.68 / 9.26 / 9.26 |
| `concurrency_lease_contention` | **3,773.8** | 1.06 / 1.90 / 28.09 | **260.8** | 30.40 / 50.97 / 70.05 |
| `work_claiming_contention` | **3,176.0** | 1.41 / 3.25 / 26.05 | **1,138.8** | 6.01 / 10.64 / 11.21 |
| `flow_run_lifecycle` | **685.9** | 6.56 / 35.03 / 38.76 | **318.6** | 22.99 / 41.48 / 53.58 |
| `grpc_end_to_end` | **122.9** | 63.19 / 109.19 / 149.45 | **72.7** | 102.14 / 138.61 / 151.61 |

![rustflow-bench SQLite WAL vs PostgreSQL 17 throughput chart](/assets/bench-throughput.svg)

## Criterion In-Memory Micro-Benchmarks

| Benchmark | Lower Bound | Estimate | Upper Bound |
| --- | ---: | ---: | ---: |
| `pipeline/parent_cancelled_abort` | 147.97 ns | 149.26 ns | 149.59 ns |
| `pipeline/accept_pending_to_running` | 156.49 ns | 156.60 ns | 157.01 ns |
| `pipeline/concurrency_gate_exhausted` | 174.64 ns | 175.23 ns | 175.38 ns |
| `pipeline/cache_hit_short_circuit` | 303.88 ns | 309.01 ns | 310.29 ns |
| `pipeline/retry_policy_reject` | 448.45 ns | 453.29 ns | 454.50 ns |
| `schedule/interval_anchored_20_runs` | 462.97 ns | 466.66 ns | 467.58 ns |
| `schedule/cron_asia_shanghai_7_runs` | 4.1913 µs | 4.1920 µs | 4.1947 µs |
| `schedule/cron_utc_20_runs` | 6.3476 µs | 6.6431 µs | 6.7169 µs |
| `schedule/rrule_20_runs` | 8.2175 µs | 8.3056 µs | 8.6579 µs |

![Criterion hot path benchmarks](/assets/bench-hotpath.svg)

## Reproducing Locally

```bash
# Criterion micro-benchmarks
cargo bench -p rustflow-orchestration --bench pipeline_bench -- --quick
cargo bench -p rustflow-services --bench schedule_bench -- --quick

# End-to-end SQLite WAL & PostgreSQL 17 benchmarks
cargo run --release -p rustflow-bench -- --iterations 200 --concurrency 8 --format markdown
cargo run --release -p rustflow-bench \
  -- --postgres-url postgres://rustflow:rustflow@127.0.0.1:5432/rustflow_test \
  --iterations 100 --concurrency 8 --format markdown
```

## Fairness & Methodology Notes

- Prefect `3.9.9` ran against a single dedicated `uvicorn` server (`PREFECT_SERVER_EPHEMERAL_ENABLED=false`, 0 failures) and offers a broader mature ecosystem.
- †Dagster `1.13.35` executed `execute_in_process()` directly against file-backed SQLite (no HTTP/gRPC server hop); its retry row (\*) benchmarks `RetryPolicy` + op execution (2 tasks/flow) without cross-run cache lookup.
- SQLite WAL runs directly on local SSD with zero network hop; PostgreSQL 17 runs inside local Docker Desktop over loopback TCP.
