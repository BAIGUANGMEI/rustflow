# Benchmarks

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
