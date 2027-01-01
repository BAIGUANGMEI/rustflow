# 性能基准报告

## v0.6.6 验证结果

- 在本机使用调试构建，从 PostgreSQL 的 **100 万条运行记录**中查询最新 50 条，耗时中位数为 16.29 毫秒，P95 为 30.68 毫秒。[测试环境与存储开销](https://github.com/BAIGUANGMEI/rustflow/blob/main/docs/benchmarks.md)
- Webhook 短时测试通过。计划运行 **72 小时的测试提前停止**，实际运行约 2 小时 12 分钟，当时 794 个不同业务键对应 794 次已完成运行。[测试范围与故障演练](https://github.com/BAIGUANGMEI/rustflow/blob/main/docs/soak.md)

## 历史基准

下方编排器对比使用 rustflow **v0.1.0**。各项测试使用发布构建，环境为 Windows 10.0.26100、14 个逻辑核、Rust 1.96.0 和 Python 3.12.12。

<BenchmarkShowcase />

## 真实业务编排器对比（`rustflow` vs Prefect 3 vs Dagster）

所有引擎在独立 Python `3.12.12` 虚拟环境中执行**完全相同的真实电商订单 ETL 代码**（`benchmarks/workloads.py`：每批 500 条 JSON 订单解析校验、汇率换算、区域/层级聚合与 SHA-256 摘要输出）。

| 指标 | 纯 Python 基线 | **`rustflow 0.1.0`** | Prefect `3.9.9` | Dagster `1.13.35`† |
| --- | ---: | ---: | ---: | ---: |
| **运行模式** | 进程内无持久化 | 独立 gRPC (`h2c`) + SQLite WAL | 独立 HTTP + SQLite | 进程内直写 SQLite |
| **服务端冷启动** | — | **576.8 ms** | 8,509.6 ms（慢 `14.8x`） | — |
| **常驻 / 峰值 RSS 内存** | — | **16.1 / 21.8 MB** | 226.4 / 248.5 MB（峰值高 `11.4x`） | — |
| **5 步 ETL p50 / p95 (ms)** | 1.64 / 2.22 | **29.94 / 57.20** | 194.48 / 2,531.11 | 2,321.19 / 2,470.53 |
| **5 步 ETL 吞吐** | 2,850.0 tasks/s | **174.61 tasks/s** | 8.02 tasks/s（低 `21.8x`） | 2.16 tasks/s（低 `80.8x`） |
| **4 并发 p50 / p95 (ms)** | 1.60 / 2.22 | **50.54 / 73.63** | 229.86 / 13,643.22 | 4,326.62 / 5,539.23 |
| **4 并发吞吐** | 2,190.6 tasks/s | **344.34 tasks/s** | 6.22 tasks/s（低 `55.4x`） | 3.61 tasks/s（低 `95.4x`） |
| **重试 + 缓存 p50 / p95 (ms)** | 0.00 / 0.03 | **43.94 / 62.47** | 251.48 / 2,622.15 | 3,097.80 / 3,379.32\* |

![真实业务 ETL 对比图表](/assets/bench-orchestrators.svg)

## 端到端吞吐：SQLite WAL vs PostgreSQL 17

| 基准场景 | SQLite WAL (Ops/s) | SQLite p50 / p95 / p99 (ms) | PostgreSQL 17 (Ops/s) | PG 17 p50 / p95 / p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| `event_ingest_and_fanout` | **6,380.3** | 0.25 / 1.65 / 25.05 | **1,316.7** | 7.68 / 9.26 / 9.26 |
| `concurrency_lease_contention` | **3,773.8** | 1.06 / 1.90 / 28.09 | **260.8** | 30.40 / 50.97 / 70.05 |
| `work_claiming_contention` | **3,176.0** | 1.41 / 3.25 / 26.05 | **1,138.8** | 6.01 / 10.64 / 11.21 |
| `flow_run_lifecycle` | **685.9** | 6.56 / 35.03 / 38.76 | **318.6** | 22.99 / 41.48 / 53.58 |
| `grpc_end_to_end` | **122.9** | 63.19 / 109.19 / 149.45 | **72.7** | 102.14 / 138.61 / 151.61 |

![rustflow-bench SQLite WAL 与 PostgreSQL 17 吞吐量对比](/assets/bench-throughput.svg)

## 纯内存核心热路径（Criterion）

| 基准项 | 下界 | 估计值 | 上界 |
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

![RulePipeline 与 Schedule 计算耗时基准](/assets/bench-hotpath.svg)

## 本地复现命令

```bash
cargo bench -p rustflow-orchestration --bench pipeline_bench -- --quick
cargo bench -p rustflow-services --bench schedule_bench -- --quick
cargo run --release -p rustflow-bench -- --iterations 200 --concurrency 8 --format markdown
cargo run --release -p rustflow-bench \
  -- --postgres-url postgres://rustflow:rustflow@127.0.0.1:5432/rustflow_test \
  --iterations 100 --concurrency 8 --format markdown
```

## 公平性与测试口径说明

- Prefect `3.9.9` 连接单一专用 `uvicorn` 服务（`PREFECT_SERVER_EPHEMERAL_ENABLED=false`，全场景 0 失败），且拥有更成熟的生态能力面。
- †Dagster `1.13.35` 使用 `execute_in_process()` 直写本地 SQLite（无服务端网络跳），其重试项（\*）仅测原生 `RetryPolicy` + op 执行（2 tasks/flow）未包含跨 run 缓存跳过。
- SQLite WAL 运行于本地 SSD 无网络开销；PostgreSQL 17 运行于本地 Docker Desktop（loopback TCP）。
