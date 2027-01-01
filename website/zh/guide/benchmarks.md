---
description: 对比 rustflow、Windmill、Apache Airflow、Dagster 和 Prefect 的实测吞吐量和延迟，查看 SQLite、PostgreSQL 与调度器压力测试。
---

# 性能基准

2027 年 1 月 1 日，我们在一台 Linux Docker 主机上依次运行五个工作流平台。每个平台执行 **1,008 条工作流**，每条通过 5 个有依赖关系的 Python 任务处理 1,000 笔模拟订单。全部 **5,040 条**计时工作流的结果摘要和数据库记录数均通过校验。

## 五平台订单处理 {#services}

选择并发客户端数和指标。吞吐量以每秒确认完成的工作流数计，延迟从客户端提交时算起。

<BenchmarkShowcase />

16 并发时，Windmill 和 rustflow v0.6.6 分别达到 **41.36** 和 **39.32 条工作流/秒**，P95 延迟分别为 **438.9** 和 **533.6 毫秒**。单并发时两者三轮吞吐量的范围有重叠。16 并发时，Airflow、Dagster 和 Prefect 的范围也有重叠。

<BenchmarkFigure figure="services" alt="左图对比 1、4、16 并发的吞吐量，右图为 16 并发下每个平台 720 次完成耗时的分布">左图的误差线表示三轮实测范围。右图保留每个平台的全部 720 条记录，100 毫秒的轮询间隔使部分样本呈带状分布。点击图片可查看原图。</BenchmarkFigure>

### 测试方法与适用范围 {#method}

- **资源分配** 同一台 Ryzen 9 9950X 主机上，每个平台与其 Worker 共用 8 个逻辑核，独立的 PostgreSQL 17.12 数据库使用 4 核，压测客户端使用 2 核。
- **工作负载** 每次生成并解析订单、校验数据、换算货币、按地区和等级汇总，再校验报告摘要。每个平台的两次预热不计入结果。
- **统计方法** 每档并发测试三轮。1、4、16 并发分别汇总 60、228、720 条记录，按最近秩法取分位数。单并发只有 60 条记录，P99 等于最大值。
- **适用范围** 客户端每 100 毫秒查询一次状态，确认完成后才提交下一条工作流。调度、数据传递和进程启动方式都会影响结果，不能由此推算多节点集群容量。

纯 Python 串行执行相同逻辑的耗时中位数为 2.72 毫秒。该参考值不含编排、存储和网络开销，单独列在[汇总 CSV](https://github.com/BAIGUANGMEI/rustflow/blob/main/docs/performance/0.6.6-scale/summary.csv) 中。

## SQLite 与 PostgreSQL 压力测试 {#storage}

这组测试在 Windows 上独立运行，使用 v0.6.6 的 release 构建。SQLite WAL 访问本机文件，PostgreSQL 17.12 运行在 Docker 中，通过回环网络连接。两组均使用内存消息代理，没有启动 Python Worker。

<BenchmarkFigure figure="storage" alt="七组固定负载下两个存储后端的完成耗时中位数及三轮范围">图中比较相同工作量的耗时，越短越好。两种数据库的存储位置和连接路径会影响测量值。</BenchmarkFigure>

<!-- scale:native -->

| 固定负载 | 单位 | SQLite WAL | PostgreSQL 17 |
|---|---|---:|---:|
| 冷启动扫描 10,000 个调度 | ms | 77.04 | 58.29 |
| 空闲扫描 100 次的 P95 | ms | 0.11 | 2.20 |
| 1,000 个同时到期的调度 | ms | 529.53 | 804.62 |
| 128 并发认领 10,000 条运行 | runs/s | 6,864.55 | 17,888.04 |
| 写入 10,000 个事件 | events/s | 10,587.18 | 1,046.13 |
| 1,000 条双任务工作流 | flows/s | 228.32 | 115.27 |
| gRPC 延迟 P99 | ms | 387.25 | 631.57 |
| gRPC 从启动到投递清空 | ms | 4,725.17 | 17,126.95 |
| 10,000 个事件经两条队列排空 | ms | 963.37 | 13,055.93 |

## 状态转换与调度计算 {#memory}

<BenchmarkFigure figure="memory" alt="状态转换和调度计算的单次平均耗时、样本分布及 95% 置信区间">Criterion 对每项测试采集 100 个样本，使用 100,000 次自助重采样估计均值的 95% 置信区间。耗时不含数据库、排队和 RPC。</BenchmarkFigure>

::: details 查看全部 13 项微基准

<!-- scale:criterion -->

| 测试项 | 均值（ns） | 95% 置信区间（ns） |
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

## 百万级历史记录与故障恢复 {#recovery}

- 使用本地调试构建，在 PostgreSQL 的 **100 万条运行记录**中查询最新 50 条，P50 为 16.29 毫秒，P95 为 30.68 毫秒。[查询与存储开销](https://github.com/BAIGUANGMEI/rustflow/blob/main/docs/benchmarks.md)
- Webhook 短时测试通过。计划运行 **72 小时的测试提前停止**，实际约 2 小时 12 分钟，794 个不同业务键对应 794 次已完成运行。[测试范围与故障演练](https://github.com/BAIGUANGMEI/rustflow/blob/main/docs/soak.md)

## 复现实验 {#reproduce}

[复现命令与环境](https://github.com/BAIGUANGMEI/rustflow/tree/main/benchmarks/scale) · [原始样本](https://github.com/BAIGUANGMEI/rustflow/tree/main/docs/performance/0.6.6-scale) · [完整报告](https://github.com/BAIGUANGMEI/rustflow/blob/main/docs/benchmarks.md)

在仓库根目录执行以下命令，用已保存的样本校验统计结果和中英文表格。

```sh
python benchmarks/scale/results.py
python benchmarks/scale/tables.py
```
