<div align="center">

# rustflow

**用 Rust 构建的高性能动态工作流编排引擎**

汲取 Prefect 的代码优先开发体验，兼顾**单二进制 + SQLite 开箱即用**与 **PostgreSQL + Redis/NATS 生产集群**

<p>
  <a href="README.md">English</a> | <b>简体中文</b>
</p>

<p>
  <img alt="Rust 1.95+" src="https://img.shields.io/badge/Rust-1.95%2B-orange?logo=rust&logoColor=white" />
  <img alt="Edition 2024" src="https://img.shields.io/badge/Edition-2024-blue" />
  <img alt="unsafe_code forbid" src="https://img.shields.io/badge/unsafe__code-forbid-success" />
  <img alt="Release v0.6.5" src="https://img.shields.io/badge/version-v0.6.5-informational" />
  <img alt="License" src="https://img.shields.io/badge/license-Apache--2.0%20OR%20MIT-green" />
</p>

<p>
  <a href="#核心特性">核心特性</a> ·
  <a href="#内置-web-ui">Web UI</a> ·
  <a href="#系统架构">架构设计</a> ·
  <a href="#快速开始">快速开始</a> ·
  <a href="#性能对比与基准图表">性能对比</a> ·
  <a href="https://baiguangmei.github.io/rustflow/zh/">在线文档站</a> ·
  <a href="#文档导航">文档</a>
</p>

</div>

---

## 产品简介

**rustflow** 是一个面向数据工程、ML 流水线与分布式任务编排的开源工作流引擎。它没有沉重的 DAG 静态编译限制，也不需要启动一堆外部组件才能跑起来：

- **本地开发**：一个 `rustflow` 二进制 + SQLite WAL 文件，几秒钟内即可拉起完整控制面、调度器、自动化引擎、gRPC API 与 Web 控制台。
- **生产部署**：通过配置文件或 `RUSTFLOW_*` 环境变量零代码切换至 PostgreSQL 17 集群与 Redis Streams / NATS JetStream 事件总线，并按需对接 Process、Docker 或 Kubernetes Worker。
- **跨语言体验**：核心状态机、租约、日志批处理与并发控制下沉至 Rust 内核，Python 开发者通过 `PyO3` 原生绑定享受 `@flow` / `@task` 装饰器并自动释放 GIL。

## 核心特性

| 维度 | 能力说明 |
| --- | --- |
| **单二进制单端口** | 同一 TCP 端口同时承载 gRPC（`OrchestrationService` / `WorkerService` / `EventService`，`h2c`）、HTTP/JSON REST、SSE 实时流、Prometheus `/metrics`、OpenAPI `/docs` 与内置 Web UI |
| **双引擎持久化存储** | **SQLite WAL**（单写池 + 并发只读池物理分离）与 **PostgreSQL 17**（原生 `UUID`/`JSONB`/`TIMESTAMPTZ` + `FOR UPDATE SKIP LOCKED` 无重复认领），共享 19 场景一致性测试 |
| **纳秒级纯规则管道** | `RulePipeline` 完全 I/O 无关，内置终态保护、取消传播、缓存短路、并发闸门与指数退避重试，经 `proptest` 属性测试验证 |
| **调度、队列与限流衰减** | 支持 Cron（`chrono-tz`）、锚定 Interval 与 RRule；多 Schedule 绑定、并发冲突策略（`enqueue` / `cancel_new` / `cancel_old`）、重启错失补偿（`skip` / `catch_up_latest` / `catch_up_all`）与逾期过期策略；优先级 **Work Queues**；令牌桶小数级速率衰减 `slot_decay_per_second`；JSON Schema 参数校验 |
| **Python 闭环（M8–M9）** | PyO3 免常驻 `flow.deploy()`、原子并发认领 `flow.serve()`、`python -m rustflow execute`、声明式 `pull_steps`（`git_clone` / `s3_pull` / `http_archive` / `set_working_directory`），以及 Worker 子进程/容器裸 `stdout`/`stderr` 实时流式上报 |
| **Hybrid Push+Pull Worker** | `WorkNotifyHub` 实时推送 + 250ms 拉取兜底，取消信号实时强杀子进程，Worker 会话追踪与孤儿任务恢复，优雅排空（`--drain-timeout-secs`），MiniJinja `base_job_template` 动态渲染，支持 **Process**、**Docker** 与 **Kubernetes**（`--features kubernetes`）三种执行驱动 |
| **事件驱动自动化** | `EventIngestor` 先落库后扇出；支持滑窗 **Reactive** 阈值触发与 `DelayQueue` **Proactive** SLA 超时/解除触发（含重启自动恢复），内置部署触发、任务取消、HTTP/HTTPS Webhook 与告警日志动作 |
| **安全治理与可观测** | **Artifacts** 产出物、交互式 **Task DAG** 拓扑、全局实时 SSE **日志流**、强类型 AES-256-GCM 加密 **Blocks** 与 **Variables**、**RBAC**（`Admin`/`Operator`/`Viewer`）、Basic Auth / 作用域 DB API Keys、**Workspaces** 与**审计日志** |
| **优雅关机与安全** | 共享 `CancellationToken` 贯通 SSE、gRPC 长流与后台守护服务；出站 Webhook 支持 `rustls` + `webpki-roots` TLS；全工作区启用 `unsafe_code = "forbid"` |

## 内置 Web UI

启动服务后访问 `http://127.0.0.1:4200/` 即可打开零外部 CDN 依赖的 **Orchestration Workbench**——前端源码位于 `web/`（**React 19 + TypeScript + Vite 6 + Tailwind CSS v4 + TanStack Query v5 + `@xyflow/react`**），构建产物直接内嵌进单二进制（纯 `cargo build` 无需 Node 环境；内置深色/浅色主题、**EN / 中文** 实时切换与 `Ctrl/Cmd+K` 全局命令面板）：

![rustflow 内置 Web UI 总览仪表盘截图](docs/assets/webui-dashboard.png)

![rustflow 滑出式运行详情抽屉与交互式任务 DAG 拓扑截图](docs/assets/webui-inspector.png)

- **12 个视图与零闪烁数据层**：基于 TanStack Query 按当前视图按需拉取并配合 `keepPreviousData`，使用基于 `fetch()` 的 SSE 流（支持 `Bearer`、`Basic Auth` 与 `X-Rustflow-Workspace` 请求头，密钥不拼接到 URL）；覆盖监控（`Overview`、`Flow Runs`、`Artifacts`、`Global Logs`、`Event Stream`）与运维（`Flows & Deployments`、`Work Pools`、`Concurrency`、`Automations`、`Blocks`、`Variables & Secrets`、`Access & Audit`）。
- **总览与运行记录**：支持时间窗口切换（`1H / 6H / 24H / 7D / ALL`）、全局展示**时区切换器**（`Local` / `UTC` / IANA 时区）、堆叠执行吞吐图、可点击跳转筛选的状态环形图、耗时柱状图、**即将触发的调度**（`GET /api/v1/deployments/upcoming`）与工作池在线健康度（含 `draining` / `offline` 状态）；Flow Runs 支持 **Active / Upcoming / Past** 运行阶段分组、`Flow / Deployment / Work Pool / 级联 Work Queue` 多维筛选与**多选批量取消**。
- **运行抽屉与交互式 DAG**：可加宽抽屉内置 `@xyflow/react` 交互式 **Task DAG**（缩放/平移/全屏/`LR`/`TB` 切换/上下游血缘高亮，≥8 节点显示 MiniMap）、**任务甘特图**、**自动滚底日志台**、安全 GFM **Markdown / 表格 / 链接 / 进度条 / JSON 产出物**（`marked` + `DOMPurify`）、状态迁移耗时差与子流程钻取。
- **可视化构建器与权限控制**：新增顶层 **Artifacts 画廊**；Deployment 弹窗内置**可视化 `Pull Steps` 构建器**、**错失补偿与逾期策略配置**及**未来 5 次调度时间实时预览**（`POST /api/v1/schedules/preview`）；**可视化 Automation 触发器/动作构建器**（含预设与 JSON 双模）；Radix UI 下拉/开关原语与 Schema 驱动动态参数表单；支持 **Open / API Key (Bearer) / Basic Auth** 三模式切换弹窗。

## 系统架构

```mermaid
flowchart LR
    subgraph Clients["客户端与事件源"]
        PY["Python SDK (PyO3)"]
        RS["Rust SDK"]
        WH["HTTP / HTTPS Webhooks"]
        UI["Browser Web UI (SSE)"]
    end

    subgraph Server["rustflow-server (单端口 gRPC + HTTP)"]
        API["Axum HTTP + Tonic gRPC"]
        PIPE["RulePipeline (纯内存)"]
        SCHED["Scheduler & LeaseReaper"]
        AUTO["AutomationEngine (DelayQueue)"]
        MET["Prometheus /metrics"]
    end

    subgraph Infra["存储与事件总线"]
        DB["SQLite WAL / PostgreSQL 17"]
        BUS["InMemory / Redis Streams / NATS"]
    end

    subgraph Workers["执行层 (Hybrid Push + Pull)"]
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
<summary><b>展开查看 Workspace 目录与模块职责</b></summary>

```text
rustflow/
├── proto/rustflow/v1/          # 统一 Protobuf / gRPC 契约
├── config/                     # 配置模板（rustflow.example.toml）
├── web/                        # React 19 + TS + Vite 6 + Tailwind v4 工作台前端源码
├── website/                    # 中英文 VitePress 文档站与浏览器交互沙盒
├── docs/                       # 架构、部署、基准测试报告与图表资源
└── crates/
    ├── rustflow-core/          # 领域模型、UUIDv7 ID、状态机、figment 配置与 JSON Schema
    ├── rustflow-proto/         # Tonic/Prost 绑定（内置 vendored protoc）与无损互转
    ├── rustflow-storage/       # 15 个仓储 trait + SQLite WAL / PostgreSQL 双实现
    ├── rustflow-orchestration/ # 纯内存 RulePipeline + proptest 属性测试 + criterion 基准
    ├── rustflow-schedule/      # Cron、固定间隔和 RRULE 的解析与触发时间计算
    ├── rustflow-services/      # Cron/Interval/RRule 调度器 + LeaseReaperService
    ├── rustflow-messaging/     # InMemory / Redis Streams / 可选 NATS JetStream 总线
    ├── rustflow-events/        # EventIngestor、HTTP/HTTPS ActionExecutor、AutomationEngine
    ├── rustflow-worker/        # MiniJinja 渲染、实时日志流 + Process / Docker / K8s 驱动
    ├── rustflow-server/        # 单端口 Axum 0.8 + Tonic 0.14 + SSE + OpenAPI + 内嵌 Web UI
    ├── rustflow-sdk-core/      # 跨语言 gRPC 客户端、LeaseGuard、LogBatcher
    ├── rustflow-sdk-rust/      # 异步 Rust SDK（FlowRunner / FlowContext / TaskContext）
    ├── rustflow-sdk-python/    # PyO3 0.30 + maturin Python SDK（@flow / @task / deploy / pull）
    ├── rustflow-bench/         # 端到端吞吐与 p50/p95/p99 延迟基准 CLI
    └── rustflow-cli/           # 单二进制入口（init-config / db / server / worker / 全套管理命令）
```

</details>

## 快速开始

### 1. 安装并启动单二进制本地模式（SQLite WAL）

从 [GitHub Releases](https://github.com/BAIGUANGMEI/rustflow/releases/tag/v0.6.5) 下载 `v0.6.5` 预编译单二进制（已内置 Web UI、SQLite/PostgreSQL、Redis/NATS 与 Process/Docker/Kubernetes 驱动，零外部依赖）：

**Linux（`x86_64`）**

```bash
VERSION=v0.6.5
TARGET=x86_64-unknown-linux-gnu
curl -fsSLO "https://github.com/BAIGUANGMEI/rustflow/releases/download/${VERSION}/rustflow-${VERSION}-${TARGET}.tar.gz"
curl -fsSLO "https://github.com/BAIGUANGMEI/rustflow/releases/download/${VERSION}/rustflow-${VERSION}-${TARGET}.tar.gz.sha256"
sha256sum -c "rustflow-${VERSION}-${TARGET}.tar.gz.sha256"
tar -xzf "rustflow-${VERSION}-${TARGET}.tar.gz"
sudo install -m 0755 rustflow /usr/local/bin/rustflow
```

**macOS（`aarch64` / Apple Silicon）**

```bash
VERSION=v0.6.5
TARGET=aarch64-apple-darwin
curl -fsSLO "https://github.com/BAIGUANGMEI/rustflow/releases/download/${VERSION}/rustflow-${VERSION}-${TARGET}.tar.gz"
curl -fsSLO "https://github.com/BAIGUANGMEI/rustflow/releases/download/${VERSION}/rustflow-${VERSION}-${TARGET}.tar.gz.sha256"
shasum -a 256 -c "rustflow-${VERSION}-${TARGET}.tar.gz.sha256"
tar -xzf "rustflow-${VERSION}-${TARGET}.tar.gz"
# 如遇 macOS 未签名隔离提示：xattr -d com.apple.quarantine ./rustflow
sudo install -m 0755 rustflow /usr/local/bin/rustflow
```

**Windows（`x64` / PowerShell）**

```powershell
$Version = "v0.6.5"
$Zip = "rustflow-$Version-x86_64-pc-windows-msvc.zip"
Invoke-WebRequest "https://github.com/BAIGUANGMEI/rustflow/releases/download/$Version/$Zip" -OutFile $Zip
Invoke-WebRequest "https://github.com/BAIGUANGMEI/rustflow/releases/download/$Version/$Zip.sha256" -OutFile "$Zip.sha256"
$Expected = (Get-Content "$Zip.sha256").Split(" ")[0].ToLower()
$Actual = (Get-FileHash $Zip -Algorithm SHA256).Hash.ToLower()
if ($Expected -ne $Actual) { throw "SHA256 mismatch: $Actual != $Expected" }
Expand-Archive -Path $Zip -DestinationPath "$HOME\.local\bin" -Force
# 将 $HOME\.local\bin 加入 PATH 后运行 rustflow version 验证
```

启动本地控制面：

```bash
rustflow version
rustflow init-config --output rustflow.toml
rustflow db migrate --config rustflow.toml
rustflow server start --config rustflow.toml
```

<details>
<summary><b>或从源码编译运行（需要 Rust 1.95+）</b></summary>

```bash
cargo run -p rustflow-cli -- init-config --output rustflow.toml
cargo run -p rustflow-cli -- db migrate --config rustflow.toml
cargo run -p rustflow-cli -- server start --config rustflow.toml
```

</details>

启动后可直接访问：
- Web UI：`http://127.0.0.1:4200/`
- 交互式 OpenAPI 3.1.0 调试器：`http://127.0.0.1:4200/docs`（规范文件 `/openapi.json`）
- Prometheus 指标：`http://127.0.0.1:4200/metrics`
- SSE 实时事件与日志流：`/api/v1/events/stream`、`/api/v1/logs/stream`
- 健康检查：`/healthz`、`/readyz`

### 2. 用 Python SDK 运行第一个工作流

从 [GitHub Releases](https://github.com/BAIGUANGMEI/rustflow/releases/tag/v0.6.5) 下载对应平台的 `abi3-py311` 预编译 `.whl`（要求 Python `>= 3.11`，**无需安装 Rust 工具链**）：

```bash
python -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\Activate.ps1
pip install ./rustflow-0.6.5-cp311-abi3-*.whl
```

<details>
<summary><b>或从源码构建 Python SDK</b></summary>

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

通过声明式 `pull_steps` 部署到工作池（Worker 调用 `python -m rustflow execute`，并将裸 `stdout`/`stderr` 实时流式推送到 SSE 与运行日志）：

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
<summary><b>查看 Rust SDK 最小示例</b></summary>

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

### 3. 启动多形态 Worker

```bash
# 本地子进程 Worker（SIGTERM/Ctrl+C 最多等待 30s 排空在途任务）
rustflow worker start --pool py-process --api-url http://127.0.0.1:4200 --drain-timeout-secs 30

# Docker 容器 Worker（默认开启 docker feature）
rustflow worker start --pool docker-pool --driver docker \
  --default-image python:3.12-slim --api-url http://127.0.0.1:4200

# Kubernetes Job Worker（需 --features kubernetes 编译）
cargo build --release -p rustflow-cli --features kubernetes
rustflow worker start --pool k8s-pool --driver kubernetes \
  --namespace batch-prod --default-image ghcr.io/example/rustflow-job:0.1.0 \
  --api-url http://rustflow-server:4200
```

### 4. 一键拉起生产集群（Docker Compose）

```bash
# 启动 PostgreSQL 17 + Redis 7 + rustflow-server + rustflow-worker
docker compose --profile app up -d --build

# 如需同时启动 NATS JetStream
docker compose --profile nats up -d nats
```

## 性能对比与基准图表

0.5 系列的[后台服务、调度与积压恢复实测](docs/benchmarks.md)覆盖完整服务端 gRPC 请求、集中到期和队列排空。请用空的临时数据库复测。

### 历史对照数据

> 以下数据全部来自本机 `--release` 模式实测（`Windows 10`，14 逻辑核，`rustc 1.96.0`），完整数据与测试口径见 [docs/benchmarks.md](docs/benchmarks.md)。

### 真实业务编排器对比（`rustflow` vs Prefect 3 vs Dagster）

所有引擎在同一台机器（`Windows 10`，14 逻辑核，`rustc 1.96.0`，独立 Python `3.12.12` 虚拟环境）上执行**完全相同的真实电商订单 ETL 业务代码**（[benchmarks/workloads.py](benchmarks/workloads.py)：每批 500 条 JSON 订单解析校验、汇率换算、区域/层级聚合与 SHA-256 摘要输出）。

![真实业务 ETL 对比图表：rustflow vs Prefect 3 vs Dagster](docs/assets/bench-orchestrators.svg)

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

*公平性与边界说明：Prefect `3.9.9` 连接单一专用 `uvicorn` 服务（`PREFECT_SERVER_EPHEMERAL_ENABLED=false`，全场景 0 失败），且具备更成熟的生态能力面。†Dagster `1.13.35` 使用 `execute_in_process()` 直写本地 SQLite（无服务端网络跳），重试项（\*）仅测原生 `RetryPolicy` + op 执行（2 tasks/flow）未包含跨 run 缓存跳过。复现脚本见 [benchmarks/compare_orchestrators.py](benchmarks/compare_orchestrators.py)。*

### 吞吐量对比：SQLite WAL vs PostgreSQL 17

![rustflow-bench SQLite WAL 与 PostgreSQL 17 吞吐量对比](docs/assets/bench-throughput.svg)

| 基准场景 | SQLite WAL (Ops/s) | SQLite p50 / p95 / p99 (ms) | PostgreSQL 17 (Ops/s) | PG 17 p50 / p95 / p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| `event_ingest_and_fanout` | **6,380.3** | 0.25 / 1.65 / 25.05 | **1,316.7** | 7.68 / 9.26 / 9.26 |
| `concurrency_lease_contention` | **3,773.8** | 1.06 / 1.90 / 28.09 | **260.8** | 30.40 / 50.97 / 70.05 |
| `work_claiming_contention` | **3,176.0** | 1.41 / 3.25 / 26.05 | **1,138.8** | 6.01 / 10.64 / 11.21 |
| `flow_run_lifecycle` | **685.9** | 6.56 / 35.03 / 38.76 | **318.6** | 22.99 / 41.48 / 53.58 |
| `grpc_end_to_end` | **122.9** | 63.19 / 109.19 / 149.45 | **72.7** | 102.14 / 138.61 / 151.61 |

*注：SQLite WAL 运行于本地 SSD 无网络开销；PostgreSQL 17 运行于本地 Docker Desktop 容器（loopback TCP）。`event_ingest_and_fanout` 的 `Ops/s` 为事件/秒，延迟列为每 10 条事件批次耗时。*

### 纯内存核心热路径（Criterion）

![RulePipeline 与 Schedule 计算耗时基准](docs/assets/bench-hotpath.svg)

一键复现基准测试：

```bash
cargo bench -p rustflow-orchestration --bench pipeline_bench -- --quick
cargo bench -p rustflow-services --bench schedule_bench -- --quick
cargo run --release -p rustflow-bench -- --iterations 200 --concurrency 8 --format markdown
```

### 工程架构定位对比

| 维度 | `rustflow` | 典型 Python 编排器 | 典型 JVM 编排器 |
| --- | --- | --- | --- |
| **部署形态** | 单一原生二进制（可选 Docker / K8s） | Python 运行时 + 多进程组件 | JVM + 较重常驻内存与启动时间 |
| **本地开箱体验** | 零外部依赖（SQLite WAL + 内存总线 + 内嵌 UI） | 往往需安装虚拟环境与较多依赖包 | 常需搭配数据库或容器栈 |
| **控制面协议** | 单端口 gRPC (`h2c`) + HTTP/JSON + SSE | 以 REST/HTTP 为主 | 多为 gRPC 或 REST |
| **并发与争用模型** | Rust Tokio 异步 + 读写池分离 / `SKIP LOCKED` | 受 GIL 与协程/进程模型约束 | 线程/协程池，内存开销相对较高 |
| **状态评估与 SLA** | 亚微秒纯内存 `RulePipeline` + 持久化 `DelayQueue` | 通常耦合数据库轮询与服务 I/O | 依赖外部定时轮询或队列 |

*说明：上表仅作客观架构与工程取舍对比，不包含未实测的第三方竞品跑分。*

## 验证与测试覆盖

- **19 场景双后端一致性套件**：已在 SQLite `:memory:` 与 SQLite 文件 WAL 全量通过（PostgreSQL 17 套件在 CI 中执行，本地需提供 `RUSTFLOW_TEST_POSTGRES_URL` 后 `--ignored` 运行）。
- **真实外部基础设施集成**：Redis 7 Streams、NATS 2 JetStream、Docker 守护进程（`python:3.12-slim`）与 PyO3 Python SDK 端到端测试均已实测通过。
- **已知边界**：`KubernetesDriver` 已通过作业清单测试，并使用真实 Kubernetes 客户端和内存模拟 API 测试了状态轮询、取消、日志与清理。尚未在真实集群运行 Job。Webhook 已测试 `rustls` 初始化、协议校验与本机 HTTP 请求，尚未连接使用可信证书的外部 HTTPS 接收端。

## 路线图

- [x] **M0** — 工作区底座、Protobuf 契约、`figment` 配置、SQLite/PostgreSQL 双引擎仓储与一致性测试
- [x] **M1** — 纯内存 `RulePipeline`、单端口 gRPC+HTTP Server、`rustflow-sdk-core` / `rustflow-sdk-rust`
- [x] **M2** — Deployments、Cron/Interval/RRule 调度器、`LeaseReaperService`、Hybrid Push+Pull Worker、PyO3 Python SDK
- [x] **M3** — `InMemory`/`Redis`/`NATS` 事件总线、Reactive/Proactive 自动化引擎、SSE、Prometheus `/metrics`、内置 Web UI、`DockerDriver`
- [x] **M4** — 流式优雅关机、HTTPS Webhook、`KubernetesDriver`、NATS 实机测试、`criterion` 与 `rustflow-bench` 基准、`v0.1.0` 发布打包与文档
- [x] **M5** — Python `async`/`submit`/`map`/子流谱系/`ResultStore`/`flow.serve()`、API Key 鉴权、AES-256-GCM 密钥与 Variables、`parameter_schema` 动态表单、Backfill 补数、多活 `--role`/跨节点取消中继/原子桶计数、WorkPool 暂停生效与完整管理 CLI
- [x] **M6** — P1 Work Queues（优先级 + 队列级并发上限）、令牌桶 `slot_decay_per_second` 速率衰减、JSON Schema 校验与动态表单、Deployment 并发上限 / 冲突策略与多 Schedule 绑定
- [x] **M7** — P2 Artifacts 产出物、Task DAG 拓扑视图、全局与实时 SSE 日志流、强类型加密 Blocks、RBAC / Basic Auth / DB API Keys / Workspaces / 审计日志与 CLI Profiles 全套运维命令
- [x] **M8** — Python 闭环：`POST /api/v1/flows`、Deployment `entrypoint`/`working_dir`、`python -m rustflow execute`（含标准库 `logging` 桥接与参数反序列化）、免常驻 `flow.deploy(...)`、原子并发 `flow.serve(...)` 与 Worker 取消信号强杀联动
- [x] **M9** — Deployment 动态代码分发 `pull_steps`（`git_clone` / `s3_pull` / `http_archive` / `set_working_directory`，对接加密 Blocks 与路径穿越防护）及 Worker 子进程/容器裸 `stdout`/`stderr` 实时行流上报（SSE 与持久化 Run Logs）
- [x] **M10** — 现代化内嵌 Web UI 工作台升级（`web/` React 19 + TypeScript + Vite 6 + Tailwind v4 + TanStack Query v5 + `@xyflow/react`）：12 个完整视图（含独立 Artifacts 画廊）、交互式 Task DAG 拓扑、`Ctrl/Cmd+K` 命令面板、可视化 `Pull Steps` 与 `Automations` 构建器、实时调度预览 API（`GET /api/v1/deployments/upcoming`、`POST /api/v1/schedules/preview`）、多维运行筛选与批量取消、Basic + Bearer fetch-SSE 鉴权、Vitest 测试集与 CI `web-ui` 任务
- [x] **M11** — 重启韧性（`misfire_policy`、`catchup_window_secs`、`late_run_expiration_secs`、`[scheduler]`/`[reaper]` 配置、Worker 会话追踪、孤儿任务恢复、`StreamWork` 背压重入队、`--drain-timeout-secs` 优雅排空）、全局展示时区、`Active` / `Upcoming` / `Past` 运行阶段分组、Radix UI 表单原语与全栈审计加固

## 文档导航

- [在线文档站与交互式沙盒 (GitHub Pages)](https://baiguangmei.github.io/rustflow/zh/)
- [API 文档 (docs/api.md)](docs/api.md)（服务启动后可直接访问 `/docs` 与 `/openapi.json`）
- [架构设计 (docs/architecture.md)](docs/architecture.md)
- [部署指南 (docs/deployment.md)](docs/deployment.md)
- [性能基准报告 (docs/benchmarks.md)](docs/benchmarks.md)
- [变更日志 (CHANGELOG.md)](CHANGELOG.md)
- [贡献指南 (CONTRIBUTING.md)](CONTRIBUTING.md)

## 开源协议

本项目基于 [Apache-2.0](LICENSE-APACHE) OR [MIT](LICENSE-MIT) 双协议开源。
