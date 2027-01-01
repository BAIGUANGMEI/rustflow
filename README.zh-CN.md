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
  <img alt="Release v0.6.6" src="https://img.shields.io/badge/version-v0.6.6-informational" />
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

从 [GitHub Releases](https://github.com/BAIGUANGMEI/rustflow/releases/tag/v0.6.6) 下载 `v0.6.6` 预编译单二进制（已内置 Web UI、SQLite/PostgreSQL、Redis/NATS 与 Process/Docker/Kubernetes 驱动，零外部依赖）：

**Linux（`x86_64`）**

```bash
VERSION=v0.6.6
TARGET=x86_64-unknown-linux-gnu
curl -fsSLO "https://github.com/BAIGUANGMEI/rustflow/releases/download/${VERSION}/rustflow-${VERSION}-${TARGET}.tar.gz"
curl -fsSLO "https://github.com/BAIGUANGMEI/rustflow/releases/download/${VERSION}/rustflow-${VERSION}-${TARGET}.tar.gz.sha256"
sha256sum -c "rustflow-${VERSION}-${TARGET}.tar.gz.sha256"
tar -xzf "rustflow-${VERSION}-${TARGET}.tar.gz"
sudo install -m 0755 rustflow /usr/local/bin/rustflow
```

**macOS（`aarch64` / Apple Silicon）**

```bash
VERSION=v0.6.6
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
$Version = "v0.6.6"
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

从 [GitHub Releases](https://github.com/BAIGUANGMEI/rustflow/releases/tag/v0.6.6) 下载对应平台的 `abi3-py311` 预编译 `.whl`（要求 Python `>= 3.11`，**无需安装 Rust 工具链**）：

```bash
python -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\Activate.ps1
pip install ./rustflow-0.6.6-cp311-abi3-*.whl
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

### 五个工作流平台的订单处理实测

五个平台在同一台 Linux Docker 主机上依次运行，分别使用全新的 PostgreSQL 17 数据库。每个平台执行 **1,008 条工作流**，每条工作流用 5 个相互依赖的 Python 任务处理 1,000 笔合成订单。共计 5,040 条计时工作流全部通过结果摘要校验，数据库中的工作流和任务完成数均符合预期。

![五个平台在 1、4、16 并发下的吞吐量，以及 16 并发下从提交到确认完成的耗时分布](docs/assets/order-etl-066.svg)

<!-- scale:services -->

| 平台 | 1 并发（条/秒） | 4 并发（条/秒） | 16 并发（条/秒） | 16 并发 P50（毫秒） | 16 并发 P95（毫秒） |
|---|---:|---:|---:|---:|---:|
| Windmill 1.924.2 | 3.33 | 12.63 | 41.36 | 422.8 | 438.9 |
| rustflow 0.6.6 | 3.19 | 10.89 | 39.32 | 418.5 | 533.6 |
| Apache Airflow 3.4.1 | 0.66 | 2.27 | 3.90 | 4,084.2 | 5,053.5 |
| Dagster 1.13.35 | 0.72 | 2.51 | 3.84 | 4,063.1 | 5,392.5 |
| Prefect 3.10.0 | 0.55 | 1.89 | 3.83 | 4,107.4 | 4,964.7 |

16 并发下，Windmill 和 rustflow 的吞吐量分别为 **41.36** 和 **39.32 条工作流/秒**，P95 耗时分别为 **439** 和 **534 毫秒**。Airflow、Dagster 和 Prefect 的三轮吞吐量范围有重叠。[纯 Python 串行基线](docs/performance/0.6.6-scale/summary.csv)执行相同业务逻辑，单批耗时中位数为 2.72 毫秒。

左图的点表示三轮吞吐量中位数，误差线表示最小值到最大值。右图包含每个平台在 16 并发下的全部 720 条记录，耗时覆盖提交、排队、执行及确认完成。客户端每隔 100 毫秒查询一次状态，因此部分样本呈带状分布。

每个平台的服务和 Worker 共用 8 个逻辑核，数据库与压测客户端分别使用另外 4 核和 2 核。调度方式、任务间的数据传递和状态轮询都会影响结果，不能据此推算多节点集群容量。

### rustflow v0.6.6 压力测试

![七组固定负载下 SQLite WAL 与 PostgreSQL 17 的耗时中位数和三轮范围](docs/assets/storage-stress-066.svg)

Windows 上的原生基准使用 release 构建，分别连接本地 SQLite 文件和 Docker 中的 PostgreSQL。在 PostgreSQL 上，128 个并发客户端每秒认领 **17,888** 条运行。另一组 gRPC 测试用 64 并发执行 1,000 条双任务工作流，客户端全部完成用时 **8.68 秒**，从开始到后台投递全部排空共用 **17.13 秒**。

<details>
<summary>查看状态转换与调度计算微基准</summary>

![13 项纯内存计算的样本分布和均值的 95% 自助法置信区间](docs/assets/hotpaths-066.svg)

每项包含 100 个 Criterion 样本，耗时不含数据库读写和网络通信。

</details>

[详细结果与适用范围](docs/benchmarks.md) · [原始数据](docs/performance/0.6.6-scale/) · [复现命令](benchmarks/scale/README.md)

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
