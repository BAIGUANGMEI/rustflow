# 项目概览

**rustflow** 是一个用 Rust（`edition = "2024"`，`unsafe_code = "forbid"`）构建的开源动态工作流编排引擎，面向数据工程、ML 流水线与分布式任务编排：

- **本地开发**：一个 `rustflow` 二进制 + SQLite WAL 文件，几秒钟内即可拉起完整控制面、调度器、自动化引擎、gRPC API 与内嵌 Web 控制台。
- **生产部署**：通过 TOML 配置或 `RUSTFLOW_*` 环境变量零改代码切换至 PostgreSQL 17 集群与 Redis Streams / NATS JetStream 事件总线，按需对接 Process、Docker 或 Kubernetes Worker。
- **跨语言体验**：核心状态机、租约、日志批处理与并发控制下沉至 Rust 内核，Python 开发者通过 `PyO3` 原生绑定享受 `@flow` / `@task` 装饰器并自动释放 GIL。

## 核心能力一览

| 维度 | 能力说明 |
| --- | --- |
| **单二进制单端口** | 同一 TCP 端口同时承载 gRPC（`OrchestrationService` / `WorkerService` / `EventService`，`h2c`）、HTTP/JSON REST、SSE 实时流、Prometheus `/metrics`、OpenAPI `/docs` 与内嵌 Web UI |
| **双引擎持久化存储** | **SQLite WAL**（单写池 + 并发只读池物理分离）与 **PostgreSQL 17**（原生 `UUID`/`JSONB`/`TIMESTAMPTZ` + `FOR UPDATE SKIP LOCKED`），共享 10 场景一致性测试 |
| **亚微秒纯规则管道** | `RulePipeline` 完全 I/O 无关，内置终态保护、取消传播、缓存短路、并发闸门与指数退避重试，经 `proptest` 属性测试验证 |
| **Hybrid Push+Pull Worker** | `WorkNotifyHub` 实时推送 + 250ms 拉取兜底，MiniJinja 动态模板渲染，支持 **Process**、**Docker** 与 **Kubernetes**（`--features kubernetes`）三种驱动 |
| **事件驱动自动化** | `EventIngestor` 先落库后扇出；滑窗 **Reactive** 阈值触发与 `DelayQueue` **Proactive** SLA 超时/解除触发（含重启自动恢复） |
| **生产治理能力（M5–M7）** | 优先级工作队列、`slot_decay_per_second` 衰减、JSON Schema 校验、多调度/冲突策略、**Artifacts 产出物**、**Task DAG 拓扑**、全局与实时 SSE **日志流**、强类型加密 **Blocks**、**RBAC / Basic Auth / DB API Keys / Workspaces / 审计日志** 与 CLI **profiles** |

## 内置 Web UI

启动服务后访问 `http://127.0.0.1:4200/` 即可打开零外部 CDN 依赖的 **Orchestration Workbench**（支持深浅色主题与 **EN / 中文** 实时切换）：

- **监控视图**：总览仪表盘、运行记录（内置 **甘特图 / DAG** SVG 拓扑切换、**Artifacts** 渲染与按任务筛选的实时 SSE 日志）、事件流与**全局日志（Global Logs）**。
- **运维视图**：部署管理、资源池与队列、并发限额、自动化规则、**Blocks**（强类型加密连接器）、变量与密钥，以及 **Access & Audit**（API Keys、Workspaces 与审计日志）。

![rustflow 内置 Web UI 总览仪表盘截图](/assets/webui-dashboard.png)

![rustflow 滑出式运行详情抽屉与任务甘特图截图](/assets/webui-inspector.png)

## 验证范围与已知边界

- **10 场景双后端一致性套件**：SQLite `:memory:`、SQLite 文件 WAL、PostgreSQL 17 全部通过。
- **真实外部基础设施集成**：Redis 7 Streams、NATS 2 JetStream、Docker 守护进程（`python:3.12-slim`）与 PyO3 Python SDK 端到端测试均已实测通过。
- **已知边界**：`KubernetesDriver` 当前完成编译、模板渲染、`build_job_manifest` 与状态机单测，尚未在真实 K8s 集群执行 Job；HTTPS Webhook 已完成 `rustls` 配置与协议校验测试，尚未对带证书的外部 HTTPS 接收端做实机握手测试。

## 下一步

- 查看 [快速开始](/zh/guide/quickstart)，几分钟内启动本地控制面并运行第一个 Flow。
- 直接打开 [在线交互 Demo](/zh/demo)，免安装体验核心编排机制与 REST API。
- 阅读 [系统架构](/zh/guide/architecture) 与 [API 参考](/zh/api/reference)。
