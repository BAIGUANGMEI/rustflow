# 项目概览

**rustflow** 是一个用 Rust（`edition = "2024"`，`unsafe_code = "forbid"`）构建的开源动态工作流编排引擎，面向数据工程、ML 流水线与分布式任务编排：

- **本地开发**：一个 `rustflow` 二进制 + SQLite WAL 文件，几秒钟内即可拉起完整控制面、调度器、自动化引擎、gRPC API 与内嵌 Web 控制台。
- **生产部署**：通过 TOML 配置或 `RUSTFLOW_*` 环境变量零改代码切换至 PostgreSQL 17 集群与 Redis Streams / NATS JetStream 事件总线，按需对接 Process、Docker 或 Kubernetes Worker。
- **跨语言体验**：核心状态机、租约、日志批处理与并发控制下沉至 Rust 内核，Python 开发者通过 `PyO3` 原生绑定享受 `@flow` / `@task` 装饰器并自动释放 GIL。

## 核心能力一览

| 维度 | 能力说明 |
| --- | --- |
| **单二进制单端口** | 同一 TCP 端口同时承载 gRPC（`OrchestrationService` / `WorkerService` / `EventService`，`h2c`）、HTTP/JSON REST、SSE 实时流、Prometheus `/metrics`、OpenAPI `/docs` 与内嵌 Web UI |
| **双引擎持久化存储** | **SQLite WAL**（单写池 + 并发只读池物理分离）与 **PostgreSQL 17**（原生 `UUID`/`JSONB`/`TIMESTAMPTZ` + `FOR UPDATE SKIP LOCKED`），15 个仓储 trait 共享 19 场景一致性测试 |
| **亚微秒纯规则管道** | `RulePipeline` 完全 I/O 无关，内置终态保护、取消传播、缓存短路、并发闸门与指数退避重试，经 `proptest` 属性测试验证 |
| **Hybrid Push+Pull Worker** | `WorkNotifyHub` 实时推送 + 250ms 拉取兜底，MiniJinja 动态模板渲染，支持 **Process**、**Docker** 与 **Kubernetes**（`--features kubernetes`）三种驱动 |
| **事件驱动自动化** | `EventIngestor` 先落库后扇出；滑窗 **Reactive** 阈值触发与 `DelayQueue` **Proactive** SLA 超时/解除触发（含重启自动恢复） |
| **治理、韧性、Python 闭环与工作台（M5–M11）** | 优先级工作队列、`slot_decay_per_second` 衰减、JSON Schema 校验、多调度/冲突策略、重启韧性（`misfire_policy`、逾期过期、孤儿任务恢复、`--drain-timeout-secs` 优雅排空）、`flow.deploy()`、原子 `flow.serve()`、`python -m rustflow execute`、`pull_steps`、Worker 实时 `stdout`/`stderr` 日志流、**Artifacts**、交互式 **Task DAG**、全局实时 SSE **日志流**、强类型加密 **Blocks**、**RBAC / Basic Auth / DB API Keys / Workspaces / 审计日志**、CLI **profiles** 与内嵌 **React 19 工作台** |

## 内置 Web UI

启动服务后访问 `http://127.0.0.1:4200/` 即可打开零外部 CDN 依赖的 **Orchestration Workbench**——前端源码位于 `web/`（**React 19 + TypeScript + Vite 6 + Tailwind v4 + TanStack Query v5 + `@xyflow/react`**）并内嵌进单二进制（纯 `cargo build` 无需 Node；支持深浅色主题、**EN / 中文** 切换与 `Ctrl/Cmd+K` 全局命令面板）：

- **监控视图**：总览仪表盘（时间窗口吞吐、全局展示时区切换器、状态环形图、即将触发调度与含 `draining`/`offline` 的工作池健康度）、运行记录（`Active` / `Upcoming` / `Past` 阶段分组、多维筛选、批量取消、可加宽运行抽屉内置交互式 **Task DAG**、甘特图、Follow Tail 日志台与安全 GFM Markdown **Artifacts**）、顶层 **Artifacts 画廊**、**全局日志**与事件流。
- **运维视图**：流程与部署（多调度、**未来 5 次触发实时预览**、可视化 **`Pull Steps`** 构建器）、工作池与队列、并发限额、自动化规则（可视化触发器/动作构建器与预设）、**Blocks**、变量与密钥，以及 **Access & Audit**（支持 Open / Bearer / Basic Auth 弹窗）。

### 通过反向代理访问工作台

将 `/`、`/assets/*` 和 `/docs` 转发到相同版本的服务端。打开新页面、查看任务依赖图或显示 Markdown 时，工作台会按需加载脚本。如果升级前打开的标签页提示加载失败，请先保存尚未提交的修改，再重新加载该标签页。

服务端支持预压缩的 gzip 文件。请让代理遵循 `Vary: Accept-Encoding`，并透传 `ETag` 与 `If-None-Match`。只有文件名包含内容哈希的 `/assets/chunk-*.js` 可以长期缓存。每次访问时，HTML、`app.js` 和 `app.css` 都需要向服务端确认是否有更新。API、SSE 与 gRPC 应单独配置缓存策略。

![rustflow 内置 Web UI 总览仪表盘截图](/assets/webui-dashboard.png)

![rustflow 滑出式运行详情抽屉与交互式任务 DAG 拓扑截图](/assets/webui-inspector.png)

## 验证范围与已知边界

- **19 场景双后端一致性套件**：SQLite `:memory:` 与 SQLite 文件 WAL 全部通过（PostgreSQL 17 套件在 CI 中执行，本地需设置 `RUSTFLOW_TEST_POSTGRES_URL` 后 `--ignored` 运行）。
- **真实外部基础设施集成**：Redis 7 Streams、NATS 2 JetStream、Docker 守护进程（`python:3.12-slim`）与 PyO3 Python SDK 端到端测试均已实测通过。
- **已知边界**：`KubernetesDriver` 已通过作业清单测试，并使用真实 Kubernetes 客户端和内存模拟 API 测试了状态轮询、取消、日志与清理。尚未在真实集群运行 Job。Webhook 已测试 `rustls` 初始化、协议校验与本机 HTTP 请求，尚未连接使用可信证书的外部 HTTPS 接收端。

## 下一步

- 查看 [快速开始](/zh/guide/quickstart)，几分钟内启动本地控制面并运行第一个 Flow。
- 直接打开 [在线交互 Demo](/zh/demo)，免安装体验核心编排机制与 REST API。
- 阅读 [系统架构](/zh/guide/architecture) 与 [API 参考](/zh/api/reference)。
