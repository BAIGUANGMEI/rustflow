# 系统架构

`rustflow` 是基于 Rust Edition 2024（`unsafe_code = "forbid"`）构建的动态代码优先工作流编排引擎，在单一 TCP 端口上同时暴露 gRPC (`h2c`)、HTTP/JSON REST、SSE 与内嵌 Web UI，兼顾单二进制 SQLite 部署与横向扩展的 PostgreSQL 集群。

<ArchitectureDiagram />

## Workspace 模块结构

```text
rustflow/
├── proto/rustflow/v1/          # 统一 Protobuf / gRPC 契约
├── config/                     # 配置模板（rustflow.example.toml）
├── docs/                       # 架构、部署、基准测试报告与图表资源
└── crates/
    ├── rustflow-core/          # 领域模型、UUIDv7 ID、状态机、figment 分层配置
    ├── rustflow-proto/         # Tonic/Prost 绑定（内置 vendored protoc）与互转
    ├── rustflow-storage/       # 仓储 trait + SQLite WAL / PostgreSQL 双实现
    ├── rustflow-orchestration/ # 纯内存 RulePipeline + proptest 属性测试 + criterion 基准
    ├── rustflow-schedule/      # Cron、固定间隔和 RRULE 的解析与触发时间计算
    ├── rustflow-services/      # Cron/Interval/RRule 调度器 + LeaseReaperService
    ├── rustflow-messaging/     # InMemory / Redis Streams / 可选 NATS JetStream 总线
    ├── rustflow-events/        # EventIngestor、HTTP/HTTPS ActionExecutor、AutomationEngine
    ├── rustflow-worker/        # MiniJinja 模板渲染 + Process / Docker / Kubernetes 驱动
    ├── rustflow-server/        # 单端口 Axum 0.8 + Tonic 0.14 + SSE + Prometheus + Web UI
    ├── rustflow-sdk-core/      # 跨语言 gRPC 客户端、LeaseGuard、LogBatcher
    ├── rustflow-sdk-rust/      # 异步 Rust SDK（FlowRunner / FlowContext / TaskContext）
    ├── rustflow-sdk-python/    # PyO3 0.30 + maturin Python SDK（@flow / @task / 日志）
    ├── rustflow-bench/         # 端到端吞吐与 p50/p95/p99 延迟基准 CLI
    └── rustflow-cli/           # 单二进制入口（server / worker / db / 管理命令）
```

## 单端口复用与优雅关机

`rustflow-server` 在 HTTP/1.1 + HTTP/2 (`h2c`) 上将 Axum 0.8 路由（显式不设置 `.fallback(...)`）与 Tonic 0.14 的 `Routes::into_axum_router()` 合并：

- **gRPC**：`OrchestrationService`（12 RPC）、`WorkerService`（5 RPC）、`EventService`（2 RPC）。
- **HTTP**：`GET /`、`GET /docs`、`GET /openapi.json`、`GET /healthz`、`GET /readyz`、`GET /metrics`、`GET /api/v1/stats`、`POST /webhooks/{slug}`、`GET /api/v1/events`、`GET /api/v1/events/stream`（SSE）、广播 **`LogHub`**（`GET/POST /api/v1/logs`、SSE `GET /api/v1/logs/stream`），以及 Flow、FlowRun、Artifacts、强类型 Blocks、Deployment、WorkPool、WorkQueue、ConcurrencyLimit、Variable、Automation、API Keys、Workspaces 与审计日志 REST API。
- **鉴权与治理中间件**：可选 `Admin`/`Operator`/`Viewer` RBAC，支持静态 `api_keys`、`scoped_keys`、HTTP `basic_auth`、SHA-256 哈希存储的动态 DB `api_keys`（`rf_*`）、`X-Rustflow-Workspace` 隔离与自动 `audit_logs` 审计记录。

共享 `CancellationToken` 贯通 SSE、`SubscribeEvents`、`StreamWork`、`SubscribeSignals` 与后台守护服务（`SchedulerService`、`LeaseReaperService`、`AutomationEngine`），确保关机时所有长流迅速排空。

## 双引擎存储模型

| 维度 | SQLite（单二进制默认） | PostgreSQL 17（生产集群） |
| --- | --- | --- |
| 并发模型 | WAL 模式 + 物理读写分离（`write_pool` max=1 + 并发只读 `read_pool`） | 原生 MVCC + `FOR UPDATE` / `FOR UPDATE SKIP LOCKED` |
| UUID | 规范 36 位小写带连字符 `TEXT`（UUIDv7 按时间序排列） | 原生 `UUID` |
| 时间戳 | `INTEGER` UTC 微秒 epoch | 原生 `TIMESTAMPTZ`（微秒对齐） |
| JSON | `TEXT` | 原生 `JSONB` |
| 动态筛选 | `sea-query` 参数化 SQL + 字面量 `LIKE ... ESCAPE '\'` | `sea-query` 参数化 SQL + 字面量 `LIKE ... ESCAPE '\'` |

同一套 19 场景一致性套件（`crates/rustflow-storage/tests/conformance.rs`）覆盖全部 15 个仓储 trait，同时支持 SQLite `:memory:`、SQLite 文件 WAL 与 PostgreSQL 17。

截至 **M11（`0011` 迁移）**，SQLite 与 PostgreSQL 均包含 `task_runs.upstream_task_run_ids(_json)` DAG 谱系字段、`artifacts`、`block_types`、`blocks`、`workspaces`（默认内置 `default`）、`api_keys`（SHA-256 哈希）、`audit_logs`、`LogRepo::query_logs`（转义 `LIKE`）、`AutomationRepo::delete_automation`、Deployment 的 `entrypoint`/`working_dir`/`pull_steps`/错失补偿策略、Worker 会话追踪，以及 `automation_event_dedup`（含 `automation_buckets.last_event_id`）事件去重表与字段。

## 日志传输与恢复

| 来源 | 队列容量 | 发送条件 | 临时错误重试 |
| --- | ---: | --- | --- |
| Rust 和 Python SDK 默认设置 | 4,096 | 满 64 条或每 100 毫秒 | 最多 3 次 |
| Worker 的每个任务 | 2,048 | 满 32 条或每 100 毫秒 | 2 次，分别等待 50 和 150 毫秒 |

遇到 gRPC 的 `Unavailable` 或 `DeadlineExceeded` 错误时，SDK 和 Worker 会用原日志 ID 和时间戳重试。请在运行时退出前关闭 SDK 会话，等待队列排空。任务结束后，Worker 最多等待 5 秒发送剩余日志。队列满、重试耗尽或强制关机都可能导致日志丢失。SDK 的 `LogSender::emit` 按 UTF-8 字符边界拆分超长消息，队列需要能容纳全部片段。直接调用 `StreamLogs` 时，每条记录编码后最多 4 MiB。

服务端在收到 128 条日志、首条记录等待 100 毫秒或文本量达到 2 MiB 时写入一批。单条超过 2 MiB 且符合传输限制的日志会单独写入。SQLite 和 PostgreSQL 保留每个 UUID 首次提交的记录。只有新增记录会触发实时通知并计入本次响应的 `accepted`。如果首次响应丢失，重试可能返回零，此时整批日志可能已经入库。gRPC 空 ID 和 REST 写入每次请求都会生成新 ID。PostgreSQL 将日志和 Worker 诊断信息中的空字节显示为 `␀`（U+2400），SQLite 保留原文。

`GET /api/v1/logs/stream` 推送当前连接所在服务实例的新日志。需要补齐历史时，先用 `report_gaps=true` 订阅，再调用 `GET /api/v1/logs` 查询历史，按 ID 合并。重连或收到 `gap` 事件后再次查询。广播缓冲区由所有订阅共享，溢出的记录可能在当前筛选范围之外。多实例部署时，请定期查询历史以补齐其他实例写入的记录。

## 纯内存编排规则管道 (`RulePipeline`)

`rustflow-orchestration` 完全无 I/O，所有状态迁移提议依次经过：

1. `TerminalStateGuardRule`：禁止离开 `Completed`、`Failed`、`Crashed`、`Cancelled` 终态。
2. `CancellationPropagatorRule`：当父 Flow 处于 `Cancelling` / `Cancelled` 时，立即中止子任务的非终态转换。
3. `CacheLookupRule`：若存在匹配 `cache_key` 的历史完成结果，将 `Running` 短路为 `Completed`。
4. `ConcurrencyGateRule`：槽位耗尽时延迟转换；获取成功时将租约元数据写入状态详情。
5. `RetryPolicyRule`：在 `max_retries` 范围内将 `Failed` 转为带指数退避的 `AwaitingRetry`。

## Hybrid Push+Pull Worker 与事件自动化

- **`WorkNotifyHub`** 提供实时任务推送并辅以 250ms 拉取兜底；配合原子 `claim_pending_flow_runs` 与优先级工作队列避免队头阻塞与重复认领。
- 如果服务端领取任务后无法读取部署配置，任务会回到 `scheduled` 状态并显示为 `AwaitingDeployment`。在 30 秒重试间隔内，Worker 可以继续领取其他任务。逾期判断仍使用原计划时间。若反复出现此状态，请检查服务端日志、部署入口和代码拉取步骤。
- **执行驱动**：`ProcessDriver`（本地子进程）、`DockerDriver`（`bollard 0.22`，默认开启）与 `KubernetesDriver`（`kube 5.3`，`--features kubernetes`）。
- **事件总线与自动化**：`EventIngestor` 先落库后扇出至 `InMemoryBroker` / `RedisStreamsBroker` / `NatsBroker`。Reactive 规则采用原子 SQL 桶计数消除多副本竞态；Proactive 规则基于 `DelayQueue` 并在启动时通过 `recover_pending_buckets()` 自动恢复。
