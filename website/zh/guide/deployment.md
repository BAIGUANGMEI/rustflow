# 部署与运维配置

配置加载遵循 `figment` 分层优先级（**从低到高**）：

1. 内置默认值
2. `--config` 指定的 TOML 文件
3. `RUSTFLOW_` 前缀环境变量（`__` 作为嵌套分隔符）

## 1. 默认配置模板（`config/rustflow.example.toml`）

```toml
[server]
host = "127.0.0.1"
port = 4200
graceful_shutdown_secs = 30
role = "all" # "all" | "api" | "background"
# api_keys = ["replace-with-strong-token"]
# secret_key = "replace-with-master-encryption-key"

[storage]
backend = "sqlite"
path = "./rustflow.db"
max_read_connections = 4
busy_timeout_ms = 5000

[messaging]
backend = "in_memory"
channel_capacity = 4096

[scheduler]
poll_interval_secs = 5
lookahead_secs = 60
max_runs_per_deployment = 10
default_catchup_window_secs = 300
default_late_run_expiration_secs = 0

[reaper]
interval_secs = 5
worker_stale_after_secs = 60
startup_grace_secs = 60
pending_timeout_secs = 120
orphan_pending_action = "requeue" # "requeue" | "crash"
orphan_running_action = "crash"   # "requeue" | "crash"
max_orphan_requeues = 3

[observability]
log_level = "info"
log_format = "pretty" # "pretty" | "json"
```

## 2. 部署到集群 {#cluster}

使用 PostgreSQL 存储数据，各实例共用 Redis Streams 或 NATS JetStream。部署到 Kubernetes 时，可用 [Helm Chart](https://github.com/BAIGUANGMEI/rustflow/tree/main/deploy/helm/rustflow) 安装服务端并按需启用 Worker。

多个副本分担调度时，在连接同一个 PostgreSQL 数据库的所有调度副本上设置 `RUSTFLOW_SCHEDULER__SHARDING=true`，并保持时间参数一致。调度分片默认关闭。

无需重新编译即可切换后端：

```bash
export RUSTFLOW_SERVER__HOST=0.0.0.0
export RUSTFLOW_SERVER__PORT=4200
export RUSTFLOW_STORAGE__BACKEND=postgres
export RUSTFLOW_STORAGE__URL=postgres://rustflow:secret@pg:5432/rustflow
export RUSTFLOW_STORAGE__MAX_CONNECTIONS=20
export RUSTFLOW_STORAGE__MIN_CONNECTIONS=2
export RUSTFLOW_STORAGE__ACQUIRE_TIMEOUT_SECS=10
export RUSTFLOW_MESSAGING__BACKEND=redis
export RUSTFLOW_MESSAGING__URL=redis://redis:6379
export RUSTFLOW_MESSAGING__STREAM_PREFIX=rustflow:events
export RUSTFLOW_OBSERVABILITY__LOG_FORMAT=json

rustflow server start
```

发行版已内置 NATS 支持。从源码构建时可用 `--features rustflow-messaging/nats` 启用。

```toml
[messaging]
backend = "nats"
url = "nats://nats:4222"
stream_name = "RUSTFLOW_EVENTS"
```

或直接使用 Docker Compose 启动：

```bash
docker compose --profile app up -d --build
# 可选：启动 NATS JetStream
docker compose --profile nats up -d nats
```

## 3. Worker 作业模板（MiniJinja）

### Docker 资源池模板

```json
{
  "image": "python:{{ flow_run.parameters.py_tag | default('3.12-slim') }}",
  "command": ["python", "-c", "print('hello from docker')"],
  "env": {
    "TARGET_ENV": "{{ flow_run.parameters.env | default('prod') }}"
  }
}
```

### Kubernetes Worker（`--features kubernetes`）

```bash
cargo build --release -p rustflow-cli --features kubernetes
rustflow worker start \
  --pool k8s-pool \
  --driver kubernetes \
  --namespace batch-prod \
  --default-image ghcr.io/example/rustflow-job:0.1.0 \
  --api-url http://rustflow-server:4200
```

在每个目标命名空间中，为 Worker 的 ServiceAccount 授予 `batch` API 组中 `jobs` 的 `create`、`delete` 权限，以及 `jobs/status` 的 `get` 权限。读取日志还需要核心 API 组中 `pods` 的 `list` 权限和 `pods/log` 的 `get` 权限。

### Worker 启动检查

请先升级所有服务端，再重启 CLI Worker。Worker 领取任务后会先订阅取消信号，再查询运行状态。只有任务仍为 `Pending` 且版本与领取时一致，Worker 才会请求启动。服务端会同时核对版本、工作池、任务归属和当前会话。收到 `process_started` 确认后，Worker 才会调用驱动。处于 `draining` 状态的 Worker 仍可完成已领取的任务。

建立订阅、查询状态、上报带版本号的启动前失败或取消时，如果遇到 `Unavailable` 或 `DeadlineExceeded`，Worker 最多重试两次。每项操作连同重试共用 15 秒。检查失败或确认前控制流断开时，Worker 会跳过启动。启动请求的回包丢失时，Worker 不会重复上报启动。仍处于 `Pending` 的任务可由回收服务按 `pending_timeout_secs` 和孤立任务策略处理。

取消请求可能与创建进程同时发生。Worker 在等待启动确认和驱动运行期间都会监听取消信号。涉及外部写入的任务应支持幂等执行。

### Worker 日志与退出

升级 CLI 后请重启 Worker。Process 和 Docker 会在作业运行期间转发标准输出与标准错误，去掉行尾的 LF 或 CRLF，并把超长行拆成每段最多 64 KiB 的 UTF-8 文本。队列满时可能丢弃部分片段。驱动会为每路输出单独保留最后 4 KiB 用于诊断。需要完整留存时，请另行写入持久化日志系统。

- **Process** 在直接子进程退出后最多等待 500 毫秒收集输出。后台进程若要继续运行，请重定向它们的标准输出和标准错误。超过等待时间的内容可能丢失。
- **Docker** 在启动前连接容器的原始输出。若连接被拒绝或 5 秒内没有成功，会改用 Docker 日志接口。这种情况下，日志驱动在切分长行时可能已替换部分字符。Worker 在容器退出后最多等待 2 秒收集剩余输出。如果创建容器期间收到取消信号，Worker 拿到容器 ID 后会跳过启动，并按该 ID 请求强制删除。
- **Kubernetes** 在 Job 结束后读取 Pod 合并日志，最多 200 行、64 KiB，查找 Pod 和获取日志合计最多 5 秒。作业成功时记为 INFO，失败时记为 ERROR。获取日志超时会保留作业实际结果。创建 Job 和单次状态查询各限 30 秒。连续三次查询失败后，Worker 会报告失败并尝试清理。删除请求最多等 10 秒，若清理失败，请在集群中核查残留 Job。

上报最终基础设施事件之前，Worker 最多等待 5 秒发送队列中的日志。

## 4. 安全治理、RBAC、Workspaces 与多活控制

- **本地无鉴权透明模式**：当未配置任何静态凭据（`server.api_keys`、`server.scoped_keys`、`server.basic_auth`）、未开启 `server.require_auth = true` 且数据库中不存在任何 API Key 记录时，本地请求自动以 open-admin 模式运行。一旦创建过 DB Key，即便最后一把过期或吊销，服务也会保持 fail-closed 鉴权状态。
- **RBAC 权限模型（`viewer` / `operator` / `admin`）**：启用鉴权后，`/api/v1/*` 与所有 gRPC 服务均执行常量时间校验（支持 `Authorization: Bearer`、`x-api-key`、`Authorization: Basic` 与 SSE `?api_key=`）。`viewer` 只读；`operator` 可执行运维写入；`admin` 管理 API Key、Workspaces 与审计日志。
- **作用域静态密钥与 Basic Auth**：支持配置 `server.scoped_keys` 与 `server.basic_auth`，也可通过 `POST /api/v1/auth/keys` 或 `rustflow auth key create` 签发可吊销的 SHA-256 哈希 DB Key（`rf_*`）。
- **Workspace 范围与审计日志**：`X-Rustflow-Workspace: <name>`（默认 `default`）当前隔离治理接口；业务数据表在 M12 行级多租户隔离落地前仍于单实例内共享，开启 `server.strict_workspace_isolation = true` 可立即阻断跨租户绕过共享业务路由。所有变更与治理操作自动写入 `audit_logs`（`GET /api/v1/audit-logs`）。
- **Webhook 鉴权与签名**：支持在 `[server.webhook_secrets]` 中配置按 slug 生效的 HMAC-SHA256 密钥（校验 `X-Rustflow-Webhook-Signature: sha256=<hex>`，兼容别名 `X-Rustflow-Signature-256` 与 `X-Rustflow-Webhook-Token`）；启用鉴权后若未设置 `server.allow_unauthenticated_webhooks = true`，未签名请求同样需要携带凭据。
- **静态密钥加密**：配置 `server.secret_key` 后，`is_secret = true` 的变量及 Block 的 `secret_fields` 自动使用 AES-256-GCM 加密存储。
- **多活进程角色**：使用 `--role api` 部署无状态 API 副本，使用 `--role background` 部署调度/回收/自动化后台副本；取消信号通过 `EventBroker` 跨节点中继。

## 5. 重启韧性与优雅排空

- **错失补偿策略（`[scheduler]` 与部署级配置）**：支持 `skip`、`catch_up_latest` 与 `catch_up_all`，并通过 `catchup_window_secs`（默认 `300s`）与可选 `late_run_expiration_secs`（`0` 表示不过期）控制补跑窗口。调度器优先生成未来前瞻运行，避免补偿积压饿死正常计划。
  - `catch_up_all` 每轮只扫描有限页数。每个调度器在内存中记录已确认的进度，达到扫描或创建上限后，下一轮从尚未处理的时间点继续。重启或更新部署后，调度器会重新检查有效窗口，数据库中的幂等键可防止重复创建。
- **孤儿任务恢复（`[reaper]`）**：通过 `workers.session_id` 追踪每次 Worker 会话，并在服务启动后的 `startup_grace_secs`（默认 `60s`）宽限期内暂缓恢复判定；失联 `pending` 运行默认 `requeue`（上限 `max_orphan_requeues = 3`），失联 `running` 运行默认 `crash`。
- **Worker 优雅排空**：通过 `--drain-timeout-secs <秒>`（默认 `30`，环境变量 `RUSTFLOW_WORKER_DRAIN_TIMEOUT_SECS`）配置退出等待时间；收到 `SIGTERM` / `Ctrl+C` 后先上报 `draining`，待在途任务收尾后再置为 `offline`。

### 启用前检查调度规则

尚未写完的规则可以保存为暂停的部署。启用时会逐条校验非空的 `schedules` 列表。列表为空时，使用旧客户端的 `schedule` 字段。更新被拒绝时，已保存的版本保持不变。按错误中从零开始的下标找到对应规则，修改后再启用。固定间隔支持 1 至 9,223,372,036,854 之间的整数秒。

在工作台中，`DTSTART` 和 `RRULE` 应分行填写。删除规则时请使用移除按钮，移除最后一条规则后部署改为手动触发。直接请求预览接口时，将部署创建时间传为[默认起点](../api/reference.md#deployments)。

长期运行的任务如果按实际经过的时间触发，可使用固定间隔。如果按当地时间触发，可使用简单的 RRULE。例如 `FREQ=MINUTELY;INTERVAL=15` 会沿用原起点的分钟偏移和秒数。UTC 和 `Etc/` 固定时区下，从每秒到每周的简单规则可跳过历史周期，支持 `COUNT` 和 `UNTIL`。其他时区使用这项优化需要间隔至少一分钟且不含 `COUNT`。带日历筛选、额外日期、排除日期或多条 RRULE 的规则仍有可能超过 50,000 步扫描上限。规则格式正确也可能在计算时达到上限，建议先预览目标时间范围。

## 6. Prometheus 关键指标

抓取 `GET /metrics`（`text/plain; version=0.0.4`）：

- `rustflow_flow_runs_created_total` / `completed_total` / `failed_total` / `cancelled_total` / `crashed_total`
- `rustflow_task_runs_created_total` / `completed_total` / `failed_total`
- `rustflow_events_ingested_total`
- `rustflow_automations_triggered_total`
- `rustflow_webhook_requests_total`

### 等待恢复与探针

用 `/livez` 检查进程存活。仅在 `/readyz` 返回 200 时接收流量，该接口同时检查存储与持久化队列容量。
消息代理断开时，系统仍可缓存事件，`/healthz` 可能返回 `degraded`。
投递队列查询失败或超过两秒时，`/healthz` 返回 503。请将探针超时设置为大于两秒。

使用操作员或管理员密钥进入工作台的**等待中心**，查看待处理的计时器、信号与审批。
通过**查找等待**输入执行 ID 和等待键，可以查询已处理记录。
打开挂起的部署运行，点击**查看等待**即可就地处理。

| 观测结果 | 排查建议 |
| --- | --- |
| `rustflow_collector_up == 0` | 检查数据库延迟、锁和连接池。采集失败时省略相应指标，仍可读取其他指标。 |
| `rustflow_wait_wake_runs{status="blocked"} > 0` | 等待已结束，部署可能被暂停、删除或更改了路由。恢复前核对工作池和队列。 |
| `rustflow_wait_wake_runs{status="ready"}` 持续偏高 | 检查后台服务，以及 `rustflow_wait_wake_failures_total` 和 `rustflow_wait_wake_scan_errors_total` 的增长速率。 |
| `rustflow_wait_pending{kind="approval"}` 增长 | 查看审批截止时间及最久等待时长，确认是否符合预期。 |

对同时运行后台服务的进程，检查 `rustflow_wait_wake_last_scan_timestamp_seconds`。
成功扫描空页也会更新这个时间戳。仅运行 API 的进程始终为零。

同一数据库的多个副本共享积压数量，汇总时取最大值。进程计数器先计算速率再求和。另行监控抓取失败。
每轮最多扫描四页，每页 128 个运行，后续轮次会重试失败的状态变更。
多副本并发恢复时会校验版本，外部操作仍需自行保证幂等。
