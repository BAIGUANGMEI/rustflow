# API 参考

`rustflow-server` 在**单一 TCP 端口**（默认 `http://127.0.0.1:4200`）上同时提供 **HTTP/1.1 + HTTP/2 JSON REST、SSE、Prometheus 指标、Webhook、内嵌 Web UI 与 gRPC (`h2c`)**。

- 本地服务交互调试器：`GET http://127.0.0.1:4200/docs`
- OpenAPI 3.1.0 文档：`GET http://127.0.0.1:4200/openapi.json`
- 浏览器内虚拟调试器：[在线交互 Demo → REST API 实时调试器](/zh/demo)

## 鉴权、RBAC 与错误格式

当配置任意静态凭据（`server.api_keys`、`server.scoped_keys`、`server.basic_auth`）、`server.require_auth = true` 或存在任意数据库 API Key 记录（即使最后一把被吊销或过期也不回退为匿名开放）时，所有 `/api/v1/*` 与 gRPC 服务均要求认证（支持 `Authorization: Bearer <key>`、`x-api-key: <key>`、`Authorization: Basic <base64(user:pass)>` 或 SSE `?api_key=<key>`）。未开启 `require_auth` 且无静态凭据/DB Key 时自动保持本地 open-admin 模式。

角色矩阵：`viewer`（只读）、`operator`（读取 + 运维写入）、`admin`（完整权限，含 API Keys、Workspaces 与审计日志）。`X-Rustflow-Workspace: <name>` 当前用于隔离治理接口（`auth/keys`、`workspaces` 与 `audit-logs`），业务数据表在 M12 行级多租户隔离落地前于同一服务实例内共享；开启 `server.strict_workspace_isolation = true` 可阻断跨租户绕过共享业务路由。`/healthz`、`/readyz`、`/metrics`、`/openapi.json`、`/docs`、`/` 与 `/assets/*` 无需认证即可访问；`POST /webhooks/{slug}` 在配置 `server.webhook_secrets` 时校验 HMAC-SHA256 签名，否则在鉴权启用且未设 `server.allow_unauthenticated_webhooks = true` 时要求认证。

错误体统一为 `{ "error": "..." }`：

| `RustflowError` | HTTP 状态码 |
| --- | --- |
| `InvalidInput`、`Serialization` | `400 Bad Request` |
| `NotFound` | `404 Not Found` |
| `Conflict`、`VersionMismatch`、`InvalidStateTransition` | `409 Conflict` |
| `ConcurrencyLimitExceeded` | `429 Too Many Requests` |
| `Config`、`Database`、`Internal` | `500 Internal Server Error` |
| `/readyz` 存储探针失败 | `503 Service Unavailable` |

## REST、SSE 与 Webhook 端点

### 系统与可观测性

| 方法与路径 | 说明 |
| --- | --- |
| `GET /healthz` | 存活探针（`{"status":"ok"}`） |
| `GET /readyz` | 就绪探针，校验数据库连通性（`200` / `503`） |
| `GET /metrics` | Prometheus 文本指标（`0.0.4`） |
| `GET /openapi.json` | OpenAPI 3.1.0 规范文档 |
| `GET /api/v1/stats` | 返回 `storage_backend`、`messaging_broker` 与原子计数器快照 |
| `GET /api/v1/overview` | `work_pool_count`、`online_worker_count` 和 `enabled_automation_count` 统计全库。`work_pools` 按名称升序预览前 5 个池，含各池 Worker 总数 `workers`、在线数 `online` 和排空中数量 `draining`。暂停池计入总数。 |

### Flow 与 FlowRun

| 方法与路径 | 参数 / 请求体 | 响应 |
| --- | --- | --- |
| `GET /api/v1/flows` | `?limit=50&offset=0` | `200 { "flows": Flow[] }` |
| `POST /api/v1/flows` | `{ namespace?, name, labels? }` | `200 { "flow": Flow }` |
| `GET /api/v1/flow-runs` | `?flow_id&deployment_id&work_pool_id&work_queue_id&root_flow_run_id&state_type&state_types&phase&limit=50&offset=0` | `200 { "flow_runs": FlowRun[] }` |
| `GET /api/v1/flow-runs/{id}` | 路径参数 `id` | `200 { "flow_run": FlowRun, "task_runs": TaskRun[], "artifacts": Artifact[] }` |
| `GET /api/v1/flow-runs/{id}/transitions` | 路径参数 `id` | `200 { "transitions": StateTransition[] }` |
| `GET /api/v1/flow-runs/{id}/logs` | 路径参数 `id`，`?task_run_id&level&q&since&until&limit=200&offset=0` | `200 { "logs": LogEntry[] }` |
| `POST /api/v1/flow-runs/{id}/cancel` | 可选 `{ "reason": "..." }` | `200 { "flow_run": FlowRun }` |

**重复注册流程**。在 v0.2.3 及更高版本中，按相同的 `namespace` 和 `name` 注册时，省略 `labels` 或通过 HTTP 传入 `null` 会保留已有标签和更新时间。新流程的标签默认为 `{}`。传入 JSON 对象会整体替换标签，传入 `{}` 会清空标签。工作台中留空即可保留标签。

gRPC 客户端可省略 `UpsertFlow.labels_json` 或将其设为空字符串。非空的 `labels_json` 和 `CreateFlowRun.parameters_json` 必须编码为 JSON 对象。Rust SDK 可通过 `FlowOptions::with_labels` 指定替换值。请先升级所有服务端，再升级 SDK 和 Worker。旧客户端仍可能主动发送 `{}`。

**幂等创建运行记录**。`CreateFlowRun.idempotency_key` 可省略。提供时，键在同一存储中全局唯一，不能为空或纯空白。同一调用重试时，流程、部署、工作池、父任务、根流程运行的 ID 及参数必须保持一致。参数对象的字段顺序不影响比较。不匹配时返回 `FailedPrecondition`，匹配时返回原运行记录。

规范 `StateType` 值：`scheduled`、`pending`、`running`、`paused`、`awaiting_retry`、`awaiting_concurrency_slot`、`cancelling`、`completed`、`failed`、`crashed`、`cancelled`。

### Deployments

| 方法与路径 | 请求体 | 响应 |
| --- | --- | --- |
| `GET /api/v1/deployments` | `?limit=50&offset=0` | `200 { "deployments": Deployment[] }` |
| `GET /api/v1/deployments/upcoming` | `?limit=20&horizon_hours=168`（`limit` 1–100，`horizon_hours` 1–720） | `200 { "upcoming": UpcomingRun[] }` |
| `POST /api/v1/deployments` | `{ flow_id, work_pool_id?, work_queue_id?, name, schedule?, schedules?, parameters?, parameter_schema?, concurrency_limit?, collision_strategy?, misfire_policy?, catchup_window_secs?, late_run_expiration_secs?, entrypoint?, working_dir?, pull_steps?, paused? }` | `200 { "deployment": Deployment }` |
| `DELETE /api/v1/deployments/{id}` | 路径参数 `id` | `200 { "deleted": boolean }` |
| `POST /api/v1/deployments/{id}/run` | 可选 `{ parameters?, name? }`（合并并执行 Schema 校验） | `201 { "flow_run": FlowRun }` |
| `POST /api/v1/deployments/{id}/backfill` | `{ start_time, end_time, max_runs?, parameters?, name_prefix? }` | `201 { "flow_runs": FlowRun[], "count": number }` |
| `POST /api/v1/schedules/preview` | `{ schedules: Schedule[], default_anchor?: string, count?: 5, horizon_hours?: 720 }` | `200 { "occurrences": string[] }`（表达式非法返回 `400`） |

编辑已有部署时，调用 `POST /api/v1/schedules/preview` 应把部署的 `created_at` 作为 `default_anchor`（RFC 3339）传入。规则中显式指定的 `anchor_time` 或 RRULE 的 `DTSTART` 优先。新建部署时可省略起点，按当前时间预览。

```json
{
  "default_anchor": "2020-01-01T00:05:07Z",
  "schedules": [
    {"kind": "rrule", "rrule": "FREQ=MINUTELY;INTERVAL=15", "timezone": "Asia/Shanghai"}
  ],
  "count": 3
}
```

此规则在每小时的第 05、20、35、50 分钟的第 7 秒触发。预览最多接受 32 条规则，返回数量范围为 1–25，预览时长为 1–8,760 小时，默认 720 小时。结果为空表示该时间范围内没有触发计划。`GET /api/v1/deployments/upcoming` 会在所有已启用且含调度规则的部署中选出最近的 `limit` 条记录。同一部署的重合时间只保留一次，不同部署可以同时触发。

#### 部署拉取步骤

`pull_steps` 是有序数组。`git_clone` 需要非空的 `repository`，`set_working_directory` 需要非空的 `directory`，`http_archive` 需要 HTTP(S) `url`，`s3_pull` 需要填写 `bucket` 或 `s3_bucket_block`。Block 引用使用文档的准确名称，类型由步骤决定。

HTTP 压缩包和 S3 步骤接受可选整数 `max_bytes`（1 至 104857600）和 `max_files`（1 至 10000）。省略或传入 `null` 时采用上限。压缩包目录也计入条目数，S3 前缀下载跨页累计。每个压缩包另有 512 MiB 解压上限。旧服务端会丢弃上述两个字段，使用前请升级全部服务端及执行环境。

```json
[
  {"kind": "http_archive", "url": "https://example.org/jobs.zip", "max_bytes": 8388608, "max_files": 120},
  {"kind": "set_working_directory", "directory": "jobs"}
]
```

### WorkPool、WorkQueue、Worker 与并发限额

工作池和队列的 GET 接口支持 `name` 精确查找，结果仍为数组。队列名称会去掉首尾空白。POST 默认按名称创建或更新。部署客户端可以传入 `if_not_exists: true`，仅在记录不存在时创建。已存在或并发创建的配置将原样返回，包括暂停状态、作业模板、优先级和并发限制。旧服务端会忽略该字段，请先升级所有服务端。

| 方法与路径 | 请求体 / 查询 | 响应 |
| --- | --- | --- |
| `GET /api/v1/work-pools` | `?name&summary=false&limit=50&offset=0` | `200 { "work_pools": WorkPool[] }` 默认返回完整工作池。`summary=true` 只返回 `id`、`name`、`pool_type` 和 `paused`，精确名称与分页仍然有效。 |
| `POST /api/v1/work-pools` | `{ name, pool_type, base_job_template?, paused?, if_not_exists? }` | `200 { "work_pool": WorkPool }` |
| `GET /api/v1/work-pools/{id}/workers` | 路径参数 `id` | `200 { "workers": Worker[] }` |
| `GET /api/v1/work-pools/{id}/queues` | 路径参数 `id`, `?name` | `200 { "work_queues": WorkQueue[] }` |
| `POST /api/v1/work-pools/{id}/queues` | `{ name, priority?, concurrency_limit?, paused?, description?, if_not_exists? }` | `200 { "work_queue": WorkQueue }` |
| `GET /api/v1/work-queues/{id}` | 路径参数 `id` | `200 { "work_queue": WorkQueue }` |
| `DELETE /api/v1/work-queues/{id}` | 路径参数 `id` | `200 { "deleted": boolean }` |
| `GET /api/v1/concurrency-limits` | `?limit=100&offset=0` | `200 { "limits": ConcurrencyLimit[] }` |
| `POST /api/v1/concurrency-limits` | `{ tag, max_slots, slot_decay_per_second?, active? }` | `200 { "limit": ConcurrencyLimit }` |

### 认证、RBAC、Workspaces 与审计日志

| 方法与路径 | 参数 / 请求体 | 响应 |
| --- | --- | --- |
| `GET /api/v1/auth/whoami` | — | `200 { "principal": AuthPrincipal }` |
| `GET /api/v1/auth/keys` | 仅 Admin | `200 { "api_keys": ApiKeyRecord[] }`（仅返回前缀与元数据） |
| `POST /api/v1/auth/keys` | 仅 Admin `{ name, role?, workspace?, expires_at? }` | `201 { "record": ApiKeyRecord, "api_key": string }`（明文仅返回一次） |
| `DELETE /api/v1/auth/keys/{id}` | 仅 Admin | `200 { "revoked": boolean }` |
| `GET /api/v1/workspaces` | — | `200 { "workspaces": Workspace[] }` |
| `POST /api/v1/workspaces` | 仅 Admin `{ name, description? }` | `200 { "workspace": Workspace }` |
| `DELETE /api/v1/workspaces/{name}` | 仅 Admin（禁止删除 `default`） | `200 { "deleted": boolean }` |
| `GET /api/v1/audit-logs` | 仅 Admin `?actor&workspace&method&since&until&limit=100&offset=0` | `200 { "audit_logs": AuditLogEntry[] }` |

### 全局日志与实时日志流（`LogHub`）

| 方法与路径 | 参数 / 请求体 | 响应 |
| --- | --- | --- |
| `GET /api/v1/logs` | `?flow_run_id&task_run_id&level&q&since&until&limit=200&offset=0` | `200 { "logs": LogEntry[] }` |
| `POST /api/v1/logs` | 单条日志或 `{ "logs": LogItem[] }` | `201 { "accepted": number }` |
| `GET /api/v1/logs/stream` | `?flow_run_id&task_run_id&level&q` | `200 text/event-stream`（`LogEntry` JSON 事件） |

### Artifacts 产出物

| 方法与路径 | 参数 / 请求体 | 响应 |
| --- | --- | --- |
| `GET /api/v1/artifacts` | `?flow_run_id&task_run_id&key&kind&limit=100&offset=0` | `200 { "artifacts": Artifact[] }` |
| `POST /api/v1/artifacts` | `{ key?, kind, flow_run_id?, task_run_id?, description?, data }`（`markdown` \| `table` \| `link` \| `progress` \| `json`） | `201 { "artifact": Artifact }` |
| `GET /api/v1/artifacts/{id}` | 路径参数 `id` | `200 { "artifact": Artifact }` |
| `DELETE /api/v1/artifacts/{id}` | 路径参数 `id` | `200 { "deleted": boolean }` |

### 强类型 Blocks 与加密连接器

内置类型：`secret-credential`、`postgres-connector`、`aws-credentials`、`slack-webhook`、`s3-bucket`、`http-webhook`。敏感字段按 JSON Schema 校验并在配置 `server.secret_key` 时使用 AES-256-GCM 静态加密，列表与写入响应自动脱敏，`GET /api/v1/blocks/{type_slug}/{name}` 返回解密值。

| 方法与路径 | 参数 / 请求体 | 响应 |
| --- | --- | --- |
| `GET /api/v1/block-types` | — | `200 { "block_types": BlockType[] }` |
| `POST /api/v1/block-types` | `{ slug, display_name, description?, schema, secret_fields? }` | `200 { "block_type": BlockType }` |
| `GET /api/v1/blocks` | `?block_type_slug&limit=100&offset=0` | `200 { "blocks": BlockDocument[] }`（敏感字段脱敏） |
| `POST /api/v1/blocks` | `{ block_type_slug, name, data, description? }` | `200 { "block": BlockDocument }`（敏感字段脱敏） |
| `GET /api/v1/blocks/{type_slug}/{name}` | 路径参数 `type_slug`、`name` | `200 { "block": BlockDocument }`（返回解密值） |
| `DELETE /api/v1/blocks/{type_slug}/{name}` | 路径参数 `type_slug`、`name` | `200 { "deleted": boolean }` |

### Variables、Events、Webhooks 与 Automations

| 方法与路径 | 请求体 / 查询 | 响应 |
| --- | --- | --- |
| `GET /api/v1/variables` | `?limit=100&offset=0` | `200 { "variables": Variable[] }`（密钥脱敏为 `"********"`） |
| `GET /api/v1/variables/{key}` | 路径参数 `key` | `200 { "variable": Variable }`（配置 `secret_key` 时自动解密） |
| `POST /api/v1/variables` | `{ key, value, is_secret?, description? }` | `200 { "variable": Variable }` |
| `DELETE /api/v1/variables/{key}` | 路径参数 `key` | `200 { "deleted": true }` |
| `GET /api/v1/events` | `?name_prefix&resource_kind&resource_id&limit=100&offset=0` | `200 { "events": Event[] }` |
| `GET /api/v1/events/stream` | `?name_prefix&resource_kind` | `200 text/event-stream` |
| `POST /webhooks/{slug}` | 任意 JSON 对象 | `202 { "event": Event }` |
| `GET /api/v1/automations` | `?limit=50&offset=0` | `200 { "automations": Automation[] }` |
| `POST /api/v1/automations` | `{ name, enabled?, trigger, actions }` | `200 { "automation": Automation }` |
| `DELETE /api/v1/automations/{id}` | 路径参数 `id` | `200 { "deleted": boolean }` |

## gRPC 服务 (`rustflow.v1`，单端口 `h2c`)

- **`OrchestrationService`**：`UpsertFlow`、`CreateFlowRun`、`GetFlowRun`、`ListFlowRuns`、`CreateTaskRun`、`ProposeFlowRunState`、`ProposeTaskRunState`、`AcquireConcurrencyLease`、`RenewConcurrencyLease`、`ReleaseConcurrencyLease`、`StreamLogs`、`SubscribeSignals`。
- **`WorkerService`**：`RegisterWorker`、`Heartbeat`、`StreamWork`、`PollWork`、`PollDeploymentWork`、`ReportInfraEvent`。
- **`EventService`**：`IngestEvents`、`SubscribeEvents`。

```bash
grpcurl -plaintext \
  -import-path proto \
  -proto rustflow/v1/orchestration.proto \
  -d '{"namespace":"analytics","name":"demo-flow"}' \
  127.0.0.1:4200 rustflow.v1.OrchestrationService/UpsertFlow
```
