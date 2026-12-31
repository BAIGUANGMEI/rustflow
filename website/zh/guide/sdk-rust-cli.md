# Rust SDK 与 CLI

## 异步 Rust SDK (`rustflow-sdk-rust`)

基于 `rustflow-sdk-core`（内置 `LeaseGuard`、`LogBatcher` 与指数退避重试）提供类型安全的 `FlowRunner` API：

```rust
use std::time::Duration;
use rustflow_sdk_rust::{ClientConfig, FlowOptions, FlowRunner, RustflowClient, TaskOptions};

let client = RustflowClient::connect(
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

### 重试一次流程调用

为每次逻辑调用分配一个独立的幂等键，网络重试时沿用这个键。例如，每天的作业可以使用 `FlowOptions::new("analytics", "daily-etl").with_idempotency_key("analytics/daily-etl/2026-12-31")`。主动重新运行时请换新键。

如果创建成功后响应丢失，`FlowRunner` 可以接续参数相同且尚未开始的 `Pending` 记录。运行开始后，使用同一幂等键再次调用会返回 `SdkError::Aborted`，业务代码不会重复执行。历史记录无法还原 Rust 泛型返回值。两个调用同时尝试启动同一条待运行记录时，版本检查只允许其中一个成功。

创建流程运行时提供幂等键，客户端会在收到 `Unavailable` 或 `DeadlineExceeded` 时重试。未提供幂等键的流程创建、任务创建和并发租约申请可能已在响应丢失前提交。SDK 会返回传输错误，请在再次操作前核对运行记录或已用并发名额。任务代码本身的失败仍按任务重试配置处理。

## 单二进制 CLI (`rustflow`)

所有管理子命令均支持 `--api-url`（环境变量 `RUSTFLOW_API_URL`，回退至当前激活的 `profiles.json`，默认 `http://127.0.0.1:4200`）、`--api-key`（`RUSTFLOW_API_KEY`）、`--workspace`（`RUSTFLOW_WORKSPACE` → `X-Rustflow-Workspace`）与 `--json` 机器可读输出。

### 服务、数据库与 Worker

| 命令 | 说明 |
| --- | --- |
| `rustflow init-config [--output <path>] [--force]` | 生成带注释的默认 TOML 配置文件 |
| `rustflow db migrate [--config <path>]` | 执行数据库迁移并校验连通性 |
| `rustflow db status [--config <path>]` | 检查数据库连通性（不执行迁移） |
| `rustflow server start [--config] [--host] [--port] [--role all\|api\|background]` | 启动单端口 gRPC + HTTP/JSON + Web UI 服务 |
| `rustflow worker start --pool <name> [--name] [--workspace] [--driver process\|docker\|kubernetes] [--max-concurrent] [--drain-timeout-secs]` | 启动指定驱动的 Worker（省略 `--name` 时自动生成进程唯一名称） |
| `rustflow version` | 打印版本与已启用的存储后端 |

### 控制面管理命令

| 命令组 | 子命令 |
| --- | --- |
| `flow` | `list` |
| `run` | `list [--flow-id] [--state] [--limit]`、`inspect <id>`、`cancel <id> [--reason]`、`logs <id> [--task-run-id] [--level] [--search] [--follow] [--limit]` |
| `deployment` | `list`、`trigger <id> [--name] [--params]`、`backfill <id> --start <iso> --end <iso> [--max-runs] [--params]`、`pause <id>`、`resume <id>`、`delete <id>` |
| `work-pool` | `list`、`create <name> [--type process\|docker\|kubernetes] [--template]`、`pause <name>`、`resume <name>` |
| `work-queue` | `list --pool <pool>`、`create --pool <pool> --name <name> [--priority] [--concurrency-limit] [--paused] [--description]`、`pause <id>`、`resume <id>`、`delete <id>` |
| `concurrency` | `list`、`set <tag> --max-slots <n> [--decay <rate>] [--inactive]` |
| `variable` | `list`、`get <key>`、`set <key> <value> [--secret] [--description]`、`delete <key>` |
| `artifact` | `list [--flow-run-id] [--key] [--kind]`、`get <id>`、`create --kind <k> --data <json> [--key] [--flow-run-id] [--task-run-id] [--description]`、`delete <id>` |
| `block` | `types`、`list [--block-type]`、`get <block_type> <name>`、`set <block_type> <name> --data <json> [--description]`、`delete <block_type> <name>` |
| `automation` | `list`、`enable <id>`、`disable <id>`、`delete <id>` |
| `auth` | `whoami`、`key list`、`key create <name> [--role viewer\|operator\|admin]`、`key revoke <id>` |
| `audit` | `list [--actor] [--method] [--limit]` |
| `profile` | `list`、`set <name> --api-url <url> [--api-key] [--workspace]`、`use <name>`、`delete <name>` |

### 常用示例

```bash
# 创建资源池与高优先级工作队列
rustflow work-pool create py-prod --type process
rustflow work-queue create --pool py-prod --name urgent --priority 1 --concurrency-limit 4

# 设置带令牌桶衰减的并发限额
rustflow concurrency set gpu-pool --max-slots 2 --decay 0.5

# 手动触发部署或区间补数
rustflow deployment trigger <DEP_ID> --params '{"env":"prod"}'
rustflow deployment backfill <DEP_ID> --start 2026-12-01T00:00:00Z --end 2026-12-07T00:00:00Z --max-runs 14
```
