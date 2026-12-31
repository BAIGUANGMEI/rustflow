# Rust SDK & CLI

## Async Rust SDK (`rustflow-sdk-rust`)

Use `FlowRunner`, `FlowOptions`, and `TaskOptions` built on top of `rustflow-sdk-core` (`LeaseGuard` + `LogBatcher` + retry backoff):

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

### Retrying a flow invocation

Give each logical invocation its own key and keep it stable across transport retries. For example, a daily job could use `FlowOptions::new("analytics", "daily-etl").with_idempotency_key("analytics/daily-etl/2026-12-31")`. Use a fresh key for a deliberate rerun.

`FlowRunner` can pick up a matching pending run if the original response was lost. Once execution starts, another invocation with that key returns `SdkError::Aborted` without entering the body. Run history does not store the generic Rust return value. Two callers racing to start one pending run use the same expected version, so only one can start it.

The client retries keyed flow creation on `Unavailable` or `DeadlineExceeded`. An unkeyed create, task creation or lease acquisition can commit before a transport error reaches the caller. The SDK reports that error without reissuing the operation. Inspect the stored runs or active slots before attempting it again. Task retry options still govern failures inside your task.

## Single-Binary CLI (`rustflow`)

All management commands support `--api-url` (`RUSTFLOW_API_URL`, falls back to active `profiles.json` entry, then `http://127.0.0.1:4200`), `--api-key` (`RUSTFLOW_API_KEY`), `--workspace` (`RUSTFLOW_WORKSPACE` → `X-Rustflow-Workspace`), and `--json` for machine-readable output.

### Server, Database & Worker

| Command | Description |
| --- | --- |
| `rustflow init-config [--output <path>] [--force]` | Write default annotated TOML config (or stdout) |
| `rustflow db migrate [--config <path>]` | Run pending migrations and verify connectivity |
| `rustflow db status [--config <path>]` | Check database connectivity without migrating |
| `rustflow server start [--config] [--host] [--port] [--role all\|api\|background]` | Start single-port gRPC + HTTP/JSON + Web UI server |
| `rustflow worker start --pool <name> [--name] [--workspace] [--driver process\|docker\|kubernetes] [--max-concurrent] [--drain-timeout-secs]` | Start worker consuming assignments from a work pool (auto-generates unique `--name` if omitted) |
| `rustflow version` | Print build version and supported backends |

### Control-Plane Management Subcommands

| Group | Subcommands |
| --- | --- |
| `flow` | `list` |
| `run` | `list [--flow-id] [--state] [--limit]`, `inspect <id>`, `cancel <id> [--reason]`, `logs <id> [--task-run-id] [--level] [--search] [--follow] [--limit]` |
| `deployment` | `list`, `trigger <id> [--name] [--params]`, `backfill <id> --start <iso> --end <iso> [--max-runs] [--params]`, `pause <id>`, `resume <id>`, `delete <id>` |
| `work-pool` | `list`, `create <name> [--type process\|docker\|kubernetes] [--template]`, `pause <name>`, `resume <name>` |
| `work-queue` | `list --pool <pool>`, `create --pool <pool> --name <name> [--priority] [--concurrency-limit] [--paused] [--description]`, `pause <id>`, `resume <id>`, `delete <id>` |
| `concurrency` | `list`, `set <tag> --max-slots <n> [--decay <rate>] [--inactive]` |
| `variable` | `list`, `get <key>`, `set <key> <value> [--secret] [--description]`, `delete <key>` |
| `artifact` | `list [--flow-run-id] [--key] [--kind]`, `get <id>`, `create --kind <k> --data <json> [--key] [--flow-run-id] [--task-run-id] [--description]`, `delete <id>` |
| `block` | `types`, `list [--block-type]`, `get <block_type> <name>`, `set <block_type> <name> --data <json> [--description]`, `delete <block_type> <name>` |
| `automation` | `list`, `enable <id>`, `disable <id>`, `delete <id>` |
| `auth` | `whoami`, `key list`, `key create <name> [--role viewer\|operator\|admin]`, `key revoke <id>` |
| `audit` | `list [--actor] [--method] [--limit]` |
| `profile` | `list`, `set <name> --api-url <url> [--api-key] [--workspace]`, `use <name>`, `delete <name>` |

### Example CLI Session

```bash
# Create a work pool and priority work queue
rustflow work-pool create py-prod --type process
rustflow work-queue create --pool py-prod --name urgent --priority 1 --concurrency-limit 4

# Configure token-bucket rate-limit decay
rustflow concurrency set gpu-pool --max-slots 2 --decay 0.5

# Trigger a deployment or backfill historical schedule slots
rustflow deployment trigger <DEP_ID> --params '{"env":"prod"}'
rustflow deployment backfill <DEP_ID> --start 2026-12-01T00:00:00Z --end 2026-12-07T00:00:00Z --max-runs 14
```
