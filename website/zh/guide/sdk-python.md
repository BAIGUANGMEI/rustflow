# Python SDK (PyO3)

Python SDK（`crates/rustflow-sdk-python/`）通过 **PyO3 0.30 (`abi3-py311`)** 封装 `rustflow-sdk-core`，使 gRPC I/O、租约续期与日志批处理在释放 GIL 的原生 Rust 线程中运行。

## 安装方式

### 预编译 Wheel（`v0.2.1`，推荐，无需 Rust 环境）

要求 **Python `>= 3.11`**。从 [GitHub Releases（`v0.2.1`）](https://github.com/BAIGUANGMEI/rustflow/releases/tag/v0.2.1) 下载对应平台（`linux x86_64`、`macos arm64`、`windows x64`）的 `abi3-py311` `.whl` 文件后直接安装：

```bash
python -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\Activate.ps1
pip install ./rustflow-0.2.1-cp311-abi3-*.whl
python -c "import rustflow; print(rustflow.__file__)"
```

### 从源码构建（开发环境）

```bash
cargo build -p rustflow-cli
cd crates/rustflow-sdk-python
python -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\Activate.ps1
pip install --upgrade pip maturin pytest
maturin develop
```

## 公共导出（`rustflow/__init__.py`）

- 装饰器与 Schema：`flow`、`task`、`build_parameter_schema`
- 上下文与并发：`FlowRunContext`、`TaskRunContext`、`TaskFuture`、`CachedResult`、`RunLogger`、`get_flow_context`、`get_task_context`、`get_run_logger`
- **Artifacts 产出物（M7）**：`create_markdown_artifact`、`create_table_artifact`、`create_link_artifact`、`create_progress_artifact`、`list_artifacts`
- **强类型 Blocks（M7）**：`Block`、`SecretCredential`、`PostgresConnector`、`AwsCredentials`、`SlackWebhook`、`S3Bucket`、`list_block_types`、`save_block`、`load_block`、`delete_block`
- **部署执行器与 Pull Steps（M8–M9）**：`execute_entrypoint`、`RustflowLogHandler`、`execute_pull_steps`、`git_clone_step`、`s3_pull_step`、`http_archive_step`、`set_working_directory_step`
- 结果存储：`ResultStore`、`LocalResultStore`、`S3ResultStore`
- 变量与密钥：`get_variable`、`set_variable`、`delete_variable`
- 异常类型：`RustflowError`、`FlowCancelledError`、`TaskAbortedError`

## 基础示例

```python
from rustflow import flow, task, get_run_logger

@task(retries=2, retry_delay_seconds=0.5, cache_key="orders-v1")
def extract(batch_size: int = 500):
    get_run_logger().info(f"extracting {batch_size} orders")
    return {"rows": batch_size}

@flow(name="daily-etl", namespace="analytics", api_url="http://127.0.0.1:4200")
def pipeline(batch_size: int = 500):
    return extract(batch_size)

if __name__ == "__main__":
    print(pipeline())
```

部署参数遵循 Python 函数签名。对于 `def pipeline(label: str | None)`，调用方必须传入 `label`，可以传 JSON `null`。如果允许省略该参数，请写成 `label: str | None = None`。已有部署需要重新调用 `.deploy()` 或重启 `.serve()` 来刷新参数定义。

启用定时调度前，请在部署的 `parameters` 中提供所有必填参数。例如，`pipeline.deploy("hourly", work_pool="etl", interval=3600, parameters={"label": None})` 为每次定时运行传入可为空的必填参数 `label`。手动运行可以在触发时补齐参数。也可以先把部署保存为暂停状态，在恢复调度前补齐参数。

## 异步 Flow、`.submit()` 与 `.map()`

同时支持同步与 `async def` `@flow` / `@task`，内置 `TaskFuture`（`.submit()` / `.map()`）并发执行、子流谱系（`root_flow_run_id` / `parent_task_run_id`）及跨线程 `ContextVar` 传播。

```python
from rustflow import flow, task

@task(retries=1)
def transform(item: int) -> int:
    return item * 2

@flow(name="parallel-batch", namespace="ml", api_url="http://127.0.0.1:4200")
def run_batch(items: list[int]):
    futures = transform.map(items)
    return [f.result() for f in futures]
```

## Artifacts 产出物与强类型 Blocks（M7）

在 `.submit(...)` 中传入 `wait_for=` 即可自动递归记录 `upstream_task_run_ids` DAG 边；支持发布可视化 Artifacts 以及读写经 Schema 校验与加密的强类型 Blocks：

```python
from rustflow import (
    PostgresConnector,
    create_markdown_artifact,
    create_progress_artifact,
    create_table_artifact,
    flow,
    task,
)

@task
def extract():
    return [{"region": "us-east-1", "orders": 210}]

@task
def publish(rows):
    create_table_artifact(rows, key="regional-orders", description="按区域聚合订单")
    create_markdown_artifact("### 汇总报告\n已处理 **210** 条订单。", key="etl-summary")
    create_progress_artifact(100.0, key="etl-progress")

@flow(name="dag-etl", namespace="analytics", api_url="http://127.0.0.1:4200")
def dag_pipeline():
    fut = extract.submit()
    publish.submit(fut.result(), wait_for=[fut]).result()

# 强类型加密连接器 Block
pg = PostgresConnector(
    name="analytics-dw",
    data={"host": "pg.internal", "port": 5432, "database": "mart", "username": "etl", "password": "secret"},
)
pg.save(api_url="http://127.0.0.1:4200")
loaded = PostgresConnector.load("analytics-dw", api_url="http://127.0.0.1:4200")
```

## 结果存储、变量与参数 Schema

- **`LocalResultStore` / `S3ResultStore`**：持久化任务结果并在命中缓存时自动反序列化回填，避免直接返回裸 `CachedResult(data_ref)`。
- **Variables 与加密密钥**：`get_variable`、`set_variable`、`delete_variable` 对接控制面变量 API（配置 `server.secret_key` 时自动启用 AES-256-GCM 静态加密）。
- **`build_parameter_schema(fn)`**：支持 `str`、`int`、`float`、`bool`、`list`、`dict`、`Optional`、`Literal`、`Enum` 与 Pydantic `BaseModel`，自动生成部署 JSON Schema 并在服务端强制校验。
- **`flow.serve(...)`**：注册并托管部署（支持多 `schedules`、`concurrency_limit`、`collision_strategy`、`misfire_policy`、`catchup_window_secs`、`late_run_expiration_secs`、`entrypoint`、`working_dir` 与 `pull_steps`），使用 `PollDeploymentWork` 仅领取当前部署的任务，并由 `ThreadPoolExecutor` 并发执行。

请先升级服务端，再升级 Python Worker。多个部署共用工作池时，每个 `flow.serve()` 实例会把其他部署的任务留在队列中。如果服务端不支持 `PollDeploymentWork`，SDK 会在领取任务前退出。普通工作池 Worker 仍可领取池内任意部署的任务。

## 部署闭环、`pull_steps` 与 Worker 实时日志流（M8–M9）

通过 `flow.deploy(...)` 免常驻注册部署；Rust Worker 按声明式 `pull_steps` 拉取最新代码后执行 `python -m rustflow execute`，实时将子进程 `stdout`/`stderr` 通过 gRPC `StreamLogs` 推入 SSE 与运行日志（启动崩溃堆栈优先落盘），并在收到取消信号时强杀运行中子进程。

```python
from rustflow import flow, git_clone_step, set_working_directory_step

@flow(name="nightly-etl", namespace="analytics")
def nightly_etl(env: str = "prod"):
    print(f"running ETL for {env}")  # 实时进入 worker.process INFO 日志

# 注册 Deployment 后立即退出
nightly_etl.deploy(
    "nightly-prod",
    work_pool="py-process",
    cron="0 2 * * *",
    entrypoint="flows/etl.py:nightly_etl",
    pull_steps=[
        git_clone_step("https://github.com/org/flows.git", branch="main"),
        set_working_directory_step("pipelines"),
    ],
    misfire_policy="catch_up_latest",
    catchup_window_secs=600,
    late_run_expiration_secs=1800,
    deploy_api_url="http://127.0.0.1:4200",
)
```

也可直接通过命令行运行入口脚本（便于 CI 校验或自定义容器启动）：

```bash
python -m rustflow execute \
  --entrypoint flows/etl.py:nightly_etl \
  --parameters '{"env":"staging"}' \
  --pull-steps '[{"kind":"git_clone","repository":"https://github.com/org/flows.git","branch":"main"}]'
```

内置 `pull_steps` 辅助函数：`git_clone_step`（`GIT_CONFIG_*` 环境变量注入凭证并自动脱敏）、`s3_pull_step`（对接 `S3Bucket` / `AwsCredentials` Block）、`http_archive_step`（含 Zip Slip、符号链接与目录越界防护）及 `set_working_directory_step`。
