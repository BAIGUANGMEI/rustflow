# Python SDK (PyO3)

Python SDK（`crates/rustflow-sdk-python/`）通过 **PyO3 0.30 (`abi3-py311`)** 封装 `rustflow-sdk-core`，使 gRPC I/O、租约续期与日志批处理在释放 GIL 的原生 Rust 线程中运行。

## 安装方式

### 预编译 Wheel（`v0.10.0`，推荐，无需 Rust 环境）

要求 **Python `>= 3.11`**。从 [GitHub Releases（`v0.10.0`）](https://github.com/BAIGUANGMEI/rustflow/releases/tag/v0.10.0) 下载对应平台（`linux x86_64`、`macos arm64`、`windows x64`）的 `abi3-py311` `.whl` 文件后直接安装：

```bash
python -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\Activate.ps1
pip install ./rustflow-0.10.0-cp311-abi3-*.whl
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

### 传入 Python 参数

仅限位置的参数按名称提交，`*args` 使用数组。下面的函数收到 `{"seed": 0, "tags": ["a", "b"], "enabled": false}` 时，会把 `0` 传给第一个参数，保留 `factor` 的默认值，并将两个标签传入 `tags`。

```python
from rustflow import flow

@flow
def score(seed: int, /, factor: int = 2, *tags: str, enabled: bool = True):
    return (seed * factor if enabled else seed), tags
```

运行历史按参数名保存显式传入的位置参数。JSON 中用枚举成员的值，Pydantic v2 模型使用 JSON 字段别名并保留嵌套定义。Worker 会还原列表和字典里的枚举与模型。转换失败时会在调用函数前报告出错的参数名。

### 加载部署代码

直接调用 `execute_entrypoint()` 时，导入模块和打开相对路径都以 `working_dir` 为准。执行完成或抛出异常后，SDK 会恢复原工作目录、导入路径和本地模块。由于 Python 多个线程会共享这些状态，同一进程内的直接调用按顺序执行。需要并行运行不同目录的代码时，请使用进程 Worker。

配置 `pull_steps` 后，SDK 从注册时的项目目录推断相对路径，并考虑末尾的 `set_working_directory_step()`。若源文件在该目录外，默认采用文件名。远端目录结构不同时，请显式设置 `entrypoint`，路径以最后一步返回的目录为准。旧部署需重新注册才能更新已保存的路径和参数定义。

每次调用时，运行器都会读取部署目录中的 Python 源文件，包括执行时才导入的模块。即使文件大小和修改时间都没变，新代码也会在下次调用时生效。已有字节码缓存将保留。常驻的 `serve()` 进程需要重启才能加载更新后的 Flow 定义。

### 注册工作池和队列

部署名称不能为空。队列名称在所属工作池内匹配，忽略首尾空白。`deploy()` 与 `serve()` 会复用同名工作池和队列。工作池类型、作业模板和队列设置只在创建时生效。要更改已有配置，请在工作台明确编辑对应工作池或队列。多客户端部署前应先升级服务端，避免并发注册覆盖管理员的修改。

即使没有参数 Schema，运行参数也必须是 JSON 对象。无参数时传 `{}`，对象内的字段可按 Schema 使用数组和空值。

使用 `serve()` 时，`max_concurrent` 必须是正整数，`poll_interval` 必须是有限的正数，单位为秒。服务端将每个 Worker 的并发领取上限设为 1,000。省略 `max_runs` 时持续运行，传入零时注册后直接退出，不领取任务。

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


### 限制 HTTP 与 S3 下载

注册由 Worker 执行的部署时，可传入 `pull_steps=[archive]` 或 `pull_steps=[assets]`。使用 S3 时，请在 Worker 的 Python 环境安装 `boto3`。工作台中的 Block 引用填写已保存的名称。例如，名为 `reader` 的 AWS 凭证只需填写 `reader`。若名称本身带有斜杠，请保留斜杠。

```python
from rustflow import http_archive_step, s3_pull_step

archive = http_archive_step(
    "https://example.org/jobs.zip",
    credentials_block="archive-token",
    max_bytes=8 * 1024 * 1024,
    max_files=120,
)
assets = s3_pull_step(
    s3_bucket_block="team/input",
    credentials_block="reader",
    prefix="releases/v1/",
    max_bytes=16 * 1024 * 1024,
    max_files=200,
)
```

- `max_bytes` 限制每步的下载字节数，默认值和上限均为 100 MiB（104,857,600 字节）。一个 S3 前缀下的所有对象共享额度。
- `max_files` 限制压缩包条目数（含目录）或跨页累计的 S3 文件数，默认值和上限均为 10,000。两个限制均接受正整数，省略或传入 `None` 时使用默认值。
- ZIP、TAR 另有 512 MiB 的解压上限。下载量超过 4 MiB 时会使用临时文件，请为压缩包和解压内容留足磁盘空间。每个文件写入成功后单独替换。直接调用 `execute_pull_steps()` 时，后续步骤失败不会回滚此前已写入的文件。
- `allow_private_network=True` 仅适用于本地直接执行。部署不能自行开启 HTTP 私网访问。确有需要时，由管理员在可信作业模板的 `env` 中配置 `RUSTFLOW_ALLOW_PRIVATE_PULL=1`。支持凭证 Block 时，请避免在部署配置中保存签名链接。

先升级全部服务端，再升级注册环境及各 Worker 环境中的 SDK。重启 Worker 后重新注册部署。旧服务端会丢弃自定义限制，旧执行器也可能忽略这些字段。显式指定限制后，SDK 在注册前读取公开的 `GET /openapi.json`，写入后再核对返回字段。反向代理需要开放该路径。
