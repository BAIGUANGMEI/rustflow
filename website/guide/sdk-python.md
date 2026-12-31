# Python SDK (PyO3)

The Python SDK (`crates/rustflow-sdk-python/`) wraps `rustflow-sdk-core` via **PyO3 0.30 (`abi3-py311`)** so gRPC I/O, lease renewals, and log batching execute in native Rust with the Python GIL released.

## Installation

### Pre-built Wheel (`v0.1.4`, recommended, no Rust required)

Requires **Python `>= 3.11`**. Download the matching `abi3-py311` wheel from [GitHub Releases (`v0.1.4`)](https://github.com/BAIGUANGMEI/rustflow/releases/tag/v0.1.4) (`linux x86_64`, `macos arm64`, or `windows x64`):

```bash
python -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\Activate.ps1
pip install ./rustflow-0.1.4-cp311-abi3-*.whl
python -c "import rustflow; print(rustflow.__file__)"
```

### Build from Source (Development)

```bash
cargo build -p rustflow-cli
cd crates/rustflow-sdk-python
python -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\Activate.ps1
pip install --upgrade pip maturin pytest
maturin develop
```

## Public Exports

From `rustflow/__init__.py`:

- Decorators & schema: `flow`, `task`, `build_parameter_schema`
- Context & concurrency: `FlowRunContext`, `TaskRunContext`, `TaskFuture`, `CachedResult`, `RunLogger`, `get_flow_context`, `get_task_context`, `get_run_logger`
- **Artifacts (M7)**: `create_markdown_artifact`, `create_table_artifact`, `create_link_artifact`, `create_progress_artifact`, `list_artifacts`
- **Typed Blocks (M7)**: `Block`, `SecretCredential`, `PostgresConnector`, `AwsCredentials`, `SlackWebhook`, `S3Bucket`, `list_block_types`, `save_block`, `load_block`, `delete_block`
- **Deployment Runner & Pull Steps (M8–M9)**: `execute_entrypoint`, `RustflowLogHandler`, `execute_pull_steps`, `git_clone_step`, `s3_pull_step`, `http_archive_step`, `set_working_directory_step`
- Result stores: `ResultStore`, `LocalResultStore`, `S3ResultStore`
- Variables & secrets: `get_variable`, `set_variable`, `delete_variable`
- Exceptions: `RustflowError`, `FlowCancelledError`, `TaskAbortedError`

## Basic Flow & Task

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

The deployment schema follows the Python signature. With `def pipeline(label: str | None)`, callers must pass a label, which can be JSON `null`. Use `label: str | None = None` to allow omission. Run `.deploy()` or restart `.serve()` to refresh the schema on existing deployments.

For an active schedule, supply every required input in the deployment's `parameters`. For example, `pipeline.deploy("hourly", work_pool="etl", interval=3600, parameters={"label": None})` provides the required nullable label on each run. A manual trigger can supply missing inputs at run time. You can also save an incomplete deployment while paused and add the missing inputs before resuming it.

## Async Flows, `.submit()` & `.map()`

`rustflow` supports both synchronous and `async def` `@flow` / `@task` functions, plus concurrent submission via `TaskFuture` (`.submit()` / `.map()`), nested subflow lineage (`root_flow_run_id` / `parent_task_run_id`), and `ContextVar` propagation across worker threads.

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

## Artifacts & Typed Blocks (M7)

Pass `wait_for=` into `.submit(...)` to record explicit `upstream_task_run_ids` DAG edges (captured recursively for nested futures), publish rich visual Artifacts, and load/save schema-validated encrypted Blocks:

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
    create_table_artifact(rows, key="regional-orders", description="Orders by region")
    create_markdown_artifact("### Summary\nProcessed **210** orders.", key="etl-summary")
    create_progress_artifact(100.0, key="etl-progress")

@flow(name="dag-etl", namespace="analytics", api_url="http://127.0.0.1:4200")
def dag_pipeline():
    fut = extract.submit()
    publish.submit(fut.result(), wait_for=[fut]).result()

# Typed encrypted connector Block
pg = PostgresConnector(
    name="analytics-dw",
    data={"host": "pg.internal", "port": 5432, "database": "mart", "username": "etl", "password": "secret"},
)
pg.save(api_url="http://127.0.0.1:4200")
loaded = PostgresConnector.load("analytics-dw", api_url="http://127.0.0.1:4200")
```

## Result Stores, Variables & Parameter Schemas

- **`LocalResultStore` / `S3ResultStore`**: persist task outputs and automatically hydrate cached hits instead of returning raw `CachedResult(data_ref)` pointers.
- **Variables & Secrets**: `get_variable(key)`, `set_variable(key, value, is_secret=...)`, and `delete_variable(key)` call the control-plane Variables API (encrypted with AES-256-GCM at rest when `server.secret_key` is set).
- **`build_parameter_schema(fn)`**: introspects Python type annotations (`str`, `int`, `float`, `bool`, `list`, `dict`, `Optional`, `Literal`, `Enum`, and Pydantic `BaseModel`) into JSON Schema stored on deployments and enforced server-side.
- **`flow.serve(...)`**: registers a deployment (including `schedules`, `concurrency_limit`, `collision_strategy`, `misfire_policy`, `catchup_window_secs`, `late_run_expiration_secs`, `entrypoint`, `working_dir`, and `pull_steps`) and uses `PollDeploymentWork` to claim runs for this deployment only. The worker executes them concurrently with `ThreadPoolExecutor`.

Upgrade the server before upgrading Python workers. On a shared pool, each `flow.serve()` instance leaves runs for other deployments in the queue. If the server lacks `PollDeploymentWork`, the SDK stops before claiming any work. Ordinary pool workers can still serve every deployment in the pool.

## Deployment Closed Loop, `pull_steps` & Live Worker Streaming (M8–M9)

Register a deployment without keeping the script alive via `flow.deploy(...)`. Rust workers run `python -m rustflow execute` against `entrypoint` after executing declarative `pull_steps`, stream child `stdout`/`stderr` live over gRPC `StreamLogs` into SSE & Run Logs (persisting startup tracebacks before reporting crashes), and terminate running subprocesses immediately on cancel signals.

```python
from rustflow import flow, git_clone_step, set_working_directory_step

@flow(name="nightly-etl", namespace="analytics")
def nightly_etl(env: str = "prod"):
    print(f"running ETL for {env}")  # streamed live to worker.process INFO logs

# Registers the deployment and exits immediately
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

Execute a deployment entrypoint directly from the CLI (useful for CI/debugging or custom container images):

```bash
python -m rustflow execute \
  --entrypoint flows/etl.py:nightly_etl \
  --parameters '{"env":"staging"}' \
  --pull-steps '[{"kind":"git_clone","repository":"https://github.com/org/flows.git","branch":"main"}]'
```

Supported `pull_steps` helpers: `git_clone_step` (env-injected `GIT_CONFIG_*` token auth with redaction), `s3_pull_step` (`S3Bucket`/`AwsCredentials` block integration), `http_archive_step` (with Zip Slip, symlink, and workspace-escape guards), and `set_working_directory_step`.
