# Python SDK (PyO3)

The Python SDK (`crates/rustflow-sdk-python/`) wraps `rustflow-sdk-core` via **PyO3 0.30 (`abi3-py311`)** so gRPC I/O, lease renewals, and log batching execute in native Rust with the Python GIL released.

## Installation

### Pre-built Wheel (`v0.10.2`, recommended, no Rust required)

Requires **Python `>= 3.11`**. Download the matching `abi3-py311` wheel from [GitHub Releases (`v0.10.2`)](https://github.com/BAIGUANGMEI/rustflow/releases/tag/v0.10.2) (`linux x86_64`, `macos arm64`, or `windows x64`):

```bash
python -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\Activate.ps1
pip install ./rustflow-0.10.2-cp311-abi3-*.whl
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

### Passing Python arguments

Use the Python parameter name for a positional-only argument and an array for `*args`. For this function, a request with `{"seed": 0, "tags": ["a", "b"], "enabled": false}` passes `0` as the first argument, keeps the default for `factor`, and passes both tags.

```python
from rustflow import flow

@flow
def score(seed: int, /, factor: int = 2, *tags: str, enabled: bool = True):
    return (seed * factor if enabled else seed), tags
```

Run history records explicit positional arguments by name. Use an enum member's value in JSON. Pydantic v2 models use their JSON aliases and keep their nested definitions. The worker restores typed values inside lists and dictionaries. If conversion fails, it reports the affected parameter before calling the flow.

### Loading deployed code

A direct `execute_entrypoint()` call uses `working_dir` for imports and relative files. It restores the prior directory, import paths and local modules when the call ends, including on exceptions. Python shares this state across threads, so direct calls in one process are serialized. Use process workers for parallel execution of separate code directories.

For `pull_steps`, the SDK infers a path relative to the project directory, accounting for final `set_working_directory_step()` calls. If the source lies outside that directory, it uses the filename. Specify `entrypoint` explicitly when the remote layout differs. The path is relative to the directory returned by the last pull step. Existing deployments must be registered again to update saved paths and parameter schemas.

The runner reads local Python source files for each call. Replacing a file with another of the same size and timestamp takes effect on the next call, including lazy imports. It leaves existing bytecode caches in place. Restart long-lived `serve()` processes to load an updated flow definition.

### Registering pools and queues

Use a nonblank deployment name. A queue name is scoped to its pool and ignores surrounding whitespace. `deploy()` and `serve()` reuse matching pools and queues. Pool type, job template and queue settings apply only when creating a missing record. Edit the pool or queue explicitly in the workbench to change its settings. Upgrade the server before deploying from multiple clients so simultaneous registration cannot overwrite an operator's update.

Flow arguments must be a JSON object, even without a parameter schema. Pass `{}` when no arguments are required. Values inside that object can include arrays and nulls when permitted by the schema.

For `serve()`, use a positive integer for `max_concurrent` and a positive, finite number of seconds for `poll_interval`. The server caps simultaneous claims at 1,000 per worker. Omit `max_runs` to run continuously, or set it to zero to register and exit without polling.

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


### Limit downloads from HTTP or S3

Pass `pull_steps=[archive]` or `pull_steps=[assets]` when registering a worker deployment. Install `boto3` in the worker's Python environment for S3. Enter the exact saved block name in the workbench. For example, use `reader` for an AWS credentials block named `reader`. Slashes that are part of the name stay intact.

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

- `max_bytes` limits downloaded bytes per step. The default and maximum are 100 MiB (104,857,600 bytes). All objects under one S3 prefix share this budget.
- `max_files` limits archive entries, including directories, or downloaded S3 files across all pages. The default and maximum are 10,000. Both limits accept positive integers. Omit a limit or use `None` for the default.
- ZIP and TAR archives have a separate 512 MiB extraction limit. Downloads larger than 4 MiB use temporary storage. Allow space for the archive and output files. Each completed file replaces its previous version individually. A later failure can leave earlier files in place when calling `execute_pull_steps()` directly.
- `allow_private_network=True` applies only to direct local execution. A deployment cannot grant itself private HTTP access. If needed, an operator can set `RUSTFLOW_ALLOW_PRIVATE_PULL=1` in the trusted job template's `env`. Keep signed URLs out of saved configuration when a credentials block is available.

Upgrade all servers first, then the SDK in each registration and worker environment. Restart workers and register the deployment again. Earlier servers discarded custom limits and earlier runners may ignore them. For steps with explicit limits, the SDK reads the public `GET /openapi.json` before registration and checks the saved fields. Make that route available through your reverse proxy.
