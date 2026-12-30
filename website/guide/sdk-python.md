# Python SDK (PyO3)

The Python SDK (`crates/rustflow-sdk-python/`) wraps `rustflow-sdk-core` via **PyO3 0.30 (`abi3-py311`)** so gRPC I/O, lease renewals, and log batching execute in native Rust with the Python GIL released.

## Installation (Local Build)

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
- **Variables & Secrets**: `get_variable(key)`, `set_variable(key, value, secret=...)`, and `delete_variable(key)` call the control-plane Variables API (encrypted with AES-256-GCM at rest when `server.secret_key` is set).
- **`build_parameter_schema(fn)`**: introspects Python type annotations (`str`, `int`, `float`, `bool`, `list`, `dict`, `Optional`, `Literal`, `Enum`, and Pydantic `BaseModel`) into JSON Schema stored on deployments and enforced server-side.
- **`flow.serve(...)`**: registers a deployment (including `schedules`, `concurrency_limit`, and `collision_strategy`) and runs a serving loop.
