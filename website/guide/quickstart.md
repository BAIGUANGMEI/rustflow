# Quickstart

## Prerequisites

- **Rust `>= 1.95`** (Edition 2024). No system `protoc` is required (`protoc-bin-vendored` handles code generation).
- **Optional for Python SDK**: Python `>= 3.11`, `maturin`, `pytest`.
- **Optional for production cluster / drivers**: Docker Desktop or Docker Engine.

## 1. Single-Binary Local Mode (SQLite WAL)

```bash
cargo run -p rustflow-cli -- init-config --output rustflow.toml
cargo run -p rustflow-cli -- db migrate --config rustflow.toml
cargo run -p rustflow-cli -- server start --config rustflow.toml
```

Endpoints exposed on the single port (`http://127.0.0.1:4200`):

- Web UI Workbench: `http://127.0.0.1:4200/`
- Interactive OpenAPI 3.1 Explorer: `http://127.0.0.1:4200/docs`
- OpenAPI 3.1.0 Spec: `http://127.0.0.1:4200/openapi.json`
- Prometheus metrics: `http://127.0.0.1:4200/metrics`
- SSE event stream: `http://127.0.0.1:4200/api/v1/events/stream`
- Health checks: `/healthz`, `/readyz`

## 2. Run Your First Workflow (Python SDK)

```bash
cargo build -p rustflow-cli
cd crates/rustflow-sdk-python
python -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\Activate.ps1
pip install maturin pytest
maturin develop
```

Save and run `pipeline.py`:

```python
from rustflow import flow, task, get_run_logger

@task(retries=2, retry_delay_seconds=0.5, cache_key="daily-v1")
def extract():
    get_run_logger().info("extracting data")
    return {"rows": 42}

@flow(name="daily-etl", namespace="analytics", api_url="http://127.0.0.1:4200")
def pipeline():
    return extract()

if __name__ == "__main__":
    print(pipeline())
```

## 3. Start Workers Across Execution Drivers

```bash
# Local subprocess worker
rustflow worker start --pool py-process --api-url http://127.0.0.1:4200

# Docker container worker (`docker` feature enabled by default)
rustflow worker start --pool docker-pool --driver docker \
  --default-image python:3.12-slim --api-url http://127.0.0.1:4200

# Kubernetes Job worker (requires `--features kubernetes`)
cargo build --release -p rustflow-cli --features kubernetes
rustflow worker start --pool k8s-pool --driver kubernetes \
  --namespace batch-prod --default-image ghcr.io/example/rustflow-job:0.1.0 \
  --api-url http://rustflow-server:4200
```

## 4. Production Cluster via Docker Compose

```bash
# Start PostgreSQL 17 + Redis 7 + rustflow-server + rustflow-worker
docker compose --profile app up -d --build

# Optionally add NATS JetStream
docker compose --profile nats up -d nats
```

::: tip Try before installing
Test `RulePipeline`, token-bucket concurrency decay, JSON Schema validation, automations, and REST endpoints right now in the [Interactive Demo](/demo).
:::
