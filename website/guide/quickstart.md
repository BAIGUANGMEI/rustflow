# Quickstart

## Prerequisites

- **Pre-built binaries (`v0.6.3`, recommended)**: Zero runtime dependencies. Release archives bundle the embedded Web UI, SQLite/PostgreSQL, Redis/NATS, and Process/Docker/Kubernetes drivers.
- **Python SDK (optional)**: Python `>= 3.11` for pre-built `abi3-py311` wheels (no Rust toolchain required).
- **Building from source (only if compiling yourself)**: Rust `>= 1.95` (Edition 2024; `protoc-bin-vendored` handles Protobuf code generation).
- **Production cluster / container drivers (optional)**: Docker Desktop or Docker Engine.

## 1. Install & Run Single-Binary Local Mode (SQLite WAL)

Download the archive for your platform from [GitHub Releases (`v0.6.3`)](https://github.com/BAIGUANGMEI/rustflow/releases/tag/v0.6.3):

**Linux (`x86_64`)**

```bash
VERSION=v0.6.3
TARGET=x86_64-unknown-linux-gnu
curl -fsSLO "https://github.com/BAIGUANGMEI/rustflow/releases/download/${VERSION}/rustflow-${VERSION}-${TARGET}.tar.gz"
curl -fsSLO "https://github.com/BAIGUANGMEI/rustflow/releases/download/${VERSION}/rustflow-${VERSION}-${TARGET}.tar.gz.sha256"
sha256sum -c "rustflow-${VERSION}-${TARGET}.tar.gz.sha256"
tar -xzf "rustflow-${VERSION}-${TARGET}.tar.gz"
sudo install -m 0755 rustflow /usr/local/bin/rustflow
```

**macOS (`aarch64` / Apple Silicon)**

```bash
VERSION=v0.6.3
TARGET=aarch64-apple-darwin
curl -fsSLO "https://github.com/BAIGUANGMEI/rustflow/releases/download/${VERSION}/rustflow-${VERSION}-${TARGET}.tar.gz"
curl -fsSLO "https://github.com/BAIGUANGMEI/rustflow/releases/download/${VERSION}/rustflow-${VERSION}-${TARGET}.tar.gz.sha256"
shasum -a 256 -c "rustflow-${VERSION}-${TARGET}.tar.gz.sha256"
tar -xzf "rustflow-${VERSION}-${TARGET}.tar.gz"
# If Gatekeeper flags the unsigned binary: xattr -d com.apple.quarantine ./rustflow
sudo install -m 0755 rustflow /usr/local/bin/rustflow
```

**Windows (`x64` / PowerShell)**

```powershell
$Version = "v0.6.3"
$Zip = "rustflow-$Version-x86_64-pc-windows-msvc.zip"
Invoke-WebRequest "https://github.com/BAIGUANGMEI/rustflow/releases/download/$Version/$Zip" -OutFile $Zip
Invoke-WebRequest "https://github.com/BAIGUANGMEI/rustflow/releases/download/$Version/$Zip.sha256" -OutFile "$Zip.sha256"
$Expected = (Get-Content "$Zip.sha256").Split(" ")[0].ToLower()
$Actual = (Get-FileHash $Zip -Algorithm SHA256).Hash.ToLower()
if ($Expected -ne $Actual) { throw "SHA256 mismatch: $Actual != $Expected" }
Expand-Archive -Path $Zip -DestinationPath "$HOME\.local\bin" -Force
# Add $HOME\.local\bin to PATH, then verify with: rustflow version
```

Start the local control plane:

```bash
rustflow version
rustflow init-config --output rustflow.toml
rustflow db migrate --config rustflow.toml
rustflow server start --config rustflow.toml
```

::: details Or build from source (Rust 1.95+)
```bash
cargo run -p rustflow-cli -- init-config --output rustflow.toml
cargo run -p rustflow-cli -- db migrate --config rustflow.toml
cargo run -p rustflow-cli -- server start --config rustflow.toml
```
:::

Endpoints exposed on the single port (`http://127.0.0.1:4200`):

- Web UI Workbench: `http://127.0.0.1:4200/`
- Interactive OpenAPI 3.1 Explorer: `http://127.0.0.1:4200/docs`
- OpenAPI 3.1.0 Spec: `http://127.0.0.1:4200/openapi.json`
- Prometheus metrics: `http://127.0.0.1:4200/metrics`
- SSE event & log streams: `/api/v1/events/stream`, `/api/v1/logs/stream`
- Health checks: `/healthz`, `/readyz`

## 2. Run Your First Workflow (Python SDK)

Download the matching `abi3-py311` wheel from [GitHub Releases (`v0.6.3`)](https://github.com/BAIGUANGMEI/rustflow/releases/tag/v0.6.3) and install it in a virtual environment (no Rust required):

```bash
python -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\Activate.ps1
pip install ./rustflow-0.6.3-cp311-abi3-*.whl
python -c "import rustflow; print(rustflow.__file__)"
```

::: details Or build the Python SDK from source
```bash
cargo build -p rustflow-cli
cd crates/rustflow-sdk-python
python -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\Activate.ps1
pip install maturin pytest
maturin develop
```
:::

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

Register `pipeline` as a scheduled deployment handled by workers:

```python
pipeline.deploy(
    "nightly-etl",
    work_pool="py-process",
    cron="0 2 * * *",
    entrypoint="pipeline.py:pipeline",
    misfire_policy="catch_up_latest",
    deploy_api_url="http://127.0.0.1:4200",
)
```

## 3. Start Workers Across Execution Drivers

Release binaries already include `docker`, `kubernetes`, and `nats` support:

```bash
# Local subprocess worker (drains in-flight runs up to 30s on SIGTERM/Ctrl+C)
rustflow worker start --pool py-process --api-url http://127.0.0.1:4200 --drain-timeout-secs 30

# Docker container worker
rustflow worker start --pool docker-pool --driver docker \
  --default-image python:3.12-slim --api-url http://127.0.0.1:4200

# Kubernetes Job worker (included in release binaries; from source use `--features kubernetes`)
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
