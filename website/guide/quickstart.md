# Quickstart

## 1. Install rustflow

Choose your platform to download and verify v0.10.6 from [GitHub Releases](https://github.com/BAIGUANGMEI/rustflow/releases/tag/v0.10.6). The binary includes SQLite and the dashboard. You can skip installing Rust.

::: code-group

```bash [Linux x64]
VERSION=v0.10.6
TARGET=x86_64-unknown-linux-gnu
curl -fsSLO "https://github.com/BAIGUANGMEI/rustflow/releases/download/${VERSION}/rustflow-${VERSION}-${TARGET}.tar.gz"
curl -fsSLO "https://github.com/BAIGUANGMEI/rustflow/releases/download/${VERSION}/rustflow-${VERSION}-${TARGET}.tar.gz.sha256"
sha256sum -c "rustflow-${VERSION}-${TARGET}.tar.gz.sha256"
tar -xzf "rustflow-${VERSION}-${TARGET}.tar.gz"
sudo install -m 0755 rustflow /usr/local/bin/rustflow
```

```bash [macOS arm64]
VERSION=v0.10.6
TARGET=aarch64-apple-darwin
curl -fsSLO "https://github.com/BAIGUANGMEI/rustflow/releases/download/${VERSION}/rustflow-${VERSION}-${TARGET}.tar.gz"
curl -fsSLO "https://github.com/BAIGUANGMEI/rustflow/releases/download/${VERSION}/rustflow-${VERSION}-${TARGET}.tar.gz.sha256"
shasum -a 256 -c "rustflow-${VERSION}-${TARGET}.tar.gz.sha256"
tar -xzf "rustflow-${VERSION}-${TARGET}.tar.gz"
sudo install -m 0755 rustflow /usr/local/bin/rustflow
```

```powershell [Windows x64]
$Version = "v0.10.6"
$Zip = "rustflow-$Version-x86_64-pc-windows-msvc.zip"
Invoke-WebRequest "https://github.com/BAIGUANGMEI/rustflow/releases/download/$Version/$Zip" -OutFile $Zip
Invoke-WebRequest "https://github.com/BAIGUANGMEI/rustflow/releases/download/$Version/$Zip.sha256" -OutFile "$Zip.sha256"
$Expected = (Get-Content "$Zip.sha256").Split(" ")[0].ToLower()
$Actual = (Get-FileHash $Zip -Algorithm SHA256).Hash.ToLower()
if ($Expected -ne $Actual) { throw "SHA256 mismatch: $Actual != $Expected" }
Expand-Archive -Path $Zip -DestinationPath "$HOME\.local\bin" -Force
$env:Path = "$HOME\.local\bin;$env:Path"
```

:::

Start the server in a writable directory. It initializes the SQLite database automatically.

```bash
rustflow server start
```

Open the [local dashboard](http://127.0.0.1:4200/). Leave the server running and continue in another terminal.

::: details Configuration and local endpoints

```bash
rustflow init-config --output rustflow.toml
rustflow db migrate --config rustflow.toml
rustflow server start --config rustflow.toml
```

- Web UI Workbench: `http://127.0.0.1:4200/`
- Interactive OpenAPI 3.1 Explorer: `http://127.0.0.1:4200/docs`
- OpenAPI 3.1.0 Spec: `http://127.0.0.1:4200/openapi.json`
- Prometheus metrics: `http://127.0.0.1:4200/metrics`
- SSE event & log streams: `/api/v1/events/stream`, `/api/v1/logs/stream`
- Health checks: `/healthz`, `/readyz`

:::

::: details Or build from source (Rust 1.95+)
```bash
cargo run -p rustflow-cli -- init-config --output rustflow.toml
cargo run -p rustflow-cli -- db migrate --config rustflow.toml
cargo run -p rustflow-cli -- server start --config rustflow.toml
```
:::

## 2. Run a Python workflow

Use Python 3.11 or later. Download the `.whl` file for your platform from [GitHub Releases](https://github.com/BAIGUANGMEI/rustflow/releases/tag/v0.10.6). Run these commands from the download directory.

::: code-group

```bash [Linux / macOS]
python -m venv .venv
source .venv/bin/activate
pip install ./rustflow-0.10.6-cp311-abi3-*.whl
```

```powershell [Windows]
python -m venv .venv
$Wheel = Get-Item .\rustflow-0.10.6-cp311-abi3-win_amd64.whl
.\.venv\Scripts\python.exe -m pip install $Wheel.FullName
.\.venv\Scripts\Activate.ps1
```

:::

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

Save this as `pipeline.py` and run `python pipeline.py`.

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

## 3. Start a worker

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

## 4. Run with Docker Compose

```bash
# Start PostgreSQL 17 + Redis 7 + rustflow-server + rustflow-worker
docker compose --profile app up -d --build

# Optionally add NATS JetStream
docker compose --profile nats up -d nats
```

See the [cluster deployment guide](/guide/deployment#cluster) for configuration.
