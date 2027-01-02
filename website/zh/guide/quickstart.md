# 快速开始

## 1. 安装 rustflow

选择你的系统。以下命令从 [GitHub Releases](https://github.com/BAIGUANGMEI/rustflow/releases/tag/v0.11.6) 下载 v0.11.6 并校验文件，无需安装 Rust 或外部数据库。

::: code-group

```bash [Linux x64]
VERSION=v0.11.6
TARGET=x86_64-unknown-linux-gnu
curl -fsSLO "https://github.com/BAIGUANGMEI/rustflow/releases/download/${VERSION}/rustflow-${VERSION}-${TARGET}.tar.gz"
curl -fsSLO "https://github.com/BAIGUANGMEI/rustflow/releases/download/${VERSION}/rustflow-${VERSION}-${TARGET}.tar.gz.sha256"
sha256sum -c "rustflow-${VERSION}-${TARGET}.tar.gz.sha256"
tar -xzf "rustflow-${VERSION}-${TARGET}.tar.gz"
sudo install -m 0755 rustflow /usr/local/bin/rustflow
```

```bash [macOS arm64]
VERSION=v0.11.6
TARGET=aarch64-apple-darwin
curl -fsSLO "https://github.com/BAIGUANGMEI/rustflow/releases/download/${VERSION}/rustflow-${VERSION}-${TARGET}.tar.gz"
curl -fsSLO "https://github.com/BAIGUANGMEI/rustflow/releases/download/${VERSION}/rustflow-${VERSION}-${TARGET}.tar.gz.sha256"
shasum -a 256 -c "rustflow-${VERSION}-${TARGET}.tar.gz.sha256"
tar -xzf "rustflow-${VERSION}-${TARGET}.tar.gz"
sudo install -m 0755 rustflow /usr/local/bin/rustflow
```

```powershell [Windows x64]
$Version = "v0.11.6"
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

在一个可写目录中启动服务，rustflow 会自动初始化 SQLite 数据库。

```bash
rustflow server start
```

打开 [本地控制台](http://127.0.0.1:4200/)。保持服务运行，在另一个终端继续。

::: details 自定义配置和服务地址

```bash
rustflow init-config --output rustflow.toml
rustflow db migrate --config rustflow.toml
rustflow server start --config rustflow.toml
```

- Web UI 控制台：`http://127.0.0.1:4200/`
- 交互式 OpenAPI 3.1 调试器：`http://127.0.0.1:4200/docs`
- OpenAPI 3.1.0 文档：`http://127.0.0.1:4200/openapi.json`
- Prometheus 指标：`http://127.0.0.1:4200/metrics`
- SSE 实时事件与日志流：`/api/v1/events/stream`、`/api/v1/logs/stream`
- 健康检查：`/healthz`、`/readyz`

:::

::: details 或从源码编译运行（需要 Rust 1.95+）
```bash
cargo run -p rustflow-cli -- init-config --output rustflow.toml
cargo run -p rustflow-cli -- db migrate --config rustflow.toml
cargo run -p rustflow-cli -- server start --config rustflow.toml
```
:::

## 2. 运行 Python 工作流

使用 Python 3.11 或更新版本。从 [GitHub Releases](https://github.com/BAIGUANGMEI/rustflow/releases/tag/v0.11.6) 下载对应系统的 `.whl` 文件，在下载目录中执行以下命令。

::: code-group

```bash [Linux / macOS]
python -m venv .venv
source .venv/bin/activate
pip install ./rustflow-0.11.6-cp311-abi3-*.whl
```

```powershell [Windows]
python -m venv .venv
$Wheel = Get-Item .\rustflow-0.11.6-cp311-abi3-win_amd64.whl
.\.venv\Scripts\python.exe -m pip install $Wheel.FullName
.\.venv\Scripts\Activate.ps1
```

:::

::: details 或从源码构建 Python SDK
```bash
cargo build -p rustflow-cli
cd crates/rustflow-sdk-python
python -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\Activate.ps1
pip install maturin pytest
maturin develop
```
:::

将下方代码保存为 `pipeline.py`，运行 `python pipeline.py`。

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

也可注册为定时部署，由 Worker 托管执行：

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

## 3. 启动 Worker

Release 预编译二进制已默认包含 `docker`、`kubernetes` 与 `nats` 特性：

```bash
# 本地子进程 Worker（SIGTERM/Ctrl+C 最多等待 30s 排空在途任务）
rustflow worker start --pool py-process --api-url http://127.0.0.1:4200 --drain-timeout-secs 30

# Docker 容器 Worker
rustflow worker start --pool docker-pool --driver docker \
  --default-image python:3.12-slim --api-url http://127.0.0.1:4200

# Kubernetes Job Worker（Release 已内置；源码编译需加 `--features kubernetes`）
rustflow worker start --pool k8s-pool --driver kubernetes \
  --namespace batch-prod --default-image ghcr.io/example/rustflow-job:0.1.0 \
  --api-url http://rustflow-server:4200
```

## 4. 使用 Docker Compose 启动集群

```bash
# 启动 PostgreSQL 17 + Redis 7 + rustflow-server + rustflow-worker
docker compose --profile app up -d --build

# 如需同时启动 NATS JetStream
docker compose --profile nats up -d nats
```

详细配置见[集群部署指南](/zh/guide/deployment#cluster)。
