# 快速开始

## 环境要求

- **预编译单二进制（`v0.2.4`，推荐）**：零运行时依赖，Release 压缩包已内置 Web UI、SQLite/PostgreSQL、Redis/NATS 与 Process/Docker/Kubernetes 驱动。
- **Python SDK（可选）**：安装预编译 `abi3-py311` wheel 只需 Python `>= 3.11`（无需安装 Rust 工具链）。
- **源码编译（仅在自行编译时需要）**：Rust `>= 1.95`（Edition 2024；无需系统 `protoc`，由 `protoc-bin-vendored` 自动提供）。
- **生产集群与容器驱动（可选）**：Docker Desktop 或 Docker Engine。

## 1. 安装并启动单二进制本地模式（SQLite WAL）

从 [GitHub Releases（`v0.2.4`）](https://github.com/BAIGUANGMEI/rustflow/releases/tag/v0.2.4) 下载对应平台压缩包：

**Linux（`x86_64`）**

```bash
VERSION=v0.2.4
TARGET=x86_64-unknown-linux-gnu
curl -fsSLO "https://github.com/BAIGUANGMEI/rustflow/releases/download/${VERSION}/rustflow-${VERSION}-${TARGET}.tar.gz"
curl -fsSLO "https://github.com/BAIGUANGMEI/rustflow/releases/download/${VERSION}/rustflow-${VERSION}-${TARGET}.tar.gz.sha256"
sha256sum -c "rustflow-${VERSION}-${TARGET}.tar.gz.sha256"
tar -xzf "rustflow-${VERSION}-${TARGET}.tar.gz"
sudo install -m 0755 rustflow /usr/local/bin/rustflow
```

**macOS（`aarch64` / Apple Silicon）**

```bash
VERSION=v0.2.4
TARGET=aarch64-apple-darwin
curl -fsSLO "https://github.com/BAIGUANGMEI/rustflow/releases/download/${VERSION}/rustflow-${VERSION}-${TARGET}.tar.gz"
curl -fsSLO "https://github.com/BAIGUANGMEI/rustflow/releases/download/${VERSION}/rustflow-${VERSION}-${TARGET}.tar.gz.sha256"
shasum -a 256 -c "rustflow-${VERSION}-${TARGET}.tar.gz.sha256"
tar -xzf "rustflow-${VERSION}-${TARGET}.tar.gz"
# 如遇 macOS 未签名隔离提示：xattr -d com.apple.quarantine ./rustflow
sudo install -m 0755 rustflow /usr/local/bin/rustflow
```

**Windows（`x64` / PowerShell）**

```powershell
$Version = "v0.2.4"
$Zip = "rustflow-$Version-x86_64-pc-windows-msvc.zip"
Invoke-WebRequest "https://github.com/BAIGUANGMEI/rustflow/releases/download/$Version/$Zip" -OutFile $Zip
Invoke-WebRequest "https://github.com/BAIGUANGMEI/rustflow/releases/download/$Version/$Zip.sha256" -OutFile "$Zip.sha256"
$Expected = (Get-Content "$Zip.sha256").Split(" ")[0].ToLower()
$Actual = (Get-FileHash $Zip -Algorithm SHA256).Hash.ToLower()
if ($Expected -ne $Actual) { throw "SHA256 mismatch: $Actual != $Expected" }
Expand-Archive -Path $Zip -DestinationPath "$HOME\.local\bin" -Force
# 将 $HOME\.local\bin 加入 PATH 后运行 rustflow version 验证
```

启动本地控制面：

```bash
rustflow version
rustflow init-config --output rustflow.toml
rustflow db migrate --config rustflow.toml
rustflow server start --config rustflow.toml
```

::: details 或从源码编译运行（需要 Rust 1.95+）
```bash
cargo run -p rustflow-cli -- init-config --output rustflow.toml
cargo run -p rustflow-cli -- db migrate --config rustflow.toml
cargo run -p rustflow-cli -- server start --config rustflow.toml
```
:::

启动后同一端口（`http://127.0.0.1:4200`）暴露以下入口：

- Web UI 控制台：`http://127.0.0.1:4200/`
- 交互式 OpenAPI 3.1 调试器：`http://127.0.0.1:4200/docs`
- OpenAPI 3.1.0 文档：`http://127.0.0.1:4200/openapi.json`
- Prometheus 指标：`http://127.0.0.1:4200/metrics`
- SSE 实时事件与日志流：`/api/v1/events/stream`、`/api/v1/logs/stream`
- 健康检查：`/healthz`、`/readyz`

## 2. 使用 Python SDK 运行第一个工作流

从 [GitHub Releases（`v0.2.4`）](https://github.com/BAIGUANGMEI/rustflow/releases/tag/v0.2.4) 下载对应系统的 `abi3-py311` wheel 并直接安装（无需安装 Rust 工具链）：

```bash
python -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\Activate.ps1
pip install ./rustflow-0.2.4-cp311-abi3-*.whl
python -c "import rustflow; print(rustflow.__file__)"
```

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

运行 `pipeline.py`：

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

## 3. 启动多形态 Worker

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

## 4. 一键拉起生产集群（Docker Compose）

```bash
# 启动 PostgreSQL 17 + Redis 7 + rustflow-server + rustflow-worker
docker compose --profile app up -d --build

# 如需同时启动 NATS JetStream
docker compose --profile nats up -d nats
```

::: tip 免安装先行体验
前往 [在线交互 Demo](/zh/demo) 直接在浏览器里体验 `RulePipeline`、令牌桶衰减、JSON Schema 校验、自动化触发与 REST API。
:::
