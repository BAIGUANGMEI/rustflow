# 快速开始

## 环境要求

- **Rust `>= 1.95`**（Edition 2024）。无需系统安装 `protoc`（由 `protoc-bin-vendored` 自动提供）。
- **Python SDK（可选）**：Python `>= 3.11`、`maturin`、`pytest`。
- **生产集群与容器驱动（可选）**：Docker Desktop 或 Docker Engine。

## 1. 单二进制本地启动（SQLite WAL）

```bash
cargo run -p rustflow-cli -- init-config --output rustflow.toml
cargo run -p rustflow-cli -- db migrate --config rustflow.toml
cargo run -p rustflow-cli -- server start --config rustflow.toml
```

启动后同一端口（`http://127.0.0.1:4200`）暴露以下入口：

- Web UI 控制台：`http://127.0.0.1:4200/`
- 交互式 OpenAPI 3.1 调试器：`http://127.0.0.1:4200/docs`
- OpenAPI 3.1.0 文档：`http://127.0.0.1:4200/openapi.json`
- Prometheus 指标：`http://127.0.0.1:4200/metrics`
- SSE 实时事件流：`http://127.0.0.1:4200/api/v1/events/stream`
- 健康检查：`/healthz`、`/readyz`

## 2. 使用 Python SDK 运行第一个工作流

```bash
cargo build -p rustflow-cli
cd crates/rustflow-sdk-python
python -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\Activate.ps1
pip install maturin pytest
maturin develop
```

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

## 3. 启动多形态 Worker

```bash
# 本地子进程 Worker
rustflow worker start --pool py-process --api-url http://127.0.0.1:4200

# Docker 容器 Worker（默认开启 docker feature）
rustflow worker start --pool docker-pool --driver docker \
  --default-image python:3.12-slim --api-url http://127.0.0.1:4200

# Kubernetes Job Worker（需 --features kubernetes 编译）
cargo build --release -p rustflow-cli --features kubernetes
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
