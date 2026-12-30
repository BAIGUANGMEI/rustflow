"""End-to-end integration tests for the rustflow PyO3 Python SDK and Rust Worker -> Python flow."""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

import pytest

from rustflow import CachedResult, flow, get_run_logger, task


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _http_json(method: str, url: str, body: dict | None = None) -> tuple[int, dict]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=5) as resp:
        return resp.status, json.loads(resp.read().decode("utf-8"))


def _cli_bin() -> str:
    env_bin = os.environ.get("RUSTFLOW_CLI_BIN")
    if env_bin and Path(env_bin).exists():
        return env_bin
    repo_root = Path(__file__).resolve().parents[3]
    candidate = repo_root / "target" / "debug" / ("rustflow.exe" if os.name == "nt" else "rustflow")
    if not candidate.exists():
        pytest.fail(f"rustflow CLI binary not found at {candidate}; run `cargo build -p rustflow-cli`")
    return str(candidate)


@pytest.fixture()
def rustflow_server():
    port = _free_port()
    api_url = f"http://127.0.0.1:{port}"
    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "py_e2e.db"
        cfg_path = Path(tmp) / "rustflow.toml"
        escaped_db = str(db_path).replace("\\", "/")
        cfg_path.write_text(
            f"""
[server]
host = "127.0.0.1"
port = {port}

[storage]
backend = "sqlite"
path = "{escaped_db}"
max_read_connections = 4
busy_timeout_ms = 5000

[observability]
log_level = "error"
log_format = "json"
""",
            encoding="utf-8",
        )
        proc = subprocess.Popen(
            [_cli_bin(), "server", "start", "--config", str(cfg_path)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            deadline = time.time() + 10.0
            while time.time() < deadline:
                try:
                    status, payload = _http_json("GET", f"{api_url}/readyz")
                    if status == 200 and payload.get("status") == "ready":
                        break
                except Exception:
                    time.sleep(0.1)
            else:
                out, err = proc.communicate(timeout=2)
                pytest.fail(f"server failed to become ready: stdout={out!r} stderr={err!r}")

            yield api_url
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()


def test_python_flow_retry_cache_and_logs(rustflow_server: str) -> None:
    attempts = {"count": 0}
    cached_execs = {"count": 0}
    cache_key = "py-e2e-summary-v1"

    @task(name="flaky-py", retries=2, retry_delay_seconds=0.05)
    def flaky() -> int:
        attempts["count"] += 1
        get_run_logger().info(f"python attempt {attempts['count']}")
        if attempts["count"] < 3:
            raise ValueError(f"boom {attempts['count']}")
        return 99

    @task(name="cached-py", cache_key=cache_key)
    def compute_cached() -> str:
        from rustflow import get_task_context

        cached_execs["count"] += 1
        tctx = get_task_context()
        assert tctx is not None
        tctx.set_data_ref("mem://py-summary-1")
        return "fresh"

    @flow(name="py-retry-cache-flow", namespace="py-e2e", api_url=rustflow_server)
    def run_once():
        get_run_logger().info("python flow starting")
        val = flaky()
        cached = compute_cached()
        return val, cached

    val1, cached1 = run_once()
    assert val1 == 99
    assert cached1 == "fresh"
    assert attempts["count"] == 3
    assert cached_execs["count"] == 1

    # Second run hits server-side cache and skips compute_cached body.
    @flow(name="py-cache-hit-flow", namespace="py-e2e", api_url=rustflow_server)
    def run_cached():
        return compute_cached()

    cached2 = run_cached()
    assert isinstance(cached2, CachedResult)
    assert cached2.data_ref == "mem://py-summary-1"
    assert cached_execs["count"] == 1

    _, runs_body = _http_json("GET", f"{rustflow_server}/api/v1/flow-runs?limit=10")
    runs = runs_body["flow_runs"]
    assert len(runs) == 2
    assert all(r["state_type"] == "completed" for r in runs)

    # Locate the first flow run (has flaky-py task).
    target_run_id = None
    for r in runs:
        _, detail = _http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{r['id']}")
        tasks = detail["task_runs"]
        if len(tasks) == 2:
            target_run_id = r["id"]
            assert tasks[0]["attempt"] == 3
            assert tasks[0]["state_type"] == "completed"
            assert tasks[1]["state_type"] == "completed"
            break
    assert target_run_id is not None

    _, logs_body = _http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{target_run_id}/logs")
    messages = [entry["message"] for entry in logs_body["logs"]]
    assert "python flow starting" in messages
    assert "python attempt 3" in messages


def test_rust_worker_executes_python_flow_end_to_end(rustflow_server: str) -> None:
    with tempfile.TemporaryDirectory() as tmp:
        script_path = Path(tmp) / "worker_flow.py"
        script_path.write_text(
            """
from rustflow import flow, task, get_run_logger

@task(name="py-worker-task")
def double(x: int) -> int:
    get_run_logger().info(f"doubling {x}")
    return x * 2

@flow(name="worker-executed-py-flow", namespace="py-e2e")
def main():
    get_run_logger().info("inside worker subprocess")
    assert double(21) == 42

if __name__ == "__main__":
    main()
""",
            encoding="utf-8",
        )

        # Register work pool pointing to the current venv Python + parameter script path.
        status, pool_resp = _http_json(
            "POST",
            f"{rustflow_server}/api/v1/work-pools",
            {
                "name": "py-process",
                "pool_type": "process",
                "base_job_template": {
                    "command": [sys.executable, "{{ flow_run.parameters.script }}"]
                },
            },
        )
        assert status == 200
        pool_id = pool_resp["work_pool"]["id"]

        # Start real Rust worker subprocess.
        worker_proc = subprocess.Popen(
            [
                _cli_bin(),
                "worker",
                "start",
                "--pool",
                "py-process",
                "--name",
                "py-e2e-worker",
                "--api-url",
                rustflow_server,
                "--max-concurrent",
                "2",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            # Create a dummy flow run or look up flows after creating via Python? Wait:
            # create a deployment via a helper Python flow first? Better: upsert flow directly via
            # a minimal flow call so we have a valid flow_id in storage.
            @flow(name="worker-executed-py-flow", namespace="py-e2e", api_url=rustflow_server)
            def bootstrap_flow():
                return "ok"

            bootstrap_flow()

            _, flows_resp = _http_json("GET", f"{rustflow_server}/api/v1/flows")
            flow_id = next(
                f["id"]
                for f in flows_resp["flows"]
                if f["name"] == "worker-executed-py-flow"
            )

            status, dep_resp = _http_json(
                "POST",
                f"{rustflow_server}/api/v1/deployments",
                {
                    "flow_id": flow_id,
                    "work_pool_id": pool_id,
                    "name": "run-py-script",
                    "parameters": {"script": str(script_path)},
                },
            )
            assert status == 200
            dep_id = dep_resp["deployment"]["id"]

            status, trig_resp = _http_json(
                "POST",
                f"{rustflow_server}/api/v1/deployments/{dep_id}/run",
                {},
            )
            assert status == 201
            flow_run_id = trig_resp["flow_run"]["id"]

            deadline = time.time() + 15.0
            detail = None
            while time.time() < deadline:
                _, detail = _http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{flow_run_id}")
                state = detail["flow_run"]["state_type"]
                if state in ("completed", "failed", "crashed", "cancelled"):
                    break
                time.sleep(0.1)

            assert detail is not None
            assert detail["flow_run"]["state_type"] == "completed", detail["flow_run"]
            assert len(detail["task_runs"]) == 1
            assert detail["task_runs"][0]["name"] == "py-worker-task"
            assert detail["task_runs"][0]["state_type"] == "completed"

            _, logs_resp = _http_json(
                "GET", f"{rustflow_server}/api/v1/flow-runs/{flow_run_id}/logs"
            )
            messages = [entry["message"] for entry in logs_resp["logs"]]
            assert "inside worker subprocess" in messages
            assert "doubling 21" in messages
        finally:
            worker_proc.terminate()
            try:
                worker_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                worker_proc.kill()
