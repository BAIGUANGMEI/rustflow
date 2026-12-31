"""HTTP and CLI helpers for the SDK's local integration tests."""

from contextlib import contextmanager
import json
import os
from pathlib import Path
import subprocess
import time
from typing import Any
import urllib.request

import pytest


def http_json(method: str, url: str, body: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=5) as resp:
        return resp.status, json.loads(resp.read().decode("utf-8"))


def cli_bin() -> str:
    override = os.environ.get("RUSTFLOW_CLI_BIN")
    if override:
        binary = Path(override)
    else:
        root = Path(__file__).resolve().parents[3]
        binary = root / "target" / "debug" / ("rustflow.exe" if os.name == "nt" else "rustflow")
    if not binary.is_file():
        pytest.fail(f"rustflow CLI not found at {binary}, run `cargo build -p rustflow-cli`")
    return str(binary.resolve())


@contextmanager
def process_worker(server: str, pool: str, cwd: Path):
    """Run a single-slot Rust worker until the end of the test."""
    worker = subprocess.Popen(
        [cli_bin(), "worker", "start", "--pool", pool, "--name", "local",
         "--max-concurrent", "1", "--api-url", server],
        cwd=cwd,
    )
    try:
        yield worker
    finally:
        worker.terminate()
        try:
            worker.wait(timeout=5)
        except subprocess.TimeoutExpired:
            worker.kill()
            worker.wait()


def wait_for_completion(
    server: str, run_id: str, worker: subprocess.Popen, *, expected_state: str = "completed"
) -> None:
    deadline = time.monotonic() + 15
    while True:
        _, detail = http_json("GET", f"{server}/api/v1/flow-runs/{run_id}")
        run = detail["flow_run"]
        if run["state_type"] in ("completed", "failed", "crashed", "cancelled"):
            assert run["state_type"] == expected_state, run
            return
        assert worker.poll() is None and time.monotonic() < deadline, run
        time.sleep(0.05)
