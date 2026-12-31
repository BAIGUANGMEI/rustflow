"""HTTP and CLI helpers for the SDK's local integration tests."""

import json
import os
from pathlib import Path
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
