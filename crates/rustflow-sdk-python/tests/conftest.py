"""Run a fresh single-port RustFlow server for each SDK integration test."""

from pathlib import Path
import socket
import subprocess
import time
from typing import Iterator

import pytest

from rustflow_test_support import cli_bin, http_json


@pytest.fixture()
def rustflow_server(tmp_path: Path) -> Iterator[str]:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    url = f"http://127.0.0.1:{port}"
    config = tmp_path / "rustflow.toml"
    config.write_text(
        f'[server]\nhost = "127.0.0.1"\nport = {port}\n'
        '[storage]\nbackend = "sqlite"\npath = "test.db"\n'
        'max_read_connections = 4\nbusy_timeout_ms = 5000\n'
        '[observability]\nlog_level = "error"\nlog_format = "json"\n',
        encoding="utf-8",
    )
    # Logging to disk avoids a full PIPE blocking the server during a test.
    log_path = tmp_path / "server.log"
    with log_path.open("wb") as log:
        proc = subprocess.Popen(
            [cli_bin(), "server", "start", "--config", str(config)],
            cwd=tmp_path,
            stdout=log,
            stderr=subprocess.STDOUT,
        )
        try:
            deadline = time.monotonic() + 10
            while proc.poll() is None and time.monotonic() < deadline:
                try:
                    status, payload = http_json("GET", f"{url}/readyz")
                    if status == 200 and payload.get("status") == "ready":
                        break
                except OSError:
                    pass
                time.sleep(0.05)
            else:
                pytest.fail("server startup failed: " + log_path.read_text(errors="replace")[-4000:])
            yield url
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
