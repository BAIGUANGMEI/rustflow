"""Kill a real step process, hard-stop the API, then resume on a fresh worker.

Set RUSTFLOW_TEST_RECOVERY_POSTGRES_URL only for a disposable test database.
SQLite always runs. No external model, credentials or application code are used.
"""

from contextlib import contextmanager
import os
from pathlib import Path
import socket
import subprocess
import time
import uuid

import pytest

from rustflow import DurableExecution, StepInDoubt, flow
from rustflow_test_support import cli_bin, http_json, process_worker, wait_for_completion

JOB = """\
import os
from pathlib import Path
from rustflow import DurableExecution, flow

def first():
    with Path("steps.log").open("a") as stream:
        stream.write("A")
    return 40

def uncertain(value):
    with Path("steps.log").open("a") as stream:
        stream.write("B")
    Path("confirmed.txt").write_text(str(value + 1))
    os._exit(23)

@flow(name="fault")
def fault(execution_id: str):
    steps = DurableExecution(execution_id, version="1")
    a = steps.run("a", first)
    b = steps.run("b", uncertain, a)
    steps.run("c", lambda x: x + 1, b)
"""


@contextmanager
def server(root, postgres):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    url = f"http://127.0.0.1:{port}"
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith("RUSTFLOW_")}
    if postgres:
        env.update(RUSTFLOW_STORAGE__BACKEND="postgres",
                   RUSTFLOW_STORAGE__URL=os.environ["RUSTFLOW_TEST_RECOVERY_POSTGRES_URL"],
                   RUSTFLOW_STORAGE__MAX_CONNECTIONS="8",
                   RUSTFLOW_STORAGE__MIN_CONNECTIONS="1",
                   RUSTFLOW_STORAGE__ACQUIRE_TIMEOUT_SECS="10")
    with (root / "service.log").open("ab") as log:
        child = subprocess.Popen(
            [cli_bin(), "server", "start", "--host", "127.0.0.1", "--port", str(port)],
            cwd=root, env=env, stdout=log, stderr=subprocess.STDOUT,
        )
        try:
            deadline = time.monotonic() + 20
            while child.poll() is None and time.monotonic() < deadline:
                try:
                    _, data = http_json("GET", url + "/readyz")
                    assert data["backend"] == ("postgres" if postgres else "sqlite")
                    break
                except OSError:
                    time.sleep(.05)
            else:
                pytest.fail("test server did not become ready")
            yield url
        finally:
            if child.poll() is None:
                child.kill()
            child.wait(timeout=10)


@pytest.mark.parametrize("postgres", [False, pytest.param(True, marks=pytest.mark.skipif(
    not os.environ.get("RUSTFLOW_TEST_RECOVERY_POSTGRES_URL"),
    reason="needs an isolated PostgreSQL database",
))], ids=["sqlite", "postgres"])
def test_step_exit_and_server_restart(tmp_path, postgres):
    key = uuid.uuid4().hex
    (tmp_path / "fault.py").write_text(JOB, encoding="utf-8")
    with server(tmp_path, postgres) as url:
        @flow(name="fault", api_url=url)
        def fault(execution_id: str):
            pass

        dep = fault.deploy(key, work_pool=key, working_dir=str(tmp_path),
                           entrypoint="fault.py:fault")
        _, payload = http_json("POST", f"{url}/api/v1/deployments/{dep['id']}/run",
                               {"parameters": {"execution_id": key}})
        source = payload["flow_run"]["id"]
        with process_worker(url, key, tmp_path) as worker:
            deadline = time.monotonic() + 20
            while worker.poll() is None and time.monotonic() < deadline:
                _, payload = http_json("GET", f"{url}/api/v1/flow-runs/{source}")
                if payload["flow_run"]["state_type"] in ("failed", "crashed"):
                    break
                time.sleep(.05)
            else:
                pytest.fail("process exit was not reported")
        assert (tmp_path / "steps.log").read_text() == "AB"

    with server(tmp_path, postgres) as url:
        state = DurableExecution(key, version="1", api_url=url)
        assert state.checkpoints.load("a").value["result"] == 40
        assert state.checkpoints.load("c") is None
        with pytest.raises(StepInDoubt) as exc:
            state.run("b", lambda _: pytest.fail("ambiguous operation ran twice"), 40)
        confirmed = int((tmp_path / "confirmed.txt").read_text())
        state.resolve("b", confirmed, expected_revision=exc.value.revision)
        request = f"{url}/api/v1/flow-runs/{source}/resume"
        code, reply = http_json("POST", request, {"execution_id": key})
        assert code == 201
        attempt = reply["flow_run"]["id"]
        with process_worker(url, key, tmp_path) as worker:
            wait_for_completion(url, attempt, worker)
        assert state.checkpoints.load("c").value["result"] == 42
        assert (tmp_path / "steps.log").read_text() == "AB"

    with server(tmp_path, postgres) as url:
        code, replay = http_json("POST", f"{url}/api/v1/flow-runs/{source}/resume",
                                 {"execution_id": key})
        assert code == 200 and replay["flow_run"]["id"] == attempt
        assert replay["flow_run"]["state_type"] == "completed"
