"""Kill a real step process, hard-stop the API, then resume on a fresh worker.

Set RUSTFLOW_TEST_RECOVERY_POSTGRES_URL only for a disposable test database.
SQLite always runs. No external model, credentials or application code are used.
"""

import os
import time
import uuid

import pytest

from rustflow import DAG, DurableExecution, StepInDoubt, flow
from rustflow_test_support import http_json, process_worker, recovery_server, wait_for_completion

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


DAG_JOB = """\
import os
from pathlib import Path
from rustflow import DAG, DurableExecution, flow, task

@task
def part(i):
    with Path("steps.log").open("a") as stream:
        stream.write("ABCD"[i])
    if i == 2:
        Path("confirmed.txt").write_text(str(i + 1))
        os._exit(23)
    return i + 1

@task
def total(values):
    return sum(values)

@flow(name="fault")
def fault(execution_id: str):
    graph = DAG(durable=DurableExecution(execution_id, version="1"), max_in_flight=1)
    parts = graph.map("parts", part, [0, 1, 2, 3])
    graph.reduce("total", total, parts)
    assert graph.run()["total"] == 10
    assert len(graph.reused_steps) == 3
"""


@pytest.mark.parametrize("postgres", [False, pytest.param(True, marks=pytest.mark.skipif(
    not os.environ.get("RUSTFLOW_TEST_RECOVERY_POSTGRES_URL"),
    reason="needs an isolated PostgreSQL database",
))], ids=["sqlite", "postgres"])
@pytest.mark.parametrize("dynamic", [False, True], ids=["step", "dynamic"])
def test_step_exit_and_server_restart(tmp_path, postgres, dynamic):
    if dynamic:
        a = DAG.step_key("parts", slot=1)
        b = DAG.step_key("parts", slot=2)
        c = DAG.step_key("total")
    else:
        a, b, c = "a", "b", "c"
    key = uuid.uuid4().hex
    (tmp_path / "fault.py").write_text(DAG_JOB if dynamic else JOB, encoding="utf-8")
    with recovery_server(tmp_path, postgres) as url:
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
        assert (tmp_path / "steps.log").read_text() == ("ABC" if dynamic else "AB")

    with recovery_server(tmp_path, postgres) as url:
        state = DurableExecution(key, version="1", api_url=url)
        assert state.checkpoints.load(a).value["result"] == (2 if dynamic else 40)
        assert state.checkpoints.load(c) is None
        with pytest.raises(StepInDoubt) as exc:
            state.run(b, lambda _: pytest.fail("ambiguous operation ran twice"), 2 if dynamic else 40)
        confirmed = int((tmp_path / "confirmed.txt").read_text())
        state.resolve(b, confirmed, expected_revision=exc.value.revision)
        request = f"{url}/api/v1/flow-runs/{source}/resume"
        code, reply = http_json("POST", request, {"execution_id": key})
        assert code == 201
        attempt = reply["flow_run"]["id"]
        with process_worker(url, key, tmp_path) as worker:
            wait_for_completion(url, attempt, worker)
        assert state.checkpoints.load(c).value["result"] == (10 if dynamic else 42)
        assert (tmp_path / "steps.log").read_text() == ("ABCD" if dynamic else "AB")

    with recovery_server(tmp_path, postgres) as url:
        code, replay = http_json("POST", f"{url}/api/v1/flow-runs/{source}/resume",
                                 {"execution_id": key})
        assert code == 200 and replay["flow_run"]["id"] == attempt
        assert replay["flow_run"]["state_type"] == "completed"
