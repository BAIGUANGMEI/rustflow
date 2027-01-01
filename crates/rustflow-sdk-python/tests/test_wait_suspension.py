"""Verify suspension using an actual process worker, persistent storage and a fresh API."""

import os
import time
from uuid import uuid4

import pytest

from rustflow import DurableExecution, RustflowError, Waits, flow
from rustflow_test_support import http_json, process_worker, recovery_server, wait_for_completion

JOB = """\
from pathlib import Path
from rustflow import DurableExecution, flow

def start():
    with Path("steps.log").open("a") as log:
        log.write("A")
    return 40

@flow(name="park")
def park(execution_id: str, mode: str):
    if mode == "quick":
        return
    step = DurableExecution(execution_id, version="1", suspend_on_wait=True)
    n = step.run("start", start)
    if mode == "timer":
        step.waits.sleep("delay", 2)
        extra = 2
    else:
        extra = step.waits.wait_signal("ready", timeout=120)
    step.run("done", lambda a, b: a + b, n, extra)
"""


def deploy(root, url, key):
    (root / "park.py").write_text(JOB, encoding="utf-8")

    @flow(name="park", api_url=url)
    def park(execution_id: str, mode: str):
        pass

    return park.deploy(key, work_pool=key, working_dir=str(root), entrypoint="park.py:park")["id"]


def launch(url, dep, key, mode):
    _, body = http_json("POST", f"{url}/api/v1/deployments/{dep}/run",
                        {"parameters": {"execution_id": key, "mode": mode}})
    return body["flow_run"]["id"]


def await_pause(url, run, worker):
    end = time.monotonic() + 15
    while True:
        current = http_json("GET", f"{url}/api/v1/flow-runs/{run}")[1]["flow_run"]
        if current["state_type"] == "paused":
            return current
        assert current["state_type"] in ("scheduled", "pending", "running"), current
        assert worker.poll() is None and time.monotonic() < end, current
        time.sleep(.05)


@pytest.mark.parametrize("postgres", [False, pytest.param(True, marks=pytest.mark.skipif(
    not os.environ.get("RUSTFLOW_TEST_RECOVERY_POSTGRES_URL"),
    reason="needs an isolated PostgreSQL database",
))], ids=["sqlite", "postgres"])
def test_wait_frees_slot_and_resumes_after_restart(tmp_path, postgres):
    key = uuid4().hex
    with recovery_server(tmp_path, postgres) as url:
        dep = deploy(tmp_path, url, key)
        first = launch(url, dep, key, "signal")
        with process_worker(url, key, tmp_path) as worker:
            await_pause(url, first, worker)
            quick = launch(url, dep, uuid4().hex, "quick")
            wait_for_completion(url, quick, worker)
            assert (tmp_path / "steps.log").read_text() == "A"

    with recovery_server(tmp_path, postgres) as url:
        state = DurableExecution(key, version="1", api_url=url)
        state.waits.send_signal("ready", 2, request_id="send")
        with process_worker(url, key, tmp_path) as worker:
            wait_for_completion(url, first, worker)
        assert state.checkpoints.load("done").value["result"] == 42
        stats = http_json("GET", url + "/api/v1/stats")[1]["metrics"]
        assert stats["wait_wake_scheduled"] >= 1
        assert stats["wait_wake_last_scan_timestamp_seconds"] > 0
        assert (tmp_path / "steps.log").read_text() == "A"


def test_wait_timer_requeues_same_run(tmp_path):
    key = uuid4().hex
    with recovery_server(tmp_path, False) as url:
        dep = deploy(tmp_path, url, key)
        async_job = JOB.replace("def park(", "async def park(").replace(
            "step.waits.sleep(", "await step.waits.sleep_async(")
        (tmp_path / "park.py").write_text(async_job, encoding="utf-8")
        run = launch(url, dep, key, "timer")
        with process_worker(url, key, tmp_path) as worker:
            await_pause(url, run, worker)
            wait_for_completion(url, run, worker)
        assert (tmp_path / "steps.log").read_text() == "A"


def test_wait_suspension_rejects_unattached_flow(rustflow_server):
    @flow(api_url=rustflow_server)
    def inline():
        Waits("inline", version="1", suspend=True).wait_signal("test")

    with pytest.raises(RustflowError, match="deployed root flow"):
        inline()

def test_late_signal_cannot_reactivate_cancelled_deployment(tmp_path):
    key = uuid4().hex
    with recovery_server(tmp_path, False) as url:
        run = launch(url, deploy(tmp_path, url, key), key, "signal")
        with process_worker(url, key, tmp_path) as worker:
            await_pause(url, run, worker)
            path = f"{url}/api/v1/flow-runs/{run}"
            http_json("POST", path + "/cancel", {"reason": "stop"})
            state = DurableExecution(key, version="1", api_url=url)
            state.waits.send_signal("ready", 2, request_id="late")
            time.sleep(1.25)
            assert http_json("GET", path)[1]["flow_run"]["state_type"] == "cancelled"
            assert state.checkpoints.load("done") is None
