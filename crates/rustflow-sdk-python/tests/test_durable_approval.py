"""Pause and approve a real deployment, including multi-server PostgreSQL mode."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
import os
import time
from uuid import uuid4

import pytest

from rustflow import DurableExecution, WaitConflict, Waits, flow
from rustflow.variables import _request_json
from rustflow_test_support import process_worker, recovery_server

JOB = """\
from pathlib import Path
from rustflow import DurableExecution, flow

def trace(value):
    with Path("approved.log").open("a") as log:
        log.write(value)
    return value

@flow(name="review")
def review(execution_id: str):
    state = DurableExecution(execution_id, version="1", suspend_on_wait=True)
    state.run("before", trace, "A")
    state.waits.wait_approval("first", "Continue?", timeout=120)
    state.run("after", trace, "B")
"""


@pytest.mark.parametrize("postgres", [False, pytest.param(True, marks=pytest.mark.skipif(
    not os.environ.get("RUSTFLOW_TEST_RECOVERY_POSTGRES_URL"),
    reason="needs an isolated PostgreSQL database",
))], ids=["sqlite", "postgres-two-servers"])
def test_approval_wakes_deployment_once(tmp_path, monkeypatch, postgres):
    execution, operator, reviewer = uuid4().hex, uuid4().hex, uuid4().hex
    config = tmp_path / "auth.toml"
    config.write_text(
        f'[[server.scoped_keys]]\nname="runner"\nkey="{operator}"\nrole="operator"\n'
        f'[[server.scoped_keys]]\nname="reviewer"\nkey="{reviewer}"\nrole="operator"\n',
        encoding="utf8",
    )
    monkeypatch.setenv("RUSTFLOW_API_KEY", operator)
    (tmp_path / "review.py").write_text(JOB, encoding="utf8")
    peer = tmp_path / "second"
    peer.mkdir()
    with recovery_server(tmp_path, postgres, config=config) as url, (
        recovery_server(peer, True, config=config) if postgres else nullcontext(url)
    ) as other:
        @flow(name="review", api_url=url, api_key=operator)
        def review(execution_id: str):
            pass

        dep = review.deploy(execution, work_pool=execution, working_dir=str(tmp_path),
                            entrypoint="review.py:review")
        code, result = _request_json("POST", f"{url}/api/v1/deployments/{dep['id']}/run",
                                     operator, {"parameters": {"execution_id": execution}})
        assert code == 201
        run_url = f"{url}/api/v1/flow-runs/{result['flow_run']['id']}"

        def until(state):
            deadline = time.monotonic() + 30
            while True:
                code, current = _request_json("GET", run_url, operator)
                assert code == 200
                current = current["flow_run"]["state_type"]
                if current == state:
                    return
                assert current not in ("failed", "crashed", "cancelled"), current
                assert time.monotonic() < deadline and worker.poll() is None, current
                time.sleep(.05)

        with process_worker(url, execution, tmp_path) as worker:
            until("paused")
            assert (tmp_path / "approved.log").read_text() == "A"

            def decide(i):
                client = Waits(execution, version="1", api_url=other if i % 2 else url,
                               api_key=reviewer)
                try:
                    return client.decide("first", approve=True, request_id=f"button-{i}")
                except WaitConflict:
                    return None

            with ThreadPoolExecutor(max_workers=4) as pool:
                decisions = [r for r in pool.map(decide, range(4)) if r is not None]
            assert len(decisions) == 1
            assert decisions[0].outcome["actor"] == "key:reviewer"
            until("completed")
        state = DurableExecution(execution, version="1", api_url=other, api_key=operator)
        assert state.checkpoints.load("after").value["result"] == "B"
        assert (tmp_path / "approved.log").read_text() == "AB"
        _, data = _request_json("GET", run_url + "/transitions", operator)
        assert sum(t["reason"] == "durable wait resolved" for t in data["transitions"]) == 1
