"""Delivery failures after a worker has atomically claimed a run."""

import json
import sqlite3

import pytest

from rustflow import _native, flow
from rustflow_test_support import http_json


def test_poll_requeues_only_unreadable_deployments(rustflow_server, tmp_path):
    @flow(name="dispatch", api_url=rustflow_server)
    def sample():
        pass

    pool = "dispatch"
    run_ids = []
    for name in ("unreadable", "healthy"):
        dep = sample.deploy(name, work_pool=pool, entrypoint=f"{name}.py:sample")
        _, result = http_json("POST", f"{rustflow_server}/api/v1/deployments/{dep['id']}/run", {})
        run_ids.append(result["flow_run"]["id"])
    worker = _native.NativeWorkerClient.connect_and_register(rustflow_server, pool, "poll")

    # Simulate data from a server version with a pull step the reader cannot decode.
    def set_steps(raw):
        with sqlite3.connect(tmp_path / "test.db") as db:
            changed = db.execute(
                "UPDATE deployments SET pull_steps_json = ? WHERE name = 'unreadable'", (raw,),
            )
            assert changed.rowcount == 1

    set_steps('[{"kind":"unknown"}]')
    batch = [json.loads(raw) for raw in worker.poll_work(2)]
    assert [item["flow_run_id"] for item in batch] == [run_ids[1]]
    assert batch[0]["entrypoint"] == "healthy.py:sample"
    with pytest.raises(RuntimeError, match="deployment"):
        worker.poll_work(1)

    _, detail = http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{run_ids[0]}")
    assert detail["flow_run"]["state_type"] == "scheduled"
    assert not detail["flow_run"].get("worker_id")
    set_steps("[]")
    recovered = [json.loads(raw) for raw in worker.poll_work(2)]
    assert [item["flow_run_id"] for item in recovered] == [run_ids[0]]
    assert recovered[0]["entrypoint"] == "unreadable.py:sample"
