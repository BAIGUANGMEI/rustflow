"""Delivery failures after a worker has atomically claimed a run."""

import json
import sqlite3

import pytest

from rustflow import _native, flow
from rustflow_test_support import http_json


@pytest.mark.parametrize("batch_size", [1, 2])
def test_poll_requeues_only_unreadable_deployments(rustflow_server, tmp_path, batch_size):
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
    if batch_size == 1:
        with pytest.raises(RuntimeError, match="deployment"):
            worker.poll_work(1)
    batch = [json.loads(raw) for raw in worker.poll_work(batch_size)]
    assert [item["flow_run_id"] for item in batch] == [run_ids[1]]
    assert batch[0]["entrypoint"] == "healthy.py:sample"
    assert not worker.poll_work(1)

    _, detail = http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{run_ids[0]}")
    assert detail["flow_run"]["state_type"] == "scheduled"
    assert detail["flow_run"]["state_name"] == "AwaitingDeployment"
    assert not detail["flow_run"].get("worker_id")
    set_steps("[]")
    # Advance the retry clock for this record without sleeping in the test.
    with sqlite3.connect(tmp_path / "test.db") as db:
        db.execute("UPDATE flow_runs SET updated_at = updated_at - 31000000 WHERE id = ?", (run_ids[0],))
    recovered = [json.loads(raw) for raw in worker.poll_work(2)]
    assert [item["flow_run_id"] for item in recovered] == [run_ids[0]]
    assert recovered[0]["entrypoint"] == "unreadable.py:sample"


def test_single_slot_worker_passes_unreadable_deployment(rustflow_server, tmp_path):
    from rustflow_test_support import process_worker, wait_for_completion

    @flow(name="stream", api_url=rustflow_server)
    def sample():
        pass

    (tmp_path / "flow.py").write_text(
        "from rustflow import flow\n@flow(name='stream')\ndef sample():\n    pass\n",
        encoding="utf-8",
    )
    run_ids = []
    for name in ("unreadable", "healthy"):
        dep = sample.deploy(
            name, work_pool="stream", entrypoint="flow.py:sample", working_dir=str(tmp_path),
        )
        _, result = http_json("POST", f"{rustflow_server}/api/v1/deployments/{dep['id']}/run", {})
        run_ids.append(result["flow_run"]["id"])
    with sqlite3.connect(tmp_path / "test.db") as db:
        db.execute("UPDATE deployments SET pull_steps_json = '{}' WHERE name = 'unreadable'")

    with process_worker(rustflow_server, "stream", tmp_path) as worker:
        wait_for_completion(rustflow_server, run_ids[1], worker)
        _, detail = http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{run_ids[0]}")
        assert detail["flow_run"]["state_name"] == "AwaitingDeployment"
        assert not detail["flow_run"].get("worker_id")
