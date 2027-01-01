"""Re-enter an actual deployment without redoing committed work."""

from concurrent.futures import ThreadPoolExecutor
import json
import subprocess
from urllib.error import HTTPError

import pytest

from rustflow import flow
from rustflow_test_support import cli_bin, http_json, process_worker, wait_for_completion

SOURCE = """\
from pathlib import Path
from rustflow import DurableExecution, flow, task

@task
def completed_part(n):
    with Path("calls.txt").open("a") as out:
        out.write("x")
    return n * 2

@flow(name="recover")
def recover(execution_id: str, n: int):
    steps = DurableExecution(execution_id, version="1")
    value = steps.run("part", completed_part, n)
    marker = Path("interrupted")
    if not marker.exists():
        marker.touch()
        raise RuntimeError("interrupt between committed steps")
    steps.run("next", lambda number: number + 1, value)
    Path("result.txt").write_text(str(value + 1))
"""


def test_durable_resume_under_duplicate_requests(rustflow_server, tmp_path):
    @flow(name="recover", api_url=rustflow_server)
    def recover(execution_id: str, n: int):
        pass

    (tmp_path / "recover.py").write_text(SOURCE, encoding="utf-8")
    dep = recover.deploy("resume", work_pool="recovery", entrypoint="recover.py:recover",
                         working_dir=str(tmp_path))
    api = rustflow_server + "/api/v1"
    params = {"execution_id": "one-execution", "n": 21}
    _, data = http_json("POST", f"{api}/deployments/{dep['id']}/run", {"parameters": params})
    source = data["flow_run"]["id"]

    def resume(run=source, execution="one-execution"):
        return http_json("POST", f"{api}/flow-runs/{run}/resume", {"execution_id": execution})

    with pytest.raises(HTTPError) as exc:
        resume()
    assert exc.value.code == 409  # still scheduled

    with process_worker(rustflow_server, "recovery", tmp_path) as worker:
        wait_for_completion(rustflow_server, source, worker, expected_state="failed")
        with pytest.raises(HTTPError) as exc:
            resume(execution="wrong")
        assert exc.value.code == 409
        with ThreadPoolExecutor(6) as callers:
            replies = list(callers.map(lambda _: resume(), range(6)))
        assert sorted(status for status, _ in replies) == [200] * 5 + [201]
        ids = {body["flow_run"]["id"] for _, body in replies}
        assert len(ids) == 1 and source not in ids
        attempt = ids.pop()
        wait_for_completion(rustflow_server, attempt, worker)
        with pytest.raises(HTTPError) as exc:
            resume(attempt)
        assert exc.value.code == 409
    output = subprocess.check_output(
        [cli_bin(), "run", "resume", source, "--execution-id", params["execution_id"],
         "--api-url", rustflow_server, "--json"]
    )
    existing = json.loads(output)
    assert existing["resumed_from"] == source
    assert existing["flow_run"]["id"] == attempt
    assert existing["flow_run"]["root_flow_run_id"] == source
    assert existing["flow_run"]["parameters"] == params
    assert (tmp_path / "calls.txt").read_text() == "x"
    assert (tmp_path / "result.txt").read_text() == "43"
