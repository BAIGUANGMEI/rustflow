"""Round-trip Python flow inputs through the orchestrator and the execution runner."""

import asyncio

import pytest

from rustflow import flow, get_flow_context
from rustflow_test_support import http_json


def stored_run(server, run_id):
    status, detail = http_json("GET", f"{server}/api/v1/flow-runs/{run_id}")
    assert status == 200
    return detail["flow_run"]


@pytest.mark.parametrize("asynchronous", [False, True])
def test_flow_history_includes_explicit_positional_parameters(rustflow_server, asynchronous):
    @flow(api_url=rustflow_server)
    def sample(count, label, /, name, *tags, enabled=True, default=3, **metadata):
        return get_flow_context().flow_run_id

    @flow(api_url=rustflow_server)
    async def async_sample(count, label, /, name, *tags, enabled=True, default=3, **metadata):
        return get_flow_context().flow_run_id

    call = async_sample if asynchronous else sample
    result = call(0, None, "job", "a", "b", enabled=False, region="north")
    run = stored_run(rustflow_server, asyncio.run(result) if asynchronous else result)
    assert run["parameters"] == {
        "count": 0, "label": None, "name": "job", "tags": ["a", "b"],
        "enabled": False, "region": "north",
    }


def test_subflow_history_records_child_arguments_not_parent_values(rustflow_server):
    @flow
    def child(label, amount=3):
        return get_flow_context().flow_run_id

    @flow(api_url=rustflow_server)
    def parent(label):
        return get_flow_context().flow_run_id, child(label + "-child", 0)

    parent_id, child_id = parent("parent")
    assert stored_run(rustflow_server, parent_id)["parameters"] == {"label": "parent"}
    run = stored_run(rustflow_server, child_id)
    assert run["root_flow_run_id"] == parent_id
    assert run["parameters"] == {"label": "parent-child", "amount": 0}


def test_positional_only_and_duplicate_keyword_keep_both_values(rustflow_server):
    @flow(api_url=rustflow_server)
    def sample(value, /, **options):
        return get_flow_context().flow_run_id

    run = stored_run(rustflow_server, sample("first", value="second", note="ok"))
    assert run["parameters"] == {"value": "first", "options": {"value": "second", "note": "ok"}}


@pytest.mark.parametrize("asynchronous", [False, True])
def test_entrypoint_replays_positional_defaults_and_varargs(tmp_path, asynchronous):
    from rustflow import execute_entrypoint

    (tmp_path / "job.py").write_text(
        ("async " if asynchronous else "")
        + "def run(first=1, second=2, /, name='default', *tags: int, enabled=True, **extra):\n"
        + "    return first, second, name, tags, enabled, extra\n",
        encoding="utf-8",
    )
    result = execute_entrypoint(
        "job.py:run", {"second": 0, "tags": [2, 5], "enabled": False, "region": "east"},
        working_dir=str(tmp_path),
    )
    assert result == (1, 0, "default", (2, 5), False, {"region": "east"})


def test_serve_replays_positional_only_arguments(rustflow_server):
    from threading import Event, Timer

    observed = []

    @flow(name="positional", api_url=rustflow_server)
    def sample(value: int, /, label="default", *tags: str, enabled=True):
        observed.append((value, label, tags, enabled))

    settings = dict(work_pool="arg-pool", entrypoint="flows.py:sample")
    dep = sample.deploy("with-args", **settings)
    params = {"value": 0, "tags": ["a", "b"], "enabled": False}
    _, result = http_json(
        "POST", f"{rustflow_server}/api/v1/deployments/{dep['id']}/run", {"parameters": params}
    )
    stop = Event()
    timeout = Timer(6, stop.set)
    timeout.start()
    try:
        assert sample.serve(
            "with-args", max_runs=1, poll_interval=0.05, stop_event=stop, **settings
        ) == 1
    finally:
        timeout.cancel()
    assert observed == [(0, "default", ("a", "b"), False)]
    run = stored_run(rustflow_server, result["flow_run"]["id"])
    assert run["state_type"] == "completed"
    assert run["parameters"] == params
    assert dep["parameter_schema"]["properties"]["tags"] == {
        "type": "array", "items": {"type": "string"}
    }
    assert dep["parameter_schema"]["required"] == ["value"]


@pytest.mark.parametrize(
    ("params", "message"),
    [({"value": 1, "tags": "oops"}, "must be an array"), ({"tags": []}, "missing required")],
)
def test_bad_positional_input_stops_before_user_code(tmp_path, params, message):
    from rustflow import RustflowError, execute_entrypoint

    (tmp_path / "job.py").write_text(
        "def run(value, /, *tags): raise AssertionError('user code must not run')",
        encoding="utf-8",
    )
    with pytest.raises(RustflowError, match=message):
        execute_entrypoint("job.py:run", params, working_dir=str(tmp_path))


def test_process_worker_receives_async_positional_and_keyword_arguments(rustflow_server, tmp_path):
    import json
    from rustflow_test_support import process_worker, wait_for_completion

    (tmp_path / "job.py").write_text(
        "import json\nfrom pathlib import Path\nfrom rustflow import flow\n"
        "@flow(name='args-worker')\n"
        "async def sample(a: int, /, b=4, *rest: str, flag: bool = True):\n"
        "    Path('seen.json').write_text(json.dumps([a, b, rest, flag]), encoding='utf-8')\n",
        encoding="utf-8",
    )

    @flow(name="args-worker", api_url=rustflow_server)
    async def sample(a: int, /, b=4, *rest: str, flag: bool = True):
        pass

    dep = sample.deploy("args-worker", work_pool="args-worker", entrypoint="job.py:sample",
                        working_dir=str(tmp_path))
    params = {"a": 0, "rest": ["x", "y"], "flag": False}
    _, result = http_json(
        "POST", f"{rustflow_server}/api/v1/deployments/{dep['id']}/run", {"parameters": params}
    )
    run_id = result["flow_run"]["id"]
    with process_worker(rustflow_server, "args-worker", tmp_path) as worker:
        wait_for_completion(rustflow_server, run_id, worker)
    assert json.loads((tmp_path / "seen.json").read_text(encoding="utf-8")) == [0, 4, ["x", "y"], False]
    assert stored_run(rustflow_server, run_id)["parameters"] == params
