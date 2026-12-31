"""Public decorator syntax and flow parameter schemas."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from rustflow import flow, task


@pytest.mark.parametrize("asynchronous", [False, True])
def test_bare_decorators_support_submission_and_schema(rustflow_server, monkeypatch, asynchronous):
    monkeypatch.setenv("RUSTFLOW_API_URL", rustflow_server)

    @task
    def double(value: int) -> int:
        return 2 * value

    @task
    async def add_one(value: int) -> int:
        return value + 1

    @flow
    def batch(value: int):
        return add_one.submit(double.submit(value)).result(timeout=5)

    @flow
    async def async_batch(value: int):
        return await add_one(double(value))

    selected = async_batch if asynchronous else batch
    assert selected.parameter_schema["required"] == ["value"]
    assert callable(selected.deploy) and callable(selected.serve)
    assert callable(double.map) and callable(add_one.submit)
    assert (asyncio.run(selected(20)) if asynchronous else selected(20)) == 41


def test_decorators_keep_positional_names():
    @task("custom-name")
    def named():
        return 1

    @flow("named-flow")
    def sample():
        return named()

    assert callable(named.submit)
    assert callable(sample.deploy)


def test_nullable_any_does_not_restrict_deployment_to_null(rustflow_server):
    from rustflow_test_support import http_json

    @flow(name="passthrough", api_url=rustflow_server)
    def sample(payload: Any | None = None):
        return payload

    dep = sample.deploy("passthrough", work_pool="any-pool", entrypoint="flows.py:sample")
    url = f"{rustflow_server}/api/v1/deployments/{dep['id']}/run"
    for payload in (None, "text", 0, {"nested": [False, 2]}):
        status, resp = http_json("POST", url, {"parameters": {"payload": payload}})
        assert status == 201
        assert resp["flow_run"]["parameters"]["payload"] == payload


def test_nullable_parameters_are_required_unless_the_signature_has_a_default(rustflow_server):
    from rustflow_test_support import http_json
    from urllib.error import HTTPError

    @flow(name="nullable", api_url=rustflow_server)
    def sample(label: str | None, optional: int | None = None):
        return label, optional

    schema = sample.parameter_schema
    assert schema["required"] == ["label"]
    assert {"type": "null"} in schema["properties"]["label"]["anyOf"]
    dep = sample.deploy("nullable-deployment", work_pool="nullable-pool", entrypoint="flows.py:sample")
    url = f"{rustflow_server}/api/v1/deployments/{dep['id']}/run"
    with pytest.raises(HTTPError) as exc:
        http_json("POST", url, {"parameters": {}})
    assert exc.value.code == 400
    for value in (None, "explicit"):
        status, resp = http_json("POST", url, {"parameters": {"label": value}})
        assert status == 201
        assert resp["flow_run"]["parameters"]["label"] == value


def test_serve_workspace_overrides_the_decorator_for_attached_runs(rustflow_server):
    from threading import Event, Timer
    from rustflow import get_flow_context
    from rustflow_test_support import http_json

    observed = []

    @flow(name="served", api_url=rustflow_server, workspace="local")
    def sample():
        observed.append(get_flow_context().workspace)

    sample()
    settings = dict(work_pool="override-pool", entrypoint="flows.py:sample")
    dep = sample.deploy("served-deployment", deploy_workspace="runtime", **settings)
    _, run = http_json("POST", f"{rustflow_server}/api/v1/deployments/{dep['id']}/run", {})
    stop = Event()
    timeout = Timer(6, stop.set)
    timeout.start()
    try:
        assert sample.serve(
            "served-deployment", serve_workspace="runtime", max_runs=1, poll_interval=0.05,
            stop_event=stop, **settings,
        ) == 1
    finally:
        timeout.cancel()
    _, detail = http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{run['flow_run']['id']}")
    assert detail["flow_run"]["state_type"] == "completed"
    assert observed == ["local", "runtime"]


def test_serve_claims_only_its_own_deployment_in_a_shared_pool(rustflow_server):
    from threading import Event, Timer
    from rustflow_test_support import http_json

    observed = []

    @flow(name="shared", api_url=rustflow_server)
    def sample(value: int):
        observed.append(value)

    settings = dict(work_pool="shared-pool", entrypoint="flows.py:sample")
    run_ids = []
    for index, name in enumerate(("other", "target")):
        dep = sample.deploy(name, **settings)
        _, run = http_json(
            "POST", f"{rustflow_server}/api/v1/deployments/{dep['id']}/run",
            {"parameters": {"value": index}},
        )
        run_ids.append(run["flow_run"]["id"])

    stop = Event()
    timeout = Timer(6, stop.set)
    timeout.start()
    try:
        assert sample.serve(
            "target", max_runs=1, poll_interval=0.05, stop_event=stop, **settings,
        ) == 1
    finally:
        timeout.cancel()

    states = []
    for run_id in run_ids:
        _, detail = http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{run_id}")
        states.append(detail["flow_run"]["state_type"])
    assert states == ["scheduled", "completed"]
    assert observed == [1]


@pytest.mark.parametrize("fault", ["invalid_json", "not_an_object", "coercion"])
def test_serve_reports_bad_parameters_without_running_defaults(rustflow_server, monkeypatch, fault):
    import json
    from threading import Event, Timer
    from rustflow import decorators
    from rustflow_test_support import http_json

    observed = []

    @flow(name="bad-params", api_url=rustflow_server)
    def sample(value: int = 10):
        observed.append(value)

    settings = dict(work_pool="input-pool", entrypoint="flows.py:sample")
    dep = sample.deploy("input", **settings)
    _, run = http_json("POST", f"{rustflow_server}/api/v1/deployments/{dep['id']}/run", {})
    connect = decorators._native.NativeWorkerClient.connect_and_register

    class FaultyWorker:
        @staticmethod
        def connect_and_register(**kwargs):
            worker = connect(**kwargs)
            proxy = FaultyWorker()
            proxy.heartbeat_interval_ms = worker.heartbeat_interval_ms
            proxy.heartbeat = worker.heartbeat
            proxy.report_infra_event = worker.report_infra_event

            def poll_work(**request):
                items = [json.loads(raw) for raw in worker.poll_work(**request)]
                for item in items:
                    item["parameters_json"] = "{" if fault == "invalid_json" else "[]"
                return [json.dumps(item) for item in items]

            proxy.poll_work = poll_work
            return proxy

    if fault == "coercion":
        def fail(*args):
            raise ValueError("cannot coerce input")

        monkeypatch.setattr(decorators, "coerce_flow_parameters", fail)
    else:
        monkeypatch.setattr(decorators._native, "NativeWorkerClient", FaultyWorker)

    stop = Event()
    timeout = Timer(6, stop.set)
    timeout.start()
    try:
        assert sample.serve(
            "input", max_runs=1, poll_interval=0.05, stop_event=stop, **settings,
        ) == 1
    finally:
        timeout.cancel()
    _, detail = http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{run['flow_run']['id']}")
    assert detail["flow_run"]["state_type"] == "crashed"
    assert not observed
