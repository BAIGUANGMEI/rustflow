"""Typed parameter values must match the deployment schema on the wire."""

import enum

import pytest

from rustflow import flow, get_flow_context
from rustflow_test_support import http_json


class Priority(enum.Enum):
    STANDARD = "standard"
    URGENT = "urgent"


def test_enum_values_agree_in_schema_deployment_and_history(rustflow_server):
    @flow(api_url=rustflow_server)
    def sample(priority: Priority = Priority.STANDARD):
        return get_flow_context().flow_run_id

    run_id = sample(Priority.URGENT)
    _, result = http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{run_id}")
    assert result["flow_run"]["parameters"] == {"priority": "urgent"}
    assert sample.parameter_schema["properties"]["priority"]["default"] == "standard"
    dep = sample.deploy(
        "enum", work_pool="typed", entrypoint="job.py:sample",
        parameters={"priority": Priority.URGENT}, interval=600,
    )
    assert dep["parameters"] == {"priority": "urgent"}


def test_model_uses_its_json_aliases_in_deployment_and_history(rustflow_server):
    pydantic = pytest.importorskip("pydantic", minversion="2")

    class Request(pydantic.BaseModel):
        name: str = pydantic.Field(alias="displayName")
        priority: Priority

    @flow(api_url=rustflow_server)
    def sample(requests: list[Request]):
        return get_flow_context().flow_run_id

    items = [Request(displayName="example", priority=Priority.URGENT)]
    expected = {"requests": [{"displayName": "example", "priority": "urgent"}]}
    run_id = sample(requests=items)
    _, result = http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{run_id}")
    assert result["flow_run"]["parameters"] == expected
    dep = sample.deploy(
        "models", work_pool="typed", entrypoint="job.py:sample",
        parameters={"requests": items}, interval=600,
    )
    assert dep["parameters"] == expected


def test_recursive_model_validates_children_instead_of_overwriting_its_definition(rustflow_server):
    from urllib.error import HTTPError

    pydantic = pytest.importorskip("pydantic", minversion="2")

    class Node(pydantic.BaseModel):
        value: int
        children: list["Node"] = []

    @flow(api_url=rustflow_server)
    def sample(tree: Node):
        pass

    dep = sample.deploy("trees", work_pool="typed", entrypoint="job.py:sample")
    url = f"{rustflow_server}/api/v1/deployments/{dep['id']}/run"
    status, _ = http_json("POST", url, {"parameters": {"tree": {"value": 1, "children": [{"value": 2}]}}})
    assert status == 201
    with pytest.raises(HTTPError) as error:
        http_json("POST", url, {"parameters": {"tree": {"value": 1, "children": [{"value": "bad"}]}}})
    assert error.value.code == 400


def test_distinct_models_with_identical_names_keep_separate_references(rustflow_server):
    from urllib.error import HTTPError

    pydantic = pytest.importorskip("pydantic", minversion="2")
    source = pydantic.create_model("Item", serial=(int, ...))
    target = pydantic.create_model("Item", code=(str, ...))

    @flow(api_url=rustflow_server)
    def sample(left: source, right: target, again: source):
        pass

    schema = sample.parameter_schema
    assert schema["properties"]["left"] == schema["properties"]["again"]
    assert schema["properties"]["left"] != schema["properties"]["right"]
    dep = sample.deploy("pair", work_pool="typed", entrypoint="job.py:sample")
    url = f"{rustflow_server}/api/v1/deployments/{dep['id']}/run"
    params = {"left": {"serial": 3}, "right": {"code": "A"}, "again": {"serial": 6}}
    assert http_json("POST", url, {"parameters": params})[0] == 201
    params["left"] = {"code": "B"}
    with pytest.raises(HTTPError) as error:
        http_json("POST", url, {"parameters": params})
    assert error.value.code == 400


def test_custom_schema_without_template_preserves_its_local_refs(rustflow_server):
    from urllib.error import HTTPError

    class LegacyModel:
        @staticmethod
        def model_json_schema():
            return {
                "type": "object",
                "properties": {"count": {"$ref": "#/$defs/Count"}},
                "$defs": {"Count": {"type": "integer"}},
            }

    @flow(api_url=rustflow_server)
    def sample(config: LegacyModel):
        pass

    dep = sample.deploy("legacy", work_pool="typed", entrypoint="job.py:sample")
    url = f"{rustflow_server}/api/v1/deployments/{dep['id']}/run"
    assert http_json("POST", url, {"parameters": {"config": {"count": 12}}})[0] == 201
    with pytest.raises(HTTPError) as error:
        http_json("POST", url, {"parameters": {"config": {"count": "bad"}}})
    assert error.value.code == 400


def test_served_flow_receives_nested_typed_values(rustflow_server):
    from threading import Event, Timer
    from urllib.error import HTTPError

    pydantic = pytest.importorskip("pydantic", minversion="2")

    class Job(pydantic.BaseModel):
        priority: Priority

    seen = []

    @flow(api_url=rustflow_server)
    def sample(jobs: dict[str, list[Job]], choices: list[Priority | None]):
        seen.append((jobs["queue"][0].priority, choices))

    options = dict(work_pool="typed", entrypoint="job.py:sample")
    dep = sample.deploy("nested", **options)
    url = f"{rustflow_server}/api/v1/deployments/{dep['id']}/run"
    params = {"jobs": {"queue": [{"priority": "urgent"}]}, "choices": ["standard", None]}
    _, result = http_json("POST", url, {"parameters": params})
    stop = Event()
    timer = Timer(6, stop.set)
    timer.start()
    try:
        assert sample.serve(
            "nested", max_runs=1, poll_interval=0.05, stop_event=stop, **options
        ) == 1
    finally:
        timer.cancel()
    assert seen == [(Priority.URGENT, [Priority.STANDARD, None])]
    _, run = http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{result['flow_run']['id']}")
    assert run["flow_run"]["state_type"] == "completed"
    params["jobs"]["queue"][0]["priority"] = "invalid"
    with pytest.raises(HTTPError) as error:
        http_json("POST", url, {"parameters": params})
    assert error.value.code == 400


@pytest.mark.parametrize("bad_field", ["level", "config"])
def test_conversion_errors_do_not_reach_user_code_or_expose_values(tmp_path, bad_field):
    from rustflow import RustflowError, execute_entrypoint

    pytest.importorskip("pydantic", minversion="2")
    (tmp_path / "job.py").write_text(
        "from enum import Enum\nfrom pydantic import BaseModel\n"
        "class Level(Enum):\n    HIGH = 'high'\n"
        "class Config(BaseModel):\n    value: int\n"
        "def run(level: Level, config: Config): raise AssertionError('unexpected execution')",
        encoding="utf-8",
    )
    params = {"level": "high", "config": {"value": 5}}
    params[bad_field] = "sensitive" if bad_field == "level" else {"value": "sensitive"}
    with pytest.raises(RustflowError, match=bad_field) as error:
        execute_entrypoint("job.py:run", params, working_dir=str(tmp_path))
    assert "sensitive" not in str(error.value)
