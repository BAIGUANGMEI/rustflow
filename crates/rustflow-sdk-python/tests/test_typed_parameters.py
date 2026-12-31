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
