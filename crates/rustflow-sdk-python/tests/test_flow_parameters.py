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
