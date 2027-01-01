import pytest

from rustflow import DAG, flow, get_flow_context, get_run_logger, get_task_context, task
from rustflow_test_support import http_json


def details(server, run_id):
    return http_json("GET", f"{server}/api/v1/flow-runs/{run_id}")[1]


def test_dynamic_subflow_lineage_and_nested_dag(rustflow_server):
    ids = []

    @task
    def inc(number):
        return number + 1

    @flow(max_workers=1)
    def leaf(number):
        assert get_task_context() is None
        ids.append(get_flow_context().flow_run_id)
        return inc(number)

    @flow(max_workers=1)
    async def child(number):
        assert get_task_context() is None
        ids.append(get_flow_context().flow_run_id)
        get_run_logger().info("inside child")
        graph = DAG()
        graph.subflow("leaf", leaf, number)
        return graph.run()["leaf"]

    @flow(api_url=rustflow_server, max_workers=1)
    def root():
        ids.append(get_flow_context().flow_run_id)
        graph = DAG()
        start = graph.add("start", inc, 0)
        result = graph.subflow("child", child, number=start)
        graph.add("finish", inc, result)
        return graph.run()["finish"]

    assert root() == 3
    root_run, child_run, leaf_run = [details(rustflow_server, run) for run in ids]
    first, bridge, last = root_run["task_runs"]
    assert bridge["upstream_task_run_ids"] == [first["id"]]
    assert last["upstream_task_run_ids"] == [bridge["id"]]
    for run, parent in [(child_run, bridge), (leaf_run, child_run["task_runs"][0])]:
        assert run["flow_run"]["parent_task_run_id"] == parent["id"]
        assert run["flow_run"]["root_flow_run_id"] == ids[0]
        assert run["flow_run"]["parameters"] == {"number": 1}


def test_dynamic_subflow_failure_blocks_downstream_and_restores_context(rustflow_server):
    called = []

    @flow
    def broken():
        assert get_task_context() is None
        raise ValueError("child failed")

    @task
    def verify():
        before = get_task_context()
        with pytest.raises(ValueError, match="child failed"):
            broken()
        assert get_task_context() is before

    @task
    def never():
        called.append(1)

    @flow(api_url=rustflow_server)
    def root():
        verify()
        graph = DAG()
        with pytest.raises(TypeError, match="@flow"):
            graph.subflow("invalid", never)
        child = graph.subflow("broken", broken)
        graph.add("next", never, after=[child])
        graph.run()

    with pytest.raises(ValueError, match="child failed"):
        root()
    assert not called
