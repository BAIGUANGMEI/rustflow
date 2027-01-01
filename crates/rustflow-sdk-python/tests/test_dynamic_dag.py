import threading

import pytest

from rustflow import DAG, RustflowError, flow, get_flow_context, task
from rustflow_test_support import http_json


def details(url, run_id):
    return http_json("GET", f"{url}/api/v1/flow-runs/{run_id}")[1]["task_runs"]


def test_dynamic_stages_forward_refs_and_edges(rustflow_server):
    @task
    def seed():
        return 4

    @task
    async def total(data):
        return sum(data["values"])

    @flow(api_url=rustflow_server, max_workers=1)
    def example():
        graph = DAG(max_in_flight=1)
        ref = graph.ref("source")
        result = graph.add("sum", total, {"values": [ref, ref]}, after=[ref])
        graph.add("source", seed)
        assert graph.run() == {"source": 4, "sum": 8}
        graph.add("more", total, {"values": [result, 1]})
        assert graph.run()["more"] == 9
        return get_flow_context().flow_run_id

    tasks = details(rustflow_server, example())
    assert len(tasks) == 3
    for prev, current in zip(tasks, tasks[1:]):
        assert current["upstream_task_run_ids"] == [prev["id"]]


def test_dynamic_dag_rejects_invalid_before_execution(rustflow_server):
    called = []

    @task
    def mark():
        called.append(1)

    @flow(api_url=rustflow_server)
    def invalid():
        graph = DAG()
        graph.add("valid", mark)
        with pytest.raises(ValueError, match="duplicate"):
            graph.add("valid", mark)
        with pytest.raises(ValueError, match="this DAG"):
            graph.add("alien", mark, after=[DAG().ref("other")])
        graph.add("left", mark, after=[graph.ref("right")])
        with pytest.raises(ValueError, match="unknown"):
            graph.run()
        graph.add("right", mark, after=[graph.ref("left")])
        with pytest.raises(ValueError, match="cycle"):
            graph.run()

    invalid()
    assert not called


def test_dynamic_siblings_overlap_and_failure_blocks_descendants(rustflow_server):
    barrier = threading.Barrier(2, timeout=5)
    calls = []

    @task
    def part(n):
        calls.append(n)
        barrier.wait()
        if n == 1:
            raise RuntimeError("part failed")

    @flow(api_url=rustflow_server, max_workers=2)
    def example():
        graph = DAG(max_in_flight=2)
        a = graph.add("a", part, 1)
        graph.add("b", part, 2)
        graph.add("never", part, 3, after=[a])
        with pytest.raises(RuntimeError, match="part failed"):
            graph.run()
        with pytest.raises(RustflowError):
            graph.run()

    example()
    assert sorted(calls) == [1, 2]
