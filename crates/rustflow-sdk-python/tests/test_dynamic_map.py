import threading
import time

import pytest

from rustflow import DAG, flow, get_flow_context, task
from rustflow_test_support import http_json


def test_dynamic_map_and_tree_reduce_order_and_width(rustflow_server):
    lock = threading.Lock()
    active = peak = 0
    pair = threading.Barrier(2, timeout=5)

    @task
    def source():
        return list(range(7))

    @task
    def render(x):
        nonlocal active, peak
        with lock:
            active += 1
            peak = max(peak, active)
        if x < 2:
            pair.wait()
        if x == 0:
            time.sleep(.03)
        with lock:
            active -= 1
        return str(x)

    @task
    def combine(group):
        return "".join(group)

    @flow(api_url=rustflow_server, max_workers=5)
    def execute():
        dag = DAG(max_in_flight=2)
        data = dag.add("input", source)
        rendered = dag.map("rendered", render, data)
        dag.reduce("total", combine, rendered, fan_in=3)
        result = dag.run()
        assert result["total"] == "0123456"
        assert result["rendered"] == list("0123456")
        return get_flow_context().flow_run_id

    rows = http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{execute()}")[1]["task_runs"]
    assert peak == 2
    combined = [row for row in rows if row["name"] == "combine"]
    assert sorted(len(row["upstream_task_run_ids"]) for row in combined) == [1, 3, 3, 3]
    assert len(rows) == 12


def test_dynamic_empty_map_and_expansion_limits(rustflow_server):
    @task
    def add(items):
        return sum(items)

    @task
    def fail(_):
        pytest.fail("unexpected expansion")

    @flow(api_url=rustflow_server)
    def execute():
        dag = DAG()
        empty = dag.map("empty", fail, [])
        dag.reduce("total", add, empty)
        assert dag.run() == {"empty": [], "total": 0}
        with pytest.raises(ValueError, match="fan_in"):
            dag.reduce("bad", add, [1], fan_in=1)
        invalid = DAG()
        invalid.map("large", fail, [1, 2], max_items=1)
        with pytest.raises(ValueError, match="max_items"):
            invalid.run()

    execute()
