import pytest

from rustflow import DAG, LoopLimitExceeded, flow, get_flow_context, task
from rustflow_test_support import http_json


@pytest.mark.parametrize("initial,expected", [(0, 3), (3, 0)])
def test_dynamic_loop_zero_or_many_iterations(rustflow_server, initial, expected):
    @task
    def identity(value):
        return value

    @task
    async def increment(value):
        return value + 1

    @flow(api_url=rustflow_server, max_workers=1)
    def execute():
        dag = DAG(max_in_flight=1)
        start = dag.add("input", identity, initial)
        result = dag.loop("advance", start, increment, while_=lambda x: x < 3, max_iterations=3)
        dag.add("last", identity, result)
        assert dag.run()["last"] == 3
        assert dag.iterations == {"advance": expected}
        return get_flow_context().flow_run_id

    rows = http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{execute()}")[1]["task_runs"]
    assert len(rows) == expected + 2
    for parent, child in zip(rows, rows[1:]):
        assert child["upstream_task_run_ids"] == [parent["id"]]


def test_dynamic_loop_limits_and_errors_stop_admission(rustflow_server):
    calls = []

    @task
    def body(value):
        calls.append(value)
        return value + 1

    @flow(api_url=rustflow_server)
    def execute():
        dag = DAG()
        for invalid in [True, 0, -1, 1.5]:
            with pytest.raises(ValueError):
                dag.loop("bad", 0, body, while_=bool, max_iterations=invalid)
        result = dag.loop("endless", 0, body, while_=lambda _: True, max_iterations=2)
        dag.add("never", body, result)
        with pytest.raises(LoopLimitExceeded, match="endless"):
            dag.run()
        assert dag.iterations == {"endless": 2}
        bad = DAG()
        bad.loop("invalid", 0, body, while_=lambda _: "yes", max_iterations=2)
        with pytest.raises(TypeError, match="boolean"):
            bad.run()

    execute()
    assert calls == [0, 1]
