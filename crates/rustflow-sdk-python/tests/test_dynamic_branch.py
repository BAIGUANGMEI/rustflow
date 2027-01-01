import pytest

from rustflow import DAG, flow, get_flow_context, task
from rustflow_test_support import http_json


@pytest.mark.parametrize("choose", [False, True])
def test_dynamic_branch_is_lazy_and_join_tracks_only_the_selected_path(rustflow_server, choose):
    calls = []

    @task
    def decide():
        return choose

    @task
    def yes(x):
        calls.append("yes")
        return x + 1

    @task
    def no(x):
        calls.append("no")
        return x - 1

    @task
    def end(value):
        return value * 2

    @flow(api_url=rustflow_server)
    def test_flow():
        graph = DAG()
        condition = graph.add("condition", decide)
        chosen = graph.branch("choice", condition, yes, no, 5)
        graph.add("end", end, chosen)
        result = graph.run()
        assert graph.decisions == {"choice": str(choose).lower()}
        return result["end"], get_flow_context().flow_run_id

    result, run = test_flow()
    assert result == (12 if choose else 8)
    assert calls == ["yes" if choose else "no"]
    rows = http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{run}")[1]["task_runs"]
    assert [r["name"] for r in rows] == ["decide", calls[0], "end"]
    assert rows[1]["upstream_task_run_ids"] == [rows[0]["id"]]
    assert rows[2]["upstream_task_run_ids"] == [rows[1]["id"]]


def test_dynamic_switch_and_strict_conditions(rustflow_server):
    @task
    def identify(x):
        return x

    @task
    def fallback(x):
        return -x

    @flow(api_url=rustflow_server)
    def choose():
        graph = DAG()
        key = graph.add("selector", identify, "a")
        graph.switch("chosen", key, {"a": identify}, 1, default=fallback)
        graph.switch("other", "missing", {"b": identify}, 2, default=fallback)
        assert graph.run() == {"selector": "a", "chosen": 1, "other": -2}
        assert graph.decisions == {"chosen": "a", "other": "missing"}
        for value in [1, None, "false"]:
            bad = DAG()
            bad.branch("test", value, identify, fallback, 1)
            with pytest.raises(TypeError, match="boolean"):
                bad.run()
        bad = DAG()
        bad.switch("unknown", "a", {"b": identify}, 2)
        with pytest.raises(ValueError, match="no matching"):
            bad.run()

    choose()
