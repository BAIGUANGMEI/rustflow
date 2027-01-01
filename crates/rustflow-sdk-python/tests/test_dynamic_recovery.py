import threading
from uuid import uuid4

import pytest

from rustflow import (
    DAG, DurableExecution, StepInDoubt, StepMismatch, flow, get_flow_context, task,
)
from rustflow_test_support import http_json


def test_dynamic_replay_across_stages_and_expansion(rustflow_server):
    key = uuid4().hex
    calls = []

    @task
    def inc(value):
        calls.append(value)
        return value + 1

    @task
    def total(items):
        return sum(items)

    @task
    def unused(value):
        raise AssertionError("unselected branch")

    @flow
    def child(value):
        return value * 2

    def test_condition(n):
        calls.append("predicate")
        return n < 3

    @flow(api_url=rustflow_server)
    def example():
        dag = DAG(durable=DurableExecution(key, version="v1"))
        start = dag.branch("route", True, inc, unused, 0)
        last = dag.loop("loop", start, inc, while_=test_condition, max_iterations=2)
        assert dag.run()["loop"] == 3
        mapped = dag.map("items", inc, [last, 4, 5])
        reduced = dag.reduce("total", total, mapped, fan_in=2)
        dag.subflow("nested", child, reduced)
        assert dag.run()["nested"] == 30
        assert dag.decisions == {"route": "true"}
        assert dag.iterations == {"loop": 2}
        return get_flow_context().flow_run_id, dag.reused_steps

    assert not example()[1]
    assert len(calls) == 9
    attempt, replayed = example()
    assert len(calls) == 9
    assert len(replayed) == 10
    assert DAG.step_key("loop", iteration=1) in replayed
    assert DAG.step_key("items", slot=2) in replayed
    assert DAG.step_key("total", level=1) in replayed
    assert http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{attempt}")[1]["task_runs"] == []


def test_dynamic_rejects_changed_plan_before_any_submission(rustflow_server):
    key = uuid4().hex
    calls = []

    @task
    def record(x):
        calls.append(x)
        return x

    @flow(api_url=rustflow_server)
    def example(version="one", value=1, order=True, selected=True, key_name="second"):
        dag = DAG(durable=DurableExecution(key, version=version))
        a = dag.add("a", record, value)
        dag.branch(key_name, selected, record, record, 2, after=[a] if order else [])
        dag.run()

    example()
    for change in (dict(version="two"), dict(value=0), dict(order=False),
                   dict(selected=False), dict(key_name="b")):
        with pytest.raises(StepMismatch):
            example(**change)
    assert calls == [1, 2]


def test_dynamic_failure_drains_siblings_and_requires_reconciliation(rustflow_server):
    key = uuid4().hex
    state = DurableExecution(key, version="v1", api_url=rustflow_server)
    started = threading.Barrier(2, timeout=5)
    calls = []

    @task
    def operation(index):
        calls.append(index)
        started.wait()
        if index == 0:
            raise RuntimeError("ambiguous")
        return index

    @task
    def collect(values):
        return sum(values)

    @flow(api_url=rustflow_server)
    def example():
        dag = DAG(max_in_flight=2, durable=state)
        mapped = dag.map("group", operation, [0, 1])
        dag.add("collect", collect, mapped)
        return dag.run()["collect"], get_flow_context().flow_run_id

    with pytest.raises(RuntimeError, match="ambiguous"):
        example()
    with pytest.raises(StepInDoubt) as error:
        example()
    assert error.value.step == DAG.step_key("group", slot=0)
    assert state.checkpoints.load(DAG.step_key("group", slot=1)).value["result"] == 1
    state.resolve(error.value.step, 4, expected_revision=error.value.revision)
    result, run = example()
    assert result == 5
    assert sorted(calls) == [0, 1]
    tasks = http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{run}")[1]["task_runs"]
    assert len(tasks) == 1
    assert not tasks[0].get("upstream_task_run_ids")


def test_dynamic_failed_iteration_can_be_rearmed_individually(rustflow_server):
    state = DurableExecution(uuid4().hex, version="1", api_url=rustflow_server)
    calls = []

    @task
    def increment(i):
        calls.append(i)
        if i == 1 and calls.count(1) == 1:
            raise RuntimeError("stopped")
        return i + 1

    @flow(api_url=rustflow_server)
    def example():
        dag = DAG(durable=state)
        dag.loop("advance", 0, increment, while_=lambda i: i < 3, max_iterations=3)
        return dag.run()["advance"]

    with pytest.raises(RuntimeError, match="stopped"):
        example()
    step = DAG.step_key("advance", iteration=1)
    pending = state.checkpoints.load(step)
    state.allow_retry(step, expected_revision=pending.revision)
    assert example() == 3
    assert calls == [0, 1, 1, 2]

def test_dynamic_concurrent_driver_cannot_enter_a_claimed_node(rustflow_server):
    from concurrent.futures import ThreadPoolExecutor

    started, release = threading.Event(), threading.Event()
    calls = []
    key = uuid4().hex

    @task
    def exclusive():
        calls.append(1)
        started.set()
        assert release.wait(timeout=10)
        return 42

    @flow(api_url=rustflow_server)
    def attempt():
        graph = DAG(durable=DurableExecution(key, version="1"))
        graph.add("work", exclusive)
        return graph.run()["work"]

    with ThreadPoolExecutor(max_workers=1) as pool:
        first = pool.submit(attempt)
        try:
            assert started.wait(timeout=5)
            with pytest.raises(StepInDoubt):
                attempt()
        finally:
            release.set()
        assert first.result(timeout=5) == 42
    assert attempt() == 42
    assert calls == [1]


def test_dynamic_step_keys_are_bounded_and_unambiguous():
    assert len(DAG.step_key("长" * 1000, slot=10**12)) <= 160
    assert DAG.step_key("a.1") != DAG.step_key("a", slot=1)
    assert DAG.step_key("a", level=1) != DAG.step_key("a", iteration=1)
    with pytest.raises(ValueError):
        DAG.step_key("a", level=-1)
    with pytest.raises(TypeError):
        DAG(durable=True)
