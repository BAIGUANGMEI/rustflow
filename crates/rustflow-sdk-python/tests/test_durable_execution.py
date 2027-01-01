"""Durable steps retain completed results and fence ambiguous operations."""

from concurrent.futures import ThreadPoolExecutor
from threading import Event

import pytest

from rustflow import CheckpointConflict, DurableExecution, StepInDoubt, StepMismatch, flow, task


def test_failed_flow_resumes_only_after_reconciliation(rustflow_server):
    calls = []

    @task
    def part(i):
        calls.append(i)
        if i == 2 and calls.count(2) == 1:
            raise RuntimeError("lost reply")
        return None if i == 1 else i

    @flow(api_url=rustflow_server)
    def attempt():
        execution = DurableExecution("batch", version="1")
        return [execution.run(f"part-{i}", part, i) for i in range(1, 4)]

    with pytest.raises(RuntimeError, match="lost reply"):
        attempt()
    with pytest.raises(StepInDoubt) as exc:
        attempt()
    assert calls == [1, 2]
    state = DurableExecution("batch", version="1", api_url=rustflow_server)
    with pytest.raises(StepMismatch):
        state.allow_retry("part-2", expected_revision=99)
    state.allow_retry("part-2", expected_revision=exc.value.revision)
    assert attempt() == [None, 2, 3]
    assert calls == [1, 2, 2, 3]


def test_version_input_and_raw_record_guards(rustflow_server):
    state = DurableExecution("job", version="one", api_url=rustflow_server)
    fn = lambda obj: obj
    state.run("part", fn, {"b": 2, "a": 1})
    assert state.run("part", fn, {"a": 1, "b": 2}) == {"a": 1, "b": 2}
    with pytest.raises(StepMismatch):
        state.run("part", fn, {"a": 2})
    changed = DurableExecution("job", version="two", api_url=rustflow_server)
    with pytest.raises(StepMismatch):
        changed.run("part", fn, {"b": 2, "a": 1})
    state.checkpoints.save("other", {"state": "completed"})
    with pytest.raises(StepMismatch):
        state.run("other", fn, 42)


def test_pending_and_late_writer_cannot_overwrite_resolution(rustflow_server):
    execution = DurableExecution("race", version="1", api_url=rustflow_server)
    entered, finish = Event(), Event()

    def slow():
        entered.set()
        assert finish.wait(10)
        return "stale"

    with ThreadPoolExecutor(1) as pool:
        writer = pool.submit(execution.run, "only", slow)
        try:
            assert entered.wait(5)
            with pytest.raises(StepInDoubt) as exc:
                execution.run("only", lambda: pytest.fail("ran twice"))
            execution.resolve("only", "confirmed", expected_revision=exc.value.revision)
        finally:
            finish.set()
        with pytest.raises(CheckpointConflict):
            writer.result(timeout=5)
    assert execution.run("only", slow) == "confirmed"
