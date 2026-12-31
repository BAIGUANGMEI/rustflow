"""Regression tests for submitted work and cancellation around flow shutdown."""

from __future__ import annotations

import asyncio
import threading
import time

import pytest

from rustflow import flow, task
from rustflow_test_support import http_json as _http_json


@pytest.mark.parametrize("asynchronous", [False, True])
def test_flow_exit_drains_unawaited_dependency_chain(rustflow_server: str, asynchronous: bool) -> None:
    """Shutdown must leave the pool open for callbacks waiting on dependencies."""
    from rustflow import get_flow_context

    trace = []
    ready = threading.Event()

    @task(name="first")
    def first() -> int:
        assert ready.wait(timeout=3)
        time.sleep(0.05)
        trace.append("first")
        return 20

    @task(name="add-one")
    def add_one(value: int) -> int:
        trace.append("add")
        return value + 1

    @task(name="publish")
    def publish(value: int) -> int:
        trace.append("publish")
        return value * 2

    def submit_chain():
        source = first.submit()
        mid = add_one.submit(source)
        last = publish.submit(mid, wait_for=[source, mid])
        ready.set()
        return get_flow_context().flow_run_id, last

    if asynchronous:
        @flow(name="async-drain", namespace="audit", api_url=rustflow_server, max_workers=1)
        async def async_flow():
            return submit_chain()

        run_id, final = asyncio.run(async_flow())
    else:
        @flow(name="sync-drain", namespace="audit", api_url=rustflow_server, max_workers=1)
        def sync_flow():
            return submit_chain()

        run_id, final = sync_flow()

    assert final.done()
    assert final.result(timeout=1) == 42
    assert trace == ["first", "add", "publish"]
    _, detail = _http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{run_id}")
    assert detail["flow_run"]["state_type"] == "completed"
    assert len(detail["task_runs"]) == 3
    assert {row["state_type"] for row in detail["task_runs"]} == {"completed"}


@pytest.mark.parametrize("cancel", [False, True])
def test_deep_dependency_failure_resolves_every_future(cancel: bool) -> None:
    from concurrent.futures import CancelledError, Future, ThreadPoolExecutor

    from rustflow import FlowRunContext, TaskFuture
    from rustflow.context import _current_flow

    @task(name="skipped")
    def skipped(value):
        raise AssertionError("a downstream task must not run after its dependency fails")

    root = Future()
    with ThreadPoolExecutor(max_workers=1) as executor:
        context = FlowRunContext(session=None, flow_run_id="test", executor=executor)
        token = _current_flow.set(context)
        try:
            last = TaskFuture(root, "root")
            for _ in range(500):
                last = skipped.submit(last)
            if cancel:
                root.cancel()
            else:
                root.set_exception(ValueError("upstream failure"))
            with pytest.raises(CancelledError if cancel else ValueError):
                last.result(timeout=3)
        finally:
            _current_flow.reset(token)
    assert context._pending_submissions == 0


@pytest.mark.parametrize("phase", ["startup", "drain"])
def test_repeated_cancellation_does_not_leave_async_flow_running(
    rustflow_server: str, monkeypatch: pytest.MonkeyPatch, phase: str
) -> None:
    from rustflow import _native, get_flow_context

    blocked = threading.Event()
    resume = threading.Event()
    run_ids = []

    def pause() -> None:
        blocked.set()
        assert resume.wait(timeout=5)

    if phase == "startup":
        original = _native.NativeFlowSession

        class DelayedSession:
            @staticmethod
            def start(**kwargs):
                session = original.start(**kwargs)
                run_ids.append(session.flow_run_id)
                pause()
                return session

        monkeypatch.setattr(_native, "NativeFlowSession", DelayedSession)

    @task(name="hold-open")
    def hold_open() -> None:
        pause()

    @flow(name="cancel-during-" + phase, namespace="audit", api_url=rustflow_server)
    async def interrupted_flow() -> None:
        assert phase == "drain", "startup was cancelled before entering the body"
        run_ids.append(get_flow_context().flow_run_id)
        hold_open.submit()

    async def interrupt() -> None:
        active = asyncio.create_task(interrupted_flow())
        try:
            assert await asyncio.to_thread(blocked.wait, 5)
            active.cancel()
            await asyncio.sleep(0)
            active.cancel()
        finally:
            resume.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(active, timeout=5)

    asyncio.run(interrupt())
    assert len(run_ids) == 1
    _, detail = _http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{run_ids[0]}")
    assert detail["flow_run"]["state_type"] == "cancelled"
    if phase == "drain":
        assert [row["state_type"] for row in detail["task_runs"]] == ["completed"]


@pytest.mark.parametrize("asynchronous", [False, True])
def test_cached_string_is_not_a_concurrency_delay(rustflow_server: str, tmp_path, asynchronous: bool) -> None:
    from rustflow import LocalResultStore

    calls = []

    def produce():
        calls.append(1)
        return "DELAY"

    async def produce_async():
        return produce()

    cached = task(name="status", cache_key="cached-status")(produce_async if asynchronous else produce)
    options = dict(name="read-cache", api_url=rustflow_server, result_store=LocalResultStore(tmp_path / "results"))
    if asynchronous:
        @flow(**options)
        async def async_flow():
            return await cached(), await cached()

        result = asyncio.run(async_flow())
    else:
        @flow(**options)
        def sync_flow():
            return cached(), cached()

        result = sync_flow()
    assert result == ("DELAY", "DELAY")
    assert calls == [1]
