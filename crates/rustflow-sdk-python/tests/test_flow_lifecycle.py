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


def _wait_for_task(api_url: str, state: str) -> str:
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        _, runs = _http_json("GET", f"{api_url}/api/v1/flow-runs?limit=1")
        if runs["flow_runs"]:
            run_id = runs["flow_runs"][0]["id"]
            _, detail = _http_json("GET", f"{api_url}/api/v1/flow-runs/{run_id}")
            if any(t["state_type"] == state for t in detail["task_runs"]):
                return run_id
        time.sleep(0.02)
    raise AssertionError(f"no task reached {state}")


@pytest.mark.parametrize("phase", ["retry", "capacity"])
def test_local_cancel_settles_async_task_during_wait(rustflow_server: str, phase: str) -> None:
    if phase == "capacity":
        _http_json("POST", f"{rustflow_server}/api/v1/concurrency-limits",
                   {"tag": "busy", "max_slots": 1, "active": True})

    @task(name="waiting", retries=1, retry_delay_seconds=30,
          concurrency_tag="busy" if phase == "capacity" else None,
          concurrency_slots=2, concurrency_retry_after_seconds=30)
    async def waiting():
        raise RuntimeError("retry me")

    @flow(name="cancel-wait", api_url=rustflow_server)
    async def sample():
        return await waiting()

    async def cancel() -> str:
        running = asyncio.create_task(sample())
        state = "awaiting_retry" if phase == "retry" else "pending"
        run_id = await asyncio.to_thread(_wait_for_task, rustflow_server, state)
        await asyncio.sleep(0.05)
        running.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(running, timeout=3)
        return run_id

    run_id = asyncio.run(cancel())
    _, detail = _http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{run_id}")
    assert detail["flow_run"]["state_type"] == "cancelled"
    assert [t["state_type"] for t in detail["task_runs"]] == ["cancelled"]


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("fail", [False, True])
def test_logging_remains_attached_until_submitted_work_drains(
    rustflow_server: str, monkeypatch: pytest.MonkeyPatch, asynchronous: bool, fail: bool
) -> None:
    import logging
    from rustflow import FlowRunContext, get_flow_context

    draining = threading.Event()
    original = FlowRunContext._shutdown_executor
    ids = []

    def drain(ctx):
        draining.set()
        original(ctx)

    monkeypatch.setattr(FlowRunContext, "_shutdown_executor", drain)

    @task
    def late():
        assert draining.wait(timeout=4)
        logging.getLogger("batch").warning("last task during drain")

    def start():
        ids.append(get_flow_context().flow_run_id)
        late.submit()
        if fail:
            raise ValueError("expected flow error")

    async def start_async():
        start()

    execute = flow(api_url=rustflow_server)(start_async if asynchronous else start)

    def invoke():
        if asynchronous:
            asyncio.run(execute())
        else:
            execute()

    if fail:
        with pytest.raises(ValueError, match="expected flow error"):
            invoke()
    else:
        invoke()

    _, response = _http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{ids[0]}/logs")
    entries = [item for item in response["logs"] if item["message"] == "last task during drain"]
    assert len(entries) == 1
    assert entries[0]["task_run_id"]


@pytest.mark.parametrize("phase", ["create", "acquire", "release", "retry"])
def test_async_cancel_during_native_transition(
    rustflow_server: str, monkeypatch: pytest.MonkeyPatch, phase: str
) -> None:
    from rustflow import _native

    _http_json("POST", f"{rustflow_server}/api/v1/concurrency-limits",
               {"tag": "exclusive", "max_slots": 1, "active": True})
    blocked = threading.Event()
    resume = threading.Event()
    original = _native.NativeFlowSession

    def pause():
        blocked.set()
        assert resume.wait(timeout=5)

    class SessionProxy:
        @classmethod
        def start(cls, **kwargs):
            proxy = cls()
            proxy.inner = original.start(**kwargs)
            return proxy

        def __getattr__(self, key):
            return getattr(self.inner, key)

        def create_task_run(self, **kwargs):
            created = self.inner.create_task_run(**kwargs)
            if phase == "create":
                pause()
            return created

        def start_lease_guard(self, *args):
            guard = self.inner.start_lease_guard(*args)
            if phase == "acquire":
                pause()

            class Guard:
                def release(self):
                    if phase == "release":
                        pause()
                    return guard.release()

            return Guard()

        def propose_task_state(self, *args, **kwargs):
            result = self.inner.propose_task_state(*args, **kwargs)
            if phase == "retry" and kwargs.get("state_type") == "failed":
                pause()
            return result

    monkeypatch.setattr(_native, "NativeFlowSession", SessionProxy)

    @task(name="exclusive", concurrency_tag="exclusive", retries=1, retry_delay_seconds=30)
    async def exclusive():
        if phase == "retry":
            raise RuntimeError("temporary error")
        return "done"

    @flow(name="interrupt-native", api_url=rustflow_server)
    async def sample():
        return await exclusive()

    async def cancel():
        running = asyncio.create_task(sample())
        try:
            assert await asyncio.to_thread(blocked.wait, 5)
            running.cancel()
            await asyncio.sleep(0)
            running.cancel()
        finally:
            resume.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(running, timeout=3)

    asyncio.run(cancel())
    _, runs = _http_json("GET", f"{rustflow_server}/api/v1/flow-runs?limit=1")
    run = runs["flow_runs"][0]
    assert run["state_type"] == "cancelled"
    _, detail = _http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{run['id']}")
    assert [t["state_type"] for t in detail["task_runs"]] == ["cancelled"]
    _, limits = _http_json("GET", f"{rustflow_server}/api/v1/concurrency-limits")
    assert limits["limits"][0]["active_slots"] == 0


@pytest.mark.parametrize("asynchronous", [False, True])
def test_remote_cancel_interrupts_retry_backoff(rustflow_server: str, asynchronous: bool) -> None:
    from concurrent.futures import ThreadPoolExecutor
    from rustflow import FlowCancelledError

    calls = []

    def fail():
        calls.append(1)
        raise ValueError("retry me")

    async def fail_async():
        fail()

    failing = task(name="remote-wait", retries=1, retry_delay_seconds=4)(
        fail_async if asynchronous else fail
    )
    run = flow(name="remote-cancel", api_url=rustflow_server)(failing)
    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(lambda: asyncio.run(run()) if asynchronous else run())
        run_id = _wait_for_task(rustflow_server, "awaiting_retry")
        time.sleep(0.05)
        _http_json("POST", f"{rustflow_server}/api/v1/flow-runs/{run_id}/cancel", {"reason": "stop"})
        with pytest.raises(FlowCancelledError):
            future.result(timeout=2)

    assert calls == [1]
    _, detail = _http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{run_id}")
    assert detail["flow_run"]["state_type"] == "cancelled"
    assert [t["state_type"] for t in detail["task_runs"]] == ["cancelled"]
