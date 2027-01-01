import asyncio
import threading

import pytest

from rustflow import DurableExecution, StepInDoubt, flow, task


def test_parallel_async_reentry_and_cancellation(rustflow_server):
    calls = []

    @task
    async def increment(value):
        calls.append(value)
        return value + 1

    @flow(api_url=rustflow_server)
    async def attempt():
        steps = DurableExecution("parallel", version="1")
        return await asyncio.gather(*(steps.run_async(f"x-{n}", increment, n) for n in range(4)))

    assert asyncio.run(attempt()) == asyncio.run(attempt()) == [1, 2, 3, 4]
    assert sorted(calls) == [0, 1, 2, 3]

    async def check():
        running = asyncio.Event()

        async def wait():
            running.set()
            await asyncio.Event().wait()

        steps = DurableExecution("cancel", version="1", api_url=rustflow_server)
        pending = asyncio.create_task(steps.run_async("s", wait))
        await asyncio.wait_for(running.wait(), 5)
        pending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await pending
        with pytest.raises(StepInDoubt):
            await steps.run_async("s", wait)
        with pytest.raises(TypeError):
            await steps.run_async("invalid", lambda: 1)
        assert steps.checkpoints.load("invalid") is None

    asyncio.run(check())


def test_cancel_during_commit_settles_before_return(rustflow_server, monkeypatch):
    steps = DurableExecution("race", version="1", api_url=rustflow_server)
    commit = steps._commit
    entered, release = threading.Event(), threading.Event()
    calls = []

    def blocked(*args):
        entered.set()
        assert release.wait(10)
        return commit(*args)

    monkeypatch.setattr(steps, "_commit", blocked)

    async def operation():
        calls.append(1)
        return {"ok": True}

    async def check():
        future = asyncio.create_task(steps.run_async("item", operation))
        try:
            assert await asyncio.to_thread(entered.wait, 5)
            future.cancel()
            await asyncio.sleep(0)
            future.cancel()
            await asyncio.sleep(0)
            assert not future.done()
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError):
            await future
        assert steps.checkpoints.load("item").value["state"] == "completed"
        assert await steps.run_async("item", operation) == {"ok": True}
        assert calls == [1]

    asyncio.run(check())
