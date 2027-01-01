import asyncio
import os
from uuid import uuid4

import pytest

from rustflow import DurableExecution, WaitConflict, Waits, flow
from rustflow_test_support import recovery_server


@pytest.mark.parametrize("postgres", [False, pytest.param(True, marks=pytest.mark.skipif(
    not os.environ.get("RUSTFLOW_TEST_RECOVERY_POSTGRES_URL"),
    reason="needs an isolated PostgreSQL database",
))], ids=["sqlite", "postgres"])
def test_timer_preserves_its_deadline_on_server_restart(tmp_path, postgres):
    execution = uuid4().hex
    with recovery_server(tmp_path, postgres) as url:
        timer = Waits(execution, version="1", api_url=url).timer("delay", 120)
        assert timer.status == "waiting"
        assert timer.deadline_ms == timer.created_ms + 120000
    with recovery_server(tmp_path, postgres) as url:
        waits = Waits(execution, version="1", api_url=url)
        assert waits.timer("delay", 120).deadline_ms == timer.deadline_ms
        with pytest.raises(WaitConflict):
            waits.timer("delay", 121)
        with pytest.raises(WaitConflict):
            Waits(execution, version="2", api_url=url).get("delay")


def test_waits_sync_and_async_in_flow(rustflow_server):
    @flow(api_url=rustflow_server)
    def sample():
        waits = DurableExecution("clock", version="1").waits
        waits.sleep("short", .03)
        assert waits.get("short").status == "elapsed"
        waits.sleep("zero", 0)
        assert waits.get("zero").remaining_ms == 0
        return waits.get("short").deadline_ms

    @flow(api_url=rustflow_server)
    async def other():
        waits = Waits("clock", version="1")
        await waits.sleep_async("short", .03)
        await waits.sleep_async("new", .03)
        return (await asyncio.to_thread(waits.get, "short")).deadline_ms

    assert sample() == asyncio.run(other())


@pytest.mark.parametrize("bad", [True, -1, 315_360_001, float("inf"), float("nan")])
def test_timer_bounds(bad):
    with pytest.raises(ValueError):
        Waits("clock", version="1").timer("bad", bad)
