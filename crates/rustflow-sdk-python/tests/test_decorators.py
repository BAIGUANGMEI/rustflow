"""Public decorator syntax and flow parameter schemas."""

from __future__ import annotations

import asyncio

import pytest

from rustflow import flow, task


@pytest.mark.parametrize("asynchronous", [False, True])
def test_bare_decorators_support_submission_and_schema(rustflow_server, monkeypatch, asynchronous):
    monkeypatch.setenv("RUSTFLOW_API_URL", rustflow_server)

    @task
    def double(value: int) -> int:
        return 2 * value

    @task
    async def add_one(value: int) -> int:
        return value + 1

    @flow
    def batch(value: int):
        return add_one.submit(double.submit(value)).result(timeout=5)

    @flow
    async def async_batch(value: int):
        return await add_one(double(value))

    selected = async_batch if asynchronous else batch
    assert selected.parameter_schema["required"] == ["value"]
    assert callable(selected.deploy) and callable(selected.serve)
    assert callable(double.map) and callable(add_one.submit)
    assert (asyncio.run(selected(20)) if asynchronous else selected(20)) == 41


def test_decorators_keep_positional_names():
    @task("custom-name")
    def named():
        return 1

    @flow("named-flow")
    def sample():
        return named()

    assert callable(named.submit)
    assert callable(sample.deploy)
