"""Checkpoint boundaries for a single dynamic DAG execution."""

from __future__ import annotations

import hashlib
from concurrent.futures import Future
from typing import Any, Callable

from .checkpoints import Checkpoint
from .context import TaskFuture
from .durable import DurableExecution, StepMismatch, _fingerprint


def node_key(name: str, *, iteration: int = 0, level: int = 0, slot: int = 0) -> str:
    """Stable checkpoint ID. Iterations, reduction levels and item slots start at zero."""
    if not isinstance(name, str) or not name.strip():
        raise ValueError("expected a non-blank DAG node name")
    if any(type(i) is not int or not 0 <= i < 2**64 for i in (iteration, level, slot)):
        raise ValueError("expected non-negative 64-bit DAG coordinates")
    digest = hashlib.sha256(name.encode("utf-8")).hexdigest()
    return f"dag.node.{digest}.{iteration}.{level}.{slot}"


class Journal:
    def __init__(self, durable: DurableExecution):
        if not isinstance(durable, DurableExecution):
            raise TypeError("durable must be a DurableExecution")
        self.durable = durable
        self.stage = 0
        self.claims: dict[TaskFuture, tuple[str, Checkpoint]] = {}
        self.reused: set[str] = set()

    def _pin(self, key: str, inputs: Any, decide: Callable[[], bool]) -> bool:
        # Record pure driver decisions in one conditional write. A concurrent
        # writer can never overwrite the plan or choose a second branch.
        expected = {"kind": "rustflow.dag.v1", "version": self.durable.version,
                    "digest": _fingerprint((inputs,), {})}
        store = self.durable.checkpoints
        record = store.load(key)
        if record is not None:
            data = record.value
            if (not isinstance(data, dict) or type(data.get("decision")) is not bool
                    or data != {**expected, "decision": data["decision"]}):
                raise StepMismatch(f"incompatible DAG checkpoint for {key!r}")
            return data["decision"]
        decision = decide()
        if type(decision) is not bool:
            raise TypeError("loop predicate must return a boolean")
        store.save(key, {**expected, "decision": decision}, expected_revision=0)
        return decision

    def plan(self, nodes: list[Any]) -> None:
        if not self._pin(f"dag.stage.{self.stage}", nodes, lambda: True):
            raise StepMismatch("invalid DAG stage")
        self.stage += 1

    def condition(self, name: str, iteration: int, state: Any, predicate: Callable) -> bool:
        key = node_key(name, iteration=iteration) + ".while"
        return self._pin(key, state, lambda: predicate(state))

    def submit(self, key: str, operation: Any, args: tuple, kwargs: dict,
               parents: list[TaskFuture]) -> TaskFuture:
        record = self.durable._begin(key, _fingerprint(args, kwargs))
        if record.value["state"] == "completed":
            self.reused.add(key)
            completed = Future()
            completed.set_result(record.value["result"])
            # Never attach an earlier attempt's task ID to a new run.
            return TaskFuture(completed, key)
        future = operation.submit(*args, **kwargs, wait_for=parents)
        self.claims[future] = key, record
        return future

    def settle(self, future: TaskFuture) -> None:
        claim = self.claims.pop(future, None)
        if claim is not None:
            self.durable._commit(*claim, future.result())
