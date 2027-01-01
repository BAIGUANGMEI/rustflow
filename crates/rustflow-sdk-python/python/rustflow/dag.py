"""A flow-local DAG backed by the Rust readiness scheduler and normal task runs."""

from __future__ import annotations

import inspect
from dataclasses import dataclass, field
from queue import SimpleQueue
from typing import Any, Callable, Iterable

from . import _native
from .context import TaskFuture, get_flow_context, get_task_context
from .exceptions import FlowCancelledError, RustflowError


@dataclass(frozen=True)
class NodeRef:
    """A reference to a named result, valid only inside its owning graph."""

    name: str
    _owner: object = field(repr=False)


@dataclass
class _Node:
    operation: Any
    args: tuple[Any, ...]
    kwargs: dict[str, Any]
    dependencies: list[str]


@dataclass
class _Output:
    value: Any
    parents: list[TaskFuture]


def _transform(value: Any, visit: Callable[[NodeRef], Any]) -> Any:
    if isinstance(value, NodeRef):
        return visit(value)
    if isinstance(value, TaskFuture):
        raise TypeError("use a NodeRef inside a DAG instead of a TaskFuture")
    if isinstance(value, list):
        return [_transform(item, visit) for item in value]
    if isinstance(value, tuple):
        return tuple(_transform(item, visit) for item in value)
    if isinstance(value, dict):
        if any(isinstance(k, (NodeRef, TaskFuture)) for k in value):
            raise TypeError("DAG references must be dictionary values")
        return {k: _transform(item, visit) for k, item in value.items()}
    if isinstance(value, (set, frozenset)):
        raise TypeError("use ordered containers for DAG inputs")
    return value


def _task(operation: Any) -> None:
    if not callable(getattr(operation, "submit", None)):
        raise TypeError("DAG operations must be @task functions")


@dataclass(frozen=True)
class _Choice:
    cases: dict[str, Callable[..., Any]]
    fallback: Callable[..., Any] | None = None
    boolean: bool = False

    def select(self, value: Any) -> tuple[str, Callable[..., Any]]:
        if self.boolean:
            if type(value) is not bool:
                raise TypeError("branch condition must be a boolean")
            value = "true" if value else "false"
        if not isinstance(value, str):
            raise TypeError("switch selector must be a string")
        if value in self.cases:
            return value, self.cases[value]
        if self.fallback is None:
            raise ValueError("no matching DAG case and no default")
        return value, self.fallback


class LoopLimitExceeded(RustflowError):
    """A loop still requested another iteration at its explicit safety limit."""


@dataclass(frozen=True)
class _Loop:
    body: Callable[..., Any]
    predicate: Callable[[Any], bool]
    maximum: int


class DAG:
    """Append named tasks, run a stage and use its results to build later stages."""

    def __init__(self, *, max_in_flight: int = 16):
        if type(max_in_flight) is not int or max_in_flight < 1:
            raise ValueError("max_in_flight must be a positive integer")
        self._limit = max_in_flight
        self._owner = object()
        self._nodes: dict[str, _Node] = {}
        self._outputs: dict[str, _Output] = {}
        self._iterations: dict[str, int] = {}
        self._decisions: dict[str, str] = {}
        self._flow_id: str | None = None
        self._running = False
        self._failed = False

    def ref(self, name: str) -> NodeRef:
        """Create a forward reference. Every reference must exist before run()."""
        if not isinstance(name, str) or not name.strip():
            raise ValueError("expected a non-blank DAG node name")
        return NodeRef(name, self._owner)

    def add(self, name: str, operation: Callable[..., Any], /, *args: Any,
            after: Iterable[NodeRef] = (), **kwargs: Any) -> NodeRef:
        """Submit a task when its inputs and explicit ordering edges are satisfied."""
        _task(operation)
        return self._register(name, operation, args, kwargs, after)

    @property
    def decisions(self) -> dict[str, str]:
        """Selected boolean labels or switch keys, including keys routed to a default."""
        return self._decisions.copy()

    def branch(self, name: str, condition: bool | NodeRef, if_true: Callable[..., Any],
               if_false: Callable[..., Any], /, *args: Any,
               after: Iterable[NodeRef] = (), **kwargs: Any) -> NodeRef:
        """Submit only the chosen @task. Its result becomes this node's value."""
        _task(if_true)
        _task(if_false)
        choice = _Choice({"true": if_true, "false": if_false}, boolean=True)
        return self._register(name, choice, (condition, *args), kwargs, after)

    def switch(self, name: str, selector: str | NodeRef, cases: dict[str, Callable[..., Any]],
               /, *args: Any, default: Callable[..., Any] | None = None,
               after: Iterable[NodeRef] = (), **kwargs: Any) -> NodeRef:
        """Choose one task by string key, optionally falling back to a default."""
        if not isinstance(cases, dict) or not cases or not all(isinstance(k, str) for k in cases):
            raise ValueError("switch requires a non-empty dictionary of string keys")
        for candidate in cases.values():
            _task(candidate)
        if default is not None:
            _task(default)
        return self._register(name, _Choice(cases.copy(), default), (selector, *args), kwargs, after)

    @property
    def iterations(self) -> dict[str, int]:
        """Number of completed body calls per loop."""
        return self._iterations.copy()

    def loop(self, name: str, initial: Any, body: Callable[..., Any], /, *,
             while_: Callable[[Any], bool], max_iterations: int,
             after: Iterable[NodeRef] = ()) -> NodeRef:
        """While the predicate is true, run body(state) as a new task."""
        _task(body)
        if (not callable(while_) or inspect.iscoroutinefunction(while_)
                or inspect.iscoroutinefunction(getattr(while_, "__call__", None))):
            raise TypeError("while_ must be a synchronous predicate")
        if type(max_iterations) is not int or max_iterations < 1:
            raise ValueError("max_iterations must be a positive integer")
        loop = _Loop(body, while_, max_iterations)
        return self._register(name, loop, (initial,), {}, after)

    def _advance(self, name: str, loop: _Loop, output: _Output) -> _Output | TaskFuture:
        more = loop.predicate(output.value)
        if type(more) is not bool:
            raise TypeError("loop predicate must return a boolean")
        if not more:
            return output
        if self._iterations[name] >= loop.maximum:
            raise LoopLimitExceeded(f"loop {name!r} reached {loop.maximum} iterations")
        return loop.body.submit(output.value, wait_for=output.parents)

    def _register(self, name, operation, args, kwargs, after) -> NodeRef:
        if self._running or self._failed:
            raise RustflowError("cannot change a running or failed DAG")
        ref = self.ref(name)
        if name in self._nodes:
            raise ValueError(f"duplicate DAG node {name!r}")
        if "wait_for" in kwargs:
            raise ValueError("use after= for DAG dependencies")
        parents: dict[str, None] = {}

        def record(item: NodeRef) -> NodeRef:
            if not isinstance(item, NodeRef) or item._owner is not self._owner:
                raise ValueError("expected a reference from this DAG")
            parents[item.name] = None
            return item

        args = _transform(args, record)
        kwargs = _transform(kwargs, record)
        for item in after:
            record(item)
        self._nodes[name] = _Node(operation, args, kwargs, list(parents))
        return ref

    def _plan(self, names: list[str]):
        indices = {name: i for i, name in enumerate(names)}
        edges = []
        for name in names:
            parents = []
            for dep in self._nodes[name].dependencies:
                if dep not in self._nodes:
                    raise ValueError(f"unknown DAG node {dep!r} required by {name!r}")
                if dep in indices:
                    parents.append(indices[dep])
            edges.append(parents)
        return _native.NativeDag(edges)

    def _resolve(self, ref: NodeRef) -> Any:
        return self._outputs[ref.name].value

    def _start(self, name: str) -> _Output | TaskFuture:
        node = self._nodes[name]
        args = _transform(node.args, self._resolve)
        kwargs = _transform(node.kwargs, self._resolve)
        upstream = [f for key in node.dependencies for f in self._outputs[key].parents]
        operation = node.operation
        if isinstance(operation, _Loop):
            self._iterations[name] = 0
            return self._advance(name, operation, _Output(args[0], upstream))
        if isinstance(operation, _Choice):
            selected, operation = operation.select(args[0])
            self._decisions[name] = selected
            args = args[1:]
        return operation.submit(*args, **kwargs, wait_for=upstream)

    def run(self) -> dict[str, Any]:
        """Run new nodes. Stop admission on failure and drain work already launched."""
        ctx = get_flow_context()
        current = get_task_context()
        if current is not None and current.session is ctx.session:
            raise RustflowError("run a DAG in the flow body, outside its task executor")
        if self._running or self._failed or self._flow_id not in (None, ctx.flow_run_id):
            raise RustflowError("a DAG belongs to one flow run and cannot restart after failure")
        names = [name for name in self._nodes if name not in self._outputs]
        plan = self._plan(names)
        self._flow_id = ctx.flow_run_id
        self._running = True
        ready: SimpleQueue[int] = SimpleQueue()
        active: dict[int, TaskFuture] = {}

        def accept(index: int, item: _Output | TaskFuture) -> None:
            if isinstance(item, _Output):
                self._outputs[names[index]] = item
                plan.finish(index)
            else:
                active[index] = item
                item._require_future().add_done_callback(lambda _, i=index: ready.put(i))

        try:
            while True:
                if ctx.session.is_cancelled():
                    raise FlowCancelledError("flow cancelled during DAG execution")
                while len(active) < self._limit:
                    index = plan.take_ready()
                    if index is None:
                        break
                    accept(index, self._start(names[index]))
                if not active:
                    break
                index = ready.get()
                finished = active.pop(index)
                output = _Output(finished.result(), [finished])
                name = names[index]
                operation = self._nodes[name].operation
                if isinstance(operation, _Loop):
                    self._iterations[name] += 1
                    accept(index, self._advance(name, operation, output))
                else:
                    accept(index, output)
        except BaseException:
            self._failed = True
            for future in active.values():
                try:
                    future.result()
                except BaseException:
                    pass
            raise
        finally:
            self._running = False
        return {name: self._outputs[name].value for name in self._nodes}
