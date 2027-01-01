"""A flow-local DAG backed by the Rust readiness scheduler and normal task runs."""

from __future__ import annotations

import inspect
from collections import deque
from dataclasses import dataclass, field
from queue import SimpleQueue
from typing import Any, Callable, Iterable

from . import _native
from ._dag_recovery import Journal, node_key
from .durable import DurableExecution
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


@dataclass(frozen=True)
class _Fan:
    operation: Callable[..., Any]
    # Zero designates a map. A reducer consumes groups of at least two.
    fan_in: int
    maximum: int


@dataclass
class _Wave:
    spec: _Fan
    values: list[Any]
    shared: list[TaskFuture]
    sources: list[TaskFuture]
    level: int = 0
    next_slot: int = 0
    finished: dict[int, TaskFuture] = field(default_factory=dict)

    @property
    def size(self) -> int:
        width = self.spec.fan_in
        if not width:
            return len(self.values)
        return max(1, (len(self.values) + width - 1) // width)

    def inputs(self, slot: int) -> tuple[Any, list[TaskFuture]]:
        width = self.spec.fan_in or 1
        start = slot * width
        chunk = self.values[start:start + width]
        parents = self.shared + self.sources[start:start + width]
        return (chunk if self.spec.fan_in else chunk[0]), parents

    def collect(self, slot: int, future: TaskFuture) -> _Wave | _Output | None:
        future.result()  # Stop admission immediately on the first observed failure.
        self.finished[slot] = future
        if len(self.finished) < self.size:
            return None
        ordered = [self.finished[i] for i in range(self.size)]
        values = [f.result() for f in ordered]
        if not self.spec.fan_in:
            return _Output(values, ordered)
        if len(values) == 1:
            return _Output(values[0], ordered)
        return _Wave(self.spec, values, [], ordered, level=self.level + 1)


def _definition(node: _Node) -> list[Any]:
    """Encode reference positions separately from user data before dispatch."""
    def encode(value: Any) -> Any:
        if isinstance(value, NodeRef):
            return ["ref", value.name]
        if isinstance(value, (list, tuple)):
            return ["items", [encode(item) for item in value]]
        if isinstance(value, dict):
            if not all(type(key) is str for key in value):
                raise ValueError("durable DAGs require string dictionary keys")
            return ["dict", [[key, encode(item)] for key, item in value.items()]]
        return value

    def identity(fn: Any) -> list[Any]:
        return [getattr(fn, "_rustflow_task", None), getattr(fn, "__qualname__", None),
                list(getattr(fn, "_rustflow_flow", ()))]

    op = node.operation
    if isinstance(op, _Fan):
        spec = ["fan", op.fan_in, op.maximum, identity(op.operation)]
    elif isinstance(op, _Loop):
        spec = ["loop", op.maximum, identity(op.body), identity(op.predicate)]
    elif isinstance(op, _Choice):
        spec = ["choice", op.boolean, {k: identity(v) for k, v in op.cases.items()},
                identity(op.fallback) if op.fallback is not None else None]
    else:
        spec = ["task", identity(op)]
    return [spec, node.dependencies, encode(node.args), encode(node.kwargs)]


class DAG:
    """Append named tasks, run a stage and use its results to build later stages."""

    step_key = staticmethod(node_key)

    def __init__(self, *, max_in_flight: int = 16, durable: DurableExecution | None = None):
        if type(max_in_flight) is not int or max_in_flight < 1:
            raise ValueError("max_in_flight must be a positive integer")
        self._limit = max_in_flight
        self._journal = Journal(durable) if durable is not None else None
        self._owner = object()
        self._nodes: dict[str, _Node] = {}
        self._outputs: dict[str, _Output] = {}
        self._iterations: dict[str, int] = {}
        self._decisions: dict[str, str] = {}
        self._flow_id: str | None = None
        self._running = False
        self._failed = False

    @property
    def reused_steps(self) -> frozenset[str]:
        """Checkpoint keys restored in this run, excluding control decisions."""
        return frozenset(self._journal.reused) if self._journal else frozenset()

    def _submit(self, name: str, op: Any, args: tuple, kwargs: dict,
                parents: list[TaskFuture], **coordinates: int) -> TaskFuture:
        if self._journal is None:
            return op.submit(*args, **kwargs, wait_for=parents)
        key = node_key(name, **coordinates)
        return self._journal.submit(key, op, args, kwargs, parents)

    def to_mermaid(self) -> str:
        """Snapshot the registered graph without dispatching work or serializing payloads."""
        if self._running:
            raise RustflowError("snapshot a DAG between stages")
        names = list(self._nodes)
        self._plan(names)
        ids = {name: f"n{i}" for i, name in enumerate(names)}
        lines = ["flowchart LR"]
        for name in names:
            op = self._nodes[name].operation
            output = self._outputs.get(name)
            if isinstance(op, _Fan):
                kind = f"reduce x{op.fan_in}" if op.fan_in else "map"
                if not op.fan_in and output is not None:
                    kind += f" x{len(output.value)}"
            elif isinstance(op, _Loop):
                kind = f"loop x{self._iterations.get(name, 0)}"
            elif isinstance(op, _Choice):
                # Switch keys may be arbitrary input data.
                kind = "branch" if op.boolean else "switch"
                if op.boolean and name in self._decisions:
                    kind += " " + self._decisions[name]
            else:
                kind = "subflow" if hasattr(op, "_rustflow_flow") else "task"
            phase = "done" if output is not None else "pending"
            # Generate all identifiers. Never interpolate user markup into directives.
            label = "".join(c if c.isalnum() or c in " ._-" else f"U+{ord(c):04X}" for c in name)
            lines.append(f'    {ids[name]}["{label} · {kind} · {phase}"]:::{phase}')
        for name in names:
            for parent in self._nodes[name].dependencies:
                lines.append(f"    {ids[parent]} --> {ids[name]}")
        lines.extend([
            "    classDef done fill:#e2f6f1,stroke:#117868,color:#123f38",
            "    classDef pending fill:#f5f7fb,stroke:#8897ae,color:#304567",
        ])
        return "\n".join(lines)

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

    def subflow(self, name: str, child: Callable[..., Any], /, *args: Any,
                after: Iterable[NodeRef] = (), **kwargs: Any) -> NodeRef:
        """Run a child flow through a parent task and wait for its terminal result."""
        from .decorators import task

        if not hasattr(child, "_rustflow_flow") or hasattr(child, "submit"):
            raise TypeError("subflow requires a @flow function")
        bridge = task(name=name)(child)
        return self._register(name, bridge, args, kwargs, after)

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
        iteration = self._iterations[name]
        if self._journal is None:
            more = loop.predicate(output.value)
        else:
            more = self._journal.condition(name, iteration, output.value, loop.predicate)
        if type(more) is not bool:
            raise TypeError("loop predicate must return a boolean")
        if not more:
            return output
        if self._iterations[name] >= loop.maximum:
            raise LoopLimitExceeded(f"loop {name!r} reached {loop.maximum} iterations")
        return self._submit(name, loop.body, (output.value,), {}, output.parents,
                            iteration=iteration)

    def map(self, name: str, operation: Callable[..., Any], items: list | tuple | NodeRef, /, *,
            max_items: int = 100_000, after: Iterable[NodeRef] = ()) -> NodeRef:
        """Expand a sequence at runtime while respecting the graph-wide dispatch limit."""
        return self._fan(name, operation, items, 0, max_items, after)

    def reduce(self, name: str, operation: Callable[..., Any], items: list | tuple | NodeRef,
               /, *, fan_in: int = 16, max_items: int = 100_000,
               after: Iterable[NodeRef] = ()) -> NodeRef:
        """Reduce ordered groups with a task accepting one list and returning one value."""
        if type(fan_in) is not int or fan_in < 2:
            raise ValueError("fan_in must be at least 2")
        return self._fan(name, operation, items, fan_in, max_items, after)

    def _fan(self, name, operation, items, width, maximum, after):
        _task(operation)
        if type(maximum) is not int or maximum < 1:
            raise ValueError("max_items must be a positive integer")
        if not isinstance(items, (list, tuple, NodeRef)):
            raise TypeError("map and reduce require a sequence or a node reference")
        return self._register(name, _Fan(operation, width, maximum), (items,), {}, after)

    def _wave(self, node: _Node, items: Any, upstream: list[TaskFuture]) -> _Wave | _Output:
        spec = node.operation
        if not isinstance(items, (list, tuple)):
            raise TypeError("map and reduce require a list or tuple result")
        if len(items) > spec.maximum:
            raise ValueError(f"input exceeds max_items={spec.maximum}")
        if not items and not spec.fan_in:
            return _Output([], upstream)
        # A direct map-to-map or map-to-reduce edge is positional. Connecting
        # every item to every output would write quadratic task metadata.
        source = node.args[0]
        if isinstance(source, NodeRef):
            parent = self._nodes[source.name].operation
            if isinstance(parent, _Fan) and not parent.fan_in and items:
                upstreams = [f for dep in node.dependencies if dep != source.name
                             for f in self._outputs[dep].parents]
                return _Wave(spec, list(items), upstreams, self._outputs[source.name].parents)
        return _Wave(spec, list(items), upstream, [])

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

    def _start(self, name: str) -> _Output | TaskFuture | _Wave:
        node = self._nodes[name]
        args = _transform(node.args, self._resolve)
        kwargs = _transform(node.kwargs, self._resolve)
        upstream = [f for key in node.dependencies for f in self._outputs[key].parents]
        operation = node.operation
        if isinstance(operation, _Fan):
            return self._wave(node, args[0], upstream)
        if isinstance(operation, _Loop):
            self._iterations[name] = 0
            return self._advance(name, operation, _Output(args[0], upstream))
        if isinstance(operation, _Choice):
            selected, operation = operation.select(args[0])
            self._decisions[name] = selected
            args = args[1:]
        return self._submit(name, operation, args, kwargs, upstream)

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
        ready: SimpleQueue[tuple[int, int]] = SimpleQueue()
        active: dict[tuple[int, int], TaskFuture] = {}
        waves: dict[int, _Wave] = {}
        expanding: deque[int] = deque()

        def watch(index: int, slot: int, future: TaskFuture) -> None:
            key = index, slot
            active[key] = future
            future._require_future().add_done_callback(lambda _: ready.put(key))

        def accept(index: int, item: _Output | TaskFuture | _Wave) -> None:
            if isinstance(item, _Output):
                self._outputs[names[index]] = item
                plan.finish(index)
            elif isinstance(item, _Wave):
                waves[index] = item
                expanding.append(index)
            else:
                watch(index, -1, item)

        try:
            if names and self._journal is not None:
                self._journal.plan([[name, _definition(self._nodes[name])] for name in names])
            while True:
                if ctx.session.is_cancelled():
                    raise FlowCancelledError("flow cancelled during DAG execution")
                while len(active) < self._limit:
                    if expanding:
                        index = expanding.popleft()
                        wave = waves[index]
                        slot = wave.next_slot
                        value, parents = wave.inputs(slot)
                        future = self._submit(names[index], wave.spec.operation, (value,), {},
                                              parents, level=wave.level, slot=slot)
                        watch(index, slot, future)
                        wave.next_slot += 1
                        if wave.next_slot < wave.size:
                            expanding.append(index)
                    else:
                        index = plan.take_ready()
                        if index is None:
                            break
                        accept(index, self._start(names[index]))
                if not active:
                    break
                index, slot = ready.get()
                finished = active.pop((index, slot))
                if self._journal is not None:
                    self._journal.settle(finished)
                if slot >= 0:
                    following = waves[index].collect(slot, finished)
                    if following is not None:
                        del waves[index]
                        accept(index, following)
                    continue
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
                    if self._journal is not None:
                        self._journal.settle(future)
                    future.result()
                except BaseException:
                    pass
            raise
        finally:
            self._running = False
        return {name: self._outputs[name].value for name in self._nodes}
