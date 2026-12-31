"""Entrypoint loader, parameter coercion, stdlib logging bridge, and execution runner."""

from __future__ import annotations

import asyncio
import enum
import importlib
import importlib.machinery
import importlib.util
import inspect
import json
import logging
import os
import sys
import tempfile
import threading
import types
import typing
from contextlib import ExitStack, contextmanager
from pathlib import Path
from typing import Any, Iterator, Optional

from .context import _attach_flow_override, _current_flow, _current_task
from .exceptions import RustflowError
from .pull import execute_pull_steps


class RustflowLogHandler(logging.Handler):
    """Forwards standard Python `logging` records to the active rustflow run log stream."""

    _LEVEL_MAP = {
        "WARNING": "WARN",
        "CRITICAL": "ERROR",
        "FATAL": "ERROR",
    }

    def emit(self, record: logging.LogRecord) -> None:
        task_ctx = _current_task.get()
        flow_ctx = _current_flow.get()
        if task_ctx is not None:
            session = task_ctx.session
            task_run_id: Optional[str] = task_ctx.task_run_id
        elif flow_ctx is not None:
            session = flow_ctx.session
            task_run_id = None
        else:
            return
        try:
            level = self._LEVEL_MAP.get(record.levelname.upper(), record.levelname.upper())
            message = self.format(record)
            session.emit_log(level, record.name, message, task_run_id)
        except Exception:
            # Never break flow execution because of logging handler failures.
            pass


_bridge_lock = threading.Lock()
_bridge_refcount = 0
_bridge_handler: Optional[RustflowLogHandler] = None
_bridge_prev_level: Optional[int] = None


@contextmanager
def attach_logging_bridge(level: int = logging.INFO) -> Iterator[Optional[RustflowLogHandler]]:
    """Temporarily attaches a reference-counted `RustflowLogHandler` to the root Python logger."""
    global _bridge_refcount, _bridge_handler, _bridge_prev_level
    root = logging.getLogger()
    with _bridge_lock:
        if _bridge_refcount == 0:
            handler = RustflowLogHandler()
            handler.setLevel(level)
            _bridge_prev_level = root.level
            if root.level == logging.NOTSET or root.level > level:
                root.setLevel(level)
            root.addHandler(handler)
            _bridge_handler = handler
        _bridge_refcount += 1
        active_handler = _bridge_handler
    try:
        yield active_handler
    finally:
        with _bridge_lock:
            _bridge_refcount -= 1
            if _bridge_refcount == 0 and _bridge_handler is not None:
                root.removeHandler(_bridge_handler)
                if _bridge_prev_level is not None:
                    root.setLevel(_bridge_prev_level)
                _bridge_handler = None
                _bridge_prev_level = None


def parse_entrypoint(entrypoint: str) -> tuple[str, str]:
    """Splits `<path-or-module>:<attr>` on the LAST colon so Windows drive letters work."""
    raw = entrypoint.strip()
    if ":" not in raw:
        raise RustflowError(
            f"invalid entrypoint `{entrypoint}` (expected `path/to/file.py:flow_fn` or `pkg.mod:flow_fn`)"
        )
    target, attr = raw.rsplit(":", 1)
    target = target.strip()
    attr = attr.strip()
    if not target or not attr:
        raise RustflowError(
            f"invalid entrypoint `{entrypoint}` (target and attribute must not be empty)"
        )
    return target, attr


# cwd and the import search path are shared by all threads. Nested calls in
# the same thread are allowed, each restoring its caller's environment.
_entrypoint_lock = threading.RLock()


@contextmanager
def _execution_directory(working_dir: str | Path | None) -> Iterator[Path]:
    previous_dir = Path.cwd()
    base = Path(working_dir).resolve() if working_dir is not None else previous_dir
    if not base.is_dir():
        raise RustflowError(f"invalid working directory: {base}")
    try:
        if working_dir is not None:
            os.chdir(base)
        yield base
    finally:
        os.chdir(previous_dir)


def _local_module_names(directories: list[Path]) -> set[str]:
    """Find importable Python names without unloading the SDK or standard library."""
    names = set()
    for directory in directories:
        for entry in directory.iterdir():
            if entry.suffix == ".py" and entry.stem.isidentifier():
                names.add(entry.stem)
            elif entry.name.isidentifier() and entry.is_dir():
                # A directory without __init__.py may contribute to a
                # namespace package. It cannot shadow a regular host package.
                existing = sys.modules.get(entry.name)
                if not getattr(existing, "__file__", None) or (entry / "__init__.py").is_file():
                    names.add(entry.name)
    return names - sys.stdlib_module_names - {"rustflow", "__main__"}


def _file_module(path: Path) -> tuple[str, Path | None]:
    """Preserve package identity for paths inferred from imported flow functions."""
    parent = path.parent
    package = []
    while parent.name.isidentifier() and (parent / "__init__.py").is_file():
        package.append(parent.name)
        parent = parent.parent
    if (
        package and path.stem.isidentifier()
        and package[-1] not in sys.stdlib_module_names
        and package[-1] != "rustflow"
    ):
        package.reverse()
        if path.name != "__init__.py":
            package.append(path.stem)
        return ".".join(package), parent
    return f"_rustflow_ep_{abs(hash(str(path)))}", None


class _DeploymentSourceLoader(importlib.machinery.SourceFileLoader):
    """Read deployed sources even if a timestamp-based .pyc still appears current."""

    def get_code(self, fullname: str) -> types.CodeType:
        path = self.get_filename(fullname)
        return self.source_to_code(self.get_data(path), path)


class _DeploymentFinder:
    """Use fresh source only for imports resolved inside this deployment."""

    def __init__(self, names: set[str], roots: list[Path]):
        self.names = names
        self.roots = roots

    def find_spec(self, fullname, path=None, target=None):
        if fullname.partition(".")[0] not in self.names:
            return None
        spec = importlib.machinery.PathFinder.find_spec(fullname, path, target)
        if spec is None or type(spec.loader) is not importlib.machinery.SourceFileLoader:
            return None
        source = Path(spec.loader.path)
        if not any(source.is_relative_to(root) for root in self.roots):
            return None
        spec.loader = _DeploymentSourceLoader(fullname, str(source))
        return spec


@contextmanager
def _loaded_entrypoint(entrypoint: str, base: Path) -> Iterator[Any]:
    """Keep local imports available for the entire call, including lazy imports."""
    target, attr = parse_entrypoint(entrypoint)
    directories = [base]
    path = None
    if target.endswith(".py") or "/" in target or "\\" in target:
        path = (base / target).resolve()
        if not path.is_file():
            raise RustflowError(f"entrypoint file not found: {path}")
        if path.parent != base:
            directories.insert(0, path.parent)

    local = _local_module_names(directories)
    module_name = target
    package_root = None
    if path is not None:
        module_name, package_root = _file_module(path)
        local.add(module_name.partition(".")[0])
        if package_root is not None:
            directories.insert(0, package_root)

    # sys.modules takes precedence over sys.path. Temporarily set aside local
    # names, including cached submodules of packages shadowed by this run.
    previous_paths = sys.path[:]
    previous_importers = set(sys.path_importer_cache)
    saved = {
        key: value for key, value in sys.modules.copy().items()
        if key.partition(".")[0] in local
    }
    finder = _DeploymentFinder(local, directories)
    try:
        sys.path[:0] = [str(directory) for directory in directories]
        # Keep custom import hooks ahead of the normal filesystem search.
        if importlib.machinery.PathFinder in sys.meta_path:
            sys.meta_path.insert(sys.meta_path.index(importlib.machinery.PathFinder), finder)
        for key in saved:
            sys.modules.pop(key, None)
        if path is not None and package_root is None:
            spec = importlib.util.spec_from_file_location(module_name, path)
            if spec is None or spec.loader is None:
                raise RustflowError(f"failed to load Python module spec from {path}")
            if type(spec.loader) is importlib.machinery.SourceFileLoader:
                spec.loader = _DeploymentSourceLoader(module_name, str(path))
            module = importlib.util.module_from_spec(spec)
            sys.modules[module_name] = module
            spec.loader.exec_module(module)
        else:
            module = importlib.import_module(module_name)
            if path is not None and Path(module.__file__).resolve() != path:
                raise RustflowError(f"entrypoint resolved to a different file: {path}")
        # Deployment inference uses __qualname__, e.g. Jobs.daily.
        candidate = module
        try:
            for part in attr.split("."):
                candidate = getattr(candidate, part)
        except AttributeError as exc:
            raise RustflowError(f"entrypoint attribute {attr!r} not found in {target!r}") from exc
        if not callable(candidate):
            raise RustflowError(f"entrypoint {entrypoint!r} is not callable")
        yield candidate
    finally:
        if finder in sys.meta_path:
            sys.meta_path.remove(finder)
        sys.path[:] = previous_paths
        for key in tuple(sys.modules):
            if key.partition(".")[0] in local:
                sys.modules.pop(key, None)
        sys.modules.update(saved)
        for key in set(sys.path_importer_cache) - previous_importers:
            if isinstance(key, str) and any(Path(key).is_relative_to(root) for root in directories):
                sys.path_importer_cache.pop(key, None)


def load_flow_from_entrypoint(entrypoint: str, working_dir: Optional[str] = None) -> Any:
    """Import a flow from a file or dotted module without retaining its search path."""
    with _entrypoint_lock, _execution_directory(working_dir) as base:
        with _loaded_entrypoint(entrypoint, base) as target:
            return target


def parameter_json_default(value: Any) -> Any:
    """Match enum values and model field aliases to the generated JSON schema."""
    if isinstance(value, enum.Enum):
        return value.value
    if callable(getattr(type(value), "model_validate", None)) and callable(
        getattr(value, "model_dump", None)
    ):
        return value.model_dump(mode="json", by_alias=True)
    return str(value)


def _coerce_value(value: Any, annotation: Any, path: str = "value") -> Any:
    if annotation is inspect.Parameter.empty or annotation is Any:
        return value
    origin = typing.get_origin(annotation)
    args = typing.get_args(annotation)
    if origin is typing.Union or isinstance(annotation, types.UnionType):
        if value is None and type(None) in args:
            return None
        non_none = [a for a in args if a is not type(None)]
        if len(non_none) == 1:
            return _coerce_value(value, non_none[0], path)
        return value
    if origin is list and args and isinstance(value, list):
        return [_coerce_value(item, args[0], f"{path}[{i}]") for i, item in enumerate(value)]
    if origin is dict and len(args) == 2 and isinstance(value, dict):
        return {key: _coerce_value(item, args[1], f"{path}.*") for key, item in value.items()}
    if inspect.isclass(annotation):
        try:
            if issubclass(annotation, enum.Enum):
                return value if isinstance(value, annotation) else annotation(value)
            if callable(getattr(annotation, "model_validate", None)):
                return annotation.model_validate(value)
        except Exception:
            # Enum and model validation errors can contain the complete input.
            raise RustflowError(
                f"invalid parameter {path!r} for {annotation.__name__}"
            ) from None
    return value


def parse_parameters_json(raw: str) -> dict[str, Any]:
    try:
        params = json.loads(raw)
    except (TypeError, ValueError) as exc:
        raise RustflowError(f"invalid parameters JSON: {exc}") from exc
    if not isinstance(params, dict):
        raise RustflowError("flow run parameters must be a JSON object")
    return params


def parse_pull_steps_json(raw: str) -> list[dict[str, Any]]:
    try:
        steps = json.loads(raw)
    except (TypeError, ValueError) as exc:
        raise RustflowError(f"invalid pull steps JSON: {exc}") from exc
    if not isinstance(steps, list):
        raise RustflowError("pull steps must be a JSON array")
    return steps


class FlowCall(typing.NamedTuple):
    args: tuple[Any, ...]
    kwargs: dict[str, Any]


def coerce_flow_parameters(fn: Any, raw_params: Any) -> FlowCall:
    """Translate a JSON object to a Python call, including positional-only parameters."""
    if not isinstance(raw_params, dict):
        raise RustflowError("flow run parameters must be a JSON object")
    unwrapped = inspect.unwrap(fn)
    try:
        sig = inspect.signature(unwrapped)
    except (TypeError, ValueError):
        return FlowCall((), dict(raw_params))
    try:
        hints = typing.get_type_hints(unwrapped)
    except Exception:
        hints = {}

    params = sig.parameters
    var_args = next((p for p in params.values() if p.kind == p.VAR_POSITIONAL), None)
    tail = []
    if var_args is not None and var_args.name in raw_params:
        values = raw_params[var_args.name]
        if not isinstance(values, (list, tuple)):
            raise RustflowError(f"parameter {var_args.name!r} must be an array")
        ann = hints.get(var_args.name, var_args.annotation)
        tail = [_coerce_value(value, ann, f"{var_args.name}[{i}]") for i, value in enumerate(values)]

    args = []
    kwargs = {}
    for param in params.values():
        if param.kind in (param.VAR_POSITIONAL, param.VAR_KEYWORD):
            continue
        name = param.name
        # When *args are present, every preceding positional slot must be
        # filled, including omitted defaults, or the tail shifts into them.
        as_positional = param.kind == param.POSITIONAL_ONLY or (
            bool(tail) and param.kind == param.POSITIONAL_OR_KEYWORD
        )
        if name in raw_params:
            value = _coerce_value(raw_params[name], hints.get(name, param.annotation), name)
        elif as_positional:
            if param.default is param.empty:
                raise RustflowError(f"missing required positional parameter {name!r}")
            value = param.default
        else:
            continue
        if as_positional:
            args.append(value)
        else:
            kwargs[name] = value
    args.extend(tail)
    if any(p.kind == p.VAR_KEYWORD for p in params.values()):
        kwargs.update(
            (key, value) for key, value in raw_params.items()
            if key not in params or params[key].kind == inspect.Parameter.VAR_KEYWORD
        )
    return FlowCall(tuple(args), kwargs)


def execute_entrypoint(
    entrypoint: str,
    parameters: Optional[dict[str, Any]] = None,
    *,
    working_dir: Optional[str] = None,
    pull_steps: Optional[list[dict[str, Any]]] = None,
    flow_run_id: Optional[str] = None,
    api_url: Optional[str] = None,
    api_key: Optional[str] = None,
    workspace: Optional[str] = None,
) -> Any:
    """Optionally executes `pull_steps`, loads `entrypoint`, attaches logging bridge & runs."""
    resolved_url = api_url or os.environ.get("RUSTFLOW_API_URL") or "http://127.0.0.1:4200"
    resolved_key = (
        api_key if api_key is not None else os.environ.get("RUSTFLOW_API_KEY")
    )
    resolved_key = resolved_key.strip() if resolved_key and resolved_key.strip() else None
    resolved_ws = (
        workspace if workspace is not None else os.environ.get("RUSTFLOW_WORKSPACE")
    )
    resolved_ws = resolved_ws.strip() if resolved_ws and resolved_ws.strip() else None
    resolved_run_id = flow_run_id or os.environ.get("RUSTFLOW_FLOW_RUN_ID")
    params = parameters
    if params is None:
        params = parse_parameters_json(os.environ.get("RUSTFLOW_FLOW_RUN_PARAMETERS") or "{}")
    elif not isinstance(params, dict):
        raise RustflowError("flow run parameters must be a JSON object")

    steps = pull_steps
    if steps is None:
        steps = parse_pull_steps_json((os.environ.get("RUSTFLOW_PULL_STEPS") or "").strip() or "[]")
    elif not isinstance(steps, list):
        raise RustflowError("pull steps must be a JSON array")

    with _entrypoint_lock, ExitStack() as resources:
        directory: str | Path | None = working_dir
        if steps:
            tmp_root = resources.enter_context(tempfile.TemporaryDirectory(prefix="rustflow-pull-"))
            directory = execute_pull_steps(
                steps,
                base_dir=Path(tmp_root),
                api_url=resolved_url,
                api_key=resolved_key,
                workspace=resolved_ws,
            )
        base = resources.enter_context(_execution_directory(directory))
        target_flow = resources.enter_context(_loaded_entrypoint(entrypoint, base))
        call = coerce_flow_parameters(target_flow, params)

        params_json = json.dumps(params, default=parameter_json_default)
        override_tok = None
        if resolved_run_id or api_url is not None or api_key is not None or workspace is not None:
            override_tok = _attach_flow_override.set(
                (resolved_run_id, resolved_url, resolved_key, params_json, resolved_ws)
            )
        try:
            with attach_logging_bridge():
                if inspect.iscoroutinefunction(target_flow):
                    return asyncio.run(target_flow(*call.args, **call.kwargs))
                return target_flow(*call.args, **call.kwargs)
        finally:
            if override_tok is not None:
                _attach_flow_override.reset(override_tok)
