"""Working directory, import and error handling in the in-process Python runner."""

import sys
from pathlib import Path

import pytest

from rustflow import execute_entrypoint
from rustflow.exceptions import RustflowError


def run_in(root, target):
    return execute_entrypoint(target, {}, working_dir=str(root), pull_steps=[])


def test_relative_working_dir_applies_during_import_and_execution(tmp_path, monkeypatch):
    root = tmp_path / "deployment"
    root.mkdir()
    (root / "settings.txt").write_text("from-workspace", encoding="utf-8")
    (root / "job.py").write_text(
        "from pathlib import Path\n"
        "INITIAL = Path('settings.txt').read_text(encoding='utf-8')\n"
        "def run():\n"
        "    return INITIAL, Path.cwd(), Path('settings.txt').read_text(encoding='utf-8')\n",
        encoding="utf-8",
    )
    monkeypatch.chdir(tmp_path)
    before = sys.path[:]
    assert run_in("deployment", "job.py:run") == ("from-workspace", root.resolve(), "from-workspace")
    assert Path.cwd() == tmp_path.resolve()
    assert sys.path == before


@pytest.mark.parametrize("source", [
    "raise RuntimeError('import failed')",
    "def run(): raise RuntimeError('run failed')",
    "async def run(): raise RuntimeError('async failed')",
])
def test_runner_restores_working_dir_and_search_path_on_failure(tmp_path, source):
    folder = tmp_path / "pkg"
    folder.mkdir()
    (folder / "job.py").write_text(source, encoding="utf-8")
    cwd, paths, finders = Path.cwd(), sys.path[:], sys.meta_path[:]
    with pytest.raises(RuntimeError, match="failed"):
        run_in(tmp_path, "pkg/job.py:run")
    assert Path.cwd() == cwd
    assert sys.path == paths
    assert sys.meta_path == finders


def test_invalid_working_dir_cannot_fall_back_to_the_host(tmp_path):
    target = tmp_path / "elsewhere.py"
    target.write_text("def run(): raise AssertionError('wrong working directory')", encoding="utf-8")
    with pytest.raises(RustflowError, match="working directory"):
        run_in(tmp_path / "missing", f"{target}:run")


def test_parallel_direct_calls_preserve_each_others_working_directory(tmp_path):
    from concurrent.futures import ThreadPoolExecutor

    roots = [tmp_path / "one", tmp_path / "two"]
    for root in roots:
        root.mkdir()
        (root / "job.py").write_text(
            "from pathlib import Path\n"
            "import time\n"
            "def run():\n"
            "    first = Path.cwd()\n"
            "    time.sleep(0.02)\n"
            "    return first, Path.cwd()\n",
            encoding="utf-8",
        )
    cwd, paths = Path.cwd(), sys.path[:]
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(run_in, root, "job.py:run") for root in roots]
        results = [future.result(timeout=5) for future in futures]
    assert results == [(root.resolve(), root.resolve()) for root in roots]
    assert Path.cwd() == cwd
    assert sys.path == paths


def test_nested_calls_restore_the_outer_working_directory(tmp_path):
    inner = tmp_path / "child"
    inner.mkdir()
    (inner / "nested.py").write_text(
        "from pathlib import Path\ndef run(): return Path.cwd()", encoding="utf-8"
    )
    (tmp_path / "outer.py").write_text(
        "from pathlib import Path\n"
        "from rustflow import execute_entrypoint\n"
        "def run():\n"
        "    value = execute_entrypoint('nested.py:run', {}, working_dir='child', pull_steps=[])\n"
        "    return value, Path.cwd()\n",
        encoding="utf-8",
    )
    assert run_in(tmp_path, "outer.py:run") == (inner.resolve(), tmp_path.resolve())


@pytest.mark.parametrize("target", ["rf_fixture.job:run", "rf_fixture/job.py:run"])
def test_same_names_in_separate_deployments_never_reuse_code(tmp_path, target):
    for name in ("north", "south"):
        root = tmp_path / name
        pkg = root / "rf_fixture"
        pkg.mkdir(parents=True)
        (pkg / "__init__.py").write_text("", encoding="utf-8")
        (pkg / "job.py").write_text(
            "import rf_support\n"
            "def run():\n"
            "    from rf_fixture import lazy\n"
            f"    return {name!r}, rf_support.VALUE, lazy.VALUE\n",
            encoding="utf-8",
        )
        for mod in (root / "rf_support.py", pkg / "lazy.py"):
            mod.write_text(f"VALUE = {name!r}\n", encoding="utf-8")
        assert run_in(root, target) == (name, name, name)
    assert "rf_support" not in sys.modules
    assert not any(k == "rf_fixture" or k.startswith("rf_fixture.") for k in sys.modules)


def test_import_failure_leaves_no_synthetic_or_helper_module(tmp_path):
    previous = {k for k in sys.modules if k.startswith("_rustflow_ep_")}
    (tmp_path / "rf_failed_import.py").write_text("MARKER = True", encoding="utf-8")
    (tmp_path / "bad.py").write_text(
        "import rf_failed_import\nraise RuntimeError('import failed')", encoding="utf-8"
    )
    with pytest.raises(RuntimeError, match="import failed"):
        run_in(tmp_path, "bad.py:run")
    assert "rf_failed_import" not in sys.modules
    assert {k for k in sys.modules if k.startswith("_rustflow_ep_")} == previous


def test_dotted_target_and_sibling_import_temporarily_shadow_host(tmp_path, monkeypatch):
    import types

    host = types.ModuleType("rf_target")
    host.run = lambda: "host"
    helper = types.ModuleType("rf_cached_helper")
    helper.VALUE = "host"
    monkeypatch.setitem(sys.modules, "rf_target", host)
    monkeypatch.setitem(sys.modules, "rf_cached_helper", helper)
    (tmp_path / "rf_target.py").write_text(
        "import rf_cached_helper\ndef run(): return rf_cached_helper.VALUE", encoding="utf-8"
    )
    (tmp_path / "rf_cached_helper.py").write_text("VALUE = 'local'", encoding="utf-8")
    assert run_in(tmp_path, "rf_target:run") == "local"
    assert sys.modules["rf_target"] is host
    assert sys.modules["rf_cached_helper"] is helper


def test_namespace_package_lazy_import_and_finder_are_local(tmp_path):
    roots = [tmp_path / "red", tmp_path / "blue"]
    for root in roots:
        pkg = root / "rf_namespace_without_init"
        pkg.mkdir(parents=True)
        (pkg / "lazy.py").write_text(f"VALUE = {root.name!r}\n", encoding="utf-8")
        (root / "job.py").write_text(
            "def run():\n    from rf_namespace_without_init.lazy import VALUE\n    return VALUE",
            encoding="utf-8",
        )
        assert run_in(root, "job.py:run") == root.name
        assert str(root.resolve()) not in sys.path_importer_cache
        assert str(pkg.resolve()) not in sys.path_importer_cache
    assert "rf_namespace_without_init.lazy" not in sys.modules
    assert "rf_namespace_without_init" not in sys.modules


@pytest.mark.parametrize("target", ["batch.py:Jobs.run", "batch:Jobs.run"])
def test_qualified_entrypoint_names_are_resolved_one_attribute_at_a_time(tmp_path, target):
    (tmp_path / "batch.py").write_text(
        "class Jobs:\n    title = 'batch'\n    @staticmethod\n    def run(): return 'ok'\n",
        encoding="utf-8",
    )
    assert run_in(tmp_path, target) == "ok"
    with pytest.raises(RustflowError, match=r"Jobs\.absent"):
        run_in(tmp_path, "batch:Jobs.absent")
    with pytest.raises(RustflowError, match="not callable"):
        run_in(tmp_path, "batch:Jobs.title")


def test_inferred_static_flow_entrypoint_can_be_executed(rustflow_server, tmp_path):
    import runpy

    path = tmp_path / "batch.py"
    path.write_text(
        "from rustflow import flow\nclass Jobs:\n"
        "    @staticmethod\n    @flow\n    def run(): return 42\n",
        encoding="utf-8",
    )
    deployed = runpy.run_path(str(path))["Jobs"].run.deploy(
        "static", work_pool="jobs", deploy_api_url=rustflow_server
    )
    assert deployed["entrypoint"].endswith(":Jobs.run")
    assert execute_entrypoint(
        deployed["entrypoint"], working_dir=deployed["working_dir"], api_url=rustflow_server,
    ) == 42


def test_inferred_file_can_import_its_package_and_relative_siblings(tmp_path):
    for name in ("alpha", "beta"):
        base = tmp_path / name
        pkg = base / "rf_import_fixture"
        sub = pkg / "nested"
        sub.mkdir(parents=True)
        (pkg / "__init__.py").write_text(f"NAME = {name!r}\n", encoding="utf-8")
        (sub / "__init__.py").write_text("", encoding="utf-8")
        (sub / "helper.py").write_text(
            "from .. import NAME\nVALUE = NAME.upper()", encoding="utf-8"
        )
        job = sub / "job.py"
        job.write_text(
            "from .helper import VALUE\n"
            "def run():\n"
            "    from .. import NAME\n"
            "    return NAME, VALUE, __package__\n",
            encoding="utf-8",
        )
        # Auto-inferred deployments use an absolute file and its parent directory.
        assert run_in(sub, f"{job}:run") == (name, name.upper(), "rf_import_fixture.nested")
        assert not any(key.startswith("rf_import_fixture") for key in sys.modules)


def test_package_init_entrypoint_keeps_its_identity(tmp_path):
    pkg = tmp_path / "rf_init_flow"
    pkg.mkdir()
    (pkg / "settings.py").write_text("VALUE = 42", encoding="utf-8")
    (pkg / "__init__.py").write_text(
        "from .settings import VALUE\ndef run(): return __name__, VALUE", encoding="utf-8"
    )
    assert run_in(tmp_path, "rf_init_flow/__init__.py:run") == ("rf_init_flow", 42)
    assert "rf_init_flow" not in sys.modules
    assert "rf_init_flow.settings" not in sys.modules


@pytest.mark.parametrize("use_serve", [False, True])
@pytest.mark.parametrize("directory", [".", "flows"])
def test_pulled_deployment_infers_portable_path(tmp_path, monkeypatch, rustflow_server, use_serve, directory):
    import runpy

    from rustflow import runner, set_working_directory_step
    from rustflow_test_support import http_json

    source = tmp_path / "flows" / "job.py"
    source.parent.mkdir()
    source.write_text(
        "from rustflow import flow\n@flow\ndef run(): return 'original'\n",
        encoding="utf-8",
    )
    monkeypatch.chdir(tmp_path)
    run = runpy.run_path(str(source))["run"]
    options = dict(work_pool="remote", pull_steps=[set_working_directory_step(directory)])
    if use_serve:
        assert run.serve("remote", serve_api_url=rustflow_server, max_runs=0, **options) == 0
        _, result = http_json("GET", f"{rustflow_server}/api/v1/deployments")
        dep = result["deployments"][0]
    else:
        dep = run.deploy("remote", deploy_api_url=rustflow_server, **options)

    def stage(steps, *, base_dir, **kwargs):
        fresh = base_dir / "flows" / "job.py"
        fresh.parent.mkdir()
        fresh.write_text("def run(): return 'fresh'\n", encoding="utf-8")
        return base_dir / directory

    monkeypatch.setattr(runner, "execute_pull_steps", stage)
    assert execute_entrypoint(
        dep["entrypoint"], pull_steps=dep["pull_steps"], api_url=rustflow_server
    ) == "fresh"
    assert dep["working_dir"] is None
    assert dep["entrypoint"] == ("flows/job.py:run" if directory == "." else "job.py:run")


def test_pull_entrypoint_outside_project_uses_basename_and_respects_overrides(tmp_path, monkeypatch, rustflow_server):
    import runpy

    from rustflow import set_working_directory_step

    source = tmp_path / "job.py"
    source.write_text("from rustflow import flow\n@flow\ndef run(): pass\n", encoding="utf-8")
    run = runpy.run_path(str(source))["run"]
    local = tmp_path / "unrelated"
    local.mkdir()
    monkeypatch.chdir(local)
    common = dict(
        work_pool="portable", deploy_api_url=rustflow_server,
        pull_steps=[set_working_directory_step(".")],
    )
    inferred = run.deploy("inferred", **common)
    assert inferred["entrypoint"] == "job.py:run"
    assert inferred["working_dir"] is None
    explicit = run.deploy("explicit", entrypoint="pkg.jobs:run", working_dir="checkout", **common)
    assert explicit["entrypoint"] == "pkg.jobs:run"
    assert explicit["working_dir"] == "checkout"


@pytest.mark.parametrize("entrypoint", [
    "main:run", "main.py:run", "rf_pkg.job:run", "rf_pkg/job.py:run",
])
def test_same_size_edits_ignore_stale_bytecode_without_deleting_it(tmp_path, entrypoint):
    import os
    import py_compile

    package = tmp_path / "rf_pkg"
    package.mkdir()
    (package / "__init__.py").write_text("", encoding="utf-8")
    source = (
        "import rf_eager\n"
        "def run():\n"
        "    from rf_pkg import lazy\n"
        "    return 'old', rf_eager.LABEL, lazy.LABEL\n"
    )
    caches = {}
    for path, contents in [
        (tmp_path / "main.py", source),
        (tmp_path / "rf_eager.py", "LABEL = 'old'"),
        (package / "job.py", source),
        (package / "lazy.py", "LABEL = 'old'"),
    ]:
        path.write_text(contents, encoding="utf-8")
        stamp = 1_711_134_000
        os.utime(path, (stamp, stamp))
        cache = Path(py_compile.compile(
            str(path), doraise=True, invalidation_mode=py_compile.PycInvalidationMode.TIMESTAMP,
        ))
        caches[cache] = cache.read_bytes()
        path.write_text(contents.replace("old", "new"), encoding="utf-8")
        os.utime(path, (stamp, stamp))

    before = sys.meta_path[:]
    assert run_in(tmp_path, entrypoint) == ("new", "new", "new")
    assert sys.meta_path == before
    assert all(cache.read_bytes() == contents for cache, contents in caches.items())


def test_loader_preserves_sourceless_and_unrecognized_file_behavior(tmp_path):
    import py_compile

    folder = tmp_path / "deployment"
    folder.mkdir()
    source = tmp_path / "build.py"
    source.write_text("def run(): return 'bytecode'", encoding="utf-8")
    py_compile.compile(str(source), cfile=str(folder / "job.pyc"), doraise=True)
    assert run_in(tmp_path, "deployment/job.pyc:run") == "bytecode"
    (folder / "job.txt").write_text("def run(): return 'unexpected'", encoding="utf-8")
    with pytest.raises(RustflowError, match="module spec"):
        run_in(tmp_path, "deployment/job.txt:run")


def test_deployment_finder_does_not_override_host_import_hooks(tmp_path, monkeypatch):
    import importlib.util

    class HostLoader:
        def create_module(self, spec):
            return None

        def exec_module(self, module):
            module.VALUE = "host import hook"

    class HostFinder:
        def find_spec(self, fullname, path=None, target=None):
            if fullname == "rf_override":
                return importlib.util.spec_from_loader(fullname, HostLoader())
            return None

    monkeypatch.setattr(sys, "meta_path", [HostFinder(), *sys.meta_path])
    (tmp_path / "rf_override.py").write_text("VALUE = 'source'", encoding="utf-8")
    (tmp_path / "job.py").write_text(
        "import rf_override\ndef run(): return rf_override.VALUE", encoding="utf-8",
    )
    before = sys.meta_path[:]
    assert run_in(tmp_path, "job:run") == "host import hook"
    assert sys.meta_path == before
    assert "rf_override" not in sys.modules
