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
    cwd, paths = Path.cwd(), sys.path[:]
    with pytest.raises(RuntimeError, match="failed"):
        run_in(tmp_path, "pkg/job.py:run")
    assert Path.cwd() == cwd
    assert sys.path == paths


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
