"""Input validation at the CLI and direct Python entrypoint boundaries."""

import pytest

from rustflow import execute_entrypoint
from rustflow.__main__ import main
from rustflow.exceptions import RustflowError


@pytest.mark.parametrize(
    ("option", "raw"),
    [
        ("--parameters", "[]"),
        ("--parameters", "null"),
        ("--parameters", "{"),
        ("--pull-steps", "{}"),
        ("--pull-steps", "["),
    ],
)
def test_cli_rejects_invalid_inputs_before_loading_code(option, raw, capsys):
    assert main(["execute", "--entrypoint", "missing.py:sample", option, raw]) == 2
    error = capsys.readouterr().err
    assert "JSON" in error
    assert "Traceback" not in error


@pytest.mark.parametrize(
    ("key", "value", "message"),
    [
        ("RUSTFLOW_FLOW_RUN_PARAMETERS", "true", "JSON object"),
        ("RUSTFLOW_FLOW_RUN_PARAMETERS", "x", "parameters JSON"),
        ("RUSTFLOW_PULL_STEPS", "{}", "JSON array"),
        ("RUSTFLOW_PULL_STEPS", "[", "pull steps JSON"),
    ],
)
def test_invalid_environment_is_not_silently_discarded(monkeypatch, key, value, message):
    monkeypatch.setenv(key, value)
    with pytest.raises(RustflowError, match=message):
        execute_entrypoint("missing.py:sample")


def test_cli_explicit_empty_pull_steps_override_environment(monkeypatch, tmp_path):
    entrypoint = tmp_path / "sample.py"
    entrypoint.write_text("def sample(value):\n    assert value == 0\n", encoding="utf-8")
    monkeypatch.setenv("RUSTFLOW_PULL_STEPS", '[{"kind":"unexpected"}]')
    monkeypatch.setenv("RUSTFLOW_FLOW_RUN_PARAMETERS", '{"value":9}')
    assert main([
        "execute", "--entrypoint", f"{entrypoint}:sample",
        "--parameters", '{"value":0}', "--pull-steps", "[]",
    ]) == 0


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [({"parameters": []}, "JSON object"), ({"pull_steps": {}}, "JSON array")],
)
def test_invalid_direct_inputs_are_rejected(kwargs, message):
    with pytest.raises(RustflowError, match=message):
        execute_entrypoint("missing.py:sample", **kwargs)


@pytest.mark.parametrize("raw", ["{", "null", "[]"])
def test_attached_flow_does_not_silently_run_defaults(monkeypatch, raw):
    from rustflow import flow

    @flow
    def sample(value=5):
        pytest.fail(f"ran with {value}")

    monkeypatch.setenv("RUSTFLOW_FLOW_RUN_ID", "00000000-0000-0000-0000-000000000001")
    monkeypatch.setenv("RUSTFLOW_FLOW_RUN_PARAMETERS", raw)
    with pytest.raises(RustflowError, match="JSON"):
        sample()


def test_process_worker_resolves_relative_working_directory_once(rustflow_server, tmp_path):
    from rustflow import flow
    from rustflow_test_support import http_json, process_worker, wait_for_completion

    jobs = tmp_path / "relative jobs"
    jobs.mkdir()
    (jobs / "flow.py").write_text(
        "from pathlib import Path\nfrom rustflow import flow\n"
        "@flow(name='relative')\ndef sample():\n"
        "    Path('done.txt').write_text('ok', encoding='utf-8')\n",
        encoding="utf-8",
    )

    @flow(name="relative", api_url=rustflow_server)
    def sample():
        pass

    dep = sample.deploy(
        "relative", work_pool="relative", entrypoint="flow.py:sample", working_dir=jobs.name,
    )
    _, response = http_json("POST", f"{rustflow_server}/api/v1/deployments/{dep['id']}/run", {})
    run_id = response["flow_run"]["id"]
    with process_worker(rustflow_server, "relative", tmp_path) as worker:
        wait_for_completion(rustflow_server, run_id, worker)
        assert (jobs / "done.txt").read_text(encoding="utf-8") == "ok"
