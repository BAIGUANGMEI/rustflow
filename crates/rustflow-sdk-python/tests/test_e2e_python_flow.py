"""End-to-end integration tests for the rustflow PyO3 Python SDK and Rust Worker -> Python flow."""

from __future__ import annotations

import enum
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Literal, Optional


class _M6Priority(enum.Enum):
    LOW = "low"
    HIGH = "high"

import pytest

from rustflow import CachedResult, flow, get_run_logger, task


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _http_json(method: str, url: str, body: dict | None = None) -> tuple[int, dict]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=5) as resp:
        return resp.status, json.loads(resp.read().decode("utf-8"))


def _cli_bin() -> str:
    env_bin = os.environ.get("RUSTFLOW_CLI_BIN")
    if env_bin and Path(env_bin).exists():
        return env_bin
    repo_root = Path(__file__).resolve().parents[3]
    candidate = repo_root / "target" / "debug" / ("rustflow.exe" if os.name == "nt" else "rustflow")
    if not candidate.exists():
        pytest.fail(f"rustflow CLI binary not found at {candidate}; run `cargo build -p rustflow-cli`")
    return str(candidate)


@pytest.fixture()
def rustflow_server():
    port = _free_port()
    api_url = f"http://127.0.0.1:{port}"
    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "py_e2e.db"
        cfg_path = Path(tmp) / "rustflow.toml"
        escaped_db = str(db_path).replace("\\", "/")
        cfg_path.write_text(
            f"""
[server]
host = "127.0.0.1"
port = {port}

[storage]
backend = "sqlite"
path = "{escaped_db}"
max_read_connections = 4
busy_timeout_ms = 5000

[observability]
log_level = "error"
log_format = "json"
""",
            encoding="utf-8",
        )
        proc = subprocess.Popen(
            [_cli_bin(), "server", "start", "--config", str(cfg_path)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            deadline = time.time() + 10.0
            while time.time() < deadline:
                try:
                    status, payload = _http_json("GET", f"{api_url}/readyz")
                    if status == 200 and payload.get("status") == "ready":
                        break
                except Exception:
                    time.sleep(0.1)
            else:
                out, err = proc.communicate(timeout=2)
                pytest.fail(f"server failed to become ready: stdout={out!r} stderr={err!r}")

            yield api_url
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()


def test_python_flow_retry_cache_and_logs(rustflow_server: str) -> None:
    attempts = {"count": 0}
    cached_execs = {"count": 0}
    cache_key = "py-e2e-summary-v1"

    @task(name="flaky-py", retries=2, retry_delay_seconds=0.05)
    def flaky() -> int:
        attempts["count"] += 1
        get_run_logger().info(f"python attempt {attempts['count']}")
        if attempts["count"] < 3:
            raise ValueError(f"boom {attempts['count']}")
        return 99

    @task(name="cached-py", cache_key=cache_key)
    def compute_cached() -> str:
        from rustflow import get_task_context

        cached_execs["count"] += 1
        tctx = get_task_context()
        assert tctx is not None
        tctx.set_data_ref("mem://py-summary-1")
        return "fresh"

    @flow(name="py-retry-cache-flow", namespace="py-e2e", api_url=rustflow_server)
    def run_once():
        get_run_logger().info("python flow starting")
        val = flaky()
        cached = compute_cached()
        return val, cached

    val1, cached1 = run_once()
    assert val1 == 99
    assert cached1 == "fresh"
    assert attempts["count"] == 3
    assert cached_execs["count"] == 1

    # Second run hits server-side cache and skips compute_cached body.
    @flow(name="py-cache-hit-flow", namespace="py-e2e", api_url=rustflow_server)
    def run_cached():
        return compute_cached()

    cached2 = run_cached()
    assert isinstance(cached2, CachedResult)
    assert cached2.data_ref == "mem://py-summary-1"
    assert cached_execs["count"] == 1

    _, runs_body = _http_json("GET", f"{rustflow_server}/api/v1/flow-runs?limit=10")
    runs = runs_body["flow_runs"]
    assert len(runs) == 2
    assert all(r["state_type"] == "completed" for r in runs)

    # Locate the first flow run (has flaky-py task).
    target_run_id = None
    for r in runs:
        _, detail = _http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{r['id']}")
        tasks = detail["task_runs"]
        if len(tasks) == 2:
            target_run_id = r["id"]
            assert tasks[0]["attempt"] == 3
            assert tasks[0]["state_type"] == "completed"
            assert tasks[1]["state_type"] == "completed"
            break
    assert target_run_id is not None

    _, logs_body = _http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{target_run_id}/logs")
    messages = [entry["message"] for entry in logs_body["logs"]]
    assert "python flow starting" in messages
    assert "python attempt 3" in messages


def test_rust_worker_executes_python_flow_end_to_end(rustflow_server: str) -> None:
    with tempfile.TemporaryDirectory() as tmp:
        script_path = Path(tmp) / "worker_flow.py"
        script_path.write_text(
            """
from rustflow import flow, task, get_run_logger

@task(name="py-worker-task")
def double(x: int) -> int:
    get_run_logger().info(f"doubling {x}")
    return x * 2

@flow(name="worker-executed-py-flow", namespace="py-e2e")
def main():
    get_run_logger().info("inside worker subprocess")
    assert double(21) == 42

if __name__ == "__main__":
    main()
""",
            encoding="utf-8",
        )

        # Register work pool pointing to the current venv Python + parameter script path.
        status, pool_resp = _http_json(
            "POST",
            f"{rustflow_server}/api/v1/work-pools",
            {
                "name": "py-process",
                "pool_type": "process",
                "base_job_template": {
                    "command": [sys.executable, "{{ flow_run.parameters.script }}"]
                },
            },
        )
        assert status == 200
        pool_id = pool_resp["work_pool"]["id"]

        # Start real Rust worker subprocess.
        worker_proc = subprocess.Popen(
            [
                _cli_bin(),
                "worker",
                "start",
                "--pool",
                "py-process",
                "--name",
                "py-e2e-worker",
                "--api-url",
                rustflow_server,
                "--max-concurrent",
                "2",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            # Create a dummy flow run or look up flows after creating via Python? Wait:
            # create a deployment via a helper Python flow first? Better: upsert flow directly via
            # a minimal flow call so we have a valid flow_id in storage.
            @flow(name="worker-executed-py-flow", namespace="py-e2e", api_url=rustflow_server)
            def bootstrap_flow():
                return "ok"

            bootstrap_flow()

            _, flows_resp = _http_json("GET", f"{rustflow_server}/api/v1/flows")
            flow_id = next(
                f["id"]
                for f in flows_resp["flows"]
                if f["name"] == "worker-executed-py-flow"
            )

            status, dep_resp = _http_json(
                "POST",
                f"{rustflow_server}/api/v1/deployments",
                {
                    "flow_id": flow_id,
                    "work_pool_id": pool_id,
                    "name": "run-py-script",
                    "parameters": {"script": str(script_path)},
                },
            )
            assert status == 200
            dep_id = dep_resp["deployment"]["id"]

            status, trig_resp = _http_json(
                "POST",
                f"{rustflow_server}/api/v1/deployments/{dep_id}/run",
                {},
            )
            assert status == 201
            flow_run_id = trig_resp["flow_run"]["id"]

            deadline = time.time() + 15.0
            detail = None
            while time.time() < deadline:
                _, detail = _http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{flow_run_id}")
                state = detail["flow_run"]["state_type"]
                if state in ("completed", "failed", "crashed", "cancelled"):
                    break
                time.sleep(0.1)

            assert detail is not None
            assert detail["flow_run"]["state_type"] == "completed", detail["flow_run"]
            assert len(detail["task_runs"]) == 1
            assert detail["task_runs"][0]["name"] == "py-worker-task"
            assert detail["task_runs"][0]["state_type"] == "completed"

            _, logs_resp = _http_json(
                "GET", f"{rustflow_server}/api/v1/flow-runs/{flow_run_id}/logs"
            )
            messages = [entry["message"] for entry in logs_resp["logs"]]
            assert "inside worker subprocess" in messages
            assert "doubling 21" in messages
        finally:
            worker_proc.terminate()
            try:
                worker_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                worker_proc.kill()


def test_python_m5_async_submit_map_subflows_results_variables_and_serve(
    rustflow_server: str,
) -> None:
    import asyncio
    import threading

    from rustflow import (
        LocalResultStore,
        build_parameter_schema,
        delete_variable,
        get_variable,
        set_variable,
    )

    # 1. Variables & secret masking
    created = set_variable(
        "py_secret",
        {"token": "xyz"},
        is_secret=True,
        description="from pytest",
        api_url=rustflow_server,
    )
    assert created["value"] == "********"
    assert get_variable("py_secret", api_url=rustflow_server) == {"token": "xyz"}
    assert get_variable("does_not_exist", default="fallback", api_url=rustflow_server) == "fallback"
    assert delete_variable("py_secret", api_url=rustflow_server) is True

    # 2. Async flow + async task
    @task(name="async-add")
    async def async_add(a: int, b: int) -> int:
        await asyncio.sleep(0.02)
        get_run_logger().info(f"adding {a}+{b}")
        return a + b

    @flow(name="async-math-flow", namespace="m5", api_url=rustflow_server)
    async def async_math_flow(x: int = 3) -> int:
        r1 = await async_add(x, 4)
        return await async_add(r1, 5)

    assert asyncio.run(async_math_flow(x=10)) == 19

    # 3. Concurrent .submit() / .map() with Future chaining + LocalResultStore cache hydration
    with tempfile.TemporaryDirectory() as store_dir:
        store = LocalResultStore(store_dir)
        exec_count = {"n": 0}

        @task(name="square-item")
        def square_item(n: int) -> int:
            time.sleep(0.05)
            return n * n

        @task(name="sum-all", cache_key="m5-sum-all-v1", persist_result=True)
        def sum_all(values: list[int]) -> dict:
            exec_count["n"] += 1
            return {"total": sum(values)}

        @flow(name="fanout-flow", namespace="m5", api_url=rustflow_server, result_store=store)
        def fanout_flow() -> dict:
            futs = square_item.map([1, 2, 3, 4])
            vals = [f.result() for f in futs]
            return sum_all.submit(vals).result()

        first = fanout_flow()
        second = fanout_flow()
        assert first == {"total": 30}
        assert second == {"total": 30}
        assert exec_count["n"] == 1

    # 4. Nested subflow lineage (root_flow_run_id & parent_task_run_id)
    @flow(name="child-subflow", namespace="m5", api_url=rustflow_server)
    def child_subflow(label: str) -> str:
        return f"child:{label}"

    @task(name="invoke-child")
    def invoke_child(label: str) -> str:
        return child_subflow(label=label)

    @flow(name="parent-flow", namespace="m5", api_url=rustflow_server)
    def parent_flow() -> str:
        return invoke_child("ok")

    assert parent_flow() == "child:ok"
    _, all_runs = _http_json("GET", f"{rustflow_server}/api/v1/flow-runs?limit=50")
    child_runs = [r for r in all_runs["flow_runs"] if r["name"] == "child-subflow-run"]
    assert len(child_runs) == 1
    assert child_runs[0]["root_flow_run_id"] is not None
    assert child_runs[0]["parent_task_run_id"] is not None
    root_id = child_runs[0]["root_flow_run_id"]
    _, filtered = _http_json(
        "GET", f"{rustflow_server}/api/v1/flow-runs?root_flow_run_id={root_id}"
    )
    assert any(r["id"] == child_runs[0]["id"] for r in filtered["flow_runs"])

    # 5. flow.serve() registers parameter_schema and executes a triggered run in-process
    served_results: list[str] = []

    @flow(name="served-greeter", namespace="m5", api_url=rustflow_server)
    def served_greeter(name: str = "world", count: int = 1) -> str:
        msg = (f"hi {name} " * count).strip()
        served_results.append(msg)
        return msg

    schema = build_parameter_schema(served_greeter)
    assert schema["properties"]["name"]["type"] == "string"
    assert schema["properties"]["count"]["type"] == "integer"

    stop = threading.Event()
    serve_thread = threading.Thread(
        target=served_greeter.serve,
        args=("greeter-dep",),
        kwargs={"parameters": {"name": "rustflow", "count": 2}, "poll_interval": 0.2, "stop_event": stop, "max_runs": 1},
        daemon=True,
    )
    serve_thread.start()

    # Wait for deployment registration, verify parameter_schema, and trigger a run.
    dep = None
    deadline = time.time() + 10.0
    while time.time() < deadline:
        _, deps_resp = _http_json("GET", f"{rustflow_server}/api/v1/deployments")
        dep = next((d for d in deps_resp["deployments"] if d["name"] == "greeter-dep"), None)
        if dep is not None:
            break
        time.sleep(0.1)
    assert dep is not None
    assert dep["parameter_schema"]["properties"]["name"]["type"] == "string"

    st, trig = _http_json(
        "POST",
        f"{rustflow_server}/api/v1/deployments/{dep['id']}/run",
        {"parameters": {"name": "m5", "count": 3}},
    )
    assert st == 201
    serve_thread.join(timeout=10.0)
    assert served_results == ["hi m5 hi m5 hi m5"]
    _, served_detail = _http_json(
        "GET", f"{rustflow_server}/api/v1/flow-runs/{trig['flow_run']['id']}"
    )
    assert served_detail["flow_run"]["state_type"] == "completed"


def test_python_m6_schema_validation_and_serve_p1_options(rustflow_server: str) -> None:
    import threading

    from rustflow import build_parameter_schema

    @flow(name="m6-validated-flow", namespace="m6", api_url=rustflow_server)
    def validated_flow(
        mode: Literal["fast", "safe"],
        count: int = 1,
        priority: _M6Priority = _M6Priority.LOW,
        note: Optional[str] = None,
    ) -> str:
        return f"{mode}:{count}:{priority.value if isinstance(priority, enum.Enum) else priority}:{note}"

    schema = build_parameter_schema(validated_flow)
    assert schema["properties"]["mode"]["enum"] == ["fast", "safe"]
    assert schema["properties"]["priority"]["enum"] == ["low", "high"]
    assert any(v.get("type") == "null" for v in schema["properties"]["note"]["anyOf"])
    assert "mode" in schema["required"]
    assert "note" not in schema.get("required", [])

    stop = threading.Event()
    serve_thread = threading.Thread(
        target=validated_flow.serve,
        args=("m6-served-dep",),
        kwargs={
            "work_pool": "m6-py-pool",
            "work_queue": "m6-priority-q",
            "schedules": [
                {"kind": "interval", "seconds": 3600, "anchor_time": None},
                {"kind": "cron", "expression": "0 2 * * *", "timezone": "UTC"},
            ],
            "parameters": {"mode": "fast", "count": 2, "priority": "low"},
            "concurrency_limit": 1,
            "collision_strategy": "cancel_new",
            "poll_interval": 0.2,
            "stop_event": stop,
            "max_runs": 1,
        },
        daemon=True,
    )
    serve_thread.start()

    dep = None
    deadline = time.time() + 10.0
    while time.time() < deadline:
        _, deps_resp = _http_json("GET", f"{rustflow_server}/api/v1/deployments")
        dep = next((d for d in deps_resp["deployments"] if d["name"] == "m6-served-dep"), None)
        if dep is not None:
            break
        time.sleep(0.1)
    assert dep is not None
    assert len(dep["schedules"]) == 2
    assert dep["work_queue_id"] is not None
    assert dep["concurrency_limit"] == 1
    assert dep["collision_strategy"] == "cancel_new"

    # Invalid Literal enum value must be rejected by server-side validator (400).
    with pytest.raises(urllib.error.HTTPError) as exc_info:
        _http_json(
            "POST",
            f"{rustflow_server}/api/v1/deployments/{dep['id']}/run",
            {"parameters": {"mode": "turbo"}},
        )
    assert exc_info.value.code == 400
    bad_body = json.loads(exc_info.value.read().decode("utf-8"))
    assert "enum" in bad_body["error"]

    # Valid override executes cleanly via serve loop.
    ok_status, ok_body = _http_json(
        "POST",
        f"{rustflow_server}/api/v1/deployments/{dep['id']}/run",
        {"parameters": {"mode": "safe", "count": 4, "note": "ok"}},
    )
    assert ok_status == 201, ok_body
    serve_thread.join(timeout=10.0)
    _, detail = _http_json(
        "GET", f"{rustflow_server}/api/v1/flow-runs/{ok_body['flow_run']['id']}"
    )
    assert detail["flow_run"]["state_type"] == "completed"


def test_python_m7_dag_edges_artifacts_and_blocks(rustflow_server: str) -> None:
    from rustflow import (
        PostgresConnector,
        create_link_artifact,
        create_markdown_artifact,
        create_progress_artifact,
        create_table_artifact,
        delete_block,
        list_artifacts,
    )

    @task(name="extract")
    def extract() -> int:
        return 10

    @task(name="double")
    def double(x: int) -> int:
        return x * 2

    @task(name="report")
    def report(val: int) -> int:
        create_markdown_artifact(f"# Result\nValue = **{val}**", key="md-summary")
        create_table_artifact([{"metric": "val", "value": val}], key="tbl-summary")
        create_link_artifact("https://example.com/run", link_text="Dashboard", key="lnk")
        create_progress_artifact(100.0, key="prog", description="Complete")
        return val

    @flow(name="m7-dag-flow", namespace="m7", api_url=rustflow_server)
    def dag_flow() -> int:
        f1 = extract.submit()
        f2 = double.submit(f1)
        f3 = report.submit(f2, wait_for=[f1])
        return f3.result()

    assert dag_flow() == 20

    _, runs_resp = _http_json("GET", f"{rustflow_server}/api/v1/flow-runs?limit=20")
    dag_run = next(r for r in runs_resp["flow_runs"] if r["name"] == "m7-dag-flow-run")
    _, detail = _http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{dag_run['id']}")
    by_name = {t["name"]: t for t in detail["task_runs"]}
    assert by_name["double"]["upstream_task_run_ids"] == [by_name["extract"]["id"]]
    assert set(by_name["report"]["upstream_task_run_ids"]) == {
        by_name["extract"]["id"],
        by_name["double"]["id"],
    }

    arts = list_artifacts(flow_run_id=dag_run["id"], api_url=rustflow_server)
    assert {a["kind"] for a in arts} == {"markdown", "table", "link", "progress"}

    # Typed Block save (masked) -> load (decrypted) -> delete
    pg = PostgresConnector(
        name="analytics-dw",
        data={
            "host": "dw.local",
            "port": 5432,
            "database": "dw",
            "username": "ro",
            "password": "pg-password-m7",
            "ssl_mode": "prefer",
        },
    )
    saved = pg.save(api_url=rustflow_server)
    assert saved["data"]["password"] == "********"
    loaded = PostgresConnector.load("analytics-dw", api_url=rustflow_server)
    assert loaded.data["password"] == "pg-password-m7"
    assert delete_block("postgres-connector", "analytics-dw", api_url=rustflow_server) is True


def test_python_m8_deploy_worker_execute_params_logging_and_no_bootstrap(
    rustflow_server: str,
) -> None:
    """Full Python closed loop: deploy() exits, worker spawns `python -m rustflow execute`,
    parameters are coerced & injected, stdlib logging reaches run logs, and serve() creates
    no bootstrap run."""
    import importlib.util
    import sys
    import textwrap
    import threading

    with tempfile.TemporaryDirectory() as tmpdir:
        flow_file = Path(tmpdir) / "closed_loop_flow.py"
        flow_file.write_text(
            textwrap.dedent(
                """
                import logging
                import time
                from rustflow import flow, task, create_markdown_artifact

                @task(name="multiply-task")
                def multiply_task(value: int, factor: int) -> int:
                    logging.getLogger("biz.math").info("computing %s * %s", value, factor)
                    return value * factor

                @flow(name="m8-deployed-flow", namespace="m8")
                def deployed_flow(value: int, factor: int = 2, tag: str = "default") -> int:
                    logging.getLogger("biz.flow").warning("running tag=%s", tag)
                    result = multiply_task(value, factor)
                    create_markdown_artifact(f"result={result}, tag={tag}", key="m8-out")
                    return result

                @flow(name="m8-slow-flow", namespace="m8")
                def slow_flow(seconds: int = 30) -> str:
                    logging.getLogger("biz.slow").info("sleeping %ss", seconds)
                    time.sleep(seconds)
                    return "done"
                """
            ),
            encoding="utf-8",
        )

        spec = importlib.util.spec_from_file_location("closed_loop_flow", flow_file)
        assert spec is not None and spec.loader is not None
        mod = importlib.util.module_from_spec(spec)
        sys.modules["closed_loop_flow"] = mod
        spec.loader.exec_module(mod)

        # 1. deploy() registers flow + pool + deployment with inferred entrypoint and exits immediately.
        dep = mod.deployed_flow.deploy(
            "m8-prod",
            work_pool="m8-exec-pool",
            parameters={"value": 7, "factor": 3, "tag": "base"},
            deploy_api_url=rustflow_server,
        )
        assert dep["entrypoint"].endswith("closed_loop_flow.py:deployed_flow")
        assert Path(dep["working_dir"]).resolve() == Path(tmpdir).resolve()

        # Verify NO serve-bootstrap fake runs were created.
        _, runs_before = _http_json("GET", f"{rustflow_server}/api/v1/flow-runs?limit=50")
        assert not any("bootstrap" in r["name"] for r in runs_before["flow_runs"])

        # 2. Start real Rust worker (`ProcessDriver`) consuming `m8-exec-pool`.
        worker_env = os.environ.copy()
        worker_env["NO_PROXY"] = "127.0.0.1,localhost"
        worker_env["no_proxy"] = "127.0.0.1,localhost"
        worker_proc = subprocess.Popen(
            [
                _cli_bin(),
                "worker",
                "start",
                "--pool",
                "m8-exec-pool",
                "--name",
                "m8-worker",
                "--api-url",
                rustflow_server,
            ],
            env=worker_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            # Trigger with parameter overrides (`factor=6`, `tag="override"`).
            st, trig = _http_json(
                "POST",
                f"{rustflow_server}/api/v1/deployments/{dep['id']}/run",
                {"parameters": {"factor": 6, "tag": "override"}},
            )
            assert st == 201, trig
            run_id = trig["flow_run"]["id"]

            deadline = time.time() + 15.0
            detail = None
            while time.time() < deadline:
                _, detail = _http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{run_id}")
                if detail["flow_run"]["state_type"] in ("completed", "failed", "crashed", "cancelled"):
                    break
                time.sleep(0.1)

            assert detail is not None
            assert detail["flow_run"]["state_type"] == "completed", detail["flow_run"]
            assert any(t["name"] == "multiply-task" for t in detail["task_runs"])
            # Artifact verifies coerced params (`7 * 6 = 42`) and override (`tag=override`).
            assert any(
                a["key"] == "m8-out" and "result=42, tag=override" in a["data"]["markdown"]
                for a in detail["artifacts"]
            ), detail["artifacts"]

            # Stdlib `logging` bridge delivered both INFO and WARNING entries.
            _, logs_resp = _http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{run_id}/logs")
            msgs = [(l["level"], l["message"]) for l in logs_resp["logs"]]
            assert ("WARN", "running tag=override") in msgs, msgs
            assert ("INFO", "computing 7 * 6") in msgs, msgs

            # 3. Cancel linkage kills running Python child process and transitions to Cancelled.
            slow_dep = mod.slow_flow.deploy(
                "m8-slow",
                work_pool="m8-exec-pool",
                parameters={"seconds": 30},
                deploy_api_url=rustflow_server,
            )
            st2, trig2 = _http_json(
                "POST",
                f"{rustflow_server}/api/v1/deployments/{slow_dep['id']}/run",
                {},
            )
            assert st2 == 201
            slow_run_id = trig2["flow_run"]["id"]

            start_deadline = time.time() + 10.0
            while time.time() < start_deadline:
                _, sdetail = _http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{slow_run_id}")
                if sdetail["flow_run"]["state_type"] == "running":
                    break
                time.sleep(0.1)
            assert sdetail["flow_run"]["state_type"] == "running", sdetail["flow_run"]

            t_cancel = time.time()
            cst, _ = _http_json(
                "POST",
                f"{rustflow_server}/api/v1/flow-runs/{slow_run_id}/cancel",
                {"reason": "pytest cancel"},
            )
            assert cst == 200

            end_deadline = time.time() + 8.0
            while time.time() < end_deadline:
                _, sdetail = _http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{slow_run_id}")
                if sdetail["flow_run"]["state_type"] in ("cancelled", "crashed", "failed", "completed"):
                    break
                time.sleep(0.1)
            assert sdetail["flow_run"]["state_type"] == "cancelled", sdetail["flow_run"]
            assert time.time() - t_cancel < 8.0
        finally:
            worker_proc.terminate()
            try:
                worker_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                worker_proc.kill()

        # 4. Two concurrent serve() runs share atomic claiming without bootstrap runs.
        executed_tags: list[str] = []
        lock = threading.Lock()

        @flow(name="m8-atomic-serve", namespace="m8", api_url=rustflow_server)
        def atomic_serve_flow(tag: str = "x") -> str:
            time.sleep(0.15)
            with lock:
                executed_tags.append(tag)
            return tag

        stop = threading.Event()
        serve_thread = threading.Thread(
            target=atomic_serve_flow.serve,
            args=("m8-serve-dep",),
            kwargs={"max_concurrent": 2, "poll_interval": 0.15, "stop_event": stop, "max_runs": 2},
            daemon=True,
        )
        serve_thread.start()

        sdep = None
        deadline = time.time() + 10.0
        while time.time() < deadline:
            _, dresp = _http_json("GET", f"{rustflow_server}/api/v1/deployments")
            sdep = next((d for d in dresp["deployments"] if d["name"] == "m8-serve-dep"), None)
            if sdep is not None:
                break
            time.sleep(0.1)
        assert sdep is not None

        _http_json("POST", f"{rustflow_server}/api/v1/deployments/{sdep['id']}/run", {"parameters": {"tag": "A"}})
        _http_json("POST", f"{rustflow_server}/api/v1/deployments/{sdep['id']}/run", {"parameters": {"tag": "B"}})
        serve_thread.join(timeout=10.0)
        assert sorted(executed_tags) == ["A", "B"], executed_tags


def test_python_m9_pull_steps_and_worker_live_stdout_stderr(rustflow_server: str) -> None:
    """Phase 2.2 + 2.3: Git pull_steps (pinned commit), bare print() live streaming,
    HTTP zip archive + Zip Slip rejection, and SyntaxError startup traceback capture."""
    import http.server
    import textwrap
    import threading
    import zipfile

    from rustflow import (
        RustflowError,
        execute_entrypoint,
        git_clone_step,
        http_archive_step,
        set_working_directory_step,
    )

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp = Path(tmpdir)
        repo_dir = tmp / "sample_repo"
        flows_dir = repo_dir / "flows"
        flows_dir.mkdir(parents=True)

        (flows_dir / "git_flow.py").write_text(
            textwrap.dedent(
                """
                from rustflow import flow, create_markdown_artifact

                @flow(name="m9-git-flow", namespace="m9")
                def git_pipeline(msg: str = "hello") -> str:
                    print(f"bare-stdout-from-git-flow:{msg}", flush=True)
                    create_markdown_artifact(f"pulled:{msg}", key="m9-git-art")
                    return msg
                """
            ),
            encoding="utf-8",
        )
        subprocess.run(["git", "init"], cwd=repo_dir, check=True, capture_output=True)
        subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo_dir, check=True)
        subprocess.run(["git", "config", "user.name", "Test"], cwd=repo_dir, check=True)
        subprocess.run(["git", "add", "."], cwd=repo_dir, check=True)
        subprocess.run(["git", "commit", "-m", "v1"], cwd=repo_dir, check=True, capture_output=True)
        sha = subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=repo_dir, text=True
        ).strip()

        # Deploy using relative entrypoint + pull_steps (do NOT pin local working_dir!).
        _, flow_resp = _http_json(
            "POST",
            f"{rustflow_server}/api/v1/flows",
            {"namespace": "m9", "name": "m9-git-flow"},
        )
        flow_id = flow_resp["flow"]["id"]
        _, pool_resp = _http_json(
            "POST",
            f"{rustflow_server}/api/v1/work-pools",
            {
                "name": "m9-pull-pool",
                "pool_type": "process",
                "base_job_template": {
                    "command": [sys.executable, "-m", "rustflow", "execute"],
                    "env": {"PYTHONUNBUFFERED": "1"},
                },
            },
        )
        pool_id = pool_resp["work_pool"]["id"]

        pull_steps = [
            git_clone_step(str(repo_dir), commit=sha),
            set_working_directory_step("flows"),
        ]
        st, dep_resp = _http_json(
            "POST",
            f"{rustflow_server}/api/v1/deployments",
            {
                "flow_id": flow_id,
                "work_pool_id": pool_id,
                "name": "m9-git-dep",
                "entrypoint": "git_flow.py:git_pipeline",
                "pull_steps": pull_steps,
                "parameters": {"msg": "pinned-v1"},
            },
        )
        assert st == 200, dep_resp
        dep = dep_resp["deployment"]
        assert dep["working_dir"] is None
        assert len(dep["pull_steps"]) == 2

        # Create a broken flow file to verify startup SyntaxError traceback reaches Run Logs.
        bad_file = tmp / "broken_flow.py"
        bad_file.write_text("def broken(:\n    pass\n", encoding="utf-8")
        _, bad_dep_resp = _http_json(
            "POST",
            f"{rustflow_server}/api/v1/deployments",
            {
                "flow_id": flow_id,
                "work_pool_id": pool_id,
                "name": "m9-broken-dep",
                "entrypoint": f"{bad_file}:broken",
            },
        )
        bad_dep_id = bad_dep_resp["deployment"]["id"]

        worker_env = os.environ.copy()
        worker_env["NO_PROXY"] = "127.0.0.1,localhost"
        worker_env["no_proxy"] = "127.0.0.1,localhost"
        worker_proc = subprocess.Popen(
            [
                _cli_bin(),
                "worker",
                "start",
                "--pool",
                "m9-pull-pool",
                "--name",
                "m9-worker",
                "--api-url",
                rustflow_server,
            ],
            env=worker_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            st, trig = _http_json(
                "POST",
                f"{rustflow_server}/api/v1/deployments/{dep['id']}/run",
                {},
            )
            assert st == 201
            run_id = trig["flow_run"]["id"]

            deadline = time.time() + 20.0
            detail = None
            while time.time() < deadline:
                _, detail = _http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{run_id}")
                if detail["flow_run"]["state_type"] in ("completed", "failed", "crashed", "cancelled"):
                    break
                time.sleep(0.1)
            assert detail is not None
            assert detail["flow_run"]["state_type"] == "completed", detail["flow_run"]
            assert any(
                a["key"] == "m9-git-art" and a["data"]["markdown"] == "pulled:pinned-v1"
                for a in detail["artifacts"]
            )
            # Worker log_forwarder flushes stdout over gRPC on a 100ms tick after child exit.
            log_deadline = time.time() + 5.0
            logs_resp = {"logs": []}
            while time.time() < log_deadline:
                _, logs_resp = _http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{run_id}/logs")
                if any(
                    l["logger_name"] == "worker.process"
                    and l["level"] == "INFO"
                    and "bare-stdout-from-git-flow:pinned-v1" in l["message"]
                    for l in logs_resp["logs"]
                ):
                    break
                time.sleep(0.1)
            assert any(
                l["logger_name"] == "worker.process"
                and l["level"] == "INFO"
                and "bare-stdout-from-git-flow:pinned-v1" in l["message"]
                for l in logs_resp["logs"]
            ), logs_resp["logs"]

            # SyntaxError startup crash must capture stderr traceback into logs before Crashed.
            st_b, trig_b = _http_json(
                "POST",
                f"{rustflow_server}/api/v1/deployments/{bad_dep_id}/run",
                {},
            )
            assert st_b == 201
            bad_run_id = trig_b["flow_run"]["id"]
            deadline = time.time() + 15.0
            bdetail = None
            while time.time() < deadline:
                _, bdetail = _http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{bad_run_id}")
                if bdetail["flow_run"]["state_type"] in ("completed", "failed", "crashed", "cancelled"):
                    break
                time.sleep(0.1)
            assert bdetail is not None
            assert bdetail["flow_run"]["state_type"] == "crashed", bdetail["flow_run"]
            _, bad_logs = _http_json("GET", f"{rustflow_server}/api/v1/flow-runs/{bad_run_id}/logs")
            assert any(
                l["logger_name"] == "worker.process"
                and l["level"] == "ERROR"
                and "SyntaxError" in l["message"]
                for l in bad_logs["logs"]
            ), bad_logs["logs"]
        finally:
            worker_proc.terminate()
            try:
                worker_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                worker_proc.kill()

        # HTTP zip archive pull step + Zip Slip path traversal guard.
        archive_dir = tmp / "www"
        archive_dir.mkdir()
        good_zip = archive_dir / "bundle.zip"
        with zipfile.ZipFile(good_zip, "w") as zf:
            zf.writestr(
                "pkg_flow.py",
                "from rustflow import flow\n@flow(name='m9-zip-flow', namespace='m9')\ndef zip_fn(x: int = 1) -> int:\n    return x + 40\n",
            )
        evil_zip = archive_dir / "evil.zip"
        with zipfile.ZipFile(evil_zip, "w") as zf:
            zf.writestr("../escape.py", "print('pwn')")

        class _QuietHandler(http.server.SimpleHTTPRequestHandler):
            def __init__(self, *args, **kwargs):
                super().__init__(*args, directory=str(archive_dir), **kwargs)

            def log_message(self, format, *args):
                pass

        httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _QuietHandler)
        port = httpd.server_address[1]
        t = threading.Thread(target=httpd.serve_forever, daemon=True)
        t.start()
        try:
            res = execute_entrypoint(
                "pkg_flow.py:zip_fn",
                parameters={"x": 2},
                pull_steps=[
                    http_archive_step(
                        f"http://127.0.0.1:{port}/bundle.zip",
                        allow_private_network=True,
                    )
                ],
                api_url=rustflow_server,
            )
            assert res == 42

            with pytest.raises(RustflowError, match="escapes target dir"):
                execute_entrypoint(
                    "escape.py:noop",
                    pull_steps=[
                        http_archive_step(
                            f"http://127.0.0.1:{port}/evil.zip",
                            allow_private_network=True,
                        )
                    ],
                    api_url=rustflow_server,
                )
        finally:
            httpd.shutdown()
            httpd.server_close()


