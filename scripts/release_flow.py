"""Run in the isolated interpreter created by smoke_release.py."""

import json
import os
import py_compile
from datetime import datetime, timedelta
from pathlib import Path
import sys
import urllib.error
import urllib.request


def main() -> None:
    sys.path.insert(0, str(Path.cwd() / "sdk"))
    from rustflow import flow, get_task_context, task

    attempts = []

    @task(name="retry-once", retries=1, retry_delay_seconds=0.01)
    def double(value: int) -> int:
        attempts.append(get_task_context().attempt)
        if len(attempts) == 1:
            raise RuntimeError("expected failure on first attempt")
        return value * 2

    @flow(name="release-smoke", namespace="ci", api_url=sys.argv[1])
    def sample() -> int:
        return double(21)

    result = sample()
    if result != 42 or attempts != [1, 2]:
        raise SystemExit(f"incorrect SDK result {result}, attempts {attempts}")

    # Keep --version usable for packages predating bare decorators and DAG draining.
    version = tuple(map(int, sys.argv[2].split("-")[0].split(".")))
    if version < (0, 1, 3):
        return

    @task
    async def increment(value: int) -> int:
        return value + 1

    @flow(name="release-graph", namespace="ci", api_url=sys.argv[1], max_workers=1)
    def graph():
        # The flow must finish the entire dependency chain before returning.
        return increment.submit(double.submit(20))

    last = graph()
    if not last.done() or last.result(timeout=2) != 41 or attempts != [1, 2, 1]:
        raise SystemExit(f"submitted task chain did not finish correctly, attempts {attempts}")

    if version < (0, 2, 0):
        return

    endpoint = sys.argv[1]
    observed = []

    if version >= (0, 7, 6):
        from rustflow import CheckpointConflict, DurableExecution

        state = DurableExecution("release-smoke", version="1", api_url=endpoint)
        calls = []

        def once(n):
            calls.append(n)
            return {"fraction": n / 107}

        for _ in range(2):
            if state.run("step", once, 12) != {"fraction": 12 / 107}:
                raise SystemExit("durable step result changed")
        if calls != [12]:
            raise SystemExit("committed step ran twice")
        try:
            state.checkpoints.save("step", None)
        except CheckpointConflict:
            pass
        else:
            raise SystemExit("unconditional replacement of a committed step")

    if version >= (0, 8, 6):
        from rustflow import DAG

        @task
        def fail_if_selected(n):
            raise RuntimeError("unselected branch ran")

        @task
        def subtotal(values):
            return sum(values)

        @flow(namespace="ci")
        def child(value):
            return value * 2

        @flow(name="release-dag", namespace="ci", api_url=endpoint, max_workers=1)
        def dynamic():
            dag = DAG(durable=DurableExecution("release-dag", version="1"))
            start = dag.branch("choose", True, increment, fail_if_selected, 0)
            stop = dag.loop("loop", start, increment, while_=lambda x: x < 3, max_iterations=2)
            tasks = dag.map("parts", increment, [stop, 4])
            total = dag.reduce("sum", subtotal, tasks)
            dag.subflow("double", child, total)
            return dag.run()["double"], len(dag.reused_steps)

        if dynamic() != (18, 0) or dynamic() != (18, 7):
            raise SystemExit("DAG execution or replay failed")

    if version >= (0, 9, 6):
        from rustflow import RustflowError, WaitConflict, Waits

        inbox = Waits("release-waits", version="1", api_url=endpoint)
        inbox.sleep("now", 0)
        inbox.open_signal("ready", timeout=60)
        for _ in range(2):
            inbox.send_signal("ready", {"n": 42}, request_id="event-1")
        if inbox.wait_signal("ready", timeout=60) != {"n": 42}:
            raise SystemExit("signal replay changed the committed value")
        try:
            inbox.send_signal("ready", None, request_id="event-2")
        except WaitConflict:
            pass
        else:
            raise SystemExit("signal replaced a committed outcome")
        inbox.request_approval("review", "Continue?")
        try:
            inbox.decide("review", approve=True, request_id="open")
        except RustflowError as exc:
            if "403" not in str(exc):
                raise
        else:
            raise SystemExit("anonymous approval succeeded")

    if version >= (0, 10, 6):
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(endpoint + "/api/v1/waits/summary", timeout=5) as response:
            summary = json.load(response)
        if summary["approvals"] != 1 or summary["signals"] or summary["timers"]:
            raise SystemExit("wait backlog includes expired or resolved entries")
        with opener.open(endpoint + "/metrics", timeout=5) as response:
            metrics = response.read().decode("utf-8").splitlines()
        for sample in (
            'rustflow_collector_up{collector="waits"} 1',
            'rustflow_collector_up{collector="delivery"} 1',
            'rustflow_wait_pending{kind="approval"} 1',
            'rustflow_wait_wake_runs{status="blocked"} 0',
            'rustflow_wait_wake_failures_total 0',
        ):
            if sample not in metrics:
                raise SystemExit(f"missing wait metric {sample}")
        if not any(line.startswith("rustflow_wait_wake_last_scan_timestamp_seconds ")
                   and int(line.split()[-1]) > 0 for line in metrics):
            raise SystemExit("background wait scanner did not report progress")
        if any("release-waits" in line or "Continue?" in line for line in metrics):
            raise SystemExit("private wait content in metrics")

    @flow(name="release-serve", namespace="ci", api_url=endpoint)
    def served(label: str):
        observed.append(label)

    def request(path, payload=None, field="flow_run"):
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        req = urllib.request.Request(
            endpoint + "/api/v1/" + path, data=data, headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=5) as resp:
            result = json.load(resp)
            return result if field is None else result[field]

    settings = dict(work_pool="shared", entrypoint="release_flow.py:served")
    if version >= (0, 2, 3):
        identity = {"name": "release-serve", "namespace": "ci"}
        original = request("flows", {**identity, "labels": {"team": "ops"}}, "flow")
    run_ids = []
    for name in ("other", "target"):
        deployment = served.deploy(name, **settings)
        run = request(f"deployments/{deployment['id']}/run", {"parameters": {"label": name}})
        run_ids.append(run["id"])
    served.serve("target", max_runs=1, poll_interval=0.05, **settings)
    states = [request(f"flow-runs/{run_id}")["state_type"] for run_id in run_ids]
    if observed != ["target"] or states != ["scheduled", "completed"]:
        raise SystemExit(f"shared pool delivered the wrong run: {observed}, states {states}")

    if version >= (0, 2, 3):
        served("direct")
        stored = request("flows", field="flows")
        if original not in stored or original["labels"] != {"team": "ops"}:
            raise SystemExit("registering or running a flow overwrote its metadata")
        if request("flows", {**identity, "labels": {}}, "flow")["labels"] != {}:
            raise SystemExit("explicitly clearing flow labels failed")

    if version < (0, 2, 2):
        return

    from rustflow import execute_entrypoint

    rule = "FREQ=DAILY;BYHOUR=9;BYMINUTE=0;BYSECOND=0"
    dep = served.deploy("daily", rrule=rule, paused=True, **settings)
    if dep["schedule"]["kind"] != "rrule" or dep["schedule"]["rrule"] != rule:
        raise SystemExit("the installed SDK and CLI disagree on RRULE format")

    if version >= (0, 2, 4):
        # Check the installed server, including the time-zone data in each platform build.
        def preview(rule, zone):
            payload = {
                "schedules": [{"kind": "rrule", "rrule": rule, "timezone": zone}],
                "default_anchor": "2020-01-01T00:05:07Z",
                "count": 3,
            }
            times = request("schedules/preview", payload, "occurrences")
            return [datetime.fromisoformat(ts) for ts in times]

        for zone in ("UTC", "Asia/Shanghai"):
            times = preview("FREQ=MINUTELY;INTERVAL=15", zone)
            if (len(times) != 3 or (times[0].minute % 15, times[0].second) != (5, 7)
                    or times != [times[0] + timedelta(minutes=15 * n) for n in range(3)]):
                raise SystemExit(f"incorrect long-running {zone} schedule: {times}")
        if preview("FREQ=DAILY;COUNT=2", "UTC"):
            raise SystemExit("preview restarted an expired recurrence")

        invalid = {
            "flow_id": dep["flow_id"], "name": dep["name"], "paused": False,
            "schedules": [{"kind": "interval", "seconds": 0}],
        }
        try:
            request("deployments", invalid, "deployment")
        except urllib.error.HTTPError as exc:
            if exc.code != 400:
                raise
        else:
            raise SystemExit("an invalid schedule was activated")
        saved = next(d for d in request("deployments", field="deployments") if d["id"] == dep["id"])
        if not saved["paused"] or saved["version"] != dep["version"] or saved["schedule"] != dep["schedule"]:
            raise SystemExit("invalid schedule activation overwrote an existing deployment")

    if version >= (0, 2, 5):
        owner = request("work-pools", {
            "name": "ops+batch", "pool_type": "docker", "paused": True,
            "base_job_template": {"image": "operator:1"},
        }, "work_pool")
        resolved = request("work-pools", {
            "name": "ops+batch", "pool_type": "process", "if_not_exists": True,
        }, "work_pool")
        if resolved != owner or request("work-pools?name=ops%2Bbatch", field="work_pools") != [owner]:
            raise SystemExit("pool lookup or conditional registration changed operator settings")
        queues = f"work-pools/{owner['id']}/queues"
        queue = request(queues, {
            "name": "batch", "paused": True, "priority": 7, "concurrency_limit": 2,
        }, "work_queue")
        routed = served.deploy(
            "routed", work_pool="ops+batch", work_queue=" batch ", entrypoint=settings["entrypoint"],
        )
        if (routed["work_queue_id"] != queue["id"]
                or request(queues, field="work_queues") != [queue]):
            raise SystemExit("deploying a flow reset queue settings")
        try:
            request(f"deployments/{routed['id']}/run", {"parameters": []})
        except urllib.error.HTTPError as exc:
            if exc.code != 400:
                raise
        else:
            raise SystemExit("an invalid run was scheduled")

    if version >= (0, 3, 1):
        # The preview must not cap totals or include job templates.
        for i in range(5):
            request("work-pools", {"name": f"test-{i}", "pool_type": "process"}, "work_pool")
        pools = request("work-pools", field="work_pools")
        overview = request("overview", field=None)
        if (overview["work_pool_count"] != len(pools)
                or [p["id"] for p in overview["work_pools"]] != [p["id"] for p in pools[:5]]
                or any("base_job_template" in p for p in overview["work_pools"])):
            raise SystemExit("overview lost pools or included job templates")
        page = request("work-pools?summary=true&limit=2&offset=5", field="work_pools")
        expected = [{k: p[k] for k in ("id", "name", "pool_type", "paused")} for p in pools[5:7]]
        if len(page) != 2 or page != expected:
            raise SystemExit("work pool summary pagination differs from the full list")

    if version >= (0, 3, 0):
        from io import BytesIO
        from zipfile import ZipFile
        from rustflow import RustflowError, execute_pull_steps, http_archive_step, s3_pull_step

        buf = BytesIO()
        with ZipFile(buf, "w") as archive:
            archive.writestr("job.py", b"pass")
            archive.writestr("settings.json", b"{}")
        data = buf.getvalue()
        steps = [
            http_archive_step("https://example.org/src.zip", max_bytes=1024, max_files=10),
            s3_pull_step(bucket="example", prefix="src.zip", max_bytes=len(data), max_files=2),
        ]
        limited = served.deploy("limited", paused=True, pull_steps=steps, **settings)
        saved = next(d for d in request("deployments", field="deployments") if d["id"] == limited["id"])
        for expected, actual in zip(steps, saved["pull_steps"], strict=True):
            if not expected.items() <= actual.items():
                raise SystemExit("deployment lost its pull limits")

        class Objects:
            def get_object(self, **kwargs):
                return {"Body": BytesIO(data)}

        step = saved["pull_steps"][1]
        out = execute_pull_steps([step], base_dir=Path("exact"), s3_client=Objects())
        if (out / "job.py").read_bytes() != b"pass":
            raise SystemExit("archive at the exact byte and file limits failed")
        for key in ("max_bytes", "max_files"):
            try:
                execute_pull_steps([{**step, key: step[key] - 1}], base_dir=Path(key), s3_client=Objects())
            except RustflowError as exc:
                if "maximum" not in str(exc):
                    raise
            else:
                raise SystemExit(f"runner ignored {key}")

    # Two deployments use identical module names. A long-lived interpreter
    # must load the current directory's code and bind positional parameters.
    cwd, paths = Path.cwd(), sys.path[:]
    for label in ("north", "south"):
        root = cwd / label
        root.mkdir()
        helper = root / "rf_support.py"
        if version >= (0, 2, 5):
            # Deliberately install an outdated cache with a matching size and timestamp.
            stamp = 1_711_134_000
            helper.write_text("LABEL = 'stale'\n", encoding="utf-8")
            os.utime(helper, (stamp, stamp))
            py_compile.compile(str(helper), doraise=True, invalidation_mode=py_compile.PycInvalidationMode.TIMESTAMP)
        helper.write_text(f"LABEL = {label!r}\n", encoding="utf-8")
        if version >= (0, 2, 5):
            os.utime(helper, (stamp, stamp))
        (root / "jobs.py").write_text(
            "from rustflow import flow, get_flow_context\n"
            "class Jobs:\n"
            "    @staticmethod\n"
            "    @flow\n"
            "    def run(seed, /, *tags):\n"
            "        from rf_support import LABEL\n"
            "        return get_flow_context().flow_run_id, LABEL, seed, tags\n",
            encoding="utf-8",
        )
        params = {"seed": 0, "tags": ["a", "b"]}
        run_id, source, seed, tags = execute_entrypoint(
            "jobs:Jobs.run", params, working_dir=str(root), api_url=endpoint,
        )
        if (source, seed, tags) != (label, 0, ("a", "b")):
            raise SystemExit(f"incorrect entrypoint source or arguments for {label}")
        if request(f"flow-runs/{run_id}")["parameters"] != params:
            raise SystemExit("flow history did not preserve entrypoint parameters")
        if Path.cwd() != cwd or sys.path != paths or "rf_support" in sys.modules:
            raise SystemExit(f"runner retained deployment state for {label}")


if __name__ == "__main__":
    main()
