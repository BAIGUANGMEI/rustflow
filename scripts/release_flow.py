"""Run in the isolated interpreter created by smoke_release.py."""

import json
from pathlib import Path
import sys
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

    @flow(name="release-serve", namespace="ci", api_url=endpoint)
    def served(label: str):
        observed.append(label)

    def request(path, payload=None):
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        req = urllib.request.Request(
            endpoint + "/api/v1/" + path, data=data, headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=5) as resp:
            return json.load(resp)["flow_run"]

    settings = dict(work_pool="shared", entrypoint="release_flow.py:served")
    run_ids = []
    for name in ("other", "target"):
        deployment = served.deploy(name, **settings)
        run = request(f"deployments/{deployment['id']}/run", {"parameters": {"label": name}})
        run_ids.append(run["id"])
    served.serve("target", max_runs=1, poll_interval=0.05, **settings)
    states = [request(f"flow-runs/{run_id}")["state_type"] for run_id in run_ids]
    if observed != ["target"] or states != ["scheduled", "completed"]:
        raise SystemExit(f"shared pool delivered the wrong run: {observed}, states {states}")


if __name__ == "__main__":
    main()
