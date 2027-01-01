"""Optional real CLI and SDK dispatch measurement with verified task history."""

import os
import time

import pytest

from rustflow import DAG, flow, get_flow_context, task
from rustflow_test_support import http_json, recovery_server


@pytest.mark.skipif(not os.environ.get("RUSTFLOW_TEST_DAG_ITEMS"),
                    reason="set RUSTFLOW_TEST_DAG_ITEMS to opt into the scale check")
@pytest.mark.parametrize("postgres", [False, pytest.param(True, marks=pytest.mark.skipif(
    not os.environ.get("RUSTFLOW_TEST_RECOVERY_POSTGRES_URL"),
    reason="needs an isolated PostgreSQL database",
))], ids=["sqlite", "postgres"])
def test_dynamic_scale(tmp_path, postgres):
    n = int(os.environ["RUSTFLOW_TEST_DAG_ITEMS"])
    assert 1 <= n <= 100_000

    @task
    def emit():
        return list(range(n))

    @task
    def increment(i):
        return i + 1

    @task
    def subtotal(items):
        return sum(items)

    with recovery_server(tmp_path, postgres) as url:
        @flow(api_url=url, max_workers=16)
        def example():
            dag = DAG(max_in_flight=16)
            values = dag.add("values", emit)
            parts = dag.map("parts", increment, values)
            dag.reduce("sum", subtotal, parts, fan_in=16)
            return dag.run()["sum"], get_flow_context().flow_run_id

        start = time.perf_counter()
        result, run_id = example()
        elapsed = time.perf_counter() - start
        assert result == n * (n + 1) // 2
        width = n
        expected = 1 + n
        while True:
            width = (width + 15) // 16
            expected += width
            if width == 1:
                break
        tasks = http_json("GET", f"{url}/api/v1/flow-runs/{run_id}")[1]["task_runs"]
        assert len(tasks) == expected
        assert all(t["state_type"] == "completed" for t in tasks)
        backend = "postgres" if postgres else "sqlite"
        print(f"{backend} items={n} tasks={expected} duration_s={elapsed:.3f} "
              f"tasks_per_second={expected / elapsed:.2f}")
