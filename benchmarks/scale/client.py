"""Closed-loop load generator. Emit only complete waves and fail on any bad run."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import os
import sys
import time

from engines import CLIENTS
from stages import STEPS, pipeline
import workloads as w

COUNTS = {1: 20, 4: 76, 16: 240}
RECORDS = 1000
POLL = 0.1


def parameters(batch):
    raw = w.step_ingest(batch, RECORDS)
    digest = w.step_publish(w.step_aggregate(w.step_enrich(w.step_validate(raw))))["digest"]
    return dict(batch=batch, records=RECORDS, expected=digest)


def execute(service, params):
    start = time.perf_counter()
    if service is None:
        pipeline(STEPS, **params)
        return params["batch"], [params["batch"], None, round((time.perf_counter() - start) * 1000, 6)]
    run = service.submit(params)
    submitted = time.perf_counter()
    while time.perf_counter() - start < 300:
        time.sleep(POLL)
        status = service.status(run)
        if status in ("success", "completed"):
            end = time.perf_counter()
            return run, [params["batch"], round((submitted - start) * 1000, 4), round((end - start) * 1000, 4)]
        if status in ("crashed", "cancelled", "canceled", "failure", "failed", "aborted", "error"):
            raise RuntimeError(f"run {run} {status}, batch {params['batch']}")
    raise TimeoutError(f"run {run}, last state {status}")


def main(engine, smoke):
    service = CLIENTS[engine]() if engine != "python" else None
    if service:
        service.setup()
    print("Ready", engine, file=sys.stderr, flush=True)
    seen = set()
    for i in [1, 2]:
        run, _ = execute(service, parameters(i))
        if not run or run in seen:
            raise RuntimeError("missing or duplicate warm-up ID")
        seen.add(run)
    print("Warm-up complete", file=sys.stderr, flush=True)
    levels = list(COUNTS) if service else [1]
    for rep in range(1 if smoke else 3):
        for c in levels[rep:] + levels[:rep]:
            # The serial Python reference processes the union of exactly the same batches.
            params = [parameters(10000 * (rep + 1) + level * 100 + n)
                      for level in ([c] if service else COUNTS)
                      for n in range(level if smoke else COUNTS[level])]
            with ThreadPoolExecutor(max_workers=c) as pool:
                stamp = datetime.now(timezone.utc).isoformat()
                start = time.perf_counter()
                pairs = list(pool.map(lambda item: execute(service, item), params))
                seconds = time.perf_counter() - start
            for run, _ in pairs:
                if not run or run in seen:
                    raise RuntimeError("missing or duplicate run ID")
                seen.add(run)
            row = {"engine": engine, "started": stamp, "trial": rep+1, "clients": c, "records": RECORDS,
                   "elapsed_s": round(seconds, 6), "poll_s": POLL if service else None,
                   "samples": [sample for _, sample in pairs]}
            print(json.dumps(row, separators=(",", ":")), flush=True)


if __name__ == "__main__":
    main(os.environ["ENGINE"], "--smoke" in sys.argv)
