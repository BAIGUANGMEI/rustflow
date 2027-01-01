"""Timed webhook-to-Worker soak. Only disposable loopback services are accepted."""
import argparse
from contextlib import ExitStack
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import secrets
import subprocess
import sys
import time
from urllib.request import Request
from uuid import UUID

from isolated_server import Sandbox
from test_delivery_recovery import container, eventually, opener, stop

FLOW = """import sys
sys.path.insert(0,sys.argv[1])
from rustflow import flow,task
@task
def double(value):
    return value*2
@flow(name="probe",namespace="soak")
def probe():
    return double(21)
assert probe()==42
print("probe-ok",flush=True)
"""


def setup(args, stack):
    db = Sandbox(stack)
    _, address = container(stack, "redis:7-alpine", 6379)
    db.env.update(RUSTFLOW_MESSAGING__BACKEND="redis", RUSTFLOW_MESSAGING__URL=f"redis://{address}/",
                  RUSTFLOW_MESSAGING__STREAM_PREFIX="soak")
    folder = Path(db.folder)
    admin, operator = secrets.token_hex(32), secrets.token_hex(32)
    config = folder/"server.toml"
    config.write_text(f"""[server]
require_auth=true
api_keys=["{admin}"]
[[server.scoped_keys]]
name="worker"
key="{operator}"
role="operator"
workspace="default"
""", encoding="utf8")
    subprocess.run([sys.executable, "-I", "-m", "pip", "--isolated", "install", "--no-index", "--no-deps",
                    "--target", str(folder/"sdk"), str(args.wheel.resolve(strict=True))],
                   check=True, timeout=90, cwd=folder, env=db.env)
    binary = str(args.binary.resolve(strict=True))
    host = stack.enter_context(db.server(binary, role="all", config=config))

    def api(path, body=None, key=None):
        headers = {"Authorization": "Bearer "+admin, "Content-Type": "application/json"}
        if key:
            headers["Idempotency-Key"] = key
        req = Request(host+path, data=json.dumps(body).encode() if body is not None else None, headers=headers)
        with opener.open(req, timeout=8) as res:
            assert res.status == (202 if key else 200)
            return json.load(res)

    probe = folder/"probe.py"
    probe.write_text(FLOW, encoding="utf8")
    command = [sys.executable, "-I", "-S", str(probe), str(folder/"sdk")]
    flow = api("/api/v1/flows", {"name": "probe", "namespace": "soak"})["flow"]
    pool = api("/api/v1/work-pools", {"name": "soak", "pool_type": "process",
                                     "base_job_template": {"command": command}})["work_pool"]
    dep = api("/api/v1/deployments", {"flow_id": flow["id"], "work_pool_id": pool["id"],
                                      "name": "soak", "paused": False})["deployment"]
    rule = api("/api/v1/automations", {
        "name": "soak", "enabled": True,
        "trigger": {"kind": "reactive", "event_name_prefix": "rustflow.webhook.soak",
                    "threshold": 1, "within_ms": 60000},
        "actions": [{"kind": "trigger_deployment", "deployment_id": dep["id"]}]
    })["automation"]
    worker = subprocess.Popen([binary, "worker", "start", "--pool", "soak", "--name", "probe",
                               "--max-concurrent", "1", "--api-url", host],
                              env={**db.env, "RUSTFLOW_API_KEY": operator}, cwd=folder,
                              stdout=subprocess.DEVNULL)
    stack.callback(stop, worker)
    eventually("Worker registration", lambda: db.sql("SELECT count(*) FROM workers WHERE status='online'") == "1")
    return db, worker, api, UUID(rule["id"])


def verify(db, total):
    counts = db.sql("""SELECT
      (SELECT count(*) FROM webhook_keys),
      (SELECT count(*) FROM events WHERE resource_kind='webhook'),
      (SELECT count(*) FROM flow_runs),
      (SELECT count(DISTINCT idempotency_key) FROM flow_runs WHERE state_type='completed'),
      (SELECT count(*) FROM task_runs),
      (SELECT count(DISTINCT flow_run_id) FROM task_runs WHERE state_type='completed'),
      (SELECT count(*) FROM logs WHERE message='probe-ok'),
      (SELECT count(*) FROM delivery_jobs)""")
    assert list(map(int, counts.split("|"))) == [total]*7+[0], counts


def exercise(args, stack, checkpoint):
    db, worker, api, rule = setup(args, stack)
    start = previous = last_report = time.monotonic()
    latencies = []
    max_gap = 0.0
    started = datetime.now(timezone.utc).isoformat()
    while True:
        tick = time.monotonic()
        max_gap = max(max_gap, tick-previous)
        if max_gap > args.interval+35:
            raise RuntimeError(f"workload stalled for {max_gap:.1f}s")
        previous = tick
        assert worker.poll() is None and api("/readyz")["status"] == "ready"
        key = f"soak-{len(latencies)}"
        event = UUID(api("/webhooks/soak", {"order": key}, key)["event"]["id"])
        assert UUID(api("/webhooks/soak", {"order": key}, key)["event"]["id"]) == event
        while True:
            state = db.sql(f"""SELECT f.state_type,
                EXISTS(SELECT 1 FROM task_runs t WHERE t.flow_run_id=f.id AND t.state_type='completed'),
                EXISTS(SELECT 1 FROM logs l WHERE l.flow_run_id=f.id AND l.message='probe-ok'),
                NOT EXISTS(SELECT 1 FROM delivery_jobs)
                FROM flow_runs f WHERE idempotency_key='rf:action:{rule}:{event}:0'""")
            if state == "completed|t|t|t":
                break
            if time.monotonic()-tick >= 30 or state.startswith(("crashed", "failed", "cancelled")):
                raise RuntimeError(f"unconfirmed {key}, run/task/log/drain={state!r}")
            time.sleep(0.25)
        now = time.monotonic()
        latencies.append(now-tick)
        done = now-start >= args.seconds
        if len(latencies) == 1 or now-last_report >= min(600, args.seconds/5) or done:
            verify(db, len(latencies))
            ordered = sorted(latencies)
            report = {"started": started, "checked": datetime.now(timezone.utc).isoformat(),
                      "elapsed_s": round(now-start, 3), "target_s": args.seconds, "interval_s": args.interval,
                      "max_gap_s": round(max_gap, 3), "keys": len(ordered), "requests": 2*len(ordered),
                      "complete": done, **{f"p{p}_s": round(ordered[math.ceil(len(ordered)*p/100)-1], 3)
                                           for p in (50, 95, 99)}}
            print(json.dumps(report), file=checkpoint, flush=True)
            print(json.dumps(report), flush=True)
            last_report = now
        if done:
            return
        time.sleep(max(0, min(tick+args.interval, start+args.seconds)-time.monotonic()))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--seconds", type=int, default=72*3600)
    parser.add_argument("--interval", type=int, default=10)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not __debug__ or args.seconds < 1 or not 1 <= args.interval <= 60:
        parser.error("enable assertions, use positive seconds and a 1..60 s interval")
    with args.output.open("x", encoding="utf8") as checkpoint, ExitStack() as stack:
        exercise(args, stack, checkpoint)
