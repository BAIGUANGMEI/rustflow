"""Exercise independent gRPC workers, real claims, heartbeats and graceful drain."""
import argparse
from contextlib import ExitStack
import json
from pathlib import Path
import subprocess
import tempfile
import time

from isolated_server import Sandbox
from test_delivery_recovery import eventually, stop


def exercise(args, stack):
    db = Sandbox(stack)
    db.migrate(args.binary)
    db.sql("""
        INSERT INTO flows(id,namespace,name,created_at,updated_at)
        VALUES (gen_random_uuid(),'bench','fleet',now(),now());
        INSERT INTO work_pools(id,name,pool_type,base_job_template,created_at,updated_at)
        VALUES (gen_random_uuid(),'fleet','process','{"command":["probe"]}',now(),now());
    """)
    host = stack.enter_context(db.server(args.binary))
    processes = []
    logs = []
    n = args.workers
    start = time.monotonic()
    for first in range(0, n, 250):
        log = stack.enter_context(tempfile.TemporaryFile())
        logs.append(log)
        worker = subprocess.Popen([str(args.fleet.resolve(strict=True)), host.rsplit(":", 1)[1],
                                   str(first), str(min(n-first, 250))], env=db.env, cwd=db.folder,
                                  stdin=subprocess.PIPE, stdout=log)
        processes.append(worker)
        stack.callback(stop, worker)

    def online():
        assert all(p.poll() is None for p in processes)
        return int(db.sql("SELECT count(DISTINCT session_id) FROM workers WHERE status='online'")) == n

    eventually(f"{n} distinct worker sessions", online, timeout=120)
    report = {"workers": n, "processes": len(processes), "register_s": time.monotonic()-start}
    time.sleep(4)

    def commits():
        return int(db.sql("SELECT xact_commit FROM pg_stat_database WHERE datname=current_database()"))

    initial = commits()
    idle = time.monotonic()
    time.sleep(10)
    report["idle_commits_per_s"] = (commits()-initial)/(time.monotonic()-idle)
    assert online()
    print(report, flush=True)
    # Insert remotely, without any in-process WorkNotifyHub hint.
    begin = time.monotonic()
    db.sql(f"""INSERT INTO flow_runs(id, flow_id, work_pool_id, name, state_type, state_name,
                                     scheduled_start_time, created_at, updated_at)
               SELECT gen_random_uuid(), f.id, p.id, 'job-'||i, 'scheduled', 'Scheduled',
                      now(), now(), now() FROM flows f, work_pools p, generate_series(1,{n}) i""")
    eventually("one pending run per worker", lambda: int(db.sql("""
        SELECT count(DISTINCT f.worker_id) FROM flow_runs f JOIN workers w ON f.worker_id=w.id
        AND f.worker_session_id=w.session_id WHERE f.state_type='pending'""")) == n, timeout=120)
    report["claim_s"] = time.monotonic()-begin
    # All jobs stay assigned until released. Intentional failures must be reported exactly once.
    for process in processes:
        process.stdin.write(b"release\n")
        process.stdin.flush()
    eventually("all synthetic failures recorded", lambda: int(db.sql(
        "SELECT count(*) FROM flow_runs WHERE state_type='crashed'")) == n, timeout=120)
    report["finish_s"] = time.monotonic()-begin
    for process in processes:
        process.stdin.close()
    for process in processes:
        assert process.wait(timeout=60) == 0
    launched = []
    for log in logs:
        log.seek(0)
        launched.extend(log.read().decode().splitlines())
    expected = db.sql("SELECT 'started '||id FROM flow_runs ORDER BY id").splitlines()
    assert len(launched) == n and sorted(launched) == expected
    assert int(db.sql("SELECT count(*) FROM workers WHERE status='offline'")) == n
    report["verified_launches"] = len(launched)
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("fleet", type=Path)
    parser.add_argument("--workers", type=int, default=1000)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not __debug__ or not 1 <= args.workers <= 1000:
        parser.error("enable assertions and use 1..1000 workers")
    with ExitStack() as stack:
        result = exercise(args, stack)
    print(result)
    args.output.write_text(json.dumps(result, indent=2)+"\n", encoding="utf8")
