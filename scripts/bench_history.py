"""Time and verify paginated history reads before and after an in-place upgrade."""
import argparse
from contextlib import ExitStack
import json
import math
from pathlib import Path
import time
from uuid import UUID

from isolated_server import Sandbox
from test_delivery_recovery import api


def seed(db, n):
    # Consecutive groups of ten share timestamps to exercise the stable ID tie break.
    db.sql(f"""
        INSERT INTO flows(id,namespace,name,created_at,updated_at)
        SELECT lpad(to_hex(i),32,'0')::uuid, 'history', 'flow-'||i, now(), now()
        FROM generate_series(1,1000) i;
        INSERT INTO deployments(id,flow_id,name,created_at,updated_at)
        SELECT id,id,'daily',now(),now() FROM flows;
        INSERT INTO flow_runs(id,flow_id,deployment_id,name,state_type,state_name,
                              start_time,end_time,created_at,updated_at)
        SELECT lpad(to_hex(i),32,'0')::uuid,flow,flow,'run-'||i,st,initcap(st),
               t,t+interval '1 second',t,t+interval '1 second'
        FROM (SELECT i,lpad(to_hex(1+(i-1)%1000),32,'0')::uuid flow,
                     CASE WHEN i%101=0 THEN 'failed' ELSE 'completed' END st,
                     timestamptz '2024-01-01 UTC' + ((i-1)/10)*interval '1 second' t
              FROM generate_series(1,{n}) i) src;
        ANALYZE flow_runs;
    """)
    if int(db.sql("SELECT count(*) FROM flow_runs")) != n:
        raise RuntimeError("incomplete fixture")


def measure(host, n, repeats):
    cases = [
        ("recent", "", range(n, 0, -1)),
        ("offset", f"offset={n//2+3}", range(n-n//2-3, 0, -1)),
        ("failed", "state_type=failed", range(n//101*101, 0, -101)),
        ("deployment", f"deployment_id={UUID(int=1)}", range((n-1)//1000*1000+1, 0, -1000)),
        ("active", "phase=active", range(0)),
    ]
    results = {}
    for name, query, ids in cases:
        times = []
        for attempt in range(repeats+1):
            start = time.perf_counter()
            runs = api(host, "/api/v1/flow-runs?limit=50" + ("&" + query if query else ""))["flow_runs"]
            elapsed = (time.perf_counter()-start)*1000
            if [UUID(r["id"]).int for r in runs] != list(ids[:50]):
                raise ValueError(f"incorrect order, page or count for {name}")
            if attempt:
                times.append(elapsed)
        ordered = sorted(times)
        results[name] = {f"p{p}_ms": round(ordered[math.ceil(repeats*p/100)-1], 3)
                         for p in [50, 95, 99]}
        print(name, results[name], flush=True)
        results[name]["samples_ms"] = times
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--before", type=Path, help="older CLI to create and measure the same database")
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--repeat", type=int, default=30)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not __debug__ or not (1000 <= args.rows <= 10_000_000 and 1 <= args.repeat <= 1000):
        parser.error("use 1000..10000000 rows and 1..1000 repeats with assertions enabled")
    report = {"rows": args.rows, "repeat": args.repeat}
    with ExitStack() as stack:
        db = Sandbox(stack)
        db.migrate(args.before or args.binary)
        seed(db, args.rows)
        for label, binary in [("before", args.before), ("current", args.binary)]:
            if not binary:
                continue
            if label == "current" and args.before:
                db.migrate(binary)
            with db.server(binary) as host:
                report[label] = measure(host, args.rows, args.repeat)
            report[label]["table_bytes"] = int(db.sql("SELECT pg_total_relation_size('flow_runs')"))
            args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf8")


if __name__ == "__main__":
    main()
