"""Observe two real PostgreSQL scheduler replicas, then kill one without cleanup."""
from contextlib import ExitStack
import sys
import time

from isolated_server import Sandbox
from test_delivery_recovery import eventually


def exercise(binary, stack):
    db = Sandbox(stack)
    db.migrate(binary)
    settings = dict(RUSTFLOW_SCHEDULER__SHARDING="true",
                    RUSTFLOW_SCHEDULER__POLL_INTERVAL_SECS="1",
                    RUSTFLOW_SCHEDULER__LOOKAHEAD_SECS="60")
    stack.enter_context(db.server(binary, role="all", **settings))
    members = lambda: int(db.sql("SELECT count(*) FROM scheduler_members"))
    eventually("first heartbeat", lambda: members() == 1)
    other = stack.enter_context(ExitStack())
    other.enter_context(db.server(binary, role="all", **settings))
    eventually("both schedulers", lambda: members() == 2)
    time.sleep(1.5)

    def insert(start):
        db.sql(f"""
          INSERT INTO deployments(id, flow_id, name, schedule, created_at, updated_at)
          SELECT lpad(to_hex(i),32,'0')::uuid, f.id, 'schedule-'||i,
                 jsonb_build_object('kind','interval','seconds',86400,
                                    'anchor_time',now()+interval '25 seconds'),now(),now()
          FROM flows f CROSS JOIN generate_series({start},{start+39}) i""")

    def counts():
        return db.sql("""SELECT count(*),count(DISTINCT deployment_id),
                         count(DISTINCT idempotency_key) FROM flow_runs""")

    db.sql("INSERT INTO flows(id,namespace,name,created_at,updated_at) VALUES(gen_random_uuid(),'ha','daily',now(),now())")
    insert(1)
    eventually("40 unique runs with both members", lambda: counts() == "40|40|40")
    other.close()
    start = time.monotonic()
    insert(41)
    eventually("survivor continues own shard before expiry", lambda: counts() == "60|60|60", timeout=5)
    eventually("survivor picks up lost shard without edits", lambda: members() == 1 and counts() == "80|80|80")
    print(f"Takeover including polling {time.monotonic()-start:.2f}s")
    stack.enter_context(db.server(binary, role="all", **settings))
    eventually("replacement joined", lambda: members() == 2)
    time.sleep(2)
    assert counts() == "80|80|80", counts()
    print("PASS no duplicates after rebalancing")


if __name__ == "__main__":
    if not __debug__ or len(sys.argv) != 2:
        raise SystemExit("Usage: python scripts/test_scheduler_failover.py <rustflow>")
    with ExitStack() as resources:
        exercise(sys.argv[1], resources)
