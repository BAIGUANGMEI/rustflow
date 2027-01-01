"""Fault-test a local rustflow CLI against private, disposable Docker containers.

Requires postgres:17-alpine, redis:7-alpine and nats:2-alpine in the local cache.
No application database, broker or server URL is accepted from the environment.
"""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
import json
import os
from pathlib import Path
import re
import secrets
import socket
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.request import ProxyHandler, Request, build_opener


opener = build_opener(ProxyHandler({}))


def eventually(description, probe, timeout=20):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if probe():
            print("PASS", description, flush=True)
            return
        time.sleep(0.15)
    raise AssertionError(description)


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True, timeout=45).strip()


def container(stack, image, port, options=(), args=()):
    cid = docker("run", "-d", "--rm", "--pull=never", "-p", f"127.0.0.1::{port}",
                 *options, image, *args)
    assert re.fullmatch("[0-9a-f]{64}", cid)
    stack.callback(docker, "stop", "-t", "3", cid)
    address = docker("port", cid, f"{port}/tcp")
    assert re.fullmatch(r"127\.0\.0\.1:\d+", address)
    return cid, address


@contextmanager
def paused(cid):
    docker("pause", cid)
    try:
        yield
    finally:
        docker("unpause", cid)


def api(host, path, data=None, key=None, expected=200):
    headers = {"Content-Type": "application/json"}
    if key:
        headers["Idempotency-Key"] = key
    request = Request(host + path, headers=headers,
                      data=json.dumps(data).encode() if data is not None else None)
    try:
        response = opener.open(request, timeout=8)
    except HTTPError as exc:
        response = exc
    with response:
        body = response.read()
        assert response.status == expected, (path, response.status, body[:250])
        return json.loads(body)


def stop(process):
    if process.poll() is None:
        process.kill()
        process.wait(timeout=10)


def exercise(binary, stack):
    password = secrets.token_hex(16)
    pg, database = container(stack, "postgres:17-alpine", 5432,
                             ["-e", "POSTGRES_PASSWORD=" + password])
    redis, cache = container(stack, "redis:7-alpine", 6379)
    nats, stream = container(stack, "nats:2-alpine", 4222, args=["-js", "-m", "8222"])
    folder = stack.enter_context(tempfile.TemporaryDirectory())
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith("RUSTFLOW_")}
    env.update(RUSTFLOW_STORAGE__BACKEND="postgres",
               RUSTFLOW_STORAGE__URL=f"postgres://postgres:{password}@{database}/postgres",
               RUSTFLOW_STORAGE__MAX_CONNECTIONS="8",
               RUSTFLOW_STORAGE__MIN_CONNECTIONS="1",
               RUSTFLOW_STORAGE__ACQUIRE_TIMEOUT_SECS="4")

    def sql(stmt):
        return docker("exec", pg, "psql", "-U", "postgres", "-d", "postgres",
                      "-v", "ON_ERROR_STOP=1", "-Atq", "-c", stmt)

    def redis_cmd(*args):
        return docker("exec", redis, "redis-cli", "--raw", *args)

    def db_ready():
        return subprocess.run(["docker", "exec", pg, "pg_isready", "-h", "127.0.0.1",
                               "-U", "postgres"], stdout=subprocess.DEVNULL, timeout=5).returncode == 0

    def start(backend="redis", role="all"):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        host = f"http://127.0.0.1:{port}"
        messaging = (dict(RUSTFLOW_MESSAGING__URL=f"redis://{cache}/",
                          RUSTFLOW_MESSAGING__STREAM_PREFIX="fault")
                     if backend == "redis" else
                     dict(RUSTFLOW_MESSAGING__URL=f"nats://{stream}",
                          RUSTFLOW_MESSAGING__STREAM_NAME="rfcheck"))
        trace = stack.enter_context(tempfile.TemporaryFile(dir=folder))
        process = subprocess.Popen(
            [binary, "server", "start", "--host", "127.0.0.1", "--port", str(port), "--role", role],
            cwd=folder, stdout=trace, stderr=subprocess.STDOUT,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            env={**env, **messaging, "RUSTFLOW_MESSAGING__BACKEND": backend})
        stack.callback(stop, process)

        def ready():
            if process.poll() is not None:
                trace.seek(0)
                raise AssertionError(trace.read().decode(errors="replace").replace(password, "***")[-1200:])
            try:
                return api(host, "/readyz").get("backend") == "postgres"
            except (URLError, ConnectionError, TimeoutError, AssertionError):
                return False

        eventually(f"{role} server ready with {backend}", ready)
        return process, host

    def send(host, key, code=202, body=None):
        return api(host, "/webhooks/order", body or {"order": key}, key, code)

    def count(table):
        return int(sql(f"SELECT COUNT(*) FROM {table}"))

    def check_runs(expected):
        eventually(f"{expected} unique workflow runs", lambda: count("flow_runs") == expected)
        assert count("events WHERE resource_kind='webhook'") == expected
        assert int(sql("SELECT COUNT(DISTINCT idempotency_key) FROM flow_runs")) == expected
        assert count("events e WHERE e.resource_kind='webhook' AND NOT EXISTS "
                     "(SELECT 1 FROM flow_runs f WHERE f.idempotency_key LIKE "
                     "'rf:action:%:' || e.id::text || ':0')") == 0

    def drained(timeout=35):
        eventually("all durable work drained", lambda: count("delivery_jobs") == 0, timeout)

    eventually("PostgreSQL ready", db_ready)
    first, host = start()
    flow = api(host, "/api/v1/flows", {"name": "recovery"})["flow"]
    pool = api(host, "/api/v1/work-pools", {"name": "recovery", "pool_type": "process"})["work_pool"]
    dep = api(host, "/api/v1/deployments", {
        "flow_id": flow["id"], "work_pool_id": pool["id"], "name": "orders", "paused": False
    })["deployment"]
    api(host, "/api/v1/automations", {
        "name": "orders", "enabled": True,
        "trigger": {"kind": "reactive", "event_name_prefix": "rustflow.webhook.order",
                    "threshold": 1, "within_ms": 60000},
        "actions": [{"kind": "trigger_deployment", "deployment_id": dep["id"]}]
    })
    send(host, "before")
    drained()
    check_runs(1)
    assert redis_cmd("CONFIG", "SET", "maxmemory-policy", "noeviction") == "OK"
    assert redis_cmd("CONFIG", "SET", "maxmemory", "1") == "OK"
    try:
        saved = send(host, "during")["event"]
        eventually("Redis refusal observed", lambda: api(host, "/healthz")["recent_publish_failure"])
        assert api(host, "/readyz")["status"] == "ready"
        check_runs(2)
        stop(first)
    finally:
        redis_cmd("CONFIG", "SET", "maxmemory", "0")
    second, host = start()
    assert send(host, "during")["event"]["id"] == saved["id"]
    send(host, "during", 409, {"order": "changed"})
    send(host, "after")
    drained()
    check_runs(3)
    assert saved["id"] in redis_cmd("XRANGE", "fault:stream", "-", "+")
    print("PASS Redis rejected the second of three webhooks, restart recovered publication", flush=True)

    # Fail the second insert in the intake transaction. No event, key or job may survive.
    sql("""CREATE FUNCTION refuse_inbox() RETURNS trigger LANGUAGE plpgsql AS $$
           BEGIN IF NEW.kind='evaluate' THEN RAISE EXCEPTION 'injected failure'; END IF;
           RETURN NEW; END $$;
           CREATE TRIGGER reject_inbox BEFORE INSERT ON delivery_jobs
           FOR EACH ROW EXECUTE FUNCTION refuse_inbox()""")
    send(host, "rollback", 503)
    assert count("webhook_keys") == 3 and count("delivery_jobs") == 0
    assert count("events WHERE resource_kind='webhook'") == 3
    sql("DROP TRIGGER reject_inbox ON delivery_jobs")
    send(host, "rollback")
    drained()
    check_runs(4)
    stop(second)

    # API-only intake, then lose the live broker copy before any rule engine starts.
    api_only, host = start(role="api")
    send(host, "trimmed")
    eventually("published with inbox pending", lambda: (
        count("delivery_jobs WHERE kind='publish'") == 0
        and count("delivery_jobs WHERE kind='evaluate'") == 1))
    redis_cmd("XTRIM", "fault:stream", "MAXLEN", "0")
    stop(api_only)
    with paused(redis):
        third, host = start()
        assert api(host, "/healthz")["status"] == "degraded"
        check_runs(5)
        send(host, "offline")
        check_runs(6)
    drained()

    # Fail confirmation after both the broker write and the deployment insert succeed.
    sql("""CREATE FUNCTION refuse_ack() RETURNS trigger LANGUAGE plpgsql AS $$
           BEGIN IF OLD.kind IN ('publish','action') THEN RAISE EXCEPTION 'lost ACK'; END IF;
           RETURN OLD; END $$;
           CREATE TRIGGER reject_ack BEFORE DELETE ON delivery_jobs
           FOR EACH ROW EXECUTE FUNCTION refuse_ack()""")
    lost = send(host, "lost-ack")["event"]["id"]
    check_runs(7)
    eventually("lost broker and action acknowledgements", lambda: (
        count("delivery_jobs WHERE lease IS NOT NULL AND kind IN ('publish','action')") == 2
        and lost in redis_cmd("XRANGE", "fault:stream", "-", "+")))
    stop(third)
    sql("DROP TRIGGER reject_ack ON delivery_jobs")
    docker("restart", "-t", "3", pg)
    eventually("PostgreSQL restarted", db_ready)
    # Docker can assign a new ephemeral host port when restarting the container.
    current_database = docker("port", pg, "5432/tcp")
    assert re.fullmatch(r"127\.0\.0\.1:\d+", current_database)
    if current_database != database:
        print("PostgreSQL test port remapped after restart", flush=True)
    env.update(RUSTFLOW_STORAGE__URL=f"postgres://postgres:{password}@{current_database}/postgres")
    # Both replicas must respect the stored lease and recover without operator intervention.
    a, ha = start()
    b, hb = start()
    drained(timeout=90)
    print("PASS expired claims recovered without editing their deadlines", flush=True)
    check_runs(7)
    assert redis_cmd("XRANGE", "fault:stream", "-", "+").count(lost) >= 2
    with ThreadPoolExecutor(max_workers=8) as threads:
        ids = list(threads.map(lambda h: send(h, "concurrent")["event"]["id"], [ha, hb] * 8))
    assert len(set(ids)) == 1
    drained()
    check_runs(8)
    stop(a)
    stop(b)

    # JetStream publishes independently from execution. Use its local monitoring endpoint.
    def nats_messages():
        raw = docker("exec", nats, "wget", "-qO-", "http://127.0.0.1:8222/jsz")
        return json.loads(raw)["messages"]

    _, host = start("nats")
    send(host, "nats")
    drained()
    check_runs(9)
    baseline = nats_messages()
    assert baseline >= 1
    with paused(nats):
        send(host, "nats-paused")
        check_runs(10)
        eventually("JetStream publish timeout recorded",
                   lambda: api(host, "/healthz")["recent_publish_failure"])
    drained()
    assert nats_messages() > baseline
    check_runs(10)
    print("PASS 10 accepted business keys, 10 corresponding runs, 0 pending or dead jobs", flush=True)


if __name__ == "__main__":
    if len(sys.argv) != 2 or not __debug__:
        raise SystemExit("Usage: python scripts/test_delivery_recovery.py <rustflow-binary> (without -O)")
    with ExitStack() as resources:
        exercise(str(Path(sys.argv[1]).resolve(strict=True)), resources)
