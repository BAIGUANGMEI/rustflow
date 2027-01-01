"""Launch each installation on a private network with fresh PostgreSQL storage."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import io
import json
from pathlib import Path
import re
import secrets
import subprocess
import tarfile
import sys
import time

HERE = Path(__file__).resolve().parent
PYTHON = "python@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76"
PG = "postgres@sha256:f9cf3e1f0066f0eb0c48707d864f0ac5941e9ff454a072077d97a4d278d07d73"
IMAGES = {
    "airflow": "apache/airflow@sha256:b988b8debfe3aa993395fb5d276547e50c0e4dd38f53ecac457cb38586b8e3e7",
    "windmill": "ghcr.io/windmill-labs/windmill@sha256:7bb906d43d71e0a4189134aa9449b13321e8ae337e975481e86a110d6ebe959e",
    "dagster": "rf-scale066-dagster:local", "prefect": "rf-scale066-prefect:local",
    "rustflow": "rf-scale066-rustflow:local", "python": PYTHON,
}


def docker(*args, data=None, check=True):
    res = subprocess.run(["docker", *args], stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                         timeout=120, input=data)
    if check and res.returncode:
        raise RuntimeError(f"docker {args[0]} failed: {res.stderr.decode(errors='replace')[-300:]}")
    return res.stdout.decode().strip()


def copy_sources(cid):
    archive = io.BytesIO()
    with tarfile.open(fileobj=archive, mode="w") as tar:
        for file in [HERE.parent / "workloads.py", *sorted(HERE.glob("*.py"))]:
            entry = tar.gettarinfo(str(file), arcname="lab/" + file.name)
            entry.mode = 0o644
            with file.open("rb") as fp:
                tar.addfile(entry, fp)
    docker("cp", "-", cid + ":/tmp", data=archive.getvalue())


def sql(pg, stmt):
    return docker("exec", pg, "psql", "-U", "postgres", "-Atq", "-v", "ON_ERROR_STOP=1", "-c", stmt)


COUNTS = {
    "rustflow": ("flow_runs WHERE state_type='completed'", "task_runs WHERE state_type='completed'"),
    "prefect": ("flow_run WHERE state_type='COMPLETED'", "task_run WHERE state_type='COMPLETED'"),
    "airflow": ("dag_run WHERE dag_id='orders' AND state='success'",
                "task_instance WHERE dag_id='orders' AND state='success'"),
    "dagster": ("runs WHERE status='SUCCESS'", "event_logs WHERE dagster_event_type='STEP_SUCCESS'"),
    "windmill": ("v2_job_completed c JOIN v2_job j ON c.id=j.id WHERE j.kind='flow' AND c.status='success'",
                 "v2_job_completed c JOIN v2_job j ON c.id=j.id WHERE j.flow_step_id IS NOT NULL AND c.status='success'"),
}


def check_storage(pg, engine, total):
    runs, tasks = COUNTS[engine]
    statement = f"SELECT (SELECT count(*) FROM {runs}), (SELECT count(*) FROM {tasks})"
    for _ in range(15):
        actual = sql(pg, statement)
        if actual == f"{total}|{total * 5}":
            print(engine, "verified completed runs and tasks including warm-up:", actual, flush=True)
            return
        time.sleep(1)
    raise RuntimeError(f"run/task mismatch: {actual}")


def run(engine, output, smoke, stack):
    label = "rf-lab-" + secrets.token_hex(6)
    net = docker("network", "create", "--internal", label)
    stack.callback(docker, "network", "rm", net)
    password, login = secrets.token_hex(20), secrets.token_hex(20)
    db = f"postgresql://postgres:{password}@database/postgres"

    def create(image, name, cpus, env, *cmd, entrypoint=None, src=False):
        opts = ["--entrypoint", entrypoint] if entrypoint else []
        for key, value in env.items():
            opts += ["-e", f"{key}={value}"]
        cid = docker("create", "--pull=never", "--label", label, "--network", label,
                     "--network-alias", name, "--cpuset-cpus", cpus, *opts, image, *cmd)
        if not re.fullmatch("[0-9a-f]{64}", cid):
            raise RuntimeError("Unexpected container ID")
        stack.callback(docker, "rm", "-fv", cid)
        if src:
            copy_sources(cid)
        docker("start", cid)
        return cid

    image = IMAGES[engine]
    env = {"ENGINE": engine, "LAB_LOGIN": login, "PYTHONPATH": "/tmp/lab", "PYTHONUNBUFFERED": "1"}
    service = None
    if engine != "python":
        pg = create(PG, "database", "8-11", {"POSTGRES_PASSWORD": password},
                    "postgres", "-c", "max_connections=400")
        for _ in range(60):
            if "accepting connections" in docker("exec", pg, "pg_isready", "-h", "127.0.0.1",
                                               "-U", "postgres", check=False):
                break
            time.sleep(1)
        else:
            raise TimeoutError("PostgreSQL")
        if engine == "windmill":
            wm = {"DATABASE_URL": db, "BASE_URL": "http://service:8000", "DISABLE_TELEMETRY": "true",
                  "RUST_LOG": "warn", "UV_OFFLINE": "true"}
            service = create(image, "service", "0-7", dict(wm, MODE="server"))

            def worker(i):
                return create(image, f"w{i}", "0-7", dict(wm, MODE="worker", WORKER_GROUP="default"))

            with ThreadPoolExecutor(max_workers=4) as pool:
                list(pool.map(worker, range(16)))
        else:
            service = create(image, "service", "0-7", dict(env, LAB_DB=db), "/tmp/lab/start.py",
                             entrypoint="python", src=True)

    driver = create(PYTHON, "driver", "12-13", env, "infinity", entrypoint="sleep", src=True)
    args = ["docker", "exec", driver, "python", "/tmp/lab/client.py"]
    if smoke:
        args.append("--smoke")
    total = 2
    try:
        partial = output.with_suffix(output.suffix + ".partial")
        with partial.open("x", encoding="utf8", newline="\n") as stream, subprocess.Popen(
                args, stdout=subprocess.PIPE, text=True) as proc:
            for line in proc.stdout:
                row = json.loads(line)
                total += len(row["samples"])
                stream.write(line)
                stream.flush()
                print(engine, row["trial"], row["clients"], len(row["samples"]), row["elapsed_s"], flush=True)
            if proc.wait():
                raise RuntimeError(f"{engine} client failed")
        if engine != "python":
            check_storage(pg, engine, total)
        if total != (23 if smoke else 1010):
            raise RuntimeError(f"unexpected sample count: {total}")
        partial.rename(output)
    except Exception:
        if engine == "rustflow":
            time.sleep(.5)
            print(sql(pg, "SELECT left(message, 200) FROM logs ORDER BY timestamp DESC LIMIT 14"),
                  file=sys.stderr)
        if service:
            log = subprocess.run(["docker", "logs", "--tail", "35", service], capture_output=True)
            text = (log.stdout + log.stderr).decode(errors="replace").replace(password, "***").replace(login, "***")
            print(text[-2400:], file=sys.stderr)
        raise


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("engine", choices=IMAGES)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--smoke", action="store_true")
    args = p.parse_args()
    if args.output.exists():
        p.error("choose a fresh output path")
    with ExitStack() as stack:
        run(args.engine, args.output, args.smoke, stack)


if __name__ == "__main__":
    main()
