"""Run the CPU/GPU comparison against disposable, local rustflow and PostgreSQL."""
import argparse
from contextlib import ExitStack
from datetime import datetime, timezone
import importlib.metadata as packages
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import time
from urllib.request import ProxyHandler, Request, build_opener

from workload import BATCHES, SIZE, SEED, digest, matrices

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "scripts"))
from isolated_server import Sandbox
from test_delivery_recovery import eventually, stop

THREADS = 16
POLL = 0.010
OPENER = build_opener(ProxyHandler({}))


def api(url, path, payload=None):
    data = None if payload is None else json.dumps(payload).encode()
    req = Request(f"{url}/api/v1/{path}", data=data, headers={"Content-Type": "application/json"})
    with OPENER.open(req, timeout=10) as response:
        return json.load(response)


def cpu_name():
    if os.name == "nt":
        import winreg
        with winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE, r"HARDWARE\DESCRIPTION\System\CentralProcessor\0") as key:
            return winreg.QueryValueEx(key, "ProcessorNameString")[0].strip()
    for line in Path("/proc/cpuinfo").read_text().splitlines():
        if line.startswith("model name"):
            return line.split(":", 1)[1].strip()
    return platform.machine()


def start(stack, db, url, binary, flow, worker, device, env):
    # Process workers deliberately inherit only a small baseline environment.
    settings = {"MKL_DYNAMIC": "FALSE", "NVIDIA_TF32_OVERRIDE": "0", "CUDA_VISIBLE_DEVICES": "-1",
                "PYTHONDONTWRITEBYTECODE": "1", "PYTHONNOUSERSITE": "1"}
    for key in ("OMP_NUM_THREADS", "MKL_NUM_THREADS", "OPENBLAS_NUM_THREADS"):
        settings[key] = str(THREADS)
    template = {"command": [sys.executable, str(HERE / "workload.py")], "env": settings}
    if worker == "gpu":
        if os.name == "nt":
            settings["CUDA_PATH"] = env["CUDA_PATH"]
        template["gpu"] = {"count": 1, "min_free_mib": 512}
    pool = api(url, "work-pools", {"name": worker, "pool_type": "process",
                                   "base_job_template": template})["work_pool"]
    dep = api(url, "deployments", {"name": worker, "flow_id": flow["id"],
                                    "work_pool_id": pool["id"], "paused": False})["deployment"]
    command = [binary, "worker", "start", "--api-url", url, "--pool", worker, "--name", worker,
               "--driver", "process", "--max-concurrent", "1"]
    if worker == "gpu":
        command.append("--gpu")
    process = subprocess.Popen(command, cwd=db.folder, env=env, stdout=subprocess.DEVNULL,
                               creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    stack.callback(stop, process)
    roster = f"work-pools/{pool['id']}/workers"

    def ready():
        if process.poll() is not None:
            raise RuntimeError(f"{worker} worker exited")
        workers = api(url, roster)["workers"]
        if len(workers) != 1 or workers[0]["status"] != "online":
            return False
        if worker == "cpu":
            return True
        inventory = workers[0]["metadata"].get("gpu_inventory", {}).get("devices", [])
        return len(inventory) == 1 and inventory[0]["uuid"] == device["uuid"]

    eventually(f"{worker} worker ready", ready)
    return dep["id"], roster, api(url, roster)["workers"][0]["id"]


def measure(url, folder, target, worker, count, expected, assigned):
    deployment, roster, worker_id = target
    params = {"worker": worker, "count": count}
    start_ns = time.perf_counter_ns()
    run = api(url, f"deployments/{deployment}/run", {"parameters": params})["flow_run"]["id"]
    while True:
        record = api(url, f"flow-runs/{run}")["flow_run"]
        state = record["state_type"]
        if state == "completed":
            e2e_ns = time.perf_counter_ns() - start_ns
            break
        if state in ("failed", "cancelled", "crashed") or time.perf_counter_ns() - start_ns > 90_000_000_000:
            logs = api(url, f"flow-runs/{run}/logs")["logs"]
            raise RuntimeError((state, [line["message"] for line in logs[-8:]]))
        time.sleep(POLL)

    # The SDK can complete the flow before the foreground process exits.
    # Independently verify placement and release before submitting more work.
    result = json.loads((Path(folder) / f"{run}.json").read_text("utf8"))
    if (record["worker_id"] != worker_id or result["worker"] != worker or result["count"] != count
            or result["sha256"] != expected or result["assigned"] != assigned):
        raise ValueError(f"unexpected placement or output for {run}")
    if worker == "gpu":
        deadline = time.monotonic() + 10
        while api(url, roster)["gpu"]["leases"]:
            if time.monotonic() > deadline:
                raise RuntimeError("lease still active after completion")
            time.sleep(POLL)
    return {**params, "e2e_ns": e2e_ns, "batch_ns": result["batch_ns"],
            "sha256": result["sha256"]}, result.get("backend")


def exercise(args, stack):
    binary = args.binary.resolve(strict=True)
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith("RUSTFLOW_")}
    version = subprocess.check_output([binary, "version"], text=True, env=env).split()[1]
    if version != packages.version("rustflow"):
        raise ValueError("install the matching rustflow wheel")
    device, = json.loads(subprocess.check_output([binary, "gpu", "list"], env=env))["devices"]
    driver = subprocess.check_output(["nvidia-smi", "--query-gpu=driver_version",
                                      "--format=csv,noheader"], text=True).strip()
    db = Sandbox(stack)
    meta = {"version": version, "driver": driver, "gpu": device["name"], "gpu_mib": device["total_bytes"] >> 20,
            "cpu": cpu_name(), "os": platform.platform(), "python": platform.python_version(),
            "postgres": db.sql("SHOW server_version").split()[0], "threads": THREADS,
            "packages": {p: packages.version(p) for p in ("numpy", "scipy", "threadpoolctl")},
            "side": SIZE, "seed": SEED, "poll_ms": POLL * 1000,
            "started_utc": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    a, b = matrices()
    # Independent of the timed repeated SGEMM loop. All accumulated values fit in 24 bits.
    product = a @ b
    reference = {k: digest(product * k) if k else None for k in BATCHES}
    url = stack.enter_context(db.server(binary))
    flow = api(url, "flows", {"name": "worker-comparison", "namespace": "bench"})["flow"]
    workers = {w: start(stack, db, url, binary, flow, w, device, env) for w in ("cpu", "gpu")}
    rows = []
    backends = {}
    for trial in range(-2, args.rounds):
        offset = trial % len(BATCHES)
        for count in BATCHES[offset:] + BATCHES[:offset]:
            pair = ("cpu", "gpu") if trial % 2 == 0 else ("gpu", "cpu")
            for worker in pair:
                row, backend = measure(url, db.folder, workers[worker], worker, count,
                                       reference[count], device["uuid"] if worker == "gpu" else None)
                if count and (not backend or backends.setdefault(worker, backend) != backend):
                    raise ValueError("BLAS backend changed")
                rows.append({"trial": trial, **row})
        print(f"trial {trial:3d} confirmed, {len(rows)} flows", flush=True)
    audit = db.sql("SELECT count(*),count(*) FILTER (WHERE state_type='completed'),"
                   "(SELECT count(*) FROM gpu_leases) FROM flow_runs")
    if audit != f"{len(rows)}|{len(rows)}|0":
        raise ValueError(f"unexpected total, completed or remaining lease count {audit}")
    libraries = backends["cpu"]["blas"]
    if not libraries or any(lib["num_threads"] != THREADS for lib in libraries):
        raise ValueError(f"expected BLAS thread limit {THREADS}, got {libraries}")
    return {"environment": meta, "backends": backends, "rounds": args.rounds,
            "completed": len(rows), "remaining_leases": 0, "rows": rows}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--rounds", type=int, default=30, help="even number of measured trials, plus two warmups")
    args = parser.parse_args()
    if not __debug__ or args.rounds < 2 or args.rounds % 2:
        parser.error("enable assertions and choose a positive even number of rounds")
    if args.output.exists():
        parser.error("choose a new output file")
    with ExitStack() as stack:
        report = exercise(args, stack)
    args.output.parent.mkdir(exist_ok=True, parents=True)
    with args.output.open("x", encoding="utf8", newline="\n") as output:
        json.dump(report, output, indent=2)
        output.write("\n")
