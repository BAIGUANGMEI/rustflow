"""Opt-in native GPU smoke test. Uses a disposable local server and a real CUDA kernel."""
import argparse
import base64
import ctypes as c
from contextlib import ExitStack
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
from urllib.error import URLError
from urllib.request import build_opener, ProxyHandler, Request
from uuid import UUID

if not __debug__:
    raise RuntimeError("Run GPU checks with Python assertions enabled (remove -O or PYTHONOPTIMIZE)")

PTX = b"""
.version 7.0
.target sm_80
.address_size 64
.visible .entry fill(.param .u64 output)
{
    .reg .b32 %i, %v;
    .reg .b64 %base, %offset, %addr;
    ld.param.u64 %base, [output];
    mov.u32 %i, %tid.x;
    mul.wide.u32 %offset, %i, 4;
    add.u64 %addr, %base, %offset;
    mad.lo.s32 %v, %i, 3, 7;
    st.global.u32 [%addr], %v;
    ret;
}
"""


def compute():
    """Verify the CUDA-visible board and copy back every result, independent of ML frameworks."""
    driver = c.WinDLL(str(Path(os.environ["SYSTEMROOT"]) / "System32/nvcuda.dll")) if os.name == "nt" else c.CDLL("libcuda.so.1")

    def call(name, *args):
        rc = getattr(driver, name)(*args)
        if rc:
            raise RuntimeError(f"{name} returned CUDA status {rc}")

    call("cuInit", 0)
    count, device = c.c_int(), c.c_int()
    call("cuDeviceGetCount", c.byref(count))
    assert count.value == 1, count.value
    call("cuDeviceGet", c.byref(device), 0)
    identity = c.create_string_buffer(16)
    call("cuDeviceGetUuid", c.byref(identity), device)
    actual = "GPU-" + str(UUID(bytes=identity.raw))
    assert actual == os.environ["CUDA_VISIBLE_DEVICES"] == os.environ["RUSTFLOW_GPU_UUIDS"]
    context, module, kernel = c.c_void_p(), c.c_void_p(), c.c_void_p()
    call("cuDevicePrimaryCtxRetain", c.byref(context), device)
    call("cuCtxSetCurrent", context)
    call("cuModuleLoadData", c.byref(module), c.c_char_p(PTX))
    call("cuModuleGetFunction", c.byref(kernel), module, b"fill")
    output = (c.c_uint32 * 128)()
    dest = c.c_uint64()
    call("cuMemAlloc_v2", c.byref(dest), c.c_size_t(c.sizeof(output)))
    try:
        args = (c.c_void_p * 1)(c.addressof(dest))
        call("cuLaunchKernel", kernel, 1, 1, 1, len(output), 1, 1, 0, None, args, None)
        call("cuCtxSynchronize")
        call("cuMemcpyDtoH_v2", output, dest, c.c_size_t(c.sizeof(output)))
        assert list(output) == [3 * i + 7 for i in range(len(output))]
        return sum(output)
    finally:
        call("cuMemFree_v2", dest)
        call("cuModuleUnload", module)
        call("cuDevicePrimaryCtxRelease", device)


def workload():
    from rustflow import flow

    @flow(name="hardware", namespace="gpu-test")
    def hardware():
        checksum = compute()
        mode = json.loads(os.environ["RUSTFLOW_FLOW_RUN_PARAMETERS"]).get("mode")
        run_id = os.environ["RUSTFLOW_FLOW_RUN_ID"]
        marker = Path(run_id + ".cuda")
        marker.with_suffix(".tmp").write_text(str(os.getpid()), encoding="ascii")
        marker.with_suffix(".tmp").replace(marker)
        if mode == "hold":
            eventually(lambda: Path(run_id + ".go").exists(), 45)
        if mode == "fail":
            os._exit(23)  # Only this disposable workload exits.

        return checksum

    assert hardware() == 25280


def eventually(get, seconds=30):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            result = get()
            if result:
                return result
        except (URLError, IndexError, KeyError):
            pass
        time.sleep(0.15)
    raise TimeoutError("GPU smoke check timed out")


def gone(pid):
    if os.name != "nt":
        entry = Path("/proc") / str(pid) / "stat"
        try:
            return ") Z " in entry.read_text()
        except FileNotFoundError:
            return True
    kernel = c.WinDLL("kernel32", use_last_error=True)
    kernel.OpenProcess.restype = c.c_void_p
    handle = kernel.OpenProcess(0x00100000, 0, pid)
    if not handle:
        if c.get_last_error() != 87:
            raise c.WinError(c.get_last_error())
        return True
    try:
        return kernel.WaitForSingleObject(c.c_void_p(handle), 0) == 0
    finally:
        kernel.CloseHandle(c.c_void_p(handle))


def smoke(binary, drill=False, postgres=False, docker=False):
    binary = Path(binary).resolve(strict=True)
    inventory = json.loads(subprocess.check_output([binary, "gpu", "list"]))["devices"]
    assert inventory
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith("RUSTFLOW_")}
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = str(sock.getsockname()[1])
    host = "http://127.0.0.1:" + port
    opener = build_opener(ProxyHandler({}))

    def api(path, body=None):
        req = Request(host + "/api/v1/" + path, data=None if body is None else json.dumps(body).encode(),
                      headers={"Content-Type": "application/json"})
        with opener.open(req, timeout=4) as response:
            return json.load(response)

    with ExitStack() as stack:
        folder = stack.enter_context(tempfile.TemporaryDirectory())
        if postgres:
            from isolated_server import Sandbox
            env.update(Sandbox(stack).env)

        def start(*args):
            process = subprocess.Popen([binary, *args], env=env, cwd=folder, stdout=subprocess.DEVNULL,
                                       creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))

            def stop():
                if process.poll() is None:
                    process.terminate()
                    process.wait(timeout=10)

            stack.callback(stop)
            return process

        start("server", "start", "--host", "127.0.0.1", "--port", port, "--role", "api")
        eventually(lambda: api("work-pools"))
        flow = api("flows", {"name": "hardware", "namespace": "gpu-test"})["flow"]
        template = {"command": [sys.executable, str(Path(__file__).resolve()), "--workload"],
                    "env": {"CUDA_VISIBLE_DEVICES": "invalid"}, "gpu": {"count": 1, "min_free_mib": 128}}
        pool = api("work-pools", {"name": "native", "pool_type": "process",
                                  "base_job_template": template})["work_pool"]
        dep = api("deployments", {"name": "hardware", "flow_id": flow["id"],
                                  "work_pool_id": pool["id"], "paused": False})["deployment"]
        roster = "work-pools/" + pool["id"] + "/workers"

        def agent(name):
            return start("worker", "start", "--api-url", host, "--pool", "native", "--gpu", "--name", name)

        def submit(mode):
            return api("deployments/" + dep["id"] + "/run", {"parameters": {"mode": mode}})["flow_run"]["id"]

        def state(run):
            return api("flow-runs/" + run)["flow_run"]["state_type"]

        def leases():
            return api(roster)["gpu"]["leases"]

        def done(run, expected="completed"):
            def terminal():
                result = state(run)
                if result in ("failed", "crashed", "cancelled", "completed") and result != expected:
                    raise RuntimeError((result, api("flow-runs/" + run + "/logs")))
                return result == expected
            eventually(terminal)

        def pid_of(run):
            marker = Path(folder) / (run + ".cuda")
            eventually(marker.exists)
            return int(marker.read_text("ascii"))

        agents = {"local": agent("local")}
        eventually(lambda: api(roster)["workers"][0]["metadata"]["gpu_inventory"]["devices"])
        initial = submit("normal")
        done(initial)
        pid_of(initial)
        eventually(lambda: not leases())
        print("CUDA kernel passed via Process Worker, 128 verified outputs", flush=True)
        if not drill:
            return
        assert len(inventory) == 1, "the contention drill requires a single full device"
        if docker:
            # Reuse the kernel-only check in the container without a host mount or SDK.
            # Encoding keeps the Python source out of the template language.
            source = base64.b64encode(Path(__file__).read_bytes()).decode("ascii")
            command = f"import base64, time; exec(base64.b64decode('{source}')); time.sleep(45)"
            container = {"image": "python:3.12-slim", "gpu": {"count": 1, "min_free_mib": 128},
                         "command": ["python", "-u", "-c", command, "--kernel-only"],
                         "env": {"CUDA_VISIBLE_DEVICES": "invalid"}}
            other = api("work-pools", {"name": "containers", "pool_type": "docker",
                                       "base_job_template": container})["work_pool"]
            other_dep = api("deployments", {"name": "container", "flow_id": flow["id"],
                                            "work_pool_id": other["id"], "paused": False})["deployment"]
            other_roster = "work-pools/" + other["id"] + "/workers"
            start("worker", "start", "--api-url", host, "--pool", "containers",
                  "--gpu", "--name", "local-docker", "--driver", "docker")
            eventually(lambda: api(other_roster)["workers"][0]["metadata"]["gpu_inventory"]["devices"])
            held = api("deployments/" + other_dep["id"] + "/run", {"parameters": {}})["flow_run"]["id"]
            try:
                eventually(lambda: '"25280"' in json.dumps(api("flow-runs/" + held + "/logs")), 20)
                lease, = api(other_roster)["gpu"]["leases"]
                assert lease["active"] and lease["run_id"] == held and lease["device_uuid"] == inventory[0]["uuid"]
                queued = submit("normal")
                time.sleep(2)
                assert state(queued) == "scheduled" and leases() == [lease]
            finally:
                if state(held) in ("pending", "running"):
                    api("flow-runs/" + held + "/cancel", {"reason": "end cross-pool GPU test"})
                    eventually(lambda: all(item["run_id"] != held for item in leases()))
            done(held, "cancelled")
            done(queued)
            pid_of(queued)
            eventually(lambda: not leases() and not api(other_roster)["gpu"]["leases"])
            print("Docker CUDA checksum, cross-pool exclusion and Process handoff passed", flush=True)

        agents["peer"] = agent("peer")
        eventually(lambda: len(api(roster)["workers"]) == 2 and
                   all(w["metadata"].get("gpu_inventory") for w in api(roster)["workers"]))

        # Both agents advertise the same board. Only one may launch.
        first = submit("hold")
        pid = pid_of(first)
        second = submit("normal")
        time.sleep(1)
        assert state(second) == "scheduled" and len(leases()) == 1
        lease, = leases()
        assert lease["run_id"] == first and lease["active"]
        assert lease["device_uuid"] == inventory[0]["uuid"]
        placements = api(roster)["gpu"]["workers"]
        assert len(placements) == 2 and all(r["placement"]["leased"] == 1 for r in placements.values())
        api("flow-runs/" + first + "/cancel", {"reason": "hardware cancellation test"})
        done(first, "cancelled")
        eventually(lambda: gone(pid))
        done(second)
        pid_of(second)
        eventually(lambda: not leases())
        print("Single-device exclusion, cancellation and queued launch passed", flush=True)

        failed = submit("fail")
        done(failed, "crashed")
        pid_of(failed)
        eventually(lambda: not leases())
        print("Nonzero process exit reclaimed", flush=True)

        lost = submit("hold")
        pid = pid_of(lost)
        roster_data = api(roster)
        lease, = roster_data["gpu"]["leases"]
        owner = next(w["name"] for w in roster_data["workers"] if w["id"] == lease["worker_id"])
        agents[owner].terminate()
        agents[owner].wait(timeout=10)
        agents[owner] = agent(owner)
        waiting = submit("normal")
        time.sleep(1)
        assert leases() == [lease] and state(waiting) == "scheduled"
        (Path(folder) / (lost + ".go")).touch()
        done(lost)
        eventually(lambda: gone(pid))
        assert leases() == [lease]
        # Only reconcile once the OS confirms exit of the exact test process.
        inspect = [binary, "db", "reconcile-gpu", "--run-id", lost]
        kwargs = dict(cwd=folder, env=env, text=True, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        preview = json.loads(subprocess.check_output(inspect, **kwargs))
        assert preview["dry_run"] and preview["leases"] == [lease]
        confirm = inspect + ["--confirm-stopped", "--reason", "observed foreground exit", "--claim-version"]
        stale = subprocess.run([*confirm, str(lease["claim_version"] - 1)], capture_output=True, **kwargs)
        assert stale.returncode != 0 and leases() == [lease]
        released = json.loads(subprocess.check_output([*confirm, str(lease["claim_version"])], **kwargs))
        assert released["released"] == 1
        done(waiting)
        pid_of(waiting)
        eventually(lambda: not leases())
        print("Worker loss, retained lease, stale repair refusal and safe restart passed", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", nargs="?")
    parser.add_argument("--drill", action="store_true", help="single GPU contention and worker loss")
    parser.add_argument("--docker", action="store_true", help="also test cross-pool Docker contention with --drill")
    parser.add_argument("--postgres", action="store_true", help="use a disposable PostgreSQL 17 container")
    parser.add_argument("--workload", action="store_true")
    parser.add_argument("--kernel-only", action="store_true")
    options = parser.parse_args()
    if options.docker and not options.drill:
        parser.error("--docker requires --drill")
    if options.kernel_only:
        print(compute())
    elif options.workload:
        workload()
    elif options.binary:
        smoke(options.binary, options.drill, options.postgres, options.docker)
    else:
        parser.error("specify a rustflow binary")
