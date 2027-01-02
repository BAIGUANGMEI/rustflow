"""Opt-in native GPU smoke test. Uses a disposable local server and a real CUDA kernel."""
import argparse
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
        print(f"CUDA output validated: {checksum}", flush=True)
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


def smoke(binary):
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
        start("worker", "start", "--api-url", host, "--pool", "native", "--gpu", "--name", "local")
        roster = "work-pools/" + pool["id"] + "/workers"
        eventually(lambda: api(roster)["workers"][0]["metadata"]["gpu_inventory"]["devices"])
        run = api("deployments/" + dep["id"] + "/run", {"parameters": {}})["flow_run"]
        path = "flow-runs/" + run["id"]

        def completed():
            item = api(path)["flow_run"]
            if item["state_type"] in ("failed", "crashed", "cancelled"):
                raise RuntimeError((item, api(path + "/logs")))
            return item["state_type"] == "completed"

        eventually(completed)
        print("CUDA kernel passed on", inventory[0]["name"], "via Process Worker, 128 verified outputs")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", nargs="?")
    parser.add_argument("--workload", action="store_true")
    parser.add_argument("--kernel-only", action="store_true")
    options = parser.parse_args()
    if options.kernel_only:
        print(compute())
    elif options.workload:
        workload()
    elif options.binary:
        smoke(options.binary)
    else:
        parser.error("specify a rustflow binary")
