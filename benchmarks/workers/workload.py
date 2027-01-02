"""One Rustflow Process job. The GPU path calls the installed CUDA 12 libraries."""
import ctypes as ct
from contextlib import ExitStack
from hashlib import sha256
import json
import os
from pathlib import Path
import time
from uuid import UUID

SIZE = 3072
SEED = 2026
BATCHES = (0, 1, 8, 32)


def matrices():
    import numpy as np

    rng = np.random.default_rng(SEED)

    def operand():
        # Transpose for column-major SGEMM. The small integers keep every sum exact in FP32.
        return rng.integers(-3, 4, size=(SIZE, SIZE), dtype=np.int8).astype(np.float32).T

    return operand(), operand()


def digest(matrix):
    import numpy as np

    return sha256(np.ascontiguousarray(matrix.T)).hexdigest()


def cpu_batch(a, b, out, count):
    from scipy.linalg.blas import sgemm
    from threadpoolctl import threadpool_info

    start = time.perf_counter_ns()
    for _ in range(count):
        if sgemm(1, a, b, beta=1, c=out, overwrite_c=1) is not out:
            raise RuntimeError("CPU BLAS copied the output")
    elapsed = time.perf_counter_ns() - start
    blas = [{k: lib[k] for k in ("internal_api", "version", "num_threads")}
            for lib in threadpool_info() if lib["user_api"] == "blas"]
    return elapsed, {"blas": blas}


def check(fn, *args):
    status = fn(*args)
    if status:
        raise RuntimeError(f"{fn.__name__} returned {status}")


def gpu_batch(a, b, out, count, assigned):
    with ExitStack() as stack:
        if os.name == "nt":
            toolkit = Path(os.environ["CUDA_PATH"]).resolve() / "bin"
            stack.enter_context(os.add_dll_directory(str(toolkit)))
            driver = ct.WinDLL(str(Path(os.environ["SystemRoot"]) / "System32/nvcuda.dll"))
            cuda = ct.WinDLL(str(toolkit / "cudart64_12.dll"))
            blas = ct.WinDLL(str(toolkit / "cublas64_12.dll"))
        else:
            driver = ct.CDLL("libcuda.so.1")
            cuda = ct.CDLL("libcudart.so.12")
            blas = ct.CDLL("libcublas.so.12")
        devices, version = ct.c_int(), ct.c_int()
        check(cuda.cudaGetDeviceCount, ct.byref(devices))
        if devices.value != 1:
            raise RuntimeError("expected one visible CUDA device")
        identity = ct.create_string_buffer(16)
        check(driver.cuDeviceGetUuid, ct.byref(identity), 0)
        if "GPU-" + str(UUID(bytes=identity.raw)) != assigned:
            raise RuntimeError("CUDA device differs from the assigned UUID")
        handle = ct.c_void_p()
        check(blas.cublasCreate_v2, ct.byref(handle))
        stack.callback(check, blas.cublasDestroy_v2, handle)
        check(blas.cublasGetVersion_v2, handle, ct.byref(version))
        check(blas.cublasSetMathMode, handle, 2)  # CUBLAS_PEDANTIC_MATH
        size = ct.c_size_t(out.nbytes)

        def upload(host):
            device = ct.c_void_p()
            check(cuda.cudaMalloc, ct.byref(device), size)
            stack.callback(check, cuda.cudaFree, device)
            check(cuda.cudaMemcpy, device, ct.c_void_p(host.ctypes.data), size, 1)
            return device

        x, y, z = map(upload, (a, b, out))
        one = ct.byref(ct.c_float(1))
        n = SIZE
        check(cuda.cudaDeviceSynchronize)
        start = time.perf_counter_ns()
        for _ in range(count):
            check(blas.cublasSgemm_v2, handle, 0, 0, n, n, n, one, x, n, y, n, one, z, n)
        check(cuda.cudaDeviceSynchronize)
        elapsed = time.perf_counter_ns() - start
        check(cuda.cudaMemcpy, ct.c_void_p(out.ctypes.data), z, size, 2)
        return elapsed, {"cublas": version.value}


def execute(worker, count):
    assigned = os.environ.get("RUSTFLOW_GPU_UUIDS")
    if worker == "gpu":
        if not assigned or assigned != os.environ.get("CUDA_VISIBLE_DEVICES") or "," in assigned:
            raise RuntimeError("missing exclusive GPU binding")
    elif worker != "cpu" or assigned:
        raise RuntimeError("unexpected worker binding")
    if not count:
        return {"batch_ns": None, "sha256": None}
    import numpy as np

    a, b = matrices()
    out = np.empty_like(a)
    out.fill(0)
    if worker == "cpu":
        elapsed, backend = cpu_batch(a, b, out, count)
    else:
        elapsed, backend = gpu_batch(a, b, out, count, assigned)
    return {"batch_ns": elapsed, "sha256": digest(out), "backend": backend}


if __name__ == "__main__":
    from rustflow import flow

    @flow(name="worker-comparison", namespace="bench")
    def run():
        params = json.loads(os.environ["RUSTFLOW_FLOW_RUN_PARAMETERS"])
        worker, count = params["worker"], params["count"]
        result = execute(worker, count)
        # The driver validates the complete product outside its observation timer.
        path = Path(str(UUID(os.environ["RUSTFLOW_FLOW_RUN_ID"])) + ".json")
        with path.open("x", encoding="utf8") as f:
            json.dump({**result, "worker": worker, "count": count,
                       "assigned": os.environ.get("RUSTFLOW_GPU_UUIDS")}, f)
        return result["sha256"] or "no-op"

    run()
