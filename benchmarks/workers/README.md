# CPU and GPU Process workers

This benchmark times the same Python flow on two deployments. One uses an ordinary
Process worker. The other requests a whole NVIDIA GPU with at least 512 MiB free.
Both workers stay online, each with one slot. The driver submits **one run at a
time** to a fresh local server, waits for completion and checks the result before
moving on. This measures single-job latency on one host. It does not measure
concurrent throughput or the scheduler in isolation.

## Reproduce

Use a dedicated host with one full NVIDIA device, CUDA Toolkit 12, Docker and
Python 3.12. The Windows job reads `CUDA_PATH` to find the toolkit DLLs. Use
the matching CLI and Python wheel from [v0.12.6](https://github.com/BAIGUANGMEI/rustflow/releases/tag/v0.12.6).
Run from the repository root in the Python environment containing the wheel.

```sh
python -m pip install numpy==1.26.4 scipy==1.13.1 threadpoolctl==3.5.0
docker pull postgres:17-alpine
python benchmarks/workers/run.py ./rustflow --output target/my-worker-runs.json
python benchmarks/workers/worker_results.py target/my-worker-runs.json
```

On Windows, use the path to `rustflow.exe` in place of `./rustflow`. Pass
`--rounds 2` for a smoke test. The output must be a new file. The driver starts
a temporary PostgreSQL 17 container on loopback, a server with the API role and
in-memory messaging, and both workers. It ignores inherited Rustflow settings and
cleans up its processes and container on exit.

The [published records](../../docs/performance/0.12.6-workers/runs.json) use
Windows 11, PostgreSQL 17.12, Python 3.12.7, a Ryzen 9 9950X with MKL 2023.1
limited to 16 threads, and one GeForce RTX 5080 with driver 621.47 and
cuBLAS 12.9.1. The reference environment used Anaconda's MKL builds. PyPI wheels
can select a different BLAS library. Inspect `backends` in the output before
comparing machines.

## What runs

- The control launches the Python SDK flow and verifies the assigned environment.
  It does not import the numerical libraries or create a CUDA context. The GPU
  worker still acquires a lease and binds the board.
- The three numerical cases run 1, 8 or 32 calls to `C = A × B + C` on the same
  pair of dense 3,072 × 3,072 FP32 matrices. Each workflow creates fresh inputs
  and starts with zero C. Repeated calls reuse the buffers. GPU inputs are
  uploaded once and the final matrix is copied back once per flow.
- The CPU path uses [SciPy SGEMM](https://docs.scipy.org/doc/scipy/reference/generated/scipy.linalg.blas.sgemm.html).
  The GPU path uses [cuBLAS](https://docs.nvidia.com/cuda/archive/12.9.1/cublas/index.html)
  with `CUBLAS_PEDANTIC_MATH`. The script checks the CUDA UUID against
  `RUSTFLOW_GPU_UUIDS` and the worker inventory. The application selects the
  numerical library. Rustflow handles dispatch, device allocation and release.
- The input seed is 2026. Integers from −3 to 3 keep each partial sum within
  the exact integer range of FP32, even at 32 calls. The driver computes
  `(A @ B) × calls` once per case and checks the SHA-256 digest of every
  full output in column-major order. Wrong results, worker mismatches, failed
  runs or leases left behind invalidate the run. Device UUIDs stay local.

## Reading the results

The first two rounds (trial −2 and −1) warm the host and remain in the raw file.
Each subsequent round rotates the four cases and alternates which worker goes
first. Each of the eight combinations contributes 30 timed workflows, for 240
measurements plus 16 warmups. No outliers are removed. Each job starts a new
Python process, including after warmup.

| Field | Start and end |
| --- | --- |
| `e2e_ns` | From the deployment run POST to the first API observation of `completed`. Includes dispatch, process startup, imports, setup, transfers, the product digest, result file and status observation. The driver sleeps 10 ms between status requests. |
| `batch_ns` | Wall time from the first SGEMM call through the last call, synchronized on CUDA. Includes first-call library costs. Excludes buffer setup, host transfers and digesting. Null for controls. |

The driver checks the worker identity, digest and GPU release **after** the
completion timer stops. It also checks PostgreSQL run counts and remaining leases
at the end. The gap between these timers includes application work and cannot
be interpreted as scheduler overhead. The control comparison includes GPU
reservation and device checks but no numerical work.

P50 is the median. P95 is the 29th smallest observation out of 30 (nearest rank).
The end-to-end ratio divides the CPU median by the GPU median for the same batch.
These are descriptive statistics for this machine. The sample size limits the
precision of the tail estimate.

## Check and regenerate the published results

The table checks run with the Python standard library. Rendering the figures
also needs Matplotlib. The Chinese version uses Microsoft YaHei or an installed
Simplified Chinese font such as Noto Sans CJK SC.

```sh
python benchmarks/workers/test_measurements.py
python benchmarks/workers/worker_results.py --check
python -m pip install matplotlib==3.9.2
python benchmarks/workers/figure.py
python benchmarks/workers/figure.py --zh
```

To plot a new dataset without changing the published figures, pass its path as
the first argument and set `--output target/my-worker-runs.svg`.
