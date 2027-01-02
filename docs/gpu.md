# Native NVIDIA devices

Run `rustflow gpu list` on a Windows or Linux worker host to inspect full GPUs as JSON. This command loads the installed NVIDIA driver via NVML on demand. It does not need the CUDA SDK, a running server or database credentials. CPU workflows do not load NVML.

Each record contains the physical GPU UUID, model, total and free bytes, and optional utilization (percent), temperature (°C) and power (mW). A missing metric is reported as `null`. Memory availability is a snapshot, never a reservation. MIG-enabled parents and parents with a pending MIG mode change are excluded. A missing driver or a failed identity query returns a nonzero exit code.

Use `cargo test -p rustflow-gpu --lib -- --ignored --nocapture` on hardware to check discovery. Regular tests do not require a GPU.

## Worker telemetry

Start a native agent with `rustflow worker start --pool <pool> --name <name> --driver process --gpu`. The Docker driver is also supported on a host with a local daemon. Use a separate pool for Kubernetes. The flag is opt-in. Startup fails if no eligible device can be sampled. A GPU-enabled worker publishes inventory in `metadata.gpu_inventory` with each heartbeat. The server records `sampled_at` and `devices` for the current session. A failed poll publishes an empty list. Treat samples from disconnected workers as historical.

This reports physical GPU identifiers to users who can view the worker roster. Only enable it for trusted workers.

## Exclusive leases and upgrade order

The storage layer recognizes a top-level `gpu` object in a process or Docker pool template. A request such as `{"gpu":{"count":2}}` requires two whole devices on one host. Upgrade all servers and workers before adding a requirement. Legacy pollers on an upgraded server cannot claim GPU work. Native execution requires a worker with the binding protocol.

A single database transaction checks a fresh worker snapshot, claims one scheduled run and reserves all requested UUIDs. A competing claim rolls back completely. A pending assignment invalidated before activation frees its devices. Once activated, allocation survives worker disconnects and run state changes. Only release after confirmed exit. Device ownership applies to Rustflow jobs using the same control database, not unrelated applications or other installations.

## Placement

`rustflow gpu plan --count 1 --min-memory-mib 12288 --min-free-mib 1024` previews a local placement using current hardware. It neither queries server leases nor reserves a card. Inspect the `placement.selected` array and rejection counts. An empty array means the complete set could not be placed.

Use the same constraints in a pool, for example `{"gpu":{"count":1,"min_memory_mib":12288,"min_free_mib":1024}}`. The optional `model` matches the full NVML name ignoring ASCII case. Both thresholds are **per device**, in binary MiB. The scheduler filters ineligible and leased devices, then prefers the smallest adequate total capacity, more free memory and finally UUID order. Use actual NVML capacity instead of nominal advertised memory. These are admission thresholds, never hard memory limits.

## Native launch

Use a dedicated process or Docker work pool. Keep the usual flow command and add the GPU request at the top level of its job template. For example, run `rustflow worker start --pool cuda --name host-a --driver process --gpu` against a pool with this template.

```json
{
  "command": ["python", "/jobs/workflow.py"],
  "gpu": {"count": 1, "min_memory_mib": 8192, "min_free_mib": 1024}
}
```

The server requires the matching native driver and a fresh sample. The worker activates the claimed UUIDs once, checks local availability again and passes the exact list through `CUDA_VISIBLE_DEVICES`, `NVIDIA_VISIBLE_DEVICES` and `RUSTFLOW_GPU_UUIDS`. Docker also receives an NVIDIA DeviceRequest with explicit device IDs. Use a local NVIDIA-enabled Docker daemon and keep the job in the foreground. Process visibility relies on trusted code. Do not run untrusted jobs, leave detached children behind, or assign the same boards to an unrelated scheduler.

A confirmed exit, including a failed foreground process, releases the original claim. An uncertain exit or lost activation reply retains the reservation. Check the host before clearing a held lease. An offline worker or completed flow alone is insufficient evidence that the process stopped.

With the Python SDK installed, run `python scripts/test_gpu.py target/debug/rustflow` to start a disposable Process worker and validate a small CUDA kernel (compute capability 8.0 or newer). For a local Docker daemon with `python:3.12-slim` already pulled, run `cargo test -p rustflow-worker --all-features --lib nvidia_device_request_runs_cuda_kernel -- --ignored`. Both checks compare the physical CUDA UUID with the assigned UUID.

## Workbench

In Work Pools, edit a Process or Docker template and choose **Add GPU requirement**. Set the per-run count and optional per-device thresholds. Expand a device UUID to copy it. The worker roster shows measured load and memory separately from lease ownership. Select a lease to inspect the corresponding run. The placement explanation covers hardware admission only. Pool, queue and deployment concurrency limits still apply.

`GET /api/v1/work-pools/{id}/workers` returns a nullable `gpu` section with the pool request, a worker-ID map of eligibility and a lease list. Cross-pool holds on visible boards are included. Worker registration session credentials are omitted from this endpoint. A worker sample expires after 15 seconds. Treat previously rendered values as a snapshot if polling is disabled or a refresh fails.
