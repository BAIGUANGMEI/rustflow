# Native NVIDIA devices

Run `rustflow gpu list` on a Windows or Linux worker host to inspect full GPUs as JSON. This command loads the installed NVIDIA driver via NVML on demand. It does not need the CUDA SDK, a running server or database credentials. CPU workflows do not load NVML.

Each record contains the physical GPU UUID, model, total and free bytes, and optional utilization (percent), temperature (°C) and power (mW). A missing metric is reported as `null`. Memory availability is a snapshot, never a reservation. MIG-enabled parents and parents with a pending MIG mode change are excluded. A missing driver or a failed identity query returns a nonzero exit code.

Use `cargo test -p rustflow-gpu --lib -- --ignored --nocapture` on hardware to check discovery. Regular tests do not require a GPU.

## Worker telemetry

Start a native agent with `rustflow worker start --pool <pool> --name <name> --driver process --gpu`. The Docker driver is also supported on a host with a local daemon. Use a separate pool for Kubernetes. The flag is opt-in. Startup fails if no eligible device can be sampled. A GPU-enabled worker publishes inventory in `metadata.gpu_inventory` with each heartbeat. The server records `sampled_at` and `devices` for the current session. A failed poll publishes an empty list. Treat samples from disconnected workers as historical.

This reports physical GPU identifiers to users who can view the worker roster. Only enable it for trusted workers.
