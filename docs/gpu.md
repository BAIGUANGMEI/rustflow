# Native NVIDIA devices

Run `rustflow gpu list` on a Windows or Linux worker host to inspect full GPUs as JSON. This command loads the installed NVIDIA driver via NVML on demand. It does not need the CUDA SDK, a running server or database credentials. CPU workflows do not load NVML.

Each record contains the physical GPU UUID, model, total and free bytes, and optional utilization (percent), temperature (°C) and power (mW). A missing metric is reported as `null`. Memory availability is a snapshot, never a reservation. MIG-enabled parents and parents with a pending MIG mode change are excluded. A missing driver or a failed identity query returns a nonzero exit code.

Use `cargo test -p rustflow-gpu --lib -- --ignored --nocapture` on hardware to check discovery. Regular tests do not require a GPU.
