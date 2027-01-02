//! Keep blocking driver calls off the async executor.
use rustflow_core::{Result, RustflowError, gpu::GpuDevice};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;

pub(super) async fn sample() -> Result<Vec<GpuDevice>> {
    // A wedged driver call must not spawn unbounded blocking threads on each tick.
    static PROBE: std::sync::LazyLock<Arc<Semaphore>> =
        std::sync::LazyLock::new(|| Arc::new(Semaphore::new(1)));
    let permit = tokio::time::timeout(Duration::from_secs(1), PROBE.clone().acquire_owned())
        .await
        .map_err(|_| RustflowError::Internal("GPU probe already active".into()))?
        .map_err(|_| RustflowError::Internal("GPU probe stopped".into()))?;
    tokio::time::timeout(
        Duration::from_secs(2),
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            rustflow_gpu::discover()
        }),
    )
    .await
    .map_err(|_| RustflowError::Internal("NVML probe timed out".into()))?
    .map_err(|e| RustflowError::Internal(format!("GPU agent failed: {e}")))?
}

pub(super) async fn heartbeat_sample() -> String {
    match sample().await {
        Ok(devices) => serde_json::json!(devices).to_string(),
        Err(e) => {
            tracing::warn!(error=%e,"invalidating GPU inventory");
            "[]".into()
        }
    }
}
