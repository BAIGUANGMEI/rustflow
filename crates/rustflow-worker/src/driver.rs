//! Pluggable execution infrastructure driver trait (`Process`, future `Docker` / `Kubernetes`).

use std::collections::HashMap;
use std::fmt::Debug;
use std::path::PathBuf;

use async_trait::async_trait;
use rustflow_core::{Result, RustflowError, gpu::GpuRequest};
use tokio::sync::mpsc::Sender;
use tokio_util::sync::CancellationToken;

/// Output stream originating from a running job subprocess or container.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum LogStream {
    Stdout,
    Stderr,
}

impl LogStream {
    #[must_use]
    pub const fn level(self) -> &'static str {
        match self {
            Self::Stdout => "INFO",
            Self::Stderr => "ERROR",
        }
    }
}

/// Live output without the LF or CRLF delimiter. The built-in process and
/// container drivers split oversized lines into UTF-8 fragments of at most 64 KiB.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogLine {
    pub stream: LogStream,
    pub line: String,
}

/// Bounded channel sender carrying live driver output lines back to the worker.
pub type LogLineSender = Sender<LogLine>;

/// Concrete infrastructure job rendered from a work pool's `base_job_template`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RenderedJob {
    pub gpu: Option<GpuBinding>,
    pub command: Vec<String>,
    pub working_dir: Option<PathBuf>,
    pub env: HashMap<String, String>,
    pub image: Option<String>,
    pub network_mode: Option<String>,
    pub namespace: Option<String>,
    pub service_account: Option<String>,
}

/// A template can request devices but cannot supply the physical IDs.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GpuBinding {
    pub(crate) request: GpuRequest,
    pub(crate) ids: Vec<String>,
}

impl RenderedJob {
    /// Fail closed on unactivated templates and override case variants on Windows.
    pub(crate) fn apply_gpu_binding(&mut self) -> Result<Option<Vec<String>>> {
        let Some(gpu) = &self.gpu else {
            return Ok(None);
        };
        let ids = &gpu.ids;
        let mut seen = std::collections::HashSet::new();
        if ids.is_empty()
            || ids.len() != gpu.request.count as usize
            || ids
                .iter()
                .any(|id| !rustflow_core::gpu::valid_gpu_id(id) || !seen.insert(id))
        {
            return Err(RustflowError::InvalidInput(
                "missing or invalid GPU activation".into(),
            ));
        }
        let keys = [
            "CUDA_VISIBLE_DEVICES",
            "NVIDIA_VISIBLE_DEVICES",
            "RUSTFLOW_GPU_UUIDS",
        ];
        self.env
            .retain(|k, _| !keys.iter().any(|key| k.eq_ignore_ascii_case(key)));
        let joined = ids.join(",");
        for key in keys {
            self.env.insert(key.into(), joined.clone());
        }
        Ok(Some(ids.clone()))
    }
}

/// Summary captured after a driver completes executing a job.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecutionReport {
    pub exit_code: Option<i32>,
    pub stdout_tail: String,
    pub stderr_tail: String,
    pub success: bool,
}

/// Abstraction over execution substrates launching flow run workloads.
#[async_trait]
pub trait InfraDriver: Send + Sync + Debug {
    /// Short driver name (e.g., `"process"`, `"docker"`, `"kubernetes"`).
    fn driver_type(&self) -> &'static str;

    /// Executes `job` until completion or cancellation.
    async fn execute(&self, job: RenderedJob, cancel: CancellationToken)
    -> Result<ExecutionReport>;

    /// Executes `job` while optionally streaming `stdout`/`stderr` lines live into `log_tx`.
    async fn execute_with_logs(
        &self,
        job: RenderedJob,
        cancel: CancellationToken,
        _log_tx: Option<LogLineSender>,
    ) -> Result<ExecutionReport> {
        self.execute(job, cancel).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn template_cannot_choose_its_own_devices() {
        let mut job=crate::render_job_template(r#"{"command":["test"],"env":{"cuda_visible_devices":"all","NVIDIA_VISIBLE_DEVICES":"all"},"gpu":{"count":1}}"#, &rustflow_proto::v1::FlowRunMessage::default(),"http://localhost").unwrap();
        assert!(job.apply_gpu_binding().is_err());
        let id = "GPU-12345678-1111-1111-1111-123456789abc";
        job.gpu.as_mut().unwrap().ids = vec![id.into()];
        assert_eq!(job.apply_gpu_binding().unwrap().unwrap(), [id]);
        assert!(!job.env.contains_key("cuda_visible_devices"));
        for key in [
            "CUDA_VISIBLE_DEVICES",
            "NVIDIA_VISIBLE_DEVICES",
            "RUSTFLOW_GPU_UUIDS",
        ] {
            assert_eq!(job.env[key], id);
        }
        job.gpu.as_mut().unwrap().ids = vec!["all".into()];
        assert!(job.apply_gpu_binding().is_err());
    }
}
