//! Pluggable execution infrastructure driver trait (`Process`, future `Docker` / `Kubernetes`).

use std::collections::HashMap;
use std::fmt::Debug;
use std::path::PathBuf;

use async_trait::async_trait;
use rustflow_core::Result;
use tokio_util::sync::CancellationToken;

/// Concrete infrastructure job rendered from a work pool's `base_job_template`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RenderedJob {
    pub command: Vec<String>,
    pub working_dir: Option<PathBuf>,
    pub env: HashMap<String, String>,
    pub image: Option<String>,
    pub network_mode: Option<String>,
    pub namespace: Option<String>,
    pub service_account: Option<String>,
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
}
