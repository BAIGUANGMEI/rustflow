//! Pluggable execution infrastructure driver trait (`Process`, future `Docker` / `Kubernetes`).

use std::collections::HashMap;
use std::fmt::Debug;
use std::path::PathBuf;

use async_trait::async_trait;
use rustflow_core::Result;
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
