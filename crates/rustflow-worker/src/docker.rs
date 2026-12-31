//! Container [`InfraDriver`] executing flow runs inside Docker containers via `bollard`.

use std::fmt;
use std::time::Duration;

use async_trait::async_trait;
use bollard::Docker;
use bollard::container::LogOutput;
use bollard::models::{ContainerCreateBody, HostConfig};
use bollard::query_parameters::{
    CreateContainerOptions, LogsOptions, RemoveContainerOptions, StartContainerOptions,
    WaitContainerOptions,
};
use futures_util::StreamExt;
use rustflow_core::{Result, RustflowError};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::driver::{ExecutionReport, InfraDriver, LogLineSender, LogStream, RenderedJob};
use crate::output::{OutputCapture, with_output};

const LOG_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

/// Executes jobs as ephemeral Docker containers, capturing bounded stdout/stderr tails
/// and force-removing every container on completion, error, or cancellation.
#[derive(Clone)]
pub struct DockerDriver {
    docker: Docker,
    default_image: Option<String>,
}

impl fmt::Debug for DockerDriver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DockerDriver")
            .field("default_image", &self.default_image)
            .finish()
    }
}

impl DockerDriver {
    /// Connects to the local Docker daemon (Unix socket on Linux/macOS, named pipe on Windows).
    pub fn connect_local(default_image: Option<String>) -> Result<Self> {
        let docker = Docker::connect_with_local_defaults().map_err(|err| {
            RustflowError::Internal(format!("failed to connect to local Docker daemon: {err}"))
        })?;
        Ok(Self {
            docker,
            default_image,
        })
    }

    /// Wraps an already configured [`Docker`] client.
    #[must_use]
    pub fn new(docker: Docker, default_image: Option<String>) -> Self {
        Self {
            docker,
            default_image,
        }
    }

    async fn remove_container_best_effort(&self, container_id: &str) {
        let opts = RemoveContainerOptions {
            force: true,
            ..Default::default()
        };
        if let Err(err) = self.docker.remove_container(container_id, Some(opts)).await {
            tracing::warn!(%container_id, error = %err, "failed to remove docker job container");
        }
    }

    async fn read_logs(
        &self,
        container_id: &str,
        stdout: &mut OutputCapture,
        stderr: &mut OutputCapture,
    ) {
        let opts = LogsOptions {
            stdout: true,
            stderr: true,
            follow: true,
            ..Default::default()
        };
        let mut stream = self.docker.logs(container_id, Some(opts));
        while let Some(item) = stream.next().await {
            match item {
                Ok(LogOutput::StdOut { message } | LogOutput::Console { message }) => {
                    stdout.push(&message)
                }
                Ok(LogOutput::StdErr { message }) => stderr.push(&message),
                Ok(LogOutput::StdIn { .. }) => {}
                Err(err) => {
                    tracing::warn!(%container_id, error = %err, "error streaming docker container logs");
                    break;
                }
            }
        }
    }
}

#[async_trait]
impl InfraDriver for DockerDriver {
    fn driver_type(&self) -> &'static str {
        "docker"
    }

    async fn execute(
        &self,
        job: RenderedJob,
        cancel: CancellationToken,
    ) -> Result<ExecutionReport> {
        self.execute_with_logs(job, cancel, None).await
    }

    async fn execute_with_logs(
        &self,
        job: RenderedJob,
        cancel: CancellationToken,
        log_tx: Option<LogLineSender>,
    ) -> Result<ExecutionReport> {
        if cancel.is_cancelled() {
            return Ok(ExecutionReport {
                exit_code: None,
                stdout_tail: String::new(),
                stderr_tail: "docker container cancelled before start".to_string(),
                success: false,
            });
        }
        let image = job
            .image
            .or_else(|| self.default_image.clone())
            .ok_or_else(|| {
                RustflowError::InvalidInput(
                    "docker job requires `image` in base_job_template or --default-image"
                        .to_string(),
                )
            })?;

        let container_name = format!("rustflow-job-{}", Uuid::now_v7().simple());
        let env: Vec<String> = job
            .env
            .into_iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect();

        let body = ContainerCreateBody {
            image: Some(image),
            cmd: (!job.command.is_empty()).then_some(job.command),
            working_dir: job.working_dir.map(|p| p.to_string_lossy().into_owned()),
            env: Some(env),
            // Keep auto_remove=false so stdout/stderr logs can be fetched after exit
            // before explicit force removal.
            host_config: Some(HostConfig {
                auto_remove: Some(false),
                network_mode: job.network_mode,
                ..Default::default()
            }),
            ..Default::default()
        };

        let create_opts = CreateContainerOptions {
            name: Some(container_name),
            ..Default::default()
        };

        let created = self
            .docker
            .create_container(Some(create_opts), body)
            .await
            .map_err(|err| {
                RustflowError::Internal(format!("docker create_container failed: {err}"))
            })?;
        let container_id = created.id;

        // We need the ID returned by create to clean up. If cancelled during
        // creation, never send start. Once sent, a stalled start can be
        // interrupted and the same ID force-removed in either state.
        let start = tokio::select! {
            biased;
            () = cancel.cancelled() => {
                self.remove_container_best_effort(&container_id).await;
                return Ok(ExecutionReport {
                    exit_code: None,
                    stdout_tail: String::new(),
                    stderr_tail: "docker container cancelled during startup".to_string(),
                    success: false,
                });
            }
            result = self.docker.start_container(&container_id, None::<StartContainerOptions>) => result,
        };
        if let Err(err) = start {
            self.remove_container_best_effort(&container_id).await;
            return Err(RustflowError::Internal(format!(
                "docker start_container failed: {err}"
            )));
        }

        let mut stdout = OutputCapture::new(LogStream::Stdout, log_tx.clone());
        let mut stderr = OutputCapture::new(LogStream::Stderr, log_tx);
        let mut wait_stream = self
            .docker
            .wait_container(&container_id, None::<WaitContainerOptions>);
        let outcome = tokio::select! {
            () = cancel.cancelled() => None,
            next = with_output(
                wait_stream.next(),
                self.read_logs(&container_id, &mut stdout, &mut stderr),
                LOG_DRAIN_TIMEOUT,
            ) => Some(next),
        };
        let stdout_tail = stdout.finish();
        let mut stderr_tail = stderr.finish();
        self.remove_container_best_effort(&container_id).await;
        let Some(exit_code_result) = outcome else {
            return Ok(ExecutionReport {
                exit_code: None,
                stdout_tail,
                stderr_tail: "docker container cancelled".to_string(),
                success: false,
            });
        };

        let exit_code = match exit_code_result {
            Some(Ok(resp)) => i32::try_from(resp.status_code).ok(),
            // Bollard surfaces any non-zero container exit status as `DockerContainerWaitError`.
            Some(Err(bollard::errors::Error::DockerContainerWaitError { error, code })) => {
                if !error.trim().is_empty() && stderr_tail.is_empty() {
                    stderr_tail = crate::output::tail_string(error.as_bytes());
                }
                i32::try_from(code).ok()
            }
            Some(Err(err)) => {
                return Err(RustflowError::Internal(format!(
                    "docker wait_container failed: {err}"
                )));
            }
            None => None,
        };

        Ok(ExecutionReport {
            exit_code,
            stdout_tail,
            stderr_tail,
            success: exit_code == Some(0),
        })
    }
}
