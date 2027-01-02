//! Container [`InfraDriver`] executing flow runs inside Docker containers via `bollard`.

use std::fmt;
use std::time::Duration;

use async_trait::async_trait;
use bollard::Docker;
use bollard::container::{AttachContainerResults, LogOutput};
use bollard::models::{ContainerCreateBody, DeviceRequest, HostConfig};
use bollard::query_parameters::{
    AttachContainerOptions, CreateContainerOptions, LogsOptions, RemoveContainerOptions,
    StartContainerOptions, WaitContainerOptions,
};
use futures_util::StreamExt;
use futures_util::future::Either;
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

    async fn remove_container_best_effort(&self, container_id: &str) -> bool {
        let opts = RemoveContainerOptions {
            force: true,
            ..Default::default()
        };
        if let Err(err) = self.docker.remove_container(container_id, Some(opts)).await {
            tracing::warn!(%container_id, error = %err, "failed to remove docker job container");
            return false;
        }
        true
    }

    // Read raw stdout/stderr before the logging driver can transcode them.
    // In particular, json-file can replace UTF-8 code points split over its
    // record boundary. Attach before start so short jobs cannot race us.
    async fn attach_output(&self, container_id: &str) -> Option<AttachContainerResults> {
        let opts = AttachContainerOptions {
            stream: true,
            stdout: true,
            stderr: true,
            ..Default::default()
        };
        let attach = self.docker.attach_container(container_id, Some(opts));
        match tokio::time::timeout(Duration::from_secs(5), attach).await {
            Ok(Ok(attached)) => return Some(attached),
            Ok(Err(err)) => {
                tracing::warn!(%container_id, error = %err, "Docker attach failed, falling back to container logs")
            }
            Err(_) => {
                tracing::warn!(%container_id, "Docker attach timed out, falling back to container logs")
            }
        }
        None
    }

    async fn read_logs(
        &self,
        container_id: &str,
        attached: Option<AttachContainerResults>,
        stdout: &mut OutputCapture,
        stderr: &mut OutputCapture,
    ) {
        let opts = LogsOptions {
            stdout: true,
            stderr: true,
            follow: true,
            ..Default::default()
        };
        let mut stream = match attached {
            Some(attachment) => Either::Left(attachment.output),
            None => Either::Right(self.docker.logs(container_id, Some(opts))),
        };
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
        let mut job = job;
        let gpu = job.apply_gpu_binding()?;
        let native = gpu.is_some();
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
                device_requests: gpu.map(|ids| {
                    vec![DeviceRequest {
                        driver: Some("nvidia".into()),
                        device_ids: Some(ids),
                        capabilities: Some(vec![vec!["gpu".into()]]),
                        ..Default::default()
                    }]
                }),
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
                RustflowError::InvalidInput(format!("docker create_container failed: {err}"))
            })?;
        let container_id = created.id;

        // We need the ID returned by create to clean up. If cancelled during
        // creation, never send start. Once sent, a stalled start can be
        // interrupted and the same ID force-removed in either state.
        let launch = async {
            let attached = self.attach_output(&container_id).await;
            if cancel.is_cancelled() {
                return None;
            }
            Some(
                self.docker
                    .start_container(&container_id, None::<StartContainerOptions>)
                    .await
                    .map(|_| attached),
            )
        };
        let start = tokio::select! {
            biased;
            () = cancel.cancelled() => None,
            result = launch => result,
        };
        let attached = match start {
            Some(Ok(attached)) => attached,
            Some(Err(err)) => {
                let removed = self.remove_container_best_effort(&container_id).await;
                let detail = format!("docker start_container failed: {err}");
                return Err(if removed && native {
                    RustflowError::InvalidInput(detail)
                } else {
                    RustflowError::Internal(detail)
                });
            }
            None => {
                if !self.remove_container_best_effort(&container_id).await && native {
                    return Err(RustflowError::Internal(
                        "GPU container startup cancellation unconfirmed".into(),
                    ));
                }
                return Ok(ExecutionReport {
                    exit_code: None,
                    stdout_tail: String::new(),
                    stderr_tail: "docker container cancelled during startup".to_string(),
                    success: false,
                });
            }
        };

        let mut stdout = OutputCapture::new(LogStream::Stdout, log_tx.clone());
        let mut stderr = OutputCapture::new(LogStream::Stderr, log_tx);
        let mut wait_stream = self
            .docker
            .wait_container(&container_id, None::<WaitContainerOptions>);
        let outcome = tokio::select! {
            () = cancel.cancelled() => None,
            next = with_output(
                wait_stream.next(),
                self.read_logs(&container_id, attached, &mut stdout, &mut stderr),
                LOG_DRAIN_TIMEOUT,
            ) => Some(next),
        };
        let stdout_tail = stdout.finish();
        let mut stderr_tail = stderr.finish();
        let removed = self.remove_container_best_effort(&container_id).await;
        if native
            && !removed
            && !matches!(
                &outcome,
                Some(Some(
                    Ok(_) | Err(bollard::errors::Error::DockerContainerWaitError { .. })
                ))
            )
        {
            return Err(RustflowError::Internal(
                "GPU container exit unconfirmed".into(),
            ));
        }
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

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    #[ignore = "requires an NVIDIA GPU, a local GPU-capable Docker engine and python:3.12-slim"]
    async fn nvidia_device_request_runs_cuda_kernel() {
        let id = rustflow_gpu::discover().unwrap().remove(0).uuid;
        let driver = DockerDriver::connect_local(None).unwrap();
        let mut job=crate::render_job_template(
            r#"{"image":"python:3.12-slim","env":{"NVIDIA_VISIBLE_DEVICES":"all"},"gpu":{"count":1}}"#,
            &rustflow_proto::v1::FlowRunMessage::default(),"http://localhost"
        ).unwrap();
        job.gpu.as_mut().unwrap().ids = vec![id];
        job.command = vec![
            "python".into(),
            "-c".into(),
            include_str!("../../../scripts/test_gpu.py").into(),
            "--kernel-only".into(),
        ];
        let result = driver.execute(job, CancellationToken::new()).await.unwrap();
        assert!(result.success, "{}", result.stderr_tail);
        assert_eq!(result.stdout_tail.trim(), "25280");
    }
}
