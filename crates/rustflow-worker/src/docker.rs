//! Container [`InfraDriver`] executing flow runs inside Docker containers via `bollard`.

use std::fmt;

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

use crate::driver::{ExecutionReport, InfraDriver, LogLine, LogLineSender, LogStream, RenderedJob};

const OUTPUT_TAIL_LIMIT_BYTES: usize = 4_096;
const MAX_LINE_BYTES: usize = 64 * 1024;

fn append_tail(buf: &mut Vec<u8>, bytes: &[u8]) {
    buf.extend_from_slice(bytes);
    if buf.len() > OUTPUT_TAIL_LIMIT_BYTES {
        let drop_len = buf.len() - OUTPUT_TAIL_LIMIT_BYTES;
        buf.drain(..drop_len);
    }
}

fn push_line_chunk(
    pending: &mut Vec<u8>,
    tail: &mut Vec<u8>,
    chunk: &[u8],
    stream: LogStream,
    log_tx: Option<&LogLineSender>,
    dropped_lines: &mut u64,
) {
    append_tail(tail, chunk);
    let Some(tx) = log_tx else {
        return;
    };
    let mut rest = chunk;
    while !rest.is_empty() {
        let space = MAX_LINE_BYTES.saturating_sub(pending.len());
        let nl_pos = rest.iter().position(|&b| b == b'\n');
        match nl_pos {
            Some(pos) if pos <= space => {
                pending.extend_from_slice(&rest[..pos]);
                if pending.last() == Some(&b'\r') {
                    pending.pop();
                }
                let line = String::from_utf8_lossy(pending).into_owned();
                if tx.try_send(LogLine { stream, line }).is_err() {
                    *dropped_lines += 1;
                }
                pending.clear();
                rest = &rest[pos + 1..];
            }
            _ => {
                let take = rest.len().min(space);
                pending.extend_from_slice(&rest[..take]);
                rest = &rest[take..];
                if pending.len() >= MAX_LINE_BYTES {
                    let line = String::from_utf8_lossy(pending).into_owned();
                    if tx.try_send(LogLine { stream, line }).is_err() {
                        *dropped_lines += 1;
                    }
                    pending.clear();
                }
            }
        }
    }
}

fn flush_pending_line(
    pending: &mut Vec<u8>,
    stream: LogStream,
    log_tx: Option<&LogLineSender>,
    dropped_lines: &mut u64,
) {
    if pending.is_empty() {
        return;
    }
    if let Some(tx) = log_tx {
        if pending.last() == Some(&b'\r') {
            pending.pop();
        }
        let line = String::from_utf8_lossy(pending).into_owned();
        if tx.try_send(LogLine { stream, line }).is_err() {
            *dropped_lines += 1;
        }
    }
    pending.clear();
}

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

    fn spawn_live_log_stream(
        &self,
        container_id: String,
        log_tx: Option<LogLineSender>,
    ) -> tokio::task::JoinHandle<(String, String)> {
        let docker = self.docker.clone();
        tokio::spawn(async move {
            let opts = LogsOptions {
                stdout: true,
                stderr: true,
                follow: true,
                ..Default::default()
            };
            let mut stream = docker.logs(&container_id, Some(opts));
            let mut stdout_tail = Vec::new();
            let mut stderr_tail = Vec::new();
            let mut stdout_pending = Vec::new();
            let mut stderr_pending = Vec::new();
            let mut dropped_lines = 0u64;

            while let Some(item) = stream.next().await {
                match item {
                    Ok(LogOutput::StdOut { message }) => push_line_chunk(
                        &mut stdout_pending,
                        &mut stdout_tail,
                        &message,
                        LogStream::Stdout,
                        log_tx.as_ref(),
                        &mut dropped_lines,
                    ),
                    Ok(LogOutput::StdErr { message }) => push_line_chunk(
                        &mut stderr_pending,
                        &mut stderr_tail,
                        &message,
                        LogStream::Stderr,
                        log_tx.as_ref(),
                        &mut dropped_lines,
                    ),
                    Ok(_) => {}
                    Err(err) => {
                        tracing::warn!(%container_id, error = %err, "error streaming docker container logs");
                        break;
                    }
                }
            }

            flush_pending_line(
                &mut stdout_pending,
                LogStream::Stdout,
                log_tx.as_ref(),
                &mut dropped_lines,
            );
            flush_pending_line(
                &mut stderr_pending,
                LogStream::Stderr,
                log_tx.as_ref(),
                &mut dropped_lines,
            );
            if dropped_lines > 0 {
                tracing::warn!(%container_id, dropped_lines, "dropped docker log lines because live log channel was full or closed");
            }

            (
                String::from_utf8_lossy(&stdout_tail).into_owned(),
                String::from_utf8_lossy(&stderr_tail).into_owned(),
            )
        })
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

        if let Err(err) = self
            .docker
            .start_container(&container_id, None::<StartContainerOptions>)
            .await
        {
            self.remove_container_best_effort(&container_id).await;
            return Err(RustflowError::Internal(format!(
                "docker start_container failed: {err}"
            )));
        }

        let log_task = self.spawn_live_log_stream(container_id.clone(), log_tx);

        let mut wait_stream = self
            .docker
            .wait_container(&container_id, None::<WaitContainerOptions>);

        let exit_code_result = tokio::select! {
            () = cancel.cancelled() => {
                self.remove_container_best_effort(&container_id).await;
                log_task.abort();
                return Ok(ExecutionReport {
                    exit_code: None,
                    stdout_tail: String::new(),
                    stderr_tail: "docker container cancelled".to_string(),
                    success: false,
                });
            }
            next = wait_stream.next() => next,
        };

        let (stdout_tail, mut stderr_tail) = log_task.await.unwrap_or_default();
        self.remove_container_best_effort(&container_id).await;

        let exit_code = match exit_code_result {
            Some(Ok(resp)) => i32::try_from(resp.status_code).ok(),
            // Bollard surfaces any non-zero container exit status as `DockerContainerWaitError`.
            Some(Err(bollard::errors::Error::DockerContainerWaitError { error, code })) => {
                if !error.trim().is_empty() && stderr_tail.is_empty() {
                    stderr_tail = error;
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

    #[test]
    fn push_line_chunk_caps_newline_free_output_at_max_line_bytes() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let mut pending = Vec::new();
        let mut tail = Vec::new();
        let huge = vec![b'x'; MAX_LINE_BYTES + 123];
        let mut dropped_lines = 0u64;
        push_line_chunk(
            &mut pending,
            &mut tail,
            &huge,
            LogStream::Stdout,
            Some(&tx),
            &mut dropped_lines,
        );
        assert_eq!(pending.len(), 123);
        let first = rx.try_recv().expect("flushed capped line");
        assert_eq!(first.line.len(), MAX_LINE_BYTES);
        flush_pending_line(
            &mut pending,
            LogStream::Stdout,
            Some(&tx),
            &mut dropped_lines,
        );
        assert_eq!(dropped_lines, 0);
        let second = rx.try_recv().expect("flushed remainder");
        assert_eq!(second.line.len(), 123);
        assert!(pending.is_empty());
    }
}
