//! Local subprocess [`InfraDriver`] spawning OS processes with live line streaming
//! and bounded stdout/stderr tail capture.

use std::process::Stdio;
use std::time::Duration;

use async_trait::async_trait;
use rustflow_core::{Result, RustflowError};
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

use crate::driver::{ExecutionReport, InfraDriver, LogLine, LogLineSender, LogStream, RenderedJob};

const OUTPUT_TAIL_LIMIT_BYTES: usize = 4_096;
const CANCEL_DRAIN_TIMEOUT: Duration = Duration::from_millis(200);

fn append_tail(buf: &mut Vec<u8>, bytes: &[u8]) {
    buf.extend_from_slice(bytes);
    if buf.len() > OUTPUT_TAIL_LIMIT_BYTES {
        let drop_len = buf.len() - OUTPUT_TAIL_LIMIT_BYTES;
        buf.drain(..drop_len);
    }
}

async fn read_stream_lines<R>(reader: R, stream: LogStream, log_tx: Option<LogLineSender>) -> String
where
    R: AsyncRead + Unpin,
{
    let mut lines = BufReader::new(reader).lines();
    let mut tail = Vec::new();
    while let Ok(Some(line)) = lines.next_line().await {
        append_tail(&mut tail, line.as_bytes());
        append_tail(&mut tail, b"\n");
        if let Some(ref tx) = log_tx {
            let _ = tx.send(LogLine { stream, line });
        }
    }
    String::from_utf8_lossy(&tail).into_owned()
}

/// Executes jobs as local child processes using `tokio::process::Command`.
#[derive(Copy, Clone, Debug, Default)]
pub struct ProcessDriver;

#[async_trait]
impl InfraDriver for ProcessDriver {
    fn driver_type(&self) -> &'static str {
        "process"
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
        let Some((program, args)) = job.command.split_first() else {
            return Err(RustflowError::InvalidInput(
                "cannot execute job with empty command".to_string(),
            ));
        };

        let mut cmd = Command::new(program);
        cmd.args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .envs(&job.env);

        if let Some(ref dir) = job.working_dir {
            cmd.current_dir(dir);
        }

        let mut child = cmd.spawn().map_err(|err| {
            RustflowError::Internal(format!("failed to spawn process `{program}`: {err}"))
        })?;

        let stdout_task = child.stdout.take().map(|stdout| {
            tokio::spawn(read_stream_lines(stdout, LogStream::Stdout, log_tx.clone()))
        });
        let stderr_task = child
            .stderr
            .take()
            .map(|stderr| tokio::spawn(read_stream_lines(stderr, LogStream::Stderr, log_tx)));

        let wait_res = tokio::select! {
            () = cancel.cancelled() => {
                let _ = child.kill().await;
                let _ = child.wait().await;
                let stdout_tail = match stdout_task {
                    Some(handle) => tokio::time::timeout(CANCEL_DRAIN_TIMEOUT, handle)
                        .await
                        .ok()
                        .and_then(std::result::Result::ok)
                        .unwrap_or_default(),
                    None => String::new(),
                };
                let _ = match stderr_task {
                    Some(handle) => tokio::time::timeout(CANCEL_DRAIN_TIMEOUT, handle).await.ok(),
                    None => None,
                };
                return Ok(ExecutionReport {
                    exit_code: None,
                    stdout_tail,
                    stderr_tail: "process cancelled".to_string(),
                    success: false,
                });
            }
            res = child.wait() => {
                res.map_err(|err| {
                    RustflowError::Internal(format!("failed awaiting process `{program}`: {err}"))
                })?
            }
        };

        let stdout_tail = match stdout_task {
            Some(handle) => handle.await.unwrap_or_default(),
            None => String::new(),
        };
        let stderr_tail = match stderr_task {
            Some(handle) => handle.await.unwrap_or_default(),
            None => String::new(),
        };

        Ok(ExecutionReport {
            exit_code: wait_res.code(),
            stdout_tail,
            stderr_tail,
            success: wait_res.success(),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use tokio::sync::mpsc;

    use super::*;

    fn emit_lines_command() -> Vec<String> {
        if cfg!(windows) {
            vec![
                "powershell".to_string(),
                "-NoProfile".to_string(),
                "-Command".to_string(),
                "Write-Output 'live-out-1'; [Console]::Error.WriteLine('live-err-1'); exit 3"
                    .to_string(),
            ]
        } else {
            vec![
                "sh".to_string(),
                "-c".to_string(),
                "echo live-out-1; echo live-err-1 >&2; exit 3".to_string(),
            ]
        }
    }

    #[tokio::test]
    async fn process_driver_streams_live_lines_and_captures_tail_on_failure() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let job = RenderedJob {
            command: emit_lines_command(),
            working_dir: None,
            env: HashMap::new(),
            image: None,
            network_mode: None,
            namespace: None,
            service_account: None,
        };
        let report = ProcessDriver
            .execute_with_logs(job, CancellationToken::new(), Some(tx))
            .await
            .expect("execute");
        assert!(!report.success);
        assert_eq!(report.exit_code, Some(3));
        assert!(report.stdout_tail.contains("live-out-1"));
        assert!(report.stderr_tail.contains("live-err-1"));

        let mut received = Vec::new();
        while let Ok(line) = rx.try_recv() {
            received.push(line);
        }
        assert!(
            received
                .iter()
                .any(|l| l.stream == LogStream::Stdout && l.line.contains("live-out-1")),
            "missing stdout line: {received:?}"
        );
        assert!(
            received
                .iter()
                .any(|l| l.stream == LogStream::Stderr && l.line.contains("live-err-1")),
            "missing stderr line: {received:?}"
        );
    }
}
