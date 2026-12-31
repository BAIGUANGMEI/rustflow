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
const MAX_LINE_BYTES: usize = 64 * 1024;
const CANCEL_DRAIN_TIMEOUT: Duration = Duration::from_millis(200);

fn append_tail(buf: &mut Vec<u8>, bytes: &[u8]) {
    buf.extend_from_slice(bytes);
    if buf.len() > OUTPUT_TAIL_LIMIT_BYTES {
        let drop_len = buf.len() - OUTPUT_TAIL_LIMIT_BYTES;
        buf.drain(..drop_len);
    }
}

fn emit_line(line_bytes: &[u8], stream: LogStream, tail: &mut Vec<u8>, log_tx: &Option<LogLineSender>) {
    let trimmed = line_bytes.strip_suffix(b"\r").unwrap_or(line_bytes);
    let line = String::from_utf8_lossy(trimmed).into_owned();
    append_tail(tail, line.as_bytes());
    append_tail(tail, b"\n");
    if let Some(tx) = log_tx {
        let _ = tx.send(LogLine { stream, line });
    }
}

async fn read_stream_lines<R>(reader: R, stream: LogStream, log_tx: Option<LogLineSender>) -> String
where
    R: AsyncRead + Unpin,
{
    let mut reader = BufReader::new(reader);
    let mut line_buf: Vec<u8> = Vec::with_capacity(256);
    let mut tail = Vec::new();
    loop {
        let available = match reader.fill_buf().await {
            Ok(bytes) => bytes,
            Err(_) => break,
        };
        if available.is_empty() {
            if !line_buf.is_empty() {
                emit_line(&line_buf, stream, &mut tail, &log_tx);
            }
            break;
        }
        if let Some(nl_pos) = available.iter().position(|&b| b == b'\n') {
            let chunk = &available[..nl_pos];
            let space = MAX_LINE_BYTES.saturating_sub(line_buf.len());
            line_buf.extend_from_slice(&chunk[..chunk.len().min(space)]);
            reader.consume(nl_pos + 1);
            emit_line(&line_buf, stream, &mut tail, &log_tx);
            line_buf.clear();
        } else {
            let avail_len = available.len();
            let space = MAX_LINE_BYTES.saturating_sub(line_buf.len());
            let take = avail_len.min(space);
            line_buf.extend_from_slice(&available[..take]);
            reader.consume(take);
            if line_buf.len() >= MAX_LINE_BYTES {
                emit_line(&line_buf, stream, &mut tail, &log_tx);
                line_buf.clear();
            }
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
                    Some(mut handle) => match tokio::time::timeout(CANCEL_DRAIN_TIMEOUT, &mut handle).await {
                        Ok(Ok(tail)) => tail,
                        Ok(Err(_)) => String::new(),
                        Err(_) => {
                            handle.abort();
                            let _ = handle.await;
                            String::new()
                        }
                    },
                    None => String::new(),
                };
                if let Some(mut handle) = stderr_task
                    && tokio::time::timeout(CANCEL_DRAIN_TIMEOUT, &mut handle).await.is_err()
                {
                    handle.abort();
                    let _ = handle.await;
                }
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

    #[tokio::test]
    async fn read_stream_lines_handles_invalid_utf8_without_truncating() {
        let raw: &[u8] = b"\xff\xfe\r\nafter-bad-utf8\nlast-without-newline";
        let (tx, mut rx) = mpsc::unbounded_channel();
        let tail = read_stream_lines(raw, LogStream::Stdout, Some(tx)).await;
        assert!(tail.contains("after-bad-utf8"), "{tail}");
        assert!(tail.contains("last-without-newline"), "{tail}");

        let mut lines = Vec::new();
        while let Ok(entry) = rx.try_recv() {
            lines.push(entry.line);
        }
        assert_eq!(lines.len(), 3, "{lines:?}");
        assert_eq!(lines[1], "after-bad-utf8");
        assert_eq!(lines[2], "last-without-newline");
    }

    #[tokio::test]
    async fn cancel_aborts_reader_tasks_and_closes_log_channel() {
        let command = if cfg!(windows) {
            vec![
                "powershell".to_string(),
                "-NoProfile".to_string(),
                "-Command".to_string(),
                "Start-Sleep -Seconds 30".to_string(),
            ]
        } else {
            vec![
                "sh".to_string(),
                "-c".to_string(),
                "sleep 30 & wait".to_string(),
            ]
        };
        let (tx, mut rx) = mpsc::unbounded_channel();
        let cancel = CancellationToken::new();
        let cancel_trigger = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(120)).await;
            cancel_trigger.cancel();
        });
        let job = RenderedJob {
            command,
            working_dir: None,
            env: HashMap::new(),
            image: None,
            network_mode: None,
            namespace: None,
            service_account: None,
        };
        let report = tokio::time::timeout(
            Duration::from_secs(3),
            ProcessDriver.execute_with_logs(job, cancel, Some(tx)),
        )
        .await
        .expect("cancel must return promptly")
        .expect("execute ok");
        assert!(!report.success);
        let closed = tokio::time::timeout(Duration::from_secs(1), async {
            while rx.recv().await.is_some() {}
        })
        .await;
        assert!(closed.is_ok(), "log channel must close promptly after cancel");
    }
}
