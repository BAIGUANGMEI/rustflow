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

const BASELINE_ENV_ALLOWLIST: &[&str] = &[
    "PATH",
    "HOME",
    "USER",
    "LOGNAME",
    "LANG",
    "LC_ALL",
    "LC_CTYPE",
    "TZ",
    "TMPDIR",
    "TEMP",
    "TMP",
    "VIRTUAL_ENV",
    "PYTHONPATH",
    "PYTHONHOME",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "no_proxy",
    #[cfg(windows)]
    "SYSTEMROOT",
    #[cfg(windows)]
    "WINDIR",
    #[cfg(windows)]
    "COMSPEC",
    #[cfg(windows)]
    "PATHEXT",
    #[cfg(windows)]
    "USERPROFILE",
    #[cfg(windows)]
    "APPDATA",
    #[cfg(windows)]
    "LOCALAPPDATA",
    #[cfg(windows)]
    "PROGRAMDATA",
    #[cfg(windows)]
    "SYSTEMDRIVE",
    #[cfg(windows)]
    "NUMBER_OF_PROCESSORS",
    #[cfg(windows)]
    "OS",
];

fn is_allowed_baseline_env(name: &std::ffi::OsStr) -> bool {
    let Some(s) = name.to_str() else {
        return false;
    };
    BASELINE_ENV_ALLOWLIST.iter().any(|allowed| {
        if cfg!(windows) {
            s.eq_ignore_ascii_case(allowed)
        } else {
            s == *allowed
        }
    })
}

async fn kill_process_tree(child: &mut tokio::process::Child) {
    if let Some(pid) = child.id() {
        #[cfg(unix)]
        {
            let _ = Command::new("kill")
                .args(["-9", &format!("-{pid}")])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .await;
        }
        #[cfg(windows)]
        {
            let _ = Command::new("taskkill")
                .args(["/F", "/T", "/PID", &pid.to_string()])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .await;
        }
    }
    let _ = child.kill().await;
    let _ = child.wait().await;
}

fn append_tail(buf: &mut Vec<u8>, bytes: &[u8]) {
    buf.extend_from_slice(bytes);
    if buf.len() > OUTPUT_TAIL_LIMIT_BYTES {
        let drop_len = buf.len() - OUTPUT_TAIL_LIMIT_BYTES;
        buf.drain(..drop_len);
    }
}

fn emit_line(
    line_bytes: &[u8],
    stream: LogStream,
    tail: &mut Vec<u8>,
    log_tx: &Option<LogLineSender>,
    dropped_lines: &mut u64,
) {
    let trimmed = line_bytes.strip_suffix(b"\r").unwrap_or(line_bytes);
    let line = String::from_utf8_lossy(trimmed).into_owned();
    append_tail(tail, line.as_bytes());
    append_tail(tail, b"\n");
    if let Some(tx) = log_tx
        && tx.try_send(LogLine { stream, line }).is_err()
    {
        *dropped_lines += 1;
    }
}

async fn read_stream_lines<R>(reader: R, stream: LogStream, log_tx: Option<LogLineSender>) -> String
where
    R: AsyncRead + Unpin,
{
    let mut reader = BufReader::new(reader);
    let mut line_buf: Vec<u8> = Vec::with_capacity(256);
    let mut tail = Vec::new();
    let mut dropped_lines = 0u64;
    while let Ok(available) = reader.fill_buf().await {
        if available.is_empty() {
            if !line_buf.is_empty() {
                emit_line(&line_buf, stream, &mut tail, &log_tx, &mut dropped_lines);
            }
            break;
        }
        if let Some(nl_pos) = available.iter().position(|&b| b == b'\n') {
            let chunk = &available[..nl_pos];
            let space = MAX_LINE_BYTES.saturating_sub(line_buf.len());
            line_buf.extend_from_slice(&chunk[..chunk.len().min(space)]);
            reader.consume(nl_pos + 1);
            emit_line(&line_buf, stream, &mut tail, &log_tx, &mut dropped_lines);
            line_buf.clear();
        } else {
            let avail_len = available.len();
            let space = MAX_LINE_BYTES.saturating_sub(line_buf.len());
            let take = avail_len.min(space);
            line_buf.extend_from_slice(&available[..take]);
            reader.consume(take);
            if line_buf.len() >= MAX_LINE_BYTES {
                emit_line(&line_buf, stream, &mut tail, &log_tx, &mut dropped_lines);
                line_buf.clear();
            }
        }
    }
    if dropped_lines > 0 {
        tracing::warn!(
            stream = ?stream,
            dropped_lines,
            "dropped live log lines because bounded worker log channel was full or closed"
        );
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
            .env_clear();
        for (k, v) in std::env::vars_os() {
            if is_allowed_baseline_env(&k) {
                cmd.env(k, v);
            }
        }
        cmd.envs(&job.env);
        #[cfg(unix)]
        cmd.process_group(0);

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
                kill_process_tree(&mut child).await;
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
        let (tx, mut rx) = mpsc::channel(64);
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
        let (tx, mut rx) = mpsc::channel(64);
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
        let (tx, mut rx) = mpsc::channel(64);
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
        assert!(
            closed.is_ok(),
            "log channel must close promptly after cancel"
        );
    }

    #[tokio::test]
    async fn process_driver_does_not_inherit_arbitrary_parent_env_secrets() {
        for forbidden in [
            "AWS_SECRET_ACCESS_KEY",
            "DATABASE_URL",
            "KUBECONFIG",
            "RUSTFLOW_API_KEY",
            "GITHUB_TOKEN",
        ] {
            assert!(!is_allowed_baseline_env(std::ffi::OsStr::new(forbidden)));
        }

        let probe_key = std::env::vars()
            .find(|(k, v)| {
                !v.is_empty()
                    && !is_allowed_baseline_env(std::ffi::OsStr::new(k))
                    && k.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
            })
            .map(|(k, _)| k);

        let mut child_env = HashMap::new();
        child_env.insert("JOB_EXPLICIT_VAR".to_string(), "visible".to_string());
        let command = if cfg!(windows) {
            let probe_expr = probe_key
                .as_deref()
                .map_or("''".to_string(), |k| format!("$env:{k}"));
            vec![
                "powershell".to_string(),
                "-NoProfile".to_string(),
                "-Command".to_string(),
                format!("Write-Output \"PROBE=$($({probe_expr}))|JOB=$env:JOB_EXPLICIT_VAR\""),
            ]
        } else {
            let probe_expr = probe_key
                .as_deref()
                .map_or(String::new(), |k| format!("${k}"));
            vec![
                "sh".to_string(),
                "-c".to_string(),
                format!("echo \"PROBE={probe_expr}|JOB=$JOB_EXPLICIT_VAR\""),
            ]
        };
        let report = ProcessDriver
            .execute_with_logs(
                RenderedJob {
                    command,
                    working_dir: None,
                    env: child_env,
                    image: None,
                    network_mode: None,
                    namespace: None,
                    service_account: None,
                },
                CancellationToken::new(),
                None,
            )
            .await
            .expect("execute ok");
        assert!(report.success, "stderr: {}", report.stderr_tail);
        assert!(
            report.stdout_tail.contains("PROBE=|JOB=visible"),
            "unexpected stdout (probe_key={probe_key:?}): {}",
            report.stdout_tail
        );
    }

    #[tokio::test]
    async fn process_driver_cancel_terminates_grandchild_process() {
        let marker = std::env::temp_dir().join(format!(
            "rustflow-grandchild-{}.txt",
            uuid::Uuid::now_v7().simple()
        ));
        let marker_str = marker.display().to_string();
        let command = if cfg!(windows) {
            let script = format!(
                "Start-Process -NoNewWindow powershell -ArgumentList '-NoProfile','-Command','Start-Sleep -Milliseconds 700; Set-Content -Path \"{marker_str}\" -Value alive'; Start-Sleep -Seconds 30"
            );
            vec![
                "powershell".to_string(),
                "-NoProfile".to_string(),
                "-Command".to_string(),
                script,
            ]
        } else {
            vec![
                "sh".to_string(),
                "-c".to_string(),
                format!("(sleep 0.7 && echo alive > '{marker_str}') & sleep 30"),
            ]
        };
        let cancel = CancellationToken::new();
        let cancel_trigger = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            cancel_trigger.cancel();
        });
        let report = ProcessDriver
            .execute_with_logs(
                RenderedJob {
                    command,
                    working_dir: None,
                    env: HashMap::new(),
                    image: None,
                    network_mode: None,
                    namespace: None,
                    service_account: None,
                },
                cancel,
                None,
            )
            .await
            .expect("execute ok");
        assert!(!report.success);
        tokio::time::sleep(Duration::from_millis(900)).await;
        let leaked = marker.exists();
        let _ = std::fs::remove_file(&marker);
        assert!(!leaked, "grandchild process survived parent cancellation");
    }
}
