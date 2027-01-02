//! Local subprocess [`InfraDriver`] spawning OS processes with live line streaming
//! and bounded stdout/stderr tail capture.

use std::process::Stdio;
use std::time::Duration;

use async_trait::async_trait;
use rustflow_core::{Result, RustflowError};
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

use crate::driver::{ExecutionReport, InfraDriver, LogLineSender, LogStream, RenderedJob};
use crate::output::{OutputCapture, with_output};

const OUTPUT_DRAIN_TIMEOUT: Duration = Duration::from_millis(500);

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

async fn kill_process_tree(child: &mut tokio::process::Child) -> Result<()> {
    if let Some(pid) = child.id() {
        #[cfg(unix)]
        {
            use rustix::process::{Pid, Signal, kill_process_group};

            // process_group(0) made this unreaped child its own group leader.
            // Exclude 0 and 1, which have special semantics for kill(2).
            if let Ok(raw) = i32::try_from(pid)
                && raw > 1
                && let Some(group) = Pid::from_raw(raw)
                && let Err(err) = kill_process_group(group, Signal::KILL)
                && err != rustix::io::Errno::SRCH
            {
                tracing::warn!(pid, error = %err, "failed to stop the job process group");
            }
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
    child
        .wait()
        .await
        .map_err(|err| RustflowError::Internal(format!("cannot confirm process exit: {err}")))?;
    Ok(())
}

// Tokio backs anonymous Windows stdout/stderr with blocking reads. Dropping
// the reader future alone leaves a thread waiting for every inherited writer
// to close. Use overlapped reads and an ordinary synchronous child handle.
#[cfg(windows)]
async fn output_pipe() -> std::io::Result<(
    tokio::net::windows::named_pipe::NamedPipeServer,
    std::fs::File,
)> {
    use tokio::net::windows::named_pipe::ServerOptions;
    let name = format!(
        r"\\.\pipe\rustflow-output-{}",
        uuid::Uuid::now_v7().simple()
    );
    let reader = ServerOptions::new()
        .access_outbound(false)
        .first_pipe_instance(true)
        .max_instances(1)
        .reject_remote_clients(true)
        .create(&name)?;
    let writer = std::fs::OpenOptions::new().write(true).open(&name)?;
    reader.connect().await?;
    Ok((reader, writer))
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
        if cancel.is_cancelled() {
            return Ok(ExecutionReport {
                exit_code: None,
                stdout_tail: String::new(),
                stderr_tail: "process cancelled before start".to_string(),
                success: false,
            });
        }
        let mut job = job;
        job.apply_gpu_binding()?;
        let Some((program, args)) = job.command.split_first() else {
            return Err(RustflowError::InvalidInput(
                "cannot execute job with empty command".to_string(),
            ));
        };

        let mut cmd = Command::new(program);
        cmd.args(args).kill_on_drop(true).env_clear();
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

        #[cfg(windows)]
        let (stdout, stderr) = {
            let ((out, child_out), (err, child_err)) =
                tokio::try_join!(output_pipe(), output_pipe()).map_err(|err| {
                    RustflowError::Internal(format!("failed to open worker output pipes: {err}"))
                })?;
            cmd.stdout(child_out).stderr(child_err);
            (out, err)
        };
        #[cfg(not(windows))]
        cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
        let mut child = cmd.spawn().map_err(|err| {
            RustflowError::InvalidInput(format!("failed to spawn process `{program}`: {err}"))
        })?;

        drop(cmd); // Close our copies of the Windows write handles.
        #[cfg(not(windows))]
        let (stdout, stderr) = (
            child.stdout.take().expect("piped stdout"),
            child.stderr.take().expect("piped stderr"),
        );
        let mut out = OutputCapture::new(LogStream::Stdout, log_tx.clone());
        let mut err = OutputCapture::new(LogStream::Stderr, log_tx);
        let wait = async {
            tokio::select! {
                () = cancel.cancelled() => {
                    kill_process_tree(&mut child).await?;
                    Ok(None)
                }
                res = child.wait() => res.map(Some).map_err(|err| {
                    RustflowError::Internal(format!("failed awaiting process `{program}`: {err}"))
                }),
            }
        };
        let read = async {
            tokio::join!(out.read(stdout), err.read(stderr));
        };
        let status = with_output(wait, read, OUTPUT_DRAIN_TIMEOUT).await;
        let stdout_tail = out.finish();
        let stderr_tail = err.finish();
        match status? {
            Some(exit) => Ok(ExecutionReport {
                exit_code: exit.code(),
                stdout_tail,
                stderr_tail,
                success: exit.success(),
            }),
            None => Ok(ExecutionReport {
                exit_code: None,
                stdout_tail,
                stderr_tail: "process cancelled".to_string(),
                success: false,
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use tokio::sync::mpsc;

    use super::*;

    fn job(command: Vec<String>) -> RenderedJob {
        RenderedJob {
            gpu: None,
            command,
            working_dir: None,
            env: HashMap::new(),
            image: None,
            network_mode: None,
            namespace: None,
            service_account: None,
        }
    }

    #[tokio::test]
    async fn already_cancelled_process_does_not_attempt_to_spawn() {
        let cancel = CancellationToken::new();
        cancel.cancel();
        let job = job(vec!["missing-rustflow-no-executable".to_string()]);
        let report = ProcessDriver.execute(job, cancel).await.unwrap();
        assert_eq!(report.exit_code, None);
        assert!(!report.success);
        assert!(report.stderr_tail.contains("cancelled"));
    }

    #[cfg(windows)]
    #[test]
    fn windows_runtime_can_stop_while_an_inherited_writer_is_open() {
        // Hold the writer outside the runtime. If there is a blocking reader,
        // shutdown cannot finish until this test drops the handle.
        let (send, recv) = std::sync::mpsc::channel();
        let thread = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async {
                let (reader, writer) = output_pipe().await.unwrap();
                send.send(Some(writer)).unwrap();
                let mut out = OutputCapture::new(LogStream::Stdout, None);
                assert!(
                    tokio::time::timeout(Duration::from_millis(20), out.read(reader))
                        .await
                        .is_err()
                );
            });
            drop(rt);
            let _ = send.send(None);
        });
        let _writer = recv.recv_timeout(Duration::from_secs(3)).unwrap().unwrap();
        assert!(recv.recv_timeout(Duration::from_secs(2)).unwrap().is_none());
        thread.join().unwrap();
    }

    #[tokio::test]
    async fn parent_exit_does_not_wait_for_inherited_pipes_or_lose_partial_lines() {
        let command = if cfg!(windows) {
            vec![
                "powershell".to_string(),
                "-NoProfile".to_string(),
                "-Command".to_string(),
                "Start-Process -NoNewWindow powershell -ArgumentList '-NoProfile','-Command','Start-Sleep -Seconds 5'; [Console]::Out.Write('last-out'); [Console]::Error.Write('last-err'); exit 7".to_string(),
            ]
        } else {
            vec![
                "sh".to_string(),
                "-c".to_string(),
                "sleep 5 & printf last-out; printf last-err >&2; exit 7".to_string(),
            ]
        };
        let (tx, mut rx) = mpsc::channel(8);
        let report = tokio::time::timeout(
            Duration::from_secs(3),
            ProcessDriver.execute_with_logs(job(command), CancellationToken::new(), Some(tx)),
        )
        .await
        .expect("inherited pipes must not block completion")
        .unwrap();
        assert_eq!(report.exit_code, Some(7));
        assert_eq!(report.stdout_tail, "last-out");
        assert_eq!(report.stderr_tail, "last-err");
        assert!(rx.is_closed());
        let mut lines = Vec::new();
        while let Ok(entry) = rx.try_recv() {
            lines.push(entry.line);
        }
        lines.sort();
        assert_eq!(lines, ["last-err", "last-out"]);
    }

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
        let job = job(emit_lines_command());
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
    async fn long_lines_keep_suffixes_utf8_and_exact_boundary_delimiters() {
        // The first short line offsets subsequent newlines inside a reader buffer.
        let long = format!("{}雪🚀--end", "x".repeat(65_535));
        let exact = "y".repeat(65_536);
        let raw = format!("start\n{long}\n{exact}\r\n\nlast");
        let (tx, mut rx) = mpsc::channel(16);
        let mut out = OutputCapture::new(LogStream::Stdout, Some(tx));
        out.read(raw.as_bytes()).await;
        let tail = out.finish();
        let mut lines = Vec::new();
        while let Some(entry) = rx.recv().await {
            assert_eq!(entry.stream, LogStream::Stdout);
            assert!(
                entry.line.len() <= 65_536,
                "fragment length {}",
                entry.line.len()
            );
            lines.push(entry.line);
        }
        assert_eq!(lines.len(), 6);
        assert_eq!(lines[0], "start");
        assert!(lines[1..3].concat() == long);
        assert!(lines[3] == exact);
        assert_eq!(&lines[4..], ["", "last"]);
        assert!(tail.ends_with("\r\n\nlast") && tail.len() <= 4096);
    }

    #[tokio::test]
    async fn read_stream_lines_handles_invalid_utf8_without_truncating() {
        let raw: &[u8] = b"\xff\xfe\r\nafter-bad-utf8\nlast-without-newline";
        let (tx, mut rx) = mpsc::channel(64);
        let mut out = OutputCapture::new(LogStream::Stdout, Some(tx));
        out.read(raw).await;
        let tail = out.finish();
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
    async fn cancel_stops_readers_and_closes_log_channel() {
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
        let job = job(command);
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
                    gpu: None,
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
                    gpu: None,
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
