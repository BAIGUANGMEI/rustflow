//! Local subprocess [`InfraDriver`] spawning OS processes with bounded output capture.

use std::process::Stdio;

use async_trait::async_trait;
use rustflow_core::{Result, RustflowError};
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

use crate::driver::{ExecutionReport, InfraDriver, RenderedJob};

const OUTPUT_TAIL_LIMIT_BYTES: usize = 4_096;

fn tail_string(bytes: &[u8]) -> String {
    let start = bytes.len().saturating_sub(OUTPUT_TAIL_LIMIT_BYTES);
    String::from_utf8_lossy(&bytes[start..]).into_owned()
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

        let child = cmd.spawn().map_err(|err| {
            RustflowError::Internal(format!("failed to spawn process `{program}`: {err}"))
        })?;

        let output = tokio::select! {
            () = cancel.cancelled() => {
                // Dropping `child` triggers `kill_on_drop(true)`.
                return Ok(ExecutionReport {
                    exit_code: None,
                    stdout_tail: String::new(),
                    stderr_tail: "process cancelled".to_string(),
                    success: false,
                });
            }
            res = child.wait_with_output() => {
                res.map_err(|err| RustflowError::Internal(format!("failed awaiting process `{program}`: {err}")))?
            }
        };

        Ok(ExecutionReport {
            exit_code: output.status.code(),
            stdout_tail: tail_string(&output.stdout),
            stderr_tail: tail_string(&output.stderr),
            success: output.status.success(),
        })
    }
}
