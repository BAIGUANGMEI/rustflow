//! Explicit operator actions on persistent wait records.
use clap::{Args, Subcommand, ValueEnum};
use http::Method;
use rustflow_core::{Result, RustflowError};
use serde_json::{Value, json};

use super::{ApiOpts, encode_path_segment, print_output};

#[derive(Debug, Args)]
pub(super) struct Target {
    execution: String,
    key: String,
    #[command(flatten)]
    api: ApiOpts,
}

#[derive(Debug, Args)]
pub(super) struct Write {
    #[command(flatten)]
    target: Target,
    /// Must match the registered execution version.
    #[arg(long)]
    version: String,
    /// Stable ID for this request, reused on retry.
    #[arg(long)]
    request_id: String,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub(super) enum Decision {
    Approve,
    Reject,
}

#[derive(Debug, Subcommand)]
pub(super) enum Command {
    /// List pending waits without prompts or results.
    List {
        #[arg(long, value_parser = ["approval", "signal", "timer"])]
        kind: Option<String>,
        #[arg(long, requires = "after_key")]
        after_execution: Option<String>,
        #[arg(long, requires = "after_execution")]
        after_key: Option<String>,
        #[arg(long, default_value_t = 50, value_parser = clap::value_parser!(u32).range(1..=200))]
        limit: u32,
        #[command(flatten)]
        api: ApiOpts,
    },
    /// Inspect the full definition and any recorded result.
    Get(Target),
    /// Deliver a JSON value to a registered signal.
    Signal {
        #[command(flatten)]
        write: Write,
        #[arg(long)]
        value: String,
    },
    /// Cancel an unresolved wait and record the reason.
    Cancel {
        #[command(flatten)]
        write: Write,
        #[arg(long)]
        reason: String,
    },
    /// Submit an authenticated, immutable approval decision.
    Decide {
        #[command(flatten)]
        write: Write,
        #[arg(long)]
        decision: Decision,
        #[arg(long)]
        comment: Option<String>,
    },
}

impl Target {
    fn path(&self) -> String {
        format!(
            "/api/v1/waits/{}/{}",
            encode_path_segment(&self.execution),
            encode_path_segment(&self.key)
        )
    }
}

impl Write {
    async fn send(self, action: &str, mut body: Value) -> Result<()> {
        body["version"] = json!(self.version);
        body["request_id"] = json!(self.request_id);
        let path = format!("{}/{action}", self.target.path());
        let api = self.target.api;
        let result = api
            .client()
            .request_json(Method::POST, &path, Some(&body))
            .await?;
        print_output(&result, api.json);
        Ok(())
    }
}

impl Command {
    pub(super) async fn run(self) -> Result<()> {
        let (api, path) = match self {
            Self::List {
                kind,
                after_execution,
                after_key,
                limit,
                api,
            } => {
                let mut path = format!("/api/v1/waits?limit={limit}");
                if let Some(kind) = kind {
                    path.push_str(&format!("&kind={kind}"));
                }
                if let (Some(execution), Some(key)) = (after_execution, after_key) {
                    path.push_str(&format!(
                        "&after_execution={}&after_key={}",
                        encode_path_segment(&execution),
                        encode_path_segment(&key)
                    ));
                }
                (api, path)
            }
            Self::Get(target) => {
                let path = target.path();
                (target.api, path)
            }
            Self::Cancel { write, reason } => {
                return write.send("cancel", json!({"reason": reason})).await;
            }
            Self::Signal { write, value } => {
                let value: Value = serde_json::from_str(&value)
                    .map_err(|_| RustflowError::InvalidInput("--value requires JSON".into()))?;
                return write.send("signal", json!({"value":value})).await;
            }
            Self::Decide {
                write,
                decision,
                comment,
            } => {
                return write
                    .send(
                        "decision",
                        json!({
                            "approve": matches!(decision, Decision::Approve), "comment":comment
                        }),
                    )
                    .await;
            }
        };
        let result = api.client().request_json(Method::GET, &path, None).await?;
        print_output(&result, api.json);
        Ok(())
    }
}
