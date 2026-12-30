//! Action execution primitives triggered by reactive and proactive automations.

use std::fmt;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use http::header::{CONTENT_TYPE, HOST};
use http::{HeaderName, HeaderValue, Method, Request, Uri};
use http_body_util::Full;
use hyper::body::Bytes;
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use rustflow_core::{
    ActionSpec, ApplyFlowRunState, AutomationId, CreateFlowRun, Event, FlowRunId, Result, RunState,
    RustflowError, WorkPoolId, now_utc,
};
use rustflow_storage::StorageBackend;
use serde::Serialize;
use serde_json::json;
use tokio::net::TcpStream;

const WEBHOOK_TIMEOUT: Duration = Duration::from_secs(10);

/// Context passed to an [`ActionExecutor`] when an automation fires.
#[derive(Clone, Debug, Serialize)]
pub struct ActionContext {
    pub automation_id: AutomationId,
    pub automation_name: String,
    pub trigger_kind: String,
    pub reason: String,
    pub resource_id: String,
    pub resource_kind: String,
    pub event: Option<Event>,
    pub triggered_at: DateTime<Utc>,
}

/// Dyn-compatible handler executing concrete automation actions.
#[async_trait]
pub trait ActionExecutor: Send + Sync + fmt::Debug {
    async fn execute(&self, action: &ActionSpec, ctx: &ActionContext) -> Result<()>;
}

/// Default action executor supporting deployments, cancellation, HTTP webhooks, and log alerts.
#[derive(Clone)]
pub struct DefaultActionExecutor {
    storage: Arc<dyn StorageBackend>,
    work_notifier: Option<Arc<dyn Fn(WorkPoolId) + Send + Sync>>,
    cancel_handler: Option<Arc<dyn Fn(FlowRunId, String) + Send + Sync>>,
}

impl fmt::Debug for DefaultActionExecutor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DefaultActionExecutor")
            .field("storage", &self.storage.backend_name())
            .field("has_work_notifier", &self.work_notifier.is_some())
            .field("has_cancel_handler", &self.cancel_handler.is_some())
            .finish()
    }
}

impl DefaultActionExecutor {
    #[must_use]
    pub fn new(storage: Arc<dyn StorageBackend>) -> Self {
        Self {
            storage,
            work_notifier: None,
            cancel_handler: None,
        }
    }

    #[must_use]
    pub fn with_work_notifier(mut self, notifier: Arc<dyn Fn(WorkPoolId) + Send + Sync>) -> Self {
        self.work_notifier = Some(notifier);
        self
    }

    #[must_use]
    pub fn with_cancel_handler(
        mut self,
        handler: Arc<dyn Fn(FlowRunId, String) + Send + Sync>,
    ) -> Self {
        self.cancel_handler = Some(handler);
        self
    }

    async fn send_webhook(
        url: &str,
        headers: &std::collections::HashMap<String, String>,
        ctx: &ActionContext,
    ) -> Result<()> {
        let uri = Uri::from_str(url).map_err(|err| {
            RustflowError::InvalidInput(format!("invalid webhook URL `{url}`: {err}"))
        })?;
        let scheme = uri.scheme_str().unwrap_or("http");
        if scheme != "http" {
            return Err(RustflowError::InvalidInput(format!(
                "unsupported webhook URL scheme `{scheme}` (only `http://` is supported in DefaultActionExecutor)"
            )));
        }

        let host = uri.host().ok_or_else(|| {
            RustflowError::InvalidInput(format!("webhook URL missing host: `{url}`"))
        })?;
        let port = uri.port_u16().unwrap_or(80);
        let addr = format!("{host}:{port}");
        let host_header = if uri.port_u16().is_some() {
            addr.clone()
        } else {
            host.to_string()
        };
        let path_and_query = uri
            .path_and_query()
            .map_or("/", http::uri::PathAndQuery::as_str);

        let body_bytes = serde_json::to_vec(&json!({
            "automation_id": ctx.automation_id,
            "automation_name": ctx.automation_name,
            "trigger_kind": ctx.trigger_kind,
            "reason": ctx.reason,
            "resource_id": ctx.resource_id,
            "resource_kind": ctx.resource_kind,
            "event": ctx.event,
            "triggered_at": ctx.triggered_at,
        }))
        .map_err(|err| RustflowError::Serialization(err.to_string()))?;

        let mut builder = Request::builder()
            .method(Method::POST)
            .uri(path_and_query)
            .header(HOST, host_header)
            .header(CONTENT_TYPE, "application/json");

        for (k, v) in headers {
            let name = HeaderName::from_str(k).map_err(|err| {
                RustflowError::InvalidInput(format!("invalid webhook header name `{k}`: {err}"))
            })?;
            let val = HeaderValue::from_str(v).map_err(|err| {
                RustflowError::InvalidInput(format!(
                    "invalid webhook header value for `{k}`: {err}"
                ))
            })?;
            builder = builder.header(name, val);
        }

        let req = builder
            .body(Full::new(Bytes::from(body_bytes)))
            .map_err(|err| {
                RustflowError::Internal(format!("failed to build webhook request: {err}"))
            })?;

        let send_fut = async {
            let stream = TcpStream::connect(&addr).await.map_err(|err| {
                RustflowError::Internal(format!("webhook connect to {addr} failed: {err}"))
            })?;
            let io = TokioIo::new(stream);
            let (mut sender, conn) = http1::handshake(io).await.map_err(|err| {
                RustflowError::Internal(format!("webhook handshake failed: {err}"))
            })?;
            tokio::spawn(async move {
                if let Err(err) = conn.await {
                    tracing::debug!(error = %err, "webhook connection closed with error");
                }
            });
            let resp = sender
                .send_request(req)
                .await
                .map_err(|err| RustflowError::Internal(format!("webhook request failed: {err}")))?;
            let status = resp.status();
            if !status.is_success() {
                return Err(RustflowError::Internal(format!(
                    "webhook `{url}` returned non-success status {status}"
                )));
            }
            Ok(())
        };

        tokio::time::timeout(WEBHOOK_TIMEOUT, send_fut)
            .await
            .map_err(|_| RustflowError::Internal(format!("webhook `{url}` timed out")))?
    }
}

#[async_trait]
impl ActionExecutor for DefaultActionExecutor {
    async fn execute(&self, action: &ActionSpec, ctx: &ActionContext) -> Result<()> {
        match action {
            ActionSpec::TriggerDeployment {
                deployment_id,
                parameters,
                name_prefix,
            } => {
                let dep = self
                    .storage
                    .deployments()
                    .get_deployment(*deployment_id)
                    .await?;
                let merged_params = if parameters.is_null()
                    || parameters
                        .as_object()
                        .is_some_and(serde_json::Map::is_empty)
                {
                    dep.parameters.clone()
                } else {
                    parameters.clone()
                };
                let prefix = name_prefix.as_deref().unwrap_or(&ctx.automation_name);
                let run_name = format!("{prefix}-{}", dep.name);
                let cmd = CreateFlowRun {
                    flow_id: dep.flow_id,
                    deployment_id: Some(dep.id),
                    work_pool_id: dep.work_pool_id,
                    parent_task_run_id: None,
                    root_flow_run_id: None,
                    name: run_name,
                    initial_state: RunState::scheduled(Some(now_utc())),
                    parameters: merged_params,
                    idempotency_key: None,
                };
                let run = self.storage.flow_runs().create_flow_run(cmd).await?;
                if let Some(pool_id) = run.work_pool_id
                    && let Some(ref notifier) = self.work_notifier
                {
                    notifier(pool_id);
                }
                Ok(())
            }
            ActionSpec::CancelFlowRun {
                flow_run_id,
                reason,
            } => {
                let target_id = match flow_run_id {
                    Some(id) => *id,
                    None => FlowRunId::from_str(&ctx.resource_id).map_err(|err| {
                        RustflowError::InvalidInput(format!(
                            "cancel_flow_run cannot parse resource_id `{}` as FlowRunId: {err}",
                            ctx.resource_id
                        ))
                    })?,
                };
                let cancel_reason = reason.clone().unwrap_or_else(|| {
                    format!("cancelled by automation `{}`", ctx.automation_name)
                });

                let current = self.storage.flow_runs().get_flow_run(target_id).await?;
                if current.state_type.is_terminal() {
                    return Ok(());
                }
                if current.state_type != rustflow_core::StateType::Cancelling {
                    let _ = self
                        .storage
                        .flow_runs()
                        .apply_flow_run_state(ApplyFlowRunState {
                            flow_run_id: target_id,
                            expected_version: current.version,
                            state: RunState::cancelling().with_message(cancel_reason.clone()),
                            reason: Some(cancel_reason.clone()),
                        })
                        .await?;
                }
                if let Some(ref handler) = self.cancel_handler {
                    handler(target_id, cancel_reason);
                }
                Ok(())
            }
            ActionSpec::Webhook { url, headers } => Self::send_webhook(url, headers, ctx).await,
            ActionSpec::LogAlert { level, message } => {
                match level.to_ascii_lowercase().as_str() {
                    "error" => tracing::error!(
                        automation = %ctx.automation_name,
                        trigger = %ctx.trigger_kind,
                        resource = %ctx.resource_id,
                        "{message}"
                    ),
                    "info" => tracing::info!(
                        automation = %ctx.automation_name,
                        trigger = %ctx.trigger_kind,
                        resource = %ctx.resource_id,
                        "{message}"
                    ),
                    _ => tracing::warn!(
                        automation = %ctx.automation_name,
                        trigger = %ctx.trigger_kind,
                        resource = %ctx.resource_id,
                        "{message}"
                    ),
                }
                Ok(())
            }
        }
    }
}
