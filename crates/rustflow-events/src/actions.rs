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
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, RootCertStore};
use serde::Serialize;
use serde_json::json;
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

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

/// Builds the default `rustls` TLS client configuration backed by Mozilla root CAs
/// (`webpki-roots`) and the `ring` crypto provider.
#[allow(deprecated)] // Stay on `ring` (shared with sqlx/kube/async-nats) to avoid requiring cmake/NASM for `aws-lc-rs`.
pub fn default_tls_config() -> Result<Arc<ClientConfig>> {
    let mut roots = RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|err| RustflowError::Internal(format!("failed to configure TLS versions: {err}")))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(Arc::new(config))
}

/// Default action executor supporting deployments, cancellation, HTTP/HTTPS webhooks, and log alerts.
#[derive(Clone)]
pub struct DefaultActionExecutor {
    storage: Arc<dyn StorageBackend>,
    work_notifier: Option<Arc<dyn Fn(WorkPoolId) + Send + Sync>>,
    cancel_handler: Option<Arc<dyn Fn(FlowRunId, String) + Send + Sync>>,
    tls_config: Option<Arc<ClientConfig>>,
}

impl fmt::Debug for DefaultActionExecutor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DefaultActionExecutor")
            .field("storage", &self.storage.backend_name())
            .field("has_work_notifier", &self.work_notifier.is_some())
            .field("has_cancel_handler", &self.cancel_handler.is_some())
            .field("has_custom_tls", &self.tls_config.is_some())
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
            tls_config: None,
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

    #[must_use]
    pub fn with_tls_config(mut self, tls_config: Arc<ClientConfig>) -> Self {
        self.tls_config = Some(tls_config);
        self
    }

    async fn send_webhook(
        url: &str,
        headers: &std::collections::HashMap<String, String>,
        ctx: &ActionContext,
        tls_config: Option<&Arc<ClientConfig>>,
    ) -> Result<()> {
        let uri = Uri::from_str(url).map_err(|err| {
            RustflowError::InvalidInput(format!("invalid webhook URL `{url}`: {err}"))
        })?;
        let scheme = uri.scheme_str().unwrap_or("http");
        let is_https = match scheme {
            "http" => false,
            "https" => true,
            other => {
                return Err(RustflowError::InvalidInput(format!(
                    "unsupported webhook URL scheme `{other}` (expected `http` or `https`)"
                )));
            }
        };

        let host = uri.host().ok_or_else(|| {
            RustflowError::InvalidInput(format!("webhook URL missing host: `{url}`"))
        })?;
        let default_port = if is_https { 443 } else { 80 };
        let port = uri.port_u16().unwrap_or(default_port);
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

            let status = if is_https {
                let owned_cfg;
                let cfg_ref = match tls_config {
                    Some(cfg) => cfg,
                    None => {
                        owned_cfg = default_tls_config()?;
                        &owned_cfg
                    }
                };
                let server_name = ServerName::try_from(host.to_string()).map_err(|err| {
                    RustflowError::InvalidInput(format!("invalid TLS server name `{host}`: {err}"))
                })?;
                let tls_stream = TlsConnector::from(cfg_ref.clone())
                    .connect(server_name, stream)
                    .await
                    .map_err(|err| {
                        RustflowError::Internal(format!("webhook TLS handshake failed: {err}"))
                    })?;
                let io = TokioIo::new(tls_stream);
                let (mut sender, conn) = http1::handshake(io).await.map_err(|err| {
                    RustflowError::Internal(format!("webhook handshake failed: {err}"))
                })?;
                tokio::spawn(async move {
                    if let Err(err) = conn.await {
                        tracing::debug!(error = %err, "HTTPS webhook connection closed with error");
                    }
                });
                sender
                    .send_request(req)
                    .await
                    .map_err(|err| {
                        RustflowError::Internal(format!("webhook request failed: {err}"))
                    })?
                    .status()
            } else {
                let io = TokioIo::new(stream);
                let (mut sender, conn) = http1::handshake(io).await.map_err(|err| {
                    RustflowError::Internal(format!("webhook handshake failed: {err}"))
                })?;
                tokio::spawn(async move {
                    if let Err(err) = conn.await {
                        tracing::debug!(error = %err, "HTTP webhook connection closed with error");
                    }
                });
                sender
                    .send_request(req)
                    .await
                    .map_err(|err| {
                        RustflowError::Internal(format!("webhook request failed: {err}"))
                    })?
                    .status()
            };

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
                let merged_params = rustflow_core::merge_parameters(
                    &dep.parameters,
                    (!parameters.is_null()
                        && !parameters
                            .as_object()
                            .is_some_and(serde_json::Map::is_empty))
                    .then_some(parameters),
                );
                let prefix = name_prefix.as_deref().unwrap_or(&ctx.automation_name);
                let run_name = format!("{prefix}-{}", dep.name);
                let cmd = CreateFlowRun {
                    flow_id: dep.flow_id,
                    deployment_id: Some(dep.id),
                    work_pool_id: dep.work_pool_id,
                    work_queue_id: dep.work_queue_id,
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
            ActionSpec::Webhook { url, headers } => {
                Self::send_webhook(url, headers, ctx, self.tls_config.as_ref()).await
            }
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

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    fn sample_context() -> ActionContext {
        ActionContext {
            automation_id: AutomationId::new(),
            automation_name: "tls-test".to_string(),
            trigger_kind: "reactive".to_string(),
            reason: "threshold met".to_string(),
            resource_id: "res-1".to_string(),
            resource_kind: "flow_run".to_string(),
            event: None,
            triggered_at: now_utc(),
        }
    }

    #[test]
    fn default_tls_config_initializes_with_webpki_roots() {
        let cfg = default_tls_config().expect("default rustls client config");
        assert!(cfg.alpn_protocols.is_empty());
    }

    #[tokio::test]
    async fn webhook_rejects_unsupported_scheme() {
        let ctx = sample_context();
        let err = DefaultActionExecutor::send_webhook(
            "ftp://example.com/hook",
            &HashMap::new(),
            &ctx,
            None,
        )
        .await;
        assert!(matches!(err, Err(RustflowError::InvalidInput(_))));
    }

    #[tokio::test]
    async fn webhook_posts_json_and_handles_non_2xx() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let server_task = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("accept ok req");
            let mut buf = vec![0u8; 4096];
            let n = sock.read(&mut buf).await.expect("read req");
            let req_text = String::from_utf8_lossy(&buf[..n]).into_owned();
            assert!(req_text.contains("POST /hook HTTP/1.1"));
            assert!(req_text.to_ascii_lowercase().contains("x-sig: abc123"));
            assert!(req_text.contains("\"automation_name\":\"tls-test\""));
            sock.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                .await
                .expect("write 200");

            let (mut sock2, _) = listener.accept().await.expect("accept fail req");
            let _ = sock2.read(&mut buf).await.expect("read req 2");
            sock2
                .write_all(b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\n\r\n")
                .await
                .expect("write 500");
        });

        let ctx = sample_context();
        let headers = HashMap::from([("x-sig".to_string(), "abc123".to_string())]);
        let url = format!("http://{addr}/hook");

        DefaultActionExecutor::send_webhook(&url, &headers, &ctx, None)
            .await
            .expect("200 webhook succeeds");

        let err = DefaultActionExecutor::send_webhook(&url, &headers, &ctx, None).await;
        assert!(matches!(err, Err(RustflowError::Internal(_))));

        server_task.await.expect("server task");
    }
}
