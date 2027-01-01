//! Action execution primitives triggered by reactive and proactive automations.

use std::collections::HashMap;
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use http::header::{CONTENT_LENGTH, CONTENT_TYPE, HOST, TRANSFER_ENCODING};
use http::{HeaderName, HeaderValue, Method, Request, Uri};
use http_body_util::Full;
use hyper::body::Bytes;
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use rustflow_core::{
    ActionSpec, ApplyFlowRunState, AutomationId, CreateFlowRun, Event, FlowRunId, Result, RunState,
    RustflowError, StateType, WorkPoolId, merge_parameters, validate_run_parameters,
};
use rustflow_storage::{StorageBackend, plan_deployment_run};
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, RootCertStore};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

const WEBHOOK_TIMEOUT: Duration = Duration::from_secs(10);

fn is_disallowed_ipv4(v4: Ipv4Addr) -> bool {
    let o = v4.octets();
    v4.is_loopback()
        || v4.is_private()
        || v4.is_link_local()
        || v4.is_unspecified()
        || v4.is_multicast()
        || v4.is_broadcast()
        || o[0] == 0
        || (o[0] == 100 && (o[1] & 0xc0) == 64)
        || (o[0] == 192 && o[1] == 0 && o[2] == 0)
        || (o[0] == 192 && o[1] == 0 && o[2] == 2)
        || (o[0] == 198 && (o[1] & 0xfe) == 18)
        || (o[0] == 198 && o[1] == 51 && o[2] == 100)
        || (o[0] == 203 && o[1] == 0 && o[2] == 113)
        || o[0] >= 240
}

fn is_disallowed_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_disallowed_ipv4(v4),
        IpAddr::V6(v6) => {
            if let Some(mapped) = v6.to_ipv4_mapped() {
                return is_disallowed_ipv4(mapped);
            }
            let s = v6.segments();
            v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                // Deprecated IPv4-compatible ::/96
                || s[0..6] == [0, 0, 0, 0, 0, 0]
                // NAT64 well-known 64:ff9b::/96 and local-use 64:ff9b:1::/48
                || (s[0] == 0x0064 && s[1] == 0xff9b && s[2..6] == [0, 0, 0, 0])
                || (s[0] == 0x0064 && s[1] == 0xff9b && s[2] == 0x0001)
                // IPv4-translated ::ffff:0:0:0/96
                || (s[0..4] == [0, 0, 0, 0] && s[4] == 0xffff && s[5] == 0)
                // 6to4 2002::/16, Teredo 2001::/32, discard 100::/64
                || s[0] == 0x2002
                || (s[0] == 0x2001 && s[1] == 0x0000)
                || (s[0] == 0x0100 && s[1..4] == [0, 0, 0])
                // ULA fc00::/7, link-local fe80::/10, site-local fec0::/10, documentation 2001:db8::/32
                || (s[0] & 0xfe00) == 0xfc00
                || (s[0] & 0xffc0) == 0xfe80
                || (s[0] & 0xffc0) == 0xfec0
                || (s[0] == 0x2001 && s[1] == 0x0db8)
        }
    }
}

fn strip_ipv6_brackets(host: &str) -> &str {
    host.strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host)
}

fn parse_tls_server_name(host: &str) -> Result<ServerName<'static>> {
    let bare = strip_ipv6_brackets(host);
    ServerName::try_from(bare.to_string()).map_err(|err| {
        RustflowError::InvalidInput(format!("invalid TLS server name `{host}`: {err}"))
    })
}

fn build_webhook_request(
    host_header: &str,
    path_and_query: &str,
    headers: &HashMap<String, String>,
    body_bytes: Vec<u8>,
) -> Result<Request<Full<Bytes>>> {
    let builder = Request::builder()
        .method(Method::POST)
        .uri(path_and_query)
        .header(HOST, host_header)
        .header(CONTENT_TYPE, "application/json");

    let mut parsed_headers = Vec::with_capacity(headers.len());
    for (k, v) in headers {
        let name = HeaderName::from_str(k).map_err(|err| {
            RustflowError::InvalidInput(format!("invalid webhook header name `{k}`: {err}"))
        })?;
        if name == HOST || name == CONTENT_LENGTH || name == TRANSFER_ENCODING {
            return Err(RustflowError::InvalidInput(format!(
                "forbidden webhook header `{k}`"
            )));
        }
        let val = HeaderValue::from_str(v).map_err(|err| {
            RustflowError::InvalidInput(format!("invalid webhook header value for `{k}`: {err}"))
        })?;
        parsed_headers.push((name, val));
    }

    let mut req = builder
        .body(Full::new(Bytes::from(body_bytes)))
        .map_err(|err| {
            RustflowError::Internal(format!("failed to build webhook request: {err}"))
        })?;
    for (name, val) in parsed_headers {
        if name == CONTENT_TYPE {
            req.headers_mut().insert(name, val);
        } else {
            req.headers_mut().append(name, val);
        }
    }
    Ok(req)
}

/// Context passed to an [`ActionExecutor`] when an automation fires.
#[derive(Clone, Debug, Serialize, Deserialize)]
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

    /// Durable runners supply the same identity on every attempt.
    async fn execute_keyed(
        &self,
        action: &ActionSpec,
        ctx: &ActionContext,
        _key: Option<&str>,
    ) -> Result<()> {
        self.execute(action, ctx).await
    }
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
    allow_private_networks: bool,
}

impl fmt::Debug for DefaultActionExecutor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DefaultActionExecutor")
            .field("storage", &self.storage.backend_name())
            .field("has_work_notifier", &self.work_notifier.is_some())
            .field("has_cancel_handler", &self.cancel_handler.is_some())
            .field("has_custom_tls", &self.tls_config.is_some())
            .field("allow_private_networks", &self.allow_private_networks)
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
            tls_config: default_tls_config().ok(),
            allow_private_networks: false,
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

    /// Permits outbound webhooks to target loopback, private, and link-local IP addresses.
    #[must_use]
    pub fn with_allow_private_networks(mut self, allow: bool) -> Self {
        self.allow_private_networks = allow;
        self
    }

    async fn send_webhook(
        url: &str,
        headers: &HashMap<String, String>,
        ctx: &ActionContext,
        tls_config: Option<&Arc<ClientConfig>>,
        allow_private_networks: bool,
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
        let bare_host = strip_ipv6_brackets(host);
        let default_port = if is_https { 443 } else { 80 };
        let port = uri.port_u16().unwrap_or(default_port);
        let host_header = if uri.port_u16().is_some() {
            format!("{host}:{port}")
        } else {
            host.to_string()
        };
        let path_and_query = uri
            .path_and_query()
            .map_or("/", http::uri::PathAndQuery::as_str);

        if let Ok(ip) = bare_host.parse::<IpAddr>()
            && !allow_private_networks
            && is_disallowed_ip(ip)
        {
            return Err(RustflowError::InvalidInput(format!(
                "webhook target IP {ip} is blocked by SSRF policy"
            )));
        }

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

        let req = build_webhook_request(&host_header, path_and_query, headers, body_bytes)?;

        let send_fut = async {
            let resolved_addrs: Vec<SocketAddr> = tokio::net::lookup_host((bare_host, port))
                .await
                .map_err(|err| {
                    RustflowError::Internal(format!(
                        "webhook DNS lookup for `{bare_host}` failed: {err}"
                    ))
                })?
                .collect();
            if resolved_addrs.is_empty() {
                return Err(RustflowError::Internal(format!(
                    "webhook host `{bare_host}` resolved to no addresses"
                )));
            }
            if !allow_private_networks {
                for sa in &resolved_addrs {
                    if is_disallowed_ip(sa.ip()) {
                        return Err(RustflowError::InvalidInput(format!(
                            "webhook target IP {} is blocked by SSRF policy",
                            sa.ip()
                        )));
                    }
                }
            }
            let mut last_err = None;
            let mut connected_stream = None;
            for target_addr in &resolved_addrs {
                match TcpStream::connect(*target_addr).await {
                    Ok(s) => {
                        connected_stream = Some(s);
                        break;
                    }
                    Err(err) => {
                        last_err = Some(RustflowError::Internal(format!(
                            "webhook connect to {target_addr} failed: {err}"
                        )));
                    }
                }
            }
            let Some(stream) = connected_stream else {
                return Err(last_err.unwrap_or_else(|| {
                    RustflowError::Internal(format!(
                        "webhook connect failed for `{bare_host}:{port}`"
                    ))
                }));
            };

            let status = if is_https {
                let owned_cfg;
                let cfg_ref = match tls_config {
                    Some(cfg) => cfg,
                    None => {
                        owned_cfg = default_tls_config()?;
                        &owned_cfg
                    }
                };
                let server_name = parse_tls_server_name(host)?;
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
        self.execute_keyed(action, ctx, None).await
    }

    async fn execute_keyed(
        &self,
        action: &ActionSpec,
        ctx: &ActionContext,
        key: Option<&str>,
    ) -> Result<()> {
        match action {
            ActionSpec::TriggerDeployment {
                deployment_id,
                parameters,
                name_prefix,
            } => {
                if let Some(key) = key
                    && let Some(existing) = self
                        .storage
                        .flow_runs()
                        .get_flow_run_by_idempotency_key(key)
                        .await?
                {
                    return if existing.deployment_id == Some(*deployment_id) {
                        Ok(())
                    } else {
                        Err(RustflowError::Conflict(
                            "action identity already belongs to a different deployment".into(),
                        ))
                    };
                }
                let dep = self
                    .storage
                    .deployments()
                    .get_deployment(*deployment_id)
                    .await?;
                let merged_params = merge_parameters(
                    &dep.parameters,
                    (!parameters.is_null()
                        && !parameters
                            .as_object()
                            .is_some_and(serde_json::Map::is_empty))
                    .then_some(parameters),
                );
                validate_run_parameters(&dep.parameter_schema, &merged_params)?;

                let plan = plan_deployment_run(self.storage.flow_runs(), &dep, None).await?;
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
                    initial_state: plan.initial_state,
                    parameters: merged_params,
                    idempotency_key: key.map(str::to_owned),
                    skip_late_expiration: false,
                };
                let run = match self
                    .storage
                    .flow_runs()
                    .create_flow_run_with_outcome(cmd)
                    .await?
                {
                    rustflow_storage::FlowRunCreation::Created(run) => run,
                    rustflow_storage::FlowRunCreation::Existing(run)
                        if run.deployment_id == Some(*deployment_id) =>
                    {
                        return Ok(());
                    }
                    _ => return Err(RustflowError::Conflict("action identity collision".into())),
                };
                for old_run in plan.superseded {
                    let reason = format!(
                        "superseded by automation `{}` (collision_strategy=cancel_old)",
                        ctx.automation_name
                    );
                    let target_state = RunState::cancelling().with_message(&reason);
                    match self
                        .storage
                        .flow_runs()
                        .apply_flow_run_state(ApplyFlowRunState {
                            flow_run_id: old_run.id,
                            expected_version: old_run.version,
                            state: target_state,
                            reason: Some(reason.clone()),
                        })
                        .await
                    {
                        Ok(_) => {
                            if let Some(ref handler) = self.cancel_handler {
                                handler(old_run.id, reason);
                            }
                        }
                        Err(err) => {
                            tracing::warn!(flow_run_id = %old_run.id, error = %err, "failed to cancel superseded run");
                        }
                    }
                }
                if run.state_type == StateType::Scheduled
                    && let Some(pool_id) = run.work_pool_id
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

                let mut notify_cancel = false;
                for attempt in 0..3 {
                    let current = self.storage.flow_runs().get_flow_run(target_id).await?;
                    if current.state_type.is_terminal() {
                        return Ok(());
                    }
                    let is_active_execution = matches!(
                        current.state_type,
                        rustflow_core::StateType::Pending | rustflow_core::StateType::Running
                    );
                    if current.state_type == rustflow_core::StateType::Cancelling {
                        notify_cancel = true;
                        break;
                    }
                    let next_state = if is_active_execution {
                        RunState::cancelling().with_message(cancel_reason.clone())
                    } else {
                        RunState::cancelled().with_message(cancel_reason.clone())
                    };
                    match self
                        .storage
                        .flow_runs()
                        .apply_flow_run_state(ApplyFlowRunState {
                            flow_run_id: target_id,
                            expected_version: current.version,
                            state: next_state,
                            reason: Some(cancel_reason.clone()),
                        })
                        .await
                    {
                        Ok(_) => {
                            notify_cancel = is_active_execution;
                            break;
                        }
                        Err(RustflowError::VersionMismatch { .. }) if attempt < 2 => continue,
                        Err(err) => return Err(err),
                    }
                }
                if notify_cancel && let Some(ref handler) = self.cancel_handler {
                    handler(target_id, cancel_reason);
                }
                Ok(())
            }
            ActionSpec::Webhook { url, headers } => {
                let mut headers = headers.clone();
                if let Some(key) = key {
                    headers.retain(|name, _| !name.eq_ignore_ascii_case("Idempotency-Key"));
                    headers.insert("Idempotency-Key".into(), key.into());
                }
                Self::send_webhook(
                    url,
                    &headers,
                    ctx,
                    self.tls_config.as_ref(),
                    self.allow_private_networks,
                )
                .await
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
    use rustflow_core::{CollisionStrategy, now_utc};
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
            false,
        )
        .await;
        assert!(matches!(err, Err(RustflowError::InvalidInput(_))));
    }

    #[tokio::test]
    async fn webhook_blocks_private_and_metadata_ips_by_default() {
        let ctx = sample_context();
        for url in [
            "http://127.0.0.1:8080/hook",
            "http://[::1]:8080/hook",
            "http://169.254.169.254/latest/meta-data",
            "http://10.0.0.1/internal",
        ] {
            let err =
                DefaultActionExecutor::send_webhook(url, &HashMap::new(), &ctx, None, false).await;
            assert!(
                matches!(err, Err(RustflowError::InvalidInput(_))),
                "expected SSRF block for {url}, got {err:?}"
            );
        }
    }

    #[test]
    fn webhook_ipv6_sni_and_header_sanitization() {
        assert!(parse_tls_server_name("[2001:db8::1]").is_ok());
        assert!(parse_tls_server_name("[::1]").is_ok());

        let bad = HashMap::from([("Host".to_string(), "evil.example".to_string())]);
        assert!(matches!(
            build_webhook_request("example.com", "/hook", &bad, Vec::new()),
            Err(RustflowError::InvalidInput(_))
        ));

        let custom_ct = HashMap::from([("Content-Type".to_string(), "text/plain".to_string())]);
        let req = build_webhook_request("example.com", "/hook", &custom_ct, Vec::new())
            .expect("custom content-type allowed");
        let ct_values: Vec<_> = req.headers().get_all(CONTENT_TYPE).iter().collect();
        assert_eq!(ct_values.len(), 1);
        assert_eq!(ct_values[0], "text/plain");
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

        DefaultActionExecutor::send_webhook(&url, &headers, &ctx, None, true)
            .await
            .expect("200 webhook succeeds");

        let err = DefaultActionExecutor::send_webhook(&url, &headers, &ctx, None, true).await;
        assert!(matches!(err, Err(RustflowError::Internal(_))));

        server_task.await.expect("server task");
    }

    #[tokio::test]
    async fn trigger_deployment_validates_schema_and_enforces_cancel_new() {
        use rustflow_core::{UpsertDeployment, UpsertFlow, UpsertWorkPool};
        use rustflow_storage::SqliteStorage;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("evt", "guarded-flow"))
            .await
            .unwrap();
        let pool = storage
            .work_pools()
            .upsert_work_pool(UpsertWorkPool::new("evt-pool", "process"))
            .await
            .unwrap();
        let dep = storage
            .deployments()
            .upsert_deployment(UpsertDeployment {
                flow_id: flow.id,
                work_pool_id: Some(pool.id),
                name: "guarded-dep".to_string(),
                parameter_schema: json!({
                    "type": "object",
                    "required": ["env"],
                    "properties": { "env": { "type": "string" } }
                }),
                concurrency_limit: Some(1),
                collision_strategy: CollisionStrategy::CancelNew,
                ..UpsertDeployment::new(flow.id, "guarded-dep")
            })
            .await
            .unwrap();

        let notify_count = Arc::new(AtomicUsize::new(0));
        let notify_clone = notify_count.clone();
        let exec =
            DefaultActionExecutor::new(storage.clone()).with_work_notifier(Arc::new(move |_| {
                notify_clone.fetch_add(1, Ordering::SeqCst);
            }));
        let ctx = sample_context();

        // Missing required param rejected.
        let err = exec
            .execute(
                &ActionSpec::TriggerDeployment {
                    deployment_id: dep.id,
                    parameters: json!({}),
                    name_prefix: None,
                },
                &ctx,
            )
            .await;
        assert!(matches!(err, Err(RustflowError::InvalidInput(_))));

        // Create an active run so CancelNew kicks in.
        storage
            .flow_runs()
            .create_flow_run(CreateFlowRun {
                flow_id: flow.id,
                deployment_id: Some(dep.id),
                work_pool_id: Some(pool.id),
                work_queue_id: None,
                parent_task_run_id: None,
                root_flow_run_id: None,
                name: "active-1".to_string(),
                initial_state: RunState::running(),
                parameters: json!({ "env": "prod" }),
                idempotency_key: None,
                skip_late_expiration: false,
            })
            .await
            .unwrap();

        let action = ActionSpec::TriggerDeployment {
            deployment_id: dep.id,
            parameters: json!({"env":"prod"}),
            name_prefix: Some("auto".to_string()),
        };
        for _ in 0..2 {
            exec.execute_keyed(&action, &ctx, Some("rf:action:stable"))
                .await
                .unwrap();
        }

        assert_eq!(notify_count.load(Ordering::SeqCst), 0);
        let runs = storage
            .flow_runs()
            .list_flow_runs(
                &rustflow_core::FlowRunFilter {
                    deployment_id: Some(dep.id),
                    ..Default::default()
                },
                rustflow_core::Pagination::new(10, 0),
            )
            .await
            .unwrap();
        assert_eq!(
            runs.iter().filter(|r| r.name == "auto-guarded-dep").count(),
            1
        );
        let created = runs.iter().find(|r| r.name == "auto-guarded-dep").unwrap();
        assert_eq!(created.state_type, StateType::Cancelled);
    }

    #[test]
    fn ssrf_filter_blocks_additional_reserved_and_embedded_ipv6_ranges() {
        for raw in [
            "0.0.0.1",
            "192.0.0.1",
            "198.18.0.1",
            "64:ff9b::169.254.169.254",
            "64:ff9b:1::10.0.0.1",
            "::127.0.0.1",
            "::ffff:0:127.0.0.1",
            "2002:7f00:0001::",
            "2001::1",
            "100::1",
            "fec0::1",
        ] {
            let ip: IpAddr = raw.parse().expect("valid ip");
            assert!(is_disallowed_ip(ip), "expected {raw} to be blocked");
        }
        let public_v4: IpAddr = "93.184.216.34".parse().unwrap();
        let public_v6: IpAddr = "2606:2800:220:1:248:1893:25c8:1946".parse().unwrap();
        assert!(!is_disallowed_ip(public_v4));
        assert!(!is_disallowed_ip(public_v6));
    }

    #[tokio::test]
    async fn trigger_deployment_cancel_old_transitions_pending_and_preserves_cancelling() {
        use rustflow_core::{UpsertDeployment, UpsertFlow, UpsertWorkPool};
        use rustflow_storage::SqliteStorage;
        use std::sync::atomic::Ordering;

        let storage = Arc::new(SqliteStorage::connect_in_memory(5_000, true).await.unwrap());
        let flow = storage
            .flows()
            .upsert_flow(UpsertFlow::new("ns", "action-co"))
            .await
            .unwrap();
        let pool = storage
            .work_pools()
            .upsert_work_pool(UpsertWorkPool::new("pool-action-co", "process"))
            .await
            .unwrap();
        let dep = storage
            .deployments()
            .upsert_deployment(UpsertDeployment {
                flow_id: flow.id,
                work_pool_id: Some(pool.id),
                name: "co-action-dep".to_string(),
                concurrency_limit: Some(1),
                collision_strategy: CollisionStrategy::CancelOld,
                ..UpsertDeployment::new(flow.id, "co-action-dep")
            })
            .await
            .unwrap();

        let pending = storage
            .flow_runs()
            .create_flow_run(CreateFlowRun {
                flow_id: flow.id,
                deployment_id: Some(dep.id),
                work_pool_id: Some(pool.id),
                work_queue_id: None,
                parent_task_run_id: None,
                root_flow_run_id: None,
                name: "old-pending".to_string(),
                initial_state: RunState::pending(),
                parameters: json!({}),
                idempotency_key: None,
                skip_late_expiration: false,
            })
            .await
            .unwrap();

        let cancels = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let cancels_cb = cancels.clone();
        let exec = DefaultActionExecutor::new(storage.clone()).with_cancel_handler(Arc::new(
            move |_, _| {
                cancels_cb.fetch_add(1, Ordering::SeqCst);
            },
        ));
        let ctx = sample_context();

        let invalid = exec
            .execute(
                &ActionSpec::TriggerDeployment {
                    deployment_id: dep.id,
                    parameters: json!([]),
                    name_prefix: None,
                },
                &ctx,
            )
            .await
            .unwrap_err();
        assert!(invalid.to_string().contains("JSON object"));
        assert_eq!(cancels.load(Ordering::SeqCst), 0);
        assert_eq!(
            storage
                .flow_runs()
                .get_flow_run(pending.id)
                .await
                .unwrap()
                .state_type,
            StateType::Pending
        );

        exec.execute(
            &ActionSpec::TriggerDeployment {
                deployment_id: dep.id,
                parameters: json!({}),
                name_prefix: Some("t1".to_string()),
            },
            &ctx,
        )
        .await
        .unwrap();
        assert_eq!(
            storage
                .flow_runs()
                .get_flow_run(pending.id)
                .await
                .unwrap()
                .state_type,
            StateType::Cancelling
        );
        assert_eq!(cancels.load(Ordering::SeqCst), 1);

        exec.execute(
            &ActionSpec::TriggerDeployment {
                deployment_id: dep.id,
                parameters: json!({}),
                name_prefix: Some("t2".to_string()),
            },
            &ctx,
        )
        .await
        .unwrap();
        assert_eq!(
            storage
                .flow_runs()
                .get_flow_run(pending.id)
                .await
                .unwrap()
                .state_type,
            StateType::Cancelling
        );
        assert_eq!(cancels.load(Ordering::SeqCst), 1);
    }
}
