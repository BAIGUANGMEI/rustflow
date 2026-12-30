//! Minimal HTTP/HTTPS JSON client for `rustflow` management CLI subcommands.

use std::sync::Arc;

use http::{Method, Request, Uri, header};
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use rustflow_core::{Result, RustflowError};
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, RootCertStore};
use serde_json::Value;
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

/// Authenticated REST client targeting a `rustflow` server URL.
#[derive(Clone, Debug)]
pub(crate) struct CliHttpClient {
    base_url: String,
    api_key: Option<String>,
    workspace: Option<String>,
}

impl CliHttpClient {
    pub(crate) fn new_with_workspace(
        base_url: String,
        api_key: Option<String>,
        workspace: Option<String>,
    ) -> Self {
        let api_key = api_key
            .map(|k| k.trim().to_string())
            .filter(|k| !k.is_empty());
        let workspace = workspace
            .map(|w| w.trim().to_string())
            .filter(|w| !w.is_empty());
        Self {
            base_url: base_url.trim_end_matches('/').to_string(),
            api_key,
            workspace,
        }
    }

    pub(crate) async fn request_json(
        &self,
        method: Method,
        path_and_query: &str,
        body: Option<&Value>,
    ) -> Result<Value> {
        let full_url = format!("{}{}", self.base_url, path_and_query);
        let uri: Uri = full_url.parse().map_err(|err| {
            RustflowError::InvalidInput(format!("invalid URL `{full_url}`: {err}"))
        })?;
        let scheme = uri.scheme_str().unwrap_or("http");
        let host = uri
            .host()
            .ok_or_else(|| RustflowError::InvalidInput(format!("URL missing host: {full_url}")))?
            .to_string();
        let port = uri.port_u16().unwrap_or(match scheme {
            "https" => 443,
            _ => 80,
        });
        let authority = if uri.port_u16().is_some() {
            format!("{host}:{port}")
        } else {
            host.clone()
        };
        let target = uri
            .path_and_query()
            .map_or("/", |pq| pq.as_str())
            .to_string();

        let payload = match body {
            Some(val) => Bytes::from(
                serde_json::to_vec(val)
                    .map_err(|err| RustflowError::Serialization(err.to_string()))?,
            ),
            None => Bytes::new(),
        };

        let mut builder = Request::builder()
            .method(method)
            .uri(target)
            .header(header::HOST, authority);
        if !payload.is_empty() {
            builder = builder.header(header::CONTENT_TYPE, "application/json");
        }
        if let Some(ref key) = self.api_key {
            builder = builder.header(header::AUTHORIZATION, format!("Bearer {key}"));
        }
        if let Some(ref ws) = self.workspace {
            builder = builder.header("x-rustflow-workspace", ws.as_str());
        }
        let req = builder
            .body(Full::new(payload))
            .map_err(|err| RustflowError::Internal(format!("failed to build request: {err}")))?;

        let stream = TcpStream::connect((host.as_str(), port))
            .await
            .map_err(|err| {
                RustflowError::Internal(format!("failed to connect to {host}:{port}: {err}"))
            })?;

        let resp = match scheme {
            "http" => {
                let io = TokioIo::new(stream);
                let (mut sender, conn) = http1::handshake(io).await.map_err(|err| {
                    RustflowError::Internal(format!("http handshake failed: {err}"))
                })?;
                tokio::spawn(async move {
                    let _ = conn.await;
                });
                sender
                    .send_request(req)
                    .await
                    .map_err(|err| RustflowError::Internal(format!("http request failed: {err}")))?
            }
            "https" => {
                let mut roots = RootCertStore::empty();
                roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
                // Reuse `ring` crypto provider already shared across sqlx/kube/nats.
                #[allow(deprecated)]
                let provider = Arc::new(rustls::crypto::ring::default_provider());
                let tls_cfg = ClientConfig::builder_with_provider(provider)
                    .with_safe_default_protocol_versions()
                    .map_err(|err| RustflowError::Internal(format!("tls init failed: {err}")))?
                    .with_root_certificates(roots)
                    .with_no_client_auth();
                let connector = TlsConnector::from(Arc::new(tls_cfg));
                let server_name = ServerName::try_from(host.clone()).map_err(|err| {
                    RustflowError::InvalidInput(format!("invalid TLS server name `{host}`: {err}"))
                })?;
                let tls_stream = connector
                    .connect(server_name, stream)
                    .await
                    .map_err(|err| RustflowError::Internal(format!("tls connect failed: {err}")))?;
                let io = TokioIo::new(tls_stream);
                let (mut sender, conn) = http1::handshake(io).await.map_err(|err| {
                    RustflowError::Internal(format!("https handshake failed: {err}"))
                })?;
                tokio::spawn(async move {
                    let _ = conn.await;
                });
                sender.send_request(req).await.map_err(|err| {
                    RustflowError::Internal(format!("https request failed: {err}"))
                })?
            }
            other => {
                return Err(RustflowError::InvalidInput(format!(
                    "unsupported URL scheme `{other}` (expected http or https)"
                )));
            }
        };

        let status = resp.status();
        let raw_bytes = resp
            .into_body()
            .collect()
            .await
            .map_err(|err| RustflowError::Internal(format!("failed to read body: {err}")))?
            .to_bytes();
        let parsed: Value = if raw_bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&raw_bytes)
                .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&raw_bytes).into_owned()))
        };

        if !status.is_success() {
            let msg = parsed
                .get("error")
                .and_then(Value::as_str)
                .map_or_else(|| parsed.to_string(), ToString::to_string);
            return Err(RustflowError::Internal(format!("HTTP {status}: {msg}")));
        }

        Ok(parsed)
    }

    pub(crate) async fn stream_sse(&self, path_and_query: &str) -> Result<()> {
        let full_url = format!("{}{}", self.base_url, path_and_query);
        let uri: Uri = full_url.parse().map_err(|err| {
            RustflowError::InvalidInput(format!("invalid URL `{full_url}`: {err}"))
        })?;
        let scheme = uri.scheme_str().unwrap_or("http");
        if scheme != "http" && scheme != "https" {
            return Err(RustflowError::InvalidInput(format!(
                "unsupported URL scheme `{scheme}`"
            )));
        }
        let host = uri
            .host()
            .ok_or_else(|| RustflowError::InvalidInput(format!("URL missing host: {full_url}")))?
            .to_string();
        let port = uri
            .port_u16()
            .unwrap_or(if scheme == "https" { 443 } else { 80 });
        let authority = if uri.port_u16().is_some() {
            format!("{host}:{port}")
        } else {
            host.clone()
        };
        let target = uri
            .path_and_query()
            .map_or("/", |pq| pq.as_str())
            .to_string();

        let mut builder = Request::builder()
            .method(Method::GET)
            .uri(target)
            .header(header::HOST, authority)
            .header(header::ACCEPT, "text/event-stream");
        if let Some(ref key) = self.api_key {
            builder = builder.header(header::AUTHORIZATION, format!("Bearer {key}"));
        }
        if let Some(ref ws) = self.workspace {
            builder = builder.header("x-rustflow-workspace", ws.as_str());
        }
        let req = builder.body(Full::new(Bytes::new())).map_err(|err| {
            RustflowError::Internal(format!("failed to build SSE request: {err}"))
        })?;

        let stream = TcpStream::connect((host.as_str(), port))
            .await
            .map_err(|err| RustflowError::Internal(format!("failed to connect: {err}")))?;

        let mut body = if scheme == "http" {
            let io = TokioIo::new(stream);
            let (mut sender, conn) = http1::handshake(io)
                .await
                .map_err(|err| RustflowError::Internal(format!("http handshake failed: {err}")))?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            let resp = sender
                .send_request(req)
                .await
                .map_err(|err| RustflowError::Internal(format!("SSE request failed: {err}")))?;
            if !resp.status().is_success() {
                return Err(RustflowError::Internal(format!("HTTP {}", resp.status())));
            }
            resp.into_body()
        } else {
            let mut roots = RootCertStore::empty();
            roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
            #[allow(deprecated)]
            let provider = Arc::new(rustls::crypto::ring::default_provider());
            let tls_cfg = ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .map_err(|err| RustflowError::Internal(format!("tls init failed: {err}")))?
                .with_root_certificates(roots)
                .with_no_client_auth();
            let connector = TlsConnector::from(Arc::new(tls_cfg));
            let server_name = ServerName::try_from(host.clone()).map_err(|err| {
                RustflowError::InvalidInput(format!("invalid TLS server name `{host}`: {err}"))
            })?;
            let tls_stream = connector
                .connect(server_name, stream)
                .await
                .map_err(|err| RustflowError::Internal(format!("tls connect failed: {err}")))?;
            let io = TokioIo::new(tls_stream);
            let (mut sender, conn) = http1::handshake(io)
                .await
                .map_err(|err| RustflowError::Internal(format!("https handshake failed: {err}")))?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            let resp = sender
                .send_request(req)
                .await
                .map_err(|err| RustflowError::Internal(format!("SSE request failed: {err}")))?;
            if !resp.status().is_success() {
                return Err(RustflowError::Internal(format!("HTTP {}", resp.status())));
            }
            resp.into_body()
        };

        let mut pending = String::new();
        while let Some(frame) = body.frame().await {
            let frame = frame
                .map_err(|err| RustflowError::Internal(format!("SSE stream read failed: {err}")))?;
            if let Some(data) = frame.data_ref() {
                pending.push_str(&String::from_utf8_lossy(data));
                while let Some(pos) = pending.find('\n') {
                    let line = pending[..pos].trim_end_matches('\r').to_string();
                    pending.drain(..=pos);
                    if let Some(payload) = line.strip_prefix("data:") {
                        println!("{}", payload.trim());
                    }
                }
            }
        }
        Ok(())
    }
}

pub(crate) fn encode_path_segment(seg: &str) -> String {
    let mut out = String::with_capacity(seg.len());
    for b in seg.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push('%');
            const HEX: &[u8; 16] = b"0123456789ABCDEF";
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0f) as usize] as char);
        }
    }
    out
}
