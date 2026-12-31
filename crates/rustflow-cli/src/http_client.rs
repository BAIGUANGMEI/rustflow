//! Minimal HTTP/HTTPS JSON client for `rustflow` management CLI subcommands.

use std::sync::Arc;
use std::time::Duration;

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

const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

fn strip_ipv6_brackets(host: &str) -> &str {
    host.strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host)
}

async fn connect_tcp_with_timeout(host: &str, port: u16, timeout: Duration) -> Result<TcpStream> {
    let connect_host = strip_ipv6_brackets(host);
    tokio::time::timeout(timeout, TcpStream::connect((connect_host, port)))
        .await
        .map_err(|_| RustflowError::Internal(format!("timed out connecting to {host}:{port}")))?
        .map_err(|err| {
            RustflowError::Internal(format!("failed to connect to {host}:{port}: {err}"))
        })
}

async fn connect_tls_with_timeout(
    stream: TcpStream,
    host: &str,
    timeout: Duration,
) -> Result<tokio_rustls::client::TlsStream<TcpStream>> {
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
    let connect_host = strip_ipv6_brackets(host);
    let server_name = ServerName::try_from(connect_host.to_string()).map_err(|err| {
        RustflowError::InvalidInput(format!("invalid TLS server name `{host}`: {err}"))
    })?;
    tokio::time::timeout(timeout, connector.connect(server_name, stream))
        .await
        .map_err(|_| RustflowError::Internal(format!("TLS handshake timed out for {host}")))?
        .map_err(|err| RustflowError::Internal(format!("tls connect failed: {err}")))
}

fn process_sse_bytes(pending: &mut Vec<u8>, chunk: &[u8], out: &mut Vec<String>) {
    pending.extend_from_slice(chunk);
    while let Some(pos) = pending.iter().position(|&b| b == b'\n') {
        let mut line_bytes: Vec<u8> = pending.drain(..=pos).collect();
        line_bytes.pop(); // drop '\n'
        if line_bytes.last() == Some(&b'\r') {
            line_bytes.pop();
        }
        let line = String::from_utf8_lossy(&line_bytes);
        if let Some(payload) = line.strip_prefix("data:") {
            out.push(payload.trim().to_string());
        }
    }
}

fn flush_sse_eof(pending: &mut Vec<u8>, out: &mut Vec<String>) {
    if pending.is_empty() {
        return;
    }
    if pending.last() == Some(&b'\r') {
        pending.pop();
    }
    let line = String::from_utf8_lossy(pending);
    if let Some(payload) = line.strip_prefix("data:") {
        out.push(payload.trim().to_string());
    }
    pending.clear();
}

/// Authenticated REST client targeting a `rustflow` server URL.
#[derive(Clone, Debug)]
pub(crate) struct CliHttpClient {
    base_url: String,
    api_key: Option<String>,
    workspace: Option<String>,
    timeout: Duration,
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
            timeout: DEFAULT_REQUEST_TIMEOUT,
        }
    }

    #[cfg(test)]
    fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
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
        if scheme != "http" && scheme != "https" {
            return Err(RustflowError::InvalidInput(format!(
                "unsupported URL scheme `{scheme}` (expected http or https)"
            )));
        }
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

        let timeout = self.timeout;
        let (status, raw_bytes) = tokio::time::timeout(timeout, async {
            let stream = connect_tcp_with_timeout(&host, port, timeout).await?;
            let resp = match scheme {
                "http" => {
                    let io = TokioIo::new(stream);
                    let (mut sender, conn) = http1::handshake(io).await.map_err(|err| {
                        RustflowError::Internal(format!("http handshake failed: {err}"))
                    })?;
                    tokio::spawn(async move {
                        let _ = conn.await;
                    });
                    sender.send_request(req).await.map_err(|err| {
                        RustflowError::Internal(format!("http request failed: {err}"))
                    })?
                }
                _ => {
                    let tls_stream = connect_tls_with_timeout(stream, &host, timeout).await?;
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
            };

            let status = resp.status();
            let raw_bytes = resp
                .into_body()
                .collect()
                .await
                .map_err(|err| RustflowError::Internal(format!("failed to read body: {err}")))?
                .to_bytes();
            Ok::<_, RustflowError>((status, raw_bytes))
        })
        .await
        .map_err(|_| RustflowError::Internal(format!("HTTP request to {full_url} timed out")))??;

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

        let stream = connect_tcp_with_timeout(&host, port, self.timeout).await?;

        let mut body = tokio::time::timeout(self.timeout, async {
            if scheme == "http" {
                let io = TokioIo::new(stream);
                let (mut sender, conn) = http1::handshake(io).await.map_err(|err| {
                    RustflowError::Internal(format!("http handshake failed: {err}"))
                })?;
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
                Ok(resp.into_body())
            } else {
                let tls_stream = connect_tls_with_timeout(stream, &host, self.timeout).await?;
                let io = TokioIo::new(tls_stream);
                let (mut sender, conn) = http1::handshake(io).await.map_err(|err| {
                    RustflowError::Internal(format!("https handshake failed: {err}"))
                })?;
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
                Ok(resp.into_body())
            }
        })
        .await
        .map_err(|_| RustflowError::Internal(format!("SSE connect to {full_url} timed out")))??;

        let mut pending: Vec<u8> = Vec::new();
        let mut lines = Vec::new();
        while let Some(frame) = body.frame().await {
            let frame = frame
                .map_err(|err| RustflowError::Internal(format!("SSE stream read failed: {err}")))?;
            if let Some(data) = frame.data_ref() {
                process_sse_bytes(&mut pending, data, &mut lines);
                for payload in lines.drain(..) {
                    println!("{payload}");
                }
            }
        }
        flush_sse_eof(&mut pending, &mut lines);
        for payload in lines {
            println!("{payload}");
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

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[test]
    fn sse_buffer_decodes_split_multibyte_utf8_and_trailing_line() {
        let full = "data: 你好世界🚀\n\ndata: trailing-no-nl".as_bytes();
        let split_at = full.iter().position(|&b| b == 0xE4).unwrap() + 1;
        let mut pending = Vec::new();
        let mut out = Vec::new();
        process_sse_bytes(&mut pending, &full[..split_at], &mut out);
        assert!(out.is_empty());
        process_sse_bytes(&mut pending, &full[split_at..], &mut out);
        flush_sse_eof(&mut pending, &mut out);
        assert_eq!(out, vec!["你好世界🚀", "trailing-no-nl"]);
    }

    #[tokio::test]
    async fn ipv6_request_and_timeout_work_cleanly() {
        if let Ok(listener) = TcpListener::bind("[::1]:0").await {
            let addr = listener.local_addr().expect("ipv6 addr");
            let server = tokio::spawn(async move {
                let (mut sock, _) = listener.accept().await.expect("accept");
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await.expect("read");
                sock.write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 11\r\n\r\n{\"ok\":true}",
                )
                .await
                .expect("write");
            });
            let client = CliHttpClient::new_with_workspace(
                format!("http://[::1]:{}", addr.port()),
                None,
                None,
            );
            let res = client
                .request_json(Method::GET, "/healthz", None)
                .await
                .expect("ipv6 GET ok");
            assert_eq!(res["ok"], serde_json::json!(true));
            server.await.expect("server task");
        }

        // Stalled server must hit request timeout.
        let stalled = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let stalled_addr = stalled.local_addr().expect("addr");
        let _hold = tokio::spawn(async move {
            let (_sock, _) = stalled.accept().await.expect("accept");
            tokio::time::sleep(Duration::from_secs(5)).await;
        });
        let client =
            CliHttpClient::new_with_workspace(format!("http://{stalled_addr}"), None, None)
                .with_timeout(Duration::from_millis(120));
        let err = client
            .request_json(Method::GET, "/slow", None)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("timed out"), "{err}");
    }
}
