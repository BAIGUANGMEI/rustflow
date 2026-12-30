//! Optional Bearer token / API key authentication for HTTP `/api/v1/*` and gRPC services.

use std::sync::Arc;

use axum::Json;
use axum::extract::{Request as AxumRequest, State};
use axum::http::{StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use serde_json::json;
use tonic::service::Interceptor;
use tonic::{Request as TonicRequest, Status};

/// Shared API key verifier with constant-time byte comparison.
#[derive(Clone, Debug, Default)]
pub struct ApiAuth {
    keys: Arc<Vec<String>>,
}

impl ApiAuth {
    /// Creates an authenticator. When `keys` is empty, authentication is disabled.
    #[must_use]
    pub fn new(keys: Vec<String>) -> Self {
        let filtered: Vec<String> = keys
            .into_iter()
            .map(|k| k.trim().to_string())
            .filter(|k| !k.is_empty())
            .collect();
        Self {
            keys: Arc::new(filtered),
        }
    }

    /// Returns `true` when at least one API key is configured.
    #[must_use]
    pub fn is_enabled(&self) -> bool {
        !self.keys.is_empty()
    }

    /// Checks a candidate token against all configured keys in constant time per key.
    #[must_use]
    pub fn verify_token(&self, candidate: &str) -> bool {
        if !self.is_enabled() {
            return true;
        }
        let mut matched = 0u8;
        for expected in self.keys.iter() {
            matched |= u8::from(ct_eq(candidate.as_bytes(), expected.as_bytes()));
        }
        matched != 0
    }
}

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn extract_bearer(raw: &str) -> Option<&str> {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix("Bearer ") {
        Some(rest.trim())
    } else if let Some(rest) = trimmed.strip_prefix("bearer ") {
        Some(rest.trim())
    } else {
        None
    }
}

fn extract_http_token(req: &AxumRequest) -> Option<String> {
    if let Some(val) = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(extract_bearer)
    {
        return Some(val.to_string());
    }
    if let Some(val) = req.headers().get("x-api-key").and_then(|v| v.to_str().ok()) {
        return Some(val.trim().to_string());
    }
    if let Some(query) = req.uri().query() {
        for pair in query.split('&') {
            if let Some(raw_val) = pair.strip_prefix("api_key=") {
                return Some(percent_decode(raw_val));
            }
        }
    }
    None
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(h1), Some(h2)) = (hex_nibble(bytes[i + 1]), hex_nibble(bytes[i + 2]))
        {
            out.push((h1 << 4) | h2);
            i += 3;
            continue;
        }
        if bytes[i] == b'+' {
            out.push(b' ');
        } else {
            out.push(bytes[i]);
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Axum middleware enforcing [`ApiAuth`] on protected HTTP `/api/v1/*` routes.
pub async fn http_auth_middleware(
    State(auth): State<ApiAuth>,
    req: AxumRequest,
    next: Next,
) -> Response {
    if !auth.is_enabled() {
        return next.run(req).await;
    }
    match extract_http_token(&req) {
        Some(token) if auth.verify_token(&token) => next.run(req).await,
        _ => (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "unauthorized" })),
        )
            .into_response(),
    }
}

/// Tonic gRPC interceptor enforcing [`ApiAuth`] across all RPC services.
#[derive(Clone, Debug, Default)]
pub struct GrpcAuthInterceptor {
    auth: ApiAuth,
}

impl GrpcAuthInterceptor {
    #[must_use]
    pub fn new(auth: ApiAuth) -> Self {
        Self { auth }
    }
}

impl Interceptor for GrpcAuthInterceptor {
    fn call(&mut self, req: TonicRequest<()>) -> Result<TonicRequest<()>, Status> {
        if !self.auth.is_enabled() {
            return Ok(req);
        }
        let meta = req.metadata();
        let token = meta
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .and_then(extract_bearer)
            .or_else(|| {
                meta.get("x-api-key")
                    .and_then(|v| v.to_str().ok())
                    .map(str::trim)
            });

        match token {
            Some(tok) if self.auth.verify_token(tok) => Ok(req),
            _ => Err(Status::unauthenticated("missing or invalid API key")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disabled_auth_allows_everything() {
        let auth = ApiAuth::new(vec![]);
        assert!(!auth.is_enabled());
        assert!(auth.verify_token("anything"));
    }

    #[test]
    fn enabled_auth_checks_keys_accurately() {
        let auth = ApiAuth::new(vec!["secret-one".to_string(), "secret-two".to_string()]);
        assert!(auth.is_enabled());
        assert!(auth.verify_token("secret-one"));
        assert!(auth.verify_token("secret-two"));
        assert!(!auth.verify_token("secret-on"));
        assert!(!auth.verify_token("wrong"));
    }

    #[test]
    fn interceptor_validates_bearer_and_x_api_key() {
        let mut interceptor =
            GrpcAuthInterceptor::new(ApiAuth::new(vec!["top-secret".to_string()]));
        assert!(interceptor.call(TonicRequest::new(())).is_err());

        let mut bearer_req = TonicRequest::new(());
        bearer_req
            .metadata_mut()
            .insert("authorization", "Bearer top-secret".parse().unwrap());
        assert!(interceptor.call(bearer_req).is_ok());

        let mut key_req = TonicRequest::new(());
        key_req
            .metadata_mut()
            .insert("x-api-key", "top-secret".parse().unwrap());
        assert!(interceptor.call(key_req).is_ok());
    }
}
