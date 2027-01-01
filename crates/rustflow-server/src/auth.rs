//! Authentication (API keys, Basic Auth, DB-backed scoped keys), RBAC, workspace scoping,
//! and automatic audit logging for HTTP `/api/v1/*` and gRPC services.

use std::sync::Arc;

use axum::Json;
use axum::extract::{Request as AxumRequest, State};
use axum::http::{Method, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use ring::digest::{SHA256, digest};
use ring::hmac;
use ring::rand::{SecureRandom, SystemRandom};
use rustflow_core::{
    AuditLogEntry, AuditLogId, BasicUserConfig, Role, ScopedApiKeyConfig, now_utc,
};
use rustflow_storage::StorageBackend;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tonic::service::Interceptor;
use tonic::{Request as TonicRequest, Status};

/// Authenticated identity attached to HTTP request extensions.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthPrincipal {
    pub actor: String,
    pub role: Role,
    pub workspace: String,
    pub is_anonymous: bool,
}

impl AuthPrincipal {
    #[must_use]
    pub fn anonymous_admin() -> Self {
        Self {
            actor: "anonymous".to_string(),
            role: Role::Admin,
            workspace: "*".to_string(),
            is_anonymous: true,
        }
    }
}

/// Computes SHA-256 hex digest for storing and verifying dynamic API keys.
#[must_use]
pub fn hash_api_key(raw: &str) -> String {
    let hashed = digest(&SHA256, raw.as_bytes());
    hex_encode(hashed.as_ref())
}

/// Generates a new cryptographically random API key and its display prefix.
pub fn generate_api_key() -> rustflow_core::Result<(String, String)> {
    let rng = SystemRandom::new();
    let mut bytes = [0u8; 24];
    rng.fill(&mut bytes).map_err(|_| {
        rustflow_core::RustflowError::Internal(
            "failed to generate random API key bytes".to_string(),
        )
    })?;
    let raw = format!("rf_{}", hex_encode(&bytes));
    let prefix = raw.chars().take(11).collect();
    Ok((raw, prefix))
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0x0f) as usize] as char);
    }
    s
}

/// Constant-time byte slice equality check.
#[must_use]
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    ct_eq(a, b)
}

/// Verifies an HMAC-SHA256 hex signature (`sha256=<hex>` or raw `<hex>`) in constant time.
#[must_use]
pub fn verify_hmac_sha256_hex(secret: &[u8], body: &[u8], signature_header: &str) -> bool {
    let trimmed = signature_header.trim();
    let hex_sig = trimmed
        .strip_prefix("sha256=")
        .or_else(|| trimmed.strip_prefix("SHA256="))
        .unwrap_or(trimmed);
    let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
    let tag = hmac::sign(&key, body);
    let expected_hex = hex_encode(tag.as_ref());
    let provided_lower = hex_sig.to_ascii_lowercase();
    ct_eq(provided_lower.as_bytes(), expected_hex.as_bytes())
}

fn is_governance_path(path: &str) -> bool {
    path.starts_with("/api/v1/auth/")
        || path == "/api/v1/auth"
        || path.starts_with("/api/v1/workspaces")
        || path == "/api/v1/audit-logs"
}

/// Shared authenticator supporting static keys, scoped keys, Basic Auth, and DB-backed keys.
#[derive(Clone, Debug, Default)]
pub struct ApiAuth {
    static_keys: Arc<Vec<String>>,
    scoped_keys: Arc<Vec<ScopedApiKeyConfig>>,
    basic_users: Arc<Vec<BasicUserConfig>>,
    storage: Option<Arc<dyn StorageBackend>>,
    require_auth: bool,
    strict_workspace_isolation: bool,
}

impl ApiAuth {
    /// Creates an authenticator with simple admin static API keys (backward compatible).
    #[must_use]
    pub fn new(keys: Vec<String>) -> Self {
        let filtered: Vec<String> = keys
            .into_iter()
            .map(|k| k.trim().to_string())
            .filter(|k| !k.is_empty())
            .collect();
        Self {
            static_keys: Arc::new(filtered),
            scoped_keys: Arc::new(Vec::new()),
            basic_users: Arc::new(Vec::new()),
            storage: None,
            require_auth: false,
            strict_workspace_isolation: false,
        }
    }

    #[must_use]
    pub fn with_require_auth(mut self, require: bool) -> Self {
        self.require_auth = require;
        self
    }

    #[must_use]
    pub fn with_strict_workspace_isolation(mut self, strict: bool) -> Self {
        self.strict_workspace_isolation = strict;
        self
    }

    /// Returns `true` if `strict_workspace_isolation` is enabled.
    #[must_use]
    pub fn strict_workspace_isolation(&self) -> bool {
        self.strict_workspace_isolation
    }

    /// Returns `true` if at least one static admin credential exists in config.
    #[must_use]
    pub fn has_static_admin(&self) -> bool {
        !self.static_keys.is_empty()
            || self.scoped_keys.iter().any(|k| k.role == Role::Admin)
            || self.basic_users.iter().any(|u| u.role == Role::Admin)
    }

    #[must_use]
    pub fn with_scoped_keys(mut self, keys: Vec<ScopedApiKeyConfig>) -> Self {
        let filtered = keys
            .into_iter()
            .filter(|k| !k.key.trim().is_empty())
            .collect();
        self.scoped_keys = Arc::new(filtered);
        self
    }

    #[must_use]
    pub fn with_basic_auth(mut self, users: Vec<BasicUserConfig>) -> Self {
        let filtered = users
            .into_iter()
            .filter(|u| !u.username.trim().is_empty())
            .collect();
        self.basic_users = Arc::new(filtered);
        self
    }

    #[must_use]
    pub fn with_storage(mut self, storage: Arc<dyn StorageBackend>) -> Self {
        self.storage = Some(storage);
        self
    }

    /// Returns `true` when any static credential source is configured or `require_auth` is set.
    #[must_use]
    pub fn is_enabled(&self) -> bool {
        self.require_auth
            || !self.static_keys.is_empty()
            || !self.scoped_keys.is_empty()
            || !self.basic_users.is_empty()
    }

    pub async fn is_any_auth_enabled(&self) -> rustflow_core::Result<bool> {
        if self.is_enabled() {
            return Ok(true);
        }
        if let Some(ref storage) = self.storage {
            return storage.governance().has_any_api_keys().await;
        }
        Ok(false)
    }

    /// Authenticates HTTP request headers against static keys, Basic Auth, and DB API keys.
    pub async fn authenticate_http_headers(
        &self,
        headers: &axum::http::HeaderMap,
    ) -> Option<AuthPrincipal> {
        let basic_hit = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|hdr| self.authenticate_basic(hdr));
        let token = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(extract_bearer)
            .map(str::to_string)
            .or_else(|| {
                headers
                    .get("x-api-key")
                    .and_then(|v| v.to_str().ok())
                    .map(|s| s.trim().to_string())
            });
        self.authenticate_credentials(basic_hit, token).await
    }

    pub(crate) async fn record_audit(&self, event: AuditEvent) {
        write_audit_best_effort(self.storage.as_ref(), event).await;
    }

    /// Synchronously verifies a token against static & scoped keys (used by unit tests & gRPC).
    #[must_use]
    pub fn verify_token(&self, candidate: &str) -> bool {
        self.authenticate_static_token(candidate).is_some()
    }

    fn authenticate_static_token(&self, candidate: &str) -> Option<AuthPrincipal> {
        let mut admin_matched = 0u8;
        for expected in self.static_keys.iter() {
            admin_matched |= u8::from(ct_eq(candidate.as_bytes(), expected.as_bytes()));
        }
        if admin_matched != 0 {
            return Some(AuthPrincipal {
                actor: "static-api-key".to_string(),
                role: Role::Admin,
                workspace: "*".to_string(),
                is_anonymous: false,
            });
        }

        let mut scoped_hit: Option<AuthPrincipal> = None;
        for entry in self.scoped_keys.iter() {
            if ct_eq(candidate.as_bytes(), entry.key.trim().as_bytes()) {
                scoped_hit = Some(AuthPrincipal {
                    actor: format!("key:{}", entry.name),
                    role: entry.role,
                    workspace: entry.workspace.clone(),
                    is_anonymous: false,
                });
            }
        }
        scoped_hit
    }

    fn authenticate_basic(&self, header_val: &str) -> Option<AuthPrincipal> {
        let encoded = header_val
            .trim()
            .strip_prefix("Basic ")
            .or_else(|| header_val.trim().strip_prefix("basic "))?;
        let decoded = base64_decode(encoded.trim())?;
        let creds = String::from_utf8(decoded).ok()?;
        let (user, pass) = creds.split_once(':')?;
        let mut hit: Option<AuthPrincipal> = None;
        for entry in self.basic_users.iter() {
            let user_ok = ct_eq(user.as_bytes(), entry.username.as_bytes());
            let pass_ok = ct_eq(pass.as_bytes(), entry.password.as_bytes());
            if user_ok && pass_ok {
                hit = Some(AuthPrincipal {
                    actor: format!("user:{}", entry.username),
                    role: entry.role,
                    workspace: entry.workspace.clone(),
                    is_anonymous: false,
                });
            }
        }
        hit
    }

    async fn authenticate_credentials(
        &self,
        basic_hit: Option<AuthPrincipal>,
        token: Option<String>,
    ) -> Option<AuthPrincipal> {
        if let Some(principal) = basic_hit {
            return Some(principal);
        }

        let token = token?;
        if let Some(principal) = self.authenticate_static_token(&token) {
            return Some(principal);
        }

        if let Some(ref storage) = self.storage {
            let hashed = hash_api_key(&token);
            if let Ok(Some(record)) = storage.governance().find_api_key_by_hash(&hashed).await {
                let not_expired = record.expires_at.is_none_or(|exp| exp > now_utc());
                if !record.revoked && not_expired {
                    return Some(AuthPrincipal {
                        actor: format!("key:{}", record.name),
                        role: record.role,
                        workspace: record.workspace,
                        is_anonymous: false,
                    });
                }
            }
        }
        None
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

fn base64_decode(input: &str) -> Option<Vec<u8>> {
    fn val(b: u8) -> Option<u8> {
        match b {
            b'A'..=b'Z' => Some(b - b'A'),
            b'a'..=b'z' => Some(b - b'a' + 26),
            b'0'..=b'9' => Some(b - b'0' + 52),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    }
    let clean: Vec<u8> = input.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    if !clean.len().is_multiple_of(4) {
        return None;
    }
    let mut out = Vec::with_capacity((clean.len() / 4) * 3);
    for chunk in clean.chunks(4) {
        let a = val(chunk[0])?;
        let b = val(chunk[1])?;
        out.push((a << 2) | (b >> 4));
        if chunk[2] != b'=' {
            let c = val(chunk[2])?;
            out.push(((b & 0x0f) << 4) | (c >> 2));
            if chunk[3] != b'=' {
                let d = val(chunk[3])?;
                out.push(((c & 0x03) << 6) | d);
            }
        }
    }
    Some(out)
}

fn is_secret_reveal(method: &Method, path: &str) -> bool {
    if *method != Method::GET {
        return false;
    }
    if let Some(rest) = path.strip_prefix("/api/v1/variables/") {
        return !rest.is_empty();
    }
    if let Some(rest) = path.strip_prefix("/api/v1/blocks/") {
        return rest.split('/').count() == 2;
    }
    false
}

fn required_role(method: &Method, path: &str) -> Role {
    if path.starts_with("/api/v1/checkpoints/")
        || path == "/api/v1/waits"
        || path.starts_with("/api/v1/waits/")
    {
        return Role::Operator;
    }
    if path.starts_with("/api/v1/deliveries")
        || path.starts_with("/api/v1/auth/keys")
        || path.starts_with("/api/v1/audit-logs")
    {
        return Role::Admin;
    }
    if path.starts_with("/api/v1/workspaces") && *method != Method::GET {
        return Role::Admin;
    }
    if is_secret_reveal(method, path) {
        return Role::Operator;
    }
    match *method {
        Method::GET | Method::HEAD | Method::OPTIONS => Role::Viewer,
        _ => Role::Operator,
    }
}

fn should_audit(method: &Method, path: &str, status: StatusCode) -> bool {
    status == StatusCode::UNAUTHORIZED
        || status == StatusCode::FORBIDDEN
        || is_secret_reveal(method, path)
        || !matches!(*method, Method::GET | Method::HEAD | Method::OPTIONS)
}

pub(crate) struct AuditEvent {
    pub(crate) actor: String,
    pub(crate) role: String,
    pub(crate) workspace: String,
    pub(crate) method: String,
    pub(crate) path: String,
    pub(crate) status: StatusCode,
    pub(crate) detail: Option<String>,
}

async fn write_audit_best_effort(storage: Option<&Arc<dyn StorageBackend>>, event: AuditEvent) {
    let Some(storage) = storage else {
        return;
    };
    const MAX_AUDIT_PATH_CHARS: usize = 512;
    const MAX_AUDIT_WS_CHARS: usize = 128;
    let truncate_chars = |s: String, max: usize| -> String {
        if s.chars().count() <= max {
            s
        } else {
            s.chars().take(max).collect()
        }
    };
    let entry = AuditLogEntry {
        id: AuditLogId::new(),
        actor: event.actor,
        role: event.role,
        workspace: truncate_chars(event.workspace, MAX_AUDIT_WS_CHARS),
        method: event.method,
        path: truncate_chars(event.path, MAX_AUDIT_PATH_CHARS),
        status_code: i32::from(event.status.as_u16()),
        resource_kind: None,
        resource_id: None,
        detail: event.detail,
        occurred_at: now_utc(),
    };
    let _ = storage.governance().insert_audit_log(&entry).await;
}

/// Axum middleware enforcing authentication, RBAC, workspace scoping, and audit logging.
pub async fn http_auth_middleware(
    State(auth): State<ApiAuth>,
    mut req: AxumRequest,
    next: Next,
) -> Response {
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let req_workspace = req
        .headers()
        .get("x-rustflow-workspace")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("default")
        .to_string();

    let basic_hit = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|hdr| auth.authenticate_basic(hdr));
    let token = extract_http_token(&req);

    let principal = match auth.is_any_auth_enabled().await {
        Ok(true) => {
            let Some(p) = auth.authenticate_credentials(basic_hit, token).await else {
                write_audit_best_effort(
                    auth.storage.as_ref(),
                    AuditEvent {
                        actor: "unauthenticated".to_string(),
                        role: "none".to_string(),
                        workspace: req_workspace,
                        method: method.to_string(),
                        path,
                        status: StatusCode::UNAUTHORIZED,
                        detail: Some("missing or invalid credentials".to_string()),
                    },
                )
                .await;
                return (
                    StatusCode::UNAUTHORIZED,
                    Json(json!({ "error": "unauthorized" })),
                )
                    .into_response();
            };
            p
        }
        Ok(false) => AuthPrincipal::anonymous_admin(),
        Err(err) => {
            tracing::error!(error = %err, "failed to verify authentication configuration");
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "authentication backend unavailable" })),
            )
                .into_response();
        }
    };

    let needed = required_role(&method, &path);
    if !principal.role.allows(needed) {
        let msg = format!("forbidden: requires role `{needed}`");
        write_audit_best_effort(
            auth.storage.as_ref(),
            AuditEvent {
                actor: principal.actor,
                role: principal.role.as_str().to_string(),
                workspace: req_workspace,
                method: method.to_string(),
                path,
                status: StatusCode::FORBIDDEN,
                detail: Some(msg.clone()),
            },
        )
        .await;
        return (StatusCode::FORBIDDEN, Json(json!({ "error": msg }))).into_response();
    }

    if principal.workspace != "*" && principal.workspace != req_workspace {
        let msg = format!(
            "forbidden: principal restricted to workspace `{}`",
            principal.workspace
        );
        write_audit_best_effort(
            auth.storage.as_ref(),
            AuditEvent {
                actor: principal.actor,
                role: principal.role.as_str().to_string(),
                workspace: req_workspace,
                method: method.to_string(),
                path,
                status: StatusCode::FORBIDDEN,
                detail: Some(msg.clone()),
            },
        )
        .await;
        return (StatusCode::FORBIDDEN, Json(json!({ "error": msg }))).into_response();
    }

    if auth.strict_workspace_isolation && principal.workspace != "*" && !is_governance_path(&path) {
        let msg = format!(
            "forbidden: strict_workspace_isolation rejects non-wildcard workspace key `{}` on unscoped endpoint `{path}`",
            principal.workspace
        );
        write_audit_best_effort(
            auth.storage.as_ref(),
            AuditEvent {
                actor: principal.actor,
                role: principal.role.as_str().to_string(),
                workspace: req_workspace,
                method: method.to_string(),
                path,
                status: StatusCode::FORBIDDEN,
                detail: Some(msg.clone()),
            },
        )
        .await;
        return (StatusCode::FORBIDDEN, Json(json!({ "error": msg }))).into_response();
    }

    let actor = principal.actor.clone();
    let role_str = principal.role.as_str().to_string();
    let effective_ws = if req_workspace.is_empty() {
        "default".to_string()
    } else {
        req_workspace
    };
    req.extensions_mut().insert(principal);

    let resp = next.run(req).await;
    let status = resp.status();
    if should_audit(&method, &path, status) {
        write_audit_best_effort(
            auth.storage.as_ref(),
            AuditEvent {
                actor,
                role: role_str,
                workspace: effective_ws,
                method: method.to_string(),
                path,
                status,
                detail: None,
            },
        )
        .await;
    }
    resp
}

fn grpc_error_response(code: &str, message: &str) -> Response {
    let mut encoded = String::with_capacity(message.len());
    for b in message.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b' ' | b'-' | b'_' | b'.' | b':' | b'`') {
            encoded.push(b as char);
        } else {
            encoded.push('%');
            const HEX: &[u8; 16] = b"0123456789ABCDEF";
            encoded.push(HEX[(b >> 4) as usize] as char);
            encoded.push(HEX[(b & 0x0f) as usize] as char);
        }
    }
    let mut resp = Response::new(axum::body::Body::empty());
    *resp.status_mut() = StatusCode::OK;
    let headers = resp.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static("application/grpc"),
    );
    if let Ok(val) = axum::http::HeaderValue::from_str(code) {
        headers.insert("grpc-status", val);
    }
    if let Ok(val) = axum::http::HeaderValue::from_str(&encoded) {
        headers.insert("grpc-message", val);
    }
    resp
}

/// Async Axum middleware enforcing static keys, scoped keys, Basic Auth, dynamic DB API keys,
/// RBAC (`operator`/`admin`), and workspace scoping across all gRPC services.
pub async fn grpc_auth_middleware(
    State(auth): State<ApiAuth>,
    mut req: AxumRequest,
    next: Next,
) -> Response {
    let auth_enabled = match auth.is_any_auth_enabled().await {
        Ok(enabled) => enabled,
        Err(err) => {
            tracing::error!(error = %err, "failed to verify gRPC authentication configuration");
            return grpc_error_response("14", "authentication backend unavailable");
        }
    };
    if !auth_enabled {
        return next.run(req).await;
    }

    let path = req.uri().path().to_string();
    let req_workspace = req
        .headers()
        .get("x-rustflow-workspace")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("default")
        .to_string();

    let basic_hit = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|hdr| auth.authenticate_basic(hdr));
    let token = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(extract_bearer)
        .map(str::to_string)
        .or_else(|| {
            req.headers()
                .get("x-api-key")
                .and_then(|v| v.to_str().ok())
                .map(|s| s.trim().to_string())
        });

    let Some(principal) = auth.authenticate_credentials(basic_hit, token).await else {
        write_audit_best_effort(
            auth.storage.as_ref(),
            AuditEvent {
                actor: "unauthenticated".to_string(),
                role: "none".to_string(),
                workspace: req_workspace,
                method: "GRPC".to_string(),
                path,
                status: StatusCode::UNAUTHORIZED,
                detail: Some("missing or invalid gRPC credentials".to_string()),
            },
        )
        .await;
        return grpc_error_response("16", "missing or invalid API key");
    };

    if !principal.role.allows(Role::Operator) {
        let msg = "gRPC plane requires operator or admin role";
        write_audit_best_effort(
            auth.storage.as_ref(),
            AuditEvent {
                actor: principal.actor,
                role: principal.role.as_str().to_string(),
                workspace: req_workspace,
                method: "GRPC".to_string(),
                path,
                status: StatusCode::FORBIDDEN,
                detail: Some(msg.to_string()),
            },
        )
        .await;
        return grpc_error_response("7", msg);
    }

    if principal.workspace != "*" && principal.workspace != req_workspace {
        let msg = format!(
            "principal restricted to workspace `{}`",
            principal.workspace
        );
        write_audit_best_effort(
            auth.storage.as_ref(),
            AuditEvent {
                actor: principal.actor,
                role: principal.role.as_str().to_string(),
                workspace: req_workspace,
                method: "GRPC".to_string(),
                path,
                status: StatusCode::FORBIDDEN,
                detail: Some(msg.clone()),
            },
        )
        .await;
        return grpc_error_response("7", &msg);
    }

    if auth.strict_workspace_isolation && principal.workspace != "*" {
        let msg = format!(
            "strict_workspace_isolation rejects non-wildcard workspace key `{}` on gRPC plane",
            principal.workspace
        );
        write_audit_best_effort(
            auth.storage.as_ref(),
            AuditEvent {
                actor: principal.actor,
                role: principal.role.as_str().to_string(),
                workspace: req_workspace,
                method: "GRPC".to_string(),
                path,
                status: StatusCode::FORBIDDEN,
                detail: Some(msg.clone()),
            },
        )
        .await;
        return grpc_error_response("7", &msg);
    }

    req.extensions_mut().insert(principal);
    next.run(req).await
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
        let principal = meta
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .and_then(|raw| {
                self.auth.authenticate_basic(raw).or_else(|| {
                    extract_bearer(raw).and_then(|tok| self.auth.authenticate_static_token(tok))
                })
            })
            .or_else(|| {
                meta.get("x-api-key")
                    .and_then(|v| v.to_str().ok())
                    .map(str::trim)
                    .and_then(|tok| self.auth.authenticate_static_token(tok))
            });

        match principal {
            Some(p) if p.role.allows(Role::Operator) => Ok(req),
            Some(_) => Err(Status::permission_denied(
                "gRPC plane requires operator or admin role",
            )),
            None => Err(Status::unauthenticated("missing or invalid API key")),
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
        assert!(auth.authenticate_static_token("anything").is_none());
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
    fn interceptor_validates_bearer_basic_and_roles() {
        let mut interceptor = GrpcAuthInterceptor::new(
            ApiAuth::new(vec!["top-secret".to_string()])
                .with_scoped_keys(vec![ScopedApiKeyConfig {
                    name: "ro".to_string(),
                    key: "viewer-key".to_string(),
                    role: Role::Viewer,
                    workspace: "default".to_string(),
                }])
                .with_basic_auth(vec![BasicUserConfig {
                    username: "alice".to_string(),
                    password: "pw".to_string(),
                    role: Role::Operator,
                    workspace: "default".to_string(),
                }]),
        );
        assert!(interceptor.call(TonicRequest::new(())).is_err());

        let mut bearer_req = TonicRequest::new(());
        bearer_req
            .metadata_mut()
            .insert("authorization", "Bearer top-secret".parse().unwrap());
        assert!(interceptor.call(bearer_req).is_ok());

        let mut viewer_req = TonicRequest::new(());
        viewer_req
            .metadata_mut()
            .insert("x-api-key", "viewer-key".parse().unwrap());
        assert_eq!(
            interceptor.call(viewer_req).unwrap_err().code(),
            tonic::Code::PermissionDenied
        );

        // "alice:pw" -> "YWxpY2U6cHc="
        let mut basic_req = TonicRequest::new(());
        basic_req
            .metadata_mut()
            .insert("authorization", "Basic YWxpY2U6cHc=".parse().unwrap());
        assert!(interceptor.call(basic_req).is_ok());
    }

    #[test]
    fn hmac_sha256_matches_rfc_4231_test_vector_2() {
        // RFC 4231 Test Case 2: Key = "Jefe", Data = "what do ya want for nothing?"
        let expected = "sha256=5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843";
        assert!(verify_hmac_sha256_hex(
            b"Jefe",
            b"what do ya want for nothing?",
            expected
        ));
        assert!(verify_hmac_sha256_hex(
            b"Jefe",
            b"what do ya want for nothing?",
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        ));
        assert!(!verify_hmac_sha256_hex(b"Jefe", b"tampered", expected));
    }
}
