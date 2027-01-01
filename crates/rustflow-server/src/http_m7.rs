//! M7 HTTP handlers: cross-run & live SSE logs, artifacts, typed encrypted blocks,
//! automation deletion, RBAC whoami, dynamic API keys, workspaces, and audit logs.

use std::convert::Infallible;
use std::str::FromStr;
use std::time::Duration;

use axum::Extension;
use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, Utc};
use futures_util::StreamExt;
use rustflow_core::{
    ApiKeyId, ArtifactFilter, ArtifactId, ArtifactKind, AuditLogFilter, BlockDocument, BlockType,
    CreateApiKeyRecord, CreateArtifact, FlowRunId, LogEntry, LogFilter, Pagination, Role,
    RustflowError, TaskRunId, UpsertBlockDocument, UpsertBlockType, UpsertWorkspace,
    builtin_block_types, mask_block_data, now_utc, truncate_micros, validate_parameters,
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_stream::wrappers::{BroadcastStream, errors::BroadcastStreamRecvError};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::auth::{AuthPrincipal, generate_api_key, hash_api_key};
use crate::http::{HttpState, error_response};

#[derive(Debug, Deserialize)]
pub(crate) struct LogsQuery {
    flow_run_id: Option<String>,
    task_run_id: Option<String>,
    level: Option<String>,
    q: Option<String>,
    since: Option<DateTime<Utc>>,
    until: Option<DateTime<Utc>>,
    limit: Option<u32>,
    offset: Option<u32>,
    #[serde(default)]
    report_gaps: bool,
}

#[derive(Debug, Deserialize)]
pub(crate) struct IngestLogItem {
    flow_run_id: Option<String>,
    task_run_id: Option<String>,
    #[serde(default = "default_info")]
    level: String,
    message: String,
    #[serde(default = "default_logger")]
    logger_name: String,
    timestamp: Option<DateTime<Utc>>,
}

fn default_info() -> String {
    "INFO".to_string()
}

fn default_logger() -> String {
    "rustflow".to_string()
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub(crate) enum IngestLogsBody {
    Batch { logs: Vec<IngestLogItem> },
    Single(IngestLogItem),
}

#[derive(Debug, Deserialize)]
pub(crate) struct ListArtifactsQuery {
    flow_run_id: Option<String>,
    task_run_id: Option<String>,
    key: Option<String>,
    kind: Option<String>,
    limit: Option<u32>,
    offset: Option<u32>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct CreateArtifactRequest {
    key: Option<String>,
    kind: ArtifactKind,
    flow_run_id: Option<String>,
    task_run_id: Option<String>,
    description: Option<String>,
    data: Value,
}

#[derive(Debug, Deserialize)]
pub(crate) struct UpsertBlockTypeRequest {
    slug: String,
    display_name: String,
    description: Option<String>,
    schema: Value,
    #[serde(default)]
    secret_fields: Vec<String>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct ListBlocksQuery {
    block_type_slug: Option<String>,
    limit: Option<u32>,
    offset: Option<u32>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct UpsertBlockDocumentRequest {
    block_type_slug: String,
    name: String,
    data: Value,
    description: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct CreateApiKeyRequest {
    name: String,
    #[serde(default = "default_operator_role")]
    role: Role,
    #[serde(default = "default_workspace")]
    workspace: String,
    expires_at: Option<DateTime<Utc>>,
}

const fn default_operator_role() -> Role {
    Role::Operator
}

fn default_workspace() -> String {
    "default".to_string()
}

#[derive(Debug, Deserialize)]
pub(crate) struct UpsertWorkspaceRequest {
    name: String,
    description: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct AuditLogsQuery {
    actor: Option<String>,
    workspace: Option<String>,
    method: Option<String>,
    since: Option<DateTime<Utc>>,
    until: Option<DateTime<Utc>>,
    limit: Option<u32>,
    offset: Option<u32>,
}

fn parse_opt_id<T>(raw: Option<String>, field: &str) -> Result<Option<T>, Response>
where
    T: FromStr,
    T::Err: std::fmt::Display,
{
    match raw {
        Some(s) if !s.trim().is_empty() => T::from_str(s.trim()).map(Some).map_err(|err| {
            error_response(RustflowError::InvalidInput(format!(
                "invalid {field}: {err}"
            )))
        }),
        _ => Ok(None),
    }
}

fn normalized_text(raw: Option<String>) -> Option<String> {
    raw.map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
}

impl LogsQuery {
    fn into_filter(self, run_id: Option<FlowRunId>) -> Result<LogFilter, Response> {
        let flow_run_id = match run_id {
            Some(id) => Some(id),
            None => parse_opt_id(self.flow_run_id, "flow_run_id")?,
        };
        let mut level = normalized_text(self.level);
        if level.as_deref() == Some("warning") {
            level = Some("warn".into());
        }
        Ok(LogFilter {
            flow_run_id,
            task_run_id: parse_opt_id(self.task_run_id, "task_run_id")?,
            level,
            search: normalized_text(self.q),
            since: self.since.map(truncate_micros),
            until: self.until.map(truncate_micros),
        })
    }
}

pub(crate) async fn query_logs(
    State(state): State<HttpState>,
    Query(q): Query<LogsQuery>,
) -> Response {
    query_filtered_logs(state, q, None).await
}

pub(crate) async fn query_filtered_logs(
    state: HttpState,
    q: LogsQuery,
    run_id: Option<FlowRunId>,
) -> Response {
    let pagination = Pagination::new(q.limit.unwrap_or(200), q.offset.unwrap_or(0));
    let filter = match q.into_filter(run_id) {
        Ok(filter) => filter,
        Err(response) => return response,
    };
    match state
        .coordinator
        .storage()
        .logs()
        .query_logs(&filter, pagination)
        .await
    {
        Ok(logs) => (StatusCode::OK, Json(json!({ "logs": logs }))).into_response(),
        Err(err) => error_response(err),
    }
}

pub(crate) async fn ingest_logs(
    State(state): State<HttpState>,
    Json(body): Json<IngestLogsBody>,
) -> Response {
    const MAX_INGEST_LOG_BATCH: usize = 1_000;
    let items = match body {
        IngestLogsBody::Batch { logs } => logs,
        IngestLogsBody::Single(item) => vec![item],
    };
    if items.len() > MAX_INGEST_LOG_BATCH {
        return error_response(RustflowError::InvalidInput(format!(
            "log batch exceeds maximum size ({MAX_INGEST_LOG_BATCH})"
        )));
    }
    let mut entries = Vec::with_capacity(items.len());
    for item in items {
        let flow_run_id = match parse_opt_id::<FlowRunId>(item.flow_run_id, "flow_run_id") {
            Ok(v) => v,
            Err(resp) => return resp,
        };
        let task_run_id = match parse_opt_id::<TaskRunId>(item.task_run_id, "task_run_id") {
            Ok(v) => v,
            Err(resp) => return resp,
        };
        let mut entry = LogEntry {
            id: Uuid::now_v7(),
            flow_run_id,
            task_run_id,
            level: item.level,
            message: item.message,
            logger_name: item.logger_name,
            timestamp: item.timestamp.map_or_else(now_utc, truncate_micros),
        };
        crate::log_hub::normalize_log_entry(state.coordinator.storage().backend_name(), &mut entry);
        entries.push(entry);
    }
    match state
        .coordinator
        .storage()
        .logs()
        .insert_logs_batch(&entries)
        .await
    {
        Ok(accepted) => {
            for entry in entries {
                state.log_hub.publish(entry);
            }
            (StatusCode::CREATED, Json(json!({ "accepted": accepted }))).into_response()
        }
        Err(err) => error_response(err),
    }
}

fn matches_live_log(filter: &LogFilter, entry: &LogEntry) -> bool {
    if filter
        .flow_run_id
        .is_some_and(|id| entry.flow_run_id != Some(id))
        || filter
            .task_run_id
            .is_some_and(|id| entry.task_run_id != Some(id))
        || filter.since.is_some_and(|since| entry.timestamp < since)
        || filter.until.is_some_and(|until| entry.timestamp > until)
    {
        return false;
    }
    if let Some(level) = filter.level.as_deref()
        && !entry.level.eq_ignore_ascii_case(level)
        && !(level == "warn" && entry.level.eq_ignore_ascii_case("warning"))
    {
        return false;
    }
    filter.search.as_ref().is_none_or(|needle| {
        entry.message.to_ascii_lowercase().contains(needle)
            || entry.logger_name.to_ascii_lowercase().contains(needle)
    })
}

pub(crate) async fn stream_logs_sse(
    State(state): State<HttpState>,
    Query(q): Query<LogsQuery>,
) -> Response {
    let report_gaps = q.report_gaps;
    let filter = match q.into_filter(None) {
        Ok(filter) => filter,
        Err(response) => return response,
    };
    log_stream_response(&state.log_hub, state.shutdown, filter, report_gaps)
}

fn log_stream_response(
    hub: &crate::LogHub,
    shutdown: CancellationToken,
    filter: LogFilter,
    report_gaps: bool,
) -> Response {
    // Poll the shared broadcast ring only as fast as HTTP can send. Slow
    // connections must not each retain a second queue of serialized frames.
    let events = BroadcastStream::new(hub.subscribe())
        .filter_map(move |item| {
            let event = match item {
                Ok(entry) if matches_live_log(&filter, &entry) => {
                    SseEvent::default().json_data(&entry).ok()
                }
                // Lag counts span the entire hub, not just this filter. Only
                // tell opted-in consumers to reconcile against history.
                Err(BroadcastStreamRecvError::Lagged(_)) if report_gaps => {
                    Some(SseEvent::default().event("gap").data("{}"))
                }
                _ => None,
            };
            std::future::ready(event.map(Ok::<_, Infallible>))
        })
        .take_until(shutdown.cancelled_owned());

    Sse::new(events)
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
        .into_response()
}

pub(crate) async fn list_artifacts(
    State(state): State<HttpState>,
    Query(q): Query<ListArtifactsQuery>,
) -> Response {
    let flow_run_id = match parse_opt_id::<FlowRunId>(q.flow_run_id, "flow_run_id") {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let task_run_id = match parse_opt_id::<TaskRunId>(q.task_run_id, "task_run_id") {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let kind = match q.kind {
        Some(raw) if !raw.trim().is_empty() => match ArtifactKind::from_str(&raw) {
            Ok(k) => Some(k),
            Err(err) => return error_response(err),
        },
        _ => None,
    };
    let filter = ArtifactFilter {
        flow_run_id,
        task_run_id,
        key: q.key.filter(|s| !s.trim().is_empty()),
        kind,
    };
    let pagination = Pagination::new(q.limit.unwrap_or(100), q.offset.unwrap_or(0));
    match state
        .coordinator
        .storage()
        .artifacts()
        .list_artifacts(&filter, pagination)
        .await
    {
        Ok(artifacts) => (StatusCode::OK, Json(json!({ "artifacts": artifacts }))).into_response(),
        Err(err) => error_response(err),
    }
}

pub(crate) async fn create_artifact(
    State(state): State<HttpState>,
    Json(req): Json<CreateArtifactRequest>,
) -> Response {
    let flow_run_id = match parse_opt_id::<FlowRunId>(req.flow_run_id, "flow_run_id") {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let task_run_id = match parse_opt_id::<TaskRunId>(req.task_run_id, "task_run_id") {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    match state
        .coordinator
        .storage()
        .artifacts()
        .create_artifact(CreateArtifact {
            key: req.key,
            kind: req.kind,
            flow_run_id,
            task_run_id,
            description: req.description,
            data: req.data,
        })
        .await
    {
        Ok(artifact) => {
            (StatusCode::CREATED, Json(json!({ "artifact": artifact }))).into_response()
        }
        Err(err) => error_response(err),
    }
}

pub(crate) async fn get_artifact(
    State(state): State<HttpState>,
    Path(id): Path<String>,
) -> Response {
    let artifact_id = match ArtifactId::from_str(&id) {
        Ok(id) => id,
        Err(err) => {
            return error_response(RustflowError::InvalidInput(format!(
                "invalid artifact_id: {err}"
            )));
        }
    };
    match state
        .coordinator
        .storage()
        .artifacts()
        .get_artifact(artifact_id)
        .await
    {
        Ok(artifact) => (StatusCode::OK, Json(json!({ "artifact": artifact }))).into_response(),
        Err(err) => error_response(err),
    }
}

pub(crate) async fn delete_artifact(
    State(state): State<HttpState>,
    Path(id): Path<String>,
) -> Response {
    let artifact_id = match ArtifactId::from_str(&id) {
        Ok(id) => id,
        Err(err) => {
            return error_response(RustflowError::InvalidInput(format!(
                "invalid artifact_id: {err}"
            )));
        }
    };
    match state
        .coordinator
        .storage()
        .artifacts()
        .delete_artifact(artifact_id)
        .await
    {
        Ok(deleted) => (StatusCode::OK, Json(json!({ "deleted": deleted }))).into_response(),
        Err(err) => error_response(err),
    }
}

async fn resolve_all_block_types(state: &HttpState) -> Result<Vec<BlockType>, RustflowError> {
    let mut types = builtin_block_types();
    let custom = state
        .coordinator
        .storage()
        .blocks()
        .list_custom_block_types()
        .await?;
    for c in custom {
        if let Some(existing) = types.iter_mut().find(|b| b.slug == c.slug) {
            *existing = c;
        } else {
            types.push(c);
        }
    }
    Ok(types)
}

pub(crate) async fn list_block_types(State(state): State<HttpState>) -> Response {
    match resolve_all_block_types(&state).await {
        Ok(block_types) => {
            (StatusCode::OK, Json(json!({ "block_types": block_types }))).into_response()
        }
        Err(err) => error_response(err),
    }
}

pub(crate) async fn upsert_block_type(
    State(state): State<HttpState>,
    Json(req): Json<UpsertBlockTypeRequest>,
) -> Response {
    let trimmed_slug = req.slug.trim();
    if trimmed_slug.is_empty() || req.display_name.trim().is_empty() {
        return error_response(RustflowError::InvalidInput(
            "block type slug and display_name must not be empty".to_string(),
        ));
    }
    if builtin_block_types()
        .iter()
        .any(|bt| bt.slug == trimmed_slug)
    {
        return error_response(RustflowError::InvalidInput(format!(
            "cannot overwrite built-in block type `{trimmed_slug}`"
        )));
    }
    if !req.schema.is_object() {
        return error_response(RustflowError::InvalidInput(
            "block type schema must be a JSON object".to_string(),
        ));
    }
    match state
        .coordinator
        .storage()
        .blocks()
        .upsert_block_type(UpsertBlockType {
            slug: trimmed_slug.to_string(),
            display_name: req.display_name,
            description: req.description,
            schema: req.schema,
            secret_fields: req.secret_fields,
        })
        .await
    {
        Ok(block_type) => {
            (StatusCode::OK, Json(json!({ "block_type": block_type }))).into_response()
        }
        Err(err) => error_response(err),
    }
}

fn encrypt_secret_fields(
    data: &Value,
    secret_fields: &[String],
    cipher: &crate::secrets::SecretCipher,
) -> Result<Value, RustflowError> {
    let Some(obj) = data.as_object() else {
        return Ok(data.clone());
    };
    let mut out = obj.clone();
    for field in secret_fields {
        if let Some(val) = out.get(field)
            && !val.is_null()
        {
            out.insert(field.clone(), cipher.encrypt_json(val)?);
        }
    }
    Ok(Value::Object(out))
}

fn decrypt_secret_fields(
    data: &Value,
    secret_fields: &[String],
    cipher: &crate::secrets::SecretCipher,
) -> Result<Value, RustflowError> {
    let Some(obj) = data.as_object() else {
        return Ok(data.clone());
    };
    let mut out = obj.clone();
    for field in secret_fields {
        if let Some(val) = out.get(field)
            && !val.is_null()
        {
            out.insert(field.clone(), cipher.decrypt_json(val)?);
        }
    }
    Ok(Value::Object(out))
}

pub(crate) async fn list_blocks(
    State(state): State<HttpState>,
    Query(q): Query<ListBlocksQuery>,
) -> Response {
    let types = match resolve_all_block_types(&state).await {
        Ok(t) => t,
        Err(err) => return error_response(err),
    };
    let pagination = Pagination::new(q.limit.unwrap_or(100), q.offset.unwrap_or(0));
    match state
        .coordinator
        .storage()
        .blocks()
        .list_block_documents(q.block_type_slug.as_deref(), pagination)
        .await
    {
        Ok(docs) => {
            let masked: Vec<BlockDocument> = docs
                .into_iter()
                .map(|mut d| {
                    if let Some(bt) = types.iter().find(|t| t.slug == d.block_type_slug) {
                        d.data = mask_block_data(&d.data, &bt.secret_fields);
                    }
                    d
                })
                .collect();
            (StatusCode::OK, Json(json!({ "blocks": masked }))).into_response()
        }
        Err(err) => error_response(err),
    }
}

pub(crate) async fn upsert_block(
    State(state): State<HttpState>,
    Json(req): Json<UpsertBlockDocumentRequest>,
) -> Response {
    let types = match resolve_all_block_types(&state).await {
        Ok(t) => t,
        Err(err) => return error_response(err),
    };
    let Some(bt) = types.iter().find(|t| t.slug == req.block_type_slug) else {
        return error_response(RustflowError::NotFound {
            entity: "block_type",
            id: req.block_type_slug,
        });
    };
    if let Err(err) = validate_parameters(&bt.schema, &req.data) {
        return error_response(err);
    }
    let existing_doc = if bt.secret_fields.is_empty() {
        None
    } else {
        match state
            .coordinator
            .storage()
            .blocks()
            .get_block_document(&req.block_type_slug, &req.name)
            .await
        {
            Ok(doc) => doc,
            Err(err) => return error_response(err),
        }
    };
    let mut encrypted = match encrypt_secret_fields(&req.data, &bt.secret_fields, &state.cipher) {
        Ok(v) => v,
        Err(err) => return error_response(err),
    };
    if let Some(ref mut enc_obj) = encrypted.as_object_mut()
        && let Some(in_obj) = req.data.as_object()
    {
        for field in &bt.secret_fields {
            if in_obj.get(field) == Some(&json!("********")) {
                if let Some(prev_val) = existing_doc
                    .as_ref()
                    .and_then(|d| d.data.as_object())
                    .and_then(|m| m.get(field))
                {
                    enc_obj.insert(field.clone(), prev_val.clone());
                } else {
                    return error_response(RustflowError::InvalidInput(format!(
                        "cannot store masked sentinel `********` for secret field `{field}` without an existing block"
                    )));
                }
            }
        }
    }
    match state
        .coordinator
        .storage()
        .blocks()
        .upsert_block_document(UpsertBlockDocument {
            block_type_slug: req.block_type_slug,
            name: req.name,
            data: encrypted,
            description: req.description,
        })
        .await
    {
        Ok(mut doc) => {
            doc.data = mask_block_data(&doc.data, &bt.secret_fields);
            (StatusCode::OK, Json(json!({ "block": doc }))).into_response()
        }
        Err(err) => error_response(err),
    }
}

pub(crate) async fn get_block(
    State(state): State<HttpState>,
    Path((type_slug, name)): Path<(String, String)>,
) -> Response {
    let types = match resolve_all_block_types(&state).await {
        Ok(t) => t,
        Err(err) => return error_response(err),
    };
    let doc = match state
        .coordinator
        .storage()
        .blocks()
        .get_block_document(&type_slug, &name)
        .await
    {
        Ok(Some(d)) => d,
        Ok(None) => {
            return error_response(RustflowError::NotFound {
                entity: "block",
                id: format!("{type_slug}/{name}"),
            });
        }
        Err(err) => return error_response(err),
    };
    let mut out = doc;
    if let Some(bt) = types.iter().find(|t| t.slug == out.block_type_slug) {
        match decrypt_secret_fields(&out.data, &bt.secret_fields, &state.cipher) {
            Ok(v) => out.data = v,
            Err(err) => return error_response(err),
        }
    }
    (StatusCode::OK, Json(json!({ "block": out }))).into_response()
}

pub(crate) async fn delete_block(
    State(state): State<HttpState>,
    Path((type_slug, name)): Path<(String, String)>,
) -> Response {
    match state
        .coordinator
        .storage()
        .blocks()
        .delete_block_document(&type_slug, &name)
        .await
    {
        Ok(deleted) => (StatusCode::OK, Json(json!({ "deleted": deleted }))).into_response(),
        Err(err) => error_response(err),
    }
}

pub(crate) async fn delete_automation(
    State(state): State<HttpState>,
    Path(id): Path<String>,
) -> Response {
    let auto_id = match rustflow_core::AutomationId::from_str(&id) {
        Ok(id) => id,
        Err(err) => {
            return error_response(RustflowError::InvalidInput(format!(
                "invalid automation_id: {err}"
            )));
        }
    };
    match state
        .coordinator
        .storage()
        .automations()
        .delete_automation(auto_id)
        .await
    {
        Ok(deleted) => (StatusCode::OK, Json(json!({ "deleted": deleted }))).into_response(),
        Err(err) => error_response(err),
    }
}

pub(crate) async fn whoami(Extension(principal): Extension<AuthPrincipal>) -> Response {
    (StatusCode::OK, Json(json!({ "principal": principal }))).into_response()
}

pub(crate) async fn list_api_keys(
    State(state): State<HttpState>,
    principal: Option<Extension<AuthPrincipal>>,
) -> Response {
    match state
        .coordinator
        .storage()
        .governance()
        .list_api_keys()
        .await
    {
        Ok(keys) => {
            let scoped = match principal {
                Some(Extension(ref p)) if p.workspace != "*" => keys
                    .into_iter()
                    .filter(|k| k.workspace == p.workspace)
                    .collect(),
                _ => keys,
            };
            (StatusCode::OK, Json(json!({ "api_keys": scoped }))).into_response()
        }
        Err(err) => error_response(err),
    }
}

pub(crate) async fn create_api_key(
    State(state): State<HttpState>,
    principal: Option<Extension<AuthPrincipal>>,
    Json(req): Json<CreateApiKeyRequest>,
) -> Response {
    if req.name.trim().is_empty() {
        return error_response(RustflowError::InvalidInput(
            "api key name must not be empty".to_string(),
        ));
    }
    let req_ws = req.workspace.trim().to_string();
    if req_ws.is_empty() {
        return error_response(RustflowError::InvalidInput(
            "api key workspace must not be empty".to_string(),
        ));
    }
    if let Some(exp) = req.expires_at
        && exp <= rustflow_core::now_utc()
    {
        return error_response(RustflowError::InvalidInput(
            "api key expires_at must be in the future".to_string(),
        ));
    }
    if let Some(Extension(ref p)) = principal {
        if p.is_anonymous && req.role != Role::Admin {
            return error_response(RustflowError::InvalidInput(
                "the first API key in open mode must have role `admin` to avoid admin lockout"
                    .to_string(),
            ));
        }
        if p.is_anonymous && state.auth.strict_workspace_isolation() && req_ws != "*" {
            return error_response(RustflowError::InvalidInput(
                "the first API key in open mode with strict_workspace_isolation=true must have workspace `*` to avoid admin lockout"
                    .to_string(),
            ));
        }
        if !p.role.allows(req.role) {
            return (
                StatusCode::FORBIDDEN,
                Json(json!({ "error": format!("forbidden: cannot mint key with role `{}`", req.role) })),
            )
                .into_response();
        }
        if p.workspace != "*" && req_ws != p.workspace {
            return (
                StatusCode::FORBIDDEN,
                Json(json!({ "error": format!("forbidden: principal restricted to workspace `{}`", p.workspace) })),
            )
                .into_response();
        }
    }
    let (raw_key, key_prefix) = match generate_api_key() {
        Ok(pair) => pair,
        Err(err) => return error_response(err),
    };
    let key_hash = hash_api_key(&raw_key);
    match state
        .coordinator
        .storage()
        .governance()
        .create_api_key(CreateApiKeyRecord {
            name: req.name,
            key_prefix,
            key_hash,
            role: req.role,
            workspace: req_ws,
            expires_at: req.expires_at,
        })
        .await
    {
        Ok(record) => (
            StatusCode::CREATED,
            Json(json!({ "record": record, "api_key": raw_key })),
        )
            .into_response(),
        Err(err) => error_response(err),
    }
}

pub(crate) async fn revoke_api_key(
    State(state): State<HttpState>,
    principal: Option<Extension<AuthPrincipal>>,
    Path(id): Path<String>,
) -> Response {
    let key_id = match ApiKeyId::from_str(&id) {
        Ok(id) => id,
        Err(err) => {
            return error_response(RustflowError::InvalidInput(format!(
                "invalid api_key_id: {err}"
            )));
        }
    };
    if let Some(Extension(ref p)) = principal
        && p.workspace != "*"
    {
        match state
            .coordinator
            .storage()
            .governance()
            .list_api_keys()
            .await
        {
            Ok(keys) => {
                if let Some(target) = keys.iter().find(|k| k.id == key_id)
                    && target.workspace != p.workspace
                {
                    return (
                        StatusCode::FORBIDDEN,
                        Json(json!({ "error": format!("forbidden: principal restricted to workspace `{}`", p.workspace) })),
                    )
                        .into_response();
                }
            }
            Err(err) => return error_response(err),
        }
    }
    match state
        .coordinator
        .storage()
        .governance()
        .revoke_api_key_guarded(key_id, state.auth.has_static_admin())
        .await
    {
        Ok(revoked) => (StatusCode::OK, Json(json!({ "revoked": revoked }))).into_response(),
        Err(err) => error_response(err),
    }
}

pub(crate) async fn list_workspaces(
    State(state): State<HttpState>,
    principal: Option<Extension<AuthPrincipal>>,
) -> Response {
    match state
        .coordinator
        .storage()
        .governance()
        .list_workspaces()
        .await
    {
        Ok(workspaces) => {
            let scoped = match principal {
                Some(Extension(ref p)) if p.workspace != "*" => workspaces
                    .into_iter()
                    .filter(|w| w.name == p.workspace)
                    .collect(),
                _ => workspaces,
            };
            (StatusCode::OK, Json(json!({ "workspaces": scoped }))).into_response()
        }
        Err(err) => error_response(err),
    }
}

pub(crate) async fn upsert_workspace(
    State(state): State<HttpState>,
    principal: Option<Extension<AuthPrincipal>>,
    Json(req): Json<UpsertWorkspaceRequest>,
) -> Response {
    if let Some(Extension(ref p)) = principal
        && p.workspace != "*"
        && req.name.trim() != p.workspace
    {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "error": format!("forbidden: principal restricted to workspace `{}`", p.workspace) })),
        )
            .into_response();
    }
    match state
        .coordinator
        .storage()
        .governance()
        .upsert_workspace(UpsertWorkspace {
            name: req.name,
            description: req.description,
        })
        .await
    {
        Ok(workspace) => (StatusCode::OK, Json(json!({ "workspace": workspace }))).into_response(),
        Err(err) => error_response(err),
    }
}

pub(crate) async fn delete_workspace(
    State(state): State<HttpState>,
    principal: Option<Extension<AuthPrincipal>>,
    Path(name): Path<String>,
) -> Response {
    if let Some(Extension(ref p)) = principal
        && p.workspace != "*"
        && name.trim() != p.workspace
    {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "error": format!("forbidden: principal restricted to workspace `{}`", p.workspace) })),
        )
            .into_response();
    }
    match state
        .coordinator
        .storage()
        .governance()
        .delete_workspace(&name)
        .await
    {
        Ok(deleted) => (StatusCode::OK, Json(json!({ "deleted": deleted }))).into_response(),
        Err(err) => error_response(err),
    }
}

pub(crate) async fn list_audit_logs(
    State(state): State<HttpState>,
    principal: Option<Extension<AuthPrincipal>>,
    Query(q): Query<AuditLogsQuery>,
) -> Response {
    let workspace = match principal {
        Some(Extension(ref p)) if p.workspace != "*" => Some(p.workspace.clone()),
        _ => q.workspace.filter(|s| !s.trim().is_empty()),
    };
    let filter = AuditLogFilter {
        actor: q.actor.filter(|s| !s.trim().is_empty()),
        workspace,
        method: q.method.filter(|s| !s.trim().is_empty()),
        since: q.since,
        until: q.until,
    };
    let pagination = Pagination::new(q.limit.unwrap_or(100), q.offset.unwrap_or(0));
    match state
        .coordinator
        .storage()
        .governance()
        .list_audit_logs(&filter, pagination)
        .await
    {
        Ok(audit_logs) => {
            (StatusCode::OK, Json(json!({ "audit_logs": audit_logs }))).into_response()
        }
        Err(err) => error_response(err),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::BodyExt;

    #[tokio::test]
    async fn slow_log_readers_can_detect_overflow_and_shutdown_discards_the_backlog() {
        let hub = crate::LogHub::new(64);
        let shutdown = CancellationToken::new();
        let mut legacy =
            log_stream_response(&hub, shutdown.clone(), LogFilter::default(), false).into_body();
        let mut aware =
            log_stream_response(&hub, shutdown.clone(), LogFilter::default(), true).into_body();
        // Neither HTTP consumer reads until the shared ring overflows.
        for i in 0..65 {
            hub.publish(LogEntry {
                id: Uuid::now_v7(),
                flow_run_id: None,
                task_run_id: None,
                level: "INFO".into(),
                message: format!("log-{i}"),
                logger_name: "test".into(),
                timestamp: now_utc(),
            });
        }
        let gap = aware.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(gap, "event: gap\ndata: {}\n\n");
        for body in [&mut legacy, &mut aware] {
            let data = body.frame().await.unwrap().unwrap().into_data().unwrap();
            let payload = std::str::from_utf8(&data)
                .unwrap()
                .strip_prefix("data:")
                .unwrap();
            let entry: LogEntry = serde_json::from_str(payload).unwrap();
            assert_eq!(entry.message, "log-1");
        }
        shutdown.cancel();
        assert!(legacy.frame().await.is_none());
        assert!(aware.frame().await.is_none());
    }
}
