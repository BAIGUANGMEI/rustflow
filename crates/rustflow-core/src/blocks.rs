//! Built-in typed Block definitions and secret-field masking helpers.

use chrono::{TimeZone, Utc};
use serde_json::{Value, json};

use crate::model::BlockType;

fn builtin_ts() -> chrono::DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0)
        .single()
        .expect("valid builtin timestamp")
}

/// Returns the catalog of built-in typed Block definitions.
#[must_use]
pub fn builtin_block_types() -> Vec<BlockType> {
    let ts = builtin_ts();
    vec![
        BlockType {
            slug: "secret-credential".to_string(),
            display_name: "Secret Credential".to_string(),
            description: Some("Single encrypted credential or API token.".to_string()),
            schema: json!({
                "type": "object",
                "properties": {
                    "value": { "type": "string", "minLength": 1 },
                    "notes": { "type": ["string", "null"] }
                },
                "required": ["value"]
            }),
            secret_fields: vec!["value".to_string()],
            builtin: true,
            created_at: ts,
            updated_at: ts,
        },
        BlockType {
            slug: "postgres-connector".to_string(),
            display_name: "PostgreSQL Connector".to_string(),
            description: Some("Database connection block with encrypted password.".to_string()),
            schema: json!({
                "type": "object",
                "properties": {
                    "host": { "type": "string", "minLength": 1 },
                    "port": { "type": "integer", "minimum": 1, "maximum": 65535, "default": 5432 },
                    "database": { "type": "string", "minLength": 1 },
                    "username": { "type": "string", "minLength": 1 },
                    "password": { "type": "string", "minLength": 1 },
                    "ssl_mode": {
                        "type": "string",
                        "enum": ["disable", "prefer", "require", "verify-full"],
                        "default": "prefer"
                    }
                },
                "required": ["host", "port", "database", "username", "password"]
            }),
            secret_fields: vec!["password".to_string()],
            builtin: true,
            created_at: ts,
            updated_at: ts,
        },
        BlockType {
            slug: "aws-credentials".to_string(),
            display_name: "AWS Credentials".to_string(),
            description: Some("IAM keys and region for AWS/S3 workloads.".to_string()),
            schema: json!({
                "type": "object",
                "properties": {
                    "access_key_id": { "type": "string", "minLength": 1 },
                    "secret_access_key": { "type": "string", "minLength": 1 },
                    "session_token": { "type": ["string", "null"] },
                    "region": { "type": "string", "default": "us-east-1" }
                },
                "required": ["access_key_id", "secret_access_key", "region"]
            }),
            secret_fields: vec!["secret_access_key".to_string(), "session_token".to_string()],
            builtin: true,
            created_at: ts,
            updated_at: ts,
        },
        BlockType {
            slug: "slack-webhook".to_string(),
            display_name: "Slack Webhook".to_string(),
            description: Some("Encrypted Slack incoming webhook URL for alerts.".to_string()),
            schema: json!({
                "type": "object",
                "properties": {
                    "url": { "type": "string", "minLength": 1 },
                    "channel": { "type": ["string", "null"] },
                    "username": { "type": ["string", "null"] }
                },
                "required": ["url"]
            }),
            secret_fields: vec!["url".to_string()],
            builtin: true,
            created_at: ts,
            updated_at: ts,
        },
        BlockType {
            slug: "s3-bucket".to_string(),
            display_name: "S3 Bucket".to_string(),
            description: Some("Object storage target configuration (AWS S3 or MinIO).".to_string()),
            schema: json!({
                "type": "object",
                "properties": {
                    "bucket": { "type": "string", "minLength": 1 },
                    "prefix": { "type": "string", "default": "" },
                    "region": { "type": "string", "default": "us-east-1" },
                    "endpoint_url": { "type": ["string", "null"] }
                },
                "required": ["bucket", "region"]
            }),
            secret_fields: Vec::new(),
            builtin: true,
            created_at: ts,
            updated_at: ts,
        },
        BlockType {
            slug: "http-webhook".to_string(),
            display_name: "HTTP Webhook".to_string(),
            description: Some(
                "Outbound HTTP endpoint with optional encrypted bearer token.".to_string(),
            ),
            schema: json!({
                "type": "object",
                "properties": {
                    "url": { "type": "string", "minLength": 1 },
                    "bearer_token": { "type": ["string", "null"] },
                    "headers": { "type": "object", "additionalProperties": { "type": "string" } }
                },
                "required": ["url"]
            }),
            secret_fields: vec!["bearer_token".to_string()],
            builtin: true,
            created_at: ts,
            updated_at: ts,
        },
    ]
}

/// Replaces non-null secret field values inside a JSON object with `"********"`.
#[must_use]
pub fn mask_block_data(data: &Value, secret_fields: &[String]) -> Value {
    let Some(obj) = data.as_object() else {
        return data.clone();
    };
    let mut masked = obj.clone();
    for field in secret_fields {
        if let Some(val) = masked.get_mut(field)
            && !val.is_null()
        {
            *val = Value::String("********".to_string());
        }
    }
    Value::Object(masked)
}
