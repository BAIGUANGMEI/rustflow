//! Encoding and decoding helpers for SQLite's canonical storage representation.
//!
//! - UUIDs are stored as canonical 36-char lowercase hyphenated `TEXT`.
//! - Timestamps are stored as `INTEGER` UTC epoch microseconds.
//! - JSON payloads are stored as `TEXT`.

use std::str::FromStr;

use chrono::{DateTime, Utc};
use rustflow_core::{Result, RustflowError, truncate_micros};
use uuid::Uuid;

pub(crate) fn map_sqlx_err(err: sqlx::Error) -> RustflowError {
    RustflowError::Database(err.to_string())
}

pub(crate) fn encode_uuid(id: Uuid) -> String {
    id.to_string()
}

pub(crate) fn decode_uuid(raw: &str, column: &str) -> Result<Uuid> {
    Uuid::from_str(raw)
        .map_err(|err| RustflowError::Database(format!("invalid uuid in column `{column}`: {err}")))
}

pub(crate) fn encode_ts(dt: DateTime<Utc>) -> i64 {
    truncate_micros(dt).timestamp_micros()
}

pub(crate) fn decode_ts(micros: i64, column: &str) -> Result<DateTime<Utc>> {
    DateTime::from_timestamp_micros(micros).ok_or_else(|| {
        RustflowError::Database(format!(
            "invalid epoch microseconds in column `{column}`: {micros}"
        ))
    })
}

pub(crate) fn encode_json(value: &serde_json::Value) -> Result<String> {
    serde_json::to_string(value).map_err(|err| RustflowError::Serialization(err.to_string()))
}

pub(crate) fn decode_json(raw: &str, column: &str) -> Result<serde_json::Value> {
    serde_json::from_str(raw).map_err(|err| {
        RustflowError::Serialization(format!("invalid json in column `{column}`: {err}"))
    })
}
