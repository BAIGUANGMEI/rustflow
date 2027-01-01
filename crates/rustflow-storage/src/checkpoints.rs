//! Checkpoints use one conditional SQL statement per write on either backend.
//! Revisions never reset. A caller that lost a response must read before retrying.

use async_trait::async_trait;
use rustflow_core::{Result, RustflowError};
use serde::Serialize;
use serde_json::Value;

use crate::{PostgresStorage, SqliteStorage};

const MAX_BYTES: usize = 1024 * 1024;

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct Checkpoint {
    pub revision: i64,
    pub updated_at_ms: i64,
    pub value: Value,
}

/// Metadata-only inspection. Never includes application values.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct CheckpointInfo {
    pub step: String,
    pub revision: i64,
    pub updated_at_ms: i64,
}

#[async_trait]
pub trait CheckpointRepo: Send + Sync {
    /// Ordered page of metadata after an exclusive step cursor.
    async fn list_checkpoints(
        &self,
        execution: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<CheckpointInfo>>;

    async fn checkpoint(&self, execution: &str, step: &str) -> Result<Option<Checkpoint>>;

    /// Zero means create only. Otherwise the persisted revision must match.
    async fn save_checkpoint(
        &self,
        execution: &str,
        step: &str,
        expected: i64,
        value: &Value,
    ) -> Result<Checkpoint>;
}

pub(crate) fn validate_key(key: &str) -> Result<()> {
    if key.len() <= 160
        && key
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphanumeric)
        && key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._:-".contains(&b))
    {
        Ok(())
    } else {
        Err(RustflowError::InvalidInput(
            "invalid checkpoint identifier".into(),
        ))
    }
}

fn db_error(err: sqlx::Error) -> RustflowError {
    RustflowError::Database(err.to_string())
}

const FETCH: &str = "SELECT revision, updated_at_ms, value_json FROM execution_checkpoints
                     WHERE execution_id=$1 AND step_key=$2";
const CREATE: &str = "INSERT INTO execution_checkpoints
    (value_json, updated_at_ms, execution_id, step_key, revision) VALUES ($1,$2,$3,$4,1)
    ON CONFLICT (execution_id,step_key) DO NOTHING RETURNING revision";
const UPDATE: &str = "UPDATE execution_checkpoints
    SET value_json=$1, updated_at_ms=$2, revision=revision+1
    WHERE execution_id=$3 AND step_key=$4 AND revision=$5 RETURNING revision";

const LIST: &str = "SELECT step_key,revision,updated_at_ms FROM execution_checkpoints
    WHERE execution_id=$1 AND step_key>$2 ORDER BY step_key LIMIT $3";

macro_rules! checkpoint_repo {
    ($backend:ty, $read:ident, $write:ident) => {
        #[async_trait]
        impl CheckpointRepo for $backend {
            async fn list_checkpoints(
                &self,
                execution: &str,
                after: Option<&str>,
                limit: u32,
            ) -> Result<Vec<CheckpointInfo>> {
                validate_key(execution)?;
                if let Some(cursor) = after {
                    validate_key(cursor)?;
                }
                if !(1..=200).contains(&limit) {
                    return Err(RustflowError::InvalidInput(
                        "checkpoint limit must be 1..=200".into(),
                    ));
                }
                let rows: Vec<(String, i64, i64)> = sqlx::query_as(LIST)
                    .bind(execution)
                    .bind(after.unwrap_or(""))
                    .bind(i64::from(limit))
                    .fetch_all(self.$read())
                    .await
                    .map_err(db_error)?;
                Ok(rows
                    .into_iter()
                    .map(|(step, revision, updated_at_ms)| CheckpointInfo {
                        step,
                        revision,
                        updated_at_ms,
                    })
                    .collect())
            }

            async fn checkpoint(&self, execution: &str, step: &str) -> Result<Option<Checkpoint>> {
                validate_key(execution)?;
                validate_key(step)?;
                let row: Option<(i64, i64, String)> = sqlx::query_as(FETCH)
                    .bind(execution)
                    .bind(step)
                    .fetch_optional(self.$read())
                    .await
                    .map_err(db_error)?;
                row.map(|(revision, updated_at_ms, text)| {
                    let value = serde_json::from_str(&text)
                        .map_err(|e| RustflowError::Serialization(e.to_string()))?;
                    Ok(Checkpoint {
                        revision,
                        updated_at_ms,
                        value,
                    })
                })
                .transpose()
            }

            async fn save_checkpoint(
                &self,
                execution: &str,
                step: &str,
                expected: i64,
                value: &Value,
            ) -> Result<Checkpoint> {
                validate_key(execution)?;
                validate_key(step)?;
                if !(0..i64::MAX).contains(&expected) {
                    return Err(RustflowError::InvalidInput(
                        "invalid checkpoint revision".into(),
                    ));
                }
                let text = serde_json::to_string(value)
                    .map_err(|e| RustflowError::Serialization(e.to_string()))?;
                if text.len() > MAX_BYTES {
                    return Err(RustflowError::InvalidInput(
                        "checkpoint exceeds 1 MiB".into(),
                    ));
                }
                let updated_at_ms = chrono::Utc::now().timestamp_millis();
                let mut query = sqlx::query_scalar(if expected == 0 { CREATE } else { UPDATE })
                    .bind(text)
                    .bind(updated_at_ms)
                    .bind(execution)
                    .bind(step);
                if expected > 0 {
                    query = query.bind(expected);
                }
                let revision = query
                    .fetch_optional(self.$write())
                    .await
                    .map_err(db_error)?
                    .ok_or_else(|| RustflowError::Conflict("checkpoint revision changed".into()))?;
                Ok(Checkpoint {
                    revision,
                    updated_at_ms,
                    value: value.clone(),
                })
            }
        }
    };
}

checkpoint_repo!(PostgresStorage, pool, pool);
checkpoint_repo!(SqliteStorage, read_pool, write_pool);
