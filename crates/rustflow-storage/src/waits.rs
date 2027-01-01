//! Database time anchors each wait. Re-entry never resets a deadline.
use async_trait::async_trait;
use rustflow_core::{Result, RustflowError};
use serde::{Deserialize, Serialize};

use crate::{PostgresStorage, SqliteStorage, checkpoints::validate_key};

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WaitKind {
    Timer,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WaitStatus {
    Waiting,
    Elapsed,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct WaitSpec {
    pub version: String,
    pub kind: WaitKind,
    pub timeout_ms: Option<i64>,
}

impl WaitSpec {
    fn validate(&self) -> Result<&'static str> {
        validate_key(&self.version)?;
        if self
            .timeout_ms
            .is_some_and(|v| !(0..=315_360_000_000).contains(&v))
        {
            return Err(RustflowError::InvalidInput("invalid wait duration".into()));
        }
        match self.kind {
            WaitKind::Timer if self.timeout_ms.is_some() => Ok("timer"),
            WaitKind::Timer => Err(RustflowError::InvalidInput("timer needs timeout_ms".into())),
        }
    }
}

#[derive(Debug, Serialize)]
pub struct WaitRecord {
    pub spec: WaitSpec,
    pub created_ms: i64,
    pub deadline_ms: Option<i64>,
    pub remaining_ms: Option<i64>,
    pub status: WaitStatus,
}

#[async_trait]
pub trait WaitRepo: Send + Sync {
    async fn register_wait(
        &self,
        execution: &str,
        key: &str,
        spec: &WaitSpec,
    ) -> Result<WaitRecord>;
    async fn get_wait(&self, execution: &str, key: &str) -> Result<WaitRecord>;
}

fn db_error(err: sqlx::Error) -> RustflowError {
    RustflowError::Database(err.to_string())
}

fn codec_error(err: serde_json::Error) -> RustflowError {
    RustflowError::Serialization(err.to_string())
}

macro_rules! waits {
    ($backend:ty, $read:ident, $write:ident, $clock:literal) => {
        #[async_trait]
        impl WaitRepo for $backend {
            async fn register_wait(&self, execution: &str, key: &str, spec: &WaitSpec) -> Result<WaitRecord> {
                validate_key(execution)?;
                validate_key(key)?;
                let kind = spec.validate()?;
                let encoded = serde_json::to_string(spec).map_err(codec_error)?;
                sqlx::query(concat!(
                    "INSERT INTO execution_waits (execution_id,wait_key,kind,spec_json,created_ms,deadline_ms)
                     SELECT $1,$2,$3,$4,t,t+CAST($5 AS BIGINT) FROM (SELECT ", $clock,
                    " AS t) AS clock_value WHERE TRUE ON CONFLICT (execution_id,wait_key) DO NOTHING"
                ))
                    .bind(execution).bind(key).bind(kind).bind(encoded).bind(spec.timeout_ms)
                    .execute(self.$write()).await.map_err(db_error)?;
                let record = self.get_wait(execution, key).await?;
                if &record.spec != spec {
                    return Err(RustflowError::Conflict("wait definition changed".into()));
                }
                Ok(record)
            }

            async fn get_wait(&self, execution: &str, key: &str) -> Result<WaitRecord> {
                validate_key(execution)?;
                validate_key(key)?;
                let (encoded, created_ms, deadline_ms, now): (String, i64, Option<i64>, i64) =
                    sqlx::query_as(concat!("SELECT spec_json,created_ms,deadline_ms,", $clock,
                        " FROM execution_waits WHERE execution_id=$1 AND wait_key=$2"))
                    .bind(execution).bind(key)
                    .fetch_optional(self.$read()).await.map_err(db_error)?
                    .ok_or_else(|| RustflowError::NotFound { entity: "wait", id: key.to_owned() })?;
                let spec = serde_json::from_str(&encoded).map_err(codec_error)?;
                let remaining_ms = deadline_ms.map(|t| (t-now).max(0));
                let status = if remaining_ms == Some(0) { WaitStatus::Elapsed } else { WaitStatus::Waiting };
                Ok(WaitRecord { spec, created_ms, deadline_ms, remaining_ms, status })
            }
        }
    };
}

waits!(
    PostgresStorage,
    pool,
    pool,
    "CAST(FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000) AS BIGINT)"
);
waits!(
    SqliteStorage,
    read_pool,
    write_pool,
    "CAST(unixepoch('subsec') * 1000 AS INTEGER)"
);
