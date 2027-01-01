//! Database time anchors each wait. Re-entry never resets a deadline.
use async_trait::async_trait;
use rustflow_core::{FlowRunId, Result, RustflowError};
use serde::{Deserialize, Serialize};

use crate::{PostgresStorage, SqliteStorage, checkpoints::validate_key};

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WaitKind {
    Timer,
    Signal,
    Approval,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WaitStatus {
    Waiting,
    Elapsed,
    Signalled,
    TimedOut,
    Approved,
    Rejected,
    Cancelled,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct WaitSpec {
    pub version: String,
    pub kind: WaitKind,
    pub timeout_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt: Option<String>,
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
        if self.kind != WaitKind::Approval && self.prompt.is_some() {
            return Err(RustflowError::InvalidInput(
                "prompt is only valid for approvals".into(),
            ));
        }
        match self.kind {
            WaitKind::Approval
                if self
                    .prompt
                    .as_ref()
                    .is_some_and(|v| !v.trim().is_empty() && v.len() <= 4096) =>
            {
                Ok("approval")
            }
            WaitKind::Approval => Err(RustflowError::InvalidInput(
                "approval requires a prompt of 1..=4096 bytes".into(),
            )),
            WaitKind::Signal => Ok("signal"),
            WaitKind::Timer if self.timeout_ms.is_some() => Ok("timer"),
            WaitKind::Timer => Err(RustflowError::InvalidInput("timer needs timeout_ms".into())),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct WaitOutcome {
    pub status: WaitStatus,
    pub request_id: String,
    pub actor: String,
    pub value: serde_json::Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recorded_ms: Option<i64>,
}

impl WaitOutcome {
    fn same_request(&self, other: &Self) -> bool {
        self.actor == other.actor
            && self.request_id == other.request_id
            && self.status == other.status
            && self.value == other.value
    }

    fn validate(&self, kind: WaitKind) -> Result<()> {
        validate_key(&self.request_id)?;
        match (kind, self.status) {
            (_, WaitStatus::Cancelled) => {
                if self
                    .value
                    .as_str()
                    .is_some_and(|v| !v.trim().is_empty() && v.len() <= 4096)
                {
                    Ok(())
                } else {
                    Err(RustflowError::InvalidInput(
                        "cancellation requires a reason of 1..=4096 bytes".into(),
                    ))
                }
            }
            (WaitKind::Signal, WaitStatus::Signalled) => Ok(()),
            (WaitKind::Approval, WaitStatus::Approved | WaitStatus::Rejected)
                if self.value.is_null() || self.value.as_str().is_some_and(|v| v.len() <= 4096) =>
            {
                Ok(())
            }
            _ => Err(RustflowError::Conflict("incompatible wait type".into())),
        }
    }
}

#[derive(Debug, Serialize)]
pub struct WaitRecord {
    pub spec: WaitSpec,
    pub created_ms: i64,
    pub deadline_ms: Option<i64>,
    pub remaining_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub outcome: Option<WaitOutcome>,
    pub status: WaitStatus,
}

/// An operator can discover work without fetching prompts or signal contents.
#[derive(Debug, Serialize)]
pub struct WaitInfo {
    pub execution_id: String,
    pub key: String,
    pub kind: String,
    pub created_ms: i64,
    pub deadline_ms: Option<i64>,
}

/// Aggregate wait health. No execution identifiers or payloads cross this boundary.
#[derive(Debug, Default, Serialize, PartialEq, Eq)]
pub struct WaitSummary {
    pub timers: i64,
    pub signals: i64,
    pub approvals: i64,
    pub oldest_pending_ms: i64,
    pub ready_runs: i64,
    pub blocked_runs: i64,
}

#[async_trait]
pub trait WaitRepo: Send + Sync {
    async fn wait_summary(&self) -> Result<WaitSummary>;
    async fn pending_waits(
        &self,
        kind: Option<WaitKind>,
        after: Option<(&str, &str)>,
        limit: u32,
    ) -> Result<Vec<WaitInfo>>;
    async fn ready_wait_runs(&self) -> Result<Vec<(FlowRunId, i64)>> {
        self.ready_wait_runs_after(None, 128).await
    }
    /// Return a bounded page in UUID order, strictly after the last attempted run.
    async fn ready_wait_runs_after(
        &self,
        after: Option<FlowRunId>,
        limit: u32,
    ) -> Result<Vec<(FlowRunId, i64)>>;
    async fn register_wait(
        &self,
        execution: &str,
        key: &str,
        spec: &WaitSpec,
    ) -> Result<WaitRecord>;
    async fn get_wait(&self, execution: &str, key: &str) -> Result<WaitRecord>;
    /// First writer wins. Identical retries acknowledge the original outcome.
    async fn finish_wait(
        &self,
        execution: &str,
        key: &str,
        version: &str,
        outcome: &WaitOutcome,
    ) -> Result<WaitRecord>;
}

fn db_error(err: sqlx::Error) -> RustflowError {
    RustflowError::Database(err.to_string())
}

fn codec_error(err: serde_json::Error) -> RustflowError {
    RustflowError::Serialization(err.to_string())
}

// A missing, paused or rerouted deployment blocks an otherwise resolved wait.
macro_rules! wake_from {
    ($execution:literal, $key:literal) => {
        concat!(
            " FROM flow_runs f
              LEFT JOIN deployments d ON d.id=f.deployment_id AND NOT d.paused
                  AND f.flow_id=d.flow_id AND f.work_pool_id=d.work_pool_id
                  AND (f.work_queue_id=d.work_queue_id OR
                       (f.work_queue_id IS NULL AND d.work_queue_id IS NULL))
              JOIN execution_waits w ON w.execution_id=",
            $execution,
            " AND w.wait_key=",
            $key
        )
    };
}

macro_rules! waits {
    ($backend:ty, $read:ident, $write:ident, $clock:literal, $execution:literal, $key:literal, $bind:expr) => {
        #[async_trait]
        impl WaitRepo for $backend {
            async fn wait_summary(&self) -> Result<WaitSummary> {
                // Both aggregates share one database snapshot and clock value.
                let (timers,signals,approvals,age,ready_runs,blocked_runs): (i64,i64,i64,Option<i64>,i64,i64) =
                    sqlx::query_as(concat!(
                        "WITH sample AS (SELECT ", $clock, " AS t),
                        pending AS (
                          SELECT COUNT(CASE WHEN kind='timer' THEN 1 END),
                                 COUNT(CASE WHEN kind='signal' THEN 1 END),
                                 COUNT(CASE WHEN kind='approval' THEN 1 END),
                                 MAX(t-created_ms)
                          FROM execution_waits CROSS JOIN sample
                          WHERE outcome_json IS NULL AND (deadline_ms IS NULL OR deadline_ms>t)
                        ), wake AS (
                          SELECT COUNT(d.id), COUNT(*)-COUNT(d.id) ",
                          wake_from!($execution, $key), " CROSS JOIN sample
                          WHERE f.state_type='paused' AND f.parent_task_run_id IS NULL
                            AND (w.outcome_json IS NOT NULL OR w.deadline_ms<=t)
                        ) SELECT * FROM pending CROSS JOIN wake"
                    )).fetch_one(self.$read()).await.map_err(db_error)?;
                Ok(WaitSummary{timers,signals,approvals,oldest_pending_ms:age.unwrap_or(0).max(0),ready_runs,blocked_runs})
            }

            async fn pending_waits(&self, kind: Option<WaitKind>, after: Option<(&str,&str)>, limit: u32) -> Result<Vec<WaitInfo>> {
                if !(1..=200).contains(&limit) {
                    return Err(RustflowError::InvalidInput("wait limit must be 1..=200".into()));
                }
                if let Some((execution, key)) = after {
                    validate_key(execution)?;
                    validate_key(key)?;
                }
                let (execution, key) = after.unwrap_or(("", ""));
                let filter = match kind {
                    None => "",
                    Some(WaitKind::Timer) => "timer",
                    Some(WaitKind::Signal) => "signal",
                    Some(WaitKind::Approval) => "approval",
                };
                let rows: Vec<(String,String,String,i64,Option<i64>)> = sqlx::query_as(concat!(
                    "SELECT execution_id,wait_key,kind,created_ms,deadline_ms FROM execution_waits
                     WHERE (execution_id,wait_key)>($1,$2) AND (CAST($3 AS TEXT)='' OR kind=$3)
                       AND outcome_json IS NULL AND (deadline_ms IS NULL OR deadline_ms>", $clock,
                    ") ORDER BY execution_id,wait_key LIMIT $4"
                )).bind(execution).bind(key).bind(filter).bind(i64::from(limit))
                    .fetch_all(self.$read()).await.map_err(db_error)?;
                Ok(rows.into_iter().map(|(execution_id,key,kind,created_ms,deadline_ms)|
                    WaitInfo { execution_id,key,kind,created_ms,deadline_ms }).collect())
            }

            async fn ready_wait_runs_after(&self, after: Option<FlowRunId>, limit: u32) -> Result<Vec<(FlowRunId, i64)>> {
                if !(1..=512).contains(&limit) {
                    return Err(RustflowError::InvalidInput("wake page limit must be 1..=512".into()));
                }
                // Join only paused, still-routable deployments. A matching
                // version is required again when scheduling the run.
                let rows: Vec<(String, i64)> = sqlx::query_as(concat!(
                    "SELECT CAST(f.id AS TEXT), f.version", wake_from!($execution, $key),
                    " WHERE d.id IS NOT NULL AND f.state_type='paused' AND f.parent_task_run_id IS NULL
                      AND (w.outcome_json IS NOT NULL OR w.deadline_ms<=", $clock,
                    ") AND (f.id > $1 OR $1 IS NULL) ORDER BY f.id LIMIT $2"
                )).bind(after.map($bind)).bind(i64::from(limit)).fetch_all(self.$read()).await.map_err(db_error)?;
                rows.into_iter().map(|(id, version)| {
                    let id = id.parse().map_err(|_| RustflowError::Serialization("invalid paused flow ID".into()))?;
                    Ok((id, version))
                }).collect()
            }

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
                let (encoded, created_ms, deadline_ms, data, now): (String, i64, Option<i64>, Option<String>, i64) =
                    sqlx::query_as(concat!("SELECT spec_json,created_ms,deadline_ms,outcome_json,", $clock,
                        " FROM execution_waits WHERE execution_id=$1 AND wait_key=$2"))
                    .bind(execution).bind(key)
                    .fetch_optional(self.$read()).await.map_err(db_error)?
                    .ok_or_else(|| RustflowError::NotFound { entity: "wait", id: key.to_owned() })?;
                let spec: WaitSpec = serde_json::from_str(&encoded).map_err(codec_error)?;
                let remaining_ms = deadline_ms.map(|t| (t-now).max(0));
                let outcome: Option<WaitOutcome> = data.as_deref().map(serde_json::from_str)
                    .transpose().map_err(codec_error)?;
                let status = match (&outcome, remaining_ms, spec.kind) {
                    (Some(result), _, _) => result.status,
                    (None, Some(0), WaitKind::Timer) => WaitStatus::Elapsed,
                    (None, Some(0), _) => WaitStatus::TimedOut,
                    _ => WaitStatus::Waiting,
                };
                Ok(WaitRecord { spec, created_ms, deadline_ms, remaining_ms, status, outcome })
            }

            async fn finish_wait(&self, execution: &str, key: &str, version: &str, outcome: &WaitOutcome) -> Result<WaitRecord> {
                let wait = self.get_wait(execution, key).await?;
                if version != wait.spec.version {
                    return Err(RustflowError::Conflict("wait version changed".into()));
                }
                outcome.validate(wait.spec.kind)?;
                let encoded = serde_json::to_string(outcome).map_err(codec_error)?;
                if encoded.len() > 1024 * 1024 {
                    return Err(RustflowError::InvalidInput("wait outcome exceeds 1 MiB".into()));
                }
                // A wait definition is immutable. Check both the deadline and
                // previous writer under the update lock, even after a stale read.
                sqlx::query(concat!(
                    "UPDATE execution_waits SET outcome_json=$1 WHERE execution_id=$2 AND wait_key=$3
                     AND outcome_json IS NULL AND (deadline_ms IS NULL OR deadline_ms>", $clock, ")"
                )).bind(encoded).bind(execution).bind(key).execute(self.$write()).await.map_err(db_error)?;
                let saved = self.get_wait(execution, key).await?;
                if !saved.outcome.as_ref().is_some_and(|o| o.same_request(outcome)) {
                    return Err(RustflowError::Conflict("wait expired or already resolved".into()));
                }
                Ok(saved)
            }
        }
    };
}

waits!(
    PostgresStorage,
    pool,
    pool,
    "CAST(FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000) AS BIGINT)",
    "(f.parameters->>'execution_id')",
    "(f.state_details->>'rustflow_wait')",
    FlowRunId::into_uuid
);
waits!(
    SqliteStorage,
    read_pool,
    write_pool,
    "CAST(unixepoch('subsec') * 1000 AS INTEGER)",
    "json_extract(f.parameters_json, '$.execution_id')",
    "json_extract(f.state_details_json, '$.rustflow_wait')",
    |id: FlowRunId| id.to_string()
);
