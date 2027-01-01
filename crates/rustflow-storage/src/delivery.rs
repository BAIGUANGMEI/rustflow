//! Durable delivery queues. The transaction claiming work ends before any network I/O.
use async_trait::async_trait;
use rustflow_core::{Result, RustflowError};
use sqlx::Row;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lane {
    Publish,
    Evaluate,
    Action,
}

impl Lane {
    pub fn name(self) -> &'static str {
        match self {
            Self::Publish => "publish",
            Self::Evaluate => "evaluate",
            Self::Action => "action",
        }
    }
}

/// Immutable action and trigger context, serialized by the automation engine.
pub struct PendingAction {
    pub id: String,
    pub snapshot: String,
}

impl std::fmt::Debug for PendingAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PendingAction")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub struct DeliveryJob {
    pub kind: Lane,
    pub id: String,
    pub body: Option<String>,
    pub attempts: i64,
    pub created_ms: i64,
    lease: String,
}

#[derive(Debug, Default, serde::Serialize)]
pub struct QueueDepth {
    pub pending: i64,
    pub oldest_age_ms: i64,
    pub dead: i64,
}

#[async_trait]
pub trait DeliveryRepo: Send + Sync {
    /// Reassign expired claims. A unique token fences completions from old owners.
    async fn claim_jobs(&self, kind: Lane, now_ms: i64, limit: i64) -> Result<Vec<DeliveryJob>>;
    async fn finish_job(&self, job: &DeliveryJob) -> Result<bool>;
    async fn retry_job(
        &self,
        job: &DeliveryJob,
        ready_ms: i64,
        failure: &str,
        dead: bool,
    ) -> Result<bool>;
    async fn queue_depth(&self, kind: Lane) -> Result<QueueDepth>;
}

fn map_db(err: sqlx::Error) -> RustflowError {
    RustflowError::Database(err.to_string())
}

macro_rules! delivery {
    ($backend:ty, $pool:ident, $lock:literal) => {
        #[async_trait]
        impl DeliveryRepo for $backend {
            async fn claim_jobs(&self, kind:Lane, now_ms:i64, limit:i64)->Result<Vec<DeliveryJob>> {
                let lease = uuid::Uuid::now_v7().to_string();
                let rows = sqlx::query(concat!(
                    "WITH due AS (SELECT seq FROM delivery_jobs j
                     WHERE kind=$1 AND ready_ms <= $2 AND dead=0
                     AND (follows IS NULL OR NOT EXISTS (
                        SELECT 1 FROM delivery_jobs prev WHERE prev.kind='action' AND prev.job_id=j.follows
                     ))
                     ORDER BY ready_ms,seq LIMIT $3 ",$lock,")
                     UPDATE delivery_jobs SET lease=$4,ready_ms=$5,attempts=attempts+1
                     WHERE seq IN (SELECT seq FROM due)
                     RETURNING seq,job_id,body,attempts,created_ms"))
                    .bind(kind.name()).bind(now_ms).bind(limit.clamp(0,128))
                    .bind(&lease).bind(now_ms.saturating_add(60_000))
                    .fetch_all(self.$pool()).await.map_err(map_db)?;
                let mut rows = rows;
                rows.sort_by_key(|r|r.get::<i64,_>("seq"));
                Ok(rows.into_iter().map(|r|DeliveryJob{
                    kind,id:r.get("job_id"),body:r.get("body"),lease:lease.clone(),
                    created_ms:r.get("created_ms"),attempts:r.get("attempts"),
                }).collect())
            }

            async fn finish_job(&self, job:&DeliveryJob)->Result<bool>{
                let changed=sqlx::query("DELETE FROM delivery_jobs WHERE kind=$1 AND job_id=$2 AND lease=$3")
                    .bind(job.kind.name()).bind(&job.id).bind(&job.lease)
                    .execute(self.$pool()).await.map_err(map_db)?;
                Ok(changed.rows_affected()==1)
            }

            async fn retry_job(&self,job:&DeliveryJob,ready_ms:i64,failure:&str,dead:bool)->Result<bool>{
                let changed=sqlx::query("UPDATE delivery_jobs SET lease=NULL,ready_ms=$1,last_error=$2,dead=$3
                    WHERE kind=$4 AND job_id=$5 AND lease=$6")
                    .bind(ready_ms).bind(failure.replace('\0',"").chars().take(512).collect::<String>())
                    .bind(i32::from(dead)).bind(job.kind.name()).bind(&job.id).bind(&job.lease)
                    .execute(self.$pool()).await.map_err(map_db)?;
                Ok(changed.rows_affected()==1)
            }

            async fn queue_depth(&self,kind:Lane)->Result<QueueDepth>{
                let row=sqlx::query("SELECT COUNT(*) FILTER (WHERE dead=0) AS pending,
                    MIN(created_ms) FILTER (WHERE dead=0) AS oldest,
                    COUNT(*) FILTER (WHERE dead=1) AS dead_count FROM delivery_jobs WHERE kind=$1")
                    .bind(kind.name()).fetch_one(self.$pool()).await.map_err(map_db)?;
                let now=chrono::Utc::now().timestamp_millis();
                Ok(QueueDepth{pending:row.get("pending"),dead:row.get("dead_count"),
                    oldest_age_ms:now.saturating_sub(row.get::<Option<i64>,_>("oldest").unwrap_or(now)).max(0)})
            }
        }
    }
}

delivery!(crate::PostgresStorage, pool, "FOR UPDATE SKIP LOCKED");
delivery!(crate::SqliteStorage, write_pool, "");

#[derive(Debug)]
pub enum TransitionOrigin {
    Standard,
    Worker(String),
    Reaper,
    Creation { backfill: bool },
}

pub(crate) fn flow_event(
    run: &rustflow_core::FlowRun,
    reason: Option<&str>,
    origin: TransitionOrigin,
) -> rustflow_core::Event {
    use serde_json::json;
    let mut payload = json!({
        "flow_id":run.flow_id, "deployment_id":run.deployment_id, "name":run.name,
        "state_type":run.state_type,"state_name":run.state_name,"version":run.version,
        "message":run.state_message,"reason":reason
    });
    match origin {
        TransitionOrigin::Worker(id) => payload["worker_id"] = json!(id),
        TransitionOrigin::Reaper => payload["source"] = json!("reaper"),
        TransitionOrigin::Creation { backfill: true } => payload["backfill"] = json!(true),
        _ => {}
    }
    let now = rustflow_core::now_utc();
    rustflow_core::Event {
        id: rustflow_core::EventId::new(),
        name: format!("rustflow.flow-run.{}", run.state_type.as_str()),
        resource_id: run.id.to_string(),
        resource_kind: "flow_run".into(),
        payload,
        occurred_at: now,
        received_at: now,
    }
}

pub(crate) fn task_event(run: &rustflow_core::TaskRun) -> rustflow_core::Event {
    let now = rustflow_core::now_utc();
    rustflow_core::Event {
        id: rustflow_core::EventId::new(),
        name: format!("rustflow.task-run.{}", run.state_type.as_str()),
        resource_id: run.id.to_string(),
        resource_kind: "task_run".into(),
        payload: serde_json::json!({"flow_run_id":run.flow_run_id,"task_key":run.task_key,
            "state_type":run.state_type,"attempt":run.attempt,"version":run.version}),
        occurred_at: now,
        received_at: now,
    }
}
