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

pub struct DeliveryJob {
    pub kind: Lane,
    pub id: String,
    pub body: Option<String>,
    pub attempts: i64,
    pub created_ms: i64,
    lease: String,
}

impl std::fmt::Debug for DeliveryJob {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeliveryJob")
            .field("kind", &self.kind)
            .field("id", &self.id)
            .field("attempts", &self.attempts)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Default, serde::Serialize)]
pub struct QueueDepth {
    pub pending: i64,
    pub oldest_age_ms: i64,
    pub dead: i64,
}

/// A public diagnostic projection. Never serialize the private job body.
#[derive(Debug, serde::Serialize)]
pub struct DeadLetter {
    pub seq: i64,
    pub kind: String,
    pub job_id: String,
    pub created_ms: i64,
    pub attempts: i64,
    pub replays: i64,
    pub last_error: Option<String>,
}

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplayRequest {
    pub kind: String,
    pub job_id: String,
    pub replays: i64,
    pub reason: String,
}

#[async_trait]
pub trait DeliveryRepo: Send + Sync {
    /// Reassign expired claims. A unique token fences completions from old owners.
    async fn claim_jobs(&self, kind: Lane, now_ms: i64, limit: i64) -> Result<Vec<DeliveryJob>>;
    async fn finish_job(&self, job: &DeliveryJob) -> Result<bool>;
    /// Acknowledge successful members of one claim only. Never remove
    /// jobs with a newer lease, including after restart and redelivery.
    async fn finish_jobs(&self, jobs: &[DeliveryJob]) -> Result<u64> {
        let mut count = 0;
        for job in jobs {
            count += u64::from(self.finish_job(job).await?);
        }
        Ok(count)
    }
    async fn retry_job(
        &self,
        job: &DeliveryJob,
        ready_ms: i64,
        failure: &str,
        dead: bool,
    ) -> Result<bool>;
    async fn queue_depth(&self, kind: Lane) -> Result<QueueDepth>;
    async fn dead_letters(&self, after: i64, limit: i64) -> Result<Vec<DeadLetter>>;
    async fn replay(&self, request: &ReplayRequest, actor: &str) -> Result<bool>;
}

fn map_db(err: sqlx::Error) -> RustflowError {
    RustflowError::Database(err.to_string())
}

macro_rules! delivery {
    ($backend:ty, $pool:ident, $lock:literal, $ids:literal) => {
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

            async fn finish_jobs(&self,jobs:&[DeliveryJob])->Result<u64>{
                let Some(first)=jobs.first() else{return Ok(0)};
                if jobs.len()==1 {return self.finish_job(first).await.map(u64::from);}
                if jobs.iter().any(|j|j.kind!=first.kind || j.lease!=first.lease) {
                    let mut count=0;
                    for job in jobs {count+=u64::from(self.finish_job(job).await?);}
                    return Ok(count)
                }
                let ids=serde_json::to_string(&jobs.iter().map(|j| &j.id).collect::<Vec<_>>())
                    .map_err(|e|RustflowError::Serialization(e.to_string()))?;
                let changed=sqlx::query(concat!("DELETE FROM delivery_jobs
                        WHERE kind=$1 AND lease=$2 AND job_id IN (",$ids,")"))
                    .bind(first.kind.name()).bind(&first.lease).bind(ids)
                    .execute(self.$pool()).await.map_err(map_db)?;
                Ok(changed.rows_affected())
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

            async fn dead_letters(&self,after:i64,limit:i64)->Result<Vec<DeadLetter>> {
                let rows=sqlx::query("SELECT seq,kind,job_id,created_ms,attempts,replays,last_error
                     FROM delivery_jobs WHERE dead=1 AND seq>$1 ORDER BY seq LIMIT $2")
                    .bind(after.max(0)).bind(limit.clamp(1,100))
                    .fetch_all(self.$pool()).await.map_err(map_db)?;
                Ok(rows.iter().map(|r| DeadLetter {
                    seq:r.get("seq"),kind:r.get("kind"),job_id:r.get("job_id"),
                    created_ms:r.get("created_ms"),attempts:r.get("attempts"),
                    replays:r.get("replays"),last_error:r.get("last_error"),
                }).collect())
            }

            async fn replay(&self,request:&ReplayRequest,actor:&str)->Result<bool>{
                let reason=request.reason.trim();
                if reason.is_empty() || reason.len()>512 || reason.contains('\0') {
                    return Err(RustflowError::InvalidInput("provide a replay reason of 1 to 512 bytes".into()));
                }
                let mut tx=self.$pool().begin().await.map_err(map_db)?;
                let now=chrono::Utc::now().timestamp_millis();
                let row=sqlx::query("UPDATE delivery_jobs SET dead=0,lease=NULL,ready_ms=$1,replays=replays+1
                    WHERE kind=$2 AND job_id=$3 AND replays=$4 AND dead=1 RETURNING attempts")
                    .bind(now).bind(&request.kind).bind(&request.job_id).bind(request.replays)
                    .fetch_optional(&mut *tx).await.map_err(map_db)?;
                let Some(row)=row else {tx.rollback().await.map_err(map_db)?;return Ok(false);};
                sqlx::query("INSERT INTO delivery_replays(kind,job_id,generation,attempts,actor,reason,replayed_ms)
                    VALUES ($1,$2,$3,$4,$5,$6,$7)")
                    .bind(&request.kind).bind(&request.job_id).bind(request.replays+1)
                    .bind(row.get::<i64,_>("attempts")).bind(actor).bind(reason).bind(now)
                    .execute(&mut *tx).await.map_err(map_db)?;
                sqlx::query("UPDATE delivery_jobs SET attempts=0,last_error=NULL WHERE kind=$1 AND job_id=$2")
                    .bind(&request.kind).bind(&request.job_id).execute(&mut *tx).await.map_err(map_db)?;
                tx.commit().await.map_err(map_db)?;
                Ok(true)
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

delivery!(
    crate::PostgresStorage,
    pool,
    "FOR UPDATE SKIP LOCKED",
    "SELECT jsonb_array_elements_text(CAST($3 AS text)::jsonb)"
);
delivery!(
    crate::SqliteStorage,
    write_pool,
    "",
    "SELECT value FROM json_each($3)"
);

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
