use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustflow_core::{
    Automation, AutomationBucket, AutomationId, Pagination, Result, RustflowError,
    UpsertAutomation, now_utc, truncate_micros,
};
use sqlx::Row;
use sqlx::postgres::PgRow;
use uuid::Uuid;

use super::{PostgresStorage, map_pg_err};
use crate::query::escape_like_prefix;
use crate::traits::AutomationRepo;

async fn enqueue_actions(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    jobs: &[crate::PendingAction],
) -> Result<()> {
    let now = now_utc().timestamp_millis();
    let mut follows: Option<&str> = None;
    for job in jobs {
        sqlx::query(
            "INSERT INTO delivery_jobs(kind,job_id,body,created_ms,ready_ms,follows)
                    VALUES ('action',$1,$2,$3,$3,$4)",
        )
        .bind(&job.id)
        .bind(&job.snapshot)
        .bind(now)
        .bind(follows)
        .execute(&mut **tx)
        .await
        .map_err(map_pg_err)?;
        follows = Some(&job.id);
    }
    Ok(())
}

async fn claim_event(
    conn: &mut sqlx::PgConnection,
    automation_id: AutomationId,
    event_id: &str,
    now: DateTime<Utc>,
    retention_secs: i64,
) -> Result<bool> {
    let cutoff = crate::query::dedup_cutoff(now, retention_secs)?;
    let id = automation_id.into_uuid();
    // Prune before insertion so an expired ID is accepted even after an idle period.
    sqlx::query("DELETE FROM automation_event_dedup WHERE automation_id = $1 AND seen_at < $2 AND NOT EXISTS (SELECT 1 FROM delivery_jobs j WHERE j.kind='evaluate' AND j.job_id=automation_event_dedup.event_id)")
        .bind(id)
        .bind(truncate_micros(cutoff))
        .execute(&mut *conn)
        .await
        .map_err(map_pg_err)?;
    let result = sqlx::query(
        "INSERT INTO automation_event_dedup (automation_id, event_id, seen_at)
         VALUES ($1, $2, $3) ON CONFLICT (automation_id, event_id) DO NOTHING",
    )
    .bind(id)
    .bind(event_id)
    .bind(truncate_micros(now))
    .execute(conn)
    .await
    .map_err(map_pg_err)?;
    Ok(result.rows_affected() > 0)
}

async fn write_bucket<'c>(
    executor: impl sqlx::Executor<'c, Database = sqlx::Postgres>,
    bucket: &AutomationBucket,
) -> Result<AutomationBucket> {
    let row = sqlx::query(
        r#"
            INSERT INTO automation_buckets (
                automation_id, bucket_key, count, window_start, window_end, triggered_at
            )
            VALUES ($1, $2, $3, $4, $5, $6)
            ON CONFLICT (automation_id, bucket_key) DO UPDATE SET
                count = EXCLUDED.count,
                window_start = EXCLUDED.window_start,
                window_end = EXCLUDED.window_end,
                triggered_at = EXCLUDED.triggered_at
            RETURNING automation_id, bucket_key, count, window_start, window_end, triggered_at
            "#,
    )
    .bind(bucket.automation_id.into_uuid())
    .bind(&bucket.bucket_key)
    .bind(bucket.count)
    .bind(truncate_micros(bucket.window_start))
    .bind(truncate_micros(bucket.window_end))
    .bind(bucket.triggered_at.map(truncate_micros))
    .fetch_one(executor)
    .await
    .map_err(map_pg_err)?;

    row_to_bucket(&row)
}

fn row_to_automation(row: &PgRow) -> Result<Automation> {
    Ok(Automation {
        id: AutomationId::from_uuid(row.get::<Uuid, _>("id")),
        name: row.get("name"),
        enabled: row.get("enabled"),
        trigger_spec: row.get::<serde_json::Value, _>("trigger_spec"),
        actions_spec: row.get::<serde_json::Value, _>("actions_spec"),
        created_at: row.get::<DateTime<Utc>, _>("created_at"),
        updated_at: row.get::<DateTime<Utc>, _>("updated_at"),
    })
}

fn row_to_bucket(row: &PgRow) -> Result<AutomationBucket> {
    Ok(AutomationBucket {
        automation_id: AutomationId::from_uuid(row.get::<Uuid, _>("automation_id")),
        bucket_key: row.get("bucket_key"),
        count: row.get("count"),
        window_start: row.get::<DateTime<Utc>, _>("window_start"),
        window_end: row.get::<DateTime<Utc>, _>("window_end"),
        triggered_at: row.get::<Option<DateTime<Utc>>, _>("triggered_at"),
    })
}

#[async_trait]
impl AutomationRepo for PostgresStorage {
    async fn upsert_automation(&self, cmd: UpsertAutomation) -> Result<Automation> {
        if cmd.name.trim().is_empty() {
            return Err(RustflowError::InvalidInput(
                "automation name must not be empty".to_string(),
            ));
        }
        cmd.trigger.validate()?;

        let trigger_val = serde_json::to_value(&cmd.trigger)
            .map_err(|err| RustflowError::Serialization(err.to_string()))?;
        let actions_val = serde_json::to_value(&cmd.actions)
            .map_err(|err| RustflowError::Serialization(err.to_string()))?;
        let now = now_utc();
        let id = AutomationId::new().into_uuid();

        let row = sqlx::query(
            r#"
            INSERT INTO automations (
                id, name, enabled, trigger_spec, actions_spec, created_at, updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $6)
            ON CONFLICT (name) DO UPDATE SET
                enabled = EXCLUDED.enabled,
                trigger_spec = EXCLUDED.trigger_spec,
                actions_spec = EXCLUDED.actions_spec,
                updated_at = EXCLUDED.updated_at
            RETURNING id, name, enabled, trigger_spec, actions_spec, created_at, updated_at
            "#,
        )
        .bind(id)
        .bind(&cmd.name)
        .bind(cmd.enabled)
        .bind(trigger_val)
        .bind(actions_val)
        .bind(now)
        .fetch_one(self.pool())
        .await
        .map_err(map_pg_err)?;

        row_to_automation(&row)
    }

    async fn get_automation(&self, id: AutomationId) -> Result<Automation> {
        let row = sqlx::query(
            "SELECT id, name, enabled, trigger_spec, actions_spec, created_at, updated_at FROM automations WHERE id = $1",
        )
        .bind(id.into_uuid())
        .fetch_optional(self.pool())
        .await
        .map_err(map_pg_err)?;

        match row {
            Some(row) => row_to_automation(&row),
            None => Err(RustflowError::NotFound {
                entity: "automation",
                id: id.to_string(),
            }),
        }
    }

    async fn list_automations(&self, pagination: Pagination) -> Result<Vec<Automation>> {
        let rows = sqlx::query(
            "SELECT id, name, enabled, trigger_spec, actions_spec, created_at, updated_at FROM automations ORDER BY created_at DESC, id DESC LIMIT $1 OFFSET $2",
        )
        .bind(i64::from(pagination.limit))
        .bind(i64::from(pagination.offset))
        .fetch_all(self.pool())
        .await
        .map_err(map_pg_err)?;

        rows.iter().map(row_to_automation).collect()
    }

    async fn automation_revision(&self) -> Result<Option<i64>> {
        sqlx::query_scalar("SELECT revision FROM automation_clock WHERE id=1")
            .fetch_one(self.pool())
            .await
            .map(Some)
            .map_err(map_pg_err)
    }

    async fn list_enabled_automations(&self) -> Result<Vec<Automation>> {
        let rows = sqlx::query(
            "SELECT id, name, enabled, trigger_spec, actions_spec, created_at, updated_at FROM automations WHERE enabled = TRUE ORDER BY created_at ASC, id ASC",
        )
        .fetch_all(self.pool())
        .await
        .map_err(map_pg_err)?;

        rows.iter().map(row_to_automation).collect()
    }

    async fn get_bucket(
        &self,
        automation_id: AutomationId,
        bucket_key: &str,
    ) -> Result<Option<AutomationBucket>> {
        let row = sqlx::query(
            "SELECT automation_id, bucket_key, count, window_start, window_end, triggered_at FROM automation_buckets WHERE automation_id = $1 AND bucket_key = $2",
        )
        .bind(automation_id.into_uuid())
        .bind(bucket_key)
        .fetch_optional(self.pool())
        .await
        .map_err(map_pg_err)?;

        row.as_ref().map(row_to_bucket).transpose()
    }

    async fn upsert_bucket(&self, bucket: &AutomationBucket) -> Result<AutomationBucket> {
        write_bucket(self.pool(), bucket).await
    }

    async fn mark_bucket_triggered(
        &self,
        automation_id: AutomationId,
        bucket_key: &str,
        triggered_at: DateTime<Utc>,
    ) -> Result<bool> {
        let res = sqlx::query(
            "UPDATE automation_buckets SET triggered_at = $1 WHERE automation_id = $2 AND bucket_key = $3 AND triggered_at IS NULL",
        )
        .bind(truncate_micros(triggered_at))
        .bind(automation_id.into_uuid())
        .bind(bucket_key)
        .execute(self.pool())
        .await
        .map_err(map_pg_err)?;

        Ok(res.rows_affected() > 0)
    }

    async fn fire_due_with_actions(
        &self,
        automation_id: AutomationId,
        bucket_key: &str,
        now: DateTime<Utc>,
        jobs: &[crate::PendingAction],
    ) -> Result<bool> {
        let mut tx = self.pool().begin().await.map_err(map_pg_err)?;
        let now_ts = truncate_micros(now);
        let res = sqlx::query(
            "UPDATE automation_buckets SET triggered_at = $1 WHERE automation_id = $2 AND bucket_key = $3 AND triggered_at IS NULL AND window_end <= $1",
        )
        .bind(now_ts)
        .bind(automation_id.into_uuid())
        .bind(bucket_key)
        .execute(&mut *tx)
        .await
        .map_err(map_pg_err)?;

        let won = res.rows_affected() > 0;
        if won {
            enqueue_actions(&mut tx, jobs).await?;
        }
        tx.commit().await.map_err(map_pg_err)?;
        Ok(won)
    }

    async fn delete_bucket(&self, automation_id: AutomationId, bucket_key: &str) -> Result<bool> {
        let res = sqlx::query(
            "DELETE FROM automation_buckets WHERE automation_id = $1 AND bucket_key = $2",
        )
        .bind(automation_id.into_uuid())
        .bind(bucket_key)
        .execute(self.pool())
        .await
        .map_err(map_pg_err)?;

        Ok(res.rows_affected() > 0)
    }

    async fn list_pending_buckets(&self, key_prefix: &str) -> Result<Vec<AutomationBucket>> {
        let pattern = escape_like_prefix(key_prefix);
        let rows = sqlx::query(
            "SELECT automation_id, bucket_key, count, window_start, window_end, triggered_at FROM automation_buckets WHERE triggered_at IS NULL AND bucket_key LIKE $1 ESCAPE '\\' ORDER BY window_end ASC",
        )
        .bind(pattern)
        .fetch_all(self.pool())
        .await
        .map_err(map_pg_err)?;

        rows.iter().map(row_to_bucket).collect()
    }

    async fn increment_or_reset_reactive_bucket_dedup(
        &self,
        automation_id: AutomationId,
        bucket_key: &str,
        now: DateTime<Utc>,
        window_end: DateTime<Utc>,
        event_id: Option<&str>,
    ) -> Result<AutomationBucket> {
        let now_ts = truncate_micros(now);
        let end_ts = truncate_micros(window_end);
        let row = sqlx::query(
            r#"
            INSERT INTO automation_buckets (
                automation_id, bucket_key, count, window_start, window_end, triggered_at, last_event_id
            )
            VALUES ($1, $2, 1, $3, $4, NULL, $5)
            ON CONFLICT (automation_id, bucket_key) DO UPDATE SET
                count = CASE
                    WHEN EXCLUDED.last_event_id IS NOT NULL AND automation_buckets.last_event_id = EXCLUDED.last_event_id THEN automation_buckets.count
                    WHEN automation_buckets.window_end < EXCLUDED.window_start OR automation_buckets.triggered_at IS NOT NULL THEN 1
                    ELSE automation_buckets.count + 1
                END,
                window_start = CASE
                    WHEN EXCLUDED.last_event_id IS NOT NULL AND automation_buckets.last_event_id = EXCLUDED.last_event_id THEN automation_buckets.window_start
                    WHEN automation_buckets.window_end < EXCLUDED.window_start OR automation_buckets.triggered_at IS NOT NULL THEN EXCLUDED.window_start
                    ELSE automation_buckets.window_start
                END,
                window_end = CASE
                    WHEN EXCLUDED.last_event_id IS NOT NULL AND automation_buckets.last_event_id = EXCLUDED.last_event_id THEN automation_buckets.window_end
                    WHEN automation_buckets.window_end < EXCLUDED.window_start OR automation_buckets.triggered_at IS NOT NULL THEN EXCLUDED.window_end
                    ELSE automation_buckets.window_end
                END,
                triggered_at = CASE
                    WHEN EXCLUDED.last_event_id IS NOT NULL AND automation_buckets.last_event_id = EXCLUDED.last_event_id THEN automation_buckets.triggered_at
                    WHEN automation_buckets.window_end < EXCLUDED.window_start OR automation_buckets.triggered_at IS NOT NULL THEN NULL
                    ELSE automation_buckets.triggered_at
                END,
                last_event_id = CASE
                    WHEN EXCLUDED.last_event_id IS NOT NULL AND automation_buckets.last_event_id = EXCLUDED.last_event_id THEN automation_buckets.last_event_id
                    ELSE EXCLUDED.last_event_id
                END
            RETURNING automation_id, bucket_key, count, window_start, window_end, triggered_at
            "#,
        )
        .bind(automation_id.into_uuid())
        .bind(bucket_key)
        .bind(now_ts)
        .bind(end_ts)
        .bind(event_id)
        .fetch_one(self.pool())
        .await
        .map_err(map_pg_err)?;

        row_to_bucket(&row)
    }

    async fn record_reactive_with_actions(
        &self,
        automation_id: AutomationId,
        bucket_key: &str,
        event_id: &str,
        now: DateTime<Utc>,
        window_end: DateTime<Utc>,
        threshold: i64,
        dedup_retention_secs: i64,
        jobs: &[crate::PendingAction],
    ) -> Result<bool> {
        let mut tx = self.pool().begin().await.map_err(map_pg_err)?;
        let auto_uuid = automation_id.into_uuid();
        let now_ts = truncate_micros(now);
        let end_ts = truncate_micros(window_end);
        if !claim_event(&mut tx, automation_id, event_id, now, dedup_retention_secs).await? {
            tx.commit().await.map_err(map_pg_err)?;
            return Ok(false);
        }

        let init_triggered = if threshold <= 1 { Some(now_ts) } else { None };
        let row = sqlx::query(
            r#"
            INSERT INTO automation_buckets (
                automation_id, bucket_key, count, window_start, window_end, triggered_at, last_event_id
            )
            VALUES ($1, $2, 1, $3, $4, $5, $6)
            ON CONFLICT (automation_id, bucket_key) DO UPDATE SET
                count = CASE
                    WHEN automation_buckets.window_end < EXCLUDED.window_start OR automation_buckets.triggered_at IS NOT NULL THEN 1
                    ELSE automation_buckets.count + 1
                END,
                window_start = CASE
                    WHEN automation_buckets.window_end < EXCLUDED.window_start OR automation_buckets.triggered_at IS NOT NULL THEN EXCLUDED.window_start
                    ELSE automation_buckets.window_start
                END,
                window_end = CASE
                    WHEN automation_buckets.window_end < EXCLUDED.window_start OR automation_buckets.triggered_at IS NOT NULL THEN EXCLUDED.window_end
                    ELSE automation_buckets.window_end
                END,
                triggered_at = CASE
                    WHEN (
                        CASE
                            WHEN automation_buckets.window_end < EXCLUDED.window_start OR automation_buckets.triggered_at IS NOT NULL THEN 1
                            ELSE automation_buckets.count + 1
                        END
                    ) >= $7 THEN EXCLUDED.window_start
                    ELSE NULL
                END,
                last_event_id = EXCLUDED.last_event_id
            RETURNING triggered_at
            "#,
        )
        .bind(auto_uuid)
        .bind(bucket_key)
        .bind(now_ts)
        .bind(end_ts)
        .bind(init_triggered)
        .bind(event_id)
        .bind(threshold.max(1))
        .fetch_one(&mut *tx)
        .await
        .map_err(map_pg_err)?;

        let triggered: Option<DateTime<Utc>> = row.get("triggered_at");
        if triggered.is_some() {
            enqueue_actions(&mut tx, jobs).await?;
        }
        tx.commit().await.map_err(map_pg_err)?;
        Ok(triggered.is_some())
    }

    async fn claim_automation_event_once(
        &self,
        automation_id: AutomationId,
        event_id: &str,
        now: DateTime<Utc>,
        dedup_retention_secs: i64,
    ) -> Result<bool> {
        let mut tx = self.pool().begin().await.map_err(map_pg_err)?;
        let claimed =
            claim_event(&mut tx, automation_id, event_id, now, dedup_retention_secs).await?;
        tx.commit().await.map_err(map_pg_err)?;
        Ok(claimed)
    }

    async fn record_proactive_event(
        &self,
        automation_id: AutomationId,
        bucket_key: &str,
        event_id: &str,
        now: DateTime<Utc>,
        window_end: Option<DateTime<Utc>>,
        dedup_retention_secs: i64,
    ) -> Result<bool> {
        let mut tx = self.pool().begin().await.map_err(map_pg_err)?;
        let claimed =
            claim_event(&mut tx, automation_id, event_id, now, dedup_retention_secs).await?;
        if claimed {
            if let Some(window_end) = window_end {
                write_bucket(
                    &mut *tx,
                    &AutomationBucket {
                        automation_id,
                        bucket_key: bucket_key.to_owned(),
                        count: 1,
                        window_start: now,
                        window_end,
                        triggered_at: None,
                    },
                )
                .await?;
            } else {
                sqlx::query(
                    "DELETE FROM automation_buckets WHERE automation_id = $1 AND bucket_key = $2",
                )
                .bind(automation_id.into_uuid())
                .bind(bucket_key)
                .execute(&mut *tx)
                .await
                .map_err(map_pg_err)?;
            }
        }
        tx.commit().await.map_err(map_pg_err)?;
        Ok(claimed)
    }

    async fn delete_automation(&self, id: AutomationId) -> Result<bool> {
        let res = sqlx::query("DELETE FROM automations WHERE id = $1")
            .bind(id.into_uuid())
            .execute(self.pool())
            .await
            .map_err(map_pg_err)?;
        Ok(res.rows_affected() > 0)
    }
}
