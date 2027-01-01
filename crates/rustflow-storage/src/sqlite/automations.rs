use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rustflow_core::{
    Automation, AutomationBucket, AutomationId, Pagination, Result, RustflowError,
    UpsertAutomation, now_utc,
};
use sqlx::Row;
use sqlx::sqlite::SqliteRow;

use super::SqliteStorage;
use super::codec::{decode_json, decode_ts, decode_uuid, encode_ts, encode_uuid, map_sqlx_err};
use crate::traits::AutomationRepo;

async fn enqueue_actions(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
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
        .map_err(map_sqlx_err)?;
        follows = Some(&job.id);
    }
    Ok(())
}

async fn claim_event(
    conn: &mut sqlx::SqliteConnection,
    automation_id: AutomationId,
    event_id: &str,
    now: DateTime<Utc>,
    retention_secs: i64,
) -> Result<bool> {
    let cutoff = crate::query::dedup_cutoff(now, retention_secs)?;
    let id = encode_uuid(automation_id.into_uuid());
    // Prune before insertion so an expired ID is accepted even after an idle period.
    sqlx::query("DELETE FROM automation_event_dedup WHERE automation_id = ?1 AND seen_at < ?2 AND NOT EXISTS (SELECT 1 FROM delivery_jobs j WHERE j.kind='evaluate' AND j.job_id=automation_event_dedup.event_id)")
        .bind(&id)
        .bind(encode_ts(cutoff))
        .execute(&mut *conn)
        .await
        .map_err(map_sqlx_err)?;
    let result = sqlx::query(
        "INSERT INTO automation_event_dedup (automation_id, event_id, seen_at)
         VALUES (?1, ?2, ?3) ON CONFLICT (automation_id, event_id) DO NOTHING",
    )
    .bind(id)
    .bind(event_id)
    .bind(encode_ts(now))
    .execute(conn)
    .await
    .map_err(map_sqlx_err)?;
    Ok(result.rows_affected() > 0)
}

async fn write_bucket<'c>(
    executor: impl sqlx::Executor<'c, Database = sqlx::Sqlite>,
    bucket: &AutomationBucket,
) -> Result<AutomationBucket> {
    let row = sqlx::query(
        r#"
            INSERT INTO automation_buckets (
                automation_id, bucket_key, count, window_start, window_end, triggered_at
            )
            VALUES (?1, ?2, ?3, ?4, ?5, ?6)
            ON CONFLICT (automation_id, bucket_key) DO UPDATE SET
                count = excluded.count,
                window_start = excluded.window_start,
                window_end = excluded.window_end,
                triggered_at = excluded.triggered_at
            RETURNING automation_id, bucket_key, count, window_start, window_end, triggered_at
            "#,
    )
    .bind(encode_uuid(bucket.automation_id.into_uuid()))
    .bind(&bucket.bucket_key)
    .bind(bucket.count)
    .bind(encode_ts(bucket.window_start))
    .bind(encode_ts(bucket.window_end))
    .bind(bucket.triggered_at.map(encode_ts))
    .fetch_one(executor)
    .await
    .map_err(map_sqlx_err)?;

    row_to_bucket(&row)
}

fn row_to_automation(row: &SqliteRow) -> Result<Automation> {
    Ok(Automation {
        id: AutomationId::from_uuid(decode_uuid(&row.get::<String, _>("id"), "automations.id")?),
        name: row.get("name"),
        enabled: row.get::<i64, _>("enabled") != 0,
        trigger_spec: decode_json(
            &row.get::<String, _>("trigger_spec_json"),
            "automations.trigger_spec_json",
        )?,
        actions_spec: decode_json(
            &row.get::<String, _>("actions_spec_json"),
            "automations.actions_spec_json",
        )?,
        created_at: decode_ts(row.get("created_at"), "automations.created_at")?,
        updated_at: decode_ts(row.get("updated_at"), "automations.updated_at")?,
    })
}

fn row_to_bucket(row: &SqliteRow) -> Result<AutomationBucket> {
    let triggered_raw: Option<i64> = row.get("triggered_at");
    Ok(AutomationBucket {
        automation_id: AutomationId::from_uuid(decode_uuid(
            &row.get::<String, _>("automation_id"),
            "automation_buckets.automation_id",
        )?),
        bucket_key: row.get("bucket_key"),
        count: row.get("count"),
        window_start: decode_ts(row.get("window_start"), "automation_buckets.window_start")?,
        window_end: decode_ts(row.get("window_end"), "automation_buckets.window_end")?,
        triggered_at: triggered_raw
            .map(|v| decode_ts(v, "automation_buckets.triggered_at"))
            .transpose()?,
    })
}

#[async_trait]
impl AutomationRepo for SqliteStorage {
    async fn upsert_automation(&self, cmd: UpsertAutomation) -> Result<Automation> {
        if cmd.name.trim().is_empty() {
            return Err(RustflowError::InvalidInput(
                "automation name must not be empty".to_string(),
            ));
        }
        cmd.trigger.validate()?;

        let trigger_json = serde_json::to_string(&cmd.trigger)
            .map_err(|err| RustflowError::Serialization(err.to_string()))?;
        let actions_json = serde_json::to_string(&cmd.actions)
            .map_err(|err| RustflowError::Serialization(err.to_string()))?;
        let now = encode_ts(now_utc());
        let id_str = encode_uuid(AutomationId::new().into_uuid());

        let row = sqlx::query(
            r#"
            INSERT INTO automations (
                id, name, enabled, trigger_spec_json, actions_spec_json, created_at, updated_at
            )
            VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6)
            ON CONFLICT (name) DO UPDATE SET
                enabled = excluded.enabled,
                trigger_spec_json = excluded.trigger_spec_json,
                actions_spec_json = excluded.actions_spec_json,
                updated_at = excluded.updated_at
            RETURNING id, name, enabled, trigger_spec_json, actions_spec_json, created_at, updated_at
            "#,
        )
        .bind(id_str)
        .bind(&cmd.name)
        .bind(i64::from(cmd.enabled))
        .bind(trigger_json)
        .bind(actions_json)
        .bind(now)
        .fetch_one(self.write_pool())
        .await
        .map_err(map_sqlx_err)?;

        row_to_automation(&row)
    }

    async fn get_automation(&self, id: AutomationId) -> Result<Automation> {
        let row = sqlx::query(
            "SELECT id, name, enabled, trigger_spec_json, actions_spec_json, created_at, updated_at FROM automations WHERE id = ?1",
        )
        .bind(encode_uuid(id.into_uuid()))
        .fetch_optional(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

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
            "SELECT id, name, enabled, trigger_spec_json, actions_spec_json, created_at, updated_at FROM automations ORDER BY created_at DESC, id DESC LIMIT ?1 OFFSET ?2",
        )
        .bind(i64::from(pagination.limit))
        .bind(i64::from(pagination.offset))
        .fetch_all(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_automation).collect()
    }

    async fn automation_revision(&self) -> Result<Option<i64>> {
        sqlx::query_scalar("SELECT revision FROM automation_clock WHERE id=1")
            .fetch_one(self.read_pool())
            .await
            .map(Some)
            .map_err(map_sqlx_err)
    }

    async fn list_enabled_automations(&self) -> Result<Vec<Automation>> {
        let rows = sqlx::query(
            "SELECT id, name, enabled, trigger_spec_json, actions_spec_json, created_at, updated_at FROM automations WHERE enabled = 1 ORDER BY created_at ASC, id ASC",
        )
        .fetch_all(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        rows.iter().map(row_to_automation).collect()
    }

    async fn get_bucket(
        &self,
        automation_id: AutomationId,
        bucket_key: &str,
    ) -> Result<Option<AutomationBucket>> {
        let row = sqlx::query(
            "SELECT automation_id, bucket_key, count, window_start, window_end, triggered_at FROM automation_buckets WHERE automation_id = ?1 AND bucket_key = ?2",
        )
        .bind(encode_uuid(automation_id.into_uuid()))
        .bind(bucket_key)
        .fetch_optional(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

        row.as_ref().map(row_to_bucket).transpose()
    }

    async fn upsert_bucket(&self, bucket: &AutomationBucket) -> Result<AutomationBucket> {
        write_bucket(self.write_pool(), bucket).await
    }

    async fn mark_bucket_triggered(
        &self,
        automation_id: AutomationId,
        bucket_key: &str,
        triggered_at: DateTime<Utc>,
    ) -> Result<bool> {
        let res = sqlx::query(
            "UPDATE automation_buckets SET triggered_at = ?1 WHERE automation_id = ?2 AND bucket_key = ?3 AND triggered_at IS NULL",
        )
        .bind(encode_ts(triggered_at))
        .bind(encode_uuid(automation_id.into_uuid()))
        .bind(bucket_key)
        .execute(self.write_pool())
        .await
        .map_err(map_sqlx_err)?;

        Ok(res.rows_affected() > 0)
    }

    async fn fire_due_with_actions(
        &self,
        automation_id: AutomationId,
        bucket_key: &str,
        now: DateTime<Utc>,
        jobs: &[crate::PendingAction],
    ) -> Result<bool> {
        let mut tx = self.write_pool().begin().await.map_err(map_sqlx_err)?;
        let now_us = encode_ts(now);
        let res = sqlx::query(
            "UPDATE automation_buckets SET triggered_at = ?1 WHERE automation_id = ?2 AND bucket_key = ?3 AND triggered_at IS NULL AND window_end <= ?1",
        )
        .bind(now_us)
        .bind(encode_uuid(automation_id.into_uuid()))
        .bind(bucket_key)
        .execute(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        let won = res.rows_affected() > 0;
        if won {
            enqueue_actions(&mut tx, jobs).await?;
        }
        tx.commit().await.map_err(map_sqlx_err)?;
        Ok(won)
    }

    async fn delete_bucket(&self, automation_id: AutomationId, bucket_key: &str) -> Result<bool> {
        let res = sqlx::query(
            "DELETE FROM automation_buckets WHERE automation_id = ?1 AND bucket_key = ?2",
        )
        .bind(encode_uuid(automation_id.into_uuid()))
        .bind(bucket_key)
        .execute(self.write_pool())
        .await
        .map_err(map_sqlx_err)?;

        Ok(res.rows_affected() > 0)
    }

    async fn list_pending_buckets(&self, key_prefix: &str) -> Result<Vec<AutomationBucket>> {
        let rows = sqlx::query(
            "SELECT automation_id, bucket_key, count, window_start, window_end, triggered_at FROM automation_buckets WHERE triggered_at IS NULL AND SUBSTR(bucket_key, 1, length(?1)) = ?1 ORDER BY window_end ASC",
        )
        .bind(key_prefix)
        .fetch_all(self.read_pool())
        .await
        .map_err(map_sqlx_err)?;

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
        let now_us = encode_ts(now);
        let end_us = encode_ts(window_end);
        let row = sqlx::query(
            r#"
            INSERT INTO automation_buckets (
                automation_id, bucket_key, count, window_start, window_end, triggered_at, last_event_id
            )
            VALUES (?1, ?2, 1, ?3, ?4, NULL, ?5)
            ON CONFLICT (automation_id, bucket_key) DO UPDATE SET
                count = CASE
                    WHEN excluded.last_event_id IS NOT NULL AND automation_buckets.last_event_id = excluded.last_event_id THEN automation_buckets.count
                    WHEN automation_buckets.window_end < excluded.window_start OR automation_buckets.triggered_at IS NOT NULL THEN 1
                    ELSE automation_buckets.count + 1
                END,
                window_start = CASE
                    WHEN excluded.last_event_id IS NOT NULL AND automation_buckets.last_event_id = excluded.last_event_id THEN automation_buckets.window_start
                    WHEN automation_buckets.window_end < excluded.window_start OR automation_buckets.triggered_at IS NOT NULL THEN excluded.window_start
                    ELSE automation_buckets.window_start
                END,
                window_end = CASE
                    WHEN excluded.last_event_id IS NOT NULL AND automation_buckets.last_event_id = excluded.last_event_id THEN automation_buckets.window_end
                    WHEN automation_buckets.window_end < excluded.window_start OR automation_buckets.triggered_at IS NOT NULL THEN excluded.window_end
                    ELSE automation_buckets.window_end
                END,
                triggered_at = CASE
                    WHEN excluded.last_event_id IS NOT NULL AND automation_buckets.last_event_id = excluded.last_event_id THEN automation_buckets.triggered_at
                    WHEN automation_buckets.window_end < excluded.window_start OR automation_buckets.triggered_at IS NOT NULL THEN NULL
                    ELSE automation_buckets.triggered_at
                END,
                last_event_id = CASE
                    WHEN excluded.last_event_id IS NOT NULL AND automation_buckets.last_event_id = excluded.last_event_id THEN automation_buckets.last_event_id
                    ELSE excluded.last_event_id
                END
            RETURNING automation_id, bucket_key, count, window_start, window_end, triggered_at
            "#,
        )
        .bind(encode_uuid(automation_id.into_uuid()))
        .bind(bucket_key)
        .bind(now_us)
        .bind(end_us)
        .bind(event_id)
        .fetch_one(self.write_pool())
        .await
        .map_err(map_sqlx_err)?;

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
        let mut tx = self.write_pool().begin().await.map_err(map_sqlx_err)?;
        let auto_id_str = encode_uuid(automation_id.into_uuid());
        let now_us = encode_ts(now);
        let end_us = encode_ts(window_end);
        if !claim_event(&mut tx, automation_id, event_id, now, dedup_retention_secs).await? {
            tx.commit().await.map_err(map_sqlx_err)?;
            return Ok(false);
        }

        let init_triggered = if threshold <= 1 { Some(now_us) } else { None };
        let row = sqlx::query(
            r#"
            INSERT INTO automation_buckets (
                automation_id, bucket_key, count, window_start, window_end, triggered_at, last_event_id
            )
            VALUES (?1, ?2, 1, ?3, ?4, ?5, ?6)
            ON CONFLICT (automation_id, bucket_key) DO UPDATE SET
                count = CASE
                    WHEN automation_buckets.window_end < excluded.window_start OR automation_buckets.triggered_at IS NOT NULL THEN 1
                    ELSE automation_buckets.count + 1
                END,
                window_start = CASE
                    WHEN automation_buckets.window_end < excluded.window_start OR automation_buckets.triggered_at IS NOT NULL THEN excluded.window_start
                    ELSE automation_buckets.window_start
                END,
                window_end = CASE
                    WHEN automation_buckets.window_end < excluded.window_start OR automation_buckets.triggered_at IS NOT NULL THEN excluded.window_end
                    ELSE automation_buckets.window_end
                END,
                triggered_at = CASE
                    WHEN (
                        CASE
                            WHEN automation_buckets.window_end < excluded.window_start OR automation_buckets.triggered_at IS NOT NULL THEN 1
                            ELSE automation_buckets.count + 1
                        END
                    ) >= ?7 THEN excluded.window_start
                    ELSE NULL
                END,
                last_event_id = excluded.last_event_id
            RETURNING triggered_at
            "#,
        )
        .bind(&auto_id_str)
        .bind(bucket_key)
        .bind(now_us)
        .bind(end_us)
        .bind(init_triggered)
        .bind(event_id)
        .bind(threshold.max(1))
        .fetch_one(&mut *tx)
        .await
        .map_err(map_sqlx_err)?;

        let triggered: Option<i64> = row.get("triggered_at");
        if triggered.is_some() {
            enqueue_actions(&mut tx, jobs).await?;
        }
        tx.commit().await.map_err(map_sqlx_err)?;
        Ok(triggered.is_some())
    }

    async fn claim_automation_event_once(
        &self,
        automation_id: AutomationId,
        event_id: &str,
        now: DateTime<Utc>,
        dedup_retention_secs: i64,
    ) -> Result<bool> {
        let mut tx = self.write_pool().begin().await.map_err(map_sqlx_err)?;
        let claimed =
            claim_event(&mut tx, automation_id, event_id, now, dedup_retention_secs).await?;
        tx.commit().await.map_err(map_sqlx_err)?;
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
        let mut tx = self.write_pool().begin().await.map_err(map_sqlx_err)?;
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
                    "DELETE FROM automation_buckets WHERE automation_id = ?1 AND bucket_key = ?2",
                )
                .bind(encode_uuid(automation_id.into_uuid()))
                .bind(bucket_key)
                .execute(&mut *tx)
                .await
                .map_err(map_sqlx_err)?;
            }
        }
        tx.commit().await.map_err(map_sqlx_err)?;
        Ok(claimed)
    }

    async fn delete_automation(&self, id: AutomationId) -> Result<bool> {
        let res = sqlx::query("DELETE FROM automations WHERE id = ?1")
            .bind(encode_uuid(id.into_uuid()))
            .execute(self.write_pool())
            .await
            .map_err(map_sqlx_err)?;
        Ok(res.rows_affected() > 0)
    }
}
