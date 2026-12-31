use std::collections::BTreeMap;

use async_trait::async_trait;
use chrono::{DateTime, Duration, Utc};
use rustflow_core::{
    AcquireLeaseOutcome, AcquireLeaseRequest, ConcurrencyLease, ConcurrencyLimit,
    ConcurrencyLimitId, LeaseId, Pagination, ReapLeasesSummary, Result, RustflowError,
    UpsertConcurrencyLimit, now_utc, truncate_micros,
};
use sqlx::Row;
use sqlx::postgres::PgRow;
use uuid::Uuid;

use super::{PostgresStorage, map_pg_err};
use crate::traits::LeaseRepo;

fn decayed_slots(
    decay_slots: f64,
    rate: f64,
    last_decay_at: Option<DateTime<Utc>>,
    updated_at: DateTime<Utc>,
    now: DateTime<Utc>,
) -> f64 {
    let anchor = last_decay_at.unwrap_or(updated_at);
    let elapsed_secs = (now - anchor).num_microseconds().unwrap_or(0).max(0) as f64 / 1_000_000.0;
    (decay_slots - elapsed_secs * rate).max(0.0)
}

fn row_to_limit(row: &PgRow) -> ConcurrencyLimit {
    let slot_decay_per_second: f64 = row.get("slot_decay_per_second");
    let updated_at: DateTime<Utc> = row.get("updated_at");
    let active_slots = if slot_decay_per_second > 0.0 {
        let decay_slots: f64 = row.get("decay_slots");
        let last_decay_at: Option<DateTime<Utc>> = row.get("last_decay_at");
        decayed_slots(
            decay_slots,
            slot_decay_per_second,
            last_decay_at,
            updated_at,
            now_utc(),
        )
        .ceil() as i64
    } else {
        row.get("active_slots")
    };

    ConcurrencyLimit {
        id: ConcurrencyLimitId::from_uuid(row.get::<Uuid, _>("id")),
        tag: row.get("tag"),
        max_slots: row.get("max_slots"),
        active_slots,
        slot_decay_per_second,
        active: row.get("active"),
        created_at: row.get::<DateTime<Utc>, _>("created_at"),
        updated_at,
    }
}

fn row_to_lease(row: &PgRow) -> ConcurrencyLease {
    ConcurrencyLease {
        id: LeaseId::from_uuid(row.get::<Uuid, _>("id")),
        limit_id: ConcurrencyLimitId::from_uuid(row.get::<Uuid, _>("limit_id")),
        holder_id: row.get("holder_id"),
        slots: row.get("slots"),
        acquired_at: row.get::<DateTime<Utc>, _>("acquired_at"),
        expires_at: row.get::<DateTime<Utc>, _>("expires_at"),
    }
}

#[async_trait]
impl LeaseRepo for PostgresStorage {
    async fn upsert_concurrency_limit(
        &self,
        cmd: UpsertConcurrencyLimit,
    ) -> Result<ConcurrencyLimit> {
        if cmd.max_slots < 0 {
            return Err(RustflowError::InvalidInput(
                "max_slots must be >= 0".to_string(),
            ));
        }
        if !cmd.slot_decay_per_second.is_finite() || cmd.slot_decay_per_second < 0.0 {
            return Err(RustflowError::InvalidInput(
                "slot_decay_per_second must be finite and >= 0".to_string(),
            ));
        }

        let now = truncate_micros(now_utc());
        let id = ConcurrencyLimitId::new().into_uuid();

        let mut tx = self.pool().begin().await.map_err(map_pg_err)?;
        // Ensure a row exists without raising unique_violation (23505) under concurrent first upserts.
        let inserted = sqlx::query(
            r#"
            INSERT INTO concurrency_limits (id, tag, max_slots, active_slots, slot_decay_per_second, decay_slots, last_decay_at, active, created_at, updated_at)
            VALUES ($1, $2, $3, 0, $4, 0.0, NULL, $5, $6, $6)
            ON CONFLICT (tag) DO NOTHING
            RETURNING id, tag, max_slots, active_slots, slot_decay_per_second, decay_slots, last_decay_at, active, created_at, updated_at
            "#,
        )
        .bind(id)
        .bind(&cmd.tag)
        .bind(cmd.max_slots)
        .bind(cmd.slot_decay_per_second)
        .bind(cmd.active)
        .bind(now)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_pg_err)?;

        let row = if let Some(inserted_row) = inserted {
            inserted_row
        } else {
            let existing = sqlx::query(
                "SELECT id, active_slots, slot_decay_per_second, decay_slots, last_decay_at, updated_at FROM concurrency_limits WHERE tag = $1 FOR UPDATE",
            )
            .bind(&cmd.tag)
            .fetch_one(&mut *tx)
            .await
            .map_err(map_pg_err)?;

            let existing_id: Uuid = existing.get("id");
            let old_active: i64 = existing.get("active_slots");
            let old_rate: f64 = existing.get("slot_decay_per_second");
            let old_decay_slots: f64 = existing.get("decay_slots");
            let old_updated_at: DateTime<Utc> = existing.get("updated_at");
            let old_last_decay_at: Option<DateTime<Utc>> = existing.get("last_decay_at");

            let (new_active, new_decay_slots, new_last_decay_at) = if old_rate > 0.0
                && cmd.slot_decay_per_second > 0.0
            {
                let eff = decayed_slots(
                    old_decay_slots,
                    old_rate,
                    old_last_decay_at,
                    old_updated_at,
                    now,
                );
                (eff.ceil() as i64, eff, Some(now))
            } else if old_rate > 0.0 && cmd.slot_decay_per_second <= 0.0 {
                let live_slots: i64 = sqlx::query_scalar(
                        "SELECT COALESCE(SUM(slots), 0)::bigint FROM concurrency_leases WHERE limit_id = $1",
                    )
                    .bind(existing_id)
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(map_pg_err)?;
                (live_slots, 0.0, None)
            } else if old_rate <= 0.0 && cmd.slot_decay_per_second > 0.0 {
                (old_active, old_active as f64, Some(now))
            } else {
                (old_active, 0.0, None)
            };

            sqlx::query(
                r#"
                UPDATE concurrency_limits
                SET max_slots = $1,
                    active_slots = $2,
                    slot_decay_per_second = $3,
                    decay_slots = $4,
                    last_decay_at = $5,
                    active = $6,
                    updated_at = $7
                WHERE id = $8
                RETURNING id, tag, max_slots, active_slots, slot_decay_per_second, decay_slots, last_decay_at, active, created_at, updated_at
                "#,
            )
            .bind(cmd.max_slots)
            .bind(new_active)
            .bind(cmd.slot_decay_per_second)
            .bind(new_decay_slots)
            .bind(new_last_decay_at)
            .bind(cmd.active)
            .bind(now)
            .bind(existing_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(map_pg_err)?
        };

        tx.commit().await.map_err(map_pg_err)?;
        Ok(row_to_limit(&row))
    }

    async fn get_concurrency_limit_by_tag(&self, tag: &str) -> Result<Option<ConcurrencyLimit>> {
        let row = sqlx::query(
            "SELECT id, tag, max_slots, active_slots, slot_decay_per_second, decay_slots, last_decay_at, active, created_at, updated_at FROM concurrency_limits WHERE tag = $1",
        )
        .bind(tag)
        .fetch_optional(self.pool())
        .await
        .map_err(map_pg_err)?;

        Ok(row.as_ref().map(row_to_limit))
    }

    async fn list_concurrency_limits(
        &self,
        pagination: Pagination,
    ) -> Result<Vec<ConcurrencyLimit>> {
        let rows = sqlx::query(
            "SELECT id, tag, max_slots, active_slots, slot_decay_per_second, decay_slots, last_decay_at, active, created_at, updated_at FROM concurrency_limits ORDER BY tag ASC LIMIT $1 OFFSET $2",
        )
        .bind(i64::from(pagination.limit))
        .bind(i64::from(pagination.offset))
        .fetch_all(self.pool())
        .await
        .map_err(map_pg_err)?;

        Ok(rows.iter().map(row_to_limit).collect())
    }

    async fn acquire_lease(
        &self,
        req: AcquireLeaseRequest,
        now: DateTime<Utc>,
    ) -> Result<AcquireLeaseOutcome> {
        if req.slots <= 0 {
            return Err(RustflowError::InvalidInput(
                "lease slots must be > 0".to_string(),
            ));
        }
        if req.ttl_ms <= 0 || req.ttl_ms > rustflow_core::MAX_LEASE_TTL_MS {
            return Err(RustflowError::InvalidInput(format!(
                "lease ttl_ms must be within 1..={}",
                rustflow_core::MAX_LEASE_TTL_MS
            )));
        }
        let expires_at_dt = Duration::try_milliseconds(req.ttl_ms)
            .and_then(|d| now.checked_add_signed(d))
            .ok_or_else(|| RustflowError::InvalidInput("lease ttl_ms out of range".to_string()))?;

        let mut tx = self.pool().begin().await.map_err(map_pg_err)?;

        let limit_row = sqlx::query(
            "SELECT id, max_slots, active_slots, slot_decay_per_second, decay_slots, last_decay_at, updated_at, active FROM concurrency_limits WHERE tag = $1 FOR UPDATE",
        )
        .bind(&req.tag)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_pg_err)?;

        let Some(limit_row) = limit_row else {
            tx.commit().await.map_err(map_pg_err)?;
            return Ok(AcquireLeaseOutcome::NotFound);
        };

        let active: bool = limit_row.get("active");
        if !active {
            tx.commit().await.map_err(map_pg_err)?;
            return Ok(AcquireLeaseOutcome::Inactive);
        }

        let limit_id: Uuid = limit_row.get("id");
        let max_slots: i64 = limit_row.get("max_slots");
        let active_slots: i64 = limit_row.get("active_slots");
        let decay_rate: f64 = limit_row.get("slot_decay_per_second");

        let next_decay_state = if decay_rate > 0.0 {
            let decay_slots: f64 = limit_row.get("decay_slots");
            let updated_at: DateTime<Utc> = limit_row.get("updated_at");
            let last_decay_at: Option<DateTime<Utc>> = limit_row.get("last_decay_at");
            let effective = decayed_slots(decay_slots, decay_rate, last_decay_at, updated_at, now);
            if effective + (req.slots as f64) > (max_slots as f64) + 1e-9 {
                tx.commit().await.map_err(map_pg_err)?;
                return Ok(AcquireLeaseOutcome::Exhausted {
                    active_slots: effective.ceil() as i64,
                    max_slots,
                });
            }
            let next_decay_at = last_decay_at.map_or(now, |prev| prev.max(now));
            Some((
                effective + (req.slots as f64),
                truncate_micros(next_decay_at),
            ))
        } else {
            if active_slots
                .checked_add(req.slots)
                .is_none_or(|sum| sum > max_slots)
            {
                tx.commit().await.map_err(map_pg_err)?;
                return Ok(AcquireLeaseOutcome::Exhausted {
                    active_slots,
                    max_slots,
                });
            }
            None
        };

        let lease_id = LeaseId::new().into_uuid();
        let acquired_at = truncate_micros(now);
        let expires_at = truncate_micros(expires_at_dt);

        let lease_row = sqlx::query(
            r#"
            INSERT INTO concurrency_leases (id, limit_id, holder_id, slots, acquired_at, expires_at)
            VALUES ($1, $2, $3, $4, $5, $6)
            RETURNING id, limit_id, holder_id, slots, acquired_at, expires_at
            "#,
        )
        .bind(lease_id)
        .bind(limit_id)
        .bind(&req.holder_id)
        .bind(req.slots)
        .bind(acquired_at)
        .bind(expires_at)
        .fetch_one(&mut *tx)
        .await
        .map_err(map_pg_err)?;

        if let Some((new_decay, next_decay_at)) = next_decay_state {
            sqlx::query(
                "UPDATE concurrency_limits SET active_slots = $1, decay_slots = $2, last_decay_at = $3, updated_at = $3 WHERE id = $4",
            )
            .bind(new_decay.ceil() as i64)
            .bind(new_decay)
            .bind(next_decay_at)
            .bind(limit_id)
            .execute(&mut *tx)
            .await
            .map_err(map_pg_err)?;
        } else {
            sqlx::query(
                "UPDATE concurrency_limits SET active_slots = active_slots + $1, updated_at = $2 WHERE id = $3",
            )
            .bind(req.slots)
            .bind(acquired_at)
            .bind(limit_id)
            .execute(&mut *tx)
            .await
            .map_err(map_pg_err)?;
        }

        tx.commit().await.map_err(map_pg_err)?;
        Ok(AcquireLeaseOutcome::Acquired(row_to_lease(&lease_row)))
    }

    async fn renew_lease(
        &self,
        lease_id: LeaseId,
        new_expires_at: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<ConcurrencyLease> {
        let ttl_ms = (new_expires_at - now).num_milliseconds();
        if new_expires_at <= now || ttl_ms > rustflow_core::MAX_LEASE_TTL_MS {
            return Err(RustflowError::InvalidInput(format!(
                "renewed lease expiry must be within 1..={}ms from now",
                rustflow_core::MAX_LEASE_TTL_MS
            )));
        }
        let mut tx = self.pool().begin().await.map_err(map_pg_err)?;
        let id = lease_id.into_uuid();
        let now_ts = truncate_micros(now);
        let new_expires_ts = truncate_micros(new_expires_at);

        let existing =
            sqlx::query("SELECT expires_at FROM concurrency_leases WHERE id = $1 FOR UPDATE")
                .bind(id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(map_pg_err)?;

        let Some(existing) = existing else {
            return Err(RustflowError::NotFound {
                entity: "concurrency_lease",
                id: lease_id.to_string(),
            });
        };

        let current_expires: DateTime<Utc> = existing.get("expires_at");
        if current_expires <= now_ts {
            return Err(RustflowError::Conflict(format!(
                "concurrency lease {lease_id} has already expired"
            )));
        }

        let updated = sqlx::query(
            r#"
            UPDATE concurrency_leases
            SET expires_at = $1
            WHERE id = $2 AND expires_at > $3
            RETURNING id, limit_id, holder_id, slots, acquired_at, expires_at
            "#,
        )
        .bind(new_expires_ts)
        .bind(id)
        .bind(now_ts)
        .fetch_optional(&mut *tx)
        .await
        .map_err(map_pg_err)?;

        let Some(updated) = updated else {
            return Err(RustflowError::Conflict(format!(
                "concurrency lease {lease_id} expired during renewal"
            )));
        };

        tx.commit().await.map_err(map_pg_err)?;
        Ok(row_to_lease(&updated))
    }

    async fn release_lease(&self, lease_id: LeaseId) -> Result<bool> {
        let mut tx = self.pool().begin().await.map_err(map_pg_err)?;

        let deleted =
            sqlx::query("DELETE FROM concurrency_leases WHERE id = $1 RETURNING limit_id, slots")
                .bind(lease_id.into_uuid())
                .fetch_optional(&mut *tx)
                .await
                .map_err(map_pg_err)?;

        let Some(deleted) = deleted else {
            tx.commit().await.map_err(map_pg_err)?;
            return Ok(false);
        };

        let limit_id: Uuid = deleted.get("limit_id");
        let slots: i64 = deleted.get("slots");
        let now = now_utc();

        sqlx::query(
            "UPDATE concurrency_limits SET active_slots = GREATEST(0, active_slots - $1), updated_at = $2 WHERE id = $3 AND slot_decay_per_second <= 0.0",
        )
        .bind(slots)
        .bind(now)
        .bind(limit_id)
        .execute(&mut *tx)
        .await
        .map_err(map_pg_err)?;

        tx.commit().await.map_err(map_pg_err)?;
        Ok(true)
    }

    async fn reap_expired_leases(&self, now: DateTime<Utc>) -> Result<ReapLeasesSummary> {
        let mut tx = self.pool().begin().await.map_err(map_pg_err)?;
        let now_ts = truncate_micros(now);

        let deleted_rows = sqlx::query(
            "DELETE FROM concurrency_leases WHERE expires_at <= $1 RETURNING limit_id, slots",
        )
        .bind(now_ts)
        .fetch_all(&mut *tx)
        .await
        .map_err(map_pg_err)?;

        let mut released_by_limit: BTreeMap<Uuid, i64> = BTreeMap::new();
        let mut total_released: i64 = 0;

        for row in &deleted_rows {
            let limit_id: Uuid = row.get("limit_id");
            let slots: i64 = row.get("slots");
            *released_by_limit.entry(limit_id).or_insert(0) += slots;
        }

        for (limit_id, slots) in released_by_limit {
            let res = sqlx::query(
                "UPDATE concurrency_limits SET active_slots = GREATEST(0, active_slots - $1), updated_at = $2 WHERE id = $3 AND slot_decay_per_second <= 0.0",
            )
            .bind(slots)
            .bind(now_ts)
            .bind(limit_id)
            .execute(&mut *tx)
            .await
            .map_err(map_pg_err)?;
            if res.rows_affected() > 0 {
                total_released += slots;
            }
        }

        tx.commit().await.map_err(map_pg_err)?;
        Ok(ReapLeasesSummary {
            reaped_leases: deleted_rows.len() as u64,
            released_slots: total_released,
        })
    }
}
