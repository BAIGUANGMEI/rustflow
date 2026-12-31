//! Time and capacity calculations shared by both lease repositories.

use chrono::{DateTime, Duration, Utc};
use rustflow_core::{AcquireLeaseRequest, MAX_LEASE_TTL_MS, Result, RustflowError};

pub(crate) fn initial_expiry(
    req: &AcquireLeaseRequest,
    now: DateTime<Utc>,
) -> Result<DateTime<Utc>> {
    if req.slots <= 0 {
        return Err(RustflowError::InvalidInput(
            "lease slots must be > 0".into(),
        ));
    }
    if !(1..=MAX_LEASE_TTL_MS).contains(&req.ttl_ms) {
        return Err(RustflowError::InvalidInput(format!(
            "lease ttl_ms must be within 1..={MAX_LEASE_TTL_MS}"
        )));
    }
    now.checked_add_signed(Duration::milliseconds(req.ttl_ms))
        .ok_or_else(|| RustflowError::InvalidInput("lease ttl_ms out of range".into()))
}

pub(crate) fn validate_renewal(new_expires_at: DateTime<Utc>, now: DateTime<Utc>) -> Result<()> {
    let allowed = Duration::milliseconds(1)..=Duration::milliseconds(MAX_LEASE_TTL_MS);
    if !allowed.contains(&(new_expires_at - now)) {
        return Err(RustflowError::InvalidInput(format!(
            "renewed lease expiry must be within 1..={MAX_LEASE_TTL_MS}ms from now"
        )));
    }
    Ok(())
}

pub(crate) fn decayed_slots(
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
