//! Time normalization helpers guaranteeing identical microsecond fidelity
//! across SQLite (`INTEGER` epoch microseconds) and PostgreSQL (`TIMESTAMPTZ`).

use chrono::{DateTime, Utc};

/// Returns the current UTC timestamp truncated to microsecond precision.
#[must_use]
pub fn now_utc() -> DateTime<Utc> {
    truncate_micros(Utc::now())
}

/// Truncates a UTC timestamp to microsecond precision.
#[must_use]
pub fn truncate_micros(dt: DateTime<Utc>) -> DateTime<Utc> {
    let micros = dt.timestamp_micros();
    DateTime::from_timestamp_micros(micros).unwrap_or(dt)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn truncate_micros_drops_sub_microsecond_nanos() {
        let raw = DateTime::from_timestamp(1_735_516_800, 123_456_789).expect("valid ts");
        let truncated = truncate_micros(raw);
        assert_eq!(truncated.timestamp_subsec_nanos(), 123_456_000);
        assert_eq!(truncated.timestamp_micros(), raw.timestamp_micros());
    }
}
