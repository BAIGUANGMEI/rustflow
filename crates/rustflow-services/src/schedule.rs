//! Pure schedule occurrence evaluation for Cron, Interval, and RFC 5545 RRule schedules.

use std::str::FromStr;

use chrono::{DateTime, Duration, TimeZone, Utc};
use chrono_tz::Tz;
use croner::Cron;
use rrule::{RRuleSet, Tz as RRuleTz};
use rustflow_core::{Result, RustflowError, Schedule, truncate_micros};

/// Computes upcoming UTC occurrences in `[from_inclusive, until_inclusive]`,
/// truncated to microsecond precision, capped at `max_runs`.
pub fn upcoming_occurrences(
    schedule: &Schedule,
    from_inclusive: DateTime<Utc>,
    until_inclusive: DateTime<Utc>,
    max_runs: usize,
) -> Result<Vec<DateTime<Utc>>> {
    upcoming_occurrences_anchored(schedule, from_inclusive, until_inclusive, max_runs, None)
}

/// Computes upcoming UTC occurrences using `default_anchor` when a schedule omits an explicit
/// anchor (`Interval::anchor_time` or `DTSTART` in `RRule`).
pub fn upcoming_occurrences_anchored(
    schedule: &Schedule,
    from_inclusive: DateTime<Utc>,
    until_inclusive: DateTime<Utc>,
    max_runs: usize,
    default_anchor: Option<DateTime<Utc>>,
) -> Result<Vec<DateTime<Utc>>> {
    if max_runs == 0 || from_inclusive > until_inclusive {
        return Ok(Vec::new());
    }

    let from_utc = truncate_micros(from_inclusive);
    let until_utc = truncate_micros(until_inclusive);

    match schedule {
        Schedule::Cron {
            expression,
            timezone,
        } => evaluate_cron(expression, timezone, from_utc, until_utc, max_runs),
        Schedule::Interval {
            seconds,
            anchor_time,
        } => evaluate_interval(
            *seconds,
            *anchor_time,
            default_anchor,
            from_utc,
            until_utc,
            max_runs,
        ),
        Schedule::RRule { rrule, timezone } => evaluate_rrule(
            rrule,
            timezone,
            default_anchor,
            from_utc,
            until_utc,
            max_runs,
        ),
    }
}

fn parse_tz(timezone: &str) -> Result<Tz> {
    Tz::from_str(timezone)
        .map_err(|err| RustflowError::InvalidInput(format!("invalid timezone `{timezone}`: {err}")))
}

fn evaluate_cron(
    expression: &str,
    timezone: &str,
    from_utc: DateTime<Utc>,
    until_utc: DateTime<Utc>,
    max_runs: usize,
) -> Result<Vec<DateTime<Utc>>> {
    let tz = parse_tz(timezone)?;
    let cron = Cron::from_str(expression).map_err(|err| {
        RustflowError::InvalidInput(format!("invalid cron expression `{expression}`: {err}"))
    })?;

    let mut results = Vec::new();
    let mut cursor = from_utc.with_timezone(&tz);
    let mut inclusive = true;

    while results.len() < max_runs {
        let next = match cron.find_next_occurrence(&cursor, inclusive) {
            Ok(dt) => dt,
            Err(_) => break,
        };
        let next_utc = truncate_micros(next.with_timezone(&Utc));
        if next_utc > until_utc {
            break;
        }
        results.push(next_utc);
        cursor = next;
        inclusive = false;
    }

    Ok(results)
}

fn evaluate_interval(
    seconds: u64,
    anchor_time: Option<DateTime<Utc>>,
    default_anchor: Option<DateTime<Utc>>,
    from_utc: DateTime<Utc>,
    until_utc: DateTime<Utc>,
    max_runs: usize,
) -> Result<Vec<DateTime<Utc>>> {
    if seconds == 0 {
        return Err(RustflowError::InvalidInput(
            "interval schedule seconds must be > 0".to_string(),
        ));
    }
    let step_secs = i64::try_from(seconds).map_err(|_| {
        RustflowError::InvalidInput(format!("interval seconds overflow: {seconds}"))
    })?;
    let step_us = step_secs.checked_mul(1_000_000).ok_or_else(|| {
        RustflowError::InvalidInput(format!("interval seconds overflow in micros: {seconds}"))
    })?;
    let step = Duration::try_seconds(step_secs).ok_or_else(|| {
        RustflowError::InvalidInput(format!("interval seconds out of range: {seconds}"))
    })?;

    let anchor = truncate_micros(anchor_time.or(default_anchor).unwrap_or(from_utc));
    let mut current = if anchor >= from_utc {
        anchor
    } else {
        let delta_us =
            i128::from(from_utc.timestamp_micros()) - i128::from(anchor.timestamp_micros());
        let step_us_i128 = i128::from(step_us);
        let steps_i128 = (delta_us + step_us_i128 - 1) / step_us_i128;
        let offset_secs = i64::try_from(steps_i128)
            .ok()
            .and_then(|s| s.checked_mul(step_secs))
            .ok_or_else(|| {
                RustflowError::InvalidInput("interval anchor alignment overflow".to_string())
            })?;
        let offset_dur = match Duration::try_seconds(offset_secs) {
            Some(d) => d,
            None => return Ok(Vec::new()),
        };
        let Some(aligned) = anchor.checked_add_signed(offset_dur) else {
            return Ok(Vec::new());
        };
        aligned
    };

    let mut results = Vec::new();
    while results.len() < max_runs && current <= until_utc {
        results.push(truncate_micros(current));
        let Some(next) = current.checked_add_signed(step) else {
            break;
        };
        current = next;
    }
    Ok(results)
}

fn evaluate_rrule(
    rrule_expr: &str,
    timezone: &str,
    default_anchor: Option<DateTime<Utc>>,
    from_utc: DateTime<Utc>,
    until_utc: DateTime<Utc>,
    max_runs: usize,
) -> Result<Vec<DateTime<Utc>>> {
    let tz = parse_tz(timezone)?;
    let rrule_tz = RRuleTz::Tz(tz);

    let full_spec = if rrule_expr.contains("DTSTART") {
        rrule_expr.to_string()
    } else {
        let anchor_utc = if let Some(anchor) = default_anchor {
            truncate_micros(anchor)
        } else if from_utc.timestamp_subsec_nanos() > 0 {
            let secs = from_utc.timestamp();
            DateTime::from_timestamp(secs.saturating_add(1), 0).unwrap_or(from_utc)
        } else {
            from_utc
        };
        let start_local = anchor_utc.with_timezone(&tz);
        let dtstart = start_local.format("%Y%m%dT%H%M%S");
        let normalized = rrule_expr.strip_prefix("RRULE:").unwrap_or(rrule_expr);
        format!("DTSTART;TZID={timezone}:{dtstart}\nRRULE:{normalized}")
    };

    let rrule_set = RRuleSet::from_str(&full_spec).map_err(|err| {
        RustflowError::InvalidInput(format!("invalid RRULE `{rrule_expr}`: {err}"))
    })?;

    let after_dt = rrule_tz.from_utc_datetime(&from_utc.naive_utc());
    let before_dt = rrule_tz.from_utc_datetime(&until_utc.naive_utc());
    let limit = u16::try_from(max_runs).unwrap_or(u16::MAX);

    let evaluated = rrule_set.after(after_dt).before(before_dt).all(limit);
    let results = evaluated
        .dates
        .into_iter()
        .map(|dt| truncate_micros(dt.with_timezone(&Utc)))
        .collect();
    Ok(results)
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;

    #[test]
    fn cron_utc_and_timezone_occurrences() {
        let start = Utc.with_ymd_and_hms(2026, 12, 30, 0, 0, 0).unwrap();
        let end = Utc.with_ymd_and_hms(2026, 12, 30, 3, 0, 0).unwrap();
        let sched = Schedule::Cron {
            expression: "0 * * * *".to_string(),
            timezone: "UTC".to_string(),
        };
        let occ = upcoming_occurrences(&sched, start, end, 10).expect("cron utc");
        assert_eq!(occ.len(), 4);
        assert_eq!(occ[0], start);
        assert_eq!(occ[3], end);

        // 09:00 Asia/Shanghai == 01:00 UTC.
        let tz_sched = Schedule::Cron {
            expression: "0 9 * * *".to_string(),
            timezone: "Asia/Shanghai".to_string(),
        };
        let tz_occ = upcoming_occurrences(&tz_sched, start, end, 5).expect("cron shanghai");
        assert_eq!(
            tz_occ,
            vec![Utc.with_ymd_and_hms(2026, 12, 30, 1, 0, 0).unwrap()]
        );
    }

    #[test]
    fn interval_aligns_to_anchor_and_rejects_zero() {
        let anchor = Utc.with_ymd_and_hms(2026, 12, 30, 0, 0, 0).unwrap();
        let from = Utc.with_ymd_and_hms(2026, 12, 30, 0, 10, 15).unwrap();
        let until = Utc.with_ymd_and_hms(2026, 12, 30, 0, 25, 0).unwrap();
        let sched = Schedule::Interval {
            seconds: 300,
            anchor_time: Some(anchor),
        };
        let occ = upcoming_occurrences(&sched, from, until, 10).expect("interval");
        assert_eq!(
            occ,
            vec![
                Utc.with_ymd_and_hms(2026, 12, 30, 0, 15, 0).unwrap(),
                Utc.with_ymd_and_hms(2026, 12, 30, 0, 20, 0).unwrap(),
                Utc.with_ymd_and_hms(2026, 12, 30, 0, 25, 0).unwrap(),
            ]
        );

        let zero = Schedule::Interval {
            seconds: 0,
            anchor_time: None,
        };
        assert!(upcoming_occurrences(&zero, from, until, 5).is_err());
    }

    #[test]
    fn rrule_generates_bounded_occurrences() {
        let start = Utc.with_ymd_and_hms(2026, 12, 30, 0, 0, 0).unwrap();
        let until = Utc.with_ymd_and_hms(2027, 1, 5, 0, 0, 0).unwrap();
        let sched = Schedule::RRule {
            rrule: "FREQ=DAILY;COUNT=4".to_string(),
            timezone: "UTC".to_string(),
        };
        let occ = upcoming_occurrences(&sched, start, until, 10).expect("rrule");
        assert_eq!(occ.len(), 4);
        assert_eq!(occ[0], start);
        assert_eq!(occ[3], Utc.with_ymd_and_hms(2027, 1, 2, 0, 0, 0).unwrap());
    }

    #[test]
    fn invalid_expression_and_timezone_are_rejected() {
        let now = Utc.with_ymd_and_hms(2026, 12, 30, 0, 0, 0).unwrap();
        let bad_tz = Schedule::Cron {
            expression: "* * * * *".to_string(),
            timezone: "Mars/Olympus".to_string(),
        };
        assert!(upcoming_occurrences(&bad_tz, now, now + Duration::hours(1), 5).is_err());

        let bad_cron = Schedule::Cron {
            expression: "not a cron".to_string(),
            timezone: "UTC".to_string(),
        };
        assert!(upcoming_occurrences(&bad_cron, now, now + Duration::hours(1), 5).is_err());
    }

    #[test]
    fn interval_without_anchor_stays_stable_with_default_anchor() {
        let anchor = Utc.with_ymd_and_hms(2026, 12, 30, 6, 0, 0).unwrap();
        let sched = Schedule::Interval {
            seconds: 3600,
            anchor_time: None,
        };

        for offset_secs in [1_i64, 6, 11] {
            let from = anchor + Duration::seconds(offset_secs);
            let occ = upcoming_occurrences_anchored(
                &sched,
                from,
                from + Duration::seconds(60),
                10,
                Some(anchor),
            )
            .expect("interval early window");
            assert!(
                occ.is_empty(),
                "expected no occurrences at +{offset_secs}s, got {occ:?}"
            );
        }

        let expected = vec![anchor + Duration::seconds(3600)];
        let near_a = upcoming_occurrences_anchored(
            &sched,
            anchor + Duration::seconds(3570),
            anchor + Duration::seconds(3630),
            10,
            Some(anchor),
        )
        .expect("interval window a");
        let near_b = upcoming_occurrences_anchored(
            &sched,
            anchor + Duration::seconds(3575),
            anchor + Duration::seconds(3635),
            10,
            Some(anchor),
        )
        .expect("interval window b");
        assert_eq!(near_a, expected);
        assert_eq!(near_b, expected);
    }

    #[test]
    fn rrule_without_dtstart_stays_stable_with_default_anchor() {
        let anchor = Utc.with_ymd_and_hms(2026, 12, 30, 6, 0, 0).unwrap();
        let sched = Schedule::RRule {
            rrule: "FREQ=HOURLY".to_string(),
            timezone: "UTC".to_string(),
        };

        for offset_secs in [1_i64, 6, 11] {
            let from = anchor + Duration::seconds(offset_secs);
            let occ = upcoming_occurrences_anchored(
                &sched,
                from,
                from + Duration::seconds(60),
                10,
                Some(anchor),
            )
            .expect("rrule early window");
            assert!(
                occ.is_empty(),
                "expected no occurrences at +{offset_secs}s, got {occ:?}"
            );
        }

        let expected = vec![anchor + Duration::seconds(3600)];
        let near_a = upcoming_occurrences_anchored(
            &sched,
            anchor + Duration::seconds(3570),
            anchor + Duration::seconds(3630),
            10,
            Some(anchor),
        )
        .expect("rrule window a");
        let near_b = upcoming_occurrences_anchored(
            &sched,
            anchor + Duration::seconds(3575),
            anchor + Duration::seconds(3635),
            10,
            Some(anchor),
        )
        .expect("rrule window b");
        assert_eq!(near_a, expected);
        assert_eq!(near_b, expected);
    }

    #[test]
    fn interval_handles_extreme_seconds_without_panicking() {
        let anchor = Utc.with_ymd_and_hms(2026, 12, 30, 0, 0, 0).unwrap();
        let from = anchor + Duration::seconds(10);
        let until = Utc.with_ymd_and_hms(2030, 1, 1, 0, 0, 0).unwrap();

        for seconds in [u64::MAX, i64::MAX as u64] {
            let sched = Schedule::Interval {
                seconds,
                anchor_time: Some(anchor),
            };
            assert!(upcoming_occurrences(&sched, from, until, 5).is_err());
        }

        let large_align = Schedule::Interval {
            seconds: 9_223_372_036_854,
            anchor_time: Some(anchor),
        };
        let res = upcoming_occurrences(&large_align, from, until, 5).expect("no overflow panic");
        assert!(res.is_empty());

        let exact_anchor = Schedule::Interval {
            seconds: 9_000_000_000_000,
            anchor_time: Some(anchor),
        };
        let occ = upcoming_occurrences(&exact_anchor, anchor, until, 2).expect("no loop panic");
        assert_eq!(occ, vec![anchor]);
    }

    #[test]
    fn rrule_with_subsecond_from_keeps_first_occurrence() {
        let from = DateTime::from_timestamp(1_767_052_800, 500_000_000).unwrap();
        let until = from + Duration::days(10);
        let sched = Schedule::RRule {
            rrule: "FREQ=DAILY;COUNT=4".to_string(),
            timezone: "UTC".to_string(),
        };
        let occ = upcoming_occurrences(&sched, from, until, 10).expect("rrule subsecond");
        assert_eq!(occ.len(), 4);
        assert!(occ.iter().all(|ts| *ts >= from));
    }
}
