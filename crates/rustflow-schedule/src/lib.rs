//! Shared, I/O-free occurrence evaluation for Cron, Interval, and RFC 5545 RRule schedules.

use std::str::FromStr;

use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use croner::Cron;
use rrule::{Frequency, RRule, RRuleSet};
use rustflow_core::{Result, RustflowError, Schedule, truncate_micros};

const MAX_RRULE_SCAN_STEPS: usize = 50_000;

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
        } => Ok(fixed_occurrences(
            anchor_time.or(default_anchor).unwrap_or(from_utc),
            interval_micros(*seconds)?,
            from_utc,
            until_utc,
            None,
        )
        .take(max_runs)
        .collect()),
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

/// Computes the latest UTC occurrence in `[from_inclusive, until_inclusive]` without truncating
/// long outages to a small forward scan cap.
pub fn latest_occurrence_anchored(
    schedule: &Schedule,
    from_inclusive: DateTime<Utc>,
    until_inclusive: DateTime<Utc>,
    default_anchor: Option<DateTime<Utc>>,
) -> Result<Option<DateTime<Utc>>> {
    if from_inclusive > until_inclusive {
        return Ok(None);
    }

    let from_utc = truncate_micros(from_inclusive);
    let until_utc = truncate_micros(until_inclusive);

    match schedule {
        Schedule::Interval {
            seconds,
            anchor_time,
        } => Ok(fixed_occurrences(
            anchor_time.or(default_anchor).unwrap_or(from_utc),
            interval_micros(*seconds)?,
            from_utc,
            until_utc,
            None,
        )
        .next_back()),
        Schedule::Cron {
            expression,
            timezone,
        } => {
            let (cron, tz) = parse_cron(expression, timezone)?;
            let until_local = until_utc.with_timezone(&tz);
            match cron.find_previous_occurrence(&until_local, true) {
                Ok(dt) => {
                    let candidate = truncate_micros(dt.with_timezone(&Utc));
                    Ok((candidate >= from_utc && candidate <= until_utc).then_some(candidate))
                }
                Err(_) => Ok(None),
            }
        }
        Schedule::RRule { rrule, timezone } => {
            let rrule_set = build_rrule_set(rrule, timezone, default_anchor, from_utc)?.limit();
            if let Some(mut slots) = fixed_rrule_occurrences(&rrule_set, from_utc, until_utc) {
                return Ok(slots.next_back());
            }
            let mut steps = 0usize;
            let mut latest: Option<DateTime<Utc>> = None;
            for dt in &rrule_set {
                steps += 1;
                if steps > MAX_RRULE_SCAN_STEPS {
                    return Err(rrule_scan_limit());
                }
                let ts = truncate_micros(dt.with_timezone(&Utc));
                if ts > until_utc {
                    break;
                }
                if ts >= from_utc {
                    latest = Some(latest.map_or(ts, |cur| cur.max(ts)));
                }
            }
            Ok(latest)
        }
    }
}

/// Parse a schedule without enumerating occurrences. Use the deployment's
/// creation time as the default anchor, just as the scheduler does.
pub fn validate_schedule(schedule: &Schedule, default_anchor: DateTime<Utc>) -> Result<()> {
    match schedule {
        Schedule::Interval { seconds, .. } => interval_micros(*seconds).map(|_| ()),
        Schedule::Cron {
            expression,
            timezone,
        } => parse_cron(expression, timezone).map(|_| ()),
        Schedule::RRule { rrule, timezone } => {
            build_rrule_set(rrule, timezone, Some(default_anchor), default_anchor).map(|_| ())
        }
    }
}

fn interval_micros(seconds: u64) -> Result<i64> {
    if seconds == 0 {
        return Err(RustflowError::InvalidInput(
            "interval schedule seconds must be > 0".to_string(),
        ));
    }
    i64::try_from(seconds)
        .ok()
        .and_then(|n| n.checked_mul(1_000_000))
        .ok_or_else(|| {
            RustflowError::InvalidInput(format!("interval seconds overflow in micros: {seconds}"))
        })
}

fn parse_cron(expression: &str, timezone: &str) -> Result<(Cron, Tz)> {
    let tz = parse_tz(timezone)?;
    let cron = Cron::from_str(expression).map_err(|err| {
        RustflowError::InvalidInput(format!("invalid cron expression `{expression}`: {err}"))
    })?;
    Ok((cron, tz))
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
    let (cron, tz) = parse_cron(expression, timezone)?;

    let mut results = Vec::new();
    let mut cursor = from_utc.with_timezone(&tz);
    let mut inclusive = true;

    while results.len() < max_runs {
        let next = match cron.find_next_occurrence(&cursor, inclusive) {
            Ok(dt) => dt,
            Err(_) => break,
        };
        let next_utc = truncate_micros(next.with_timezone(&Utc));
        if next_utc < from_utc {
            cursor = next;
            inclusive = false;
            continue;
        }
        if next_utc > until_utc {
            break;
        }
        results.push(next_utc);
        cursor = next;
        inclusive = false;
    }

    Ok(results)
}

/// Index directly into the inclusive window. A signed 128-bit difference
/// fits even when the two timestamp endpoints span more than i64 microseconds.
fn fixed_occurrences(
    anchor: DateTime<Utc>,
    step_us: i64,
    from: DateTime<Utc>,
    until: DateTime<Utc>,
    count: Option<u32>,
) -> impl DoubleEndedIterator<Item = DateTime<Utc>> {
    let origin = i128::from(anchor.timestamp_micros());
    let step = i128::from(step_us);
    let offset = (i128::from(from.timestamp_micros()) - origin).max(0);
    let first = (offset + step - 1) / step;
    let mut last = (i128::from(until.timestamp_micros()) - origin).div_euclid(step);
    if let Some(n) = count {
        last = last.min(i128::from(n) - 1);
    }
    (first..=last).filter_map(move |index| {
        i64::try_from(origin + index * step)
            .ok()
            .and_then(DateTime::from_timestamp_micros)
    })
}

fn build_rrule_set(
    rrule_expr: &str,
    timezone: &str,
    default_anchor: Option<DateTime<Utc>>,
    from_utc: DateTime<Utc>,
) -> Result<RRuleSet> {
    let tz = parse_tz(timezone)?;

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

    let set = RRuleSet::from_str(&full_spec).map_err(|err| {
        RustflowError::InvalidInput(format!("invalid RRULE `{rrule_expr}`: {err}"))
    })?;
    if set.get_rrule().is_empty() && set.get_rdate().is_empty() {
        return Err(RustflowError::InvalidInput(
            "RRULE needs a recurrence or explicit dates".into(),
        ));
    }
    if set
        .get_rrule()
        .iter()
        .chain(set.get_exrule())
        .any(|rule| rule.get_interval() == 0 || rule.get_count() == Some(0))
    {
        return Err(RustflowError::InvalidInput(
            "RRULE INTERVAL and COUNT must be positive".into(),
        ));
    }
    Ok(set)
}

/// Seek without scanning the age of a deployment. Only use arithmetic when
/// the validated rule equals a plain fixed cadence, including all implicit
/// DTSTART defaults. Calendar filters, extra dates and DST stay with rrule.
fn fixed_rrule_occurrences(
    set: &RRuleSet,
    from: DateTime<Utc>,
    until: DateTime<Utc>,
) -> Option<impl DoubleEndedIterator<Item = DateTime<Utc>>> {
    let [rule] = set.get_rrule().as_slice() else {
        return None;
    };
    let start = *set.get_dt_start();
    let tz = start.timezone();
    let zone = tz.name();
    if !(matches!(zone, "UTC" | "GMT") || zone.starts_with("Etc/"))
        || !set.get_exrule().is_empty()
        || !set.get_rdate().is_empty()
        || !set.get_exdate().is_empty()
    {
        return None;
    }
    let unit = match rule.get_freq() {
        Frequency::Secondly => 1,
        Frequency::Minutely => 60,
        Frequency::Hourly => 3600,
        Frequency::Daily => 86_400,
        Frequency::Weekly => 604_800,
        Frequency::Monthly | Frequency::Yearly => return None,
    };
    let mut plain = RRule::new(rule.get_freq())
        .interval(rule.get_interval())
        .week_start(rule.get_week_start());
    if let Some(n) = rule.get_count() {
        plain = plain.count(n);
    }
    let mut end = until;
    if let Some(&limit) = rule.get_until() {
        plain = plain.until(limit);
        end = end.min(limit.with_timezone(&Utc));
    }
    if &plain.validate(start).ok()? != rule {
        return None;
    }
    let step_us = unit * i64::from(rule.get_interval()) * 1_000_000;
    Some(fixed_occurrences(
        start.with_timezone(&Utc),
        step_us,
        from,
        end,
        rule.get_count(),
    ))
}

fn rrule_scan_limit() -> RustflowError {
    RustflowError::InvalidInput(format!(
        "rrule evaluation exceeded maximum scan steps ({MAX_RRULE_SCAN_STEPS})"
    ))
}

fn evaluate_rrule(
    rrule_expr: &str,
    timezone: &str,
    default_anchor: Option<DateTime<Utc>>,
    from_utc: DateTime<Utc>,
    until_utc: DateTime<Utc>,
    max_runs: usize,
) -> Result<Vec<DateTime<Utc>>> {
    let rrule_set = build_rrule_set(rrule_expr, timezone, default_anchor, from_utc)?.limit();
    if let Some(slots) = fixed_rrule_occurrences(&rrule_set, from_utc, until_utc) {
        let results: Vec<_> = slots.take(max_runs.min(MAX_RRULE_SCAN_STEPS + 1)).collect();
        if results.len() > MAX_RRULE_SCAN_STEPS {
            return Err(rrule_scan_limit());
        }
        return Ok(results);
    }
    let mut steps = 0usize;
    let mut results = Vec::new();
    for dt in &rrule_set {
        steps += 1;
        if steps > MAX_RRULE_SCAN_STEPS {
            return Err(rrule_scan_limit());
        }
        let ts = truncate_micros(dt.with_timezone(&Utc));
        if ts > until_utc {
            break;
        }
        if ts >= from_utc {
            results.push(ts);
            if results.len() >= max_runs {
                break;
            }
        }
    }
    Ok(results)
}

#[cfg(test)]
mod tests {
    use chrono::{Duration, TimeZone};

    use super::*;

    #[test]
    fn validation_matches_evaluation_for_bad_schedule_definitions() {
        let anchor = Utc.with_ymd_and_hms(2026, 12, 30, 0, 0, 0).unwrap();
        let mut invalid = vec![
            Schedule::Cron {
                expression: "bad".into(),
                timezone: "UTC".into(),
            },
            Schedule::Cron {
                expression: "0 9 * * *".into(),
                timezone: "No/Such".into(),
            },
            Schedule::Interval {
                seconds: 0,
                anchor_time: None,
            },
            Schedule::Interval {
                seconds: u64::MAX,
                anchor_time: None,
            },
        ];
        for rule in [
            "FREQ=UNKNOWN",
            "FREQ=DAILY;COUNT=0",
            "FREQ=MINUTELY;INTERVAL=0",
            "DTSTART:20260101T000000Z",
        ] {
            invalid.push(Schedule::RRule {
                rrule: rule.into(),
                timezone: "UTC".into(),
            });
        }
        for s in invalid {
            assert!(validate_schedule(&s, anchor).is_err(), "{s:?}");
            assert!(
                upcoming_occurrences(&s, anchor, anchor, 1).is_err(),
                "{s:?}"
            );
            assert!(
                latest_occurrence_anchored(&s, anchor, anchor, Some(anchor)).is_err(),
                "{s:?}"
            );
        }
    }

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
    fn interval_windows_agree_across_the_epoch_and_at_subsecond_boundaries() {
        let anchor = DateTime::from_timestamp_micros(-1_250_000).unwrap();
        let schedule = Schedule::Interval {
            seconds: 2,
            anchor_time: Some(anchor),
        };
        for start_us in [
            -4_000_000, -1_250_000, -1_249_999, 0, 750_000, 750_001, 9_000_000,
        ] {
            for width in [0, 1, 1_999_999, 2_000_000, 6_000_000] {
                let from = DateTime::from_timestamp_micros(start_us).unwrap();
                let until = from + Duration::microseconds(width);
                let expected: Vec<_> = (0..10)
                    .map(|k| anchor + Duration::seconds(k * 2))
                    .filter(|dt| (from..=until).contains(dt))
                    .collect();
                assert_eq!(
                    upcoming_occurrences(&schedule, from, until, 10).unwrap(),
                    expected
                );
                assert_eq!(
                    latest_occurrence_anchored(&schedule, from, until, None).unwrap(),
                    expected.last().copied()
                );
            }
        }
        // The full range is too wide for an i64 microsecond subtraction.
        let start = DateTime::<Utc>::MIN_UTC;
        let end = truncate_micros(DateTime::<Utc>::MAX_UTC);
        let from = end - Duration::seconds(2);
        let sched = Schedule::Interval {
            seconds: 1,
            anchor_time: Some(start),
        };
        let slots = upcoming_occurrences(&sched, from, end, 5).unwrap();
        assert_eq!(slots.len(), 2);
        assert_eq!(
            latest_occurrence_anchored(&sched, from, end, None).unwrap(),
            slots.last().copied()
        );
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

    #[test]
    fn cron_with_subsecond_from_skips_past_minute() {
        let from =
            Utc.with_ymd_and_hms(2026, 12, 30, 12, 0, 0).unwrap() + Duration::microseconds(250_000);
        let until = Utc.with_ymd_and_hms(2026, 12, 30, 12, 3, 0).unwrap();
        let sched = Schedule::Cron {
            expression: "* * * * *".to_string(),
            timezone: "UTC".to_string(),
        };
        let occ = upcoming_occurrences(&sched, from, until, 10).expect("cron subsecond");
        assert_eq!(
            occ,
            vec![
                Utc.with_ymd_and_hms(2026, 12, 30, 12, 1, 0).unwrap(),
                Utc.with_ymd_and_hms(2026, 12, 30, 12, 2, 0).unwrap(),
                Utc.with_ymd_and_hms(2026, 12, 30, 12, 3, 0).unwrap(),
            ]
        );
    }

    #[test]
    fn rrule_scan_cap_rejects_runaway_evaluation() {
        let from = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        let until = from + Duration::days(2);
        let sched = Schedule::RRule {
            rrule: "FREQ=SECONDLY".to_string(),
            timezone: "UTC".to_string(),
        };
        let err = upcoming_occurrences(&sched, from, until, MAX_RRULE_SCAN_STEPS + 500)
            .expect_err("must hit step cap");
        assert!(
            err.to_string().contains("maximum scan steps"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn long_lived_utc_rules_seek_to_the_requested_window() {
        let start = Utc.with_ymd_and_hms(2020, 1, 1, 12, 5, 7).unwrap();
        for (freq, seconds) in [("SECONDLY", 1i64), ("MINUTELY", 60), ("HOURLY", 3600)] {
            let step = Duration::seconds(seconds * 3);
            let slot = start + step * 100_000;
            let from = slot - Duration::microseconds(1);
            let until = slot + step * 2;
            for prefix in ["", "DTSTART:20200101T120507Z\nRRULE:"] {
                let sched = Schedule::RRule {
                    rrule: format!("{prefix}FREQ={freq};INTERVAL=3"),
                    timezone: "UTC".into(),
                };
                let slots =
                    upcoming_occurrences_anchored(&sched, from, until, 10, Some(start)).unwrap();
                assert_eq!(slots, vec![slot, slot + step, until]);
                assert_eq!(
                    latest_occurrence_anchored(&sched, start, until, Some(start)).unwrap(),
                    Some(until)
                );
            }
        }
    }

    #[test]
    fn long_lived_rules_respect_count_and_inclusive_until() {
        let start = Utc.with_ymd_and_hms(2020, 1, 1, 0, 0, 0).unwrap();
        let end = start + Duration::minutes(150_000);
        for limit in [
            "COUNT=50001".to_string(),
            format!("UNTIL={}", end.format("%Y%m%dT%H%M%SZ")),
        ] {
            let sched = Schedule::RRule {
                rrule: format!("FREQ=MINUTELY;INTERVAL=3;{limit}"),
                timezone: "UTC".into(),
            };
            let after = end + Duration::microseconds(1);
            let until = end + Duration::days(2);
            let slots = upcoming_occurrences_anchored(&sched, end, until, 3, Some(start)).unwrap();
            assert_eq!(slots, vec![end]);
            assert_eq!(
                latest_occurrence_anchored(&sched, start, until, Some(start)).unwrap(),
                Some(end)
            );
            assert!(
                upcoming_occurrences_anchored(&sched, after, until, 1, Some(start))
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(
                latest_occurrence_anchored(&sched, after, until, Some(start)).unwrap(),
                None
            );
        }
    }

    #[test]
    fn fixed_rule_windows_match_the_reference_iterator() {
        let anchor = Utc.with_ymd_and_hms(2024, 2, 28, 23, 57, 49).unwrap();
        for freq in ["SECONDLY", "MINUTELY", "HOURLY", "DAILY", "WEEKLY"] {
            for interval in [1, 7, 17] {
                for tz in ["UTC", "Etc/GMT+5"] {
                    let spec = format!("FREQ={freq};INTERVAL={interval};COUNT=20");
                    let set = build_rrule_set(&spec, tz, Some(anchor), anchor).unwrap();
                    let all: Vec<_> = (&set)
                        .into_iter()
                        .map(|dt| dt.with_timezone(&Utc))
                        .collect();
                    assert_eq!(all.len(), 20);
                    for (lo, hi) in [(0, 0), (0, 19), (3, 8), (18, 19)] {
                        for offset in [-1, 0, 1] {
                            let from = all[lo] + Duration::microseconds(offset);
                            let until = all[hi] + Duration::microseconds(offset);
                            let reference: Vec<_> = all
                                .iter()
                                .copied()
                                .filter(|dt| (from..=until).contains(dt))
                                .collect();
                            let actual = fixed_rrule_occurrences(&set, from, until).unwrap();
                            assert_eq!(actual.collect::<Vec<_>>(), reference, "{spec} {tz}");
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn calendar_constraints_and_local_time_use_the_rrule_iterator() {
        let anchor = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        for (spec, tz) in [
            ("FREQ=SECONDLY;BYSECOND=1,10", "UTC"),
            ("FREQ=HOURLY;BYMONTHDAY=-1", "UTC"),
            ("FREQ=MINUTELY;BYDAY=MO,WE", "UTC"),
            ("FREQ=DAILY;BYHOUR=9", "UTC"),
            ("FREQ=MONTHLY", "UTC"),
            ("FREQ=HOURLY", "Europe/Berlin"),
            (
                "DTSTART:20260101T000000Z\nRRULE:FREQ=MINUTELY\nRDATE:20260101T030003Z",
                "UTC",
            ),
            (
                "DTSTART:20260101T000000Z\nRRULE:FREQ=MINUTELY\nEXDATE:20260101T030000Z",
                "UTC",
            ),
            (
                "DTSTART:20260101T000000Z\nRRULE:FREQ=MINUTELY\nRRULE:FREQ=DAILY",
                "UTC",
            ),
        ] {
            let set = build_rrule_set(spec, tz, Some(anchor), anchor).unwrap();
            assert!(
                fixed_rrule_occurrences(&set, anchor, anchor).is_none(),
                "{spec} {tz}"
            );
        }
    }

    #[test]
    fn latest_occurrence_anchored_handles_interval_cron_and_rrule() {
        let start = Utc.with_ymd_and_hms(2026, 12, 1, 0, 0, 0).unwrap();
        let end = start + Duration::hours(24) + Duration::seconds(17);

        let interval = Schedule::Interval {
            seconds: 60,
            anchor_time: Some(start),
        };
        let latest_i = latest_occurrence_anchored(&interval, start, end, None)
            .expect("interval latest")
            .expect("present");
        assert_eq!(latest_i, start + Duration::hours(24));

        let cron = Schedule::Cron {
            expression: "*/5 * * * *".to_string(),
            timezone: "UTC".to_string(),
        };
        let latest_c = latest_occurrence_anchored(&cron, start, end, None)
            .expect("cron latest")
            .expect("present");
        assert_eq!(latest_c, start + Duration::hours(24));

        let rrule = Schedule::RRule {
            rrule: "FREQ=HOURLY".to_string(),
            timezone: "UTC".to_string(),
        };
        let latest_r = latest_occurrence_anchored(&rrule, start, end, Some(start))
            .expect("rrule latest")
            .expect("present");
        assert_eq!(latest_r, start + Duration::hours(24));
    }

    #[test]
    fn complex_rrule_scan_is_bounded_and_cron_latest_uses_exact_previous_occurrence() {
        let from = Utc.with_ymd_and_hms(2026, 4, 15, 0, 0, 0).unwrap();
        let until = Utc.with_ymd_and_hms(2026, 4, 15, 1, 0, 0).unwrap();
        let bad_rrule = Schedule::RRule {
            rrule: "DTSTART:20200101T000000Z\nRRULE:FREQ=SECONDLY\nEXDATE:20200101T000001Z"
                .to_string(),
            timezone: "UTC".to_string(),
        };
        let err = upcoming_occurrences(&bad_rrule, from, until, 5)
            .unwrap_err()
            .to_string();
        assert!(err.contains("exceeded maximum scan steps"), "{err}");

        let jan1 = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        let apr15 = Utc.with_ymd_and_hms(2026, 4, 15, 12, 0, 0).unwrap();
        let cron = Schedule::Cron {
            expression: "* * * 1,2 *".to_string(),
            timezone: "UTC".to_string(),
        };
        let latest = latest_occurrence_anchored(&cron, jan1, apr15, None)
            .expect("cron latest jan-feb")
            .expect("present");
        assert_eq!(
            latest,
            Utc.with_ymd_and_hms(2026, 2, 28, 23, 59, 0).unwrap()
        );
    }
}
