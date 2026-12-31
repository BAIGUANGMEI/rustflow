use std::hint::black_box;

use chrono::{Duration, TimeZone, Utc};
use criterion::{Criterion, criterion_group, criterion_main};
use rustflow_core::Schedule;
use rustflow_services::schedule::{latest_occurrence_anchored, upcoming_occurrences};

fn bench_schedule_evaluation(c: &mut Criterion) {
    let start = Utc.with_ymd_and_hms(2026, 12, 30, 0, 0, 0).unwrap();
    let end = start + Duration::days(7);

    let cron_utc = Schedule::Cron {
        expression: "*/15 * * * *".to_string(),
        timezone: "UTC".to_string(),
    };
    let cron_tz = Schedule::Cron {
        expression: "0 9 * * *".to_string(),
        timezone: "Asia/Shanghai".to_string(),
    };
    let interval = Schedule::Interval {
        seconds: 300,
        anchor_time: Some(start),
    };
    let rrule = Schedule::RRule {
        rrule: "FREQ=HOURLY;INTERVAL=6;COUNT=20".to_string(),
        timezone: "UTC".to_string(),
    };

    c.bench_function("schedule/cron_utc_20_runs", |b| {
        b.iter(|| black_box(upcoming_occurrences(&cron_utc, start, end, 20).unwrap()));
    });

    c.bench_function("schedule/cron_asia_shanghai_7_runs", |b| {
        b.iter(|| black_box(upcoming_occurrences(&cron_tz, start, end, 7).unwrap()));
    });

    c.bench_function("schedule/interval_anchored_20_runs", |b| {
        b.iter(|| black_box(upcoming_occurrences(&interval, start, end, 20).unwrap()));
    });

    c.bench_function("schedule/rrule_20_runs", |b| {
        b.iter(|| black_box(upcoming_occurrences(&rrule, start, end, 20).unwrap()));
    });

    let long_lived = Schedule::RRule {
        rrule: "DTSTART:20200101T000000Z\nRRULE:FREQ=MINUTELY;INTERVAL=15".into(),
        timezone: "UTC".into(),
    };
    c.bench_function("schedule/rrule_six_years_20_runs", |b| {
        b.iter(|| black_box(upcoming_occurrences(&long_lived, start, end, 20).unwrap()));
    });
    c.bench_function("schedule/rrule_six_years_latest", |b| {
        b.iter(|| black_box(latest_occurrence_anchored(&long_lived, start, end, None).unwrap()));
    });
    let local = Schedule::RRule {
        rrule: "DTSTART;TZID=Europe/Berlin:20200101T000000\nRRULE:FREQ=MINUTELY;INTERVAL=15".into(),
        timezone: "Europe/Berlin".into(),
    };
    c.bench_function("schedule/rrule_local_six_years_20_runs", |b| {
        b.iter(|| black_box(upcoming_occurrences(&local, start, end, 20).unwrap()));
    });
    c.bench_function("schedule/rrule_local_six_years_latest", |b| {
        b.iter(|| black_box(latest_occurrence_anchored(&local, start, end, None).unwrap()));
    });
}

criterion_group!(benches, bench_schedule_evaluation);
criterion_main!(benches);
