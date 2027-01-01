//! Lightweight atomic metrics registry exporting Prometheus text format and JSON snapshots.

use std::sync::atomic::{AtomicU64, Ordering};

use rustflow_core::StateType;
use serde_json::{Value, json};

/// Process-local atomic counters surfaced at `GET /metrics` and `GET /api/v1/stats`.
#[derive(Debug, Default)]
pub struct MetricsRegistry {
    pub(crate) http_latency: RequestLatency,
    pub(crate) grpc_latency: RequestLatency,
    flow_runs_created: AtomicU64,
    flow_runs_completed: AtomicU64,
    flow_runs_failed: AtomicU64,
    flow_runs_cancelled: AtomicU64,
    flow_runs_crashed: AtomicU64,
    task_runs_created: AtomicU64,
    task_runs_completed: AtomicU64,
    task_runs_failed: AtomicU64,
    events_ingested: AtomicU64,
    publish_failures: AtomicU64,
    last_publish_failure: AtomicU64,
    automations_triggered: AtomicU64,
    webhook_requests: AtomicU64,
    pub(crate) wait_wake_scheduled: AtomicU64,
    pub(crate) wait_wake_conflicts: AtomicU64,
    pub(crate) wait_wake_failures: AtomicU64,
    pub(crate) wait_wake_scan_errors: AtomicU64,
    pub(crate) wait_wake_last_scan: AtomicU64,
}

impl MetricsRegistry {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn inc_flow_runs_created(&self) {
        self.flow_runs_created.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_flow_run_state(&self, state: StateType) {
        match state {
            StateType::Completed => {
                self.flow_runs_completed.fetch_add(1, Ordering::Relaxed);
            }
            StateType::Failed => {
                self.flow_runs_failed.fetch_add(1, Ordering::Relaxed);
            }
            StateType::Cancelled => {
                self.flow_runs_cancelled.fetch_add(1, Ordering::Relaxed);
            }
            StateType::Crashed => {
                self.flow_runs_crashed.fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        }
    }

    pub fn inc_task_runs_created(&self) {
        self.task_runs_created.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_task_run_state(&self, state: StateType) {
        match state {
            StateType::Completed => {
                self.task_runs_completed.fetch_add(1, Ordering::Relaxed);
            }
            StateType::Failed | StateType::Crashed => {
                self.task_runs_failed.fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        }
    }

    pub fn inc_events_ingested(&self, count: u64) {
        self.events_ingested.fetch_add(count, Ordering::Relaxed);
    }

    pub fn inc_publish_failures(&self) {
        self.publish_failures.fetch_add(1, Ordering::Relaxed);
        self.last_publish_failure
            .fetch_max(chrono::Utc::now().timestamp() as u64, Ordering::Relaxed);
    }

    #[must_use]
    pub fn recently_failed(&self) -> bool {
        let last = self.last_publish_failure.load(Ordering::Relaxed);
        last != 0 && (chrono::Utc::now().timestamp() as u64).saturating_sub(last) < 30
    }

    pub fn inc_automations_triggered(&self) {
        self.automations_triggered.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_webhook_requests(&self) {
        self.webhook_requests.fetch_add(1, Ordering::Relaxed);
    }

    /// Returns a JSON snapshot for the embedded Web UI dashboard.
    #[must_use]
    pub fn snapshot(&self) -> Value {
        json!({
            "flow_runs_created": self.flow_runs_created.load(Ordering::Relaxed),
            "flow_runs_completed": self.flow_runs_completed.load(Ordering::Relaxed),
            "flow_runs_failed": self.flow_runs_failed.load(Ordering::Relaxed),
            "flow_runs_cancelled": self.flow_runs_cancelled.load(Ordering::Relaxed),
            "flow_runs_crashed": self.flow_runs_crashed.load(Ordering::Relaxed),
            "task_runs_created": self.task_runs_created.load(Ordering::Relaxed),
            "task_runs_completed": self.task_runs_completed.load(Ordering::Relaxed),
            "task_runs_failed": self.task_runs_failed.load(Ordering::Relaxed),
            "event_publish_failures": self.publish_failures.load(Ordering::Relaxed),
            "events_ingested": self.events_ingested.load(Ordering::Relaxed),
            "automations_triggered": self.automations_triggered.load(Ordering::Relaxed),
            "webhook_requests": self.webhook_requests.load(Ordering::Relaxed),
            "wait_wake_scheduled": self.wait_wake_scheduled.load(Ordering::Relaxed),
            "wait_wake_conflicts": self.wait_wake_conflicts.load(Ordering::Relaxed),
            "wait_wake_failures": self.wait_wake_failures.load(Ordering::Relaxed),
            "wait_wake_last_scan_timestamp_seconds": self.wait_wake_last_scan.load(Ordering::Relaxed),
            "wait_wake_scan_errors": self.wait_wake_scan_errors.load(Ordering::Relaxed),
        })
    }

    /// Renders counters in Prometheus text exposition format (`0.0.4`).
    #[must_use]
    pub fn render_prometheus(&self) -> String {
        let mut out = String::with_capacity(1024);
        let write_counter = |buf: &mut String, name: &str, help: &str, val: u64| {
            buf.push_str("# HELP ");
            buf.push_str(name);
            buf.push(' ');
            buf.push_str(help);
            buf.push('\n');
            buf.push_str("# TYPE ");
            buf.push_str(name);
            buf.push_str(" counter\n");
            buf.push_str(name);
            buf.push(' ');
            buf.push_str(&val.to_string());
            buf.push('\n');
        };

        write_counter(
            &mut out,
            "rustflow_flow_runs_created_total",
            "Total number of flow runs created.",
            self.flow_runs_created.load(Ordering::Relaxed),
        );
        write_counter(
            &mut out,
            "rustflow_flow_runs_completed_total",
            "Total number of flow runs transitioned to Completed.",
            self.flow_runs_completed.load(Ordering::Relaxed),
        );
        write_counter(
            &mut out,
            "rustflow_flow_runs_failed_total",
            "Total number of flow runs transitioned to Failed.",
            self.flow_runs_failed.load(Ordering::Relaxed),
        );
        write_counter(
            &mut out,
            "rustflow_flow_runs_cancelled_total",
            "Total number of flow runs transitioned to Cancelled.",
            self.flow_runs_cancelled.load(Ordering::Relaxed),
        );
        write_counter(
            &mut out,
            "rustflow_flow_runs_crashed_total",
            "Total number of flow runs transitioned to Crashed.",
            self.flow_runs_crashed.load(Ordering::Relaxed),
        );
        write_counter(
            &mut out,
            "rustflow_task_runs_created_total",
            "Total number of task runs created.",
            self.task_runs_created.load(Ordering::Relaxed),
        );
        write_counter(
            &mut out,
            "rustflow_task_runs_completed_total",
            "Total number of task runs transitioned to Completed.",
            self.task_runs_completed.load(Ordering::Relaxed),
        );
        write_counter(
            &mut out,
            "rustflow_task_runs_failed_total",
            "Total number of task runs transitioned to Failed or Crashed.",
            self.task_runs_failed.load(Ordering::Relaxed),
        );
        write_counter(
            &mut out,
            "rustflow_events_ingested_total",
            "Total number of domain events persisted and ingested.",
            self.events_ingested.load(Ordering::Relaxed),
        );
        write_counter(
            &mut out,
            "rustflow_event_publish_failures_total",
            "Event publications that failed after broker retries.",
            self.publish_failures.load(Ordering::Relaxed),
        );
        write_counter(
            &mut out,
            "rustflow_automations_triggered_total",
            "Total number of automation trigger firings.",
            self.automations_triggered.load(Ordering::Relaxed),
        );
        write_counter(
            &mut out,
            "rustflow_webhook_requests_total",
            "Total number of inbound webhook HTTP requests accepted.",
            self.webhook_requests.load(Ordering::Relaxed),
        );

        for (name, help, count) in [
            (
                "rustflow_wait_wake_scheduled_total",
                "Paused runs scheduled after a durable wait.",
                &self.wait_wake_scheduled,
            ),
            (
                "rustflow_wait_wake_conflicts_total",
                "Concurrent changes detected while waking paused runs.",
                &self.wait_wake_conflicts,
            ),
            (
                "rustflow_wait_wake_failures_total",
                "Failed attempts to schedule resumed runs.",
                &self.wait_wake_failures,
            ),
            (
                "rustflow_wait_wake_scan_errors_total",
                "Failed database scans for resolved waits.",
                &self.wait_wake_scan_errors,
            ),
        ] {
            write_counter(&mut out, name, help, count.load(Ordering::Relaxed));
        }
        out.push_str("# HELP rustflow_wait_wake_last_scan_timestamp_seconds Unix time of the last successful wake scan on this process, or zero before the first scan.\n");
        out.push_str("# TYPE rustflow_wait_wake_last_scan_timestamp_seconds gauge\n");
        out.push_str("rustflow_wait_wake_last_scan_timestamp_seconds ");
        out.push_str(&self.wait_wake_last_scan.load(Ordering::Relaxed).to_string());
        out.push('\n');
        self.http_latency
            .render(&mut out, "rustflow_http_response_seconds");
        self.grpc_latency
            .render(&mut out, "rustflow_grpc_response_seconds");
        out
    }
}

const BOUNDS_US: [u64; 13] = [
    1000, 2500, 5000, 10000, 25000, 50000, 100000, 250000, 500000, 1000000, 2500000, 5000000,
    10000000,
];

#[derive(Debug, Default)]
pub(crate) struct RequestLatency {
    // Increment exactly one counter per observation. Cumulate only at scrape time.
    bins: [AtomicU64; BOUNDS_US.len() + 1],
    sum_us: AtomicU64,
}

impl RequestLatency {
    pub(crate) fn observe(&self, elapsed: std::time::Duration) {
        let us = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
        let i = BOUNDS_US.partition_point(|bound| *bound < us);
        self.sum_us.fetch_add(us, Ordering::Relaxed);
        self.bins[i].fetch_add(1, Ordering::Relaxed);
    }
    fn render(&self, out: &mut String, name: &str) {
        use std::fmt::Write;
        let _ = writeln!(
            out,
            "# HELP {name} Request seconds until response headers.\n# TYPE {name} histogram"
        );
        let mut count = 0;
        for (i, bin) in self.bins.iter().enumerate() {
            count += bin.load(Ordering::Relaxed);
            let bound = BOUNDS_US
                .get(i)
                .map_or_else(|| "+Inf".into(), |x| (*x as f64 / 1e6).to_string());
            let _ = writeln!(out, "{name}_bucket{{le=\"{bound}\"}} {count}");
        }
        let sum = self.sum_us.load(Ordering::Relaxed) as f64 / 1e6;
        let _ = writeln!(out, "{name}_sum {sum}\n{name}_count {count}");
    }
}

#[cfg(test)]
mod latency_tests {
    use super::*;
    #[test]
    fn cumulative_buckets_include_the_boundary_and_overflow() {
        let reg = MetricsRegistry::new();
        for us in [1000, 1001, 11_000_000] {
            reg.grpc_latency
                .observe(std::time::Duration::from_micros(us));
        }
        let text = reg.render_prometheus();
        for line in [
            "bucket{le=\"0.001\"} 1",
            "bucket{le=\"0.0025\"} 2",
            "bucket{le=\"+Inf\"} 3",
            "count 3",
        ] {
            assert!(text.contains(&format!("rustflow_grpc_response_seconds_{line}\n")));
        }
        assert!(text.contains("rustflow_http_response_seconds_count 0\n"));
    }
}
