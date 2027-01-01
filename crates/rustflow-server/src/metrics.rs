//! Lightweight atomic metrics registry exporting Prometheus text format and JSON snapshots.

use std::sync::atomic::{AtomicU64, Ordering};

use rustflow_core::StateType;
use serde_json::{Value, json};

/// Process-local atomic counters surfaced at `GET /metrics` and `GET /api/v1/stats`.
#[derive(Debug, Default)]
pub struct MetricsRegistry {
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

        out
    }
}
