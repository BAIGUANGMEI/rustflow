//! Fluent configuration options for flows and tasks.

use std::time::Duration;

use rustflow_core::FlowRunId;

/// Metadata and execution options for a flow invocation.
#[derive(Clone, Debug)]
pub struct FlowOptions {
    pub namespace: String,
    pub flow_name: String,
    pub run_name: String,
    /// Null preserves registered labels. An object, including {}, replaces them.
    pub labels: serde_json::Value,
    pub parameters: serde_json::Value,
    pub idempotency_key: Option<String>,
    /// When set, attaches execution to an existing Worker-claimed `FlowRun` instead of creating a new one.
    pub attach_flow_run_id: Option<FlowRunId>,
}

impl FlowOptions {
    #[must_use]
    pub fn new(namespace: impl Into<String>, flow_name: impl Into<String>) -> Self {
        let flow_name = flow_name.into();
        let run_name = format!("{flow_name}-run");
        Self {
            namespace: namespace.into(),
            flow_name,
            run_name,
            labels: serde_json::Value::Null,
            parameters: serde_json::Value::Object(serde_json::Map::new()),
            idempotency_key: None,
            attach_flow_run_id: None,
        }
    }

    #[must_use]
    pub fn with_attach_flow_run_id(mut self, flow_run_id: FlowRunId) -> Self {
        self.attach_flow_run_id = Some(flow_run_id);
        self
    }

    #[must_use]
    pub fn from_env_attach(mut self) -> Self {
        if let Ok(raw) = std::env::var("RUSTFLOW_FLOW_RUN_ID")
            && let Ok(id) = raw.parse::<FlowRunId>()
        {
            self.attach_flow_run_id = Some(id);
        }
        self
    }

    #[must_use]
    pub fn with_run_name(mut self, run_name: impl Into<String>) -> Self {
        self.run_name = run_name.into();
        self
    }

    #[must_use]
    pub fn with_labels(mut self, labels: serde_json::Value) -> Self {
        self.labels = labels;
        self
    }

    #[must_use]
    pub fn with_parameters(mut self, parameters: serde_json::Value) -> Self {
        self.parameters = parameters;
        self
    }

    /// Reuse this key only to retry the same invocation. The runner may start
    /// a matching pending run, but aborts if it has already started. A prior
    /// execution's generic return value cannot be recovered from run history.
    #[must_use]
    pub fn with_idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }
}

/// Execution policy options attached to an individual task run.
#[derive(Clone, Debug)]
pub struct TaskOptions {
    pub task_key: String,
    pub name: String,
    pub cache_key: Option<String>,
    pub max_retries: u32,
    pub retry_delay: Duration,
    pub concurrency_tag: Option<String>,
    pub concurrency_slots: i64,
    pub concurrency_ttl: Duration,
    pub concurrency_retry_after: Duration,
}

impl TaskOptions {
    #[must_use]
    pub fn new(task_key: impl Into<String>) -> Self {
        let key = task_key.into();
        Self {
            name: key.clone(),
            task_key: key,
            cache_key: None,
            max_retries: 0,
            retry_delay: Duration::from_millis(500),
            concurrency_tag: None,
            concurrency_slots: 1,
            concurrency_ttl: Duration::from_secs(30),
            concurrency_retry_after: Duration::from_millis(50),
        }
    }

    #[must_use]
    pub fn with_name(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }

    #[must_use]
    pub fn with_retries(mut self, max_retries: u32, delay: Duration) -> Self {
        self.max_retries = max_retries;
        self.retry_delay = delay;
        self
    }

    #[must_use]
    pub fn with_cache_key(mut self, cache_key: impl Into<String>) -> Self {
        self.cache_key = Some(cache_key.into());
        self
    }

    #[must_use]
    pub fn with_concurrency_tag(mut self, tag: impl Into<String>) -> Self {
        self.concurrency_tag = Some(tag.into());
        self
    }

    #[must_use]
    pub fn with_concurrency_slots(mut self, slots: i64) -> Self {
        self.concurrency_slots = slots.max(1);
        self
    }

    #[must_use]
    pub fn with_concurrency_ttl(mut self, ttl: Duration) -> Self {
        self.concurrency_ttl = ttl;
        self
    }

    #[must_use]
    pub fn with_concurrency_retry_after(mut self, retry_after: Duration) -> Self {
        self.concurrency_retry_after = retry_after;
        self
    }
}
