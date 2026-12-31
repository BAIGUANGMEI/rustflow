//! Flow and task execution contexts driving server-approved state transitions.

use std::future::Future;
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rustflow_core::{
    FlowRunId, LeaseId, RunState, RustflowError, StateType, TaskRunId, TransitionDecision, now_utc,
};
use rustflow_proto::v1;
use rustflow_sdk_core::{LeaseGuard, LogSender, RustflowClient};
use serde_json::json;
use tokio_util::sync::CancellationToken;

use crate::error::SdkError;
use crate::options::TaskOptions;

/// Outcome of invoking a task through [`FlowContext::run_task`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TaskOutcome<T> {
    /// Task executed and produced a fresh value `T`.
    Executed(T),
    /// Server short-circuited execution via `CacheLookupRule`.
    Cached { data_ref: String },
}

/// Execution handle provided inside a task closure.
#[derive(Clone, Debug)]
pub struct TaskContext {
    flow_run_id: FlowRunId,
    task_run_id: TaskRunId,
    attempt: u32,
    logger_name: String,
    log_sender: LogSender,
    cancel_token: CancellationToken,
    data_ref: Arc<Mutex<Option<String>>>,
}

impl TaskContext {
    #[must_use]
    pub const fn task_run_id(&self) -> TaskRunId {
        self.task_run_id
    }

    #[must_use]
    pub const fn attempt(&self) -> u32 {
        self.attempt
    }

    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cancel_token.is_cancelled()
    }

    pub async fn cancelled(&self) {
        self.cancel_token.cancelled().await;
    }

    /// Sets the opaque external result pointer recorded when this task completes.
    pub fn set_data_ref(&self, uri: impl Into<String>) {
        let mut guard = self.data_ref.lock().unwrap_or_else(|e| e.into_inner());
        *guard = Some(uri.into());
    }

    #[must_use]
    pub fn data_ref(&self) -> Option<String> {
        self.data_ref
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn log_info(&self, message: impl Into<String>) {
        self.log_sender.emit(
            Some(self.flow_run_id),
            Some(self.task_run_id),
            "INFO",
            self.logger_name.clone(),
            message,
        );
    }

    pub fn log_warn(&self, message: impl Into<String>) {
        self.log_sender.emit(
            Some(self.flow_run_id),
            Some(self.task_run_id),
            "WARN",
            self.logger_name.clone(),
            message,
        );
    }

    pub fn log_error(&self, message: impl Into<String>) {
        self.log_sender.emit(
            Some(self.flow_run_id),
            Some(self.task_run_id),
            "ERROR",
            self.logger_name.clone(),
            message,
        );
    }
}

/// Execution handle provided inside a flow closure.
#[derive(Clone, Debug)]
pub struct FlowContext {
    flow_run_id: FlowRunId,
    logger_name: String,
    client: RustflowClient,
    log_sender: LogSender,
    cancel_token: CancellationToken,
}

impl FlowContext {
    pub(crate) fn new(
        flow_run_id: FlowRunId,
        logger_name: String,
        client: RustflowClient,
        log_sender: LogSender,
        cancel_token: CancellationToken,
    ) -> Self {
        Self {
            flow_run_id,
            logger_name,
            client,
            log_sender,
            cancel_token,
        }
    }

    #[must_use]
    pub const fn flow_run_id(&self) -> FlowRunId {
        self.flow_run_id
    }

    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cancel_token.is_cancelled()
    }

    pub async fn cancelled(&self) {
        self.cancel_token.cancelled().await;
    }

    pub fn log_info(&self, message: impl Into<String>) {
        self.log_sender.emit(
            Some(self.flow_run_id),
            None,
            "INFO",
            self.logger_name.clone(),
            message,
        );
    }

    pub fn log_warn(&self, message: impl Into<String>) {
        self.log_sender.emit(
            Some(self.flow_run_id),
            None,
            "WARN",
            self.logger_name.clone(),
            message,
        );
    }

    pub fn log_error(&self, message: impl Into<String>) {
        self.log_sender.emit(
            Some(self.flow_run_id),
            None,
            "ERROR",
            self.logger_name.clone(),
            message,
        );
    }

    /// Creates and executes a dynamic task under full server-side rule orchestration
    /// (cancellation propagation, caching, concurrency leases, and retries).
    pub async fn run_task<T, E, F, Fut>(
        &self,
        opts: TaskOptions,
        mut body: F,
    ) -> Result<TaskOutcome<T>, SdkError>
    where
        E: std::fmt::Display,
        F: FnMut(TaskContext) -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        if self.is_cancelled() {
            return Err(SdkError::Cancelled(
                "flow run cancelled before task start".to_string(),
            ));
        }

        let created = self
            .client
            .create_task_run(v1::CreateTaskRunRequest {
                flow_run_id: self.flow_run_id.to_string(),
                task_key: opts.task_key.clone(),
                name: opts.name.clone(),
                cache_key: opts.cache_key.clone(),
                initial_state: Some(RunState::pending().into()),
                attempt: 1,
                upstream_task_run_ids: Vec::new(),
            })
            .await?;

        let task_run_id = TaskRunId::from_str(&created.id)
            .map_err(|err| RustflowError::Serialization(format!("invalid task_run_id: {err}")))?;
        let mut version = created.version;
        let mut attempt: u32 = 1;

        loop {
            // 1. Negotiate transition into `Running` (handles cache hits, concurrency delays, cancel aborts).
            let lease_guard = loop {
                let mut details = serde_json::Map::new();
                details.insert("attempt".to_string(), json!(attempt));
                if let Some(ref tag) = opts.concurrency_tag {
                    details.insert("concurrency_tag".to_string(), json!(tag));
                    details.insert(
                        "concurrency_slots".to_string(),
                        json!(opts.concurrency_slots),
                    );
                    details.insert(
                        "concurrency_ttl_ms".to_string(),
                        json!(i64::try_from(opts.concurrency_ttl.as_millis()).unwrap_or(i64::MAX)),
                    );
                    details.insert(
                        "concurrency_retry_after_ms".to_string(),
                        json!(
                            u64::try_from(opts.concurrency_retry_after.as_millis()).unwrap_or(50)
                        ),
                    );
                }

                let proposed = RunState::running().with_details(serde_json::Value::Object(details));
                let (decision, next_version) = self
                    .client
                    .propose_task_run_state(task_run_id, version, proposed, None)
                    .await?;

                match decision {
                    TransitionDecision::Accept { state } => {
                        version = next_version;
                        let guard = state
                            .details
                            .get("lease_id")
                            .and_then(serde_json::Value::as_str)
                            .and_then(|s| LeaseId::from_str(s).ok())
                            .map(|lease_id| {
                                let ttl_ms = state
                                    .details
                                    .get("lease_ttl_ms")
                                    .and_then(serde_json::Value::as_i64)
                                    .unwrap_or_else(|| {
                                        i64::try_from(opts.concurrency_ttl.as_millis())
                                            .unwrap_or(30_000)
                                    });
                                LeaseGuard::spawn(self.client.clone(), lease_id, ttl_ms)
                            });
                        break guard;
                    }
                    TransitionDecision::Reject { replacement, .. }
                        if replacement.state_type == StateType::Completed =>
                    {
                        return Ok(TaskOutcome::Cached {
                            data_ref: replacement.data_ref.unwrap_or_default(),
                        });
                    }
                    TransitionDecision::Reject {
                        replacement,
                        reason,
                    } => {
                        return Err(SdkError::Aborted(format!(
                            "unexpected rejection to `{}`: {reason}",
                            replacement.state_type
                        )));
                    }
                    TransitionDecision::Delay { retry_after_ms, .. } => {
                        tokio::select! {
                            () = self.cancel_token.cancelled() => {
                                let _ = self
                                    .client
                                    .propose_task_run_state(
                                        task_run_id,
                                        version,
                                        RunState::cancelled().with_message("cancelled while awaiting concurrency slot"),
                                        Some("cancelled while awaiting concurrency slot".to_string()),
                                    )
                                    .await;
                                return Err(SdkError::Cancelled(
                                    "flow run cancelled while awaiting concurrency slot".to_string(),
                                ));
                            }
                            () = tokio::time::sleep(Duration::from_millis(retry_after_ms.max(10))) => {}
                        }
                    }
                    TransitionDecision::Abort { reason } => {
                        return Err(SdkError::Aborted(reason));
                    }
                }
            };

            // 2. Execute user task body.
            let task_ctx = TaskContext {
                flow_run_id: self.flow_run_id,
                task_run_id,
                attempt,
                logger_name: opts.name.clone(),
                log_sender: self.log_sender.clone(),
                cancel_token: self.cancel_token.clone(),
                data_ref: Arc::new(Mutex::new(None)),
            };
            let result = body(task_ctx.clone()).await;

            // 3. Always release any acquired concurrency lease before proposing the next state.
            if let Some(guard) = lease_guard
                && let Err(err) = guard.release().await
            {
                tracing::warn!(%task_run_id, error = %err, "failed to release task lease");
            }

            // 4. Report task outcome back to the server orchestration engine.
            match result {
                Ok(value) => {
                    let mut state = RunState::completed();
                    if let Some(uri) = task_ctx.data_ref() {
                        state = state.with_data_ref(uri);
                    }
                    let (decision, _) = self
                        .client
                        .propose_task_run_state(task_run_id, version, state, None)
                        .await?;
                    return match decision {
                        TransitionDecision::Abort { reason }
                        | TransitionDecision::Reject { reason, .. } => {
                            Err(SdkError::Aborted(reason))
                        }
                        _ => Ok(TaskOutcome::Executed(value)),
                    };
                }
                Err(err) => {
                    let message = err.to_string();
                    let retry_details = json!({
                        "max_retries": opts.max_retries,
                        "retry_delay_ms": u64::try_from(opts.retry_delay.as_millis()).unwrap_or(500),
                        "attempt": attempt,
                    });
                    let fail_state = RunState::failed(message.clone()).with_details(retry_details);
                    let (decision, next_version) = self
                        .client
                        .propose_task_run_state(
                            task_run_id,
                            version,
                            fail_state,
                            Some(message.clone()),
                        )
                        .await?;
                    version = next_version;

                    match decision {
                        TransitionDecision::Reject { replacement, .. }
                            if replacement.state_type == StateType::AwaitingRetry =>
                        {
                            let wait = replacement
                                .scheduled_time
                                .map(|target| {
                                    let diff = target - now_utc();
                                    Duration::from_millis(
                                        u64::try_from(diff.num_milliseconds().max(0)).unwrap_or(0),
                                    )
                                })
                                .unwrap_or(opts.retry_delay);

                            tokio::select! {
                                () = self.cancel_token.cancelled() => {
                                    let _ = self
                                        .client
                                        .propose_task_run_state(
                                            task_run_id,
                                            version,
                                            RunState::cancelled().with_message("cancelled while awaiting retry"),
                                            Some("cancelled while awaiting retry".to_string()),
                                        )
                                        .await;
                                    return Err(SdkError::Cancelled(
                                        "flow run cancelled while awaiting retry".to_string(),
                                    ));
                                }
                                () = tokio::time::sleep(wait) => {}
                            }
                            attempt = replacement
                                .details
                                .get("next_attempt")
                                .and_then(serde_json::Value::as_u64)
                                .and_then(|v| u32::try_from(v).ok())
                                .unwrap_or(attempt.saturating_add(1));
                        }
                        TransitionDecision::Abort { reason } => {
                            return Err(SdkError::Aborted(reason));
                        }
                        _ => {
                            return Err(SdkError::TaskFailed {
                                task_name: opts.name,
                                message,
                            });
                        }
                    }
                }
            }
        }
    }
}
