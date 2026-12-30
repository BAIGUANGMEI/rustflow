//! Asynchronous buffered log batcher flushing entries via `OrchestrationService::StreamLogs`.

use rustflow_core::{FlowRunId, LogEntry, Result, RustflowError, TaskRunId, now_utc};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::client::RustflowClient;

/// Cheaply cloneable handle for enqueueing structured logs into a [`LogBatcher`].
#[derive(Clone, Debug)]
pub struct LogSender {
    tx: mpsc::Sender<LogEntry>,
}

impl LogSender {
    /// Enqueues a log entry without blocking if buffer capacity allows.
    pub fn emit(
        &self,
        flow_run_id: Option<FlowRunId>,
        task_run_id: Option<TaskRunId>,
        level: impl Into<String>,
        logger_name: impl Into<String>,
        message: impl Into<String>,
    ) {
        let entry = LogEntry {
            id: Uuid::now_v7(),
            flow_run_id,
            task_run_id,
            level: level.into(),
            message: message.into(),
            logger_name: logger_name.into(),
            timestamp: now_utc(),
        };
        if let Err(err) = self.tx.try_send(entry) {
            tracing::warn!(error = %err, "log buffer full or closed; dropping log entry");
        }
    }
}

/// Manages a background task that batches and streams log entries to the server.
#[derive(Debug)]
pub struct LogBatcher {
    tx: Option<mpsc::Sender<LogEntry>>,
    handle: JoinHandle<Result<u64>>,
}

impl LogBatcher {
    /// Starts a background log batching task using the client's batching configuration.
    #[must_use]
    pub fn spawn(client: RustflowClient) -> Self {
        let cfg = client.config();
        let batch_size = cfg.log_batch_size.max(1);
        let flush_interval = cfg.log_flush_interval;
        let capacity = cfg.log_channel_capacity.max(batch_size);

        let (tx, mut rx) = mpsc::channel::<LogEntry>(capacity);
        let handle = tokio::spawn(async move {
            let mut buffer = Vec::with_capacity(batch_size);
            let mut total_accepted = 0u64;
            let mut ticker = tokio::time::interval(flush_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            loop {
                tokio::select! {
                    maybe_entry = rx.recv() => {
                        match maybe_entry {
                            Some(entry) => {
                                buffer.push(entry);
                                if buffer.len() >= batch_size {
                                    let batch = std::mem::take(&mut buffer);
                                    total_accepted += client.stream_logs(batch).await?;
                                }
                            }
                            None => {
                                // Sender dropped: flush remaining queued logs and exit cleanly.
                                if !buffer.is_empty() {
                                    total_accepted += client.stream_logs(buffer).await?;
                                }
                                return Ok(total_accepted);
                            }
                        }
                    }
                    _ = ticker.tick() => {
                        if !buffer.is_empty() {
                            let batch = std::mem::take(&mut buffer);
                            total_accepted += client.stream_logs(batch).await?;
                        }
                    }
                }
            }
        });

        Self {
            tx: Some(tx),
            handle,
        }
    }

    /// Returns a cloneable sender handle for flow/task contexts.
    #[must_use]
    pub fn sender(&self) -> LogSender {
        LogSender {
            tx: self.tx.as_ref().expect("log batcher still open").clone(),
        }
    }

    /// Closes the channel, waits for all buffered entries to flush, and returns the accepted count.
    pub async fn flush_and_close(mut self) -> Result<u64> {
        self.tx.take();
        self.handle
            .await
            .map_err(|err| RustflowError::Internal(format!("log batcher task panicked: {err}")))?
    }
}
