//! Asynchronous buffered log batcher flushing entries via `OrchestrationService::StreamLogs`.

use std::time::Duration;

use rustflow_core::{FlowRunId, LogEntry, Result, RustflowError, TaskRunId, now_utc};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::client::RustflowClient;

const MIN_FLUSH_INTERVAL: Duration = Duration::from_millis(10);
const LOG_RETRY_BACKOFFS_MS: [u64; 2] = [50, 150];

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

async fn flush_batch_with_retry(client: &RustflowClient, batch: Vec<LogEntry>) -> u64 {
    if batch.is_empty() {
        return 0;
    }
    let mut attempt = 0usize;
    loop {
        match client.stream_logs(batch.clone()).await {
            Ok(accepted) => return accepted,
            Err(err) if attempt < LOG_RETRY_BACKOFFS_MS.len() => {
                let wait = Duration::from_millis(LOG_RETRY_BACKOFFS_MS[attempt]);
                attempt += 1;
                tracing::debug!(error = %err, attempt, "retrying transient stream_logs failure");
                tokio::time::sleep(wait).await;
            }
            Err(err) => {
                tracing::warn!(
                    count = batch.len(),
                    error = %err,
                    "dropping log batch after repeated stream_logs failures"
                );
                return 0;
            }
        }
    }
}

/// Manages a background task that batches and streams log entries to the server.
#[derive(Debug)]
pub struct LogBatcher {
    tx: mpsc::Sender<LogEntry>,
    shutdown: CancellationToken,
    handle: JoinHandle<Result<u64>>,
}

impl LogBatcher {
    /// Starts a background log batching task using the client's batching configuration.
    #[must_use]
    pub fn spawn(client: RustflowClient) -> Self {
        let cfg = client.config();
        let batch_size = cfg.log_batch_size.max(1);
        let flush_interval = cfg.log_flush_interval.max(MIN_FLUSH_INTERVAL);
        let capacity = cfg
            .log_channel_capacity
            .max(batch_size)
            .min(tokio::sync::Semaphore::MAX_PERMITS);

        let (tx, mut rx) = mpsc::channel::<LogEntry>(capacity);
        let shutdown = CancellationToken::new();
        let task_shutdown = shutdown.clone();
        let handle = tokio::spawn(async move {
            let mut buffer = Vec::new();
            let mut draining = false;
            let mut total_accepted = 0u64;
            let mut ticker = tokio::time::interval(flush_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            loop {
                let remaining = batch_size - buffer.len();
                tokio::select! {
                    biased;
                    () = task_shutdown.cancelled(), if !draining => {
                        // Close admission first. Late sender clones cannot keep
                        // us alive or add new work while queued logs drain.
                        rx.close();
                        draining = true;
                        continue;
                    }
                    _ = ticker.tick(), if !draining => {}
                    received = rx.recv_many(&mut buffer, remaining) => {
                        if received == 0 {
                            total_accepted += flush_batch_with_retry(&client, buffer).await;
                            return Ok(total_accepted);
                        }
                        if buffer.len() < batch_size {
                            continue;
                        }
                    }
                }
                if !buffer.is_empty() {
                    let batch = std::mem::take(&mut buffer);
                    total_accepted += flush_batch_with_retry(&client, batch).await;
                }
            }
        });

        Self {
            tx,
            shutdown,
            handle,
        }
    }

    /// Returns a cloneable sender handle for flow/task contexts.
    #[must_use]
    pub fn sender(&self) -> LogSender {
        LogSender {
            tx: self.tx.clone(),
        }
    }

    /// Closes the channel, drains queued entries even if stray sender clones exist,
    /// flushes them, and returns the accepted count.
    pub async fn flush_and_close(mut self) -> Result<u64> {
        self.shutdown.cancel();
        (&mut self.handle)
            .await
            .map_err(|err| RustflowError::Internal(format!("log batcher task panicked: {err}")))?
    }
}

impl Drop for LogBatcher {
    fn drop(&mut self) {
        // The task finishes its bounded batches even when the owner exits
        // without awaiting flush_and_close (e.g. an abandoned SDK session).
        self.shutdown.cancel();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ClientConfig;
    use tonic::transport::Endpoint;

    #[tokio::test]
    async fn dropping_the_batcher_closes_the_receiver_even_if_a_sender_outlives_it() {
        let cfg = ClientConfig::new("http://127.0.0.1:1");
        let channel = Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        let batcher = LogBatcher::spawn(RustflowClient::from_channel(cfg, channel));
        let lingering = batcher.sender();
        drop(batcher);
        tokio::time::timeout(Duration::from_secs(1), lingering.tx.closed())
            .await
            .expect("orphaned log worker kept the channel open");
    }

    #[tokio::test]
    async fn zero_interval_and_lingering_sender_do_not_panic_or_deadlock() {
        let mut cfg = ClientConfig::new("http://127.0.0.1:1");
        cfg.log_flush_interval = Duration::ZERO;
        let channel = Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        let client = RustflowClient::from_channel(cfg, channel);
        let batcher = LogBatcher::spawn(client);
        let lingering = batcher.sender();
        let accepted = tokio::time::timeout(Duration::from_secs(2), batcher.flush_and_close())
            .await
            .expect("flush_and_close must not deadlock")
            .expect("flush ok");
        assert_eq!(accepted, 0);
        drop(lingering);
    }
}
