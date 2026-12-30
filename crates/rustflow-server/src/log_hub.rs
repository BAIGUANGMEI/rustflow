//! Broadcast fan-out hub for real-time SSE log streaming across global and per-run subscribers.

use rustflow_core::LogEntry;
use tokio::sync::broadcast;

const DEFAULT_LOG_HUB_CAPACITY: usize = 2_048;

/// Lightweight broadcast hub carrying newly persisted [`LogEntry`] records.
#[derive(Clone, Debug)]
pub struct LogHub {
    tx: broadcast::Sender<LogEntry>,
}

impl Default for LogHub {
    fn default() -> Self {
        Self::new(DEFAULT_LOG_HUB_CAPACITY)
    }
}

impl LogHub {
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        let (tx, _rx) = broadcast::channel(capacity.max(64));
        Self { tx }
    }

    /// Publishes a newly persisted log entry to all active SSE subscribers.
    pub fn publish(&self, entry: LogEntry) {
        let _ = self.tx.send(entry);
    }

    /// Subscribes to newly published log entries.
    #[must_use]
    pub fn subscribe(&self) -> broadcast::Receiver<LogEntry> {
        self.tx.subscribe()
    }
}
