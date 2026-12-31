//! In-memory pub/sub hub pushing live control signals (e.g., `cancel`) to gRPC subscribers.

use std::collections::HashMap;
use std::sync::RwLock;

use rustflow_core::FlowRunId;
use rustflow_proto::v1;
use tokio::sync::broadcast;

const CHANNEL_CAPACITY: usize = 32;

/// Broadcast hub keyed by [`FlowRunId`].
#[derive(Debug, Default)]
pub struct SignalHub {
    channels: RwLock<HashMap<FlowRunId, broadcast::Sender<v1::ControlSignal>>>,
}

impl SignalHub {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Subscribes to live signals for `flow_run_id`.
    pub fn subscribe(&self, flow_run_id: FlowRunId) -> broadcast::Receiver<v1::ControlSignal> {
        {
            let guard = self.channels.read().unwrap_or_else(|e| e.into_inner());
            if let Some(tx) = guard.get(&flow_run_id) {
                return tx.subscribe();
            }
        }
        let mut guard = self.channels.write().unwrap_or_else(|e| e.into_inner());
        let tx = guard
            .entry(flow_run_id)
            .or_insert_with(|| broadcast::channel(CHANNEL_CAPACITY).0);
        tx.subscribe()
    }

    /// Broadcasts `signal` to all currently subscribed listeners for `flow_run_id`.
    pub fn publish(&self, flow_run_id: FlowRunId, signal: v1::ControlSignal) {
        let guard = self.channels.read().unwrap_or_else(|e| e.into_inner());
        if let Some(tx) = guard.get(&flow_run_id) {
            let _ = tx.send(signal);
        }
    }

    /// Removes the channel entry when no receivers remain subscribed.
    pub fn cleanup_if_unused(&self, flow_run_id: FlowRunId) {
        let mut guard = self.channels.write().unwrap_or_else(|e| e.into_inner());
        if guard
            .get(&flow_run_id)
            .is_some_and(|tx| tx.receiver_count() == 0)
        {
            guard.remove(&flow_run_id);
        }
    }

    /// Returns the number of currently tracked per-run signal channels.
    #[must_use]
    pub fn active_channel_count(&self) -> usize {
        self.channels
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    #[cfg(test)]
    pub fn channel_count(&self) -> usize {
        self.active_channel_count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cleanup_if_unused_removes_entry_after_last_receiver_drops() {
        let hub = SignalHub::new();
        let id = FlowRunId::new();
        let rx1 = hub.subscribe(id);
        let rx2 = hub.subscribe(id);
        assert_eq!(hub.channel_count(), 1);

        drop(rx1);
        hub.cleanup_if_unused(id);
        assert_eq!(hub.channel_count(), 1);

        drop(rx2);
        hub.cleanup_if_unused(id);
        assert_eq!(hub.channel_count(), 0);
    }
}
