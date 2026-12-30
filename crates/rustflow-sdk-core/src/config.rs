//! Client configuration for `rustflow-sdk-core`.

use std::time::Duration;

/// Configuration controlling gRPC transport, transient retries, and log batching.
#[derive(Clone, Debug)]
pub struct ClientConfig {
    pub endpoint: String,
    pub api_key: Option<String>,
    pub connect_timeout: Duration,
    pub request_timeout: Duration,
    pub max_retries: u32,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub log_batch_size: usize,
    pub log_flush_interval: Duration,
    pub log_channel_capacity: usize,
}

impl ClientConfig {
    #[must_use]
    pub fn new(endpoint: impl Into<String>) -> Self {
        let api_key = std::env::var("RUSTFLOW_API_KEY")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        Self {
            endpoint: endpoint.into(),
            api_key,
            connect_timeout: Duration::from_secs(5),
            request_timeout: Duration::from_secs(30),
            max_retries: 3,
            initial_backoff: Duration::from_millis(50),
            max_backoff: Duration::from_secs(2),
            log_batch_size: 64,
            log_flush_interval: Duration::from_millis(100),
            log_channel_capacity: 4_096,
        }
    }

    #[must_use]
    pub fn with_api_key(mut self, api_key: Option<String>) -> Self {
        self.api_key = api_key
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        self
    }
}
