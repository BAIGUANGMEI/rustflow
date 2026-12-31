//! Client configuration for `rustflow-sdk-core`.

use std::fmt;
use std::time::Duration;

/// Configuration controlling gRPC transport, transient retries, and log batching.
#[derive(Clone)]
pub struct ClientConfig {
    pub endpoint: String,
    pub api_key: Option<String>,
    pub workspace: Option<String>,
    pub connect_timeout: Duration,
    pub request_timeout: Duration,
    pub max_retries: u32,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub log_batch_size: usize,
    pub log_flush_interval: Duration,
    pub log_channel_capacity: usize,
}

impl fmt::Debug for ClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientConfig")
            .field("endpoint", &self.endpoint)
            .field("api_key", &self.api_key.as_deref().map(|_| "[REDACTED]"))
            .field("workspace", &self.workspace)
            .field("connect_timeout", &self.connect_timeout)
            .field("request_timeout", &self.request_timeout)
            .field("max_retries", &self.max_retries)
            .field("initial_backoff", &self.initial_backoff)
            .field("max_backoff", &self.max_backoff)
            .field("log_batch_size", &self.log_batch_size)
            .field("log_flush_interval", &self.log_flush_interval)
            .field("log_channel_capacity", &self.log_channel_capacity)
            .finish()
    }
}

impl ClientConfig {
    #[must_use]
    pub fn new(endpoint: impl Into<String>) -> Self {
        let api_key = std::env::var("RUSTFLOW_API_KEY")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let workspace = std::env::var("RUSTFLOW_WORKSPACE")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        Self {
            endpoint: endpoint.into(),
            api_key,
            workspace,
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

    #[must_use]
    pub fn with_workspace(mut self, workspace: Option<String>) -> Self {
        self.workspace = workspace
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        self
    }
}
