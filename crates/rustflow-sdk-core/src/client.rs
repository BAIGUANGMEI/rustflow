//! Typed async gRPC client shared across language SDKs (Rust, future PyO3 Python, TS).

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use futures_util::stream;
use rustflow_core::{
    FlowRunId, LeaseId, LogEntry, Result, RunState, RustflowError, TaskRunId, TransitionDecision,
};
use rustflow_proto::convert::datetime_to_proto;
use rustflow_proto::v1;
use rustflow_proto::v1::orchestration_service_client::OrchestrationServiceClient;
use rustflow_proto::v1::worker_service_client::WorkerServiceClient;
use tonic::metadata::{Ascii, MetadataValue};
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use tonic::{Code, Request, Status, Streaming};

use crate::config::ClientConfig;

/// Thread-safe, cheaply cloneable `rustflow` gRPC client.
#[derive(Clone, Debug)]
pub struct RustflowClient {
    config: ClientConfig,
    channel: Channel,
    stream_channel: Channel,
    auth_header: Option<MetadataValue<Ascii>>,
    workspace_header: Option<MetadataValue<Ascii>>,
}

fn map_status(status: Status) -> RustflowError {
    match status.code() {
        Code::NotFound => RustflowError::NotFound {
            entity: "remote_resource",
            id: status.message().to_string(),
        },
        Code::InvalidArgument => RustflowError::InvalidInput(status.message().to_string()),
        Code::FailedPrecondition | Code::Aborted => {
            RustflowError::Conflict(status.message().to_string())
        }
        Code::ResourceExhausted => RustflowError::Conflict(status.message().to_string()),
        _ => RustflowError::Internal(format!(
            "gRPC error ({}): {}",
            status.code(),
            status.message()
        )),
    }
}

impl RustflowClient {
    /// Connects to a `rustflow` server endpoint (`http://host:port` or `https://host:port`).
    pub async fn connect(config: ClientConfig) -> Result<Self> {
        let auth_header = match config.api_key.as_deref() {
            Some(key) => {
                let parsed: MetadataValue<Ascii> =
                    format!("Bearer {key}").parse().map_err(|err| {
                        RustflowError::Config(format!("invalid api_key header: {err}"))
                    })?;
                Some(parsed)
            }
            None => None,
        };
        let workspace_header = match config.workspace.as_deref() {
            Some(ws) => {
                let parsed: MetadataValue<Ascii> = ws.parse().map_err(|err| {
                    RustflowError::Config(format!("invalid workspace header: {err}"))
                })?;
                Some(parsed)
            }
            None => None,
        };

        let mut unary_endpoint = Endpoint::from_shared(config.endpoint.clone())
            .map_err(|err| RustflowError::Config(format!("invalid endpoint URL: {err}")))?
            .connect_timeout(config.connect_timeout)
            .timeout(config.request_timeout);

        let mut stream_endpoint = Endpoint::from_shared(config.endpoint.clone())
            .map_err(|err| RustflowError::Config(format!("invalid endpoint URL: {err}")))?
            .connect_timeout(config.connect_timeout);

        if config.endpoint.trim_start().starts_with("https://") {
            let tls = ClientTlsConfig::new().with_enabled_roots();
            unary_endpoint = unary_endpoint
                .tls_config(tls.clone())
                .map_err(|err| RustflowError::Config(format!("failed to configure TLS: {err}")))?;
            stream_endpoint = stream_endpoint
                .tls_config(tls)
                .map_err(|err| RustflowError::Config(format!("failed to configure TLS: {err}")))?;
        }

        let channel = unary_endpoint.connect().await.map_err(|err| {
            RustflowError::Internal(format!("failed to connect to server: {err}"))
        })?;
        let stream_channel = stream_endpoint.connect_lazy();

        Ok(Self {
            config,
            channel,
            stream_channel,
            auth_header,
            workspace_header,
        })
    }

    /// Returns the client configuration.
    #[must_use]
    pub fn config(&self) -> &ClientConfig {
        &self.config
    }

    #[cfg(test)]
    pub(crate) fn from_channel(config: ClientConfig, channel: Channel) -> Self {
        Self {
            config,
            stream_channel: channel.clone(),
            channel,
            auth_header: None,
            workspace_header: None,
        }
    }

    fn service_client(&self) -> OrchestrationServiceClient<Channel> {
        OrchestrationServiceClient::new(self.channel.clone())
    }

    fn stream_service_client(&self) -> OrchestrationServiceClient<Channel> {
        OrchestrationServiceClient::new(self.stream_channel.clone())
    }

    fn worker_service_client(&self) -> WorkerServiceClient<Channel> {
        WorkerServiceClient::new(self.channel.clone())
    }

    fn auth_request<T>(&self, payload: T) -> Request<T> {
        let mut req = Request::new(payload);
        if let Some(ref val) = self.auth_header {
            req.metadata_mut().insert("authorization", val.clone());
        }
        if let Some(ref ws) = self.workspace_header {
            req.metadata_mut()
                .insert("x-rustflow-workspace", ws.clone());
        }
        req
    }

    async fn with_retry<T, F, Fut>(&self, op: F) -> Result<T>
    where
        F: FnMut(OrchestrationServiceClient<Channel>) -> Fut,
        Fut: Future<Output = std::result::Result<T, Status>>,
    {
        self.with_retry_policy(true, op).await
    }

    async fn with_retry_policy<T, F, Fut>(&self, retry_safe: bool, mut op: F) -> Result<T>
    where
        F: FnMut(OrchestrationServiceClient<Channel>) -> Fut,
        Fut: Future<Output = std::result::Result<T, Status>>,
    {
        let mut attempt = 0u32;
        let mut backoff = self.config.initial_backoff;

        loop {
            match op(self.service_client()).await {
                Ok(val) => return Ok(val),
                Err(status)
                    if retry_safe
                        && matches!(status.code(), Code::Unavailable | Code::DeadlineExceeded)
                        && attempt < self.config.max_retries =>
                {
                    attempt += 1;
                    tokio::time::sleep(backoff).await;
                    backoff = backoff.saturating_mul(2).min(self.config.max_backoff);
                }
                Err(status) => return Err(map_status(status)),
            }
        }
    }

    /// Registers by name without changing existing labels on servers >= 0.2.3.
    pub async fn get_or_create_flow(
        &self,
        namespace: impl Into<String>,
        name: impl Into<String>,
    ) -> Result<v1::FlowMessage> {
        self.register_flow(v1::UpsertFlowRequest {
            namespace: namespace.into(),
            name: name.into(),
            labels_json: String::new(),
        })
        .await
    }

    /// Registers a flow and explicitly replaces its labels. Use an empty object to clear them.
    pub async fn upsert_flow(
        &self,
        namespace: impl Into<String>,
        name: impl Into<String>,
        labels: serde_json::Value,
    ) -> Result<v1::FlowMessage> {
        self.register_flow(v1::UpsertFlowRequest {
            namespace: namespace.into(),
            name: name.into(),
            labels_json: serde_json::to_string(&labels)
                .map_err(|err| RustflowError::Serialization(err.to_string()))?,
        })
        .await
    }

    async fn register_flow(&self, req: v1::UpsertFlowRequest) -> Result<v1::FlowMessage> {
        let resp = self
            .with_retry(|mut c| {
                let req = self.auth_request(req.clone());
                async move { c.upsert_flow(req).await }
            })
            .await?;
        Ok(resp.into_inner())
    }

    /// Only a keyed create can safely retry a response lost after commit.
    pub async fn create_flow_run(
        &self,
        req: v1::CreateFlowRunRequest,
    ) -> Result<v1::FlowRunMessage> {
        let retry_safe = req
            .idempotency_key
            .as_deref()
            .is_some_and(|key| !key.trim().is_empty());
        let resp = self
            .with_retry_policy(retry_safe, |mut c| {
                let req = self.auth_request(req.clone());
                async move { c.create_flow_run(req).await }
            })
            .await?;
        Ok(resp.into_inner())
    }

    pub async fn get_flow_run(&self, flow_run_id: FlowRunId) -> Result<v1::FlowRunMessage> {
        let req = v1::GetFlowRunRequest {
            flow_run_id: flow_run_id.to_string(),
        };
        let resp = self
            .with_retry(|mut c| {
                let req = self.auth_request(req.clone());
                async move { c.get_flow_run(req).await }
            })
            .await?;
        Ok(resp.into_inner())
    }

    pub async fn list_flow_runs(
        &self,
        req: v1::ListFlowRunsRequest,
    ) -> Result<Vec<v1::FlowRunMessage>> {
        let resp = self
            .with_retry(|mut c| {
                let req = self.auth_request(req.clone());
                async move { c.list_flow_runs(req).await }
            })
            .await?;
        Ok(resp.into_inner().flow_runs)
    }

    /// A transport failure can occur after the task is stored. Do not replay the insert.
    pub async fn create_task_run(
        &self,
        req: v1::CreateTaskRunRequest,
    ) -> Result<v1::TaskRunMessage> {
        let resp = self
            .with_retry_policy(false, |mut c| {
                let req = self.auth_request(req.clone());
                async move { c.create_task_run(req).await }
            })
            .await?;
        Ok(resp.into_inner())
    }

    pub async fn propose_flow_run_state(
        &self,
        flow_run_id: FlowRunId,
        expected_version: i64,
        state: RunState,
        reason: Option<String>,
    ) -> Result<(TransitionDecision, i64)> {
        let req = v1::ProposeFlowRunStateRequest {
            flow_run_id: flow_run_id.to_string(),
            expected_version,
            state: Some(state.into()),
            reason,
        };
        let resp = self
            .with_retry(|mut c| {
                let req = self.auth_request(req.clone());
                async move { c.propose_flow_run_state(req).await }
            })
            .await?
            .into_inner();
        let decision = resp
            .decision
            .ok_or_else(|| RustflowError::Internal("missing decision in response".to_string()))?
            .try_into()?;
        Ok((decision, resp.new_version))
    }

    pub async fn propose_task_run_state(
        &self,
        task_run_id: TaskRunId,
        expected_version: i64,
        state: RunState,
        reason: Option<String>,
    ) -> Result<(TransitionDecision, i64)> {
        let req = v1::ProposeTaskRunStateRequest {
            task_run_id: task_run_id.to_string(),
            expected_version,
            state: Some(state.into()),
            reason,
        };
        let resp = self
            .with_retry(|mut c| {
                let req = self.auth_request(req.clone());
                async move { c.propose_task_run_state(req).await }
            })
            .await?
            .into_inner();
        let decision = resp
            .decision
            .ok_or_else(|| RustflowError::Internal("missing decision in response".to_string()))?
            .try_into()?;
        Ok((decision, resp.new_version))
    }

    /// A lost response can leave a live lease. Replaying would consume more slots.
    pub async fn acquire_lease(
        &self,
        tag: impl Into<String>,
        holder_id: impl Into<String>,
        slots: i64,
        ttl: Duration,
    ) -> Result<v1::AcquireConcurrencyLeaseResponse> {
        let req = v1::AcquireConcurrencyLeaseRequest {
            tag: tag.into(),
            holder_id: holder_id.into(),
            slots,
            ttl_ms: i64::try_from(ttl.as_millis()).unwrap_or(i64::MAX),
        };
        let resp = self
            .with_retry_policy(false, |mut c| {
                let req = self.auth_request(req.clone());
                async move { c.acquire_concurrency_lease(req).await }
            })
            .await?;
        Ok(resp.into_inner())
    }

    pub async fn renew_lease(
        &self,
        lease_id: LeaseId,
        extend_ttl_ms: i64,
    ) -> Result<v1::ConcurrencyLeaseMessage> {
        let req = v1::RenewConcurrencyLeaseRequest {
            lease_id: lease_id.to_string(),
            extend_ttl_ms,
        };
        let resp = self
            .with_retry(|mut c| {
                let req = self.auth_request(req.clone());
                async move { c.renew_concurrency_lease(req).await }
            })
            .await?;
        Ok(resp.into_inner())
    }

    pub async fn release_lease(&self, lease_id: LeaseId) -> Result<bool> {
        let req = v1::ReleaseConcurrencyLeaseRequest {
            lease_id: lease_id.to_string(),
        };
        let resp = self
            .with_retry(|mut c| {
                let req = self.auth_request(req.clone());
                async move { c.release_concurrency_lease(req).await }
            })
            .await?;
        Ok(resp.into_inner().released)
    }

    /// Sends logs with stable UUIDs. Only newly committed records in the
    /// acknowledged attempt count as accepted, including after a retry.
    pub async fn stream_logs(&self, entries: Vec<LogEntry>) -> Result<u64> {
        if entries.is_empty() {
            return Ok(0);
        }
        let entries = Arc::new(entries);
        let response = self
            .with_retry(|mut client| {
                // Each RPC owns its stream. Convert one entry at a time rather
                // than copying the whole batch for every attempt.
                let batch = Arc::clone(&entries);
                let messages = (0..batch.len()).map(move |index| {
                    let entry = &batch[index];
                    v1::LogEntryMessage {
                        id: entry.id.to_string(),
                        flow_run_id: entry.flow_run_id.map(|id| id.to_string()),
                        task_run_id: entry.task_run_id.map(|id| id.to_string()),
                        level: entry.level.clone(),
                        message: entry.message.clone(),
                        logger_name: entry.logger_name.clone(),
                        timestamp: Some(datetime_to_proto(entry.timestamp)),
                    }
                });
                let request = self.auth_request(stream::iter(messages));
                async move { client.stream_logs(request).await }
            })
            .await?;
        Ok(response.into_inner().accepted)
    }

    pub async fn subscribe_signals(
        &self,
        flow_run_id: FlowRunId,
    ) -> Result<Streaming<v1::ControlSignal>> {
        let mut client = self.stream_service_client();
        let resp = client
            .subscribe_signals(self.auth_request(v1::SubscribeSignalsRequest {
                flow_run_id: flow_run_id.to_string(),
            }))
            .await
            .map_err(map_status)?;
        Ok(resp.into_inner())
    }

    pub async fn register_worker(
        &self,
        work_pool_name: impl Into<String>,
        worker_name: impl Into<String>,
        metadata: serde_json::Value,
    ) -> Result<v1::RegisterWorkerResponse> {
        let mut client = self.worker_service_client();
        let req = v1::RegisterWorkerRequest {
            work_pool_name: work_pool_name.into(),
            worker_name: worker_name.into(),
            metadata_json: serde_json::to_string(&metadata)
                .map_err(|err| RustflowError::Serialization(err.to_string()))?,
        };
        let resp = client
            .register_worker(self.auth_request(req))
            .await
            .map_err(map_status)?;
        Ok(resp.into_inner())
    }

    pub async fn heartbeat_worker(
        &self,
        worker_id: impl Into<String>,
        session_id: impl Into<String>,
        status: impl Into<String>,
        active_runs: u32,
    ) -> Result<v1::HeartbeatResponse> {
        let mut client = self.worker_service_client();
        let req = v1::HeartbeatRequest {
            gpu_inventory_json: None,
            worker_id: worker_id.into(),
            status: status.into(),
            active_runs,
            session_id: session_id.into(),
        };
        let resp = client
            .heartbeat(self.auth_request(req))
            .await
            .map_err(map_status)?;
        Ok(resp.into_inner())
    }

    pub async fn poll_work(
        &self,
        worker_id: impl Into<String>,
        session_id: impl Into<String>,
        work_pool_id: impl Into<String>,
        limit: u32,
    ) -> Result<Vec<v1::WorkAssignment>> {
        let mut client = self.worker_service_client();
        let req = v1::PollWorkRequest {
            worker_id: worker_id.into(),
            work_pool_id: work_pool_id.into(),
            limit: limit.max(1),
            session_id: session_id.into(),
        };
        let resp = client
            .poll_work(self.auth_request(req))
            .await
            .map_err(map_status)?;
        Ok(resp.into_inner().assignments)
    }

    /// Poll for a single deployment. Never retry this as an unfiltered pool
    /// claim: the caller can execute only its own deployment.
    pub async fn poll_deployment_work(
        &self,
        req: v1::PollDeploymentWorkRequest,
    ) -> Result<Vec<v1::WorkAssignment>> {
        let mut client = self.worker_service_client();
        let resp = client
            .poll_deployment_work(self.auth_request(req))
            .await
            .map_err(|status| {
                if status.code() == Code::Unimplemented {
                    RustflowError::Config(
                        "server does not support PollDeploymentWork; upgrade the Rustflow server before using flow.serve()".into(),
                    )
                } else {
                    map_status(status)
                }
            })?;
        Ok(resp.into_inner().assignments)
    }

    pub async fn report_infra_event(
        &self,
        worker_id: impl Into<String>,
        session_id: impl Into<String>,
        flow_run_id: impl Into<String>,
        event_kind: impl Into<String>,
        message: impl Into<String>,
    ) -> Result<()> {
        let mut client = self.worker_service_client();
        let req = v1::ReportInfraEventRequest {
            worker_id: worker_id.into(),
            flow_run_id: flow_run_id.into(),
            event_kind: event_kind.into(),
            message: message.into(),
            occurred_at: Some(datetime_to_proto(rustflow_core::now_utc())),
            session_id: session_id.into(),
            expected_version: None,
        };
        client
            .report_infra_event(self.auth_request(req))
            .await
            .map_err(map_status)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    #[test]
    fn client_config_debug_redacts_api_key() {
        let cfg = ClientConfig::new("http://127.0.0.1:4200")
            .with_api_key(Some("super-secret-token".to_string()));
        let dbg = format!("{cfg:?}");
        assert!(!dbg.contains("super-secret-token"), "{dbg}");
        assert!(dbg.contains("[REDACTED]"), "{dbg}");
    }

    #[tokio::test]
    async fn connect_rejects_invalid_api_key_header_and_https_plaintext_listener() {
        let bad =
            ClientConfig::new("http://127.0.0.1:4200").with_api_key(Some("bad\nkey".to_string()));
        assert!(matches!(
            RustflowClient::connect(bad).await,
            Err(RustflowError::Config(_))
        ));

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let accept = tokio::spawn(async move {
            let _ = listener.accept().await;
        });
        let tls_cfg =
            ClientConfig::new(format!("https://{addr}")).with_api_key(Some("tok".to_string()));
        let err = RustflowClient::connect(tls_cfg).await.unwrap_err();
        assert!(
            matches!(err, RustflowError::Internal(_)),
            "expected TLS handshake error, got {err:?}"
        );
        let _ = accept.await;
    }
}
