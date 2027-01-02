//! Pull+Push worker loop registering with `WorkerService`, streaming assignments,
//! heartbeating, and executing workloads via an [`InfraDriver`].

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

use rustflow_core::{Result, RustflowError, now_utc};
use rustflow_proto::convert::datetime_to_proto;
use rustflow_proto::v1;
use rustflow_proto::v1::orchestration_service_client::OrchestrationServiceClient;
use rustflow_proto::v1::worker_service_client::WorkerServiceClient;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;
use tonic::Request;
use tonic::metadata::{Ascii, MetadataValue};
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};

use crate::driver::{InfraDriver, LogLine};
use crate::template::{DeploymentTemplateContext, render_job_template_with_context};

/// Configuration for a [`RustflowWorker`] instance.
#[derive(Clone)]
pub struct WorkerConfig {
    pub api_url: String,
    pub work_pool_name: String,
    pub worker_name: String,
    pub api_key: Option<String>,
    pub workspace: Option<String>,
    pub max_concurrent: usize,
    pub reconnect_delay: Duration,
    pub drain_timeout: Duration,
    pub retry_startup: bool,
    /// Opt in to the native GPU agent on this host.
    pub gpu: bool,
}

impl fmt::Debug for WorkerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkerConfig")
            .field("api_url", &self.api_url)
            .field("work_pool_name", &self.work_pool_name)
            .field("worker_name", &self.worker_name)
            .field("api_key", &self.api_key.as_deref().map(|_| "[REDACTED]"))
            .field("workspace", &self.workspace)
            .field("max_concurrent", &self.max_concurrent)
            .field("reconnect_delay", &self.reconnect_delay)
            .field("drain_timeout", &self.drain_timeout)
            .field("gpu", &self.gpu)
            .field("retry_startup", &self.retry_startup)
            .finish()
    }
}

impl WorkerConfig {
    #[must_use]
    pub fn new(
        api_url: impl Into<String>,
        work_pool_name: impl Into<String>,
        worker_name: impl Into<String>,
    ) -> Self {
        let api_key = std::env::var("RUSTFLOW_API_KEY")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let workspace = std::env::var("RUSTFLOW_WORKSPACE")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        Self {
            api_url: api_url.into(),
            work_pool_name: work_pool_name.into(),
            worker_name: worker_name.into(),
            api_key,
            workspace,
            max_concurrent: 4,
            reconnect_delay: Duration::from_secs(2),
            drain_timeout: Duration::from_secs(30),
            retry_startup: false,
            gpu: false,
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

    #[must_use]
    pub fn with_drain_timeout(mut self, drain_timeout: Duration) -> Self {
        self.drain_timeout = drain_timeout;
        self
    }

    #[must_use]
    pub fn with_retry_startup(mut self, retry_startup: bool) -> Self {
        self.retry_startup = retry_startup;
        self
    }
}

fn parse_auth_header(api_key: Option<&str>) -> Result<Option<MetadataValue<Ascii>>> {
    match api_key {
        Some(key) => {
            let parsed = format!("Bearer {key}")
                .parse::<MetadataValue<Ascii>>()
                .map_err(|err| RustflowError::Config(format!("invalid api_key header: {err}")))?;
            Ok(Some(parsed))
        }
        None => Ok(None),
    }
}

fn parse_workspace_header(workspace: Option<&str>) -> Result<Option<MetadataValue<Ascii>>> {
    match workspace {
        Some(ws) => {
            let parsed = ws
                .parse::<MetadataValue<Ascii>>()
                .map_err(|err| RustflowError::Config(format!("invalid workspace header: {err}")))?;
            Ok(Some(parsed))
        }
        None => Ok(None),
    }
}

#[derive(Clone, Debug, Default)]
struct RequestHeaders {
    auth: Option<MetadataValue<Ascii>>,
    workspace: Option<MetadataValue<Ascii>>,
}

fn auth_req<T>(payload: T, headers: &RequestHeaders) -> Request<T> {
    let mut req = Request::new(payload);
    if let Some(ref val) = headers.auth {
        req.metadata_mut().insert("authorization", val.clone());
    }
    if let Some(ref ws) = headers.workspace {
        req.metadata_mut()
            .insert("x-rustflow-workspace", ws.clone());
    }
    req
}

const RPC_TIMEOUT: Duration = Duration::from_secs(15);

/// Only for idempotent RPCs. All three attempts share one deadline, so a
/// stalled service cannot multiply the time to release an assignment.
async fn retry_idempotent_rpc<T, F: Future<Output = std::result::Result<T, tonic::Status>>>(
    mut rpc: impl FnMut() -> F,
) -> std::result::Result<T, tonic::Status> {
    rpc_with_timeout(async {
        for delay in [50, 150] {
            match rpc().await {
                Err(err)
                    if matches!(
                        err.code(),
                        tonic::Code::Unavailable | tonic::Code::DeadlineExceeded
                    ) =>
                {
                    tokio::time::sleep(Duration::from_millis(delay)).await;
                }
                result => return result,
            }
        }
        rpc().await
    })
    .await
}

// For streaming responses, bound only the handshake. Healthy streams can be idle indefinitely.
async fn rpc_with_timeout<T>(
    rpc: impl Future<Output = std::result::Result<T, tonic::Status>>,
) -> std::result::Result<T, tonic::Status> {
    tokio::time::timeout(RPC_TIMEOUT, rpc)
        .await
        .map_err(|_| tonic::Status::deadline_exceeded("worker RPC timed out"))?
}

/// Long-running worker agent consuming assignments from a `rustflow` server work pool.
#[derive(Clone, Debug)]
pub struct RustflowWorker {
    config: WorkerConfig,
    driver: Arc<dyn InfraDriver>,
}

impl RustflowWorker {
    #[must_use]
    pub fn new(config: WorkerConfig, driver: Arc<dyn InfraDriver>) -> Self {
        Self { config, driver }
    }

    async fn connect(&self, request_timeout: Option<Duration>) -> Result<Channel> {
        let mut endpoint = Endpoint::from_shared(self.config.api_url.clone())
            .map_err(|err| RustflowError::Config(format!("invalid api_url: {err}")))?
            .connect_timeout(Duration::from_secs(5));
        if let Some(timeout) = request_timeout {
            endpoint = endpoint.timeout(timeout);
        }
        if self.config.api_url.trim_start().starts_with("https://") {
            endpoint = endpoint
                .tls_config(ClientTlsConfig::new().with_enabled_roots())
                .map_err(|err| RustflowError::Config(format!("failed to configure TLS: {err}")))?;
        }
        endpoint
            .connect()
            .await
            .map_err(|err| RustflowError::Internal(format!("worker failed to connect: {err}")))
    }

    async fn register(
        &self,
        headers: &RequestHeaders,
        metadata_json: &str,
    ) -> Result<(Channel, Channel, v1::RegisterWorkerResponse)> {
        let (stream, unary) =
            tokio::try_join!(self.connect(None), self.connect(Some(RPC_TIMEOUT)))?;
        let mut client = WorkerServiceClient::new(unary.clone());
        let response = client
            .register_worker(auth_req(
                v1::RegisterWorkerRequest {
                    work_pool_name: self.config.work_pool_name.clone(),
                    worker_name: self.config.worker_name.clone(),
                    metadata_json: metadata_json.to_string(),
                },
                headers,
            ))
            .await
            .map_err(|err| RustflowError::Internal(format!("worker registration failed: {err}")))?;
        Ok((stream, unary, response.into_inner()))
    }

    /// Registers, heartbeats, streams work assignments, and executes them until `shutdown`.
    pub async fn run(self, shutdown: CancellationToken) -> Result<()> {
        let api_key = self.config.api_key.clone();
        let workspace = self.config.workspace.clone();
        let headers = RequestHeaders {
            auth: parse_auth_header(api_key.as_deref())?,
            workspace: parse_workspace_header(workspace.as_deref())?,
        };

        let gpu = self.config.gpu;
        if gpu {
            if !matches!(self.driver.driver_type(), "process" | "docker") {
                return Err(RustflowError::Config(
                    "native GPU monitoring requires process or docker".into(),
                ));
            }
            if crate::gpu_agent::sample().await?.is_empty() {
                return Err(RustflowError::Config("no eligible NVIDIA devices".into()));
            }
        }
        let metadata_json = serde_json::json!({
            "driver": self.driver.driver_type(),
            "max_concurrent": self.config.max_concurrent,
        })
        .to_string();

        let (stream_channel, unary_channel, reg) = loop {
            let registration = tokio::select! {
                biased;
                () = shutdown.cancelled() => return Ok(()),
                result = self.register(&headers, &metadata_json) => result,
            };
            match registration {
                Ok(registered) => break registered,
                Err(err) if self.config.retry_startup => {
                    tracing::warn!(error = %err, "worker startup failed; retrying");
                    tokio::select! {
                        () = shutdown.cancelled() => return Ok(()),
                        () = tokio::time::sleep(self.config.reconnect_delay) => {}
                    }
                }
                Err(err) => return Err(err),
            }
        };

        let mut stream_client = WorkerServiceClient::new(stream_channel.clone());
        let worker_id = reg.worker_id;
        let session_id = reg.session_id;
        let work_pool_id = reg.work_pool_id;
        let heartbeat_interval = Duration::from_millis(reg.heartbeat_interval_ms.max(500));
        let active_runs = Arc::new(AtomicU32::new(0));
        let semaphore = Arc::new(Semaphore::new(self.config.max_concurrent.max(1)));

        tracing::info!(
            %worker_id,
            %work_pool_id,
            pool = %self.config.work_pool_name,
            driver = self.driver.driver_type(),
            "rustflow worker registered"
        );

        let hb_stop = CancellationToken::new();
        let hb_cancel = hb_stop.clone();
        let superseded = CancellationToken::new();
        let hb_superseded = superseded.clone();
        let draining = Arc::new(AtomicBool::new(false));
        let hb_draining = draining.clone();
        let jobs_cancel = CancellationToken::new();
        let hb_active = active_runs.clone();
        let hb_worker_id = worker_id.clone();
        let hb_session_id = session_id.clone();
        let hb_headers = headers.clone();
        let mut hb_client = WorkerServiceClient::new(unary_channel.clone());
        let hb_handle = AbortOnDropHandle::new(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(heartbeat_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    () = hb_cancel.cancelled() => break,
                    _ = ticker.tick() => {
                        let status = if hb_draining.load(Ordering::SeqCst) {
                            "draining"
                        } else {
                            "online"
                        };
                        let req = v1::HeartbeatRequest {
                            gpu_inventory_json: if gpu {
                                Some(crate::gpu_agent::heartbeat_sample().await)
                            } else {
                                None
                            },
                            worker_id: hb_worker_id.clone(),
                            status: status.to_string(),
                            active_runs: hb_active.load(Ordering::SeqCst),
                            session_id: hb_session_id.clone(),
                        };
                        tokio::select! {
                            () = hb_cancel.cancelled() => break,
                            res = hb_client.heartbeat(auth_req(req, &hb_headers)) => {
                                if let Err(err) = res {
                                    if err.code() == tonic::Code::Aborted
                                        || err.message().contains("worker session superseded")
                                    {
                                        tracing::warn!(error = %err, "worker session superseded during heartbeat; shutting down worker loop");
                                        hb_superseded.cancel();
                                        break;
                                    }
                                    tracing::warn!(error = %err, "worker heartbeat failed");
                                }
                            }
                        }
                    }
                }
            }
        }));

        let mut job_tasks = tokio::task::JoinSet::new();

        while !shutdown.is_cancelled() && !superseded.is_cancelled() {
            while job_tasks.try_join_next().is_some() {}

            let request = auth_req(
                v1::StreamWorkRequest {
                    native_gpu_driver: if gpu {
                        self.driver.driver_type().into()
                    } else {
                        String::new()
                    },
                    worker_id: worker_id.clone(),
                    work_pool_id: work_pool_id.clone(),
                    max_concurrent: u32::try_from(self.config.max_concurrent.max(1))
                        .unwrap_or(u32::MAX),
                    session_id: session_id.clone(),
                },
                &headers,
            );
            let stream_res = tokio::select! {
                biased;
                () = shutdown.cancelled() => break,
                () = superseded.cancelled() => break,
                result = rpc_with_timeout(stream_client.stream_work(request)) => result,
            };

            let mut stream = match stream_res {
                Ok(resp) => resp.into_inner(),
                Err(err) => {
                    if err.code() == tonic::Code::Aborted
                        || err.message().contains("worker session superseded")
                    {
                        tracing::warn!(error = %err, "worker session superseded on StreamWork; shutting down worker loop");
                        superseded.cancel();
                        break;
                    }
                    tracing::warn!(error = %err, "StreamWork failed; reconnecting");
                    tokio::select! {
                        () = shutdown.cancelled() => break,
                        () = superseded.cancelled() => break,
                        () = tokio::time::sleep(self.config.reconnect_delay) => continue,
                    }
                }
            };

            loop {
                let permit = tokio::select! {
                    () = shutdown.cancelled() => break,
                    () = superseded.cancelled() => break,
                    Some(_) = job_tasks.join_next(), if !job_tasks.is_empty() => continue,
                    p = semaphore.clone().acquire_owned() => match p {
                        Ok(permit) => permit,
                        Err(_) => break,
                    },
                };

                tokio::select! {
                    () = shutdown.cancelled() => {
                        drop(permit);
                        break;
                    }
                    () = superseded.cancelled() => {
                        drop(permit);
                        break;
                    }
                    Some(_) = job_tasks.join_next(), if !job_tasks.is_empty() => {
                        drop(permit);
                    }
                    msg = stream.message() => match msg {
                        Ok(Some(assignment)) => {
                            while job_tasks.try_join_next().is_some() {}

                            let driver = self.driver.clone();
                            let api_url = self.config.api_url.clone();
                            let job_api_key = api_key.clone();
                            let job_workspace = workspace.clone();
                            let job_headers = headers.clone();
                            let w_id = worker_id.clone();
                            let s_id = session_id.clone();
                            let task_stream_channel = stream_channel.clone();
                            let task_unary_channel = unary_channel.clone();
                            let task_active = active_runs.clone();
                            let job_cancel = jobs_cancel.child_token();

                            job_tasks.spawn(async move {
                                let _permit = permit;
                                task_active.fetch_add(1, Ordering::SeqCst);
                                execute_assignment(
                                    driver,
                                    task_stream_channel,
                                    task_unary_channel,
                                    w_id,
                                    s_id,
                                    api_url,
                                    job_api_key,
                                    job_workspace,
                                    job_headers,
                                    assignment,
                                    gpu,
                                    job_cancel,
                                )
                                .await;
                                task_active.fetch_sub(1, Ordering::SeqCst);
                            });
                        }
                        Ok(None) => {
                            drop(permit);
                            tracing::info!("StreamWork closed by server; reconnecting");
                            break;
                        }
                        Err(err) => {
                            drop(permit);
                            if err.code() == tonic::Code::Aborted
                                || err.message().contains("worker session superseded")
                            {
                                tracing::warn!(error = %err, "worker session superseded in StreamWork; shutting down worker loop");
                                superseded.cancel();
                                break;
                            }
                            tracing::warn!(error = %err, "StreamWork error; reconnecting");
                            break;
                        }
                    }
                }
            }

            if !shutdown.is_cancelled() && !superseded.is_cancelled() {
                tokio::select! {
                    () = shutdown.cancelled() => break,
                    () = superseded.cancelled() => break,
                    () = tokio::time::sleep(self.config.reconnect_delay) => {}
                }
            }
        }

        draining.store(true, Ordering::SeqCst);
        let remaining_active = active_runs.load(Ordering::SeqCst);
        if remaining_active > 0 || !job_tasks.is_empty() {
            tracing::info!(
                %worker_id,
                active_runs = remaining_active,
                drain_timeout_secs = self.config.drain_timeout.as_secs_f64(),
                "worker entering draining mode"
            );
            let mut drain_hb_client = WorkerServiceClient::new(unary_channel.clone());
            let _ = tokio::time::timeout(
                Duration::from_secs(2),
                drain_hb_client.heartbeat(auth_req(
                    v1::HeartbeatRequest {
                        gpu_inventory_json: None,
                        worker_id: worker_id.clone(),
                        status: "draining".to_string(),
                        active_runs: remaining_active,
                        session_id: session_id.clone(),
                    },
                    &headers,
                )),
            )
            .await;

            if self.config.drain_timeout.is_zero() {
                jobs_cancel.cancel();
                while job_tasks.join_next().await.is_some() {}
            } else {
                let drain_res = tokio::time::timeout(self.config.drain_timeout, async {
                    while job_tasks.join_next().await.is_some() {}
                })
                .await;
                match drain_res {
                    Ok(()) => {
                        tracing::info!(%worker_id, "all in-flight runs drained cleanly");
                    }
                    Err(_) => {
                        tracing::warn!(
                            %worker_id,
                            "drain timeout elapsed; cancelling remaining in-flight runs"
                        );
                        jobs_cancel.cancel();
                        while job_tasks.join_next().await.is_some() {}
                    }
                }
            }
        }

        hb_stop.cancel();
        let _ = hb_handle.await;

        let mut final_hb_client = WorkerServiceClient::new(unary_channel);
        let _ = tokio::time::timeout(
            Duration::from_secs(2),
            final_hb_client.heartbeat(auth_req(
                v1::HeartbeatRequest {
                    gpu_inventory_json: None,
                    worker_id,
                    status: "offline".to_string(),
                    active_runs: 0,
                    session_id,
                },
                &headers,
            )),
        )
        .await;
        Ok(())
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_assignment(
    driver: Arc<dyn InfraDriver>,
    stream_channel: Channel,
    unary_channel: Channel,
    worker_id: String,
    session_id: String,
    api_url: String,
    api_key: Option<String>,
    workspace: Option<String>,
    headers: RequestHeaders,
    assignment: v1::WorkAssignment,
    gpu_enabled: bool,
    cancel: CancellationToken,
) {
    let Some(flow_run) = assignment.flow_run else {
        tracing::warn!("received WorkAssignment without flow_run payload");
        return;
    };
    let flow_run_id = flow_run.id.clone();

    let cancelled_by_signal = Arc::new(AtomicBool::new(false));
    let orch_unary_client = OrchestrationServiceClient::new(unary_channel.clone());
    let orch_client = OrchestrationServiceClient::new(stream_channel);
    let subscribe = retry_idempotent_rpc(|| {
        let mut client = orch_client.clone();
        let request = auth_req(
            v1::SubscribeSignalsRequest {
                flow_run_id: flow_run_id.clone(),
            },
            &headers,
        );
        async move { client.subscribe_signals(request).await }
    });
    // An assignment interrupted before launch stays pending for orphan recovery
    // once this worker reports offline. No driver has run at this point.
    let Some(subscription) = cancel.run_until_cancelled(subscribe).await else {
        return;
    };

    let mut reporter = AssignmentReporter {
        client: WorkerServiceClient::new(unary_channel.clone()),
        worker_id,
        session_id,
        flow_run_id: &flow_run_id,
        claim_version: flow_run.version,
        headers: &headers,
    };
    // Subscribe before reading the run so cancellation cannot fall between them.
    let check = reporter.is_pending(&orch_unary_client);
    if cancel.run_until_cancelled(check).await != Some(true) {
        return;
    }

    // Check for an outstanding cancellation even if the subscription failed,
    // but never start a job when we cannot receive control signals.
    let mut initial_signal_stream = match subscription {
        Ok(response) => response.into_inner(),
        Err(err) => {
            tracing::warn!(%flow_run_id, error = %err, "cannot subscribe to assignment signals");
            return;
        }
    };

    let mut rendered = match render_job_template_with_context(
        &assignment.job_template_json,
        &flow_run,
        &api_url,
        DeploymentTemplateContext {
            entrypoint: assignment.entrypoint.as_deref(),
            working_dir: assignment.working_dir.as_deref(),
            pull_steps_json: assignment.pull_steps_json.as_deref(),
        },
    ) {
        Ok(job) => job,
        Err(err) => {
            let failure = reporter.report_before_launch(
                &orch_unary_client,
                &mut initial_signal_stream,
                "process_failed",
                format!("template render failed: {err}"),
            );
            cancel.run_until_cancelled(failure).await;
            return;
        }
    };
    let target_url = rendered
        .env
        .get("RUSTFLOW_API_URL")
        .map(|s| s.trim().trim_end_matches('/'));
    let configured_url = api_url.trim().trim_end_matches('/');
    let same_api_server = target_url.is_none_or(|u| u == configured_url);
    if same_api_server && let Some(ref key) = api_key {
        rendered
            .env
            .entry("RUSTFLOW_API_KEY".to_string())
            .or_insert_with(|| key.clone());
    }
    if let Some(ref ws) = workspace {
        rendered
            .env
            .entry("RUSTFLOW_WORKSPACE".to_string())
            .or_insert_with(|| ws.clone());
    }

    let program_name = rendered.command.first().map_or("<empty>", String::as_str);
    let started = reporter.report_before_launch(
        &orch_unary_client,
        &mut initial_signal_stream,
        "process_started",
        format!("spawning `{program_name}`"),
    );
    if cancel.run_until_cancelled(started).await != Some(true) {
        return;
    }

    let native = rendered.gpu.is_some();
    if let Some(binding) = rendered.gpu.as_mut() {
        let result = if gpu_enabled {
            reporter.activate(binding).await
        } else {
            Err(RustflowError::Config(
                "GPU assignment requires --gpu".into(),
            ))
        };
        if let Err(err) = result {
            reporter
                .report("process_failed", err.to_string(), Some(flow_run.version))
                .await;
            return;
        }
    }
    let signal_flag = cancelled_by_signal.clone();
    let signal_cancel = cancel.clone();
    let signal_stop = CancellationToken::new();
    let task_signal_stop = signal_stop.clone();
    let mut signal_orch = orch_client.clone();
    let signal_flow_run_id = flow_run_id.clone();
    let signal_headers = headers.clone();
    let signal_handle = AbortOnDropHandle::new(tokio::spawn(async move {
        let mut current_stream = Some(initial_signal_stream);
        loop {
            if task_signal_stop.is_cancelled() {
                break;
            }
            let Some(mut stream) = current_stream.take() else {
                tokio::select! {
                    () = task_signal_stop.cancelled() => break,
                    () = tokio::time::sleep(Duration::from_millis(200)) => {}
                }
                let req = auth_req(
                    v1::SubscribeSignalsRequest {
                        flow_run_id: signal_flow_run_id.clone(),
                    },
                    &signal_headers,
                );
                current_stream = rpc_with_timeout(signal_orch.subscribe_signals(req))
                    .await
                    .ok()
                    .map(tonic::Response::into_inner);
                continue;
            };

            tokio::select! {
                () = task_signal_stop.cancelled() => return,
                cancelled = read_cancel_signal(&mut stream) => {
                    if cancelled {
                        signal_flag.store(true, Ordering::SeqCst);
                        signal_cancel.cancel();
                        return;
                    }
                }
            }
        }
    }));

    let mut orch_log_client = OrchestrationServiceClient::new(unary_channel);
    let log_headers = headers.clone();
    let log_flow_run_id = flow_run_id.clone();
    let logger_name = format!("worker.{}", driver.driver_type());
    let (log_tx, mut log_rx) = tokio::sync::mpsc::channel::<LogLine>(2_048);
    let log_forwarder = AbortOnDropHandle::new(tokio::spawn(async move {
        let mut batch: Vec<v1::LogEntryMessage> = Vec::with_capacity(32);
        let mut flush_tick = tokio::time::interval(Duration::from_millis(100));
        flush_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                maybe_line = log_rx.recv() => match maybe_line {
                    Some(entry) => {
                        batch.push(v1::LogEntryMessage {
                            id: uuid::Uuid::now_v7().to_string(),
                            flow_run_id: Some(log_flow_run_id.clone()),
                            task_run_id: None,
                            level: entry.stream.level().to_string(),
                            message: entry.line,
                            logger_name: logger_name.clone(),
                            timestamp: Some(datetime_to_proto(now_utc())),
                        });
                        if batch.len() >= 32 {
                            send_worker_logs(&mut orch_log_client, &mut batch, &log_headers).await;
                        }
                    }
                    None => {
                        send_worker_logs(&mut orch_log_client, &mut batch, &log_headers).await;
                        break;
                    }
                },
                _ = flush_tick.tick() => {
                    send_worker_logs(&mut orch_log_client, &mut batch, &log_headers).await;
                }
            }
        }
    }));

    let exec_result = driver
        .execute_with_logs(rendered, cancel, Some(log_tx))
        .await;
    if native {
        match &exec_result {
            Ok(_) | Err(RustflowError::InvalidInput(_)) => reporter.release().await,
            Err(e) => {
                tracing::error!(%flow_run_id,error=%e,"GPU exit uncertain; retaining lease for reconciliation")
            }
        }
    }
    signal_stop.cancel();
    signal_handle.abort();
    let _ = signal_handle.await;
    finish_log_forwarder(&flow_run_id, log_forwarder).await;

    let (event, message) = if cancelled_by_signal.load(Ordering::SeqCst) {
        (
            "process_cancelled",
            "terminated due to cancel signal".to_string(),
        )
    } else {
        match exec_result {
            Ok(report) if report.success => (
                "process_exited",
                format!("exit_code={:?}", report.exit_code),
            ),
            Ok(report) => (
                "process_failed",
                format!(
                    "process exited with code {:?}: {}",
                    report.exit_code,
                    report.stderr_tail.trim()
                ),
            ),
            Err(err) => ("process_failed", err.to_string()),
        }
    };
    // The workload can advance the state while it executes.
    reporter.report(event, message, None).await;
}

async fn send_worker_logs(
    client: &mut OrchestrationServiceClient<Channel>,
    batch: &mut Vec<v1::LogEntryMessage>,
    headers: &RequestHeaders,
) {
    if batch.is_empty() {
        return;
    }
    // The server deduplicates by log ID. Keep IDs, timestamps and ordering
    // unchanged even when the response to a committed batch was lost.
    let messages = Arc::new(std::mem::take(batch));
    let mut backoff = [50, 150].into_iter();
    loop {
        let records = Arc::clone(&messages);
        let stream =
            futures_util::stream::iter((0..records.len()).map(move |i| records[i].clone()));
        match client.stream_logs(auth_req(stream, headers)).await {
            Ok(_) => return,
            Err(err) => {
                if matches!(
                    err.code(),
                    tonic::Code::Unavailable | tonic::Code::DeadlineExceeded
                ) && let Some(delay) = backoff.next()
                {
                    tokio::time::sleep(Duration::from_millis(delay)).await;
                    continue;
                }
                tracing::warn!(error = %err, count = messages.len(), "worker failed to stream child logs");
                return;
            }
        }
    }
}

async fn finish_log_forwarder(flow_run_id: &str, mut forwarder: AbortOnDropHandle<()>) {
    match tokio::time::timeout(Duration::from_secs(5), &mut forwarder).await {
        Ok(Ok(())) => {}
        Ok(Err(err)) => tracing::warn!(%flow_run_id, error = %err, "worker log forwarder failed"),
        Err(_) => {
            // Dropping a JoinHandle alone would detach the task. Stop the
            // pending RPC before reporting the assignment's terminal event.
            forwarder.abort();
            let _ = forwarder.await;
            tracing::warn!(%flow_run_id, "timed out waiting for worker log forwarder to flush");
        }
    }
}

/// True for a cancellation, false if control of the job was lost.
async fn read_cancel_signal(stream: &mut tonic::Streaming<v1::ControlSignal>) -> bool {
    while let Ok(Some(signal)) = stream.message().await {
        if signal.signal_type == "cancel" {
            return true;
        }
    }
    false
}

struct AssignmentReporter<'a> {
    client: WorkerServiceClient<Channel>,
    worker_id: String,
    session_id: String,
    flow_run_id: &'a str,
    claim_version: i64,
    headers: &'a RequestHeaders,
}

impl AssignmentReporter<'_> {
    fn claim_request(&self) -> Request<v1::GpuClaimRequest> {
        auth_req(
            v1::GpuClaimRequest {
                worker_id: self.worker_id.clone(),
                session_id: self.session_id.clone(),
                flow_run_id: self.flow_run_id.to_string(),
                claim_version: self.claim_version,
            },
            self.headers,
        )
    }

    async fn activate(&mut self, binding: &mut crate::driver::GpuBinding) -> Result<()> {
        let req = self.claim_request();
        // Activation is not retryable: a lost reply is an uncertain outcome.
        let ids = rpc_with_timeout(self.client.activate_gpus(req))
            .await
            .map_err(|err| RustflowError::Internal(format!("GPU activation not confirmed: {err}")))?
            .into_inner()
            .device_uuids;
        let verified = async {
            let mut local = crate::gpu_agent::sample().await?;
            local.retain(|d| ids.contains(&d.uuid));
            let plan = rustflow_gpu_scheduler::plan(
                &local,
                &std::collections::HashSet::new(),
                &binding.request,
            )?;
            if ids.len() != binding.request.count as usize || plan.selected.len() != ids.len() {
                return Err(RustflowError::InvalidInput(
                    "allocated GPUs no longer satisfy request".into(),
                ));
            }
            Ok(())
        }
        .await;
        if let Err(err) = verified {
            self.release().await;
            return Err(err);
        }
        binding.ids = ids;
        Ok(())
    }

    async fn release(&self) {
        let result = retry_idempotent_rpc(|| {
            let mut client = self.client.clone();
            let req = self.claim_request();
            async move { client.release_gpus(req).await }
        })
        .await;
        if let Err(err) = result {
            tracing::error!(run=%self.flow_run_id,error=%err,"GPU release unconfirmed; check retained lease");
        }
    }

    async fn report(
        &mut self,
        event_kind: &str,
        message: String,
        expected_version: Option<i64>,
    ) -> bool {
        let flow_run_id = self.flow_run_id;
        let req = v1::ReportInfraEventRequest {
            worker_id: self.worker_id.clone(),
            flow_run_id: flow_run_id.to_string(),
            event_kind: event_kind.to_string(),
            message,
            occurred_at: Some(datetime_to_proto(now_utc())),
            session_id: self.session_id.clone(),
            expected_version,
        };
        // A versioned state transition can succeed at most once. A launch
        // event, by contrast, has no state change that would prevent replay.
        let response = if expected_version.is_some()
            && matches!(event_kind, "process_failed" | "process_cancelled")
        {
            retry_idempotent_rpc(|| {
                let mut client = self.client.clone();
                let request = auth_req(req.clone(), self.headers);
                async move { client.report_infra_event(request).await }
            })
            .await
        } else {
            rpc_with_timeout(self.client.report_infra_event(auth_req(req, self.headers))).await
        };
        match response {
            Ok(response) if response.get_ref().acknowledged => true,
            Ok(_) => {
                tracing::warn!(%flow_run_id, %event_kind, "server declined infra event");
                false
            }
            Err(err) => {
                tracing::warn!(%flow_run_id, %event_kind, error = %err, "failed to report infra event");
                false
            }
        }
    }

    /// Resolve outstanding cancellation while the worker still owns the
    /// unstarted assignment. The same session can claim a later retry of this run.
    async fn is_pending(&mut self, client: &OrchestrationServiceClient<Channel>) -> bool {
        let flow_run_id = self.flow_run_id;
        let lookup = retry_idempotent_rpc(|| {
            let mut client = client.clone();
            let request = auth_req(
                v1::GetFlowRunRequest {
                    flow_run_id: flow_run_id.to_string(),
                },
                self.headers,
            );
            async move { client.get_flow_run(request).await }
        });
        let current = match lookup.await {
            Ok(response) => response.into_inner(),
            Err(err) => {
                tracing::warn!(%flow_run_id, error = %err, "could not verify assignment before launch");
                return false;
            }
        };
        if current.id != flow_run_id {
            tracing::warn!(%flow_run_id, actual = %current.id, "server returned a different flow run");
            return false;
        }
        let state = current
            .state
            .and_then(|s| v1::StateType::try_from(s.state_type).ok());
        match state {
            Some(v1::StateType::Pending) if current.version == self.claim_version => true,
            // Cancelling is the first transition after our pending claim. Any
            // intervening transition belongs to another execution or its SDK.
            Some(v1::StateType::Cancelling)
                if self.claim_version.checked_add(1) == Some(current.version) =>
            {
                self.report(
                    "process_cancelled",
                    "cancelled before process spawn".to_string(),
                    Some(current.version),
                )
                .await;
                false
            }
            _ => {
                tracing::info!(
                    %flow_run_id, ?state, assigned_version = self.claim_version,
                    version = current.version, "skipping a stale assignment"
                );
                false
            }
        }
    }

    async fn report_before_launch(
        &mut self,
        client: &OrchestrationServiceClient<Channel>,
        signals: &mut tonic::Streaming<v1::ControlSignal>,
        event_kind: &str,
        message: String,
    ) -> bool {
        // Poll the control stream first. A cancellation may be queued while
        // the job is rendered or while an accepted start is still in flight.
        let flow_run_id = self.flow_run_id;
        tokio::select! {
            biased;
            cancelled = read_cancel_signal(signals) => {
                if !cancelled {
                    tracing::warn!(%flow_run_id, "lost control stream before launch");
                }
            }
            ack = self.report(event_kind, message, Some(self.claim_version)) => {
                if ack {
                    return true;
                }
            }
        }
        // Resolve any pending cancellation against the original claim only.
        self.is_pending(client).await;
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn opening_a_stream_times_out_without_limiting_its_lifetime() {
        let stalled = rpc_with_timeout::<()>(std::future::pending())
            .await
            .unwrap_err();
        assert_eq!(stalled.code(), tonic::Code::DeadlineExceeded);
        let idle = rpc_with_timeout(async { Ok(tokio::time::sleep(RPC_TIMEOUT * 2)) })
            .await
            .unwrap();
        idle.await;
    }

    #[tokio::test(start_paused = true)]
    async fn retry_attempts_share_one_rpc_deadline() {
        let start = tokio::time::Instant::now();
        let mut attempts = 0;
        let err = retry_idempotent_rpc(|| {
            attempts += 1;
            async {
                tokio::time::sleep(RPC_TIMEOUT / 2).await;
                Err::<(), _>(tonic::Status::unavailable("temporary"))
            }
        })
        .await
        .unwrap_err();
        assert_eq!(err.code(), tonic::Code::DeadlineExceeded);
        assert_eq!(attempts, 2);
        assert!(start.elapsed() < RPC_TIMEOUT + Duration::from_millis(20));
    }

    #[tokio::test(start_paused = true)]
    async fn log_flush_timeout_does_not_leave_a_detached_task() {
        let (tx, mut rx) = tokio::sync::oneshot::channel();
        let handle = AbortOnDropHandle::new(tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(60)).await;
            let _ = tx.send(());
        }));
        let start = tokio::time::Instant::now();
        finish_log_forwarder("run", handle).await;
        assert!(start.elapsed() < Duration::from_secs(6));
        assert_eq!(
            rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Closed)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn waits_for_pending_logs_within_the_flush_budget() {
        let (tx, mut rx) = tokio::sync::oneshot::channel();
        let handle = AbortOnDropHandle::new(tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(1)).await;
            tx.send(()).unwrap();
        }));
        finish_log_forwarder("run", handle).await;
        assert_eq!(rx.try_recv(), Ok(()));
    }

    #[test]
    fn worker_config_debug_redacts_api_key_and_rejects_invalid_header() {
        let cfg = WorkerConfig::new("http://127.0.0.1:4200", "default", "w1")
            .with_api_key(Some("secret-worker-key".to_string()));
        let dbg = format!("{cfg:?}");
        assert!(!dbg.contains("secret-worker-key"), "{dbg}");
        assert!(dbg.contains("[REDACTED]"), "{dbg}");
        assert!(matches!(
            parse_auth_header(Some("bad\r\nkey")),
            Err(RustflowError::Config(_))
        ));
    }
}
