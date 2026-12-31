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
    pub max_concurrent: usize,
    pub reconnect_delay: Duration,
    pub drain_timeout: Duration,
    pub retry_startup: bool,
}

impl fmt::Debug for WorkerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkerConfig")
            .field("api_url", &self.api_url)
            .field("work_pool_name", &self.work_pool_name)
            .field("worker_name", &self.worker_name)
            .field("api_key", &self.api_key.as_deref().map(|_| "[REDACTED]"))
            .field("max_concurrent", &self.max_concurrent)
            .field("reconnect_delay", &self.reconnect_delay)
            .field("drain_timeout", &self.drain_timeout)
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
        Self {
            api_url: api_url.into(),
            work_pool_name: work_pool_name.into(),
            worker_name: worker_name.into(),
            api_key,
            max_concurrent: 4,
            reconnect_delay: Duration::from_secs(2),
            drain_timeout: Duration::from_secs(30),
            retry_startup: false,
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

fn auth_req<T>(payload: T, header_val: Option<&MetadataValue<Ascii>>) -> Request<T> {
    let mut req = Request::new(payload);
    if let Some(val) = header_val {
        req.metadata_mut().insert("authorization", val.clone());
    }
    req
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

    async fn connect(&self) -> Result<Channel> {
        let mut endpoint = Endpoint::from_shared(self.config.api_url.clone())
            .map_err(|err| RustflowError::Config(format!("invalid api_url: {err}")))?
            .connect_timeout(Duration::from_secs(5));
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

    /// Registers, heartbeats, streams work assignments, and executes them until `shutdown`.
    pub async fn run(self, shutdown: CancellationToken) -> Result<()> {
        let api_key = self.config.api_key.clone();
        let auth_header = parse_auth_header(api_key.as_deref())?;

        let metadata_json = serde_json::json!({
            "driver": self.driver.driver_type(),
            "max_concurrent": self.config.max_concurrent,
        })
        .to_string();

        let (channel, mut client, reg) = loop {
            match self.connect().await {
                Ok(ch) => {
                    let mut c = WorkerServiceClient::new(ch.clone());
                    let res = c
                        .register_worker(auth_req(
                            v1::RegisterWorkerRequest {
                                work_pool_name: self.config.work_pool_name.clone(),
                                worker_name: self.config.worker_name.clone(),
                                metadata_json: metadata_json.clone(),
                            },
                            auth_header.as_ref(),
                        ))
                        .await
                        .map_err(|err| {
                            RustflowError::Internal(format!("worker registration failed: {err}"))
                        });
                    match res {
                        Ok(resp) => break (ch, c, resp.into_inner()),
                        Err(err) if self.config.retry_startup => {
                            tracing::warn!(error = %err, "worker registration failed; retrying startup");
                            tokio::select! {
                                () = shutdown.cancelled() => return Ok(()),
                                () = tokio::time::sleep(self.config.reconnect_delay) => {}
                            }
                        }
                        Err(err) => return Err(err),
                    }
                }
                Err(err) if self.config.retry_startup => {
                    tracing::warn!(error = %err, "worker connection failed; retrying startup");
                    tokio::select! {
                        () = shutdown.cancelled() => return Ok(()),
                        () = tokio::time::sleep(self.config.reconnect_delay) => {}
                    }
                }
                Err(err) => return Err(err),
            }
        };

        let worker_id = reg.worker_id;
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
        let draining = Arc::new(AtomicBool::new(false));
        let hb_draining = draining.clone();
        let jobs_cancel = CancellationToken::new();
        let hb_active = active_runs.clone();
        let hb_worker_id = worker_id.clone();
        let hb_auth = auth_header.clone();
        let mut hb_client = WorkerServiceClient::new(channel.clone());
        let hb_handle = tokio::spawn(async move {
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
                            worker_id: hb_worker_id.clone(),
                            status: status.to_string(),
                            active_runs: hb_active.load(Ordering::SeqCst),
                        };
                        if let Err(err) = hb_client.heartbeat(auth_req(req, hb_auth.as_ref())).await {
                            tracing::warn!(error = %err, "worker heartbeat failed");
                        }
                    }
                }
            }
        });

        let mut job_tasks = tokio::task::JoinSet::new();

        while !shutdown.is_cancelled() {
            while job_tasks.try_join_next().is_some() {}

            let stream_res = client
                .stream_work(auth_req(
                    v1::StreamWorkRequest {
                        worker_id: worker_id.clone(),
                        work_pool_id: work_pool_id.clone(),
                        max_concurrent: u32::try_from(self.config.max_concurrent.max(1))
                            .unwrap_or(u32::MAX),
                    },
                    auth_header.as_ref(),
                ))
                .await;

            let mut stream = match stream_res {
                Ok(resp) => resp.into_inner(),
                Err(err) => {
                    tracing::warn!(error = %err, "StreamWork failed; reconnecting");
                    tokio::select! {
                        () = shutdown.cancelled() => break,
                        () = tokio::time::sleep(self.config.reconnect_delay) => continue,
                    }
                }
            };

            loop {
                let permit = tokio::select! {
                    () = shutdown.cancelled() => break,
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
                    Some(_) = job_tasks.join_next(), if !job_tasks.is_empty() => {
                        drop(permit);
                    }
                    msg = stream.message() => match msg {
                        Ok(Some(assignment)) => {
                            while job_tasks.try_join_next().is_some() {}

                            let driver = self.driver.clone();
                            let api_url = self.config.api_url.clone();
                            let job_api_key = api_key.clone();
                            let job_auth = auth_header.clone();
                            let w_id = worker_id.clone();
                            let task_channel = channel.clone();
                            let task_active = active_runs.clone();
                            let job_cancel = jobs_cancel.child_token();

                            job_tasks.spawn(async move {
                                let _permit = permit;
                                task_active.fetch_add(1, Ordering::SeqCst);
                                execute_assignment(
                                    driver,
                                    task_channel,
                                    w_id,
                                    api_url,
                                    job_api_key,
                                    job_auth,
                                    assignment,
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
                            tracing::warn!(error = %err, "StreamWork error; reconnecting");
                            break;
                        }
                    }
                }
            }

            if !shutdown.is_cancelled() {
                tokio::select! {
                    () = shutdown.cancelled() => break,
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
            let mut drain_hb_client = WorkerServiceClient::new(channel.clone());
            let _ = tokio::time::timeout(
                Duration::from_secs(2),
                drain_hb_client.heartbeat(auth_req(
                    v1::HeartbeatRequest {
                        worker_id: worker_id.clone(),
                        status: "draining".to_string(),
                        active_runs: remaining_active,
                    },
                    auth_header.as_ref(),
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

        let mut final_hb_client = WorkerServiceClient::new(channel);
        let _ = tokio::time::timeout(
            Duration::from_secs(2),
            final_hb_client.heartbeat(auth_req(
                v1::HeartbeatRequest {
                    worker_id,
                    status: "offline".to_string(),
                    active_runs: 0,
                },
                auth_header.as_ref(),
            )),
        )
        .await;
        Ok(())
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_assignment(
    driver: Arc<dyn InfraDriver>,
    channel: Channel,
    worker_id: String,
    api_url: String,
    api_key: Option<String>,
    auth_header: Option<MetadataValue<Ascii>>,
    assignment: v1::WorkAssignment,
    cancel: CancellationToken,
) {
    let mut client = WorkerServiceClient::new(channel.clone());
    let Some(flow_run) = assignment.flow_run else {
        tracing::warn!("received WorkAssignment without flow_run payload");
        return;
    };
    let flow_run_id = flow_run.id.clone();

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
            report_event(
                &mut client,
                &worker_id,
                &flow_run_id,
                "process_failed",
                format!("template render failed: {err}"),
                auth_header.as_ref(),
            )
            .await;
            return;
        }
    };
    if let Some(ref key) = api_key {
        rendered
            .env
            .entry("RUSTFLOW_API_KEY".to_string())
            .or_insert_with(|| key.clone());
    }

    report_event(
        &mut client,
        &worker_id,
        &flow_run_id,
        "process_started",
        format!("spawning {:?}", rendered.command),
        auth_header.as_ref(),
    )
    .await;

    let cancelled_by_signal = Arc::new(AtomicBool::new(false));
    let mut orch_client = OrchestrationServiceClient::new(channel);
    let signal_req = auth_req(
        v1::SubscribeSignalsRequest {
            flow_run_id: flow_run_id.clone(),
        },
        auth_header.as_ref(),
    );
    let initial_signal_stream = orch_client
        .subscribe_signals(signal_req)
        .await
        .ok()
        .map(tonic::Response::into_inner);

    // Check run state AFTER subscribing so a cancel issued right before spawn is never missed.
    if let Ok(resp) = orch_client
        .get_flow_run(auth_req(
            v1::GetFlowRunRequest {
                flow_run_id: flow_run_id.clone(),
            },
            auth_header.as_ref(),
        ))
        .await
        && let Some(state) = resp.into_inner().state
        && matches!(
            v1::StateType::try_from(state.state_type).ok(),
            Some(v1::StateType::Cancelling | v1::StateType::Cancelled)
        )
    {
        report_event(
            &mut client,
            &worker_id,
            &flow_run_id,
            "process_cancelled",
            "cancelled before process spawn".to_string(),
            auth_header.as_ref(),
        )
        .await;
        return;
    }

    let signal_flag = cancelled_by_signal.clone();
    let signal_cancel = cancel.clone();
    let signal_stop = CancellationToken::new();
    let task_signal_stop = signal_stop.clone();
    let mut signal_orch = orch_client.clone();
    let signal_flow_run_id = flow_run_id.clone();
    let signal_auth = auth_header.clone();
    let signal_handle = tokio::spawn(async move {
        let mut current_stream = initial_signal_stream;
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
                    signal_auth.as_ref(),
                );
                current_stream = signal_orch
                    .subscribe_signals(req)
                    .await
                    .ok()
                    .map(tonic::Response::into_inner);
                continue;
            };

            loop {
                tokio::select! {
                    () = task_signal_stop.cancelled() => return,
                    res = stream.message() => match res {
                        Ok(Some(signal)) if signal.signal_type == "cancel" => {
                            signal_flag.store(true, Ordering::SeqCst);
                            signal_cancel.cancel();
                            return;
                        }
                        Ok(Some(_)) => {}
                        Ok(None) | Err(_) => break,
                    }
                }
            }
        }
    });

    let mut orch_log_client = orch_client.clone();
    let log_auth = auth_header.clone();
    let log_flow_run_id = flow_run_id.clone();
    let logger_name = format!("worker.{}", driver.driver_type());
    let (log_tx, mut log_rx) = tokio::sync::mpsc::unbounded_channel::<LogLine>();
    let log_forwarder = tokio::spawn(async move {
        let mut batch: Vec<v1::LogEntryMessage> = Vec::with_capacity(32);
        let mut flush_tick = tokio::time::interval(Duration::from_millis(100));
        flush_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        let flush = |client: &mut OrchestrationServiceClient<Channel>,
                     items: &mut Vec<v1::LogEntryMessage>,
                     header_val: Option<&MetadataValue<Ascii>>| {
            let drained = std::mem::take(items);
            let mut c = client.clone();
            let owned_hdr = header_val.cloned();
            async move {
                if drained.is_empty() {
                    return;
                }
                let req = auth_req(futures_util::stream::iter(drained), owned_hdr.as_ref());
                if let Err(err) = c.stream_logs(req).await {
                    tracing::warn!(error = %err, "worker failed to stream child logs");
                }
            }
        };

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
                            flush(&mut orch_log_client, &mut batch, log_auth.as_ref()).await;
                        }
                    }
                    None => {
                        flush(&mut orch_log_client, &mut batch, log_auth.as_ref()).await;
                        break;
                    }
                },
                _ = flush_tick.tick() => {
                    flush(&mut orch_log_client, &mut batch, log_auth.as_ref()).await;
                }
            }
        }
    });

    let exec_result = driver
        .execute_with_logs(rendered, cancel, Some(log_tx))
        .await;
    signal_stop.cancel();
    signal_handle.abort();
    let _ = log_forwarder.await;

    if cancelled_by_signal.load(Ordering::SeqCst) {
        report_event(
            &mut client,
            &worker_id,
            &flow_run_id,
            "process_cancelled",
            "terminated due to cancel signal".to_string(),
            auth_header.as_ref(),
        )
        .await;
        return;
    }

    match exec_result {
        Ok(report) if report.success => {
            report_event(
                &mut client,
                &worker_id,
                &flow_run_id,
                "process_exited",
                format!("exit_code={:?}", report.exit_code),
                auth_header.as_ref(),
            )
            .await;
        }
        Ok(report) => {
            let msg = format!(
                "process exited with code {:?}: {}",
                report.exit_code,
                report.stderr_tail.trim()
            );
            report_event(
                &mut client,
                &worker_id,
                &flow_run_id,
                "process_failed",
                msg,
                auth_header.as_ref(),
            )
            .await;
        }
        Err(err) => {
            report_event(
                &mut client,
                &worker_id,
                &flow_run_id,
                "process_failed",
                err.to_string(),
                auth_header.as_ref(),
            )
            .await;
        }
    }
}

async fn report_event(
    client: &mut WorkerServiceClient<Channel>,
    worker_id: &str,
    flow_run_id: &str,
    event_kind: &str,
    message: String,
    auth_header: Option<&MetadataValue<Ascii>>,
) {
    let req = v1::ReportInfraEventRequest {
        worker_id: worker_id.to_string(),
        flow_run_id: flow_run_id.to_string(),
        event_kind: event_kind.to_string(),
        message,
        occurred_at: Some(datetime_to_proto(now_utc())),
    };
    if let Err(err) = client.report_infra_event(auth_req(req, auth_header)).await {
        tracing::warn!(%flow_run_id, %event_kind, error = %err, "failed to report infra event");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
