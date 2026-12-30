//! Pull+Push worker loop registering with `WorkerService`, streaming assignments,
//! heartbeating, and executing workloads via an [`InfraDriver`].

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
use tonic::transport::{Channel, Endpoint};

use crate::driver::{InfraDriver, LogLine};
use crate::template::{DeploymentTemplateContext, render_job_template_with_context};

/// Configuration for a [`RustflowWorker`] instance.
#[derive(Clone, Debug)]
pub struct WorkerConfig {
    pub api_url: String,
    pub work_pool_name: String,
    pub worker_name: String,
    pub api_key: Option<String>,
    pub max_concurrent: usize,
    pub reconnect_delay: Duration,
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

fn auth_req<T>(payload: T, api_key: Option<&str>) -> Request<T> {
    let mut req = Request::new(payload);
    if let Some(key) = api_key
        && let Ok(val) = format!("Bearer {key}").parse()
    {
        req.metadata_mut().insert("authorization", val);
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
        let endpoint = Endpoint::from_shared(self.config.api_url.clone())
            .map_err(|err| RustflowError::Config(format!("invalid api_url: {err}")))?
            .connect_timeout(Duration::from_secs(5));
        endpoint
            .connect()
            .await
            .map_err(|err| RustflowError::Internal(format!("worker failed to connect: {err}")))
    }

    /// Registers, heartbeats, streams work assignments, and executes them until `shutdown`.
    pub async fn run(self, shutdown: CancellationToken) -> Result<()> {
        let channel = self.connect().await?;
        let mut client = WorkerServiceClient::new(channel.clone());

        let metadata_json = serde_json::json!({
            "driver": self.driver.driver_type(),
            "max_concurrent": self.config.max_concurrent,
        })
        .to_string();

        let api_key = self.config.api_key.clone();
        let reg = client
            .register_worker(auth_req(
                v1::RegisterWorkerRequest {
                    work_pool_name: self.config.work_pool_name.clone(),
                    worker_name: self.config.worker_name.clone(),
                    metadata_json,
                },
                api_key.as_deref(),
            ))
            .await
            .map_err(|err| RustflowError::Internal(format!("worker registration failed: {err}")))?
            .into_inner();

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

        let hb_cancel = shutdown.child_token();
        let hb_active = active_runs.clone();
        let hb_worker_id = worker_id.clone();
        let hb_api_key = api_key.clone();
        let mut hb_client = WorkerServiceClient::new(channel.clone());
        let hb_handle = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(heartbeat_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    () = hb_cancel.cancelled() => break,
                    _ = ticker.tick() => {
                        let req = v1::HeartbeatRequest {
                            worker_id: hb_worker_id.clone(),
                            status: "online".to_string(),
                            active_runs: hb_active.load(Ordering::SeqCst),
                        };
                        if let Err(err) = hb_client.heartbeat(auth_req(req, hb_api_key.as_deref())).await {
                            tracing::warn!(error = %err, "worker heartbeat failed");
                        }
                    }
                }
            }
        });

        let mut job_tasks = tokio::task::JoinSet::new();

        while !shutdown.is_cancelled() {
            let stream_res = client
                .stream_work(auth_req(
                    v1::StreamWorkRequest {
                        worker_id: worker_id.clone(),
                        work_pool_id: work_pool_id.clone(),
                        max_concurrent: u32::try_from(self.config.max_concurrent.max(1))
                            .unwrap_or(u32::MAX),
                    },
                    api_key.as_deref(),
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
                tokio::select! {
                    () = shutdown.cancelled() => break,
                    msg = stream.message() => match msg {
                        Ok(Some(assignment)) => {
                            let permit = tokio::select! {
                                () = shutdown.cancelled() => break,
                                p = semaphore.clone().acquire_owned() => match p {
                                    Ok(permit) => permit,
                                    Err(_) => break,
                                },
                            };

                            let driver = self.driver.clone();
                            let api_url = self.config.api_url.clone();
                            let job_api_key = api_key.clone();
                            let w_id = worker_id.clone();
                            let task_channel = channel.clone();
                            let task_active = active_runs.clone();
                            let job_cancel = shutdown.child_token();

                            job_tasks.spawn(async move {
                                let _permit = permit;
                                task_active.fetch_add(1, Ordering::SeqCst);
                                execute_assignment(
                                    driver,
                                    task_channel,
                                    w_id,
                                    api_url,
                                    job_api_key,
                                    assignment,
                                    job_cancel,
                                )
                                .await;
                                task_active.fetch_sub(1, Ordering::SeqCst);
                            });
                        }
                        Ok(None) => {
                            tracing::info!("StreamWork closed by server; reconnecting");
                            break;
                        }
                        Err(err) => {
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

        while job_tasks.join_next().await.is_some() {}
        let _ = hb_handle.await;
        Ok(())
    }
}

async fn execute_assignment(
    driver: Arc<dyn InfraDriver>,
    channel: Channel,
    worker_id: String,
    api_url: String,
    api_key: Option<String>,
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
                api_key.as_deref(),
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
        api_key.as_deref(),
    )
    .await;

    let cancelled_by_signal = Arc::new(AtomicBool::new(false));
    let mut orch_client = OrchestrationServiceClient::new(channel);
    let signal_req = auth_req(
        v1::SubscribeSignalsRequest {
            flow_run_id: flow_run_id.clone(),
        },
        api_key.as_deref(),
    );
    let signal_stream = orch_client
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
            api_key.as_deref(),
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
            api_key.as_deref(),
        )
        .await;
        return;
    }

    let signal_flag = cancelled_by_signal.clone();
    let signal_cancel = cancel.clone();
    let signal_handle = tokio::spawn(async move {
        if let Some(mut stream) = signal_stream {
            while let Ok(Some(signal)) = stream.message().await {
                if signal.signal_type == "cancel" {
                    signal_flag.store(true, Ordering::SeqCst);
                    signal_cancel.cancel();
                    break;
                }
            }
        }
    });

    let mut orch_log_client = orch_client.clone();
    let log_api_key = api_key.clone();
    let log_flow_run_id = flow_run_id.clone();
    let logger_name = format!("worker.{}", driver.driver_type());
    let (log_tx, mut log_rx) = tokio::sync::mpsc::unbounded_channel::<LogLine>();
    let log_forwarder = tokio::spawn(async move {
        let mut batch: Vec<v1::LogEntryMessage> = Vec::with_capacity(32);
        let mut flush_tick = tokio::time::interval(Duration::from_millis(100));
        flush_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        let flush = |client: &mut OrchestrationServiceClient<Channel>,
                     items: &mut Vec<v1::LogEntryMessage>,
                     key: Option<&str>| {
            let drained = std::mem::take(items);
            let mut c = client.clone();
            let owned_key = key.map(str::to_string);
            async move {
                if drained.is_empty() {
                    return;
                }
                let req = auth_req(futures_util::stream::iter(drained), owned_key.as_deref());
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
                            flush(&mut orch_log_client, &mut batch, log_api_key.as_deref()).await;
                        }
                    }
                    None => {
                        flush(&mut orch_log_client, &mut batch, log_api_key.as_deref()).await;
                        break;
                    }
                },
                _ = flush_tick.tick() => {
                    flush(&mut orch_log_client, &mut batch, log_api_key.as_deref()).await;
                }
            }
        }
    });

    let exec_result = driver
        .execute_with_logs(rendered, cancel, Some(log_tx))
        .await;
    signal_handle.abort();
    let _ = log_forwarder.await;

    if cancelled_by_signal.load(Ordering::SeqCst) {
        report_event(
            &mut client,
            &worker_id,
            &flow_run_id,
            "process_cancelled",
            "terminated due to cancel signal".to_string(),
            api_key.as_deref(),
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
                api_key.as_deref(),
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
                api_key.as_deref(),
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
                api_key.as_deref(),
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
    api_key: Option<&str>,
) {
    let req = v1::ReportInfraEventRequest {
        worker_id: worker_id.to_string(),
        flow_run_id: flow_run_id.to_string(),
        event_kind: event_kind.to_string(),
        message,
        occurred_at: Some(datetime_to_proto(now_utc())),
    };
    if let Err(err) = client.report_infra_event(auth_req(req, api_key)).await {
        tracing::warn!(%flow_run_id, %event_kind, error = %err, "failed to report infra event");
    }
}
