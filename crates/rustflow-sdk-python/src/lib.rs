//! Thin PyO3 0.30 binding wrapping `rustflow-sdk-core` (`RustflowClient`, `LeaseGuard`, `LogBatcher`).
//!
//! Every blocking network operation releases the Python GIL via `py.detach(...)`.

use std::str::FromStr;
use std::sync::{Mutex, OnceLock};

use pyo3::exceptions::{PyNotImplementedError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use rustflow_core::{FlowRunId, LeaseId, RunState, StateType, TaskRunId, TransitionDecision};
use rustflow_proto::v1;
use rustflow_sdk_core::{ClientConfig, LeaseGuard, LogBatcher, LogSender, RustflowClient};
use tokio::runtime::{Builder, Runtime};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

fn runtime() -> PyResult<&'static Runtime> {
    static RT: OnceLock<std::result::Result<Runtime, String>> = OnceLock::new();
    match RT.get_or_init(|| {
        Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(|err| err.to_string())
    }) {
        Ok(rt) => Ok(rt),
        Err(err) => Err(PyRuntimeError::new_err(format!(
            "failed to initialize tokio runtime: {err}"
        ))),
    }
}

fn to_py_err(err: impl std::fmt::Display) -> PyErr {
    PyRuntimeError::new_err(err.to_string())
}

/// Active concurrency lease guard renewed automatically on a Tokio background task.
#[pyclass]
struct NativeLeaseGuard {
    inner: Mutex<Option<LeaseGuard>>,
}

#[pymethods]
impl NativeLeaseGuard {
    fn release(&self, py: Python<'_>) -> PyResult<bool> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner()).take();
        let Some(guard) = guard else {
            return Ok(false);
        };
        let rt = runtime()?;
        py.detach(move || rt.block_on(guard.release()))
            .map_err(to_py_err)
    }
}

/// Active flow run session owning a shared gRPC client, log batcher, and signal watcher.
#[pyclass]
struct NativeFlowSession {
    client: RustflowClient,
    flow_run_id: FlowRunId,
    flow_run_version: Mutex<i64>,
    log_sender: Mutex<Option<LogSender>>,
    log_batcher: Mutex<Option<LogBatcher>>,
    cancel_token: CancellationToken,
    signal_task: Mutex<Option<JoinHandle<()>>>,
}

#[pymethods]
impl NativeFlowSession {
    #[staticmethod]
    #[pyo3(signature = (endpoint, namespace, flow_name, run_name, parameters_json="{}", attach_flow_run_id=None, parent_task_run_id=None, root_flow_run_id=None, api_key=None, workspace=None))]
    #[allow(clippy::too_many_arguments)]
    fn start(
        py: Python<'_>,
        endpoint: String,
        namespace: String,
        flow_name: String,
        run_name: String,
        parameters_json: &str,
        attach_flow_run_id: Option<String>,
        parent_task_run_id: Option<String>,
        root_flow_run_id: Option<String>,
        api_key: Option<String>,
        workspace: Option<String>,
    ) -> PyResult<Self> {
        let rt = runtime()?;
        let params = parameters_json.to_string();

        let (client, flow_run_id, version, log_batcher, cancel_token, signal_task) =
            py.detach(move || {
                rt.block_on(async move {
                    let mut cfg = ClientConfig::new(endpoint);
                    if let Some(key) = api_key {
                        cfg = cfg.with_api_key(Some(key));
                    }
                    if let Some(ws) = workspace {
                        cfg = cfg.with_workspace(Some(ws));
                    }
                    cfg.log_flush_interval = std::time::Duration::from_millis(50);
                    let client = RustflowClient::connect(cfg).await?;

                    let created = if let Some(raw_id) = attach_flow_run_id {
                        let id = FlowRunId::from_str(&raw_id).map_err(|err| {
                            rustflow_core::RustflowError::InvalidInput(format!(
                                "invalid attach_flow_run_id: {err}"
                            ))
                        })?;
                        client.get_flow_run(id).await?
                    } else {
                        let flow = client
                            .get_or_create_flow(&namespace, &flow_name)
                            .await?;
                        client
                            .create_flow_run(v1::CreateFlowRunRequest {
                                flow_id: flow.id,
                                deployment_id: None,
                                work_pool_id: None,
                                parent_task_run_id,
                                root_flow_run_id,
                                name: run_name,
                                initial_state: Some(RunState::pending().into()),
                                parameters_json: params,
                                idempotency_key: None,
                            })
                            .await?
                    };

                    let flow_run_id = FlowRunId::from_str(&created.id).map_err(|err| {
                        rustflow_core::RustflowError::Serialization(format!(
                            "invalid flow_run_id: {err}"
                        ))
                    })?;

                    let log_batcher = LogBatcher::spawn(client.clone());
                    let cancel_token = CancellationToken::new();

                    let initial_signal_stream = client.subscribe_signals(flow_run_id).await?;
                    let signal_cancel = cancel_token.clone();
                    let signal_client = client.clone();
                    let signal_task = tokio::spawn(async move {
                        let mut current_stream = Some(initial_signal_stream);
                        loop {
                            if signal_cancel.is_cancelled() {
                                break;
                            }
                            let Some(mut stream) = current_stream.take() else {
                                tokio::select! {
                                    () = signal_cancel.cancelled() => break,
                                    () = tokio::time::sleep(std::time::Duration::from_millis(200)) => {}
                                }
                                if let Ok(latest) = signal_client.get_flow_run(flow_run_id).await
                                    && latest
                                        .state
                                        .as_ref()
                                        .and_then(|s| v1::StateType::try_from(s.state_type).ok())
                                        .and_then(|s| StateType::try_from(s).ok())
                                        .is_some_and(|st| {
                                            matches!(st, StateType::Cancelling | StateType::Cancelled)
                                        })
                                {
                                    signal_cancel.cancel();
                                    break;
                                }
                                current_stream = signal_client.subscribe_signals(flow_run_id).await.ok();
                                continue;
                            };
                            loop {
                                tokio::select! {
                                    () = signal_cancel.cancelled() => return,
                                    res = stream.message() => match res {
                                        Ok(Some(signal)) if signal.signal_type == "cancel" => {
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

                    let mut start_version = created.version;
                    let next_version = loop {
                        let (decision, ver) = match client
                            .propose_flow_run_state(
                                flow_run_id,
                                start_version,
                                RunState::running(),
                                None,
                            )
                            .await
                        {
                            Ok(res) => res,
                            Err(err) => {
                                signal_task.abort();
                                let _ = log_batcher.flush_and_close().await;
                                return Err(err);
                            }
                        };
                        match decision {
                            TransitionDecision::Accept { .. } => break ver,
                            TransitionDecision::Reject { replacement, .. }
                                if replacement.state_type == StateType::Running =>
                            {
                                break ver;
                            }
                            TransitionDecision::Delay { retry_after_ms, .. } => {
                                start_version = ver;
                                tokio::select! {
                                    () = cancel_token.cancelled() => {
                                        signal_task.abort();
                                        let _ = log_batcher.flush_and_close().await;
                                        return Err(rustflow_core::RustflowError::InvalidStateTransition(
                                            "flow run cancelled while awaiting start".to_string(),
                                        ));
                                    }
                                    () = tokio::time::sleep(std::time::Duration::from_millis(retry_after_ms.max(10))) => {}
                                }
                            }
                            TransitionDecision::Abort { reason } => {
                                signal_task.abort();
                                let _ = log_batcher.flush_and_close().await;
                                return Err(rustflow_core::RustflowError::InvalidStateTransition(
                                    format!("flow run aborted before start: {reason}"),
                                ));
                            }
                            TransitionDecision::Reject {
                                replacement,
                                reason,
                            } => {
                                signal_task.abort();
                                let _ = log_batcher.flush_and_close().await;
                                return Err(rustflow_core::RustflowError::InvalidStateTransition(
                                    format!(
                                        "flow run rejected to `{}` before start: {reason}",
                                        replacement.state_type
                                    ),
                                ));
                            }
                        }
                    };

                    Ok::<_, rustflow_core::RustflowError>((
                        client,
                        flow_run_id,
                        next_version,
                        log_batcher,
                        cancel_token,
                        signal_task,
                    ))
                })
            })
            .map_err(to_py_err)?;

        let log_sender = log_batcher.sender();
        Ok(Self {
            client,
            flow_run_id,
            flow_run_version: Mutex::new(version),
            log_sender: Mutex::new(Some(log_sender)),
            log_batcher: Mutex::new(Some(log_batcher)),
            cancel_token,
            signal_task: Mutex::new(Some(signal_task)),
        })
    }

    #[getter]
    fn flow_run_id(&self) -> String {
        self.flow_run_id.to_string()
    }

    fn is_cancelled(&self) -> bool {
        self.cancel_token.is_cancelled()
    }

    #[pyo3(signature = (level, logger_name, message, task_run_id=None))]
    fn emit_log(
        &self,
        level: String,
        logger_name: String,
        message: String,
        task_run_id: Option<String>,
    ) -> PyResult<()> {
        let parsed_task = match task_run_id {
            Some(raw) => Some(TaskRunId::from_str(&raw).map_err(to_py_err)?),
            None => None,
        };
        let guard = self.log_sender.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(ref sender) = *guard {
            sender.emit(
                Some(self.flow_run_id),
                parsed_task,
                level,
                logger_name,
                message,
            );
        }
        Ok(())
    }

    #[pyo3(signature = (task_key, name, cache_key=None, upstream_task_run_ids=None))]
    fn create_task_run(
        &self,
        py: Python<'_>,
        task_key: String,
        name: String,
        cache_key: Option<String>,
        upstream_task_run_ids: Option<Vec<String>>,
    ) -> PyResult<(String, i64)> {
        let rt = runtime()?;
        let client = self.client.clone();
        let flow_run_id = self.flow_run_id;
        let upstream = upstream_task_run_ids.unwrap_or_default();

        let msg = py
            .detach(move || {
                rt.block_on(client.create_task_run(v1::CreateTaskRunRequest {
                    flow_run_id: flow_run_id.to_string(),
                    task_key,
                    name,
                    cache_key,
                    upstream_task_run_ids: upstream,
                    initial_state: Some(RunState::pending().into()),
                    attempt: 1,
                }))
            })
            .map_err(to_py_err)?;

        Ok((msg.id, msg.version))
    }

    #[pyo3(signature = (task_run_id, expected_version, state_type, message=None, data_ref=None, details_json="{}"))]
    #[allow(clippy::too_many_arguments)]
    fn propose_task_state(
        &self,
        py: Python<'_>,
        task_run_id: String,
        expected_version: i64,
        state_type: String,
        message: Option<String>,
        data_ref: Option<String>,
        details_json: &str,
    ) -> PyResult<String> {
        let task_id = TaskRunId::from_str(&task_run_id).map_err(to_py_err)?;
        let st = StateType::from_str(&state_type).map_err(to_py_err)?;
        let details: serde_json::Value = if details_json.trim().is_empty() {
            serde_json::json!({})
        } else {
            serde_json::from_str(details_json).map_err(to_py_err)?
        };

        let mut state = RunState::new(st).with_details(details);
        if let Some(msg) = message {
            state = state.with_message(msg);
        }
        if let Some(uri) = data_ref {
            state = state.with_data_ref(uri);
        }

        let rt = runtime()?;
        let client = self.client.clone();
        let (decision, new_version) = py
            .detach(move || {
                rt.block_on(client.propose_task_run_state(task_id, expected_version, state, None))
            })
            .map_err(to_py_err)?;

        let payload = serde_json::json!({
            "decision": decision,
            "new_version": new_version,
        });
        serde_json::to_string(&payload).map_err(to_py_err)
    }

    fn start_lease_guard(&self, lease_id: String, ttl_ms: i64) -> PyResult<NativeLeaseGuard> {
        let rt = runtime()?;
        let _guard = rt.enter();
        let parsed = LeaseId::from_str(&lease_id).map_err(to_py_err)?;
        let lease_guard = LeaseGuard::spawn(self.client.clone(), parsed, ttl_ms);
        Ok(NativeLeaseGuard {
            inner: Mutex::new(Some(lease_guard)),
        })
    }

    #[pyo3(signature = (state_type, message=None))]
    fn finish(&self, py: Python<'_>, state_type: String, message: Option<String>) -> PyResult<u64> {
        let st = StateType::from_str(&state_type).map_err(to_py_err)?;
        let mut target = RunState::new(st);
        if let Some(msg) = message {
            if st == StateType::Paused {
                target = target.with_details(serde_json::json!({"rustflow_wait": msg}));
            } else {
                target = target.with_message(msg);
            }
        }

        let signal_task = self
            .signal_task
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        // Drop the session's sender clone BEFORE flushing so `LogBatcher`'s channel closes cleanly.
        drop(
            self.log_sender
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take(),
        );
        let log_batcher = self
            .log_batcher
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        let known_version = *self
            .flow_run_version
            .lock()
            .unwrap_or_else(|e| e.into_inner());

        let rt = runtime()?;
        let client = self.client.clone();
        let flow_run_id = self.flow_run_id;

        let accepted = py
            .detach(move || {
                rt.block_on(async move {
                    if target.state_type == StateType::Paused {
                        // Never retry a suspension against another assignment's
                        // version. An ambiguous response can already be followed
                        // by a new worker claiming the same run.
                        if let Some(handle) = signal_task {
                            handle.abort();
                        }
                        let flushed = if let Some(batcher) = log_batcher {
                            batcher.flush_and_close().await?
                        } else {
                            0
                        };
                        let (decision, _) = client.propose_flow_run_state(
                            flow_run_id, known_version, target, None
                        ).await?;
                        return match decision {
                            TransitionDecision::Accept { state } if state.state_type == StateType::Paused => Ok(flushed),
                            _ => Err(rustflow_core::RustflowError::Conflict("wait suspension was not accepted".into())),
                        };
                    }
                    for attempt in 0..3 {
                        let latest_state = match client.get_flow_run(flow_run_id).await {
                            Ok(run) => {
                                let current_st = run
                                    .state
                                    .as_ref()
                                    .and_then(|s| v1::StateType::try_from(s.state_type).ok())
                                    .and_then(|s| StateType::try_from(s).ok());
                                if current_st.is_some_and(StateType::is_terminal) {
                                    None
                                } else {
                                    Some((run.version, current_st))
                                }
                            }
                            Err(_) if attempt == 0 => Some((known_version, None)),
                            Err(err) => {
                                eprintln!(
                                    "rustflow warning: failed fetching flow run state for finish {flow_run_id}: {err}"
                                );
                                None
                            }
                        };

                        let Some((ver, current_st)) = latest_state else {
                            break;
                        };
                        let effective_target = if current_st == Some(StateType::Cancelling)
                            && target.state_type == StateType::Completed
                        {
                            RunState::cancelled().with_message("cancelled during execution")
                        } else {
                            target.clone()
                        };
                        match client
                            .propose_flow_run_state(flow_run_id, ver, effective_target, None)
                            .await
                        {
                            Ok((TransitionDecision::Abort { reason }, _)) => {
                                eprintln!(
                                    "rustflow warning: terminal transition aborted for {flow_run_id}: {reason}"
                                );
                                break;
                            }
                            Ok(_) => break,
                            Err(
                                rustflow_core::RustflowError::Conflict(_)
                                | rustflow_core::RustflowError::VersionMismatch { .. },
                            ) if attempt < 2 => continue,
                            Err(err) => {
                                eprintln!(
                                    "rustflow warning: failed terminal transition for {flow_run_id}: {err}"
                                );
                                break;
                            }
                        }
                    }

                    if let Some(handle) = signal_task {
                        handle.abort();
                    }

                    if let Some(batcher) = log_batcher {
                        batcher.flush_and_close().await
                    } else {
                        Ok(0)
                    }
                })
            })
            .map_err(to_py_err)?;

        Ok(accepted)
    }
}

impl Drop for NativeFlowSession {
    fn drop(&mut self) {
        if let Some(handle) = self
            .signal_task
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            handle.abort();
        }
        let _ = self
            .log_sender
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
    }
}

/// GIL-releasing gRPC worker client powering atomic `flow.serve()` claiming and heartbeats.
#[pyclass]
struct NativeWorkerClient {
    client: RustflowClient,
    worker_id: String,
    session_id: String,
    work_pool_id: String,
    heartbeat_interval_ms: u64,
}

#[pymethods]
impl NativeWorkerClient {
    #[staticmethod]
    #[pyo3(signature = (endpoint, work_pool_name, worker_name, metadata_json="{}", api_key=None, workspace=None))]
    #[allow(clippy::too_many_arguments)]
    fn connect_and_register(
        py: Python<'_>,
        endpoint: String,
        work_pool_name: String,
        worker_name: String,
        metadata_json: &str,
        api_key: Option<String>,
        workspace: Option<String>,
    ) -> PyResult<Self> {
        let metadata: serde_json::Value = if metadata_json.trim().is_empty() {
            serde_json::json!({})
        } else {
            serde_json::from_str(metadata_json).map_err(to_py_err)?
        };
        let rt = runtime()?;
        let (client, reg) = py
            .detach(move || {
                rt.block_on(async move {
                    let mut cfg = ClientConfig::new(endpoint);
                    if let Some(key) = api_key {
                        cfg = cfg.with_api_key(Some(key));
                    }
                    if let Some(ws) = workspace {
                        cfg = cfg.with_workspace(Some(ws));
                    }
                    let client = RustflowClient::connect(cfg).await?;
                    let reg = client
                        .register_worker(work_pool_name, worker_name, metadata)
                        .await?;
                    Ok::<_, rustflow_core::RustflowError>((client, reg))
                })
            })
            .map_err(to_py_err)?;

        Ok(Self {
            client,
            worker_id: reg.worker_id,
            session_id: reg.session_id,
            work_pool_id: reg.work_pool_id,
            heartbeat_interval_ms: reg.heartbeat_interval_ms,
        })
    }

    #[getter]
    fn worker_id(&self) -> String {
        self.worker_id.clone()
    }

    #[getter]
    fn session_id(&self) -> String {
        self.session_id.clone()
    }

    #[getter]
    fn work_pool_id(&self) -> String {
        self.work_pool_id.clone()
    }

    #[getter]
    fn heartbeat_interval_ms(&self) -> u64 {
        self.heartbeat_interval_ms
    }

    #[pyo3(signature = (status="online", active_runs=0))]
    fn heartbeat(&self, py: Python<'_>, status: &str, active_runs: u32) -> PyResult<()> {
        let rt = runtime()?;
        let client = self.client.clone();
        let worker_id = self.worker_id.clone();
        let session_id = self.session_id.clone();
        let status = status.to_string();
        py.detach(move || {
            rt.block_on(async move {
                let _ = client
                    .heartbeat_worker(worker_id, session_id, status, active_runs)
                    .await?;
                Ok::<_, rustflow_core::RustflowError>(())
            })
        })
        .map_err(to_py_err)
    }

    #[pyo3(signature = (limit=1, *, deployment_id=None, max_concurrent=None))]
    fn poll_work(
        &self,
        py: Python<'_>,
        limit: u32,
        deployment_id: Option<String>,
        max_concurrent: Option<u32>,
    ) -> PyResult<Vec<String>> {
        let rt = runtime()?;
        let client = self.client.clone();
        let worker_id = self.worker_id.clone();
        let session_id = self.session_id.clone();
        let work_pool_id = self.work_pool_id.clone();
        let assignments = match (deployment_id, max_concurrent) {
            (Some(deployment_id), Some(max_concurrent)) => py
                .detach(move || {
                    rt.block_on(client.poll_deployment_work(v1::PollDeploymentWorkRequest {
                        worker_id,
                        session_id,
                        work_pool_id,
                        limit,
                        deployment_id,
                        max_concurrent,
                    }))
                })
                .map_err(|err| match err {
                    rustflow_core::RustflowError::Config(message) => {
                        PyNotImplementedError::new_err(message)
                    }
                    other => to_py_err(other),
                })?,
            (None, None) => py
                .detach(move || {
                    rt.block_on(client.poll_work(worker_id, session_id, work_pool_id, limit))
                })
                .map_err(to_py_err)?,
            _ => {
                return Err(PyValueError::new_err(
                    "deployment_id and max_concurrent must be supplied together",
                ));
            }
        };

        let mut out = Vec::with_capacity(assignments.len());
        for a in assignments {
            let Some(fr) = a.flow_run else {
                continue;
            };
            let item = serde_json::json!({
                "flow_run_id": fr.id,
                "flow_id": fr.flow_id,
                "deployment_id": fr.deployment_id,
                "parameters_json": fr.parameters_json,
                "entrypoint": a.entrypoint,
                "working_dir": a.working_dir,
                "pull_steps_json": a.pull_steps_json,
            });
            out.push(serde_json::to_string(&item).map_err(to_py_err)?);
        }
        Ok(out)
    }

    fn report_infra_event(
        &self,
        py: Python<'_>,
        flow_run_id: String,
        event_kind: String,
        message: String,
    ) -> PyResult<()> {
        let rt = runtime()?;
        let client = self.client.clone();
        let worker_id = self.worker_id.clone();
        let session_id = self.session_id.clone();
        py.detach(move || {
            rt.block_on(client.report_infra_event(
                worker_id,
                session_id,
                flow_run_id,
                event_kind,
                message,
            ))
        })
        .map_err(to_py_err)
    }
}

#[pyclass]
struct NativeDag(rustflow_core::DagScheduler);

#[pymethods]
impl NativeDag {
    #[new]
    fn new(py: Python<'_>, parents: Vec<Vec<usize>>) -> PyResult<Self> {
        py.detach(move || rustflow_core::DagScheduler::new(&parents))
            .map(Self)
            .map_err(|err| PyValueError::new_err(err.to_string()))
    }

    fn take_ready(&mut self) -> Option<usize> {
        self.0.take_ready()
    }

    fn finish(&mut self, index: usize) -> PyResult<()> {
        self.0.finish(index).map_err(to_py_err)
    }
}

#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<NativeDag>()?;
    m.add_class::<NativeFlowSession>()?;
    m.add_class::<NativeLeaseGuard>()?;
    m.add_class::<NativeWorkerClient>()?;
    Ok(())
}
