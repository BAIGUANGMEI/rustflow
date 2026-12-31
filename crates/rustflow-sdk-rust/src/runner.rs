//! High-level flow execution lifecycle driver wrapping `rustflow-sdk-core`.

use std::future::Future;
use std::str::FromStr;

use rustflow_core::{FlowRunId, RunState, RustflowError, StateType, TransitionDecision};
use rustflow_proto::v1;
use rustflow_sdk_core::{LogBatcher, RustflowClient};
use tokio_util::sync::CancellationToken;

use crate::context::FlowContext;
use crate::error::SdkError;
use crate::options::FlowOptions;

/// Completed flow execution metadata and return value.
#[derive(Clone, Debug)]
pub struct FlowExecution<T> {
    pub flow_run_id: FlowRunId,
    pub output: T,
}

/// Entrypoint for executing dynamic flows backed by a `rustflow` server.
#[derive(Clone, Debug)]
pub struct FlowRunner;

impl FlowRunner {
    /// Registers the flow, creates a flow run, watches live control signals,
    /// batches logs, runs `body`, and transitions the flow run to its terminal state.
    pub async fn run<T, F, Fut>(
        client: &RustflowClient,
        opts: FlowOptions,
        body: F,
    ) -> Result<FlowExecution<T>, SdkError>
    where
        F: FnOnce(FlowContext) -> Fut,
        Fut: Future<Output = Result<T, SdkError>>,
    {
        let created = if let Some(attach_id) = opts.attach_flow_run_id {
            client.get_flow_run(attach_id).await?
        } else {
            let flow = if opts.labels.is_null() {
                client
                    .get_or_create_flow(&opts.namespace, &opts.flow_name)
                    .await?
            } else {
                client
                    .upsert_flow(&opts.namespace, &opts.flow_name, opts.labels)
                    .await?
            };

            let parameters_json = serde_json::to_string(&opts.parameters)
                .map_err(|err| RustflowError::Serialization(err.to_string()))?;

            let keyed = opts.idempotency_key.is_some();
            let run = client
                .create_flow_run(v1::CreateFlowRunRequest {
                    flow_id: flow.id.clone(),
                    deployment_id: None,
                    work_pool_id: None,
                    parent_task_run_id: None,
                    root_flow_run_id: None,
                    name: opts.run_name,
                    initial_state: Some(RunState::pending().into()),
                    parameters_json,
                    idempotency_key: opts.idempotency_key,
                })
                .await?;
            // An RPC retry may recover an unstarted Pending run. Once it
            // starts, proposing Running again would execute the body twice.
            if keyed && !can_start_keyed_run(&run, &flow.id, &opts.parameters) {
                return Err(SdkError::Aborted(
                    "idempotency key already belongs to a started or incompatible flow run".into(),
                ));
            }
            run
        };

        let flow_run_id = FlowRunId::from_str(&created.id)
            .map_err(|err| RustflowError::Serialization(format!("invalid flow_run_id: {err}")))?;
        let mut version = created.version;

        let log_batcher = LogBatcher::spawn(client.clone());
        let cancel_token = CancellationToken::new();

        // Start listening for live cancellation/control signals over gRPC server-streaming RPC,
        // reconnecting on transient disconnects and re-checking run state so cancels are never missed.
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
                        && is_cancelling_or_cancelled(&latest)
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
        struct SignalAbortGuard(Option<tokio::task::JoinHandle<()>>);
        impl Drop for SignalAbortGuard {
            fn drop(&mut self) {
                if let Some(handle) = self.0.take() {
                    handle.abort();
                }
            }
        }
        let signal_guard = SignalAbortGuard(Some(signal_task));

        loop {
            let (start_decision, running_version) = match client
                .propose_flow_run_state(flow_run_id, version, RunState::running(), None)
                .await
            {
                Ok(res) => res,
                Err(err) => {
                    drop(signal_guard);
                    let _ = log_batcher.flush_and_close().await;
                    return Err(SdkError::from(err));
                }
            };
            match start_decision {
                TransitionDecision::Accept { .. } => {
                    version = running_version;
                    break;
                }
                TransitionDecision::Delay { retry_after_ms, .. } => {
                    version = running_version;
                    let delay = std::time::Duration::from_millis(retry_after_ms.max(10));
                    tokio::select! {
                        () = cancel_token.cancelled() => {
                            drop(signal_guard);
                            let _ = log_batcher.flush_and_close().await;
                            return Err(SdkError::Cancelled("cancelled before start".to_string()));
                        }
                        () = tokio::time::sleep(delay) => {}
                    }
                }
                TransitionDecision::Abort { reason }
                | TransitionDecision::Reject { reason, .. } => {
                    drop(signal_guard);
                    let _ = log_batcher.flush_and_close().await;
                    return Err(SdkError::Aborted(reason));
                }
            }
        }

        let ctx = FlowContext::new(
            flow_run_id,
            opts.flow_name,
            client.clone(),
            log_batcher.sender(),
            cancel_token.clone(),
        );
        let outcome = body(ctx).await;

        let final_result = match outcome {
            Ok(output) if !cancel_token.is_cancelled() => {
                match client
                    .propose_flow_run_state(flow_run_id, version, RunState::completed(), None)
                    .await
                {
                    Ok((TransitionDecision::Accept { .. }, _)) => Ok(FlowExecution {
                        flow_run_id,
                        output,
                    }),
                    Ok((TransitionDecision::Abort { reason }, _))
                    | Ok((TransitionDecision::Reject { reason, .. }, _)) => {
                        if let Ok(latest) = client.get_flow_run(flow_run_id).await
                            && is_cancelling_or_cancelled(&latest)
                        {
                            finalize_terminal_state(
                                client,
                                flow_run_id,
                                RunState::cancelled().with_message("cancelled during execution"),
                            )
                            .await;
                            Err(SdkError::Cancelled(reason))
                        } else {
                            Err(SdkError::Aborted(reason))
                        }
                    }
                    Ok((other, _)) => Err(SdkError::Aborted(format!(
                        "unexpected completion decision: {other:?}"
                    ))),
                    Err(err @ RustflowError::Conflict(_)) => {
                        if let Ok(latest) = client.get_flow_run(flow_run_id).await
                            && is_cancelling_or_cancelled(&latest)
                        {
                            finalize_terminal_state(
                                client,
                                flow_run_id,
                                RunState::cancelled().with_message("cancelled during execution"),
                            )
                            .await;
                            Err(SdkError::Cancelled("flow run cancelled".to_string()))
                        } else {
                            Err(SdkError::from(err))
                        }
                    }
                    Err(err) => Err(SdkError::from(err)),
                }
            }
            Ok(_) => {
                finalize_terminal_state(
                    client,
                    flow_run_id,
                    RunState::cancelled().with_message("cancelled during execution"),
                )
                .await;
                Err(SdkError::Cancelled("flow run cancelled".to_string()))
            }
            Err(SdkError::Cancelled(msg)) => {
                finalize_terminal_state(
                    client,
                    flow_run_id,
                    RunState::cancelled().with_message(msg.clone()),
                )
                .await;
                Err(SdkError::Cancelled(msg))
            }
            Err(err) if cancel_token.is_cancelled() => {
                let msg = err.to_string();
                finalize_terminal_state(
                    client,
                    flow_run_id,
                    RunState::cancelled().with_message(msg.clone()),
                )
                .await;
                Err(SdkError::Cancelled(msg))
            }
            Err(err) => {
                let msg = err.to_string();
                finalize_terminal_state(client, flow_run_id, RunState::failed(msg)).await;
                Err(err)
            }
        };

        drop(signal_guard);
        if let Err(err) = log_batcher.flush_and_close().await {
            tracing::warn!(%flow_run_id, error = %err, "failed to flush flow logs on exit");
        }

        final_result
    }
}

fn can_start_keyed_run(
    run: &v1::FlowRunMessage,
    flow_id: &str,
    parameters: &serde_json::Value,
) -> bool {
    run.flow_id == flow_id
        && run.deployment_id.is_none()
        && run.work_pool_id.is_none()
        && run.parent_task_run_id.is_none()
        && run.root_flow_run_id.is_none()
        && run.start_time.is_none()
        && run.state.as_ref().map(v1::RunState::state_type) == Some(v1::StateType::Pending)
        && serde_json::from_str::<serde_json::Value>(&run.parameters_json)
            .is_ok_and(|stored| &stored == parameters)
}

fn is_cancelling_or_cancelled(run: &v1::FlowRunMessage) -> bool {
    run.state
        .as_ref()
        .and_then(|s| v1::StateType::try_from(s.state_type).ok())
        .and_then(|s| StateType::try_from(s).ok())
        .is_some_and(|st| matches!(st, StateType::Cancelling | StateType::Cancelled))
}

async fn finalize_terminal_state(
    client: &RustflowClient,
    flow_run_id: FlowRunId,
    target_state: RunState,
) {
    let Ok(latest) = client.get_flow_run(flow_run_id).await else {
        return;
    };
    let current_is_terminal = latest
        .state
        .as_ref()
        .and_then(|s| v1::StateType::try_from(s.state_type).ok())
        .and_then(|s| StateType::try_from(s).ok())
        .is_some_and(StateType::is_terminal);
    if current_is_terminal {
        return;
    }
    let _ = client
        .propose_flow_run_state(flow_run_id, latest.version, target_state, None)
        .await;
}
