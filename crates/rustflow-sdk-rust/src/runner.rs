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
            let flow = client
                .upsert_flow(&opts.namespace, &opts.flow_name, opts.labels)
                .await?;

            let parameters_json = serde_json::to_string(&opts.parameters)
                .map_err(|err| RustflowError::Serialization(err.to_string()))?;

            client
                .create_flow_run(v1::CreateFlowRunRequest {
                    flow_id: flow.id,
                    deployment_id: None,
                    work_pool_id: None,
                    parent_task_run_id: None,
                    root_flow_run_id: None,
                    name: opts.run_name,
                    initial_state: Some(RunState::pending().into()),
                    parameters_json,
                    idempotency_key: opts.idempotency_key,
                })
                .await?
        };

        let flow_run_id = FlowRunId::from_str(&created.id)
            .map_err(|err| RustflowError::Serialization(format!("invalid flow_run_id: {err}")))?;
        let mut version = created.version;

        let log_batcher = LogBatcher::spawn(client.clone());
        let cancel_token = CancellationToken::new();

        // Start listening for live cancellation/control signals over gRPC server-streaming RPC.
        let mut signal_stream = client.subscribe_signals(flow_run_id).await?;
        let signal_cancel = cancel_token.clone();
        let signal_task = tokio::spawn(async move {
            while let Ok(Some(signal)) = signal_stream.message().await {
                if signal.signal_type == "cancel" {
                    signal_cancel.cancel();
                    break;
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
            }
            TransitionDecision::Abort { reason } => {
                drop(signal_guard);
                let _ = log_batcher.flush_and_close().await;
                return Err(SdkError::Aborted(reason));
            }
            other => {
                tracing::debug!(?other, %flow_run_id, "unexpected start decision for flow run");
                version = running_version;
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
