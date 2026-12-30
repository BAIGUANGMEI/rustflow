//! Lossless conversions between `rustflow_core` domain types and `rustflow_proto::v1`.

use std::str::FromStr;

use chrono::{DateTime, Utc};
use prost_types::Timestamp;
use rustflow_core::{
    Event, EventId, Result, RunState, RustflowError, StateType, TransitionDecision, now_utc,
    truncate_micros,
};

use crate::v1;

/// Converts a UTC [`DateTime`] to a Protobuf [`Timestamp`].
#[must_use]
pub fn datetime_to_proto(dt: DateTime<Utc>) -> Timestamp {
    let dt = truncate_micros(dt);
    Timestamp {
        seconds: dt.timestamp(),
        nanos: dt.timestamp_subsec_nanos() as i32,
    }
}

/// Converts a Protobuf [`Timestamp`] to a microsecond-truncated UTC [`DateTime`].
pub fn proto_to_datetime(ts: Timestamp) -> Result<DateTime<Utc>> {
    if !(0..1_000_000_000).contains(&ts.nanos) {
        return Err(RustflowError::InvalidInput(format!(
            "timestamp nanos out of range: {}",
            ts.nanos
        )));
    }
    let dt = DateTime::from_timestamp(ts.seconds, ts.nanos as u32).ok_or_else(|| {
        RustflowError::InvalidInput(format!(
            "timestamp out of range: seconds={}, nanos={}",
            ts.seconds, ts.nanos
        ))
    })?;
    Ok(truncate_micros(dt))
}

impl From<StateType> for v1::StateType {
    fn from(value: StateType) -> Self {
        match value {
            StateType::Scheduled => Self::Scheduled,
            StateType::Pending => Self::Pending,
            StateType::Running => Self::Running,
            StateType::Paused => Self::Paused,
            StateType::AwaitingRetry => Self::AwaitingRetry,
            StateType::AwaitingConcurrencySlot => Self::AwaitingConcurrencySlot,
            StateType::Cancelling => Self::Cancelling,
            StateType::Completed => Self::Completed,
            StateType::Failed => Self::Failed,
            StateType::Crashed => Self::Crashed,
            StateType::Cancelled => Self::Cancelled,
        }
    }
}

impl TryFrom<v1::StateType> for StateType {
    type Error = RustflowError;

    fn try_from(value: v1::StateType) -> Result<Self> {
        match value {
            v1::StateType::Unspecified => Err(RustflowError::InvalidInput(
                "state_type must not be STATE_TYPE_UNSPECIFIED".to_string(),
            )),
            v1::StateType::Scheduled => Ok(Self::Scheduled),
            v1::StateType::Pending => Ok(Self::Pending),
            v1::StateType::Running => Ok(Self::Running),
            v1::StateType::Paused => Ok(Self::Paused),
            v1::StateType::AwaitingRetry => Ok(Self::AwaitingRetry),
            v1::StateType::AwaitingConcurrencySlot => Ok(Self::AwaitingConcurrencySlot),
            v1::StateType::Cancelling => Ok(Self::Cancelling),
            v1::StateType::Completed => Ok(Self::Completed),
            v1::StateType::Failed => Ok(Self::Failed),
            v1::StateType::Crashed => Ok(Self::Crashed),
            v1::StateType::Cancelled => Ok(Self::Cancelled),
        }
    }
}

impl From<RunState> for v1::RunState {
    fn from(value: RunState) -> Self {
        let details_json =
            serde_json::to_string(&value.details).unwrap_or_else(|_| "{}".to_string());
        Self {
            state_type: v1::StateType::from(value.state_type) as i32,
            name: value.name,
            message: value.message,
            scheduled_time: value.scheduled_time.map(datetime_to_proto),
            timestamp: Some(datetime_to_proto(value.timestamp)),
            data_ref: value.data_ref.map(|uri| v1::ResultRef {
                uri,
                content_type: "application/octet-stream".to_string(),
                checksum: None,
            }),
            details_json,
        }
    }
}

impl TryFrom<v1::RunState> for RunState {
    type Error = RustflowError;

    fn try_from(value: v1::RunState) -> Result<Self> {
        let proto_state_type = v1::StateType::try_from(value.state_type).map_err(|_| {
            RustflowError::InvalidInput(format!(
                "unknown proto state_type tag: {}",
                value.state_type
            ))
        })?;
        let state_type = StateType::try_from(proto_state_type)?;
        let scheduled_time = value.scheduled_time.map(proto_to_datetime).transpose()?;
        let timestamp = match value.timestamp {
            Some(ts) => proto_to_datetime(ts)?,
            None => rustflow_core::now_utc(),
        };
        let details: serde_json::Value = if value.details_json.trim().is_empty() {
            serde_json::Value::Object(serde_json::Map::new())
        } else {
            serde_json::from_str(&value.details_json).map_err(|err| {
                RustflowError::Serialization(format!("invalid RunState.details_json: {err}"))
            })?
        };
        let name = if value.name.is_empty() {
            state_type.default_name().to_string()
        } else {
            value.name
        };

        Ok(Self {
            state_type,
            name,
            message: value.message,
            scheduled_time,
            timestamp,
            data_ref: value.data_ref.map(|r| r.uri),
            details,
        })
    }
}

impl From<TransitionDecision> for v1::TransitionDecision {
    fn from(value: TransitionDecision) -> Self {
        let inner = match value {
            TransitionDecision::Accept { state } => {
                v1::transition_decision::Decision::Accept(v1::TransitionAccept {
                    state: Some(state.into()),
                })
            }
            TransitionDecision::Reject {
                replacement,
                reason,
            } => v1::transition_decision::Decision::Reject(v1::TransitionReject {
                replacement: Some(replacement.into()),
                reason,
            }),
            TransitionDecision::Delay {
                retry_after_ms,
                reason,
            } => v1::transition_decision::Decision::Delay(v1::TransitionDelay {
                retry_after_ms,
                reason,
            }),
            TransitionDecision::Abort { reason } => {
                v1::transition_decision::Decision::Abort(v1::TransitionAbort { reason })
            }
        };
        Self {
            decision: Some(inner),
        }
    }
}

impl TryFrom<v1::TransitionDecision> for TransitionDecision {
    type Error = RustflowError;

    fn try_from(value: v1::TransitionDecision) -> Result<Self> {
        let inner = value.decision.ok_or_else(|| {
            RustflowError::InvalidInput("TransitionDecision.decision must be set".to_string())
        })?;
        match inner {
            v1::transition_decision::Decision::Accept(accept) => {
                let state = accept.state.ok_or_else(|| {
                    RustflowError::InvalidInput("TransitionAccept.state must be set".to_string())
                })?;
                Ok(Self::Accept {
                    state: state.try_into()?,
                })
            }
            v1::transition_decision::Decision::Reject(reject) => {
                let replacement = reject.replacement.ok_or_else(|| {
                    RustflowError::InvalidInput(
                        "TransitionReject.replacement must be set".to_string(),
                    )
                })?;
                Ok(Self::Reject {
                    replacement: replacement.try_into()?,
                    reason: reject.reason,
                })
            }
            v1::transition_decision::Decision::Delay(delay) => Ok(Self::Delay {
                retry_after_ms: delay.retry_after_ms,
                reason: delay.reason,
            }),
            v1::transition_decision::Decision::Abort(abort) => Ok(Self::Abort {
                reason: abort.reason,
            }),
        }
    }
}

impl From<Event> for v1::EventMessage {
    fn from(value: Event) -> Self {
        let payload_json =
            serde_json::to_string(&value.payload).unwrap_or_else(|_| "{}".to_string());
        Self {
            id: value.id.to_string(),
            name: value.name,
            resource_id: value.resource_id,
            resource_kind: value.resource_kind,
            payload_json,
            occurred_at: Some(datetime_to_proto(value.occurred_at)),
            received_at: Some(datetime_to_proto(value.received_at)),
        }
    }
}

impl TryFrom<v1::EventMessage> for Event {
    type Error = RustflowError;

    fn try_from(value: v1::EventMessage) -> Result<Self> {
        let id = if value.id.trim().is_empty() {
            EventId::new()
        } else {
            EventId::from_str(&value.id)
                .map_err(|err| RustflowError::InvalidInput(format!("invalid event.id: {err}")))?
        };
        if value.name.trim().is_empty() {
            return Err(RustflowError::InvalidInput(
                "event.name must not be empty".to_string(),
            ));
        }
        let payload: serde_json::Value = if value.payload_json.trim().is_empty() {
            serde_json::Value::Object(serde_json::Map::new())
        } else {
            serde_json::from_str(&value.payload_json).map_err(|err| {
                RustflowError::Serialization(format!("invalid EventMessage.payload_json: {err}"))
            })?
        };
        let now = now_utc();
        let occurred_at = match value.occurred_at {
            Some(ts) => proto_to_datetime(ts)?,
            None => now,
        };
        let received_at = match value.received_at {
            Some(ts) => proto_to_datetime(ts)?,
            None => now,
        };

        Ok(Self {
            id,
            name: value.name,
            resource_id: value.resource_id,
            resource_kind: value.resource_kind,
            payload,
            occurred_at,
            received_at,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustflow_core::now_utc;
    use serde_json::json;

    #[test]
    fn all_state_types_round_trip() {
        for state in StateType::all() {
            let proto: v1::StateType = state.into();
            let back = StateType::try_from(proto).expect("round-trip state type");
            assert_eq!(back, state);
        }
        let err = StateType::try_from(v1::StateType::Unspecified);
        assert!(matches!(err, Err(RustflowError::InvalidInput(_))));
    }

    #[test]
    fn run_state_round_trips_with_payload() {
        let scheduled = now_utc();
        let original = RunState::scheduled(Some(scheduled))
            .with_message("queued by scheduler")
            .with_data_ref("s3://bucket/result.bin")
            .with_details(json!({ "attempt": 2, "tags": ["etl", "critical"] }));

        let proto: v1::RunState = original.clone().into();
        let back = RunState::try_from(proto).expect("round-trip run state");
        assert_eq!(back, original);
    }

    #[test]
    fn transition_decision_variants_round_trip() {
        let decisions = vec![
            TransitionDecision::Accept {
                state: RunState::running(),
            },
            TransitionDecision::Reject {
                replacement: RunState::completed().with_data_ref("cache://abc"),
                reason: "cache hit".to_string(),
            },
            TransitionDecision::Delay {
                retry_after_ms: 1500,
                reason: "awaiting slot".to_string(),
            },
            TransitionDecision::Abort {
                reason: "flow cancelled".to_string(),
            },
        ];

        for decision in decisions {
            let proto: v1::TransitionDecision = decision.clone().into();
            let back = TransitionDecision::try_from(proto).expect("round-trip decision");
            assert_eq!(back, decision);
        }
    }

    #[test]
    fn invalid_proto_inputs_are_rejected() {
        let empty = v1::TransitionDecision { decision: None };
        assert!(TransitionDecision::try_from(empty).is_err());

        let bad_json = v1::RunState {
            state_type: v1::StateType::Pending as i32,
            name: "Pending".to_string(),
            message: None,
            scheduled_time: None,
            timestamp: None,
            data_ref: None,
            details_json: "{not-json".to_string(),
        };
        assert!(matches!(
            RunState::try_from(bad_json),
            Err(RustflowError::Serialization(_))
        ));

        let bad_ts = Timestamp {
            seconds: 10,
            nanos: 2_000_000_000,
        };
        assert!(proto_to_datetime(bad_ts).is_err());
    }

    #[test]
    fn event_round_trips_and_rejects_invalid_inputs() {
        let ts = now_utc();
        let original = Event {
            id: EventId::new(),
            name: "rustflow.flow-run.completed".to_string(),
            resource_id: "run-1".to_string(),
            resource_kind: "flow_run".to_string(),
            payload: json!({ "exit_code": 0, "tags": ["prod"] }),
            occurred_at: ts,
            received_at: ts,
        };
        let proto: v1::EventMessage = original.clone().into();
        let back = Event::try_from(proto).expect("round-trip event");
        assert_eq!(back, original);

        let empty_id_event = Event::try_from(v1::EventMessage {
            id: String::new(),
            name: "custom.ping".to_string(),
            resource_id: "svc-1".to_string(),
            resource_kind: "service".to_string(),
            payload_json: String::new(),
            occurred_at: None,
            received_at: None,
        })
        .expect("empty id generates new id");
        assert_eq!(empty_id_event.payload, json!({}));

        let bad_payload = v1::EventMessage {
            id: String::new(),
            name: "custom.bad".to_string(),
            resource_id: "r".to_string(),
            resource_kind: "k".to_string(),
            payload_json: "{invalid".to_string(),
            occurred_at: None,
            received_at: None,
        };
        assert!(matches!(
            Event::try_from(bad_payload),
            Err(RustflowError::Serialization(_))
        ));

        let empty_name = v1::EventMessage {
            id: String::new(),
            name: "   ".to_string(),
            resource_id: "r".to_string(),
            resource_kind: "k".to_string(),
            payload_json: "{}".to_string(),
            occurred_at: None,
            received_at: None,
        };
        assert!(matches!(
            Event::try_from(empty_name),
            Err(RustflowError::InvalidInput(_))
        ));
    }
}
