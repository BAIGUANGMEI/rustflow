//! Strongly-typed UUIDv7 identifiers for all `rustflow` entities.
//!
//! UUIDv7 embeds a millisecond Unix timestamp prefix, preserving B-tree
//! insertion locality in both SQLite (`TEXT` canonical form) and PostgreSQL
//! (`UUID`).

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

macro_rules! define_id {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(
            Copy, Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
        )]
        #[serde(transparent)]
        pub struct $name(Uuid);

        impl $name {
            /// Generates a new time-ordered UUIDv7 identifier.
            #[must_use]
            pub fn new() -> Self {
                Self(Uuid::now_v7())
            }

            /// Wraps an existing [`Uuid`].
            #[must_use]
            pub const fn from_uuid(uuid: Uuid) -> Self {
                Self(uuid)
            }

            /// Returns the underlying [`Uuid`].
            #[must_use]
            pub const fn as_uuid(&self) -> Uuid {
                self.0
            }

            /// Consumes the wrapper and returns the underlying [`Uuid`].
            #[must_use]
            pub const fn into_uuid(self) -> Uuid {
                self.0
            }
        }

        impl Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(f)
            }
        }

        impl FromStr for $name {
            type Err = uuid::Error;

            fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
                Uuid::parse_str(s).map(Self)
            }
        }

        impl From<Uuid> for $name {
            fn from(value: Uuid) -> Self {
                Self(value)
            }
        }

        impl From<$name> for Uuid {
            fn from(value: $name) -> Self {
                value.0
            }
        }
    };
}

define_id!(
    /// Identifier for a registered flow definition.
    FlowId
);
define_id!(
    /// Identifier for a deployment binding a flow to a schedule and work pool.
    DeploymentId
);
define_id!(
    /// Identifier for a single execution instance of a flow.
    FlowRunId
);
define_id!(
    /// Identifier for a single execution instance of a task within a flow run.
    TaskRunId
);
define_id!(
    /// Identifier for an immutable state transition audit record.
    StateTransitionId
);
define_id!(
    /// Identifier for a work pool grouping workers and job templates.
    WorkPoolId
);
define_id!(
    /// Identifier for a priority/rate-limited queue inside a work pool.
    WorkQueueId
);
define_id!(
    /// Identifier for a worker agent registered to a work pool.
    WorkerId
);
define_id!(
    /// Identifier for a named concurrency limit rule.
    ConcurrencyLimitId
);
define_id!(
    /// Identifier for a TTL-bound concurrency lease.
    LeaseId
);
define_id!(
    /// Identifier for an event emitted on the event bus.
    EventId
);
define_id!(
    /// Identifier for a reactive or proactive automation rule.
    AutomationId
);
define_id!(
    /// Identifier for a run or task artifact (markdown, table, link, progress, json).
    ArtifactId
);
define_id!(
    /// Identifier for a typed configuration block document.
    BlockId
);
define_id!(
    /// Identifier for a persisted scoped API key record.
    ApiKeyId
);
define_id!(
    /// Identifier for an immutable governance audit log record.
    AuditLogId
);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_are_uuid_v7_and_round_trip() {
        let first = FlowRunId::new();
        let second = FlowRunId::new();
        assert_ne!(first, second);
        assert_eq!(first.as_uuid().get_version_num(), 7);
        assert_eq!(second.as_uuid().get_version_num(), 7);

        let text = first.to_string();
        assert_eq!(text.len(), 36);
        let parsed: FlowRunId = text.parse().expect("valid uuid string");
        assert_eq!(parsed, first);

        let json = serde_json::to_string(&first).expect("serialize");
        let back: FlowRunId = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(back, first);
    }

    #[test]
    fn invalid_id_string_is_rejected() {
        let err = "not-a-uuid".parse::<TaskRunId>();
        assert!(err.is_err());
    }
}
