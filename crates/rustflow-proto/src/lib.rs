//! Compiled Protobuf / gRPC contracts for `rustflow` and lossless
//! conversions to/from `rustflow-core` domain types.

pub mod convert;

/// Generated `rustflow.v1` Protobuf messages and Tonic gRPC client/server stubs.
#[allow(missing_debug_implementations, unreachable_pub, clippy::all)]
pub mod v1 {
    tonic::include_proto!("rustflow.v1");
}
