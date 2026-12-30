# rustflow

A dynamic, code-first workflow orchestration engine written in Rust—inspired by Prefect's developer experience, engineered as a single binary for local SQLite development and horizontally scalable PostgreSQL clusters.

## Architecture Overview

```text
rustflow/
├── proto/rustflow/v1/          # Unified Protobuf / gRPC contracts
├── config/                     # Example configuration files
└── crates/
    ├── rustflow-core/          # Domain models, UUIDv7 IDs, state types, errors, layered config
    ├── rustflow-proto/         # Compiled Tonic/Prost bindings (vendored protoc) + domain conversions
    ├── rustflow-storage/       # Dyn-compatible Repository traits + SQLite (WAL) & PostgreSQL adapters
    └── rustflow-cli/           # Single binary CLI (init-config, db migrate, db status, version)
```

## M0 Deliverables

- **Workspace & Tooling**: Rust Edition 2024 (`rustc >= 1.94`), `unsafe_code = "forbid"`, CI matrix for `fmt`, `clippy`, SQLite, and PostgreSQL 17.
- **`rustflow-core`**:
  - Monotonic `UUIDv7` strongly-typed IDs (`FlowId`, `FlowRunId`, `TaskRunId`, `LeaseId`, etc.).
  - Microsecond-normalized UTC timestamps so SQLite and PostgreSQL preserve identical precision.
  - Exhaustive `StateType`, `RunState`, `TransitionDecision`, `StateTransition`, and domain DTOs.
  - Layered `figment` configuration (`defaults -> TOML -> RUSTFLOW_* env vars -> validate()`).
- **`rustflow-proto`**:
  - `common.proto`, `orchestration.proto`, `worker.proto`, `events.proto`.
  - Self-contained code generation via `protoc-bin-vendored` (no system `protoc` required).
  - Lossless bidirectional conversions between `rustflow-core` and `rustflow_proto::v1`.
- **`rustflow-storage`**:
  - Full 9-group initial schema migrations for both SQLite (`INTEGER` epoch-microsecond timestamps, canonical 36-char `TEXT` UUIDv7) and PostgreSQL (`TIMESTAMPTZ`, `UUID`, `JSONB`, schema-relative DDL).
  - Physical SQLite read/write pool split (`max_connections = 1` writer in `WAL` mode + concurrent `read_only` reader pool).
  - PostgreSQL `FOR UPDATE SKIP LOCKED` atomic work claiming and row-locked concurrency leases.
  - Dynamic `flow_runs` filtering powered by `sea-query` + `sea-query-sqlx`.
  - Shared **Conformance Test Suite** covering high-contention concurrency leases, optimistic locking CAS conflicts, lease renewal/reaping, idempotency, and concurrent work claiming.
- **`rustflow-cli`**:
  - `rustflow init-config`, `rustflow db migrate`, `rustflow db status`, `rustflow version`.

## Quickstart

### Build & Run Unit + SQLite Conformance Tests

```bash
cargo test --workspace
```

### Run PostgreSQL 17 Conformance Tests

```bash
docker compose up -d postgres
RUSTFLOW_TEST_POSTGRES_URL=postgres://rustflow:rustflow@127.0.0.1:5432/rustflow_test \
  cargo test -p rustflow-storage --test conformance postgres_conformance -- --ignored --nocapture
```

### CLI Usage

```bash
cargo run -p rustflow-cli -- init-config --output rustflow.toml
cargo run -p rustflow-cli -- db migrate --config rustflow.toml
cargo run -p rustflow-cli -- db status --config rustflow.toml
```

## Roadmap

- **M0 (Current)**: Workspace foundation, Protobuf contracts, config system, dual-engine SQLite/PostgreSQL storage & conformance suite.
- **M1**: `rustflow-orchestration` rule pipeline, single-port gRPC/HTTP server, `rustflow-sdk-core` & `rustflow-sdk-rust`.
- **M2**: Deployments, Scheduler (Cron/Interval/RRule), Work Pool & ProcessDriver Worker, Python SDK (`PyO3`).
- **M3**: EventBus (InMemory + NATS/Redis), Reactive/Proactive Automations, LogBatcher, Docker/K8s drivers, Web UI.
- **M4**: Benchmarks, docs, and `v0.1.0` open-source release.

## License

Dual-licensed under `Apache-2.0 OR MIT`.
