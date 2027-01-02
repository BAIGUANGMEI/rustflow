# Contributing to rustflow

Thank you for contributing to `rustflow`.

## Prerequisites

- Rust `>= 1.95` (Edition 2024)
- Optional for integration tests: Docker (PostgreSQL 17, Redis 7, NATS 2 JetStream, `python:3.12-slim`)
- The Python SDK test suite uses Python 3.11+, `maturin`, `pytest`, `pydantic>=2,<3` and `boto3>=1.34,<2`. S3 tests use a loopback endpoint and temporary test credentials. No AWS account is needed.

No system `protoc` is required (`protoc-bin-vendored` handles code generation).

## Engineering Standards

- Keep `unsafe_code = "forbid"`, `missing_debug_implementations = "warn"`, and `clippy::all = "warn"` clean.
- Avoid hardcoding business lists, paths, or environment-specific endpoints; prefer traits and `figment` configuration.
- Write real tests against SQLite/PostgreSQL/Redis/Docker/NATS rather than mocking out core storage or protocol behavior.

## Local Checks Before Opening a PR

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy --workspace --all-features --all-targets -- -D warnings
cargo test --workspace
cargo test --workspace --all-features
```

### Workbench browser smoke test

Build the embedded console with `npm --prefix web run build`, then run
`cargo build --locked -p rustflow-cli`. With Python 3.11+, pytest and Playwright
installed, run `python scripts/smoke_workbench.py` using Playwright Chromium,
or add `--channel msedge` to use Edge. Set `RUSTFLOW_CLI_BIN` for a custom target
directory and use `--screenshots target/workbench` for optional UI captures.

The script starts a temporary loopback server and seeds its SQLite database
with 120 runs. It checks keyboard navigation, cross-page search, task logs,
checkpoint recovery and the Chinese phone layout. The recovery attempt stays
scheduled because the test starts no workers.

### Live Infrastructure Tests

```bash
# PostgreSQL 17 conformance
RUSTFLOW_TEST_POSTGRES_URL=postgres://rustflow:rustflow@127.0.0.1:5432/rustflow_test \
  cargo test -p rustflow-storage --test conformance postgres_conformance -- --ignored --nocapture

# Redis 7 Streams
RUSTFLOW_TEST_REDIS_URL=redis://127.0.0.1:6379 \
  cargo test -p rustflow-messaging --test redis_integration -- --ignored --nocapture

# NATS 2 JetStream
RUSTFLOW_TEST_NATS_URL=nats://127.0.0.1:4222 \
  cargo test -p rustflow-messaging --features nats --test nats_integration -- --ignored --nocapture

# Docker driver
cargo test -p rustflow-worker --test docker_driver -- --ignored --nocapture
```

## Releasing a version

1. Update the workspace version, Python SDK manifests, workbench version and both Cargo lockfiles plus the npm lockfile. Refresh the installation examples and both languages of the changelog. Keep benchmark results labeled with the versions actually measured.
2. Run `python scripts/check_release.py --tag vX.Y.Z --notes target/release-notes.md` with the intended tag. Review the generated notes and the diff. Run the checks above and the Web UI, website and Python SDK tests from CI.
3. Push the complete batch of commits to `main`. After CI passes, create an annotated `vX.Y.Z` tag at that exact revision and push only that tag.
4. The Release workflow runs a flow with a retry against the packaged CLI and Python wheel on each platform. The same checks run on manual dry runs. Only a tag push publishes the matching section of `CHANGELOG.md` after the versions and all six checksums pass.

To verify a downloaded release, put the six packages and their six SHA-256 files in a single directory. Run `python scripts/check_release.py --tag vX.Y.Z --artifacts <directory>` from the matching checkout. On a supported platform, run `python scripts/smoke_release.py --artifacts <directory>` with Python 3.11+ and pip. The smoke test installs the wheel offline into a temporary directory and starts the binary on loopback with a fresh SQLite database.

## License

Contributions are dual-licensed under `Apache-2.0 OR MIT`.
