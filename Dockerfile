# syntax=docker/dockerfile:1

FROM rust:1.96-bookworm AS builder
WORKDIR /src

COPY Cargo.toml ./
COPY Cargo.lock ./
COPY proto ./proto
COPY crates ./crates

# Exclude Python SDK crate (built separately via maturin).
RUN cargo build --release --locked -p rustflow-cli --features docker,kubernetes,rustflow-messaging/nats

FROM debian:bookworm-slim AS runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --create-home --home-dir /var/lib/rustflow --shell /usr/sbin/nologin rustflow

COPY --from=builder /src/target/release/rustflow /usr/local/bin/rustflow

WORKDIR /var/lib/rustflow
USER rustflow

EXPOSE 4200

ENV RUSTFLOW_SERVER__HOST=0.0.0.0 \
    RUSTFLOW_SERVER__PORT=4200

ENTRYPOINT ["rustflow"]
CMD ["server", "start"]
