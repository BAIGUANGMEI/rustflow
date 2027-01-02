//! `rustflow` single-binary CLI entrypoint (server, worker, DB lifecycle, and management commands).

mod archive;
mod http_client;
mod profiles;
mod wait;

use std::path::PathBuf;
use std::process::ExitCode;
use std::str::FromStr;
use std::sync::Arc;

use clap::{Args, Parser, Subcommand};
use http::Method;
use http_client::{CliHttpClient, encode_path_segment};
use rustflow_core::{
    LogFormat, ObservabilityConfig, Result, RustflowConfig, RustflowError, ServerRole,
};
use rustflow_messaging::open_server_broker;
use rustflow_server::ServerState;
use rustflow_storage::open_storage;
use rustflow_worker::{InfraDriver, ProcessDriver, RustflowWorker, WorkerConfig};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;

const DEFAULT_CONFIG_TEMPLATE: &str = r#"# rustflow configuration
[server]
host = "127.0.0.1"
port = 4200
graceful_shutdown_secs = 30
role = "all" # "all" | "api" | "background"
# require_auth = false
# strict_workspace_isolation = false
# api_keys = ["replace-with-strong-token"]
# [[server.scoped_keys]]
# name = "ci-operator"
# key = "replace-with-scoped-key"
# role = "operator" # "viewer" | "operator" | "admin"
# workspace = "default"
# [[server.basic_auth]]
# username = "admin"
# password = "replace-with-strong-password"
# role = "admin"
# workspace = "default"
# secret_key = "replace-with-master-encryption-key"
# Per-slug HMAC-SHA256 secrets (`X-Rustflow-Webhook-Signature: sha256=<hex>`, alias `X-Rustflow-Signature-256`, or `X-Rustflow-Webhook-Token`):
# [server.webhook_secrets]
# deploy-trigger = "replace-with-webhook-secret"
# allow_unauthenticated_webhooks = false
# allow_private_webhooks = false

[storage]
backend = "sqlite"
path = "./rustflow.db"
max_read_connections = 4
busy_timeout_ms = 5000

# [storage]
# backend = "postgres"
# url = "postgres://rustflow:rustflow@127.0.0.1:5432/rustflow_test"
# max_connections = 20
# min_connections = 2
# acquire_timeout_secs = 10

[messaging]
backend = "in_memory"
channel_capacity = 4096

[observability]
log_level = "info"
log_format = "pretty"
# Optional server traces via an OpenTelemetry OTLP/gRPC collector
# otlp_endpoint = "http://127.0.0.1:4317"

[scheduler]
poll_interval_secs = 5
lookahead_secs = 60
max_runs_per_deployment = 10
default_catchup_window_secs = 300
default_late_run_expiration_secs = 0

[reaper]
interval_secs = 5
worker_stale_after_secs = 60
startup_grace_secs = 60
pending_timeout_secs = 120
orphan_pending_action = "requeue"
orphan_running_action = "crash"
max_orphan_requeues = 3
"#;

#[derive(Debug, Parser)]
#[command(
    name = "rustflow",
    about = "Dynamic code-first workflow orchestration engine"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Clone, Args)]
struct ApiOpts {
    /// Control-plane HTTP API URL (falls back to active profile, then http://127.0.0.1:4200).
    #[arg(long, env = "RUSTFLOW_API_URL")]
    api_url: Option<String>,

    /// Optional API key for Bearer authentication (falls back to active profile).
    #[arg(long, env = "RUSTFLOW_API_KEY")]
    api_key: Option<String>,

    /// Optional workspace header (`X-Rustflow-Workspace`, falls back to active profile).
    #[arg(long, env = "RUSTFLOW_WORKSPACE")]
    workspace: Option<String>,

    /// Print raw JSON output.
    #[arg(long)]
    json: bool,
}

impl ApiOpts {
    fn effective_workspace(&self) -> Option<String> {
        self.workspace
            .clone()
            .or_else(|| profiles::active_profile().and_then(|p| p.workspace))
    }

    fn client(&self) -> CliHttpClient {
        let prof = profiles::active_profile();
        let url = self
            .api_url
            .clone()
            .or_else(|| prof.as_ref().map(|p| p.api_url.clone()))
            .unwrap_or_else(|| "http://127.0.0.1:4200".to_string());
        let key = self
            .api_key
            .clone()
            .or_else(|| prof.as_ref().and_then(|p| p.api_key.clone()));
        let workspace = self
            .workspace
            .clone()
            .or_else(|| prof.as_ref().and_then(|p| p.workspace.clone()));
        CliHttpClient::new_with_workspace(url, key, workspace)
    }
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = match signal(SignalKind::terminate()) {
            Ok(s) => s,
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
                return;
            }
        };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

async fn find_paginated_item(
    client: &CliHttpClient,
    base_path: &str,
    array_key: &str,
    predicate: impl Fn(&Value) -> bool,
) -> Result<Option<Value>> {
    const PAGE_LIMIT: usize = 200;
    let mut offset = 0usize;
    loop {
        let path = format!("{base_path}?limit={PAGE_LIMIT}&offset={offset}");
        let page = client.request_json(Method::GET, &path, None).await?;
        let Some(arr) = page[array_key].as_array() else {
            return Ok(None);
        };
        if let Some(found) = arr.iter().find(|item| predicate(item)) {
            return Ok(Some(found.clone()));
        }
        if arr.len() < PAGE_LIMIT {
            return Ok(None);
        }
        offset += PAGE_LIMIT;
    }
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Inspect native GPU devices without starting a worker or contacting a server.
    Gpu {
        #[command(subcommand)]
        command: GpuCommands,
    },
    /// Writes a default annotated TOML configuration file (or prints to stdout).
    InitConfig {
        /// Output file path. Prints to stdout if omitted.
        #[arg(short, long)]
        output: Option<PathBuf>,

        /// Overwrite existing file if it already exists.
        #[arg(long)]
        force: bool,
    },

    /// Database schema migration and connectivity diagnostics.
    Db {
        #[command(subcommand)]
        command: DbCommands,
    },

    /// Starts the single-port gRPC + HTTP/JSON control-plane server.
    Server {
        #[command(subcommand)]
        command: ServerCommands,
    },

    /// Starts a worker agent consuming jobs from a work pool.
    Worker {
        #[command(subcommand)]
        command: WorkerCommands,
    },

    /// Inspect and respond to durable waits.
    Wait {
        #[command(subcommand)]
        command: wait::Command,
    },

    /// Inspect the durable state of a logical execution.
    Checkpoint {
        #[command(subcommand)]
        command: CheckpointCommands,
    },

    /// Inspect registered flows.
    Flow {
        #[command(subcommand)]
        command: FlowCommands,
    },

    /// List, inspect, cancel, and resume flow runs.
    Run {
        #[command(subcommand)]
        command: RunCommands,
    },

    /// List, trigger, backfill, pause, resume, and delete deployments.
    Deployment {
        #[command(subcommand)]
        command: DeploymentCommands,
    },

    /// Manage execution work pools.
    WorkPool {
        #[command(subcommand)]
        command: WorkPoolCommands,
    },

    /// Manage priority/concurrency-limited work queues inside a work pool.
    WorkQueue {
        #[command(subcommand)]
        command: WorkQueueCommands,
    },

    /// Manage global concurrency limits.
    Concurrency {
        #[command(subcommand)]
        command: ConcurrencyCommands,
    },

    /// Manage global variables and encrypted secrets.
    Variable {
        #[command(subcommand)]
        command: VariableCommands,
    },

    /// Manage run and task visual artifacts.
    Artifact {
        #[command(subcommand)]
        command: ArtifactCommands,
    },

    /// Manage typed configuration blocks and secret credentials.
    Block {
        #[command(subcommand)]
        command: BlockCommands,
    },

    /// List, toggle, and delete automation rules.
    Automation {
        #[command(subcommand)]
        command: AutomationCommands,
    },

    /// Inspect caller identity and manage scoped API keys.
    Auth {
        #[command(subcommand)]
        command: AuthCommands,
    },

    /// Query immutable security and mutation audit logs.
    Audit {
        #[command(subcommand)]
        command: AuditCommands,
    },

    /// Manage named CLI connection profiles.
    Profile {
        #[command(subcommand)]
        command: ProfileCommands,
    },

    /// Prints build version and supported storage backends.
    Version,
}

#[derive(Debug, Subcommand)]
enum FlowCommands {
    /// List registered flows.
    List {
        #[command(flatten)]
        api: ApiOpts,
    },
}

#[derive(Debug, Subcommand)]
enum RunCommands {
    /// List flow runs.
    List {
        #[command(flatten)]
        api: ApiOpts,
        #[arg(long)]
        flow_id: Option<String>,
        #[arg(long)]
        state: Option<String>,
        #[arg(long, default_value_t = 50)]
        limit: u32,
    },
    /// Inspect a flow run and its task runs.
    Inspect {
        id: String,
        #[command(flatten)]
        api: ApiOpts,
    },
    /// Re-enter a failed or crashed deployment with its original parameters.
    Resume {
        /// Source flow run UUID.
        id: String,
        /// Confirm the source's durable execution identifier.
        #[arg(long)]
        execution_id: String,
        #[command(flatten)]
        api: ApiOpts,
    },

    /// Request cancellation of a flow run.
    Cancel {
        id: String,
        #[arg(long, default_value = "cancelled via CLI")]
        reason: String,
        #[command(flatten)]
        api: ApiOpts,
    },
    /// Fetch or stream (`--follow`) logs for a flow run.
    Logs {
        id: String,
        #[arg(long)]
        task_run_id: Option<String>,
        #[arg(long)]
        level: Option<String>,
        #[arg(long)]
        search: Option<String>,
        #[arg(long)]
        follow: bool,
        #[arg(long, default_value_t = 200)]
        limit: u32,
        #[command(flatten)]
        api: ApiOpts,
    },
}

#[derive(Debug, Subcommand)]
enum DeploymentCommands {
    /// List deployments.
    List {
        #[command(flatten)]
        api: ApiOpts,
    },
    /// Trigger a deployment run immediately.
    Trigger {
        id: String,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        params: Option<String>,
        #[command(flatten)]
        api: ApiOpts,
    },
    /// Backfill scheduled runs across `[start, end]`.
    Backfill {
        id: String,
        #[arg(long)]
        start: String,
        #[arg(long)]
        end: String,
        #[arg(long, default_value_t = 50)]
        max_runs: usize,
        #[arg(long)]
        params: Option<String>,
        #[command(flatten)]
        api: ApiOpts,
    },
    /// Pause a deployment so the scheduler skips creating new runs.
    Pause {
        id: String,
        #[command(flatten)]
        api: ApiOpts,
    },
    /// Resume a paused deployment.
    Resume {
        id: String,
        #[command(flatten)]
        api: ApiOpts,
    },
    /// Delete a deployment by ID.
    Delete {
        id: String,
        #[command(flatten)]
        api: ApiOpts,
    },
}

#[derive(Debug, Subcommand)]
enum WorkQueueCommands {
    /// List work queues belonging to a work pool (ID or name).
    List {
        #[arg(long)]
        pool: String,
        #[command(flatten)]
        api: ApiOpts,
    },
    /// Create or update a work queue inside a work pool.
    Create {
        #[arg(long)]
        pool: String,
        #[arg(long)]
        name: String,
        #[arg(long, default_value_t = 1)]
        priority: i32,
        #[arg(long)]
        concurrency_limit: Option<i64>,
        #[arg(long)]
        paused: bool,
        #[arg(long)]
        description: Option<String>,
        #[command(flatten)]
        api: ApiOpts,
    },
    /// Pause a work queue by ID.
    Pause {
        id: String,
        #[command(flatten)]
        api: ApiOpts,
    },
    /// Resume a paused work queue by ID.
    Resume {
        id: String,
        #[command(flatten)]
        api: ApiOpts,
    },
    /// Delete a work queue by ID.
    Delete {
        id: String,
        #[command(flatten)]
        api: ApiOpts,
    },
}

#[derive(Debug, Subcommand)]
enum WorkPoolCommands {
    /// List work pools.
    List {
        #[command(flatten)]
        api: ApiOpts,
    },
    /// Create or update a work pool.
    Create {
        name: String,
        #[arg(long = "type", default_value = "process")]
        pool_type: String,
        #[arg(long)]
        template: Option<String>,
        #[command(flatten)]
        api: ApiOpts,
    },
    /// Pause a work pool so workers stop claiming runs from it.
    Pause {
        name: String,
        #[command(flatten)]
        api: ApiOpts,
    },
    /// Resume a paused work pool.
    Resume {
        name: String,
        #[command(flatten)]
        api: ApiOpts,
    },
}

#[derive(Debug, Subcommand)]
enum ConcurrencyCommands {
    /// List global concurrency limits.
    List {
        #[command(flatten)]
        api: ApiOpts,
    },
    /// Create or update a global concurrency limit.
    Set {
        tag: String,
        #[arg(long)]
        max_slots: i64,
        #[arg(long, default_value_t = 0.0)]
        decay: f64,
        #[arg(long)]
        inactive: bool,
        #[command(flatten)]
        api: ApiOpts,
    },
}

#[derive(Debug, Subcommand)]
enum VariableCommands {
    /// List variables (secret values are masked).
    List {
        #[command(flatten)]
        api: ApiOpts,
    },
    /// Retrieve a variable value (decrypts secrets when server has `secret_key`).
    Get {
        key: String,
        #[command(flatten)]
        api: ApiOpts,
    },
    /// Create or update a variable or secret.
    Set {
        key: String,
        value: String,
        #[arg(long)]
        secret: bool,
        #[arg(long)]
        description: Option<String>,
        #[command(flatten)]
        api: ApiOpts,
    },
    /// Delete a variable by key.
    Delete {
        key: String,
        #[command(flatten)]
        api: ApiOpts,
    },
}

#[derive(Debug, Subcommand)]
enum CheckpointCommands {
    /// List metadata only. Pass the last step key to --after to continue.
    List {
        execution: String,
        #[arg(long)]
        after: Option<String>,
        #[arg(long, default_value_t = 50, value_parser = clap::value_parser!(u32).range(1..=200))]
        limit: u32,
        #[command(flatten)]
        api: ApiOpts,
    },
    /// Print the checkpoint including its potentially sensitive JSON value.
    Get {
        execution: String,
        step: String,
        #[command(flatten)]
        api: ApiOpts,
    },
}

#[derive(Debug, Subcommand)]
enum ArtifactCommands {
    /// List artifacts.
    List {
        #[arg(long)]
        flow_run_id: Option<String>,
        #[arg(long)]
        key: Option<String>,
        #[arg(long)]
        kind: Option<String>,
        #[command(flatten)]
        api: ApiOpts,
    },
    /// Get an artifact by ID.
    Get {
        id: String,
        #[command(flatten)]
        api: ApiOpts,
    },
    /// Create an artifact (`markdown`, `table`, `link`, `progress`, or `json`).
    Create {
        #[arg(long)]
        kind: String,
        #[arg(long)]
        data: String,
        #[arg(long)]
        key: Option<String>,
        #[arg(long)]
        flow_run_id: Option<String>,
        #[arg(long)]
        task_run_id: Option<String>,
        #[arg(long)]
        description: Option<String>,
        #[command(flatten)]
        api: ApiOpts,
    },
    /// Delete an artifact by ID.
    Delete {
        id: String,
        #[command(flatten)]
        api: ApiOpts,
    },
}

#[derive(Debug, Subcommand)]
enum BlockCommands {
    /// List built-in and custom block types.
    Types {
        #[command(flatten)]
        api: ApiOpts,
    },
    /// List block documents (secret fields masked).
    List {
        #[arg(long)]
        block_type: Option<String>,
        #[command(flatten)]
        api: ApiOpts,
    },
    /// Load a block document (decrypts secret fields).
    Get {
        block_type: String,
        name: String,
        #[command(flatten)]
        api: ApiOpts,
    },
    /// Create or update a typed block document.
    Set {
        block_type: String,
        name: String,
        #[arg(long)]
        data: String,
        #[arg(long)]
        description: Option<String>,
        #[command(flatten)]
        api: ApiOpts,
    },
    /// Delete a block document.
    Delete {
        block_type: String,
        name: String,
        #[command(flatten)]
        api: ApiOpts,
    },
}

#[derive(Debug, Subcommand)]
enum AutomationCommands {
    /// List automation rules.
    List {
        #[command(flatten)]
        api: ApiOpts,
    },
    /// Enable an automation rule by ID.
    Enable {
        id: String,
        #[command(flatten)]
        api: ApiOpts,
    },
    /// Disable an automation rule by ID.
    Disable {
        id: String,
        #[command(flatten)]
        api: ApiOpts,
    },
    /// Delete an automation rule by ID.
    Delete {
        id: String,
        #[command(flatten)]
        api: ApiOpts,
    },
}

#[derive(Debug, Subcommand)]
enum AuthCommands {
    /// Show the authenticated principal, role, and workspace.
    Whoami {
        #[command(flatten)]
        api: ApiOpts,
    },
    /// Manage scoped dynamic API keys.
    Key {
        #[command(subcommand)]
        command: AuthKeyCommands,
    },
}

#[derive(Debug, Subcommand)]
enum AuthKeyCommands {
    List {
        #[command(flatten)]
        api: ApiOpts,
    },
    Create {
        name: String,
        #[arg(long, default_value = "operator")]
        role: String,
        #[command(flatten)]
        api: ApiOpts,
    },
    Revoke {
        id: String,
        #[command(flatten)]
        api: ApiOpts,
    },
}

#[derive(Debug, Subcommand)]
enum AuditCommands {
    /// List security and mutation audit logs.
    List {
        #[arg(long)]
        actor: Option<String>,
        #[arg(long)]
        method: Option<String>,
        #[arg(long, default_value_t = 50)]
        limit: u32,
        #[command(flatten)]
        api: ApiOpts,
    },
}

#[derive(Debug, Subcommand)]
enum ProfileCommands {
    List,
    Set {
        name: String,
        #[arg(long)]
        api_url: String,
        #[arg(long)]
        api_key: Option<String>,
        #[arg(long)]
        workspace: Option<String>,
    },
    Use {
        name: String,
    },
    Delete {
        name: String,
    },
}

#[derive(Debug, Subcommand)]
enum WorkerCommands {
    /// Connects to a server work pool and executes assignments using the chosen driver.
    Start {
        /// Target work pool name.
        #[arg(short, long)]
        pool: String,

        /// Unique worker name within the work pool (defaults to a random per-process name).
        #[arg(short, long)]
        name: Option<String>,

        /// Control-plane gRPC endpoint URL (falls back to active profile, then http://127.0.0.1:4200).
        #[arg(long, env = "RUSTFLOW_API_URL")]
        api_url: Option<String>,

        /// Optional API key for Bearer authentication (falls back to active profile).
        #[arg(long, env = "RUSTFLOW_API_KEY")]
        api_key: Option<String>,

        /// Optional workspace header (`X-Rustflow-Workspace`, falls back to active profile).
        #[arg(long, env = "RUSTFLOW_WORKSPACE")]
        workspace: Option<String>,

        /// Report native NVIDIA inventory and telemetry on each heartbeat.
        #[arg(long)]
        gpu: bool,

        /// Maximum concurrent job executions.
        #[arg(long, default_value_t = 4)]
        max_concurrent: usize,

        /// Execution driver backend (`process`, `docker`, or `kubernetes`).
        #[arg(long, default_value = "process")]
        driver: String,

        /// Default container image when using `--driver docker|kubernetes` and template omits `image`.
        #[arg(long)]
        default_image: Option<String>,

        /// Default Kubernetes namespace when using `--driver kubernetes`.
        #[arg(long, default_value = "default")]
        namespace: String,

        /// Kubernetes Secret name providing `RUSTFLOW_API_KEY` via `secretKeyRef` (avoids plaintext in Pod specs).
        #[arg(long, env = "RUSTFLOW_K8S_API_KEY_SECRET_NAME")]
        api_key_secret_name: Option<String>,

        /// Key inside the Kubernetes Secret holding the API key.
        #[arg(
            long,
            env = "RUSTFLOW_K8S_API_KEY_SECRET_KEY",
            default_value = "api-key"
        )]
        api_key_secret_key: String,

        /// Seconds to wait for in-flight runs to finish on SIGTERM/Ctrl+C before cancelling them.
        #[arg(long, env = "RUSTFLOW_WORKER_DRAIN_TIMEOUT_SECS", default_value_t = 30)]
        drain_timeout_secs: u64,
    },
}

#[derive(Debug, Subcommand)]
enum ServerCommands {
    /// Runs migrations and starts serving gRPC + HTTP/JSON traffic.
    Start {
        /// Optional path to a TOML configuration file.
        #[arg(short, long)]
        config: Option<PathBuf>,

        /// Override bind host address.
        #[arg(long)]
        host: Option<String>,

        /// Override bind TCP port.
        #[arg(long)]
        port: Option<u16>,

        /// Process execution role (`all`, `api`, or `background`).
        #[arg(long)]
        role: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
enum DbCommands {
    /// Inspect a retained GPU lease. Reclaim only after verifying exit on the host.
    ReconcileGpu {
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        run_id: rustflow_core::FlowRunId,
        #[arg(long, requires = "confirm_stopped")]
        claim_version: Option<i64>,
        #[arg(long, requires = "confirm_stopped")]
        reason: Option<String>,
        #[arg(long, requires_all = ["claim_version", "reason"])]
        confirm_stopped: bool,
    },
    /// Export finished run records as JSON Lines without changing the database.
    ArchiveRuns(archive::Export),
    /// Export one bounded batch of old logs. Clearing payloads requires --prune.
    ArchiveLogs {
        #[command(flatten)]
        export: archive::Export,
        #[arg(long,default_value_t=256,value_parser=clap::value_parser!(u32).range(1..=1000))]
        limit: u32,
        /// Clear only the verified batch in one transaction, keeping log IDs.
        #[arg(long)]
        prune: bool,
    },
    /// Runs pending schema migrations and verifies connectivity.
    Migrate {
        /// Optional path to a TOML configuration file.
        #[arg(short, long)]
        config: Option<PathBuf>,
    },

    /// Verifies database connectivity without running migrations.
    Status {
        /// Optional path to a TOML configuration file.
        #[arg(short, long)]
        config: Option<PathBuf>,
    },
}

fn init_tracing(obs: &ObservabilityConfig) {
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(&obs.log_level));
    match obs.log_format {
        LogFormat::Pretty => {
            let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();
        }
        LogFormat::Json => {
            let _ = tracing_subscriber::fmt()
                .json()
                .with_env_filter(filter)
                .try_init();
        }
    }
}

fn print_output(val: &Value, json_mode: bool) {
    if json_mode || !val.is_object() {
        println!(
            "{}",
            serde_json::to_string_pretty(val).unwrap_or_else(|_| val.to_string())
        );
    } else {
        println!(
            "{}",
            serde_json::to_string_pretty(val).unwrap_or_else(|_| val.to_string())
        );
    }
}

async fn resolve_work_pool_id(api: &ApiOpts, pool_ref: &str) -> Result<String> {
    if pool_ref.parse::<rustflow_core::WorkPoolId>().is_ok() {
        return Ok(pool_ref.to_string());
    }
    let found = find_paginated_item(&api.client(), "/api/v1/work-pools", "work_pools", |p| {
        p["name"].as_str() == Some(pool_ref)
    })
    .await?;
    found
        .and_then(|p| p["id"].as_str().map(ToString::to_string))
        .ok_or_else(|| RustflowError::NotFound {
            entity: "work_pool",
            id: pool_ref.to_string(),
        })
}

async fn set_deployment_paused_with_client(
    client: &CliHttpClient,
    id: &str,
    paused: bool,
) -> Result<Value> {
    let dep = find_paginated_item(client, "/api/v1/deployments", "deployments", |d| {
        d["id"].as_str() == Some(id)
    })
    .await?
    .ok_or_else(|| RustflowError::NotFound {
        entity: "deployment",
        id: id.to_string(),
    })?;
    let body = json!({
        "flow_id": dep["flow_id"],
        "work_pool_id": dep["work_pool_id"],
        "work_queue_id": dep["work_queue_id"],
        "name": dep["name"],
        "schedule": dep["schedule"],
        "schedules": dep["schedules"],
        "parameters": dep["parameters"],
        "parameter_schema": dep["parameter_schema"],
        "concurrency_limit": dep["concurrency_limit"],
        "collision_strategy": dep["collision_strategy"],
        "misfire_policy": dep["misfire_policy"].as_str().unwrap_or("catch_up_latest"),
        "catchup_window_secs": dep["catchup_window_secs"],
        "late_run_expiration_secs": dep["late_run_expiration_secs"],
        "entrypoint": dep["entrypoint"],
        "working_dir": dep["working_dir"],
        "pull_steps": dep["pull_steps"],
        "paused": paused,
    });
    client
        .request_json(Method::POST, "/api/v1/deployments", Some(&body))
        .await
}

async fn set_deployment_paused(api: &ApiOpts, id: &str, paused: bool) -> Result<()> {
    let updated = set_deployment_paused_with_client(&api.client(), id, paused).await?;
    print_output(&updated, api.json);
    Ok(())
}

async fn set_work_queue_paused(api: &ApiOpts, id: &str, paused: bool) -> Result<()> {
    let client = api.client();
    let fetched = client
        .request_json(
            Method::GET,
            &format!("/api/v1/work-queues/{}", encode_path_segment(id)),
            None,
        )
        .await?;
    let q = &fetched["work_queue"];
    let pool_id = q["work_pool_id"].as_str().ok_or_else(|| {
        RustflowError::Internal("work_queue response missing work_pool_id".to_string())
    })?;
    let body = json!({
        "name": q["name"],
        "priority": q["priority"],
        "concurrency_limit": q["concurrency_limit"],
        "paused": paused,
        "description": q["description"],
    });
    let updated = client
        .request_json(
            Method::POST,
            &format!("/api/v1/work-pools/{}/queues", encode_path_segment(pool_id)),
            Some(&body),
        )
        .await?;
    print_output(&updated, api.json);
    Ok(())
}

async fn set_automation_enabled(api: &ApiOpts, id: &str, enabled: bool) -> Result<()> {
    let client = api.client();
    let auto = find_paginated_item(&client, "/api/v1/automations", "automations", |a| {
        a["id"].as_str() == Some(id)
    })
    .await?
    .ok_or_else(|| RustflowError::NotFound {
        entity: "automation",
        id: id.to_string(),
    })?;
    let body = json!({
        "name": auto["name"],
        "enabled": enabled,
        "trigger": auto["trigger_spec"],
        "actions": auto["actions_spec"],
    });
    let updated = client
        .request_json(Method::POST, "/api/v1/automations", Some(&body))
        .await?;
    print_output(&updated, api.json);
    Ok(())
}

async fn set_work_pool_paused(api: &ApiOpts, name: &str, paused: bool) -> Result<()> {
    let client = api.client();
    let pool = find_paginated_item(&client, "/api/v1/work-pools", "work_pools", |p| {
        p["name"].as_str() == Some(name)
    })
    .await?
    .ok_or_else(|| RustflowError::NotFound {
        entity: "work_pool",
        id: name.to_string(),
    })?;
    let body = json!({
        "name": pool["name"],
        "pool_type": pool["pool_type"],
        "base_job_template": pool["base_job_template"],
        "paused": paused,
    });
    let updated = client
        .request_json(Method::POST, "/api/v1/work-pools", Some(&body))
        .await?;
    print_output(&updated, api.json);
    Ok(())
}

#[derive(Debug, Subcommand)]
enum GpuCommands {
    /// Dry-run local placement without acquiring or reading server leases.
    Plan {
        #[arg(long, default_value_t = 1)]
        count: u32,
        #[arg(long, default_value_t = 0)]
        min_memory_mib: u64,
        #[arg(long, default_value_t = 0)]
        min_free_mib: u64,
        #[arg(long)]
        model: Option<String>,
    },
    /// Read local full-device inventory and current telemetry as JSON.
    List,
}

async fn run() -> Result<()> {
    let cli = Cli::parse();

    match cli.command {
        Commands::InitConfig { output, force } => {
            if let Some(path) = output {
                if path.exists() && !force {
                    return Err(RustflowError::Conflict(format!(
                        "file already exists: {} (pass --force to overwrite)",
                        path.display()
                    )));
                }
                if let Some(parent) = path.parent()
                    && !parent.as_os_str().is_empty()
                {
                    std::fs::create_dir_all(parent).map_err(|err| {
                        RustflowError::Config(format!(
                            "failed to create directory {}: {err}",
                            parent.display()
                        ))
                    })?;
                }
                std::fs::write(&path, DEFAULT_CONFIG_TEMPLATE).map_err(|err| {
                    RustflowError::Config(format!("failed to write {}: {err}", path.display()))
                })?;
                println!("wrote default configuration to {}", path.display());
            } else {
                print!("{DEFAULT_CONFIG_TEMPLATE}");
            }
            Ok(())
        }
        Commands::Db { command } => match command {
            DbCommands::ReconcileGpu {
                config,
                run_id,
                claim_version,
                reason,
                confirm_stopped,
            } => {
                let cfg = RustflowConfig::load(config.as_deref())?;
                let storage = open_storage(&cfg.storage, false).await?;
                let repo = storage.workers();
                if let (true, Some(version), Some(message)) =
                    (confirm_stopped, claim_version, reason)
                {
                    let released = repo.reconcile_gpus(run_id, version, &message).await?;
                    print_output(&json!({"released":released,"run_id":run_id}), true);
                } else {
                    print_output(
                        &json!({"leases":repo.run_gpu_leases(run_id).await?,"dry_run":true}),
                        true,
                    );
                }
                Ok(())
            }
            DbCommands::ArchiveRuns(export) => export.runs().await,
            DbCommands::ArchiveLogs {
                export,
                limit,
                prune,
            } => export.logs(limit, prune).await,
            DbCommands::Migrate { config } => {
                let cfg = RustflowConfig::load(config.as_deref())?;
                init_tracing(&cfg.observability);
                let storage = open_storage(&cfg.storage, true).await?;
                storage.health_check().await?;
                tracing::info!(
                    backend = storage.backend_name(),
                    "database migrations applied"
                );
                println!(
                    "migrations applied successfully (backend={})",
                    storage.backend_name()
                );
                Ok(())
            }
            DbCommands::Status { config } => {
                let cfg = RustflowConfig::load(config.as_deref())?;
                init_tracing(&cfg.observability);
                let storage = open_storage(&cfg.storage, false).await?;
                storage.health_check().await?;
                println!("database reachable (backend={})", storage.backend_name());
                Ok(())
            }
        },
        Commands::Server { command } => match command {
            ServerCommands::Start {
                config,
                host,
                port,
                role,
            } => {
                let mut cfg = RustflowConfig::load(config.as_deref())?;
                if let Some(host) = host {
                    cfg.server.host = host;
                }
                if let Some(port) = port {
                    cfg.server.port = port;
                }
                if let Some(raw_role) = role {
                    cfg.server.role = ServerRole::from_str(&raw_role)?;
                }
                cfg.validate()?;
                init_tracing(&cfg.observability);

                let storage = open_storage(&cfg.storage, true).await?;
                let broker = open_server_broker(&cfg.messaging).await?;
                let sched_cfg = rustflow_server::SchedulerConfig::from(&cfg.scheduler);
                let mut reaper_cfg = rustflow_server::ReaperConfig::from(&cfg.reaper);
                reaper_cfg.default_late_run_expiration = sched_cfg.default_late_run_expiration;
                let state = ServerState::new(storage.clone())
                    .with_broker(broker.clone())
                    .with_role(cfg.server.role)
                    .with_require_auth(cfg.server.require_auth)
                    .with_strict_workspace_isolation(cfg.server.strict_workspace_isolation)
                    .with_api_keys(cfg.server.api_keys.clone())
                    .with_scoped_keys(cfg.server.scoped_keys.clone())
                    .with_basic_auth(cfg.server.basic_auth.clone())
                    .with_secret_key(cfg.server.secret_key.clone())
                    .with_webhook_secrets(cfg.server.webhook_secrets.clone())
                    .with_allow_unauthenticated_webhooks(cfg.server.allow_unauthenticated_webhooks)
                    .with_allow_private_webhooks(cfg.server.allow_private_webhooks)
                    .with_otlp_endpoint(cfg.observability.otlp_endpoint.as_deref())?
                    .with_scheduler_config(sched_cfg)
                    .with_scheduler_sharding(cfg.scheduler.sharding)
                    .with_reaper_config(reaper_cfg)
                    .with_graceful_shutdown_timeout(std::time::Duration::from_secs(
                        cfg.server.graceful_shutdown_secs.max(1),
                    ));

                let shutdown = CancellationToken::new();
                let signal_token = shutdown.clone();
                tokio::spawn(async move {
                    wait_for_shutdown_signal().await;
                    tracing::info!("shutdown signal received");
                    signal_token.cancel();
                });

                if cfg.server.role == ServerRole::Background {
                    tracing::info!(
                        backend = storage.backend_name(),
                        broker = broker.broker_name(),
                        role = %cfg.server.role,
                        "rustflow background services running"
                    );
                    return rustflow_server::run_background_only(state, shutdown).await;
                }

                let listener = TcpListener::bind((cfg.server.host.as_str(), cfg.server.port))
                    .await
                    .map_err(|err| {
                        RustflowError::Internal(format!(
                            "failed to bind {}:{}: {err}",
                            cfg.server.host, cfg.server.port
                        ))
                    })?;
                let local_addr = listener.local_addr().map_err(|err| {
                    RustflowError::Internal(format!("failed to read local address: {err}"))
                })?;

                tracing::info!(
                    %local_addr,
                    backend = storage.backend_name(),
                    broker = broker.broker_name(),
                    role = %cfg.server.role,
                    auth_enabled = cfg.server.require_auth
                        || !cfg.server.api_keys.is_empty()
                        || !cfg.server.scoped_keys.is_empty()
                        || !cfg.server.basic_auth.is_empty(),
                    "rustflow server listening (gRPC + HTTP/JSON + SSE + Web UI)"
                );

                rustflow_server::serve(listener, state, shutdown).await
            }
        },
        Commands::Worker { command } => match command {
            WorkerCommands::Start {
                pool,
                name,
                api_url,
                api_key,
                workspace,
                max_concurrent,
                gpu,
                driver,
                default_image,
                namespace,
                api_key_secret_name,
                api_key_secret_key,
                drain_timeout_secs,
            } => {
                init_tracing(&ObservabilityConfig::default());
                let prof = profiles::active_profile();
                let resolved_api_url = api_url
                    .or_else(|| prof.as_ref().map(|p| p.api_url.clone()))
                    .unwrap_or_else(|| "http://127.0.0.1:4200".to_string());
                let resolved_api_key =
                    api_key.or_else(|| prof.as_ref().and_then(|p| p.api_key.clone()));
                let resolved_workspace =
                    workspace.or_else(|| prof.as_ref().and_then(|p| p.workspace.clone()));
                let resolved_name = name.unwrap_or_else(|| {
                    let short = rustflow_core::WorkerId::new()
                        .into_uuid()
                        .simple()
                        .to_string();
                    format!("worker-{}", &short[..8])
                });
                let infra_driver: Arc<dyn InfraDriver> = match driver.as_str() {
                    "process" => Arc::new(ProcessDriver),
                    "docker" => {
                        #[cfg(feature = "docker")]
                        {
                            Arc::new(rustflow_worker::DockerDriver::connect_local(default_image)?)
                        }
                        #[cfg(not(feature = "docker"))]
                        {
                            let _ = default_image;
                            return Err(RustflowError::Config(
                                "docker driver requires compiling rustflow-worker with the `docker` feature"
                                    .to_string(),
                            ));
                        }
                    }
                    "kubernetes" => {
                        #[cfg(feature = "kubernetes")]
                        {
                            if resolved_api_key.is_some() && api_key_secret_name.is_none() {
                                tracing::warn!(
                                    "kubernetes driver running with RUSTFLOW_API_KEY and no --api-key-secret-name; Job specs will contain plaintext API keys in etcd"
                                );
                            }
                            let cfg = rustflow_worker::KubernetesDriverConfig {
                                default_namespace: namespace,
                                default_image,
                                api_key_secret_name,
                                api_key_secret_key,
                                ..rustflow_worker::KubernetesDriverConfig::default()
                            };
                            Arc::new(rustflow_worker::KubernetesDriver::connect_default(cfg).await?)
                        }
                        #[cfg(not(feature = "kubernetes"))]
                        {
                            let _ = (
                                default_image,
                                namespace,
                                api_key_secret_name,
                                api_key_secret_key,
                            );
                            return Err(RustflowError::Config(
                                "kubernetes driver requires compiling with `--features kubernetes`"
                                    .to_string(),
                            ));
                        }
                    }
                    other => {
                        return Err(RustflowError::Config(format!(
                            "unsupported worker driver `{other}` (expected `process`, `docker`, or `kubernetes`)"
                        )));
                    }
                };

                let mut worker_cfg = WorkerConfig::new(resolved_api_url, pool, resolved_name)
                    .with_api_key(resolved_api_key)
                    .with_workspace(resolved_workspace)
                    .with_drain_timeout(std::time::Duration::from_secs(drain_timeout_secs))
                    .with_retry_startup(true);
                worker_cfg.gpu = gpu;
                worker_cfg.max_concurrent = max_concurrent.max(1);
                let worker = RustflowWorker::new(worker_cfg, infra_driver);

                let shutdown = CancellationToken::new();
                let signal_token = shutdown.clone();
                tokio::spawn(async move {
                    wait_for_shutdown_signal().await;
                    tracing::info!("worker shutdown signal received");
                    signal_token.cancel();
                });

                worker.run(shutdown).await
            }
        },
        Commands::Flow { command } => match command {
            FlowCommands::List { api } => {
                let res = api
                    .client()
                    .request_json(Method::GET, "/api/v1/flows?limit=200", None)
                    .await?;
                print_output(&res, api.json);
                Ok(())
            }
        },
        Commands::Run { command } => match command {
            RunCommands::List {
                api,
                flow_id,
                state,
                limit,
            } => {
                let mut qs = format!("limit={limit}");
                if let Some(fid) = flow_id {
                    qs.push_str(&format!("&flow_id={}", encode_path_segment(&fid)));
                }
                if let Some(st) = state {
                    qs.push_str(&format!("&state_type={}", encode_path_segment(&st)));
                }
                let res = api
                    .client()
                    .request_json(Method::GET, &format!("/api/v1/flow-runs?{qs}"), None)
                    .await?;
                print_output(&res, api.json);
                Ok(())
            }
            RunCommands::Inspect { id, api } => {
                let res = api
                    .client()
                    .request_json(
                        Method::GET,
                        &format!("/api/v1/flow-runs/{}", encode_path_segment(&id)),
                        None,
                    )
                    .await?;
                print_output(&res, api.json);
                Ok(())
            }
            RunCommands::Resume {
                id,
                execution_id,
                api,
            } => {
                let body = json!({"execution_id":execution_id});
                let res = api
                    .client()
                    .request_json(
                        Method::POST,
                        &format!("/api/v1/flow-runs/{}/resume", encode_path_segment(&id)),
                        Some(&body),
                    )
                    .await?;
                print_output(&res, api.json);
                Ok(())
            }
            RunCommands::Cancel { id, reason, api } => {
                let body = json!({ "reason": reason });
                let res = api
                    .client()
                    .request_json(
                        Method::POST,
                        &format!("/api/v1/flow-runs/{}/cancel", encode_path_segment(&id)),
                        Some(&body),
                    )
                    .await?;
                print_output(&res, api.json);
                Ok(())
            }
            RunCommands::Logs {
                id,
                task_run_id,
                level,
                search,
                follow,
                limit,
                api,
            } => {
                let mut qs = format!("limit={limit}");
                if let Some(tr) = task_run_id {
                    qs.push_str(&format!("&task_run_id={}", encode_path_segment(&tr)));
                }
                if let Some(lvl) = level {
                    qs.push_str(&format!("&level={}", encode_path_segment(&lvl)));
                }
                if let Some(s) = search {
                    qs.push_str(&format!("&q={}", encode_path_segment(&s)));
                }
                if follow {
                    let stream_qs = format!("flow_run_id={}&{qs}", encode_path_segment(&id));
                    api.client()
                        .stream_sse(&format!("/api/v1/logs/stream?{stream_qs}"))
                        .await
                } else {
                    let res = api
                        .client()
                        .request_json(
                            Method::GET,
                            &format!("/api/v1/flow-runs/{}/logs?{qs}", encode_path_segment(&id)),
                            None,
                        )
                        .await?;
                    print_output(&res, api.json);
                    Ok(())
                }
            }
        },
        Commands::Deployment { command } => match command {
            DeploymentCommands::List { api } => {
                let res = api
                    .client()
                    .request_json(Method::GET, "/api/v1/deployments?limit=200", None)
                    .await?;
                print_output(&res, api.json);
                Ok(())
            }
            DeploymentCommands::Trigger {
                id,
                name,
                params,
                api,
            } => {
                let mut body = serde_json::Map::new();
                if let Some(n) = name {
                    body.insert("name".to_string(), Value::String(n));
                }
                if let Some(raw) = params {
                    let parsed: Value = serde_json::from_str(&raw).map_err(|err| {
                        RustflowError::InvalidInput(format!("invalid --params JSON: {err}"))
                    })?;
                    body.insert("parameters".to_string(), parsed);
                }
                let payload = Value::Object(body);
                let res = api
                    .client()
                    .request_json(
                        Method::POST,
                        &format!("/api/v1/deployments/{}/run", encode_path_segment(&id)),
                        Some(&payload),
                    )
                    .await?;
                print_output(&res, api.json);
                Ok(())
            }
            DeploymentCommands::Backfill {
                id,
                start,
                end,
                max_runs,
                params,
                api,
            } => {
                let mut body = json!({
                    "start_time": start,
                    "end_time": end,
                    "max_runs": max_runs,
                });
                if let Some(raw) = params {
                    let parsed: Value = serde_json::from_str(&raw).map_err(|err| {
                        RustflowError::InvalidInput(format!("invalid --params JSON: {err}"))
                    })?;
                    body["parameters"] = parsed;
                }
                let res = api
                    .client()
                    .request_json(
                        Method::POST,
                        &format!("/api/v1/deployments/{}/backfill", encode_path_segment(&id)),
                        Some(&body),
                    )
                    .await?;
                print_output(&res, api.json);
                Ok(())
            }
            DeploymentCommands::Pause { id, api } => set_deployment_paused(&api, &id, true).await,
            DeploymentCommands::Resume { id, api } => set_deployment_paused(&api, &id, false).await,
            DeploymentCommands::Delete { id, api } => {
                let res = api
                    .client()
                    .request_json(
                        Method::DELETE,
                        &format!("/api/v1/deployments/{}", encode_path_segment(&id)),
                        None,
                    )
                    .await?;
                print_output(&res, api.json);
                Ok(())
            }
        },
        Commands::WorkPool { command } => match command {
            WorkPoolCommands::List { api } => {
                let res = api
                    .client()
                    .request_json(Method::GET, "/api/v1/work-pools?limit=200", None)
                    .await?;
                print_output(&res, api.json);
                Ok(())
            }
            WorkPoolCommands::Create {
                name,
                pool_type,
                template,
                api,
            } => {
                let base_job_template = match template {
                    Some(raw) => serde_json::from_str(&raw).map_err(|err| {
                        RustflowError::InvalidInput(format!("invalid --template JSON: {err}"))
                    })?,
                    None => json!({}),
                };
                let body = json!({
                    "name": name,
                    "pool_type": pool_type,
                    "base_job_template": base_job_template,
                    "paused": false,
                });
                let res = api
                    .client()
                    .request_json(Method::POST, "/api/v1/work-pools", Some(&body))
                    .await?;
                print_output(&res, api.json);
                Ok(())
            }
            WorkPoolCommands::Pause { name, api } => set_work_pool_paused(&api, &name, true).await,
            WorkPoolCommands::Resume { name, api } => {
                set_work_pool_paused(&api, &name, false).await
            }
        },
        Commands::WorkQueue { command } => match command {
            WorkQueueCommands::List { pool, api } => {
                let pool_id = resolve_work_pool_id(&api, &pool).await?;
                let res = api
                    .client()
                    .request_json(
                        Method::GET,
                        &format!(
                            "/api/v1/work-pools/{}/queues",
                            encode_path_segment(&pool_id)
                        ),
                        None,
                    )
                    .await?;
                print_output(&res, api.json);
                Ok(())
            }
            WorkQueueCommands::Create {
                pool,
                name,
                priority,
                concurrency_limit,
                paused,
                description,
                api,
            } => {
                let pool_id = resolve_work_pool_id(&api, &pool).await?;
                let body = json!({
                    "name": name,
                    "priority": priority,
                    "concurrency_limit": concurrency_limit,
                    "paused": paused,
                    "description": description,
                });
                let res = api
                    .client()
                    .request_json(
                        Method::POST,
                        &format!(
                            "/api/v1/work-pools/{}/queues",
                            encode_path_segment(&pool_id)
                        ),
                        Some(&body),
                    )
                    .await?;
                print_output(&res, api.json);
                Ok(())
            }
            WorkQueueCommands::Pause { id, api } => set_work_queue_paused(&api, &id, true).await,
            WorkQueueCommands::Resume { id, api } => set_work_queue_paused(&api, &id, false).await,
            WorkQueueCommands::Delete { id, api } => {
                let res = api
                    .client()
                    .request_json(
                        Method::DELETE,
                        &format!("/api/v1/work-queues/{}", encode_path_segment(&id)),
                        None,
                    )
                    .await?;
                print_output(&res, api.json);
                Ok(())
            }
        },
        Commands::Concurrency { command } => match command {
            ConcurrencyCommands::List { api } => {
                let res = api
                    .client()
                    .request_json(Method::GET, "/api/v1/concurrency-limits?limit=200", None)
                    .await?;
                print_output(&res, api.json);
                Ok(())
            }
            ConcurrencyCommands::Set {
                tag,
                max_slots,
                decay,
                inactive,
                api,
            } => {
                let body = json!({
                    "tag": tag,
                    "max_slots": max_slots,
                    "slot_decay_per_second": decay,
                    "active": !inactive,
                });
                let res = api
                    .client()
                    .request_json(Method::POST, "/api/v1/concurrency-limits", Some(&body))
                    .await?;
                print_output(&res, api.json);
                Ok(())
            }
        },
        Commands::Variable { command } => match command {
            VariableCommands::List { api } => {
                let res = api
                    .client()
                    .request_json(Method::GET, "/api/v1/variables?limit=200", None)
                    .await?;
                print_output(&res, api.json);
                Ok(())
            }
            VariableCommands::Get { key, api } => {
                let res = api
                    .client()
                    .request_json(
                        Method::GET,
                        &format!("/api/v1/variables/{}", encode_path_segment(&key)),
                        None,
                    )
                    .await?;
                print_output(&res, api.json);
                Ok(())
            }
            VariableCommands::Set {
                key,
                value,
                secret,
                description,
                api,
            } => {
                let parsed_val: Value =
                    serde_json::from_str(&value).unwrap_or(Value::String(value));
                let body = json!({
                    "key": key,
                    "value": parsed_val,
                    "is_secret": secret,
                    "description": description,
                });
                let res = api
                    .client()
                    .request_json(Method::POST, "/api/v1/variables", Some(&body))
                    .await?;
                print_output(&res, api.json);
                Ok(())
            }
            VariableCommands::Delete { key, api } => {
                let res = api
                    .client()
                    .request_json(
                        Method::DELETE,
                        &format!("/api/v1/variables/{}", encode_path_segment(&key)),
                        None,
                    )
                    .await?;
                print_output(&res, api.json);
                Ok(())
            }
        },
        Commands::Wait { command } => command.run().await,
        Commands::Checkpoint { command } => {
            let (api, path) = match command {
                CheckpointCommands::List {
                    execution,
                    after,
                    limit,
                    api,
                } => {
                    let mut path = format!(
                        "/api/v1/checkpoints/{}?limit={limit}",
                        encode_path_segment(&execution)
                    );
                    if let Some(step) = after {
                        path.push_str(&format!("&after={}", encode_path_segment(&step)));
                    }
                    (api, path)
                }
                CheckpointCommands::Get {
                    execution,
                    step,
                    api,
                } => (
                    api,
                    format!(
                        "/api/v1/checkpoints/{}/{}",
                        encode_path_segment(&execution),
                        encode_path_segment(&step)
                    ),
                ),
            };
            let res = api.client().request_json(Method::GET, &path, None).await?;
            print_output(&res, api.json);
            Ok(())
        }
        Commands::Artifact { command } => match command {
            ArtifactCommands::List {
                flow_run_id,
                key,
                kind,
                api,
            } => {
                let mut qs = String::new();
                if let Some(fr) = flow_run_id {
                    qs.push_str(&format!("flow_run_id={}&", encode_path_segment(&fr)));
                }
                if let Some(k) = key {
                    qs.push_str(&format!("key={}&", encode_path_segment(&k)));
                }
                if let Some(kd) = kind {
                    qs.push_str(&format!("kind={}&", encode_path_segment(&kd)));
                }
                let path = if qs.is_empty() {
                    "/api/v1/artifacts".to_string()
                } else {
                    format!("/api/v1/artifacts?{}", qs.trim_end_matches('&'))
                };
                let res = api.client().request_json(Method::GET, &path, None).await?;
                print_output(&res, api.json);
                Ok(())
            }
            ArtifactCommands::Get { id, api } => {
                let res = api
                    .client()
                    .request_json(
                        Method::GET,
                        &format!("/api/v1/artifacts/{}", encode_path_segment(&id)),
                        None,
                    )
                    .await?;
                print_output(&res, api.json);
                Ok(())
            }
            ArtifactCommands::Create {
                kind,
                data,
                key,
                flow_run_id,
                task_run_id,
                description,
                api,
            } => {
                let data_val: Value = serde_json::from_str(&data).map_err(|err| {
                    RustflowError::InvalidInput(format!("invalid --data JSON: {err}"))
                })?;
                let body = json!({
                    "kind": kind,
                    "data": data_val,
                    "key": key,
                    "flow_run_id": flow_run_id,
                    "task_run_id": task_run_id,
                    "description": description,
                });
                let res = api
                    .client()
                    .request_json(Method::POST, "/api/v1/artifacts", Some(&body))
                    .await?;
                print_output(&res, api.json);
                Ok(())
            }
            ArtifactCommands::Delete { id, api } => {
                let res = api
                    .client()
                    .request_json(
                        Method::DELETE,
                        &format!("/api/v1/artifacts/{}", encode_path_segment(&id)),
                        None,
                    )
                    .await?;
                print_output(&res, api.json);
                Ok(())
            }
        },
        Commands::Block { command } => match command {
            BlockCommands::Types { api } => {
                let res = api
                    .client()
                    .request_json(Method::GET, "/api/v1/block-types", None)
                    .await?;
                print_output(&res, api.json);
                Ok(())
            }
            BlockCommands::List { block_type, api } => {
                let path = match block_type {
                    Some(t) => {
                        format!("/api/v1/blocks?block_type_slug={}", encode_path_segment(&t))
                    }
                    None => "/api/v1/blocks".to_string(),
                };
                let res = api.client().request_json(Method::GET, &path, None).await?;
                print_output(&res, api.json);
                Ok(())
            }
            BlockCommands::Get {
                block_type,
                name,
                api,
            } => {
                let res = api
                    .client()
                    .request_json(
                        Method::GET,
                        &format!(
                            "/api/v1/blocks/{}/{}",
                            encode_path_segment(&block_type),
                            encode_path_segment(&name)
                        ),
                        None,
                    )
                    .await?;
                print_output(&res, api.json);
                Ok(())
            }
            BlockCommands::Set {
                block_type,
                name,
                data,
                description,
                api,
            } => {
                let data_val: Value = serde_json::from_str(&data).map_err(|err| {
                    RustflowError::InvalidInput(format!("invalid --data JSON: {err}"))
                })?;
                let body = json!({
                    "block_type_slug": block_type,
                    "name": name,
                    "data": data_val,
                    "description": description,
                });
                let res = api
                    .client()
                    .request_json(Method::POST, "/api/v1/blocks", Some(&body))
                    .await?;
                print_output(&res, api.json);
                Ok(())
            }
            BlockCommands::Delete {
                block_type,
                name,
                api,
            } => {
                let res = api
                    .client()
                    .request_json(
                        Method::DELETE,
                        &format!(
                            "/api/v1/blocks/{}/{}",
                            encode_path_segment(&block_type),
                            encode_path_segment(&name)
                        ),
                        None,
                    )
                    .await?;
                print_output(&res, api.json);
                Ok(())
            }
        },
        Commands::Automation { command } => match command {
            AutomationCommands::List { api } => {
                let res = api
                    .client()
                    .request_json(Method::GET, "/api/v1/automations?limit=200", None)
                    .await?;
                print_output(&res, api.json);
                Ok(())
            }
            AutomationCommands::Enable { id, api } => set_automation_enabled(&api, &id, true).await,
            AutomationCommands::Disable { id, api } => {
                set_automation_enabled(&api, &id, false).await
            }
            AutomationCommands::Delete { id, api } => {
                let res = api
                    .client()
                    .request_json(
                        Method::DELETE,
                        &format!("/api/v1/automations/{}", encode_path_segment(&id)),
                        None,
                    )
                    .await?;
                print_output(&res, api.json);
                Ok(())
            }
        },
        Commands::Auth { command } => match command {
            AuthCommands::Whoami { api } => {
                let res = api
                    .client()
                    .request_json(Method::GET, "/api/v1/auth/whoami", None)
                    .await?;
                print_output(&res, api.json);
                Ok(())
            }
            AuthCommands::Key { command } => match command {
                AuthKeyCommands::List { api } => {
                    let res = api
                        .client()
                        .request_json(Method::GET, "/api/v1/auth/keys", None)
                        .await?;
                    print_output(&res, api.json);
                    Ok(())
                }
                AuthKeyCommands::Create { name, role, api } => {
                    let workspace = api
                        .effective_workspace()
                        .unwrap_or_else(|| "default".to_string());
                    let body = json!({
                        "name": name,
                        "role": role,
                        "workspace": workspace,
                    });
                    let res = api
                        .client()
                        .request_json(Method::POST, "/api/v1/auth/keys", Some(&body))
                        .await?;
                    print_output(&res, api.json);
                    Ok(())
                }
                AuthKeyCommands::Revoke { id, api } => {
                    let res = api
                        .client()
                        .request_json(
                            Method::DELETE,
                            &format!("/api/v1/auth/keys/{}", encode_path_segment(&id)),
                            None,
                        )
                        .await?;
                    print_output(&res, api.json);
                    Ok(())
                }
            },
        },
        Commands::Audit { command } => match command {
            AuditCommands::List {
                actor,
                method,
                limit,
                api,
            } => {
                let mut qs = format!("limit={limit}");
                if let Some(a) = actor {
                    qs.push_str(&format!("&actor={}", encode_path_segment(&a)));
                }
                if let Some(ref w) = api.effective_workspace() {
                    qs.push_str(&format!("&workspace={}", encode_path_segment(w)));
                }
                if let Some(m) = method {
                    qs.push_str(&format!("&method={}", encode_path_segment(&m)));
                }
                let res = api
                    .client()
                    .request_json(Method::GET, &format!("/api/v1/audit-logs?{qs}"), None)
                    .await?;
                print_output(&res, api.json);
                Ok(())
            }
        },
        Commands::Profile { command } => match command {
            ProfileCommands::List => {
                let file = profiles::load_profiles()?;
                print_output(&file.redacted_json(), false);
                Ok(())
            }
            ProfileCommands::Set {
                name,
                api_url,
                api_key,
                workspace,
            } => {
                let mut file = profiles::load_profiles()?;
                file.profiles.insert(
                    name.clone(),
                    profiles::CliProfile {
                        api_url,
                        api_key,
                        workspace,
                    },
                );
                if file.active.is_none() {
                    file.active = Some(name);
                }
                profiles::save_profiles(&file)?;
                print_output(&file.redacted_json(), false);
                Ok(())
            }
            ProfileCommands::Use { name } => {
                let mut file = profiles::load_profiles()?;
                if !file.profiles.contains_key(&name) {
                    return Err(RustflowError::NotFound {
                        entity: "profile",
                        id: name,
                    });
                }
                file.active = Some(name);
                profiles::save_profiles(&file)?;
                print_output(&file.redacted_json(), false);
                Ok(())
            }
            ProfileCommands::Delete { name } => {
                let mut file = profiles::load_profiles()?;
                let removed = file.profiles.remove(&name).is_some();
                if file.active.as_deref() == Some(name.as_str()) {
                    file.active = file.profiles.keys().next().cloned();
                }
                profiles::save_profiles(&file)?;
                print_output(&json!({ "deleted": removed }), false);
                Ok(())
            }
        },
        Commands::Gpu {
            command: GpuCommands::List,
        } => {
            let devices = rustflow_gpu::discover()?;
            print_output(&json!({"devices": devices}), true);
            Ok(())
        }
        Commands::Gpu {
            command:
                GpuCommands::Plan {
                    count,
                    min_memory_mib,
                    min_free_mib,
                    model,
                },
        } => {
            let request = rustflow_core::gpu::GpuRequest {
                count,
                min_memory_mib,
                min_free_mib,
                model,
            };
            request.validate()?;
            let devices = rustflow_gpu::discover()?;
            let plan = rustflow_gpu_scheduler::plan(
                &devices,
                &std::collections::HashSet::new(),
                &request,
            )?;
            print_output(
                &json!({"dry_run":true,"checks_server_leases":false,"request":request,"placement":plan}),
                true,
            );
            Ok(())
        }
        Commands::Version => {
            println!(
                "rustflow {} (storage: sqlite, postgres | brokers: in_memory, redis, nats[opt] | drivers: process, docker, kubernetes[opt])",
                env!("CARGO_PKG_VERSION")
            );
            Ok(())
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn set_deployment_paused_paginates_and_preserves_pull_fields() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let captured_post = Arc::new(tokio::sync::Mutex::new(String::new()));
        let captured_clone = captured_post.clone();

        let server = tokio::spawn(async move {
            for _ in 0..3 {
                let (mut sock, _) = listener.accept().await.expect("accept");
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let mut header_end = None;
                let mut content_len = 0usize;
                loop {
                    let n = sock.read(&mut tmp).await.expect("read");
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if header_end.is_none()
                        && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                    {
                        header_end = Some(pos + 4);
                        let hdrs = String::from_utf8_lossy(&buf[..pos]);
                        for line in hdrs.lines() {
                            if let Some((k, v)) = line.split_once(':')
                                && k.trim().eq_ignore_ascii_case("content-length")
                            {
                                content_len = v.trim().parse().unwrap_or(0);
                            }
                        }
                    }
                    if let Some(end) = header_end
                        && buf.len() >= end + content_len
                    {
                        break;
                    }
                }
                let text = String::from_utf8_lossy(&buf).into_owned();
                let first_line = text.lines().next().unwrap_or("");
                let resp_body = if first_line
                    .starts_with("GET /api/v1/deployments?limit=200&offset=0")
                {
                    let arr: Vec<Value> = (0..200)
                        .map(|i| json!({ "id": format!("other-{i}") }))
                        .collect();
                    json!({ "deployments": arr }).to_string()
                } else if first_line.starts_with("GET /api/v1/deployments?limit=200&offset=200") {
                    json!({
                        "deployments": [{
                            "id": "target-dep",
                            "flow_id": "flow-1",
                            "work_pool_id": "pool-1",
                            "work_queue_id": null,
                            "name": "nightly",
                            "schedule": null,
                            "schedules": [],
                            "parameters": {},
                            "parameter_schema": {},
                            "concurrency_limit": null,
                            "collision_strategy": "enqueue",
                            "misfire_policy": "catch_up_all",
                            "catchup_window_secs": 900,
                            "late_run_expiration_secs": 1800,
                            "entrypoint": "flows/job.py:main",
                            "working_dir": "/app",
                            "pull_steps": [{ "kind": "set_working_directory", "directory": "flows" }],
                            "paused": false
                        }]
                    })
                    .to_string()
                } else if first_line.starts_with("POST /api/v1/deployments") {
                    let body = text.split_once("\r\n\r\n").map_or("", |(_, b)| b);
                    *captured_clone.lock().await = body.to_string();
                    json!({ "deployment": { "id": "target-dep", "paused": true } }).to_string()
                } else {
                    "{}".to_string()
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                    resp_body.len(),
                    resp_body
                );
                sock.write_all(resp.as_bytes()).await.expect("write");
            }
        });

        let client = CliHttpClient::new_with_workspace(format!("http://{addr}"), None, None);
        set_deployment_paused_with_client(&client, "target-dep", true)
            .await
            .expect("pause target-dep");
        server.await.expect("server task");

        let posted: Value = serde_json::from_str(&captured_post.lock().await).expect("valid json");
        assert_eq!(posted["paused"], json!(true));
        assert_eq!(posted["misfire_policy"], json!("catch_up_all"));
        assert_eq!(posted["catchup_window_secs"], json!(900));
        assert_eq!(posted["late_run_expiration_secs"], json!(1800));
        assert_eq!(posted["entrypoint"], json!("flows/job.py:main"));
        assert_eq!(posted["working_dir"], json!("/app"));
        assert_eq!(
            posted["pull_steps"],
            json!([{ "kind": "set_working_directory", "directory": "flows" }])
        );
    }
}
