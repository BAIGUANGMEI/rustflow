//! `rustflow` single-binary CLI entrypoint (M0 scope: config bootstrap & database lifecycle).

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use clap::{Parser, Subcommand};
use rustflow_core::{LogFormat, ObservabilityConfig, Result, RustflowConfig, RustflowError};
use rustflow_messaging::open_broker;
use rustflow_server::ServerState;
use rustflow_storage::open_storage;
use rustflow_worker::{InfraDriver, ProcessDriver, RustflowWorker, WorkerConfig};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;

const DEFAULT_CONFIG_TEMPLATE: &str = r#"# rustflow configuration
[server]
host = "127.0.0.1"
port = 4200
graceful_shutdown_secs = 30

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

#[derive(Debug, Subcommand)]
enum Commands {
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

    /// Prints build version and supported storage backends.
    Version,
}

#[derive(Debug, Subcommand)]
enum WorkerCommands {
    /// Connects to a server work pool and executes assignments using the chosen driver.
    Start {
        /// Target work pool name.
        #[arg(short, long)]
        pool: String,

        /// Unique worker name within the work pool.
        #[arg(short, long, default_value = "local-worker")]
        name: String,

        /// Control-plane gRPC endpoint URL.
        #[arg(
            long,
            env = "RUSTFLOW_API_URL",
            default_value = "http://127.0.0.1:4200"
        )]
        api_url: String,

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
    },
}

#[derive(Debug, Subcommand)]
enum DbCommands {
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
            ServerCommands::Start { config, host, port } => {
                let mut cfg = RustflowConfig::load(config.as_deref())?;
                if let Some(host) = host {
                    cfg.server.host = host;
                }
                if let Some(port) = port {
                    cfg.server.port = port;
                }
                cfg.validate()?;
                init_tracing(&cfg.observability);

                let storage = open_storage(&cfg.storage, true).await?;
                let broker = open_broker(&cfg.messaging).await?;
                let bind_addr = format!("{}:{}", cfg.server.host, cfg.server.port);
                let listener = TcpListener::bind(&bind_addr).await.map_err(|err| {
                    RustflowError::Internal(format!("failed to bind {bind_addr}: {err}"))
                })?;
                let local_addr = listener.local_addr().map_err(|err| {
                    RustflowError::Internal(format!("failed to read local address: {err}"))
                })?;

                tracing::info!(
                    %local_addr,
                    backend = storage.backend_name(),
                    broker = broker.broker_name(),
                    "rustflow server listening (gRPC + HTTP/JSON + SSE + Web UI)"
                );

                let shutdown = CancellationToken::new();
                let signal_token = shutdown.clone();
                tokio::spawn(async move {
                    if tokio::signal::ctrl_c().await.is_ok() {
                        tracing::info!("shutdown signal received");
                        signal_token.cancel();
                    }
                });

                rustflow_server::serve(
                    listener,
                    ServerState::new(storage).with_broker(broker),
                    shutdown,
                )
                .await
            }
        },
        Commands::Worker { command } => match command {
            WorkerCommands::Start {
                pool,
                name,
                api_url,
                max_concurrent,
                driver,
                default_image,
                namespace,
            } => {
                init_tracing(&ObservabilityConfig::default());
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
                            let cfg = rustflow_worker::KubernetesDriverConfig {
                                default_namespace: namespace,
                                default_image,
                                ..rustflow_worker::KubernetesDriverConfig::default()
                            };
                            Arc::new(rustflow_worker::KubernetesDriver::connect_default(cfg).await?)
                        }
                        #[cfg(not(feature = "kubernetes"))]
                        {
                            let _ = (default_image, namespace);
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

                let mut worker_cfg = WorkerConfig::new(api_url, pool, name);
                worker_cfg.max_concurrent = max_concurrent.max(1);
                let worker = RustflowWorker::new(worker_cfg, infra_driver);

                let shutdown = CancellationToken::new();
                let signal_token = shutdown.clone();
                tokio::spawn(async move {
                    if tokio::signal::ctrl_c().await.is_ok() {
                        tracing::info!("worker shutdown signal received");
                        signal_token.cancel();
                    }
                });

                worker.run(shutdown).await
            }
        },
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
