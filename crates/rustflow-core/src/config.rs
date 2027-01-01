//! Layered configuration loading via `figment` with explicit validation.
//!
//! Precedence (lowest -> highest):
//! 1. Built-in defaults (`RustflowConfig::default()`)
//! 2. Optional TOML configuration file
//! 3. Environment variables prefixed with `RUSTFLOW_` using `__` as nested delimiter

use std::path::{Path, PathBuf};

use figment::Figment;
use figment::providers::{Env, Format, Serialized, Toml};
use serde::{Deserialize, Serialize};

use crate::error::{Result, RustflowError};
use crate::model::OrphanRunAction;

/// Root configuration for `rustflow`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RustflowConfig {
    pub server: ServerConfig,
    pub storage: StorageConfig,
    pub messaging: MessagingConfig,
    pub observability: ObservabilityConfig,
    #[serde(default)]
    pub scheduler: SchedulerSettings,
    #[serde(default)]
    pub reaper: ReaperSettings,
}

/// Scheduler timing, lookahead, and misfire catch-up configuration (`[scheduler]`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SchedulerSettings {
    /// Opt in to membership-based PostgreSQL scheduling across replicas.
    pub sharding: bool,
    pub poll_interval_secs: u64,
    pub lookahead_secs: u64,
    pub max_runs_per_deployment: usize,
    pub default_catchup_window_secs: u64,
    pub default_late_run_expiration_secs: u64,
}

impl Default for SchedulerSettings {
    fn default() -> Self {
        Self {
            sharding: false,
            poll_interval_secs: 5,
            lookahead_secs: 60,
            max_runs_per_deployment: 10,
            default_catchup_window_secs: 300,
            default_late_run_expiration_secs: 0,
        }
    }
}

/// Lease reaper, worker liveness, and orphan flow-run recovery configuration (`[reaper]`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ReaperSettings {
    pub interval_secs: u64,
    pub worker_stale_after_secs: u64,
    pub startup_grace_secs: u64,
    pub pending_timeout_secs: u64,
    pub orphan_pending_action: OrphanRunAction,
    pub orphan_running_action: OrphanRunAction,
    pub max_orphan_requeues: u32,
}

impl Default for ReaperSettings {
    fn default() -> Self {
        Self {
            interval_secs: 5,
            worker_stale_after_secs: 60,
            startup_grace_secs: 60,
            pending_timeout_secs: 120,
            orphan_pending_action: OrphanRunAction::Requeue,
            orphan_running_action: OrphanRunAction::Crash,
            max_orphan_requeues: 3,
        }
    }
}

/// Execution role for a `rustflow-server` process.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ServerRole {
    #[default]
    All,
    Api,
    Background,
}

impl ServerRole {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Api => "api",
            Self::Background => "background",
        }
    }

    #[must_use]
    pub const fn runs_api(self) -> bool {
        matches!(self, Self::All | Self::Api)
    }

    #[must_use]
    pub const fn runs_background(self) -> bool {
        matches!(self, Self::All | Self::Background)
    }
}

impl std::fmt::Display for ServerRole {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for ServerRole {
    type Err = RustflowError;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s {
            "all" => Ok(Self::All),
            "api" => Ok(Self::Api),
            "background" => Ok(Self::Background),
            other => Err(RustflowError::InvalidInput(format!(
                "unknown server role: `{other}` (expected `all`, `api`, or `background`)"
            ))),
        }
    }
}

/// RBAC permission role attached to authenticated principals.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Viewer,
    Operator,
    #[default]
    Admin,
}

impl Role {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Viewer => "viewer",
            Self::Operator => "operator",
            Self::Admin => "admin",
        }
    }

    #[must_use]
    pub const fn rank(self) -> u8 {
        match self {
            Self::Viewer => 1,
            Self::Operator => 2,
            Self::Admin => 3,
        }
    }

    #[must_use]
    pub const fn allows(self, required: Self) -> bool {
        self.rank() >= required.rank()
    }
}

impl std::fmt::Display for Role {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for Role {
    type Err = RustflowError;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "viewer" => Ok(Self::Viewer),
            "operator" => Ok(Self::Operator),
            "admin" => Ok(Self::Admin),
            other => Err(RustflowError::InvalidInput(format!(
                "invalid role `{other}` (expected viewer, operator, or admin)"
            ))),
        }
    }
}

fn default_workspace_name() -> String {
    "default".to_string()
}

/// Optional HTTP Basic Auth user entry configured in `server.basic_auth`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BasicUserConfig {
    pub username: String,
    pub password: String,
    #[serde(default)]
    pub role: Role,
    #[serde(default = "default_workspace_name")]
    pub workspace: String,
}

/// Optional static API key with explicit RBAC role and workspace scope.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScopedApiKeyConfig {
    pub name: String,
    pub key: String,
    #[serde(default)]
    pub role: Role,
    #[serde(default = "default_workspace_name")]
    pub workspace: String,
}

/// Network server listener configuration.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerConfig {
    pub host: String,
    pub port: u16,
    pub graceful_shutdown_secs: u64,
    #[serde(default)]
    pub role: ServerRole,
    #[serde(default)]
    pub require_auth: bool,
    #[serde(default)]
    pub strict_workspace_isolation: bool,
    #[serde(default)]
    pub api_keys: Vec<String>,
    #[serde(default)]
    pub scoped_keys: Vec<ScopedApiKeyConfig>,
    #[serde(default)]
    pub basic_auth: Vec<BasicUserConfig>,
    #[serde(default)]
    pub secret_key: Option<String>,
    #[serde(default)]
    pub webhook_secrets: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    pub allow_unauthenticated_webhooks: bool,
    #[serde(default)]
    pub allow_private_webhooks: bool,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 4200,
            graceful_shutdown_secs: 30,
            role: ServerRole::All,
            require_auth: false,
            strict_workspace_isolation: false,
            api_keys: Vec::new(),
            scoped_keys: Vec::new(),
            basic_auth: Vec::new(),
            secret_key: None,
            webhook_secrets: std::collections::BTreeMap::new(),
            allow_unauthenticated_webhooks: false,
            allow_private_webhooks: false,
        }
    }
}

/// Storage backend configuration (`sqlite` single-binary or `postgres` cluster).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "backend", rename_all = "snake_case")]
pub enum StorageConfig {
    Sqlite {
        path: PathBuf,
        max_read_connections: u32,
        busy_timeout_ms: u64,
    },
    Postgres {
        url: String,
        max_connections: u32,
        min_connections: u32,
        acquire_timeout_secs: u64,
    },
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self::Sqlite {
            path: PathBuf::from("./rustflow.db"),
            max_read_connections: 4,
            busy_timeout_ms: 5_000,
        }
    }
}

/// Event broker configuration (adapter implementations land in M3).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "backend", rename_all = "snake_case")]
pub enum MessagingConfig {
    InMemory { channel_capacity: usize },
    Nats { url: String, stream_name: String },
    Redis { url: String, stream_prefix: String },
}

impl Default for MessagingConfig {
    fn default() -> Self {
        Self::InMemory {
            channel_capacity: 4_096,
        }
    }
}

/// Log output format.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogFormat {
    #[default]
    Pretty,
    Json,
}

/// Structured logging and telemetry configuration.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservabilityConfig {
    pub log_level: String,
    pub log_format: LogFormat,
    pub otlp_endpoint: Option<String>,
}

impl Default for ObservabilityConfig {
    fn default() -> Self {
        Self {
            log_level: "info".to_string(),
            log_format: LogFormat::Pretty,
            otlp_endpoint: None,
        }
    }
}

impl RustflowConfig {
    /// Loads configuration from defaults, optional TOML file, and `RUSTFLOW_*` env vars.
    pub fn load(config_path: Option<&Path>) -> Result<Self> {
        let mut figment = Figment::from(Serialized::defaults(Self::default()));
        if let Some(path) = config_path {
            if !path.exists() {
                return Err(RustflowError::Config(format!(
                    "configuration file not found: {}",
                    path.display()
                )));
            }
            figment = figment.merge(Toml::file(path));
        }
        figment = figment.merge(Env::prefixed("RUSTFLOW_").split("__"));
        Self::load_from_figment(figment)
    }

    /// Extracts and validates configuration from an arbitrary [`Figment`] pipeline.
    pub fn load_from_figment(figment: Figment) -> Result<Self> {
        let cfg: Self = figment
            .extract()
            .map_err(|err| RustflowError::Config(err.to_string()))?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Validates cross-field and boundary invariants before starting subsystems.
    pub fn validate(&self) -> Result<()> {
        if self.server.host.trim().is_empty() {
            return Err(RustflowError::Config(
                "server.host must not be empty".to_string(),
            ));
        }
        if self.server.port == 0 {
            return Err(RustflowError::Config(
                "server.port must be greater than 0".to_string(),
            ));
        }
        if self.server.api_keys.iter().any(|k| k.trim().is_empty()) {
            return Err(RustflowError::Config(
                "server.api_keys entries must not be empty or whitespace".to_string(),
            ));
        }
        if self.server.scoped_keys.iter().any(|k| {
            k.name.trim().is_empty() || k.key.trim().is_empty() || k.workspace.trim().is_empty()
        }) {
            return Err(RustflowError::Config(
                "server.scoped_keys entries must have non-empty name, key, and workspace"
                    .to_string(),
            ));
        }
        if self.server.basic_auth.iter().any(|u| {
            u.username.trim().is_empty()
                || u.password.trim().is_empty()
                || u.workspace.trim().is_empty()
        }) {
            return Err(RustflowError::Config(
                "server.basic_auth entries must have non-empty username, password, and workspace"
                    .to_string(),
            ));
        }
        if self
            .server
            .webhook_secrets
            .iter()
            .any(|(slug, secret)| slug.trim().is_empty() || secret.trim().is_empty())
        {
            return Err(RustflowError::Config(
                "server.webhook_secrets entries must have non-empty slug keys and secret values"
                    .to_string(),
            ));
        }
        if let Some(ref key) = self.server.secret_key
            && key.trim().is_empty()
        {
            return Err(RustflowError::Config(
                "server.secret_key must not be empty when set".to_string(),
            ));
        }

        match &self.storage {
            StorageConfig::Sqlite {
                path,
                max_read_connections,
                busy_timeout_ms,
            } => {
                if path.as_os_str().is_empty() {
                    return Err(RustflowError::Config(
                        "storage.path must not be empty for sqlite backend".to_string(),
                    ));
                }
                if *max_read_connections == 0 {
                    return Err(RustflowError::Config(
                        "storage.max_read_connections must be >= 1".to_string(),
                    ));
                }
                if *busy_timeout_ms == 0 {
                    return Err(RustflowError::Config(
                        "storage.busy_timeout_ms must be >= 1".to_string(),
                    ));
                }
            }
            StorageConfig::Postgres {
                url,
                max_connections,
                min_connections,
                acquire_timeout_secs,
            } => {
                if url.trim().is_empty() {
                    return Err(RustflowError::Config(
                        "storage.url must not be empty for postgres backend".to_string(),
                    ));
                }
                if *max_connections == 0 {
                    return Err(RustflowError::Config(
                        "storage.max_connections must be >= 1".to_string(),
                    ));
                }
                if min_connections > max_connections {
                    return Err(RustflowError::Config(format!(
                        "storage.min_connections ({min_connections}) cannot exceed max_connections ({max_connections})"
                    )));
                }
                if *acquire_timeout_secs == 0 {
                    return Err(RustflowError::Config(
                        "storage.acquire_timeout_secs must be >= 1".to_string(),
                    ));
                }
            }
        }

        match &self.messaging {
            MessagingConfig::InMemory { channel_capacity } => {
                if *channel_capacity == 0 {
                    return Err(RustflowError::Config(
                        "messaging.channel_capacity must be >= 1".to_string(),
                    ));
                }
            }
            MessagingConfig::Nats { url, stream_name } => {
                if url.trim().is_empty() || stream_name.trim().is_empty() {
                    return Err(RustflowError::Config(
                        "messaging.url and messaging.stream_name must not be empty for nats"
                            .to_string(),
                    ));
                }
            }
            MessagingConfig::Redis { url, stream_prefix } => {
                if url.trim().is_empty() || stream_prefix.trim().is_empty() {
                    return Err(RustflowError::Config(
                        "messaging.url and messaging.stream_prefix must not be empty for redis"
                            .to_string(),
                    ));
                }
            }
        }

        if self.observability.log_level.trim().is_empty() {
            return Err(RustflowError::Config(
                "observability.log_level must not be empty".to_string(),
            ));
        }

        let max_win = crate::model::MAX_SCHEDULE_WINDOW_SECS as u64;
        if self.scheduler.poll_interval_secs == 0 {
            return Err(RustflowError::Config(
                "scheduler.poll_interval_secs must be >= 1".to_string(),
            ));
        }
        if self.scheduler.lookahead_secs == 0 || self.scheduler.lookahead_secs > max_win {
            return Err(RustflowError::Config(format!(
                "scheduler.lookahead_secs must be within 1..={max_win}"
            )));
        }
        if self.scheduler.default_catchup_window_secs > max_win {
            return Err(RustflowError::Config(format!(
                "scheduler.default_catchup_window_secs must be <= {max_win}"
            )));
        }
        if self.scheduler.default_late_run_expiration_secs > max_win {
            return Err(RustflowError::Config(format!(
                "scheduler.default_late_run_expiration_secs must be <= {max_win}"
            )));
        }
        if self.scheduler.max_runs_per_deployment == 0 {
            return Err(RustflowError::Config(
                "scheduler.max_runs_per_deployment must be >= 1".to_string(),
            ));
        }
        if self.reaper.interval_secs == 0 {
            return Err(RustflowError::Config(
                "reaper.interval_secs must be >= 1".to_string(),
            ));
        }
        if self.reaper.worker_stale_after_secs == 0 || self.reaper.worker_stale_after_secs > max_win
        {
            return Err(RustflowError::Config(format!(
                "reaper.worker_stale_after_secs must be within 1..={max_win}"
            )));
        }
        if self.reaper.startup_grace_secs > max_win {
            return Err(RustflowError::Config(format!(
                "reaper.startup_grace_secs must be <= {max_win}"
            )));
        }
        if self.reaper.pending_timeout_secs > max_win {
            return Err(RustflowError::Config(format!(
                "reaper.pending_timeout_secs must be <= {max_win}"
            )));
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_is_valid_sqlite() {
        let cfg = RustflowConfig::default();
        assert!(cfg.validate().is_ok());
        assert!(matches!(cfg.storage, StorageConfig::Sqlite { .. }));
    }

    #[test]
    fn figment_layers_toml_and_overrides() {
        let toml_str = r#"
[server]
host = "0.0.0.0"
port = 5200

[storage]
backend = "postgres"
url = "postgres://u:p@localhost:5432/db"
max_connections = 16
min_connections = 2
acquire_timeout_secs = 8

[observability]
log_level = "debug"
log_format = "json"
"#;

        let figment = Figment::from(Serialized::defaults(RustflowConfig::default()))
            .merge(Toml::string(toml_str))
            .merge(Serialized::default("server.port", 6200u16));

        let cfg = RustflowConfig::load_from_figment(figment).expect("valid layered config");
        assert_eq!(cfg.server.host, "0.0.0.0");
        assert_eq!(cfg.server.port, 6200);
        assert_eq!(cfg.observability.log_level, "debug");
        assert_eq!(cfg.observability.log_format, LogFormat::Json);
        assert_eq!(
            cfg.storage,
            StorageConfig::Postgres {
                url: "postgres://u:p@localhost:5432/db".to_string(),
                max_connections: 16,
                min_connections: 2,
                acquire_timeout_secs: 8,
            }
        );
    }

    #[test]
    fn validation_rejects_invalid_boundaries() {
        let mut cfg = RustflowConfig::default();
        cfg.server.port = 0;
        assert!(cfg.validate().is_err());

        let cfg = RustflowConfig {
            storage: StorageConfig::Sqlite {
                path: PathBuf::from("./test.db"),
                max_read_connections: 0,
                busy_timeout_ms: 1000,
            },
            ..Default::default()
        };
        assert!(cfg.validate().is_err());

        let cfg = RustflowConfig {
            storage: StorageConfig::Postgres {
                url: "postgres://localhost/db".to_string(),
                max_connections: 4,
                min_connections: 8,
                acquire_timeout_secs: 5,
            },
            ..Default::default()
        };
        assert!(cfg.validate().is_err());

        let cfg = RustflowConfig {
            messaging: MessagingConfig::InMemory {
                channel_capacity: 0,
            },
            ..Default::default()
        };
        assert!(cfg.validate().is_err());

        let mut blank_api_key = RustflowConfig::default();
        blank_api_key.server.api_keys = vec!["   ".to_string()];
        assert!(blank_api_key.validate().is_err());

        let mut empty_secret = RustflowConfig::default();
        empty_secret.server.secret_key = Some(String::new());
        assert!(empty_secret.validate().is_err());

        assert_eq!("api".parse::<ServerRole>().unwrap(), ServerRole::Api);
        assert_eq!(
            "background".parse::<ServerRole>().unwrap(),
            ServerRole::Background
        );
        assert!("invalid".parse::<ServerRole>().is_err());

        let mut bad_sched = RustflowConfig::default();
        bad_sched.scheduler.poll_interval_secs = 0;
        assert!(bad_sched.validate().is_err());

        let mut bad_sched = RustflowConfig::default();
        bad_sched.scheduler.lookahead_secs = 0;
        assert!(bad_sched.validate().is_err());

        let mut bad_sched = RustflowConfig::default();
        bad_sched.scheduler.max_runs_per_deployment = 0;
        assert!(bad_sched.validate().is_err());

        let mut bad_reaper = RustflowConfig::default();
        bad_reaper.reaper.interval_secs = 0;
        assert!(bad_reaper.validate().is_err());

        let mut bad_reaper = RustflowConfig::default();
        bad_reaper.reaper.worker_stale_after_secs = 0;
        assert!(bad_reaper.validate().is_err());

        let mut bad_scoped = RustflowConfig::default();
        bad_scoped.server.scoped_keys.push(ScopedApiKeyConfig {
            name: " ".to_string(),
            key: "k".to_string(),
            role: Role::Viewer,
            workspace: "default".to_string(),
        });
        assert!(bad_scoped.validate().is_err());

        let mut bad_basic = RustflowConfig::default();
        bad_basic.server.basic_auth.push(BasicUserConfig {
            username: "alice".to_string(),
            password: "".to_string(),
            role: Role::Operator,
            workspace: "default".to_string(),
        });
        assert!(bad_basic.validate().is_err());

        let mut bad_wh = RustflowConfig::default();
        bad_wh
            .server
            .webhook_secrets
            .insert("deploy".to_string(), "   ".to_string());
        assert!(bad_wh.validate().is_err());
    }

    #[test]
    fn figment_parses_scheduler_and_reaper_sections() {
        let toml_str = r#"
[scheduler]
poll_interval_secs = 2
lookahead_secs = 120
max_runs_per_deployment = 25
default_catchup_window_secs = 900
default_late_run_expiration_secs = 600

[reaper]
interval_secs = 3
worker_stale_after_secs = 45
startup_grace_secs = 15
pending_timeout_secs = 90
orphan_pending_action = "crash"
orphan_running_action = "requeue"
max_orphan_requeues = 5
"#;
        let figment = Figment::from(Serialized::defaults(RustflowConfig::default()))
            .merge(Toml::string(toml_str));
        let cfg = RustflowConfig::load_from_figment(figment).expect("valid config");
        assert_eq!(cfg.scheduler.poll_interval_secs, 2);
        assert_eq!(cfg.scheduler.lookahead_secs, 120);
        assert_eq!(cfg.scheduler.max_runs_per_deployment, 25);
        assert_eq!(cfg.scheduler.default_catchup_window_secs, 900);
        assert_eq!(cfg.scheduler.default_late_run_expiration_secs, 600);
        assert_eq!(cfg.reaper.interval_secs, 3);
        assert_eq!(cfg.reaper.worker_stale_after_secs, 45);
        assert_eq!(cfg.reaper.startup_grace_secs, 15);
        assert_eq!(cfg.reaper.pending_timeout_secs, 90);
        assert_eq!(cfg.reaper.orphan_pending_action, OrphanRunAction::Crash);
        assert_eq!(cfg.reaper.orphan_running_action, OrphanRunAction::Requeue);
        assert_eq!(cfg.reaper.max_orphan_requeues, 5);
    }
}
