//! Kubernetes Batch v1 `Job` [`InfraDriver`] powered by `kube` + `k8s-openapi`.

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use async_trait::async_trait;
use k8s_openapi::api::batch::v1::{Job, JobSpec, JobStatus};
use k8s_openapi::api::core::v1::{
    Container, EnvVar, EnvVarSource, Pod, PodSpec, PodTemplateSpec, SecretKeySelector,
};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use kube::Client;
use kube::api::{Api, DeleteParams, ListParams, LogParams, PostParams};
use rustflow_core::{Result, RustflowError};
use tokio::io::AsyncReadExt;
use tokio::time::{sleep, timeout};
use tokio_util::compat::FuturesAsyncReadCompatExt;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::driver::{ExecutionReport, InfraDriver, LogStream, RenderedJob};
use crate::output::OutputCapture;

const LOG_WINDOW_BYTES: i64 = 64 * 1024;
const JOB_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const LOG_TIMEOUT: Duration = Duration::from_secs(5);
const DELETE_TIMEOUT: Duration = Duration::from_secs(10);

fn sanitize_label_value(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') {
                c
            } else {
                '-'
            }
        })
        .take(63)
        .collect();
    let trimmed = cleaned.trim_matches(|c: char| !c.is_ascii_alphanumeric());
    if trimmed.is_empty() {
        "unknown".to_string()
    } else {
        trimmed.to_string()
    }
}

/// Configuration for [`KubernetesDriver`].
#[derive(Clone, Debug)]
pub struct KubernetesDriverConfig {
    pub default_namespace: String,
    pub default_image: Option<String>,
    pub image_pull_policy: String,
    pub ttl_seconds_after_finished: Option<i32>,
    pub cleanup_on_finish: bool,
    pub poll_interval: Duration,
    pub api_key_secret_name: Option<String>,
    pub api_key_secret_key: String,
}

impl Default for KubernetesDriverConfig {
    fn default() -> Self {
        Self {
            default_namespace: "default".to_string(),
            default_image: None,
            image_pull_policy: "IfNotPresent".to_string(),
            ttl_seconds_after_finished: Some(300),
            cleanup_on_finish: true,
            poll_interval: Duration::from_secs(2),
            api_key_secret_name: None,
            api_key_secret_key: "api-key".to_string(),
        }
    }
}

/// Builds a Kubernetes Batch v1 [`Job`] manifest from a [`RenderedJob`] and driver config.
pub fn build_job_manifest(
    job: &RenderedJob,
    config: &KubernetesDriverConfig,
    job_name: &str,
) -> Result<Job> {
    if job.gpu.is_some() {
        return Err(RustflowError::InvalidInput(
            "native GPU binding is not supported for Kubernetes".into(),
        ));
    }
    let image = job
        .image
        .clone()
        .or_else(|| config.default_image.clone())
        .ok_or_else(|| {
            RustflowError::InvalidInput(
                "kubernetes job requires `image` in base_job_template or --default-image"
                    .to_string(),
            )
        })?;

    let namespace = job
        .namespace
        .clone()
        .unwrap_or_else(|| config.default_namespace.clone());
    if namespace.trim().is_empty() {
        return Err(RustflowError::InvalidInput(
            "kubernetes namespace must not be empty".to_string(),
        ));
    }

    let mut labels = BTreeMap::new();
    labels.insert(
        "app.kubernetes.io/managed-by".to_string(),
        "rustflow".to_string(),
    );
    if let Some(run_id) = job.env.get("RUSTFLOW_FLOW_RUN_ID") {
        labels.insert(
            "rustflow.io/flow-run-id".to_string(),
            sanitize_label_value(run_id),
        );
    }

    let mut env_pairs: Vec<(&String, &String)> = job.env.iter().collect();
    env_pairs.sort_by_key(|(k, _)| *k);
    let env_vars: Vec<EnvVar> = env_pairs
        .into_iter()
        .map(|(k, v)| {
            if k == "RUSTFLOW_API_KEY"
                && let Some(ref secret_name) = config.api_key_secret_name
            {
                EnvVar {
                    name: k.clone(),
                    value: None,
                    value_from: Some(EnvVarSource {
                        secret_key_ref: Some(SecretKeySelector {
                            key: config.api_key_secret_key.clone(),
                            name: secret_name.clone(),
                            optional: None,
                        }),
                        ..Default::default()
                    }),
                }
            } else {
                EnvVar {
                    name: k.clone(),
                    value: Some(v.clone()),
                    ..Default::default()
                }
            }
        })
        .collect();

    let container = Container {
        name: "flow-run".to_string(),
        image: Some(image),
        image_pull_policy: Some(config.image_pull_policy.clone()),
        command: (!job.command.is_empty()).then(|| job.command.clone()),
        working_dir: job
            .working_dir
            .as_ref()
            .map(|p| p.to_string_lossy().into_owned()),
        env: (!env_vars.is_empty()).then_some(env_vars),
        ..Default::default()
    };

    Ok(Job {
        metadata: ObjectMeta {
            name: Some(job_name.to_string()),
            namespace: Some(namespace),
            labels: Some(labels.clone()),
            ..Default::default()
        },
        spec: Some(JobSpec {
            backoff_limit: Some(0),
            ttl_seconds_after_finished: config.ttl_seconds_after_finished,
            template: PodTemplateSpec {
                metadata: Some(ObjectMeta {
                    labels: Some(labels),
                    ..Default::default()
                }),
                spec: Some(PodSpec {
                    restart_policy: Some("Never".to_string()),
                    service_account_name: job.service_account.clone(),
                    containers: vec![container],
                    ..Default::default()
                }),
            },
            ..Default::default()
        }),
        ..Default::default()
    })
}

/// Evaluates a Kubernetes [`JobStatus`], returning `Some(true)` on completion,
/// `Some(false)` on failure, or `None` while the Job is still running.
#[must_use]
pub fn evaluate_job_status(status: &JobStatus) -> Option<bool> {
    if status.succeeded.unwrap_or(0) >= 1 {
        return Some(true);
    }
    if status.failed.unwrap_or(0) >= 1 {
        return Some(false);
    }
    if let Some(ref conditions) = status.conditions {
        for cond in conditions {
            if cond.status == "True" {
                match cond.type_.as_str() {
                    "Complete" => return Some(true),
                    "Failed" => return Some(false),
                    _ => {}
                }
            }
        }
    }
    None
}

/// Executes jobs as ephemeral Kubernetes Batch v1 `Job` workloads.
#[derive(Clone)]
pub struct KubernetesDriver {
    client: Client,
    config: KubernetesDriverConfig,
}

impl fmt::Debug for KubernetesDriver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KubernetesDriver")
            .field("config", &self.config)
            .finish()
    }
}

impl KubernetesDriver {
    /// Connects using standard kubeconfig / in-cluster environment discovery.
    pub async fn connect_default(config: KubernetesDriverConfig) -> Result<Self> {
        let client = Client::try_default().await.map_err(|err| {
            RustflowError::Internal(format!("failed to initialize Kubernetes client: {err}"))
        })?;
        Ok(Self { client, config })
    }

    /// Wraps an already configured [`kube::Client`].
    #[must_use]
    pub fn new(client: Client, config: KubernetesDriverConfig) -> Self {
        Self { client, config }
    }

    async fn fetch_job_logs(&self, namespace: &str, job_name: &str, output: &mut OutputCapture) {
        let pods: Api<Pod> = Api::namespaced(self.client.clone(), namespace);
        let lp = ListParams::default().labels(&format!("job-name={job_name}"));
        let Ok(list) = pods.list(&lp).await else {
            return;
        };
        let Some(pod_name) = list.items.first().and_then(|p| p.metadata.name.as_deref()) else {
            return;
        };
        let log_params = LogParams {
            container: Some("flow-run".to_string()),
            tail_lines: Some(200),
            limit_bytes: Some(LOG_WINDOW_BYTES),
            ..Default::default()
        };
        match pods.log_stream(pod_name, &log_params).await {
            Ok(reader) => {
                output
                    .read(reader.compat().take(LOG_WINDOW_BYTES as u64))
                    .await
            }
            Err(err) => {
                tracing::debug!(%pod_name, %namespace, error = %err, "failed to fetch kubernetes pod logs");
            }
        }
    }

    async fn delete_job_best_effort(&self, namespace: &str, job_name: &str) {
        let jobs: Api<Job> = Api::namespaced(self.client.clone(), namespace);
        match timeout(
            DELETE_TIMEOUT,
            jobs.delete(job_name, &DeleteParams::background()),
        )
        .await
        {
            Ok(Ok(_)) => {}
            Ok(Err(err)) => {
                tracing::warn!(%job_name, %namespace, error = %err, "failed to delete kubernetes job")
            }
            Err(_) => tracing::warn!(%job_name, %namespace, "timed out deleting kubernetes job"),
        }
    }
}

#[async_trait]
impl InfraDriver for KubernetesDriver {
    fn driver_type(&self) -> &'static str {
        "kubernetes"
    }

    async fn execute(
        &self,
        job: RenderedJob,
        cancel: CancellationToken,
    ) -> Result<ExecutionReport> {
        self.execute_with_logs(job, cancel, None).await
    }

    async fn execute_with_logs(
        &self,
        job: RenderedJob,
        cancel: CancellationToken,
        log_tx: Option<crate::driver::LogLineSender>,
    ) -> Result<ExecutionReport> {
        if cancel.is_cancelled() {
            return Ok(ExecutionReport {
                exit_code: None,
                stdout_tail: String::new(),
                stderr_tail: "kubernetes job cancelled before start".to_string(),
                success: false,
            });
        }
        let job_name = format!("rustflow-job-{}", Uuid::now_v7().simple());
        let manifest = build_job_manifest(&job, &self.config, &job_name)?;
        let namespace = manifest
            .metadata
            .namespace
            .clone()
            .unwrap_or_else(|| self.config.default_namespace.clone());

        let jobs: Api<Job> = Api::namespaced(self.client.clone(), &namespace);
        // Let a submitted create finish before trying to delete the job. Racing
        // a delete against the POST could leave a running job after a 404.
        match timeout(
            JOB_REQUEST_TIMEOUT,
            jobs.create(&PostParams::default(), &manifest),
        )
        .await
        {
            Ok(Ok(_)) => {}
            Ok(Err(err)) => {
                return Err(RustflowError::Internal(format!(
                    "kubernetes create job failed: {err}"
                )));
            }
            Err(_) => {
                self.delete_job_best_effort(&namespace, &job_name).await;
                return Err(RustflowError::Internal(format!(
                    "timed out creating kubernetes job {namespace}/{job_name}"
                )));
            }
        }

        let poll_interval = self.config.poll_interval.max(Duration::from_millis(100));
        let mut consecutive_errors = 0u32;
        const MAX_STATUS_POLL_RETRIES: u32 = 3;
        let outcome = loop {
            let poll = async {
                sleep(poll_interval).await;
                match timeout(JOB_REQUEST_TIMEOUT, jobs.get_status(&job_name)).await {
                    Ok(result) => result.map_err(|err| err.to_string()),
                    Err(_) => Err("request timed out".to_string()),
                }
            };
            let result = tokio::select! {
                biased;
                () = cancel.cancelled() => {
                    self.delete_job_best_effort(&namespace, &job_name).await;
                    return Ok(ExecutionReport {
                        exit_code: None,
                        stdout_tail: String::new(),
                        stderr_tail: "kubernetes job cancelled".to_string(),
                        success: false,
                    });
                }
                result = poll => result,
            };
            match result {
                Ok(current) => {
                    consecutive_errors = 0;
                    if let Some(done) = current.status.as_ref().and_then(evaluate_job_status) {
                        break done;
                    }
                }
                Err(err) => {
                    consecutive_errors += 1;
                    if consecutive_errors >= MAX_STATUS_POLL_RETRIES {
                        self.delete_job_best_effort(&namespace, &job_name).await;
                        return Err(RustflowError::Internal(format!(
                            "kubernetes get job status failed after {consecutive_errors} attempts: {err}"
                        )));
                    }
                    tracing::warn!(
                        %job_name,
                        %namespace,
                        attempt = consecutive_errors,
                        error = %err,
                        "transient kubernetes get_status failure; retrying"
                    );
                }
            }
        };

        // Pod logs are a combined stream. Preserve the outcome-based level,
        // but forward the fetched window before limiting the report to 4 KiB.
        let stream = if outcome {
            LogStream::Stdout
        } else {
            LogStream::Stderr
        };
        let mut output = OutputCapture::new(stream, log_tx);
        tokio::select! {
            biased;
            () = cancel.cancelled() => {}
            result = timeout(LOG_TIMEOUT, self.fetch_job_logs(&namespace, &job_name, &mut output)) => {
                if result.is_err() {
                    tracing::warn!(%job_name, %namespace, "timed out fetching kubernetes pod logs");
                }
            }
        }
        let logs = output.finish();
        if self.config.cleanup_on_finish {
            self.delete_job_best_effort(&namespace, &job_name).await;
        }

        if outcome {
            Ok(ExecutionReport {
                exit_code: Some(0),
                stdout_tail: logs,
                stderr_tail: String::new(),
                success: true,
            })
        } else {
            Ok(ExecutionReport {
                exit_code: Some(1),
                stdout_tail: String::new(),
                stderr_tail: logs,
                success: false,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::path::PathBuf;

    use k8s_openapi::api::batch::v1::JobCondition;

    use super::*;

    fn sample_job() -> RenderedJob {
        RenderedJob {
            gpu: None,
            command: vec!["python".to_string(), "flow.py".to_string()],
            working_dir: Some(PathBuf::from("/app")),
            env: HashMap::from([
                ("Z_VAR".to_string(), "last".to_string()),
                ("A_VAR".to_string(), "first".to_string()),
                (
                    "RUSTFLOW_FLOW_RUN_ID".to_string(),
                    "019c0000-0000-7000-8000-000000000001".to_string(),
                ),
            ]),
            image: Some("ghcr.io/example/rustflow-job:0.1.0".to_string()),
            network_mode: None,
            namespace: Some("ml-batch".to_string()),
            service_account: Some("ml-runner".to_string()),
        }
    }

    #[test]
    fn build_job_manifest_populates_spec_labels_and_sorted_env() {
        let cfg = KubernetesDriverConfig::default();
        let manifest =
            build_job_manifest(&sample_job(), &cfg, "rustflow-job-abc").expect("build manifest");

        assert_eq!(manifest.metadata.name.as_deref(), Some("rustflow-job-abc"));
        assert_eq!(manifest.metadata.namespace.as_deref(), Some("ml-batch"));
        let labels = manifest.metadata.labels.as_ref().expect("labels");
        assert_eq!(
            labels
                .get("app.kubernetes.io/managed-by")
                .map(String::as_str),
            Some("rustflow")
        );
        assert_eq!(
            labels.get("rustflow.io/flow-run-id").map(String::as_str),
            Some("019c0000-0000-7000-8000-000000000001")
        );

        let spec = manifest.spec.expect("job spec");
        assert_eq!(spec.backoff_limit, Some(0));
        assert_eq!(spec.ttl_seconds_after_finished, Some(300));
        let pod_spec = spec.template.spec.expect("pod spec");
        assert_eq!(pod_spec.restart_policy.as_deref(), Some("Never"));
        assert_eq!(pod_spec.service_account_name.as_deref(), Some("ml-runner"));

        let container = &pod_spec.containers[0];
        assert_eq!(
            container.image.as_deref(),
            Some("ghcr.io/example/rustflow-job:0.1.0")
        );
        assert_eq!(container.working_dir.as_deref(), Some("/app"));
        assert_eq!(
            container.command.as_ref().expect("command"),
            &vec!["python".to_string(), "flow.py".to_string()]
        );
        let env_names: Vec<&str> = container
            .env
            .as_ref()
            .expect("env")
            .iter()
            .map(|e| e.name.as_str())
            .collect();
        assert_eq!(env_names, vec!["A_VAR", "RUSTFLOW_FLOW_RUN_ID", "Z_VAR"]);
    }

    #[test]
    fn build_job_manifest_requires_image_and_uses_default_namespace() {
        let mut job = sample_job();
        job.image = None;
        job.namespace = None;

        let err = build_job_manifest(&job, &KubernetesDriverConfig::default(), "job-1");
        assert!(matches!(err, Err(RustflowError::InvalidInput(_))));

        let cfg = KubernetesDriverConfig {
            default_namespace: "prod-jobs".to_string(),
            default_image: Some("python:3.12-slim".to_string()),
            ..KubernetesDriverConfig::default()
        };
        let manifest = build_job_manifest(&job, &cfg, "job-2").expect("uses defaults");
        assert_eq!(manifest.metadata.namespace.as_deref(), Some("prod-jobs"));
        let image = manifest.spec.unwrap().template.spec.unwrap().containers[0]
            .image
            .clone();
        assert_eq!(image.as_deref(), Some("python:3.12-slim"));
    }

    #[test]
    fn evaluate_job_status_covers_all_states() {
        assert_eq!(evaluate_job_status(&JobStatus::default()), None);
        assert_eq!(
            evaluate_job_status(&JobStatus {
                active: Some(1),
                ..Default::default()
            }),
            None
        );
        assert_eq!(
            evaluate_job_status(&JobStatus {
                succeeded: Some(1),
                ..Default::default()
            }),
            Some(true)
        );
        assert_eq!(
            evaluate_job_status(&JobStatus {
                failed: Some(1),
                ..Default::default()
            }),
            Some(false)
        );
        assert_eq!(
            evaluate_job_status(&JobStatus {
                conditions: Some(vec![JobCondition {
                    type_: "Complete".to_string(),
                    status: "True".to_string(),
                    ..Default::default()
                }]),
                ..Default::default()
            }),
            Some(true)
        );
        assert_eq!(
            evaluate_job_status(&JobStatus {
                conditions: Some(vec![JobCondition {
                    type_: "Failed".to_string(),
                    status: "True".to_string(),
                    ..Default::default()
                }]),
                ..Default::default()
            }),
            Some(false)
        );
    }

    #[test]
    fn build_job_manifest_uses_secret_ref_for_api_key_when_configured() {
        let mut job = sample_job();
        job.env.insert(
            "RUSTFLOW_API_KEY".to_string(),
            "plaintext-secret".to_string(),
        );
        let cfg = KubernetesDriverConfig {
            api_key_secret_name: Some("rustflow-creds".to_string()),
            api_key_secret_key: "token".to_string(),
            ..KubernetesDriverConfig::default()
        };
        let manifest = build_job_manifest(&job, &cfg, "job-secret").expect("build manifest");
        let env = manifest.spec.unwrap().template.spec.unwrap().containers[0]
            .env
            .clone()
            .unwrap();
        let key_env = env
            .into_iter()
            .find(|e| e.name == "RUSTFLOW_API_KEY")
            .expect("api key env var present");
        assert!(key_env.value.is_none());
        let secret_ref = key_env.value_from.unwrap().secret_key_ref.unwrap();
        assert_eq!(secret_ref.name, "rustflow-creds");
        assert_eq!(secret_ref.key, "token");
    }
}
