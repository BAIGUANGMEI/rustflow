//! MiniJinja renderer expanding work pool `base_job_template` definitions into concrete jobs.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use minijinja::Environment;
use rustflow_core::{Result, RustflowError};
use rustflow_proto::v1;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::driver::RenderedJob;

#[derive(Debug, Deserialize)]
struct JobTemplate {
    #[serde(default)]
    command: Vec<String>,
    #[serde(default)]
    working_dir: Option<String>,
    #[serde(default)]
    env: HashMap<String, String>,
    #[serde(default)]
    image: Option<String>,
    #[serde(default)]
    network_mode: Option<String>,
    #[serde(default)]
    namespace: Option<String>,
    #[serde(default)]
    service_account: Option<String>,
}

/// Optional deployment metadata passed into MiniJinja template rendering and runtime env vars.
#[derive(Copy, Clone, Debug, Default)]
pub struct DeploymentTemplateContext<'a> {
    pub entrypoint: Option<&'a str>,
    pub working_dir: Option<&'a str>,
    pub pull_steps_json: Option<&'a str>,
}

/// Renders a work pool's JSON `base_job_template` against `flow_run` metadata and `api_url`.
pub fn render_job_template(
    template_json: &str,
    flow_run: &v1::FlowRunMessage,
    api_url: &str,
) -> Result<RenderedJob> {
    render_job_template_with_context(
        template_json,
        flow_run,
        api_url,
        DeploymentTemplateContext::default(),
    )
}

/// Renders a work pool's JSON `base_job_template` with optional deployment `entrypoint` and `working_dir`.
pub fn render_job_template_with_deployment(
    template_json: &str,
    flow_run: &v1::FlowRunMessage,
    api_url: &str,
    entrypoint: Option<&str>,
    deployment_working_dir: Option<&str>,
) -> Result<RenderedJob> {
    render_job_template_with_context(
        template_json,
        flow_run,
        api_url,
        DeploymentTemplateContext {
            entrypoint,
            working_dir: deployment_working_dir,
            pull_steps_json: None,
        },
    )
}

/// Renders a work pool's JSON `base_job_template` with full [`DeploymentTemplateContext`].
pub fn render_job_template_with_context(
    template_json: &str,
    flow_run: &v1::FlowRunMessage,
    api_url: &str,
    dep_ctx: DeploymentTemplateContext<'_>,
) -> Result<RenderedJob> {
    let entrypoint = dep_ctx.entrypoint;
    let deployment_working_dir = dep_ctx.working_dir;
    let pull_steps_raw = dep_ctx
        .pull_steps_json
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "[]");
    let pull_steps_val: Value = match pull_steps_raw {
        Some(raw) => serde_json::from_str(raw).map_err(|err| {
            RustflowError::InvalidInput(format!("invalid deployment pull_steps_json: {err}"))
        })?,
        None => json!([]),
    };
    let raw: Value = serde_json::from_str(template_json).map_err(|err| {
        RustflowError::InvalidInput(format!("invalid base_job_template JSON: {err}"))
    })?;
    let gpu = rustflow_core::gpu::GpuRequest::from_template(&raw)?.map(|request| {
        crate::driver::GpuBinding {
            request,
            ids: Vec::new(),
        }
    });
    let raw_template: JobTemplate = serde_json::from_value(raw).map_err(|err| {
        RustflowError::InvalidInput(format!("invalid base_job_template JSON: {err}"))
    })?;

    if raw_template.command.is_empty() && raw_template.image.is_none() {
        return Err(RustflowError::InvalidInput(
            "base_job_template must specify `command` or `image`".to_string(),
        ));
    }

    let parameters: Value = if flow_run.parameters_json.trim().is_empty() {
        json!({})
    } else {
        serde_json::from_str(&flow_run.parameters_json).map_err(|err| {
            RustflowError::Serialization(format!("invalid flow_run.parameters_json: {err}"))
        })?
    };

    let ctx = json!({
        "api_url": api_url,
        "flow_run": {
            "id": flow_run.id,
            "flow_id": flow_run.flow_id,
            "deployment_id": flow_run.deployment_id,
            "name": flow_run.name,
            "parameters": parameters,
        },
        "deployment": {
            "entrypoint": entrypoint,
            "working_dir": deployment_working_dir,
            "pull_steps": pull_steps_val,
        }
    });

    let mut env_engine = Environment::new();
    env_engine.set_fuel(Some(50_000));
    let template_ctx = minijinja::Value::from(minijinja::value::Serde(&ctx));
    let render_field = |tpl: &str, label: &str| -> Result<String> {
        env_engine
            .render_str(tpl, template_ctx.clone())
            .map_err(|err| {
                RustflowError::InvalidInput(format!("failed to render template `{label}`: {err}"))
            })
    };

    let mut command = Vec::with_capacity(raw_template.command.len());
    for (idx, part) in raw_template.command.iter().enumerate() {
        let rendered = render_field(part, &format!("command[{idx}]"))?;
        if rendered.is_empty() && idx == 0 {
            return Err(RustflowError::InvalidInput(
                "rendered command[0] executable must not be empty".to_string(),
            ));
        }
        command.push(rendered);
    }

    let working_dir = raw_template
        .working_dir
        .as_deref()
        .map(|tpl| render_field(tpl, "working_dir"))
        .transpose()?
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            deployment_working_dir
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        })
        .map(PathBuf::from);

    let mut env = HashMap::with_capacity(raw_template.env.len() + 7);
    for (k, v) in raw_template.env {
        env.insert(k.clone(), render_field(&v, &format!("env.{k}"))?);
    }

    // Inject standard rustflow runtime variables without overriding explicit template entries.
    env.entry("RUSTFLOW_API_URL".to_string())
        .or_insert_with(|| api_url.to_string());
    env.entry("RUSTFLOW_FLOW_RUN_ID".to_string())
        .or_insert_with(|| flow_run.id.clone());
    env.entry("RUSTFLOW_FLOW_RUN_PARAMETERS".to_string())
        .or_insert_with(|| flow_run.parameters_json.clone());
    if let Some(ref dep_id) = flow_run.deployment_id {
        env.entry("RUSTFLOW_DEPLOYMENT_ID".to_string())
            .or_insert_with(|| dep_id.clone());
    }
    if let Some(ep) = entrypoint.map(str::trim).filter(|s| !s.is_empty()) {
        env.entry("RUSTFLOW_ENTRYPOINT".to_string())
            .or_insert_with(|| ep.to_string());
    }
    if let Some(wd) = deployment_working_dir
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        // The driver already enters the rendered directory before starting
        // the runner. Resolving the same relative path again would double it.
        let path = Path::new(wd);
        let runner_dir = if !path.has_root() && working_dir.as_deref() == Some(path) {
            "."
        } else {
            wd
        };
        env.entry("RUSTFLOW_WORKING_DIR".to_string())
            .or_insert_with(|| runner_dir.to_string());
    }
    if let Some(raw_pull) = pull_steps_raw {
        env.entry("RUSTFLOW_PULL_STEPS".to_string())
            .or_insert_with(|| raw_pull.to_string());
    }

    let image = raw_template
        .image
        .as_deref()
        .map(|tpl| render_field(tpl, "image"))
        .transpose()?
        .filter(|s| !s.trim().is_empty());

    let network_mode = raw_template
        .network_mode
        .as_deref()
        .map(|tpl| render_field(tpl, "network_mode"))
        .transpose()?
        .filter(|s| !s.trim().is_empty());

    let namespace = raw_template
        .namespace
        .as_deref()
        .map(|tpl| render_field(tpl, "namespace"))
        .transpose()?
        .filter(|s| !s.trim().is_empty());

    let service_account = raw_template
        .service_account
        .as_deref()
        .map(|tpl| render_field(tpl, "service_account"))
        .transpose()?
        .filter(|s| !s.trim().is_empty());

    if command.is_empty() && image.is_none() {
        return Err(RustflowError::InvalidInput(
            "rendered job template must specify a non-empty `command` or `image`".to_string(),
        ));
    }

    Ok(RenderedJob {
        gpu,
        command,
        working_dir,
        env,
        image,
        network_mode,
        namespace,
        service_account,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_flow_run() -> v1::FlowRunMessage {
        v1::FlowRunMessage {
            id: "run-123".to_string(),
            flow_id: "flow-456".to_string(),
            deployment_id: Some("dep-789".to_string()),
            work_pool_id: None,
            parent_task_run_id: None,
            root_flow_run_id: None,
            name: "daily-batch".to_string(),
            state: None,
            parameters_json: r#"{"script":"pipeline.py","env":"prod"}"#.to_string(),
            idempotency_key: None,
            scheduled_start_time: None,
            start_time: None,
            end_time: None,
            version: 2,
            created_at: None,
            updated_at: None,
        }
    }

    #[test]
    fn renders_command_env_and_injects_runtime_defaults() {
        let tpl = r#"{
            "command": ["python", "{{ flow_run.parameters.script }}"],
            "working_dir": "/work/{{ flow_run.parameters.env }}",
            "env": {
                "TARGET_ENV": "{{ flow_run.parameters.env }}",
                "RUN_NAME": "{{ flow_run.name }}"
            }
        }"#;
        let job = render_job_template(tpl, &sample_flow_run(), "http://127.0.0.1:4200")
            .expect("render ok");
        assert_eq!(job.command, vec!["python", "pipeline.py"]);
        assert_eq!(job.working_dir, Some(PathBuf::from("/work/prod")));
        assert_eq!(job.env.get("TARGET_ENV").map(String::as_str), Some("prod"));
        assert_eq!(
            job.env.get("RUSTFLOW_API_URL").map(String::as_str),
            Some("http://127.0.0.1:4200")
        );
        assert_eq!(
            job.env.get("RUSTFLOW_FLOW_RUN_ID").map(String::as_str),
            Some("run-123")
        );
        assert_eq!(
            job.env.get("RUSTFLOW_DEPLOYMENT_ID").map(String::as_str),
            Some("dep-789")
        );
    }

    #[test]
    fn rejects_empty_command_and_invalid_json() {
        let run = sample_flow_run();
        assert!(render_job_template("{}", &run, "http://127.0.0.1:4200").is_err());
        assert!(render_job_template("{bad-json", &run, "http://127.0.0.1:4200").is_err());
    }

    #[test]
    fn renders_docker_image_and_network_mode() {
        let tpl = r#"{
            "image": "python:{{ flow_run.parameters.py_tag | default('3.12-slim') }}",
            "network_mode": "host",
            "command": ["python", "-c", "print('ok')"]
        }"#;
        let job = render_job_template(tpl, &sample_flow_run(), "http://127.0.0.1:4200")
            .expect("render docker template");
        assert_eq!(job.image.as_deref(), Some("python:3.12-slim"));
        assert_eq!(job.network_mode.as_deref(), Some("host"));
        assert_eq!(job.command, vec!["python", "-c", "print('ok')"]);

        // Image-only templates (using image entrypoint/CMD) are accepted.
        let image_only = render_job_template(
            r#"{"image": "alpine:latest"}"#,
            &sample_flow_run(),
            "http://127.0.0.1:4200",
        )
        .expect("image-only template");
        assert_eq!(image_only.image.as_deref(), Some("alpine:latest"));
        assert!(image_only.command.is_empty());
    }

    #[test]
    fn renders_kubernetes_namespace_and_service_account() {
        let tpl = r#"{
            "image": "ghcr.io/example/worker:v1",
            "namespace": "batch-{{ flow_run.parameters.env }}",
            "service_account": "rustflow-runner",
            "command": ["python", "{{ flow_run.parameters.script }}"],
            "env": { "MODE": "k8s" }
        }"#;
        let job = render_job_template(tpl, &sample_flow_run(), "http://127.0.0.1:4200")
            .expect("render kubernetes template");
        assert_eq!(job.image.as_deref(), Some("ghcr.io/example/worker:v1"));
        assert_eq!(job.namespace.as_deref(), Some("batch-prod"));
        assert_eq!(job.service_account.as_deref(), Some("rustflow-runner"));
        assert_eq!(job.command, vec!["python", "pipeline.py"]);
        assert_eq!(job.env.get("MODE").map(String::as_str), Some("k8s"));
    }

    #[test]
    fn renders_deployment_entrypoint_and_working_dir_fallback() {
        let tpl = r#"{
            "command": ["python", "-m", "rustflow", "execute"],
            "env": {
                "EXPLICIT_EP": "{{ deployment.entrypoint }}"
            }
        }"#;
        let job = render_job_template_with_deployment(
            tpl,
            &sample_flow_run(),
            "http://127.0.0.1:4200",
            Some("flows/etl.py:daily_etl"),
            Some("/opt/flows"),
        )
        .expect("render with deployment");
        assert_eq!(job.working_dir, Some(PathBuf::from("/opt/flows")));
        assert_eq!(
            job.env.get("RUSTFLOW_ENTRYPOINT").map(String::as_str),
            Some("flows/etl.py:daily_etl")
        );
        assert_eq!(
            job.env.get("RUSTFLOW_WORKING_DIR").map(String::as_str),
            Some("/opt/flows")
        );
        assert_eq!(
            job.env.get("EXPLICIT_EP").map(String::as_str),
            Some("flows/etl.py:daily_etl")
        );
    }

    #[test]
    fn relative_deployment_directory_is_applied_once_and_explicit_overrides_win() {
        for (template, expected) in [
            (r#"{"command":["python"]}"#, "."),
            (
                r#"{"command":["python"],"working_dir":"elsewhere"}"#,
                "jobs",
            ),
            (
                r#"{"command":["python"],"env":{"RUSTFLOW_WORKING_DIR":"custom"}}"#,
                "custom",
            ),
        ] {
            let job = render_job_template_with_deployment(
                template,
                &sample_flow_run(),
                "http://127.0.0.1:4200",
                Some("flow.py:run"),
                Some("jobs"),
            )
            .unwrap();
            assert_eq!(job.env["RUSTFLOW_WORKING_DIR"], expected);
        }
    }

    #[test]
    fn renders_pull_steps_env_and_omits_when_empty() {
        let tpl = r#"{"command": ["python", "-m", "rustflow", "execute"]}"#;
        let pull_json = r#"[{"kind":"git_clone","repository":"https://example.com/repo.git"}]"#;
        let with_pull = render_job_template_with_context(
            tpl,
            &sample_flow_run(),
            "http://127.0.0.1:4200",
            DeploymentTemplateContext {
                entrypoint: Some("flow.py:run"),
                working_dir: None,
                pull_steps_json: Some(pull_json),
            },
        )
        .expect("render with pull steps");
        assert_eq!(
            with_pull.env.get("RUSTFLOW_PULL_STEPS").map(String::as_str),
            Some(pull_json)
        );

        let empty_pull = render_job_template_with_context(
            tpl,
            &sample_flow_run(),
            "http://127.0.0.1:4200",
            DeploymentTemplateContext {
                entrypoint: Some("flow.py:run"),
                working_dir: None,
                pull_steps_json: Some("[]"),
            },
        )
        .expect("render empty pull steps");
        assert!(!empty_pull.env.contains_key("RUSTFLOW_PULL_STEPS"));
    }

    #[test]
    fn rejects_runaway_template_via_fuel_limit() {
        let tpl = r#"{"command":["python","-c","{% for i in range(100000) %}x{% endfor %}"]}"#;
        let err = render_job_template_with_context(
            tpl,
            &sample_flow_run(),
            "http://127.0.0.1:4200",
            DeploymentTemplateContext::default(),
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.to_lowercase().contains("fuel") || err.contains("failed to render"),
            "{err}"
        );
    }
}
