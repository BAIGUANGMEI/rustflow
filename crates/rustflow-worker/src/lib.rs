//! `rustflow` execution worker with pluggable `InfraDriver` and MiniJinja job rendering.

#[cfg(feature = "docker")]
pub mod docker;
pub mod driver;
mod gpu_agent;
#[cfg(feature = "kubernetes")]
pub mod kubernetes;
mod output;
pub mod process;
pub mod template;
pub mod worker;

#[cfg(feature = "docker")]
pub use docker::DockerDriver;
pub use driver::{ExecutionReport, InfraDriver, LogLine, LogLineSender, LogStream, RenderedJob};
#[cfg(feature = "kubernetes")]
pub use kubernetes::{
    KubernetesDriver, KubernetesDriverConfig, build_job_manifest, evaluate_job_status,
};
pub use process::ProcessDriver;
pub use template::{
    DeploymentTemplateContext, render_job_template, render_job_template_with_context,
    render_job_template_with_deployment,
};
pub use worker::{RustflowWorker, WorkerConfig};
