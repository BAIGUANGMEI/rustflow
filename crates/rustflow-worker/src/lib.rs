//! `rustflow` execution worker with pluggable `InfraDriver` and MiniJinja job rendering.

#[cfg(feature = "docker")]
pub mod docker;
pub mod driver;
pub mod process;
pub mod template;
pub mod worker;

#[cfg(feature = "docker")]
pub use docker::DockerDriver;
pub use driver::{ExecutionReport, InfraDriver, RenderedJob};
pub use process::ProcessDriver;
pub use template::render_job_template;
pub use worker::{RustflowWorker, WorkerConfig};
