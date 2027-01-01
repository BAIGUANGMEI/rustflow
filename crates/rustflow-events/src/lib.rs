//! Event ingestion, action executors, and reactive/proactive automation engine.

pub mod actions;
mod jobs;
mod rule_index;
pub use jobs::run_action_worker;
pub mod engine;
pub mod ingestor;

pub use actions::{ActionContext, ActionExecutor, DefaultActionExecutor};
pub use engine::AutomationEngine;
pub use ingestor::EventIngestor;
