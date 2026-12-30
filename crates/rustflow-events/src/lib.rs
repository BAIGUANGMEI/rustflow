//! Event ingestion, action executors, and reactive/proactive automation engine.

pub mod actions;
pub mod engine;
pub mod ingestor;

pub use actions::{ActionContext, ActionExecutor, DefaultActionExecutor};
pub use engine::AutomationEngine;
pub use ingestor::EventIngestor;
