//! Background control-plane services for `rustflow` (scheduler, lease & worker reaper).

pub mod reaper;
pub mod scheduler;

pub use reaper::{LeaseReaperService, ReaperConfig, ReaperStateChangeCallback, ReaperTickSummary};

// Preserve the public schedule module and top-level helpers for existing callers.
pub use rustflow_schedule as schedule;
pub use schedule::{upcoming_occurrences, upcoming_occurrences_anchored};

pub use scheduler::{
    SchedulerConfig, SchedulerService, SchedulerTickSummary, WorkAvailableCallback,
};
