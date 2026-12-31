//! Keep the database representation readable by servers predating the public
//! `rrule` spelling. SQLite also compares the JSON text on upsert to decide
//! whether the schedule changed and its catch-up window needs resetting.

use chrono::{DateTime, Utc};
use rustflow_core::{Result, RustflowError, Schedule, UpsertDeployment};
use rustflow_schedule::validate_schedule;
use serde::Serialize;

use crate::DeploymentRepo;

#[derive(Serialize)]
#[serde(untagged)]
pub(crate) enum StoredSchedule {
    LegacyRule {
        kind: &'static str,
        rrule: String,
        timezone: String,
    },
    Other(Schedule),
}

/// Check the same effective list the scheduler will execute. Paused drafts
/// may contain unfinished rules until the user tries to activate them.
pub(crate) async fn prepare(
    repo: &dyn DeploymentRepo,
    cmd: &UpsertDeployment,
    now: DateTime<Utc>,
) -> Result<Vec<StoredSchedule>> {
    let schedules = cmd.normalized_schedules();
    if !cmd.paused {
        // A rule with no explicit DTSTART keeps the original creation time
        // on updates. Validate UNTIL against that start, even after expiry.
        let anchor = if schedules.iter().any(|s| {
            matches!(s,
                Schedule::RRule { rrule, .. } if !rrule.contains("DTSTART")
            )
        }) {
            repo.get_deployment_by_name(cmd.flow_id, &cmd.name)
                .await?
                .map_or(now, |dep| dep.created_at)
        } else {
            now
        };
        for (index, schedule) in schedules.iter().enumerate() {
            validate_schedule(schedule, anchor).map_err(|err| match err {
                RustflowError::InvalidInput(reason) => {
                    RustflowError::InvalidInput(format!("schedules[{index}]: {reason}"))
                }
                other => other,
            })?;
        }
    }
    Ok(for_storage(schedules))
}

fn for_storage(schedules: Vec<Schedule>) -> Vec<StoredSchedule> {
    schedules
        .into_iter()
        .map(|schedule| match schedule {
            Schedule::RRule { rrule, timezone } => StoredSchedule::LegacyRule {
                kind: "r_rule",
                rrule,
                timezone,
            },
            other => StoredSchedule::Other(other),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn old_servers_read_unchanged_primary_and_mixed_schedule_json() {
        let original = r#"[{"kind":"r_rule","rrule":"FREQ=DAILY","timezone":"UTC"},{"kind":"interval","seconds":30,"anchor_time":null}]"#;
        let decoded: Vec<Schedule> = serde_json::from_str(original).unwrap();
        let stored = for_storage(decoded);
        assert_eq!(serde_json::to_string(&stored).unwrap(), original);
        assert_eq!(serde_json::to_value(&stored[0]).unwrap()["kind"], "r_rule");
    }
}
