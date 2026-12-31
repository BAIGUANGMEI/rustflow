//! Keep the database representation readable by servers predating the public
//! `rrule` spelling. SQLite also compares the JSON text on upsert to decide
//! whether the schedule changed and its catch-up window needs resetting.

use rustflow_core::Schedule;
use serde::Serialize;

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

pub(crate) fn for_storage(schedules: Vec<Schedule>) -> Vec<StoredSchedule> {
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
