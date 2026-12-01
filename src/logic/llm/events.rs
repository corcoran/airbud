//! Which audit-log events were actions people took, as opposed to noise the tasks log themselves.

use crate::airflow::types::EventLog;

const PEOPLE: [&str; 8] = [
    "trigger",
    "clear",
    "dagrun_clear",
    "paused",
    "dagrun_failed",
    "dagrun_success",
    "dagrun_queued",
    "delete",
];

/// Triggers, clears, pause changes, run state changes and deletes, from the web UI
/// or the API, in the order given.
pub fn by_people(events: &[EventLog]) -> Vec<&EventLog> {
    events
        .iter()
        .filter(|e| PEOPLE.contains(&e.event.as_str()) || e.event.starts_with("api."))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const EVENTS: &str = include_str!("../../../tests/fixtures/v1/event_logs.json");

    fn event(name: &str) -> EventLog {
        serde_json::from_value(serde_json::json!({"when": null, "event": name})).unwrap()
    }

    #[test]
    fn people_events_only() {
        #[derive(serde::Deserialize)]
        struct Page {
            event_logs: Vec<EventLog>,
        }
        let page: Page = serde_json::from_str(EVENTS).unwrap();
        let mut kept: Vec<&str> = by_people(&page.event_logs)
            .into_iter()
            .map(|e| e.event.as_str())
            .collect();
        kept.dedup();
        assert_eq!(kept, ["api.patch_dag"]);

        let names = [
            "trigger",
            "clear",
            "dagrun_clear",
            "paused",
            "dagrun_failed",
            "dagrun_success",
            "dagrun_queued",
            "delete",
            "api.post_dag_run",
            "cli_task_run",
            "running",
            "success",
            "failed",
        ];
        let events: Vec<EventLog> = names.iter().map(|n| event(n)).collect();
        let kept: Vec<&str> = by_people(&events)
            .into_iter()
            .map(|e| e.event.as_str())
            .collect();
        assert_eq!(kept, names[..9]);
    }
}
