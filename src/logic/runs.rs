use std::collections::HashMap;

use chrono::{DateTime, Utc};

use crate::airflow::types::DagRun;

/// Adds `incoming` to each DAG's runs. A run with the same `dag_run_id` is
/// replaced. Each list ends up newest first and at most `keep` long.
pub fn merge_recent(recent: &mut HashMap<String, Vec<DagRun>>, incoming: Vec<DagRun>, keep: usize) {
    for run in incoming {
        let runs = recent.entry(run.dag_id.clone()).or_default();
        match runs.iter_mut().find(|r| r.dag_run_id == run.dag_run_id) {
            Some(existing) => *existing = run,
            None => runs.push(run),
        }
    }
    for runs in recent.values_mut() {
        sort_newest_first(runs);
        runs.truncate(keep);
    }
}

/// Adds `incoming` to one DAG's runs, replacing a run with the same
/// `dag_run_id`, and leaves them newest first. Nothing is dropped.
pub fn merge_runs(runs: &mut Vec<DagRun>, incoming: Vec<DagRun>) {
    for run in incoming {
        match runs.iter_mut().find(|r| r.dag_run_id == run.dag_run_id) {
            Some(existing) => *existing = run,
            None => runs.push(run),
        }
    }
    sort_newest_first(runs);
}

/// When a run is shown as happening: a scheduled run at the end of its data
/// interval (its scheduled time), any other run at its logical date.
pub fn run_time(run: &DagRun) -> Option<DateTime<Utc>> {
    let scheduled = (run.run_type == "scheduled")
        .then_some(run.data_interval_end)
        .flatten();
    scheduled.or(run.logical_date).or(run.start_date)
}

fn sort_newest_first(runs: &mut [DagRun]) {
    runs.sort_by_key(|r| std::cmp::Reverse((r.logical_date, r.start_date)));
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(dag_id: &str, id: &str, state: &str, logical: &str) -> DagRun {
        serde_json::from_value(serde_json::json!({
            "dag_id": dag_id, "dag_run_id": id, "run_type": "scheduled", "state": state,
            "logical_date": logical,
        }))
        .unwrap()
    }

    fn ids(recent: &HashMap<String, Vec<DagRun>>, dag: &str) -> Vec<String> {
        recent[dag].iter().map(|r| r.dag_run_id.clone()).collect()
    }

    #[test]
    fn same_run_id_is_replaced_not_duplicated() {
        let mut recent = HashMap::new();
        merge_recent(
            &mut recent,
            vec![run("a", "r1", "running", "2026-11-28T01:00:00Z")],
            10,
        );
        merge_recent(
            &mut recent,
            vec![run("a", "r1", "success", "2026-11-28T01:00:00Z")],
            10,
        );
        assert_eq!(ids(&recent, "a"), ["r1"]);
        assert_eq!(
            recent["a"][0].state,
            crate::airflow::types::RunState::Success
        );
    }

    #[test]
    fn newest_first_and_capped() {
        let mut recent = HashMap::new();
        merge_recent(
            &mut recent,
            vec![
                run("a", "r1", "success", "2026-11-28T01:00:00Z"),
                run("a", "r3", "success", "2026-11-28T03:00:00Z"),
                run("a", "r2", "success", "2026-11-28T02:00:00Z"),
            ],
            2,
        );
        assert_eq!(ids(&recent, "a"), ["r3", "r2"]);
    }

    #[test]
    fn dags_are_kept_apart() {
        let mut recent = HashMap::new();
        merge_recent(
            &mut recent,
            vec![
                run("a", "r1", "success", "2026-11-28T01:00:00Z"),
                run("b", "r1", "failed", "2026-11-28T01:00:00Z"),
            ],
            10,
        );
        assert_eq!(ids(&recent, "a"), ["r1"]);
        assert_eq!(ids(&recent, "b"), ["r1"]);
    }

    #[test]
    fn a_scheduled_run_is_shown_at_its_interval_end_and_others_at_the_logical_date() {
        let at = |s: &str| Some(s.parse::<chrono::DateTime<chrono::Utc>>().unwrap());
        let mut r = run("a", "r1", "success", "2026-11-28T05:00:00Z");
        r.data_interval_end = at("2026-11-28T06:00:00Z");
        r.start_date = at("2026-11-28T06:00:04Z");
        assert_eq!(run_time(&r), at("2026-11-28T06:00:00Z"));
        r.run_type = "manual".into();
        assert_eq!(run_time(&r), at("2026-11-28T05:00:00Z"));
        r.run_type = "scheduled".into();
        r.data_interval_end = None;
        assert_eq!(run_time(&r), at("2026-11-28T05:00:00Z"));
        r.logical_date = None;
        assert_eq!(run_time(&r), at("2026-11-28T06:00:04Z"));
    }
}
