//! The latest error of a failing DAG: which task failed, and the line of its log that says why.

use std::collections::HashMap;
use std::sync::LazyLock;

use regex::Regex;

use crate::airflow::types::{Dag, DagRun, RunState, TaskInstance, TiState};
use crate::logic::traceback::sanitize;

/// Log lines past this many are never read.
const MAX_LOG_LINES: usize = 200_000;

/// What the DAG list shows under a failing DAG, for one run.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FailureLine {
    /// The first task that failed in the run. `None` until it is known.
    pub task: Option<String>,
    pub error: Option<String>,
    /// Nothing more is coming for this run.
    pub settled: bool,
}

/// The failed task instance that ended first. Ties go by task id, then map index.
/// `upstream_failed` does not count.
pub fn first_failed_task(tis: &[TaskInstance]) -> Option<&TaskInstance> {
    tis.iter()
        .filter(|ti| ti.state == TiState::Failed)
        // A failed instance without an end date sorts last
        .min_by_key(|ti| {
            (
                ti.end_date.is_none(),
                ti.end_date,
                ti.task_id.as_str(),
                ti.map_index,
            )
        })
}

static EXCEPTION: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^[A-Za-z_][\w.]*(Error|Exception|Exit|Interrupt|Timeout)\b.*?: .+")
        .expect("valid pattern")
});

/// The last exception line of a task log. Without one, the message of the last
/// `ERROR -` line.
pub fn error_summary(log: &str) -> Option<String> {
    let mut exception = None;
    let mut logged = None;
    for raw in log.lines().take(MAX_LOG_LINES) {
        let line = sanitize(raw);
        if line.contains(": ") && EXCEPTION.is_match(&line) {
            exception = Some(line);
        } else if let Some((_, message)) = line.split_once(" ERROR - ") {
            logged = Some(message.to_string());
        }
    }
    let text = exception.or(logged)?.trim().to_string();
    (!text.is_empty()).then_some(text)
}

/// The newest finished run, when it failed. The same run that puts a DAG in "failing now".
pub fn newest_failed_run(runs: &[DagRun]) -> Option<&DagRun> {
    runs.iter()
        .filter(|r| matches!(r.state, RunState::Success | RunState::Failed))
        .max_by_key(|r| (r.end_date, r.start_date))
        .filter(|r| r.state == RunState::Failed)
}

/// `(dag id, run id)` of the newest failed run of every unpaused DAG, in DAG id order.
pub fn failed_runs(dags: &[Dag], recent: &HashMap<String, Vec<DagRun>>) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = dags
        .iter()
        .filter(|d| !d.is_paused)
        .filter_map(|d| {
            let run = newest_failed_run(recent.get(&d.dag_id)?)?;
            Some((d.dag_id.clone(), run.dag_run_id.clone()))
        })
        .collect();
    out.sort();
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const FAILED: &str = include_str!("../../tests/fixtures/v1/log_failed.txt");

    fn ti(task: &str, state: &str, end: Option<&str>) -> TaskInstance {
        serde_json::from_value(serde_json::json!({
            "dag_id": "d", "dag_run_id": "r", "task_id": task, "map_index": -1,
            "state": state, "try_number": 1, "end_date": end,
        }))
        .unwrap()
    }

    fn picked(tis: &[TaskInstance]) -> Option<&str> {
        first_failed_task(tis).map(|t| t.task_id.as_str())
    }

    #[test]
    fn first_failed_task_picks_earliest_end() {
        let tis = [
            ti("late", "failed", Some("2026-11-28T10:00:09Z")),
            ti("early", "failed", Some("2026-11-28T10:00:05Z")),
            ti(
                "downstream",
                "upstream_failed",
                Some("2026-11-28T10:00:01Z"),
            ),
            ti("fine", "success", Some("2026-11-28T10:00:00Z")),
        ];
        assert_eq!(picked(&tis), Some("early"));
        assert_eq!(picked(&tis[2..]), None);
    }

    #[test]
    fn first_failed_task_breaks_ties_by_task_id() {
        let at = Some("2026-11-28T10:00:05Z");
        let tis = [ti("b", "failed", at), ti("a", "failed", at)];
        assert_eq!(picked(&tis), Some("a"));
    }

    #[test]
    fn error_summary_finds_the_exception_line() {
        assert_eq!(
            error_summary(FAILED).as_deref(),
            Some("ValueError: duplicate key value violates unique constraint")
        );
    }

    #[test]
    fn error_summary_handles_odd_logs() {
        let mut big = String::from("host\nheader\n");
        for i in 0..100_000 {
            big.push_str(&format!("[2026-11-28] INFO - line {i}\n"));
        }
        big.push_str("RuntimeError: at the end\n");
        let started = std::time::Instant::now();
        assert_eq!(
            error_summary(&big).as_deref(),
            Some("RuntimeError: at the end")
        );
        assert!(started.elapsed() < std::time::Duration::from_secs(1));

        let logged = "x\n[2026-11-28, 10:00:00 UTC] {t.py:1} INFO - ok\n\
                      [2026-11-28, 10:00:01 UTC] {t.py:2} ERROR - Task failed: sensor timed out\n";
        assert_eq!(
            error_summary(logged).as_deref(),
            Some("Task failed: sensor timed out")
        );

        assert_eq!(
            error_summary("\x1b[31mValueError: \x1b[1mred\x1b[0m\n").as_deref(),
            Some("ValueError: red")
        );
        assert_eq!(error_summary("all fine\n"), None);
        assert_eq!(error_summary(""), None);
    }

    #[test]
    fn error_summary_ignores_lines_past_the_limit() {
        let mut log = String::from("ValueError: early\n");
        log.push_str(&"filler\n".repeat(MAX_LOG_LINES));
        log.push_str("KeyError: too late\n");
        assert_eq!(error_summary(&log).as_deref(), Some("ValueError: early"));
    }
}
