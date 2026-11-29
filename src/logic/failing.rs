use std::collections::HashMap;

use crate::airflow::types::{Dag, DagRun, ImportError};
use crate::logic::dag_list::{broken_file_errors, import_files, is_failing_now};

/// DAGs that are in the "failing now" group of the DAG list. Broken files are
/// counted by [`broken_files`].
pub fn failing_dags(
    dags: &[Dag],
    recent: &HashMap<String, Vec<DagRun>>,
    import_errors: &[ImportError],
) -> usize {
    let files = import_files(import_errors);
    dags.iter()
        .filter(|dag| is_failing_now(dag, recent.get(&dag.dag_id), &files))
        .count()
}

/// Files that failed to load and that no listed DAG comes from.
pub fn broken_files(dags: &[Dag], import_errors: &[ImportError]) -> usize {
    broken_file_errors(dags, import_errors).count()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dag(id: &str, file: &str, has_import_errors: Option<bool>) -> Dag {
        serde_json::from_value(serde_json::json!({
            "dag_id": id, "is_paused": false, "fileloc": file, "file_token": "t",
            "has_import_errors": has_import_errors,
        }))
        .unwrap()
    }

    fn run(dag_id: &str, id: &str, state: &str, end: Option<&str>) -> DagRun {
        serde_json::from_value(serde_json::json!({
            "dag_id": dag_id, "dag_run_id": id, "run_type": "scheduled", "state": state,
            "start_date": end, "end_date": end,
        }))
        .unwrap()
    }

    fn import_error(file: &str) -> ImportError {
        serde_json::from_value(serde_json::json!({
            "filename": file, "stack_trace": "x", "timestamp": null,
        }))
        .unwrap()
    }

    fn recent(runs: Vec<DagRun>) -> HashMap<String, Vec<DagRun>> {
        let mut map: HashMap<String, Vec<DagRun>> = HashMap::new();
        for r in runs {
            map.entry(r.dag_id.clone()).or_default().push(r);
        }
        map
    }

    #[test]
    fn counts_dags_whose_latest_finished_run_failed() {
        let dags = [dag("a", "/a.py", None), dag("b", "/b.py", None)];
        let runs = recent(vec![
            run("a", "1", "success", Some("2026-11-28T01:00:00Z")),
            run("a", "2", "failed", Some("2026-11-28T02:00:00Z")),
            run("b", "1", "failed", Some("2026-11-28T01:00:00Z")),
            run("b", "2", "success", Some("2026-11-28T02:00:00Z")),
        ]);
        assert_eq!(failing_dags(&dags, &runs, &[]), 1);
    }

    #[test]
    fn running_and_queued_runs_do_not_hide_the_latest_finished_one() {
        let dags = [dag("a", "/a.py", None)];
        let runs = recent(vec![
            run("a", "1", "failed", Some("2026-11-28T01:00:00Z")),
            run("a", "2", "running", None),
        ]);
        assert_eq!(failing_dags(&dags, &runs, &[]), 1);
    }

    #[test]
    fn import_errors_count_by_flag_or_by_file() {
        let dags = [
            dag("flagged", "/f.py", Some(true)),
            dag("by_file", "/g.py", None),
            dag("fine", "/h.py", Some(false)),
        ];
        assert_eq!(
            failing_dags(&dags, &HashMap::new(), &[import_error("/g.py")]),
            2
        );
    }

    #[test]
    fn failing_count_leaves_paused_dags_out() {
        let mut paused = dag("p", "/p.py", None);
        paused.is_paused = true;
        let mut broken = dag("b", "/b.py", Some(true));
        broken.is_paused = true;
        let dags = [paused, broken, dag("a", "/a.py", None)];
        let runs = recent(vec![
            run("p", "1", "failed", Some("2026-11-28T01:00:00Z")),
            run("a", "1", "failed", Some("2026-11-28T01:00:00Z")),
        ]);
        // `b` still counts for its import error
        assert_eq!(failing_dags(&dags, &runs, &[]), 2);
    }

    #[test]
    fn a_dag_is_counted_once() {
        let dags = [dag("a", "/a.py", Some(true))];
        let runs = recent(vec![run("a", "1", "failed", Some("2026-11-28T01:00:00Z"))]);
        assert_eq!(failing_dags(&dags, &runs, &[import_error("/a.py")]), 1);
    }

    #[test]
    fn runs_of_unknown_dags_are_ignored() {
        let runs = recent(vec![run(
            "gone",
            "1",
            "failed",
            Some("2026-11-28T01:00:00Z"),
        )]);
        assert_eq!(failing_dags(&[], &runs, &[]), 0);
    }

    #[test]
    fn broken_files_are_files_no_listed_dag_comes_from() {
        let dags = [dag("a", "/a.py", None)];
        let errors = [import_error("/a.py"), import_error("/gone.py")];
        assert_eq!(broken_files(&dags, &errors), 1);
        assert_eq!(failing_dags(&dags, &HashMap::new(), &errors), 1);
        assert_eq!(broken_files(&dags, &[]), 0);
    }
}
