//! What a clear covers: the choices under the cursor, the request each one
//! sends, and the preview built from Airflow's dry run and the grid's states.

use crate::airflow::client::{Clear, ClientError};
use crate::airflow::types::{TaskInstance, TiRef, TiState};
use crate::logic::actions::ROLE;
use crate::logic::banner::short_phrase;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClearChoice {
    Task,
    TaskDownstream,
    FailedInRun,
    EveryTask,
}

impl ClearChoice {
    pub fn label(self) -> &'static str {
        match self {
            ClearChoice::Task => "this task",
            ClearChoice::TaskDownstream => "this task + downstream",
            ClearChoice::FailedInRun => "only the failed tasks",
            ClearChoice::EveryTask => "every task in the run",
        }
    }
}

/// The two choices on a task cell (`task`) or on the run row.
pub fn choices(task: bool) -> [ClearChoice; 2] {
    if task {
        [ClearChoice::Task, ClearChoice::TaskDownstream]
    } else {
        [ClearChoice::FailedInRun, ClearChoice::EveryTask]
    }
}

/// The index into `choices` the dialog opens on.
pub fn default_choice(task: bool) -> usize {
    usize::from(task)
}

pub fn clear_for(run_id: &str, task_id: Option<&str>, choice: ClearChoice) -> Clear {
    Clear {
        run_id: run_id.to_string(),
        task_id: task_id.map(String::from),
        downstream: choice == ClearChoice::TaskDownstream,
        only_failed: choice == ClearChoice::FailedInRun,
    }
}

/// One task the clear covers. `count` is how many of its instances Airflow
/// named. `state` is the one state every known instance shares.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreviewRow {
    pub task_id: String,
    pub count: usize,
    pub state: Option<TiState>,
    pub warning: Option<&'static str>,
}

/// One row per task in `refs`, in the grid's task `order`, then any task the
/// order lacks by name. States come from the run's task instances.
pub fn preview_rows(refs: &[TiRef], order: &[String], run_tis: &[TaskInstance]) -> Vec<PreviewRow> {
    let mut counts: Vec<(String, usize)> = Vec::new();
    for r in refs {
        match counts.iter_mut().find(|(t, _)| *t == r.task_id) {
            Some((_, n)) => *n += 1,
            None => counts.push((r.task_id.clone(), 1)),
        }
    }
    let rank = |task: &str| order.iter().position(|t| t == task).unwrap_or(usize::MAX);
    counts.sort_by(|(a, _), (b, _)| rank(a).cmp(&rank(b)).then_with(|| a.cmp(b)));
    counts
        .into_iter()
        .map(|(task_id, count)| {
            let mut tis: Vec<&TaskInstance> =
                run_tis.iter().filter(|t| t.task_id == task_id).collect();
            if tis.iter().any(|t| t.map_index >= 0) {
                tis.retain(|t| t.map_index >= 0);
            }
            let state = tis
                .first()
                .map(|t| &t.state)
                .filter(|first| tis.iter().all(|t| t.state == **first))
                .cloned();
            let warning = if tis.iter().any(|t| t.state == TiState::Running) {
                Some("will be stopped first")
            } else if state == Some(TiState::Success) {
                Some("already succeeded")
            } else {
                None
            };
            PreviewRow {
                task_id,
                count,
                state,
                warning,
            }
        })
        .collect()
}

pub fn nothing_text(choice: ClearChoice) -> &'static str {
    match choice {
        ClearChoice::FailedInRun => "No task in this run failed. Nothing to clear.",
        _ => "Nothing to clear.",
    }
}

/// Why the dry run gave no list, for the dialog.
pub fn preview_error(error: &ClientError) -> String {
    match error {
        ClientError::Forbidden => ROLE.to_string(),
        ClientError::NotFound => "Airflow no longer has that DAG or run.".to_string(),
        e => format!(
            "Couldn't get the tasks to clear from Airflow: {}.",
            short_phrase(e)
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::airflow::client::{Clear, ClientError};
    use crate::airflow::types::{TaskInstance, TiRef, TiState};

    fn tiref(task: &str) -> TiRef {
        TiRef {
            dag_id: "d".into(),
            dag_run_id: "r".into(),
            task_id: task.into(),
            execution_date: None,
        }
    }

    fn ti(task_id: &str, map_index: i64, state: &str) -> TaskInstance {
        serde_json::from_value(serde_json::json!({
            "dag_id": "d", "dag_run_id": "r", "task_id": task_id, "map_index": map_index,
            "state": state, "try_number": 1,
        }))
        .unwrap()
    }

    fn order() -> Vec<String> {
        ["extract", "load", "fanout", "publish"]
            .map(String::from)
            .to_vec()
    }

    #[test]
    fn the_four_choices_build_the_four_bodies() {
        let clear = |task: Option<&str>, downstream, only_failed| Clear {
            run_id: "r".into(),
            task_id: task.map(Into::into),
            downstream,
            only_failed,
        };
        assert_eq!(
            clear_for("r", Some("load"), ClearChoice::Task),
            clear(Some("load"), false, false)
        );
        assert_eq!(
            clear_for("r", Some("load"), ClearChoice::TaskDownstream),
            clear(Some("load"), true, false)
        );
        assert_eq!(
            clear_for("r", None, ClearChoice::FailedInRun),
            clear(None, false, true)
        );
        assert_eq!(
            clear_for("r", None, ClearChoice::EveryTask),
            clear(None, false, false)
        );
        assert_eq!(
            choices(true),
            [ClearChoice::Task, ClearChoice::TaskDownstream]
        );
        assert_eq!(
            choices(false),
            [ClearChoice::FailedInRun, ClearChoice::EveryTask]
        );
        assert_eq!(default_choice(true), 1);
        assert_eq!(default_choice(false), 0);
        assert_eq!(ClearChoice::Task.label(), "this task");
        assert_eq!(
            ClearChoice::TaskDownstream.label(),
            "this task + downstream"
        );
        assert_eq!(ClearChoice::FailedInRun.label(), "only the failed tasks");
        assert_eq!(ClearChoice::EveryTask.label(), "every task in the run");
    }

    #[test]
    fn rows_follow_the_task_order_and_count_mapped_instances() {
        let refs = [
            tiref("publish"),
            tiref("load"),
            tiref("fanout"),
            tiref("fanout"),
            tiref("fanout"),
            tiref("zz_unknown"),
            tiref("aa_unknown"),
        ];
        let rows = preview_rows(&refs, &order(), &[]);
        let names: Vec<(&str, usize)> =
            rows.iter().map(|r| (r.task_id.as_str(), r.count)).collect();
        assert_eq!(
            names,
            [
                ("load", 1),
                ("fanout", 3),
                ("publish", 1),
                ("aa_unknown", 1),
                ("zz_unknown", 1)
            ]
        );
    }

    #[test]
    fn a_row_takes_the_state_all_its_instances_share() {
        let row = |tis: &[TaskInstance]| preview_rows(&[tiref("fanout")], &order(), tis).remove(0);
        let shared = row(&[
            ti("fanout", -1, "success"),
            ti("fanout", 0, "success"),
            ti("fanout", 1, "success"),
        ]);
        assert_eq!(shared.state, Some(TiState::Success));
        assert_eq!(shared.warning, Some("already succeeded"));
        let mixed = row(&[ti("fanout", 0, "success"), ti("fanout", 1, "running")]);
        assert_eq!(mixed.state, None);
        assert_eq!(mixed.warning, Some("will be stopped first"));
        let failed = row(&[ti("fanout", -1, "failed")]);
        assert_eq!(failed.state, Some(TiState::Failed));
        assert_eq!(failed.warning, None);
        let others = preview_rows(&[tiref("load")], &order(), &[ti("fanout", -1, "running")]);
        assert_eq!((others[0].state.clone(), others[0].warning), (None, None));
    }

    #[test]
    fn a_task_with_no_known_instance_has_no_state() {
        let rows = preview_rows(&[tiref("load")], &order(), &[]);
        assert_eq!(rows[0].state, None);
        assert_eq!(rows[0].warning, None);
    }

    #[test]
    fn nothing_to_clear_says_why() {
        assert_eq!(
            nothing_text(ClearChoice::FailedInRun),
            "No task in this run failed. Nothing to clear."
        );
        for choice in [
            ClearChoice::Task,
            ClearChoice::TaskDownstream,
            ClearChoice::EveryTask,
        ] {
            assert_eq!(nothing_text(choice), "Nothing to clear.");
        }
    }

    #[test]
    fn a_failed_preview_says_why() {
        assert_eq!(
            preview_error(&ClientError::Forbidden),
            "Airflow says your role can't do this. Pause, clear, trigger and mark need the User role or higher, with access to this DAG."
        );
        assert_eq!(
            preview_error(&ClientError::NotFound),
            "Airflow no longer has that DAG or run."
        );
        assert_eq!(
            preview_error(&ClientError::Timeout),
            "Couldn't get the tasks to clear from Airflow: timed out after 30 s."
        );
    }
}
