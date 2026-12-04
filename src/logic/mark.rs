//! What a mark changes: the default choice, the tasks that run again, and the
//! rows and notes the dialog shows, built from Airflow's dry run and the grid.

use chrono_tz::Tz;

use crate::airflow::client::MarkState;
use crate::airflow::types::{RunState, TaskInstance, TiRef, TiState};
use crate::logic::clear::{PreviewRow, preview_rows};

pub const LINK_TASK: &str = "This task links to another DAG. airbud can't show what marking it changes. Press W to use the web UI.";

/// The operator of a task that links to another DAG.
pub const MARKER_OPERATOR: &str = "ExternalTaskMarker";

/// The dialog's `choice` index maps through this.
pub const CHOICES: [MarkState; 2] = [MarkState::Success, MarkState::Failed];

pub fn default_task_choice(current: Option<&TiState>) -> usize {
    usize::from(current == Some(&TiState::Success))
}

pub fn default_run_choice(run: &RunState) -> usize {
    usize::from(matches!(
        run,
        RunState::Running | RunState::Queued | RunState::Success
    ))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OtherDagRow {
    pub dag_id: String,
    pub task_id: String,
    pub run_label: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reruns {
    pub here: Vec<PreviewRow>,
    pub other_dags: Vec<OtherDagRow>,
}

/// Splits Airflow's dry-run list into this DAG's tasks (without the marked
/// one) and one row per distinct failed task in another DAG's run.
pub fn reruns(
    refs: &[TiRef],
    dag_id: &str,
    marked: &str,
    order: &[String],
    run_tis: &[TaskInstance],
    tz: Tz,
) -> Reruns {
    let (mine, others): (Vec<&TiRef>, Vec<&TiRef>) = refs.iter().partition(|r| r.dag_id == dag_id);
    let mine: Vec<TiRef> = mine
        .into_iter()
        .filter(|r| r.task_id != marked)
        .cloned()
        .collect();
    let mut other_dags: Vec<OtherDagRow> = others
        .into_iter()
        .map(|r| OtherDagRow {
            dag_id: r.dag_id.clone(),
            task_id: r.task_id.clone(),
            run_label: match r.execution_date {
                Some(d) => d.with_timezone(&tz).format("%m-%d %H:%M").to_string(),
                None => r.dag_run_id.clone(),
            },
        })
        .collect();
    other_dags.sort_by(|a, b| {
        (&a.dag_id, &a.task_id, &a.run_label).cmp(&(&b.dag_id, &b.task_id, &b.run_label))
    });
    other_dags.dedup();
    Reruns {
        here: preview_rows(&mine, order, run_tis),
        other_dags,
    }
}

fn finished(run: &RunState) -> bool {
    matches!(run, RunState::Success | RunState::Failed)
}

fn already(state: &str) -> String {
    format!("Already {state}. Nothing to change.")
}

/// The notes under a task mark, and whether `y` is blocked.
pub fn task_notes(
    state: Option<&TiState>,
    choice: MarkState,
    run: &RunState,
    reruns: &Reruns,
) -> (Vec<String>, bool) {
    let same = matches!(
        (state, choice),
        (Some(TiState::Success), MarkState::Success) | (Some(TiState::Failed), MarkState::Failed)
    );
    if same {
        return (vec![already(choice.as_str())], true);
    }
    let mut notes = Vec::new();
    if matches!(
        state,
        Some(TiState::Running | TiState::Deferred | TiState::UpForReschedule)
    ) {
        notes.push("Airflow stops it first.".to_string());
    }
    let none_here = reruns.here.is_empty();
    let none_other = reruns.other_dags.is_empty();
    if none_here && none_other {
        notes.push("Nothing else runs again.".to_string());
    }
    if finished(run) {
        if !none_other {
            notes.push("Finished runs among these go back to queued.".to_string());
        } else if !none_here {
            notes.push("The run goes back to queued.".to_string());
        } else {
            notes.push(format!("The run stays {}.", run.as_str()));
        }
    }
    (notes, false)
}

/// One task a run mark changes. `from` is the one state the changed
/// instances share, or counts like "6 success, 1 running".
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunRow {
    pub task_id: String,
    pub count: usize,
    pub from: String,
    pub to: TiState,
    pub stopped: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunChange {
    pub rows: Vec<RunRow>,
    pub no_state: Vec<String>,
}

fn state_name(s: &TiState) -> &str {
    s.as_str().unwrap_or("no state")
}

fn from_text(changed: &[&TaskInstance]) -> String {
    let mut counts: Vec<(&str, usize)> = Vec::new();
    for t in changed {
        let name = state_name(&t.state);
        match counts.iter_mut().find(|(n, _)| *n == name) {
            Some((_, c)) => *c += 1,
            None => counts.push((name, 1)),
        }
    }
    counts.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
    if let [(name, _)] = counts.as_slice() {
        return (*name).to_string();
    }
    counts
        .iter()
        .map(|(n, c)| format!("{c} {n}"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// What marking the run `choice` does to each task, in the grid's `order`.
/// A mapped task's `-1` placeholder is ignored when it has real instances.
pub fn run_change(choice: MarkState, order: &[String], run_tis: &[TaskInstance]) -> RunChange {
    let mut tasks: Vec<&str> = Vec::new();
    for t in run_tis {
        if !tasks.contains(&t.task_id.as_str()) {
            tasks.push(&t.task_id);
        }
    }
    let rank = |task: &str| order.iter().position(|t| t == task).unwrap_or(usize::MAX);
    tasks.sort_by(|a, b| rank(a).cmp(&rank(b)).then_with(|| a.cmp(b)));

    let mut change = RunChange {
        rows: Vec::new(),
        no_state: Vec::new(),
    };
    for task in tasks {
        let mut tis: Vec<&TaskInstance> = run_tis.iter().filter(|t| t.task_id == task).collect();
        if tis.iter().any(|t| t.map_index >= 0) {
            tis.retain(|t| t.map_index >= 0);
        }
        let pick = |keep: &dyn Fn(&TiState) -> bool| -> Vec<&TaskInstance> {
            tis.iter().copied().filter(|t| keep(&t.state)).collect()
        };
        let (changed, to, stopped) = match choice {
            MarkState::Success => (pick(&|s| *s != TiState::Success), TiState::Success, false),
            MarkState::Failed => {
                let active = tis.iter().any(|t| {
                    matches!(
                        t.state,
                        TiState::Running | TiState::Deferred | TiState::UpForReschedule
                    )
                });
                if active {
                    (pick(&|s| *s != TiState::Failed), TiState::Failed, true)
                } else {
                    if tis.iter().any(|t| t.state == TiState::NoStatus) {
                        change.no_state.push(task.to_string());
                    }
                    (
                        pick(&|s| {
                            matches!(
                                s,
                                TiState::Queued
                                    | TiState::Scheduled
                                    | TiState::UpForRetry
                                    | TiState::Restarting
                            )
                        }),
                        TiState::Skipped,
                        false,
                    )
                }
            }
        };
        if changed.is_empty() {
            continue;
        }
        change.rows.push(RunRow {
            task_id: task.to_string(),
            count: changed.len(),
            from: from_text(&changed),
            to,
            stopped,
        });
    }
    change
}

fn no_state_line(tasks: &[String]) -> String {
    match tasks {
        [one] => format!("{one} has no state and never runs."),
        [init @ .., last] => format!(
            "{} and {last} have no state and never run.",
            init.join(", ")
        ),
        [] => String::new(),
    }
}

/// The notes under a run mark, and whether `y` is blocked.
pub fn run_notes(run: &RunState, choice: MarkState, change: &RunChange) -> (Vec<String>, bool) {
    let mut notes = Vec::new();
    let mut blocked = false;
    if change.rows.is_empty() {
        if run.as_str() == choice.as_str() {
            notes.push(already(choice.as_str()));
            blocked = true;
        } else {
            notes.push("Only the run's state changes.".to_string());
        }
    } else {
        notes.push(format!(
            "The run becomes {}. These tasks change:",
            choice.as_str()
        ));
    }
    if !change.no_state.is_empty() {
        notes.push(no_state_line(&change.no_state));
    }
    (notes, blocked)
}

/// `what` is "<task>", "<task> [<i>]" or "run <label>".
pub fn marked_text(dag_id: &str, what: &str, state: MarkState) -> String {
    format!("Marked {what} {} in {dag_id}.", state.as_str())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn ti(task_id: &str, map_index: i64, state: &str) -> TaskInstance {
        let state = if state == "none" {
            serde_json::Value::Null
        } else {
            state.into()
        };
        serde_json::from_value(serde_json::json!({
            "dag_id": "d", "dag_run_id": "r", "task_id": task_id, "map_index": map_index,
            "state": state, "try_number": 1,
        }))
        .unwrap()
    }

    fn tiref(dag: &str, task: &str) -> TiRef {
        TiRef {
            dag_id: dag.into(),
            dag_run_id: "r".into(),
            task_id: task.into(),
            execution_date: Some(chrono::Utc.with_ymd_and_hms(2026, 12, 1, 6, 0, 0).unwrap()),
        }
    }

    fn order() -> Vec<String> {
        ["load", "publish", "notify"].map(String::from).to_vec()
    }

    fn row(task: &str, count: usize, from: &str, to: TiState, stopped: bool) -> RunRow {
        RunRow {
            task_id: task.into(),
            count,
            from: from.into(),
            to,
            stopped,
        }
    }

    fn some_here() -> Reruns {
        Reruns {
            here: vec![PreviewRow {
                task_id: "publish".into(),
                count: 1,
                state: None,
                warning: None,
            }],
            other_dags: vec![],
        }
    }

    fn some_other() -> Reruns {
        Reruns {
            here: vec![],
            other_dags: vec![OtherDagRow {
                dag_id: "o".into(),
                task_id: "w".into(),
                run_label: "12-01 06:00".into(),
            }],
        }
    }

    fn none() -> Reruns {
        Reruns {
            here: vec![],
            other_dags: vec![],
        }
    }

    #[test]
    fn default_choices_follow_the_current_state() {
        assert_eq!(
            CHOICES[default_task_choice(Some(&TiState::Success))],
            MarkState::Failed
        );
        assert_eq!(
            CHOICES[default_task_choice(Some(&TiState::Failed))],
            MarkState::Success
        );
        assert_eq!(default_task_choice(None), 0);
        assert_eq!(default_run_choice(&RunState::Running), 1);
        assert_eq!(default_run_choice(&RunState::Queued), 1);
        assert_eq!(default_run_choice(&RunState::Success), 1);
        assert_eq!(default_run_choice(&RunState::Failed), 0);
        assert_eq!(default_run_choice(&RunState::none()), 0);
    }

    #[test]
    fn reruns_split_this_dag_from_other_dags_and_drop_the_marked_task() {
        let refs = [
            tiref("d", "load"),
            tiref("d", "publish"),
            tiref("d", "notify"),
            tiref("other", "wait"),
            tiref("other", "wait"),
        ];
        let tis = [ti("publish", 0, "success")];
        let r = reruns(&refs, "d", "load", &order(), &tis, Tz::UTC);
        let tasks: Vec<&str> = r.here.iter().map(|p| p.task_id.as_str()).collect();
        assert_eq!(tasks, ["publish", "notify"]);
        assert_eq!(
            r.other_dags,
            [OtherDagRow {
                dag_id: "other".into(),
                task_id: "wait".into(),
                run_label: "12-01 06:00".into()
            }]
        );
        let mut no_date = tiref("other", "a");
        no_date.execution_date = None;
        let r = reruns(&[no_date], "d", "load", &order(), &[], Tz::UTC);
        assert_eq!(r.other_dags[0].run_label, "r");
    }

    #[test]
    fn interleaved_runs_of_one_other_dag_task_show_once_each() {
        let at = |hour: u32| {
            let mut r = tiref("other", "wait");
            r.execution_date = Some(
                chrono::Utc
                    .with_ymd_and_hms(2026, 12, 1, hour, 0, 0)
                    .unwrap(),
            );
            r
        };
        let refs = [at(6), at(7), at(6)];
        let r = reruns(&refs, "d", "load", &order(), &[], Tz::UTC);
        let labels: Vec<&str> = r.other_dags.iter().map(|o| o.run_label.as_str()).collect();
        assert_eq!(labels, ["12-01 06:00", "12-01 07:00"]);
    }

    #[test]
    fn task_notes_cover_each_case() {
        let (n, blocked) = task_notes(
            Some(&TiState::Failed),
            MarkState::Failed,
            &RunState::Failed,
            &some_here(),
        );
        assert_eq!(n, ["Already failed. Nothing to change."]);
        assert!(blocked);

        let (n, blocked) = task_notes(
            Some(&TiState::Running),
            MarkState::Failed,
            &RunState::Running,
            &some_here(),
        );
        assert_eq!(n, ["Airflow stops it first."]);
        assert!(!blocked);
        for st in [TiState::Deferred, TiState::UpForReschedule] {
            let (n, _) = task_notes(
                Some(&st),
                MarkState::Success,
                &RunState::Running,
                &some_here(),
            );
            assert_eq!(n, ["Airflow stops it first."]);
        }

        let (n, _) = task_notes(None, MarkState::Failed, &RunState::Running, &none());
        assert_eq!(n, ["Nothing else runs again."]);
        let (n, _) = task_notes(None, MarkState::Failed, &RunState::Success, &none());
        assert_eq!(n, ["Nothing else runs again.", "The run stays success."]);
        let (n, _) = task_notes(None, MarkState::Failed, &RunState::Success, &some_other());
        assert_eq!(n, ["Finished runs among these go back to queued."]);
        let (n, _) = task_notes(None, MarkState::Failed, &RunState::Failed, &some_here());
        assert_eq!(n, ["The run goes back to queued."]);
        let (n, _) = task_notes(None, MarkState::Failed, &RunState::Running, &some_here());
        assert!(n.is_empty());
    }

    #[test]
    fn run_change_on_success_includes_no_state() {
        let tis = [
            ti("load", -1, "success"),
            ti("publish", -1, "none"),
            ti("notify", -1, "failed"),
        ];
        let c = run_change(MarkState::Success, &order(), &tis);
        assert_eq!(
            c.rows,
            [
                row("publish", 1, "no state", TiState::Success, false),
                row("notify", 1, "failed", TiState::Success, false),
            ]
        );
        assert!(c.no_state.is_empty());
    }

    #[test]
    fn run_change_on_failed_stops_running_and_skips_queued() {
        let tis = [
            ti("load", -1, "running"),
            ti("publish", -1, "queued"),
            ti("notify", -1, "none"),
        ];
        let c = run_change(MarkState::Failed, &order(), &tis);
        assert_eq!(
            c.rows,
            [
                row("load", 1, "running", TiState::Failed, true),
                row("publish", 1, "queued", TiState::Skipped, false),
            ]
        );
        assert_eq!(c.no_state, ["notify"]);
    }

    #[test]
    fn a_mapped_task_with_one_running_instance_fails_every_instance() {
        let mut tis: Vec<TaskInstance> = (0..6).map(|i| ti("load", i, "success")).collect();
        tis.push(ti("load", 6, "running"));
        tis.push(ti("load", -1, "none"));
        let c = run_change(MarkState::Failed, &order(), &tis);
        assert_eq!(
            c.rows,
            [row(
                "load",
                7,
                "6 success, 1 running",
                TiState::Failed,
                true
            )]
        );
        assert!(c.no_state.is_empty());
    }

    #[test]
    fn run_notes_say_only_the_run_changes_or_nothing_changes() {
        let empty = RunChange {
            rows: vec![],
            no_state: vec![],
        };
        let (n, b) = run_notes(&RunState::Running, MarkState::Failed, &empty);
        assert_eq!(n, ["Only the run's state changes."]);
        assert!(!b);
        let (n, b) = run_notes(&RunState::Failed, MarkState::Failed, &empty);
        assert_eq!(n, ["Already failed. Nothing to change."]);
        assert!(b);
        let some = RunChange {
            rows: vec![row("load", 1, "queued", TiState::Skipped, false)],
            no_state: vec![],
        };
        let (n, b) = run_notes(&RunState::Failed, MarkState::Failed, &some);
        assert_eq!(n, ["The run becomes failed. These tasks change:"]);
        assert!(!b);
    }

    #[test]
    fn the_no_state_line_names_one_or_many() {
        let line = |names: &[&str]| {
            let c = RunChange {
                rows: vec![],
                no_state: names.iter().map(|s| s.to_string()).collect(),
            };
            run_notes(&RunState::Running, MarkState::Failed, &c).0[1].clone()
        };
        assert_eq!(line(&["a"]), "a has no state and never runs.");
        assert_eq!(line(&["a", "b"]), "a and b have no state and never run.");
        assert_eq!(
            line(&["a", "b", "c"]),
            "a, b and c have no state and never run."
        );
    }

    #[test]
    fn marked_text_names_task_instance_and_run() {
        assert_eq!(
            marked_text("d", "load", MarkState::Success),
            "Marked load success in d."
        );
        assert_eq!(
            marked_text("d", "load [2]", MarkState::Failed),
            "Marked load [2] failed in d."
        );
        assert_eq!(
            marked_text("d", "run 12-01 06:00", MarkState::Failed),
            "Marked run 12-01 06:00 failed in d."
        );
    }
}
