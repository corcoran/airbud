//! What a mark changes: the default choice, the tasks that run again, and the
//! rows and notes the dialog shows, built from Airflow's dry run and the grid.

use chrono_tz::Tz;

use crate::airflow::client::{ClientError, MarkState};
use crate::airflow::types::{RunState, TaskInstance, TiRef, TiState};
use crate::logic::actions::ROLE;
use crate::logic::banner::short_phrase;
use crate::logic::clear::{PreviewRow, preview_rows};

pub const LINK_TASK: &str = "This task links to another DAG. airbud can't show what marking it changes. Press W to use the web UI.";

pub const SUBDAG_RUN: &str = "This DAG runs other DAGs inside it. airbud can't show what marking the run changes. Press W to use the web UI.";

pub const SUBDAG_TASK: &str = "This task runs another DAG inside it. airbud can't show what marking it changes. Press W to use the web UI.";

/// The operator of a task that links to another DAG.
pub const MARKER_OPERATOR: &str = "ExternalTaskMarker";

/// The operator of a task that runs another DAG inside it.
pub const SUBDAG_OPERATOR: &str = "SubDagOperator";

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
    pub run_differs: bool,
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
    let mut seen: Vec<(&str, &str, &str)> = Vec::new();
    let mut found: Vec<(&TiRef, String)> = Vec::new();
    for r in others {
        let key = (r.dag_id.as_str(), r.dag_run_id.as_str(), r.task_id.as_str());
        if seen.contains(&key) {
            continue;
        }
        seen.push(key);
        let label = match r.execution_date {
            Some(d) => d.with_timezone(&tz).format("%m-%d %H:%M").to_string(),
            None => r.dag_run_id.clone(),
        };
        found.push((r, label));
    }
    found.sort_by(|(a, al), (b, bl)| {
        (&a.dag_id, &a.task_id, al, &a.dag_run_id).cmp(&(&b.dag_id, &b.task_id, bl, &b.dag_run_id))
    });
    let shared = |r: &TiRef, label: &str| {
        found
            .iter()
            .filter(|(o, l)| o.dag_id == r.dag_id && o.task_id == r.task_id && l == label)
            .count()
            > 1
    };
    let other_dags: Vec<OtherDagRow> = found
        .iter()
        .map(|(r, label)| OtherDagRow {
            dag_id: r.dag_id.clone(),
            task_id: r.task_id.clone(),
            run_label: if shared(r, label) {
                r.dag_run_id.clone()
            } else {
                label.clone()
            },
        })
        .collect();
    Reruns {
        here: preview_rows(&mine, order, run_tis),
        other_dags,
        run_differs: run_differs(order, run_tis),
    }
}

/// Whether the run lacks an instance of a DAG task, holds a live instance of
/// a task the DAG no longer has, or holds a removed unmapped one of a task that
/// is back. Airflow fixes all three before it marks. A removed mapped instance
/// stays removed when the expansion shrank, which airbud can't see.
pub fn run_differs(order: &[String], run_tis: &[TaskInstance]) -> bool {
    order
        .iter()
        .any(|task| !run_tis.iter().any(|t| &t.task_id == task))
        || run_tis.iter().any(|t| {
            let known = order.contains(&t.task_id);
            if t.state == TiState::Removed {
                known && t.map_index == -1
            } else {
                !known
            }
        })
}

const RUN_DIFFERS: &str = "The DAG's tasks changed since this run. Airflow also adds or removes task instances in this run to match. Added ones run if the run goes back to queued.";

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
    if reruns.run_differs {
        notes.push(RUN_DIFFERS.to_string());
    }
    if !none_other {
        notes.push("Finished runs among these go back to queued.".to_string());
    } else if finished(run) {
        if none_here {
            notes.push(format!("The run stays {}.", run.as_str()));
        } else {
            notes.push("The run goes back to queued.".to_string());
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
/// Airflow first adds a missing instance for each DAG task, and marks the
/// instance of a task the DAG dropped as removed (on Failed, only when an
/// instance is active).
pub fn run_change(choice: MarkState, order: &[String], run_tis: &[TaskInstance]) -> RunChange {
    let is_active = |s: &TiState| {
        matches!(
            s,
            TiState::Running | TiState::Deferred | TiState::UpForReschedule
        )
    };
    let integrity = choice == MarkState::Success || run_tis.iter().any(|t| is_active(&t.state));
    let mut tasks: Vec<&str> = Vec::new();
    for t in run_tis {
        if !tasks.contains(&t.task_id.as_str()) {
            tasks.push(&t.task_id);
        }
    }
    for t in order {
        if !tasks.contains(&t.as_str()) {
            tasks.push(t);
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
        if rank(task) == usize::MAX {
            let dropped: Vec<&TaskInstance> = tis
                .iter()
                .copied()
                .filter(|t| t.state != TiState::Removed)
                .collect();
            if integrity && !dropped.is_empty() {
                change.rows.push(RunRow {
                    task_id: task.to_string(),
                    count: dropped.len(),
                    from: from_text(&dropped),
                    to: TiState::Removed,
                    stopped: false,
                });
            }
            continue;
        }
        if tis.is_empty() {
            match choice {
                MarkState::Success => change.rows.push(RunRow {
                    task_id: task.to_string(),
                    count: 1,
                    from: state_name(&TiState::NoStatus).to_string(),
                    to: TiState::Success,
                    stopped: false,
                }),
                MarkState::Failed => change.no_state.push(task.to_string()),
            }
            continue;
        }
        let pick = |keep: &dyn Fn(&TiState) -> bool| -> Vec<&TaskInstance> {
            tis.iter().copied().filter(|t| keep(&t.state)).collect()
        };
        let (changed, to) = match choice {
            MarkState::Success => (pick(&|s| *s != TiState::Success), TiState::Success),
            MarkState::Failed => {
                let active = tis.iter().any(|t| is_active(&t.state));
                if active {
                    (pick(&|s| *s != TiState::Failed), TiState::Failed)
                } else {
                    let restored = integrity
                        && tis
                            .iter()
                            .any(|t| t.state == TiState::Removed && t.map_index == -1);
                    if restored || tis.iter().any(|t| t.state == TiState::NoStatus) {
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
                    )
                }
            }
        };
        if changed.is_empty() {
            continue;
        }
        let stopped = changed.iter().any(|t| is_active(&t.state));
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

/// Why the dry run gave no list, for the dialog.
pub fn preview_error(error: &ClientError) -> String {
    match error {
        ClientError::Forbidden => ROLE.to_string(),
        ClientError::NotFound => "Airflow no longer has that DAG or run.".to_string(),
        e => format!(
            "Couldn't ask Airflow which tasks run again: {}.",
            short_phrase(e)
        ),
    }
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
            run_differs: false,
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
            run_differs: false,
        }
    }

    fn none() -> Reruns {
        Reruns {
            here: vec![],
            other_dags: vec![],
            run_differs: false,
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
            r.dag_run_id = format!("run_{hour}");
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
    fn two_runs_of_one_task_in_the_same_minute_are_two_rows_named_by_run_id() {
        let at = |run: &str, sec: u32| {
            let mut r = tiref("other", "wait");
            r.dag_run_id = run.into();
            r.execution_date = Some(
                chrono::Utc
                    .with_ymd_and_hms(2026, 12, 1, 4, 0, sec)
                    .unwrap(),
            );
            r
        };
        let refs = [at("manual__b", 30), at("manual__a", 1), at("manual__a", 1)];
        let r = reruns(&refs, "d", "load", &order(), &[], Tz::UTC);
        let labels: Vec<&str> = r.other_dags.iter().map(|o| o.run_label.as_str()).collect();
        assert_eq!(labels, ["manual__a", "manual__b"]);
        let mut other_task = at("manual__c", 5);
        other_task.task_id = "z".into();
        let r = reruns(&[other_task], "d", "load", &order(), &[], Tz::UTC);
        assert_eq!(r.other_dags[0].run_label, "12-01 04:00");
    }

    #[test]
    fn run_change_adds_a_task_the_run_lacks_and_removes_one_the_dag_dropped() {
        let tis = [
            ti("load", -1, "success"),
            ti("publish", -1, "success"),
            ti("old", -1, "failed"),
            ti("older", 0, "success"),
            ti("older", 1, "success"),
            ti("gone", -1, "removed"),
        ];
        let c = run_change(MarkState::Success, &order(), &tis);
        assert_eq!(
            c.rows,
            [
                row("notify", 1, "no state", TiState::Success, false),
                row("old", 1, "failed", TiState::Removed, false),
                row("older", 2, "success", TiState::Removed, false),
            ]
        );
        assert!(c.no_state.is_empty());
    }

    #[test]
    fn run_change_on_failed_removes_dropped_tasks_only_when_something_is_active() {
        let quiet = [
            ti("load", -1, "success"),
            ti("publish", -1, "success"),
            ti("old", -1, "success"),
        ];
        let c = run_change(MarkState::Failed, &order(), &quiet);
        assert!(c.rows.is_empty());
        assert_eq!(c.no_state, ["notify"]);

        let active = [
            ti("load", -1, "running"),
            ti("publish", -1, "success"),
            ti("old", -1, "success"),
        ];
        let c = run_change(MarkState::Failed, &order(), &active);
        assert_eq!(
            c.rows,
            [
                row("load", 1, "running", TiState::Failed, true),
                row("old", 1, "success", TiState::Removed, false),
            ]
        );
        assert_eq!(c.no_state, ["notify"]);
    }

    #[test]
    fn the_task_note_says_when_the_run_does_not_match_the_dag() {
        assert!(!run_differs(&order(), &all_present()));
        let mut missing = all_present();
        missing.pop();
        assert!(run_differs(&order(), &missing));
        let mut extra = all_present();
        extra.push(ti("old", -1, "success"));
        assert!(run_differs(&order(), &extra));
        let mut removed = all_present();
        removed.push(ti("old", -1, "removed"));
        assert!(!run_differs(&order(), &removed));

        const NOTE: &str = "The DAG's tasks changed since this run. Airflow also adds or removes task instances in this run to match. Added ones run if the run goes back to queued.";
        let mut r = some_here();
        r.run_differs = true;
        let (n, _) = task_notes(None, MarkState::Failed, &RunState::Failed, &r);
        assert_eq!(n, [NOTE, "The run goes back to queued."]);
        let (n, _) = task_notes(None, MarkState::Failed, &RunState::Running, &r);
        assert_eq!(n, [NOTE]);
        let r = reruns(&[], "d", "load", &order(), &missing, Tz::UTC);
        assert!(r.run_differs);
    }

    #[test]
    fn a_removed_instance_of_a_task_that_is_back_is_restored_to_no_state() {
        let mut restored = all_present();
        restored[1] = ti("publish", -1, "removed");
        assert!(run_differs(&order(), &restored));

        let c = run_change(MarkState::Success, &order(), &restored);
        assert_eq!(
            c.rows,
            [row("publish", 1, "removed", TiState::Success, false)]
        );

        let quiet = run_change(MarkState::Failed, &order(), &restored);
        assert!(quiet.rows.is_empty());
        assert!(quiet.no_state.is_empty(), "nothing active, no check");

        restored[0] = ti("load", -1, "running");
        let c = run_change(MarkState::Failed, &order(), &restored);
        assert_eq!(c.rows, [row("load", 1, "running", TiState::Failed, true)]);
        assert_eq!(c.no_state, ["publish"]);
    }

    #[test]
    fn marking_failed_fails_every_instance_of_an_active_task_removed_ones_too() {
        let tis = [
            ti("load", 0, "success"),
            ti("load", 1, "running"),
            ti("load", 2, "removed"),
            ti("publish", -1, "success"),
            ti("notify", -1, "success"),
        ];
        let c = run_change(MarkState::Failed, &order(), &tis);
        assert_eq!(
            c.rows,
            [row(
                "load",
                3,
                "1 removed, 1 running, 1 success",
                TiState::Failed,
                true
            )]
        );
        assert!(c.no_state.is_empty());
    }

    #[test]
    fn only_a_removed_unmapped_instance_counts_as_restored() {
        let mapped = [
            ti("load", 0, "success"),
            ti("load", 1, "removed"),
            ti("publish", -1, "success"),
            ti("notify", -1, "success"),
        ];
        assert!(!run_differs(&order(), &mapped));
        let c = run_change(MarkState::Failed, &order(), &mapped);
        assert!(c.rows.is_empty() && c.no_state.is_empty());

        let mut unmapped = all_present();
        unmapped[1] = ti("publish", -1, "removed");
        unmapped.push(ti("extra", 0, "removed"));
        assert!(run_differs(&order(), &unmapped));
        unmapped[0] = ti("load", -1, "running");
        let c = run_change(MarkState::Failed, &order(), &unmapped);
        assert_eq!(c.no_state, ["publish"]);
    }

    fn all_present() -> Vec<TaskInstance> {
        vec![
            ti("load", -1, "success"),
            ti("publish", -1, "success"),
            ti("notify", -1, "success"),
        ]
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
        let (n, _) = task_notes(None, MarkState::Failed, &RunState::Running, &some_other());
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
    fn marking_a_run_success_stops_a_running_task() {
        let tis = [
            ti("load", -1, "running"),
            ti("publish", -1, "failed"),
            ti("notify", -1, "deferred"),
        ];
        let c = run_change(MarkState::Success, &order(), &tis);
        assert_eq!(
            c.rows,
            [
                row("load", 1, "running", TiState::Success, true),
                row("publish", 1, "failed", TiState::Success, false),
                row("notify", 1, "deferred", TiState::Success, true),
            ]
        );
    }

    #[test]
    fn preview_error_names_the_mark_dry_run() {
        assert_eq!(
            preview_error(&ClientError::Forbidden),
            crate::logic::actions::ROLE
        );
        assert_eq!(
            preview_error(&ClientError::NotFound),
            "Airflow no longer has that DAG or run."
        );
        let text = preview_error(&ClientError::Timeout);
        assert!(
            text.starts_with("Couldn't ask Airflow which tasks run again: "),
            "{text}"
        );
        assert!(!text.contains("clear"));
    }

    #[test]
    fn a_mapped_task_with_one_running_instance_fails_every_instance() {
        let mut tis: Vec<TaskInstance> = (0..6).map(|i| ti("load", i, "success")).collect();
        tis.push(ti("load", 6, "running"));
        tis.push(ti("load", -1, "none"));
        let c = run_change(MarkState::Failed, &["load".to_string()], &tis);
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
