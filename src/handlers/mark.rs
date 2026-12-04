//! Marking a task, a mapped instance or a run with `m` on the DAG view: the
//! choice dialog, Airflow's dry run as the preview of what runs again, and
//! what the real mark's answer does.

use crossterm::event::{KeyCode, KeyEvent};

use crate::airflow::client::{ClientError, MarkState, MarkTask};
use crate::airflow::types::{DagRun, TaskInstance, TiRef, TiState};
use crate::handlers::actions::{
    close_dialog, confirms, note_wrong_key, placed, refresh, write_target,
};
use crate::handlers::details::PICK_FIRST;
use crate::handlers::errors::record_write_failure;
use crate::logic::actions::PRODUCTION_CANCELLED;
use crate::logic::mark::{
    CHOICES, LINK_TASK, MARKER_OPERATOR, SUBDAG_OPERATOR, SUBDAG_RUN, SUBDAG_TASK,
    default_run_choice, default_task_choice, marked_text, preview_error, reruns, run_change,
    run_notes, task_notes,
};
use crate::logic::runs::run_time;
use crate::model::nav::GridCursor;
use crate::model::ui::{MarkDialog, MarkRows, MarkTarget};
use crate::model::{DetailsState, Dialog, Model, Screen, Toast};
use crate::services::instance::{Request, RequestKey};

const NOT_LOADED: &str = "This run's tasks haven't loaded yet. Try again in a moment.";
const PICK_RUN_OR_TASK: &str = "Pick a run or a task first.";

/// The run's logical date as `MM-DD HH:MM` in the display zone, or its id.
fn label_of(run: &DagRun, tz: chrono_tz::Tz) -> String {
    run_time(run).map_or_else(
        || run.dag_run_id.clone(),
        |at| at.with_timezone(&tz).format("%m-%d %H:%M").to_string(),
    )
}

/// The state of one instance of a task in the grid. An unmapped task is the
/// instance with map index -1, or the only one. `None` when the run's task
/// instances aren't loaded or hold no such instance.
fn state_in_grid(
    state: &DetailsState,
    run_id: &str,
    task_id: &str,
    map_index: Option<i64>,
) -> Option<TiState> {
    let all = state.task_tis(run_id, task_id);
    let found = match map_index {
        Some(i) => all.iter().find(|t| t.map_index == i),
        None => all
            .iter()
            .find(|t| t.map_index == -1)
            .or_else(|| (all.len() == 1).then(|| &all[0])),
    };
    found.map(|t| t.state.clone())
}

fn refuse(model: &mut Model, text: &str) {
    model.ui.toasts.push(Toast::info(text));
}

/// `m` on the DAG view. Opens the dialog for the run, task or mapped
/// instance under the cursor, and asks for the preview of a task. A run's
/// preview comes from the grid, so nothing is sent for it. Says in a toast
/// why it can't.
pub fn open_mark(model: &mut Model) {
    let Some((index, dag_id)) = write_target(model) else {
        return;
    };
    let Screen::DagDetails { cursor, .. } = model.nav.base().clone() else {
        return;
    };
    let tz = model.tz;
    let list_cursor = model.ui.instance_list.filter(|_| model.list_focused());
    let list_pick = list_cursor.and_then(|at| {
        let refs = model.mapped_refs();
        refs.get(at.min(refs.len().saturating_sub(1)))
            .map(|t| t.map_index)
    });
    let selected = model.selected_ti();
    let Some(state) = model.details(&dag_id) else {
        refuse(model, PICK_RUN_OR_TASK);
        return;
    };
    let Some(run) = cursor.run().and_then(|r| state.runs.get(r)) else {
        refuse(model, PICK_RUN_OR_TASK);
        return;
    };
    let run_id = run.dag_run_id.clone();
    let run_state = run.state.clone();
    let run_label = label_of(run, tz);

    let (target, rows) = match cursor {
        GridCursor::Run(_) => {
            if state.order.is_empty() || state.tasks.is_empty() {
                refuse(model, NOT_LOADED);
                return;
            }
            if state
                .tasks
                .iter()
                .any(|t| t.operator_name.as_deref() == Some(SUBDAG_OPERATOR))
            {
                refuse(model, SUBDAG_RUN);
                return;
            }
            let Some(run_tis) = state.tis.get(&run_id) else {
                refuse(model, NOT_LOADED);
                return;
            };
            let choice = default_run_choice(&run_state);
            let change = run_change(CHOICES[choice], &state.order, run_tis);
            (MarkTarget::Run, MarkRows::Run(change))
        }
        GridCursor::Cell { task, .. } => {
            let Some(task_id) = state.order.get(task).cloned() else {
                refuse(model, PICK_RUN_OR_TASK);
                return;
            };
            let operator = state
                .tasks
                .iter()
                .find(|t| t.task_id == task_id)
                .and_then(|t| t.operator_name.as_deref());
            if operator == Some(MARKER_OPERATOR) {
                refuse(model, LINK_TASK);
                return;
            }
            if operator == Some(SUBDAG_OPERATOR) {
                refuse(model, SUBDAG_TASK);
                return;
            }
            if !state.tis.contains_key(&run_id) {
                refuse(model, NOT_LOADED);
                return;
            }
            let map_index = if list_cursor.is_some() {
                let Some(pick) = list_pick else {
                    refuse(model, PICK_FIRST);
                    return;
                };
                Some(pick)
            } else {
                match &selected {
                    Some(sel) if sel.mapped_summary => {
                        refuse(model, PICK_FIRST);
                        return;
                    }
                    Some(sel) => sel.key.map_index,
                    None => None,
                }
            };
            let current = state_in_grid(state, &run_id, &task_id, map_index);
            (
                MarkTarget::Task {
                    task_id,
                    map_index,
                    state: current,
                },
                MarkRows::Asking,
            )
        }
        GridCursor::None => {
            refuse(model, PICK_RUN_OR_TASK);
            return;
        }
    };
    let choice = match &target {
        MarkTarget::Task { state, .. } => default_task_choice(state.as_ref()),
        MarkTarget::Run => default_run_choice(&run_state),
    };
    let instance = &model.instances[index];
    let dialog = MarkDialog {
        instance: index,
        instance_name: instance.name.clone(),
        production: instance.production,
        dag_id: dag_id.clone(),
        run_id: run_id.clone(),
        run_label,
        run_state,
        choice,
        scroll: 0,
        sending: false,
        rows,
        target,
    };
    if let MarkTarget::Task { task_id, .. } = &dialog.target {
        model.instances[index].preview_in_flight = true;
        model.send_to(
            index,
            Request::MarkPreview {
                dag_id,
                run_id,
                task_id: task_id.clone(),
            },
        );
    }
    model.ui.dialog = Some(Dialog::Mark(dialog));
}

/// Whether `y` may send: the preview is on screen and its notes don't block.
fn ready(d: &MarkDialog) -> bool {
    let choice = CHOICES[d.choice];
    match (&d.target, &d.rows) {
        (MarkTarget::Task { state, .. }, MarkRows::Task(reruns)) => {
            !task_notes(state.as_ref(), choice, &d.run_state, reruns).1
        }
        (MarkTarget::Run, MarkRows::Run(change)) => !run_notes(&d.run_state, choice, change).1,
        _ => false,
    }
}

/// The request the dialog's choice on screen sends.
fn request_for(d: &MarkDialog) -> Request {
    let state = CHOICES[d.choice];
    match &d.target {
        MarkTarget::Task {
            task_id, map_index, ..
        } => Request::MarkTask {
            dag_id: d.dag_id.clone(),
            mark: MarkTask {
                run_id: d.run_id.clone(),
                task_id: task_id.clone(),
                map_index: *map_index,
                state,
            },
        },
        MarkTarget::Run => Request::MarkRun {
            dag_id: d.dag_id.clone(),
            run_id: d.run_id.clone(),
            state,
        },
    }
}

/// A key while the mark dialog is open. While sending only Esc works. `1`
/// and `2` choose, the arrows scroll the list. Only a key with no modifier
/// confirms, and only once the preview is on screen and doesn't block: on
/// production that is `y`, and any other key cancels; elsewhere `y` or ⏎, Esc
/// cancels and other keys do nothing.
pub fn mark_key(model: &mut Model, key: KeyEvent) {
    let Some(Dialog::Mark(mut dialog)) = model.ui.dialog.take() else {
        return;
    };
    if dialog.sending {
        if key.code != KeyCode::Esc {
            model.ui.dialog = Some(Dialog::Mark(dialog));
        }
        return;
    }
    let plain = key.modifiers.is_empty();
    let own = plain
        && match key.code {
            KeyCode::Char(c @ ('1' | '2')) => {
                let choice = usize::from(c == '2');
                if choice != dialog.choice {
                    dialog.choice = choice;
                    dialog.scroll = 0;
                    if dialog.target == MarkTarget::Run {
                        let change = model
                            .instances
                            .get(dialog.instance)
                            .and_then(|i| i.details.get(&dialog.dag_id))
                            .map(|state| {
                                let run_tis =
                                    state.tis.get(&dialog.run_id).map_or(&[][..], Vec::as_slice);
                                run_change(CHOICES[choice], &state.order, run_tis)
                            });
                        if let Some(change) = change {
                            dialog.rows = MarkRows::Run(change);
                        }
                    }
                }
                true
            }
            KeyCode::Down => {
                dialog.scroll += 1;
                true
            }
            KeyCode::PageDown => {
                dialog.scroll += 10;
                true
            }
            KeyCode::Up => {
                dialog.scroll = dialog.scroll.saturating_sub(1);
                true
            }
            KeyCode::PageUp => {
                dialog.scroll = dialog.scroll.saturating_sub(10);
                true
            }
            _ => false,
        };
    let confirms = confirms(key, dialog.production);
    if !own && !confirms {
        let production = dialog.production;
        if !production && key.code != KeyCode::Esc {
            model.ui.dialog = Some(Dialog::Mark(dialog));
        }
        note_wrong_key(model, production, key, PRODUCTION_CANCELLED);
        return;
    }
    if confirms && ready(&dialog) {
        dialog.sending = true;
        if let Some(state) = model.instances.get_mut(dialog.instance) {
            state.write_in_flight = true;
        }
        model.send_to(dialog.instance, request_for(&dialog));
    }
    model.ui.dialog = Some(Dialog::Mark(dialog));
}

/// The open mark dialog for this preview, if it still waits for it.
fn waiting_for<'a>(
    model: &'a mut Model,
    instance: usize,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
) -> Option<&'a mut MarkDialog> {
    match &mut model.ui.dialog {
        Some(Dialog::Mark(d))
            if d.instance == instance
                && d.dag_id == dag_id
                && d.run_id == run_id
                && !d.sending
                && matches!(&d.target, MarkTarget::Task { task_id: t, .. } if t == task_id) =>
        {
            Some(d)
        }
        _ => None,
    }
}

/// Airflow's dry run answered. A dialog still waiting for it shows what runs again.
pub fn preview_arrived(
    model: &mut Model,
    instance: usize,
    dag_id: &str,
    run_id: &str,
    task_id: &str,
    tis: &[TiRef],
) {
    if let Some(state) = model.instances.get_mut(instance) {
        state.preview_in_flight = false;
    }
    let tz = model.tz;
    let details = model
        .instances
        .get(instance)
        .and_then(|i| i.details.get(dag_id));
    let order: &[String] = details.map_or(&[], |d| d.order.as_slice());
    let run_tis: &[TaskInstance] = details
        .and_then(|d| d.tis.get(run_id))
        .map_or(&[], Vec::as_slice);
    let rows = reruns(tis, dag_id, task_id, order, run_tis, tz);
    if let Some(dialog) = waiting_for(model, instance, dag_id, run_id, task_id) {
        dialog.rows = MarkRows::Task(rows);
        dialog.scroll = 0;
    }
}

/// Airflow's dry run failed. It goes on the errors page with no toast, and
/// the dialog says why.
pub fn preview_failed(
    model: &mut Model,
    instance: usize,
    request: &RequestKey,
    error: &ClientError,
) {
    if let Some(state) = model.instances.get_mut(instance) {
        state.preview_in_flight = false;
    }
    record_write_failure(model, instance, request, error);
    let RequestKey::MarkPreview {
        dag_id,
        run_id,
        task_id,
    } = request
    else {
        return;
    };
    if let Some(dialog) = waiting_for(model, instance, dag_id, run_id, task_id) {
        dialog.rows = MarkRows::Failed(preview_error(error));
    }
}

/// The write is done: free the instance, close the dialog, say so and reload.
fn finished(model: &mut Model, instance: usize, dag_id: &str, what: &str, state: MarkState) {
    if let Some(i) = model.instances.get_mut(instance) {
        i.write_in_flight = false;
    }
    close_dialog(model, instance, dag_id);
    let text = placed(model, instance, marked_text(dag_id, what, state));
    model.ui.toasts.push(Toast::info(text));
    refresh(model, instance, dag_id);
}

/// Airflow set the task instance's state.
pub fn marked_task(model: &mut Model, instance: usize, dag_id: &str, mark: &MarkTask) {
    let what = match mark.map_index {
        Some(i) => format!("{} [{i}]", mark.task_id),
        None => mark.task_id.clone(),
    };
    finished(model, instance, dag_id, &what, mark.state);
}

/// Airflow set the run's state.
pub fn marked_run(
    model: &mut Model,
    instance: usize,
    dag_id: &str,
    run_id: &str,
    state: MarkState,
) {
    let label = model
        .instances
        .get(instance)
        .and_then(|i| i.details.get(dag_id))
        .and_then(|d| d.runs.iter().find(|r| r.dag_run_id == run_id))
        .map_or_else(|| run_id.to_string(), |r| label_of(r, model.tz));
    finished(model, instance, dag_id, &format!("run {label}"), state);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::airflow::client::{ClientError, MarkState, MarkTask};
    use crate::airflow::types::{DagRun, Task, TaskInstance, TiRef};
    use crate::handlers::actions::tests::{details, feed, info, model_with, refreshes, toasts};
    use crate::handlers::keyboard::handle_key;
    use crate::model::nav::GridCursor;
    use crate::model::{Model, Screen, ToastKind, WorkerCommand};
    use crate::services::instance::{Request, RequestKey, ResponseBody};
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

    const ROLE: &str = "Airflow says your role can't do this. Pause, clear, trigger and mark need the User role or higher, with access to this DAG.";

    fn task(id: &str, downstream: &[&str], operator: Option<&str>) -> Task {
        serde_json::from_value(serde_json::json!({
            "task_id": id, "downstream_task_ids": downstream, "operator_name": operator,
        }))
        .unwrap()
    }

    fn ti(task_id: &str, map_index: i64, state: &str) -> TaskInstance {
        serde_json::from_value(serde_json::json!({
            "dag_id": "a", "dag_run_id": "r1", "task_id": task_id, "map_index": map_index,
            "state": state, "try_number": 1,
        }))
        .unwrap()
    }

    fn tiref(task: &str) -> TiRef {
        TiRef {
            dag_id: "a".into(),
            dag_run_id: "r1".into(),
            task_id: task.into(),
            execution_date: None,
        }
    }

    fn standard_tis() -> Vec<TaskInstance> {
        vec![
            ti("extract", -1, "success"),
            ti("load", -1, "failed"),
            ti("publish", -1, "upstream_failed"),
        ]
    }

    /// DAG `a` of `demo` open on its view, with `extract → load → publish`,
    /// run `r1` (failed), the grid's states, and the cursor at `cursor`. The
    /// outbox and toasts are empty.
    fn ready_with(
        production: bool,
        read_only: bool,
        cursor: GridCursor,
        tis: Option<Vec<TaskInstance>>,
        load_operator: Option<&str>,
    ) -> Model {
        let mut m = model_with(production, read_only);
        m.ui.width = 120;
        m.open_details("a".into());
        feed(
            &mut m,
            0,
            ResponseBody::DagDetails {
                details: Box::new(details("a", false, Some(false))),
                tasks: vec![
                    task("extract", &["load"], None),
                    task("load", &["publish"], load_operator),
                    task("publish", &[], None),
                ],
            },
        );
        let run: DagRun = serde_json::from_value(serde_json::json!({
            "dag_id": "a", "dag_run_id": "r1", "run_type": "manual", "state": "failed",
            "logical_date": "2026-12-01T06:00:00Z",
        }))
        .unwrap();
        feed(
            &mut m,
            0,
            ResponseBody::Runs {
                dag_id: "a".into(),
                runs: vec![run],
                made_last: Vec::new(),
            },
        );
        if let Some(tis) = tis {
            feed(
                &mut m,
                0,
                ResponseBody::GridTis {
                    dag_id: "a".into(),
                    tis,
                },
            );
        }
        if let Screen::DagDetails { cursor: c, .. } = m.nav.base_mut() {
            *c = cursor;
        }
        m.outbox.clear();
        m.ui.toasts.clear();
        m
    }

    fn ready(production: bool, cursor: GridCursor) -> Model {
        ready_with(production, false, cursor, Some(standard_tis()), None)
    }

    const LOAD: GridCursor = GridCursor::Cell { task: 1, run: 0 };
    const RUN: GridCursor = GridCursor::Run(0);

    fn press(m: &mut Model, code: KeyCode) {
        mark_key(m, KeyEvent::new(code, KeyModifiers::NONE));
    }

    fn dialog(m: &Model) -> &MarkDialog {
        match &m.ui.dialog {
            Some(Dialog::Mark(d)) => d,
            other => panic!("no mark dialog: {other:?}"),
        }
    }

    fn previews(m: &Model) -> Vec<(String, String)> {
        m.outbox
            .iter()
            .filter_map(|c| match c {
                WorkerCommand::Send {
                    instance: 0,
                    request:
                        Request::MarkPreview {
                            run_id, task_id, ..
                        },
                } => Some((run_id.clone(), task_id.clone())),
                _ => None,
            })
            .collect()
    }

    fn marks(m: &Model) -> Vec<MarkTask> {
        m.outbox
            .iter()
            .filter_map(|c| match c {
                WorkerCommand::Send {
                    instance: 0,
                    request: Request::MarkTask { mark, .. },
                } => Some(mark.clone()),
                _ => None,
            })
            .collect()
    }

    fn run_marks(m: &Model) -> Vec<MarkState> {
        m.outbox
            .iter()
            .filter_map(|c| match c {
                WorkerCommand::Send {
                    instance: 0,
                    request: Request::MarkRun { state, .. },
                } => Some(*state),
                _ => None,
            })
            .collect()
    }

    fn answer(m: &mut Model, task: &str, tasks: &[&str]) {
        feed(
            m,
            0,
            ResponseBody::MarkPreview {
                dag_id: "a".into(),
                run_id: "r1".into(),
                task_id: task.into(),
                tis: tasks.iter().map(|t| tiref(t)).collect(),
            },
        );
    }

    /// Opens on `load` (failed) and answers its preview with `load, publish`.
    fn previewed(production: bool) -> Model {
        let mut m = ready(production, LOAD);
        open_mark(&mut m);
        answer(&mut m, "load", &["load", "publish"]);
        m.outbox.clear();
        m
    }

    fn mapped_tis() -> Vec<TaskInstance> {
        let mut tis = vec![ti("extract", -1, "success"), ti("publish", -1, "success")];
        tis.extend((0..8).map(|i| ti("load", i, "failed")));
        tis
    }

    #[test]
    fn m_with_no_cursor_asks_for_a_run_or_task() {
        let mut m = ready(false, GridCursor::None);
        open_mark(&mut m);
        assert_eq!(m.ui.dialog, None);
        assert_eq!(toasts(&m), info("Pick a run or a task first."));
        assert!(m.outbox.is_empty());
    }

    #[test]
    fn m_on_a_read_only_instance_says_so() {
        let mut m = ready_with(false, true, RUN, Some(standard_tis()), None);
        open_mark(&mut m);
        assert_eq!(m.ui.dialog, None);
        assert_eq!(toasts(&m), info("This instance is read-only."));
        assert!(m.outbox.is_empty());
    }

    #[test]
    fn m_on_a_task_cell_asks_for_the_preview() {
        let mut m = ready(false, LOAD);
        open_mark(&mut m);
        let d = dialog(&m);
        assert_eq!(d.rows, MarkRows::Asking);
        assert_eq!(d.run_label, "12-01 06:00");
        assert_eq!(
            d.target,
            MarkTarget::Task {
                task_id: "load".into(),
                map_index: None,
                state: Some(TiState::Failed)
            }
        );
        assert_eq!(d.choice, 0, "a failed task defaults to success");
        assert_eq!(previews(&m), [("r1".to_string(), "load".to_string())]);
        assert_eq!(m.outbox.len(), 1);
        assert!(m.instances[0].preview_in_flight);
        assert!(!m.instances[0].write_in_flight);
    }

    #[test]
    fn m_on_a_task_before_the_runs_instances_load_says_so() {
        let mut m = ready_with(false, false, LOAD, None, None);
        open_mark(&mut m);
        assert_eq!(m.ui.dialog, None);
        assert_eq!(
            toasts(&m),
            info("This run's tasks haven't loaded yet. Try again in a moment.")
        );
        assert!(m.outbox.is_empty());
        assert!(!m.instances[0].preview_in_flight);
    }

    #[test]
    fn m_on_the_link_task_opens_nothing() {
        let mut m = ready_with(
            false,
            false,
            LOAD,
            Some(standard_tis()),
            Some("ExternalTaskMarker"),
        );
        open_mark(&mut m);
        assert_eq!(m.ui.dialog, None);
        assert_eq!(toasts(&m), info(LINK_TASK));
        assert!(m.outbox.is_empty());
        assert!(!m.instances[0].preview_in_flight);
    }

    #[test]
    fn m_on_a_task_that_runs_another_dag_opens_nothing() {
        let mut m = ready_with(
            false,
            false,
            LOAD,
            Some(standard_tis()),
            Some("SubDagOperator"),
        );
        open_mark(&mut m);
        assert_eq!(m.ui.dialog, None);
        assert_eq!(toasts(&m), info(SUBDAG_TASK));
        assert!(m.outbox.is_empty());
        assert!(!m.instances[0].preview_in_flight);
    }

    #[test]
    fn m_on_a_run_of_a_dag_that_runs_another_dag_opens_nothing() {
        let mut m = ready_with(
            false,
            false,
            RUN,
            Some(standard_tis()),
            Some("SubDagOperator"),
        );
        open_mark(&mut m);
        assert_eq!(m.ui.dialog, None);
        assert_eq!(toasts(&m), info(SUBDAG_RUN));
        assert!(m.outbox.is_empty());
        let mut m = ready_with(false, false, RUN, Some(standard_tis()), None);
        open_mark(&mut m);
        assert!(matches!(dialog(&m).target, MarkTarget::Run));
    }

    #[test]
    fn m_on_a_run_before_the_dags_tasks_load_says_so() {
        let mut m = ready(false, RUN);
        let state = m.instances[0].details.get_mut("a").unwrap();
        state.order.clear();
        state.tasks.clear();
        open_mark(&mut m);
        assert_eq!(m.ui.dialog, None);
        assert_eq!(
            toasts(&m),
            info("This run's tasks haven't loaded yet. Try again in a moment.")
        );
        assert!(m.outbox.is_empty());
    }

    #[test]
    fn m_on_a_mapped_summary_asks_to_pick_first() {
        let mut m = ready_with(false, false, LOAD, Some(mapped_tis()), None);
        open_mark(&mut m);
        assert_eq!(m.ui.dialog, None);
        assert_eq!(toasts(&m), info(PICK_FIRST));
        assert!(m.outbox.is_empty());
    }

    #[test]
    fn m_on_a_picked_instance_marks_that_instance() {
        let mut m = ready_with(false, false, LOAD, Some(mapped_tis()), None);
        m.ui.mapped_pick = Some(3);
        open_mark(&mut m);
        assert!(matches!(
            dialog(&m).target,
            MarkTarget::Task {
                map_index: Some(3),
                state: Some(TiState::Failed),
                ..
            }
        ));
    }

    #[test]
    fn m_in_the_instance_list_marks_the_instance_under_its_cursor() {
        let m_key = KeyEvent::new(KeyCode::Char('m'), KeyModifiers::NONE);
        let mut m = ready_with(false, false, LOAD, Some(mapped_tis()), None);
        m.ui.mapped_pick = Some(2);
        m.ui.instance_list = Some(5);
        m.ui.focus = crate::model::ui::BoxFocus::Details;
        handle_key(&mut m, m_key);
        assert!(matches!(
            dialog(&m).target,
            MarkTarget::Task {
                map_index: Some(5),
                ..
            }
        ));
        assert_eq!(previews(&m), [("r1".to_string(), "load".to_string())]);

        let mut m = ready_with(false, false, LOAD, Some(mapped_tis()), None);
        m.ui.instance_list = Some(4);
        m.ui.focus = crate::model::ui::BoxFocus::Details;
        handle_key(&mut m, m_key);
        assert!(matches!(
            dialog(&m).target,
            MarkTarget::Task {
                map_index: Some(4),
                ..
            }
        ));
    }

    #[test]
    fn m_in_the_error_box_acts_on_the_grid_selection() {
        let m_key = KeyEvent::new(KeyCode::Char('m'), KeyModifiers::NONE);
        let mut m = ready_with(false, false, LOAD, Some(mapped_tis()), None);
        m.ui.instance_list = Some(5);
        m.ui.focus = crate::model::ui::BoxFocus::Error;
        handle_key(&mut m, m_key);
        // The grid is on the mapped summary, so m asks for a pick as it does from the grid
        assert_eq!(m.ui.dialog, None);
        assert_eq!(toasts(&m), info(PICK_FIRST));
    }

    #[test]
    fn m_on_the_run_row_builds_the_preview_from_the_grid() {
        let mut m = ready(false, RUN);
        open_mark(&mut m);
        let d = dialog(&m);
        assert_eq!(d.target, MarkTarget::Run);
        assert_eq!(d.choice, 0, "a failed run defaults to success");
        let MarkRows::Run(change) = &d.rows else {
            panic!("{:?}", d.rows)
        };
        assert!(!change.rows.is_empty());
        assert!(m.outbox.is_empty(), "nothing is sent for a run");
        assert!(!m.instances[0].preview_in_flight);

        let mut m = ready_with(false, false, RUN, None, None);
        open_mark(&mut m);
        assert_eq!(m.ui.dialog, None);
        assert_eq!(
            toasts(&m),
            info("This run's tasks haven't loaded yet. Try again in a moment.")
        );
    }

    #[test]
    fn choosing_on_a_run_rebuilds_its_rows_and_sends_nothing() {
        let mut m = ready(false, RUN);
        open_mark(&mut m);
        let before = dialog(&m).rows.clone();
        press(&mut m, KeyCode::Char('2'));
        assert_eq!(dialog(&m).choice, 1);
        assert_ne!(dialog(&m).rows, before);
        assert!(m.outbox.is_empty());
    }

    #[test]
    fn y_waits_for_the_preview_and_refuses_the_same_state() {
        let mut m = ready(false, LOAD);
        open_mark(&mut m);
        m.outbox.clear();
        press(&mut m, KeyCode::Char('y'));
        press(&mut m, KeyCode::Enter);
        assert!(marks(&m).is_empty());
        assert!(!dialog(&m).sending);

        answer(&mut m, "load", &["load", "publish"]);
        press(&mut m, KeyCode::Char('2'));
        assert_eq!(dialog(&m).choice, 1);
        press(&mut m, KeyCode::Char('y'));
        assert!(marks(&m).is_empty(), "load is already failed");
        assert!(!dialog(&m).sending);
        assert!(m.outbox.is_empty(), "choosing a task state sends nothing");
        press(&mut m, KeyCode::Char('1'));
        press(&mut m, KeyCode::Char('y'));
        assert_eq!(marks(&m).len(), 1);

        let mut m = ready(false, RUN);
        open_mark(&mut m);
        press(&mut m, KeyCode::Char('2'));
        m.outbox.clear();
        press(&mut m, KeyCode::Char('y'));
        assert!(run_marks(&m).is_empty(), "the run is already failed");
    }

    #[test]
    fn y_on_a_task_sends_the_mark() {
        let mut m = previewed(false);
        press(&mut m, KeyCode::Char('y'));
        assert_eq!(
            marks(&m),
            [MarkTask {
                run_id: "r1".into(),
                task_id: "load".into(),
                map_index: None,
                state: MarkState::Success,
            }]
        );
        assert!(dialog(&m).sending);
        assert!(m.instances[0].write_in_flight);

        let mut m = ready_with(false, false, LOAD, Some(mapped_tis()), None);
        m.ui.mapped_pick = Some(6);
        open_mark(&mut m);
        answer(&mut m, "load", &["load"]);
        m.outbox.clear();
        press(&mut m, KeyCode::Char('2'));
        press(&mut m, KeyCode::Char('1'));
        press(&mut m, KeyCode::Enter);
        assert_eq!(marks(&m)[0].map_index, Some(6));
    }

    #[test]
    fn y_on_a_run_sends_the_run_mark() {
        let mut m = ready(false, RUN);
        open_mark(&mut m);
        press(&mut m, KeyCode::Char('y'));
        assert_eq!(run_marks(&m), [MarkState::Success]);
        assert!(dialog(&m).sending);
        assert!(m.instances[0].write_in_flight);
    }

    #[test]
    fn a_wrong_key_on_production_says_only_y_confirms() {
        use crate::handlers::actions::tests::says;
        use crate::logic::actions::PRODUCTION_CANCELLED;
        let mut m = previewed(true);
        press(&mut m, KeyCode::Enter);
        assert_eq!(m.ui.dialog, None);
        assert!(says(&m, PRODUCTION_CANCELLED));
        let mut m = previewed(true);
        press(&mut m, KeyCode::Char('2'));
        assert!(
            !says(&m, PRODUCTION_CANCELLED),
            "a choice key is the dialog's own"
        );
        let mut m = previewed(true);
        press(&mut m, KeyCode::Esc);
        assert!(!says(&m, PRODUCTION_CANCELLED), "Esc is a plain cancel");
    }

    #[test]
    fn production_takes_only_a_plain_y() {
        let mut m = previewed(true);
        press(&mut m, KeyCode::Enter);
        assert_eq!(m.ui.dialog, None, "Enter cancels on production");
        let mut m = previewed(true);
        mark_key(&mut m, KeyEvent::new(KeyCode::Char('y'), KeyModifiers::ALT));
        assert_eq!(m.ui.dialog, None, "Alt-y cancels");
        let mut m = previewed(true);
        press(&mut m, KeyCode::Char('2'));
        assert!(m.ui.dialog.is_some(), "a choice key is the dialog's own");
        let mut m = previewed(true);
        press(&mut m, KeyCode::Char('y'));
        assert_eq!(marks(&m).len(), 1);
        assert!(m.instances[0].write_in_flight);

        let mut m = previewed(false);
        press(&mut m, KeyCode::Char('q'));
        assert!(m.ui.dialog.is_some(), "other keys do nothing elsewhere");
        assert!(marks(&m).is_empty());
        press(&mut m, KeyCode::Enter);
        assert_eq!(marks(&m).len(), 1);
    }

    #[test]
    fn while_sending_only_esc_works() {
        let mut m = previewed(false);
        press(&mut m, KeyCode::Char('y'));
        m.outbox.clear();
        press(&mut m, KeyCode::Char('y'));
        press(&mut m, KeyCode::Char('2'));
        assert!(m.outbox.is_empty());
        assert!(dialog(&m).sending);
        press(&mut m, KeyCode::Esc);
        assert_eq!(m.ui.dialog, None);
        assert!(m.instances[0].write_in_flight, "the mark still finishes");
    }

    #[test]
    fn a_second_m_while_the_preview_is_in_flight_waits() {
        let mut m = ready(false, LOAD);
        open_mark(&mut m);
        press(&mut m, KeyCode::Esc);
        assert_eq!(m.ui.dialog, None);
        m.outbox.clear();
        open_mark(&mut m);
        assert_eq!(
            toasts(&m),
            info("Still waiting on the last change to demo.")
        );
        assert_eq!(m.ui.dialog, None);
        assert!(m.outbox.is_empty());
        answer(&mut m, "load", &["load"]);
        assert!(!m.instances[0].preview_in_flight);
        assert_eq!(m.ui.dialog, None, "a late answer opens nothing");
    }

    #[test]
    fn a_late_preview_fills_nothing_for_another_dialog() {
        let mut m = ready(false, LOAD);
        open_mark(&mut m);
        answer(&mut m, "publish", &["publish"]);
        assert_eq!(dialog(&m).rows, MarkRows::Asking);
        feed(
            &mut m,
            0,
            ResponseBody::MarkPreview {
                dag_id: "a".into(),
                run_id: "other".into(),
                task_id: "load".into(),
                tis: vec![],
            },
        );
        assert_eq!(dialog(&m).rows, MarkRows::Asking);
    }

    #[test]
    fn the_preview_splits_this_dag_from_others() {
        let mut m = ready(false, LOAD);
        open_mark(&mut m);
        feed(
            &mut m,
            0,
            ResponseBody::MarkPreview {
                dag_id: "a".into(),
                run_id: "r1".into(),
                task_id: "load".into(),
                tis: vec![
                    tiref("load"),
                    tiref("publish"),
                    TiRef {
                        dag_id: "z".into(),
                        dag_run_id: "zr".into(),
                        task_id: "t".into(),
                        execution_date: None,
                    },
                ],
            },
        );
        let MarkRows::Task(r) = &dialog(&m).rows else {
            panic!("{:?}", dialog(&m).rows)
        };
        let here: Vec<&str> = r.here.iter().map(|x| x.task_id.as_str()).collect();
        assert_eq!(here, ["publish"]);
        assert_eq!(r.other_dags.len(), 1);
        assert_eq!(r.other_dags[0].dag_id, "z");
    }

    #[test]
    fn a_failed_preview_shows_in_the_dialog_and_on_the_errors_page_only() {
        let mut m = ready(false, LOAD);
        open_mark(&mut m);
        feed(
            &mut m,
            0,
            ResponseBody::Error {
                request: RequestKey::MarkPreview {
                    dag_id: "a".into(),
                    run_id: "r1".into(),
                    task_id: "load".into(),
                },
                error: ClientError::Timeout,
            },
        );
        assert_eq!(
            dialog(&m).rows,
            MarkRows::Failed(preview_error(&ClientError::Timeout))
        );
        assert!(toasts(&m).is_empty());
        assert_eq!(m.errors.entries().len(), 1);
        assert!(!m.instances[0].preview_in_flight);
        m.outbox.clear();
        press(&mut m, KeyCode::Char('y'));
        assert!(marks(&m).is_empty());
    }

    #[test]
    fn marked_toasts_and_refreshes() {
        let mut m = previewed(false);
        press(&mut m, KeyCode::Char('y'));
        m.outbox.clear();
        feed(
            &mut m,
            0,
            ResponseBody::MarkedTask {
                dag_id: "a".into(),
                mark: MarkTask {
                    run_id: "r1".into(),
                    task_id: "load".into(),
                    map_index: None,
                    state: MarkState::Success,
                },
            },
        );
        assert_eq!(m.ui.dialog, None);
        assert!(!m.instances[0].write_in_flight);
        assert_eq!(toasts(&m), info("Marked load success in a."));
        assert_eq!(refreshes(&m), [0]);
        assert!(
            m.outbox.iter().any(|c| matches!(
                c,
                WorkerCommand::SendFresh {
                    request: Request::LoadRuns { .. },
                    ..
                }
            )),
            "the open view reloads its runs: {:?}",
            m.outbox
        );

        let mut m = ready(false, RUN);
        open_mark(&mut m);
        press(&mut m, KeyCode::Char('2'));
        press(&mut m, KeyCode::Char('1'));
        press(&mut m, KeyCode::Char('2'));
        m.ui.dialog = Some(Dialog::Mark(MarkDialog {
            sending: true,
            ..dialog(&m).clone()
        }));
        m.instances[0].write_in_flight = true;
        m.outbox.clear();
        let run: DagRun = serde_json::from_value(serde_json::json!({
            "dag_id": "a", "dag_run_id": "r1", "run_type": "manual", "state": "failed",
        }))
        .unwrap();
        feed(
            &mut m,
            0,
            ResponseBody::MarkedRun {
                dag_id: "a".into(),
                run: Box::new(run),
                state: MarkState::Failed,
            },
        );
        assert_eq!(m.ui.dialog, None);
        assert!(!m.instances[0].write_in_flight);
        assert_eq!(toasts(&m), info("Marked run 12-01 06:00 failed in a."));
        assert_eq!(refreshes(&m), [0]);

        let mut m = ready_with(false, false, LOAD, Some(mapped_tis()), None);
        feed(
            &mut m,
            0,
            ResponseBody::MarkedTask {
                dag_id: "a".into(),
                mark: MarkTask {
                    run_id: "r1".into(),
                    task_id: "load".into(),
                    map_index: Some(1),
                    state: MarkState::Failed,
                },
            },
        );
        assert_eq!(toasts(&m), info("Marked load [1] failed in a."));
    }

    #[test]
    fn a_failed_mark_closes_the_dialog_and_toasts() {
        let failed = |error: ClientError| {
            let mut m = previewed(false);
            press(&mut m, KeyCode::Char('y'));
            m.outbox.clear();
            feed(
                &mut m,
                0,
                ResponseBody::Error {
                    request: RequestKey::MarkTask {
                        dag_id: "a".into(),
                        mark: MarkTask {
                            run_id: "r1".into(),
                            task_id: "load".into(),
                            map_index: None,
                            state: MarkState::Success,
                        },
                    },
                    error,
                },
            );
            assert_eq!(m.ui.dialog, None);
            assert!(!m.instances[0].write_in_flight);
            m
        };
        let m = failed(ClientError::Timeout);
        assert_eq!(
            toasts(&m),
            [(
                "Airflow did not answer. The mark may or may not have happened. airbud will refresh to check.".to_string(),
                ToastKind::Error
            )]
        );
        assert_eq!(refreshes(&m), [0]);
        let m = failed(ClientError::Forbidden);
        assert_eq!(toasts(&m), [(ROLE.to_string(), ToastKind::Error)]);
        assert!(refreshes(&m).is_empty());
    }
}
