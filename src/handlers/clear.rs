//! Clearing a task or a run with `x` on the DAG view: the choice dialog,
//! Airflow's dry run as its preview, and what the real clear's answer does.

use crossterm::event::{KeyCode, KeyEvent};

use crate::airflow::client::{Clear, ClientError};
use crate::airflow::types::TiRef;
use crate::handlers::actions::{
    close_dialog, confirms, note_wrong_key, placed, refresh, write_target,
};
use crate::handlers::errors::record_write_failure;
use crate::logic::actions::{PRODUCTION_CANCELLED, cleared_text};
use crate::logic::clear::{choices, clear_for, default_choice, preview_error, preview_rows};
use crate::logic::runs::run_time;
use crate::model::nav::GridCursor;
use crate::model::ui::{ClearDialog, Preview};
use crate::model::{Dialog, Model, Screen, Toast};
use crate::services::instance::{Request, RequestKey};

/// The clear the dialog's choice on screen sends.
fn current(d: &ClearDialog) -> Clear {
    let choice = choices(d.task_id.is_some())[d.choice];
    clear_for(&d.run_id, d.task_id.as_deref(), choice)
}

/// `x` on the DAG view. Opens the dialog for the run or task under the
/// cursor and asks for its preview, or says in a toast why it can't.
pub fn open_clear(model: &mut Model) {
    let Some((index, dag_id)) = write_target(model) else {
        return;
    };
    let Screen::DagDetails { cursor, .. } = model.nav.base().clone() else {
        return;
    };
    let tz = model.tz;
    let target = model.details(&dag_id).and_then(|state| {
        let run = state.runs.get(cursor.run()?)?;
        let task_id = match cursor {
            GridCursor::Cell { task, .. } => Some(state.order.get(task)?.clone()),
            _ => None,
        };
        let mapped = task_id
            .as_deref()
            .is_some_and(|t| state.cell_is_mapped(&run.dag_run_id, t));
        let run_label = run_time(run).map_or_else(
            || run.dag_run_id.clone(),
            |at| at.with_timezone(&tz).format("%m-%d %H:%M").to_string(),
        );
        Some((run.dag_run_id.clone(), task_id, mapped, run_label))
    });
    let Some((run_id, task_id, mapped, run_label)) = target else {
        model
            .ui
            .toasts
            .push(Toast::info("Pick a run or a task first."));
        return;
    };
    let instance = &model.instances[index];
    let mut dialog = ClearDialog {
        instance: index,
        instance_name: instance.name.clone(),
        production: instance.production,
        dag_id,
        run_id,
        run_label,
        choice: default_choice(task_id.is_some()),
        task_id,
        mapped,
        asked: None,
        preview: Preview::Asking,
        scroll: 0,
        sending: false,
    };
    ask_preview(model, &mut dialog);
    model.ui.dialog = Some(Dialog::Clear(dialog));
}

/// Sends the dry run for the dialog's choice on screen.
fn ask_preview(model: &mut Model, dialog: &mut ClearDialog) {
    let clear = current(dialog);
    dialog.asked = Some(clear.clone());
    if let Some(state) = model.instances.get_mut(dialog.instance) {
        state.preview_in_flight = true;
    }
    model.send_to(
        dialog.instance,
        Request::Clear {
            dag_id: dialog.dag_id.clone(),
            clear,
            dry_run: true,
        },
    );
}

/// A key while the clear dialog is open. While sending only Esc works. `1`
/// and `2` choose, the arrows scroll the list. Only a key with no modifier
/// confirms, and only on a list for the choice on screen: on production that
/// is `y`, and any other key cancels; elsewhere `y` or ⏎, Esc cancels and
/// other keys do nothing.
pub fn clear_key(model: &mut Model, key: KeyEvent) {
    let Some(Dialog::Clear(mut dialog)) = model.ui.dialog.take() else {
        return;
    };
    if dialog.sending {
        if key.code != KeyCode::Esc {
            model.ui.dialog = Some(Dialog::Clear(dialog));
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
                    dialog.preview = Preview::Asking;
                    if dialog.asked.is_none() {
                        ask_preview(model, &mut dialog);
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
            model.ui.dialog = Some(Dialog::Clear(dialog));
        }
        note_wrong_key(model, production, key, PRODUCTION_CANCELLED);
        return;
    }
    let ready = dialog.asked.is_none()
        && matches!(&dialog.preview, Preview::Rows(rows) if !rows.is_empty());
    if confirms && ready {
        dialog.sending = true;
        if let Some(state) = model.instances.get_mut(dialog.instance) {
            state.write_in_flight = true;
        }
        model.send_to(
            dialog.instance,
            Request::Clear {
                dag_id: dialog.dag_id.clone(),
                clear: current(&dialog),
                dry_run: false,
            },
        );
    }
    model.ui.dialog = Some(Dialog::Clear(dialog));
}

/// Takes the open clear dialog for this instance and DAG out of the model, if
/// it is waiting on a preview. Anything else stays where it was.
fn take_waiting(model: &mut Model, instance: usize, dag_id: &str) -> Option<ClearDialog> {
    match model.ui.dialog.take() {
        Some(Dialog::Clear(d)) if d.instance == instance && d.dag_id == dag_id && !d.sending => {
            Some(d)
        }
        other => {
            model.ui.dialog = other;
            None
        }
    }
}

/// Airflow's dry run answered. The list fills in when it is for the choice on
/// screen; otherwise that choice is asked now.
pub fn preview_arrived(
    model: &mut Model,
    instance: usize,
    dag_id: &str,
    clear: Clear,
    tis: Vec<TiRef>,
) {
    if let Some(state) = model.instances.get_mut(instance) {
        state.preview_in_flight = false;
    }
    let Some(mut dialog) = take_waiting(model, instance, dag_id) else {
        return;
    };
    dialog.asked = None;
    if clear == current(&dialog) {
        let rows = model
            .instances
            .get(instance)
            .and_then(|i| i.details.get(dag_id))
            .map_or_else(
                || preview_rows(&tis, &[], &[]),
                |state| {
                    let run_tis = state.tis.get(&dialog.run_id).map_or(&[][..], Vec::as_slice);
                    preview_rows(&tis, &state.order, run_tis)
                },
            );
        dialog.preview = Preview::Rows(rows);
        dialog.scroll = 0;
    } else {
        ask_preview(model, &mut dialog);
    }
    model.ui.dialog = Some(Dialog::Clear(dialog));
}

/// Airflow's dry run failed. It goes on the errors page with no toast, and the
/// dialog says why when it was for the choice on screen.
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
    let RequestKey::ClearPreview { dag_id, .. } = request else {
        return;
    };
    let Some(mut dialog) = take_waiting(model, instance, dag_id) else {
        return;
    };
    if dialog.asked.take().as_ref() == Some(&current(&dialog)) {
        dialog.preview = Preview::Failed(preview_error(error));
    } else {
        ask_preview(model, &mut dialog);
    }
    model.ui.dialog = Some(Dialog::Clear(dialog));
}

/// Airflow cleared the tasks.
pub fn cleared(model: &mut Model, instance: usize, dag_id: &str, tis: &[TiRef]) {
    if let Some(state) = model.instances.get_mut(instance) {
        state.write_in_flight = false;
    }
    close_dialog(model, instance, dag_id);
    let text = placed(model, instance, cleared_text(dag_id, tis));
    model.ui.toasts.push(Toast::info(text));
    refresh(model, instance, dag_id);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::airflow::client::{Clear, ClientError};
    use crate::airflow::types::{DagRun, Task, TaskInstance, TiRef};
    use crate::handlers::actions::tests::{details, feed, info, model_with, refreshes, toasts};
    use crate::handlers::keyboard::{KeyOutcome, handle_key};
    use crate::model::nav::GridCursor;
    use crate::model::ui::{ClearDialog, Preview};
    use crate::model::{Dialog, Model, Screen, ToastKind, WorkerCommand};
    use crate::services::instance::{Request, RequestKey, ResponseBody};
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

    const ROLE: &str = "Airflow says your role can't do this. Pause, clear, trigger and mark need the User role or higher, with access to this DAG.";

    fn task(id: &str, downstream: &[&str]) -> Task {
        serde_json::from_value(serde_json::json!({
            "task_id": id, "downstream_task_ids": downstream,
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
    /// run `r1`, the grid's states, and the cursor at `cursor`. The outbox and
    /// toasts are empty.
    fn ready_with(
        production: bool,
        read_only: bool,
        cursor: GridCursor,
        tis: Vec<TaskInstance>,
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
                    task("extract", &["load"]),
                    task("load", &["publish"]),
                    task("publish", &[]),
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
        feed(
            &mut m,
            0,
            ResponseBody::GridTis {
                dag_id: "a".into(),
                tis,
            },
        );
        if let Screen::DagDetails { cursor: c, .. } = m.nav.base_mut() {
            *c = cursor;
        }
        m.outbox.clear();
        m.ui.toasts.clear();
        m
    }

    fn ready(production: bool, cursor: GridCursor) -> Model {
        ready_with(production, false, cursor, standard_tis())
    }

    const LOAD: GridCursor = GridCursor::Cell { task: 1, run: 0 };
    const RUN: GridCursor = GridCursor::Run(0);

    fn press(m: &mut Model, code: KeyCode) {
        clear_key(m, KeyEvent::new(code, KeyModifiers::NONE));
    }

    fn dialog(m: &Model) -> &ClearDialog {
        match &m.ui.dialog {
            Some(Dialog::Clear(d)) => d,
            other => panic!("no clear dialog: {other:?}"),
        }
    }

    /// Every `Clear` request in the outbox with this `dry_run`.
    fn clears(m: &Model, dry: bool) -> Vec<Clear> {
        m.outbox
            .iter()
            .filter_map(|c| match c {
                WorkerCommand::Send {
                    instance: 0,
                    request: Request::Clear { dry_run, clear, .. },
                } if *dry_run == dry => Some(clear.clone()),
                _ => None,
            })
            .collect()
    }

    fn the_clear(task: Option<&str>, downstream: bool, only_failed: bool) -> Clear {
        Clear {
            run_id: "r1".into(),
            task_id: task.map(Into::into),
            downstream,
            only_failed,
        }
    }

    fn answer(m: &mut Model, clear: Clear, tasks: &[&str]) {
        feed(
            m,
            0,
            ResponseBody::ClearPreview {
                dag_id: "a".into(),
                clear,
                tis: tasks.iter().map(|t| tiref(t)).collect(),
            },
        );
    }

    /// Opens on the run row and answers its preview with `load, publish`.
    fn previewed(production: bool) -> Model {
        let mut m = ready(production, RUN);
        open_clear(&mut m);
        answer(&mut m, the_clear(None, false, true), &["load", "publish"]);
        m.outbox.clear();
        m
    }

    #[test]
    fn x_with_no_cursor_asks_for_a_run_or_task() {
        let mut m = ready(false, GridCursor::None);
        open_clear(&mut m);
        assert_eq!(m.ui.dialog, None);
        assert_eq!(toasts(&m), info("Pick a run or a task first."));
        assert!(clears(&m, true).is_empty());
    }

    #[test]
    fn x_on_a_read_only_instance_says_so() {
        let mut m = ready_with(false, true, RUN, standard_tis());
        open_clear(&mut m);
        assert_eq!(m.ui.dialog, None);
        assert_eq!(toasts(&m), info("This instance is read-only."));
        assert!(clears(&m, true).is_empty());
    }

    #[test]
    fn x_on_a_task_cell_previews_task_and_downstream() {
        let mut m = ready(false, LOAD);
        open_clear(&mut m);
        let d = dialog(&m);
        assert_eq!(d.task_id.as_deref(), Some("load"));
        assert_eq!(d.choice, 1);
        assert_eq!(d.preview, Preview::Asking);
        assert_eq!(d.run_label, "12-01 06:00");
        assert!(!d.mapped);
        assert_eq!(clears(&m, true), [the_clear(Some("load"), true, false)]);
        assert!(m.instances[0].preview_in_flight);
        assert!(!m.instances[0].write_in_flight);
    }

    #[test]
    fn x_on_the_run_row_previews_only_the_failed() {
        let mut m = ready(false, RUN);
        open_clear(&mut m);
        let d = dialog(&m);
        assert_eq!(d.task_id, None);
        assert_eq!(d.choice, 0);
        assert_eq!(clears(&m, true), [the_clear(None, false, true)]);
    }

    #[test]
    fn x_on_a_mapped_cell_or_its_instance_list_clears_the_whole_task() {
        let mapped = vec![
            ti("extract", -1, "success"),
            ti("load", 0, "failed"),
            ti("load", 1, "success"),
        ];
        let mut m = ready_with(false, false, LOAD, mapped.clone());
        open_clear(&mut m);
        assert!(dialog(&m).mapped);
        assert_eq!(dialog(&m).task_id.as_deref(), Some("load"));

        let mut m = ready_with(false, false, LOAD, mapped);
        m.ui.instance_list = Some(0);
        m.ui.focus = crate::model::ui::BoxFocus::Details;
        handle_key(
            &mut m,
            KeyEvent::new(KeyCode::Char('x'), KeyModifiers::NONE),
        );
        assert!(dialog(&m).mapped);
        assert_eq!(clears(&m, true), [the_clear(Some("load"), true, false)]);
    }

    #[test]
    fn y_does_nothing_until_the_preview_arrives() {
        let mut m = ready(false, RUN);
        open_clear(&mut m);
        m.outbox.clear();
        press(&mut m, KeyCode::Char('y'));
        press(&mut m, KeyCode::Enter);
        assert!(clears(&m, false).is_empty());
        assert!(!dialog(&m).sending);
    }

    #[test]
    fn y_does_nothing_when_nothing_would_be_cleared() {
        let mut m = ready(false, RUN);
        open_clear(&mut m);
        answer(&mut m, the_clear(None, false, true), &[]);
        assert_eq!(dialog(&m).preview, Preview::Rows(vec![]));
        m.outbox.clear();
        press(&mut m, KeyCode::Char('y'));
        assert!(clears(&m, false).is_empty());
        assert!(!m.instances[0].preview_in_flight);
    }

    #[test]
    fn the_preview_matches_states_from_the_grid() {
        let m = previewed(false);
        let Preview::Rows(rows) = &dialog(&m).preview else {
            panic!("no rows")
        };
        let names: Vec<&str> = rows.iter().map(|r| r.task_id.as_str()).collect();
        assert_eq!(names, ["load", "publish"]);
        assert_eq!(rows[0].state, Some(crate::airflow::types::TiState::Failed));
    }

    #[test]
    fn a_preview_for_an_old_choice_asks_again_for_the_new_one() {
        let mut m = ready(false, LOAD);
        open_clear(&mut m);
        m.outbox.clear();
        press(&mut m, KeyCode::Char('1'));
        assert_eq!(dialog(&m).choice, 0);
        assert!(clears(&m, true).is_empty(), "one preview at a time");
        answer(
            &mut m,
            the_clear(Some("load"), true, false),
            &["load", "publish"],
        );
        assert_eq!(dialog(&m).preview, Preview::Asking);
        assert_eq!(clears(&m, true), [the_clear(Some("load"), false, false)]);
        assert!(m.instances[0].preview_in_flight);
        press(&mut m, KeyCode::Char('y'));
        assert!(clears(&m, false).is_empty());
        answer(&mut m, the_clear(Some("load"), false, false), &["load"]);
        assert!(matches!(&dialog(&m).preview, Preview::Rows(r) if r.len() == 1));
        press(&mut m, KeyCode::Char('y'));
        assert_eq!(clears(&m, false), [the_clear(Some("load"), false, false)]);
    }

    #[test]
    fn production_takes_only_a_plain_y() {
        let mut m = previewed(true);
        press(&mut m, KeyCode::Enter);
        assert_eq!(m.ui.dialog, None, "Enter cancels on production");
        let mut m = previewed(true);
        clear_key(&mut m, KeyEvent::new(KeyCode::Char('y'), KeyModifiers::ALT));
        assert_eq!(m.ui.dialog, None, "Alt-y cancels");
        let mut m = previewed(true);
        press(&mut m, KeyCode::Char('2'));
        assert!(m.ui.dialog.is_some(), "a choice key is the dialog's own");
        let mut m = previewed(true);
        press(&mut m, KeyCode::Char('y'));
        assert_eq!(clears(&m, false), [the_clear(None, false, true)]);
        assert!(dialog(&m).sending);
        assert!(m.instances[0].write_in_flight);

        let mut m = previewed(false);
        press(&mut m, KeyCode::Char('q'));
        assert!(m.ui.dialog.is_some(), "other keys do nothing elsewhere");
        assert!(clears(&m, false).is_empty());
        press(&mut m, KeyCode::Enter);
        assert_eq!(clears(&m, false), [the_clear(None, false, true)]);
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
    fn while_sending_only_esc_works() {
        let mut m = previewed(false);
        press(&mut m, KeyCode::Char('y'));
        m.outbox.clear();
        press(&mut m, KeyCode::Char('y'));
        press(&mut m, KeyCode::Char('1'));
        assert!(m.outbox.is_empty());
        assert!(dialog(&m).sending);
        press(&mut m, KeyCode::Esc);
        assert_eq!(m.ui.dialog, None);
        assert!(m.instances[0].write_in_flight, "the clear still finishes");
    }

    #[test]
    fn a_preview_in_flight_blocks_other_writes_but_not_quitting() {
        let mut m = ready(false, RUN);
        open_clear(&mut m);
        press(&mut m, KeyCode::Esc);
        assert_eq!(m.ui.dialog, None);
        crate::handlers::actions::open_pause(&mut m);
        assert_eq!(
            toasts(&m),
            info("Still waiting on the last change to demo.")
        );
        assert_eq!(m.ui.dialog, None);
        let q = KeyEvent::new(KeyCode::Char('q'), KeyModifiers::NONE);
        handle_key(&mut m, q);
        assert_eq!(handle_key(&mut m, q), KeyOutcome::Quit);
        answer(&mut m, the_clear(None, false, true), &["load"]);
        assert!(!m.instances[0].preview_in_flight);
        assert_eq!(m.ui.dialog, None, "a late answer opens nothing");
        m.open_details("a".into());
        crate::handlers::actions::open_pause(&mut m);
        assert!(matches!(m.ui.dialog, Some(Dialog::Pause(_))));
    }

    #[test]
    fn a_failed_preview_shows_in_the_dialog_and_on_the_errors_page_only() {
        let mut m = ready(false, RUN);
        open_clear(&mut m);
        feed(
            &mut m,
            0,
            ResponseBody::Error {
                request: RequestKey::ClearPreview {
                    dag_id: "a".into(),
                    clear: the_clear(None, false, true),
                },
                error: ClientError::Timeout,
            },
        );
        assert_eq!(
            dialog(&m).preview,
            Preview::Failed(
                "Couldn't get the tasks to clear from Airflow: timed out after 30 s.".into()
            )
        );
        assert!(toasts(&m).is_empty());
        assert_eq!(m.errors.entries().len(), 1);
        assert!(!m.instances[0].preview_in_flight);
        m.outbox.clear();
        press(&mut m, KeyCode::Char('y'));
        assert!(clears(&m, false).is_empty());
    }

    fn cleared(m: &mut Model, tasks: &[&str]) {
        feed(
            m,
            0,
            ResponseBody::Cleared {
                dag_id: "a".into(),
                clear: the_clear(None, false, true),
                tis: tasks.iter().map(|t| tiref(t)).collect(),
            },
        );
    }

    #[test]
    fn cleared_toasts_and_refreshes() {
        let mut m = previewed(false);
        press(&mut m, KeyCode::Char('y'));
        m.outbox.clear();
        cleared(&mut m, &["load", "publish"]);
        assert_eq!(m.ui.dialog, None);
        assert!(!m.instances[0].write_in_flight);
        assert_eq!(toasts(&m), info("Cleared 2 tasks in a."));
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

        let mut m = previewed(false);
        press(&mut m, KeyCode::Char('y'));
        cleared(&mut m, &[]);
        assert_eq!(
            toasts(&m),
            info("Airflow cleared no task in a. Nothing matched any more.")
        );
    }

    #[test]
    fn a_failed_clear_closes_the_dialog_and_toasts() {
        let failed = |error: ClientError| {
            let mut m = previewed(false);
            press(&mut m, KeyCode::Char('y'));
            m.outbox.clear();
            feed(
                &mut m,
                0,
                ResponseBody::Error {
                    request: RequestKey::Clear {
                        dag_id: "a".into(),
                        clear: the_clear(None, false, true),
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
                "Airflow did not answer. The clear may or may not have happened. airbud will refresh to check.".to_string(),
                ToastKind::Error
            )]
        );
        assert_eq!(refreshes(&m), [0]);
        let m = failed(ClientError::Forbidden);
        assert_eq!(toasts(&m), [(ROLE.to_string(), ToastKind::Error)]);
        assert!(refreshes(&m).is_empty());
    }
}
