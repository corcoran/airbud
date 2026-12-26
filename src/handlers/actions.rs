//! Pausing and unpausing a DAG: the confirm dialog, the one-write-at-a-time
//! lock per instance, and what Airflow's answer does.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

use crate::airflow::client::ClientError;
use crate::airflow::types::{Dag, DagDetails};
use crate::handlers::errors::note_write_failure;
use crate::logic::actions::{
    Action, PRODUCTION_CANCELLED, failure_text, refresh_after, success_text, write_action,
};
use crate::logic::dag_list::ListRow;
use crate::model::{Access, Dialog, InstanceStatus, Model, PauseDialog, Screen, Toast};
use crate::services::instance::{Request, RequestKey};

/// The selected instance, after the checks every write makes. A refused
/// check says why in a toast and gives `None`.
pub(crate) fn write_instance(model: &mut Model) -> Option<usize> {
    let index = model.selected;
    let instance = model.instances.get(index)?;
    let name = &instance.name;
    let refusal = if instance.access == Access::ReadOnlyConfig {
        Some("This instance is read-only.".to_string())
    } else if instance.access == Access::ViewOnlyRole {
        Some(format!("Your Airflow role can only view {name}."))
    } else if !matches!(instance.status, InstanceStatus::Ok { .. }) {
        Some(format!("Not connected to {name}. Press r to check again."))
    } else if instance.write_in_flight || instance.preview_in_flight {
        Some(format!("Still waiting on the last change to {name}."))
    } else {
        None
    };
    if let Some(text) = refusal {
        model.ui.toasts.push(Toast::info(text));
        return None;
    }
    Some(index)
}

/// The selected instance and the DAG a write key acts on, after the checks
/// every write makes. A refused check says why in a toast and gives `None`.
pub(crate) fn write_target(model: &mut Model) -> Option<(usize, String)> {
    let index = write_instance(model)?;
    let dag_id = match model.nav.base() {
        Screen::DagDetails { dag_id, .. } => dag_id.clone(),
        _ => match model.selected_row() {
            Some(ListRow::Dag(row)) => row.dag_id,
            Some(ListRow::BrokenFile { .. }) => {
                model
                    .ui
                    .toasts
                    .push(Toast::info("This row is a broken file, not a DAG."));
                return None;
            }
            None => return None,
        },
    };
    let instance = &model.instances[index];
    if !instance.dags.iter().any(|d| d.dag_id == dag_id) {
        model
            .ui
            .toasts
            .push(Toast::info("The DAG list doesn't have this DAG yet."));
        return None;
    }
    Some((index, dag_id))
}

/// `p` on the DAG list or the DAG view. Opens the dialog for the selected
/// DAG, or says in a toast why it can't.
pub fn open_pause(model: &mut Model) {
    let Some((index, dag_id)) = write_target(model) else {
        return;
    };
    let instance = &model.instances[index];
    let Some(dag) = instance.dags.iter().find(|d| d.dag_id == dag_id) else {
        return;
    };
    let pause = !dag.is_paused;
    let catchup = instance
        .details
        .get(&dag_id)
        .and_then(|d| d.details.as_ref())
        .and_then(|d| d.catchup);
    let dialog = PauseDialog {
        instance: index,
        instance_name: instance.name.clone(),
        production: instance.production,
        dag_id: dag_id.clone(),
        pause,
        catchup,
        sending: false,
    };
    model.ui.dialog = Some(Dialog::Pause(dialog));
    if !pause && catchup.is_none() {
        model.request_details(dag_id);
    }
}

/// Whether a key confirms a write dialog. Only a key with no modifier does:
/// `y`, or ⏎ when the instance is not production.
pub(crate) fn confirms(key: KeyEvent, production: bool) -> bool {
    key.modifiers.is_empty()
        && match key.code {
            KeyCode::Char('y') => true,
            KeyCode::Enter => !production,
            _ => false,
        }
}

/// On production a key other than `y` or Esc closes a write dialog, or sends a
/// review back to its form, and nothing else on screen says why.
pub(crate) fn note_wrong_key(
    model: &mut Model,
    production: bool,
    key: KeyEvent,
    text: &'static str,
) {
    if production && key.code != KeyCode::Esc {
        model.ui.toasts.push(Toast::info(text));
    }
}

/// What a key does in the review stage of an edit dialog.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReviewAction {
    Reveal,
    Down,
    PageDown,
    Up,
    PageUp,
    Send,
    /// Back to the form with the edits kept.
    Back,
    Ignore,
}

/// The one rule for review keys. Only `confirms` sends. On production any
/// key that is not a reveal or a scroll goes back to the form.
pub(crate) fn review_action(key: KeyEvent, production: bool) -> ReviewAction {
    match key.code {
        KeyCode::Char('r') if key.modifiers.contains(KeyModifiers::CONTROL) => ReviewAction::Reveal,
        KeyCode::Down => ReviewAction::Down,
        KeyCode::PageDown => ReviewAction::PageDown,
        KeyCode::Up => ReviewAction::Up,
        KeyCode::PageUp => ReviewAction::PageUp,
        _ if confirms(key, production) => ReviewAction::Send,
        KeyCode::Esc => ReviewAction::Back,
        _ if production => ReviewAction::Back,
        _ => ReviewAction::Ignore,
    }
}

/// Marks the instance as writing and sends the write. One write per
/// instance is in flight at a time.
pub(crate) fn start_write(model: &mut Model, instance: usize, request: Request) {
    if let Some(state) = model.instances.get_mut(instance) {
        state.write_in_flight = true;
    }
    model.send_to(instance, request);
}

/// Only the selected instance's lists are held, so only its list reloads.
/// The ask is fresh, so a list read before the write landed is not the last.
pub(crate) fn reload_selected(model: &mut Model, instance: usize, request: Request) {
    if instance == model.selected {
        model.send_fresh(instance, request);
    }
}

/// A key while the pause dialog is open. While sending only Esc works. Only a
/// key with no modifier confirms. On a production instance that is `y`, and
/// any other key cancels, Alt-y and Ctrl-y included. Elsewhere it is `y` or
/// ⏎, Esc cancels and other keys do nothing.
pub fn pause_key(model: &mut Model, key: KeyEvent) {
    let Some(Dialog::Pause(dialog)) = &mut model.ui.dialog else {
        return;
    };
    if dialog.sending {
        if key.code == KeyCode::Esc {
            model.ui.dialog = None;
        }
        return;
    }
    if !confirms(key, dialog.production) {
        let production = dialog.production;
        if production || key.code == KeyCode::Esc {
            model.ui.dialog = None;
        }
        note_wrong_key(model, production, key, PRODUCTION_CANCELLED);
        return;
    }
    dialog.sending = true;
    let instance = dialog.instance;
    let request = Request::SetPaused {
        dag_id: dialog.dag_id.clone(),
        paused: dialog.pause,
    };
    if let Some(state) = model.instances.get_mut(instance) {
        state.write_in_flight = true;
    }
    model.send_to(instance, request);
}

/// Airflow paused or unpaused the DAG. `dag` is the DAG as Airflow now has it.
pub fn paused_set(model: &mut Model, instance: usize, dag: Dag) {
    let dag_id = dag.dag_id.clone();
    let action = if dag.is_paused {
        Action::Pause
    } else {
        Action::Unpause
    };
    if let Some(state) = model.instances.get_mut(instance) {
        state.write_in_flight = false;
        if let Some(loaded) = state
            .details
            .get_mut(&dag_id)
            .and_then(|d| d.details.as_mut())
        {
            loaded.dag = dag.clone();
        }
        if let Some(listed) = state.dags.iter_mut().find(|d| d.dag_id == dag_id) {
            *listed = dag;
        }
    }
    close_dialog(model, instance, &dag_id);
    let text = placed(model, instance, success_text(action, &dag_id));
    model.ui.toasts.push(Toast::info(text));
    refresh(model, instance, &dag_id);
    model.sync_list_selection();
}

/// A write failed. It never sets the instance banner or `stale`.
pub fn write_failed(model: &mut Model, instance: usize, request: &RequestKey, error: &ClientError) {
    let Some((action, dag_id)) = write_action(request) else {
        return;
    };
    let dag_id = dag_id.to_string();
    if let Some(state) = model.instances.get_mut(instance) {
        state.write_in_flight = false;
    }
    close_dialog(model, instance, &dag_id);
    let text = placed(model, instance, failure_text(action, &dag_id, error));
    note_write_failure(model, instance, request, error, text);
    if refresh_after(error) {
        refresh(model, instance, &dag_id);
    }
}

/// A DAG's details arrived. An open pause dialog for that DAG learns its catchup.
pub fn details_arrived(model: &mut Model, instance: usize, details: &DagDetails) {
    if let Some(Dialog::Pause(dialog)) = &mut model.ui.dialog
        && dialog.instance == instance
        && dialog.dag_id == details.dag.dag_id
    {
        dialog.catchup = details.catchup;
    }
}

/// `text` with " on <instance>" when the instance isn't the selected one:
/// before the first ": " when there is one, else before the final full stop.
pub(crate) fn placed(model: &Model, instance: usize, text: String) -> String {
    match model.instances.get(instance) {
        Some(i) if instance != model.selected => match text.split_once(": ") {
            Some((head, tail)) => format!("{head} on {}: {tail}", i.name),
            None => {
                let body = text.strip_suffix('.').unwrap_or(&text);
                format!("{body} on {}.", i.name)
            }
        },
        _ => text,
    }
}

/// Closes an open pause, clear or mark dialog for this DAG on this instance.
pub(crate) fn close_dialog(model: &mut Model, instance: usize, dag_id: &str) {
    let open = match &model.ui.dialog {
        Some(Dialog::Pause(d)) => d.instance == instance && d.dag_id == dag_id,
        Some(Dialog::Clear(d)) => d.instance == instance && d.dag_id == dag_id,
        Some(Dialog::Mark(d)) => d.instance == instance && d.dag_id == dag_id,
        _ => false,
    };
    if open {
        model.ui.dialog = None;
    }
}

/// Reloads the instance's DAG list, and the DAG's view when it is on screen.
/// Every ask is fresh, so an answer read before the write landed is not the last.
pub(crate) fn refresh(model: &mut Model, instance: usize, dag_id: &str) {
    model.send_fresh(instance, Request::RefreshDagList);
    let open = instance == model.selected
        && matches!(model.nav.base(), Screen::DagDetails { dag_id: d, .. } if d == dag_id);
    if open {
        let loads = model.dag_load_requests(dag_id.to_string());
        let grid = model.visible_tis_request();
        for request in loads.into_iter().chain(grid) {
            model.send_fresh(instance, request);
        }
        model.refresh_panel();
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::airflow::client::ClientError;
    use crate::airflow::types::{Dag, DagDetails};
    use crate::config::Config;
    use crate::handlers::responses::apply;
    use crate::logic::dag_list::ListRow;
    use crate::logic::startup::CheckStep;
    use crate::model::ui::PauseDialog;
    use crate::model::{Access, Dialog, InstanceStatus, Model, ToastKind, WorkerCommand};
    use crate::services::instance::{Request, RequestKey, Response, ResponseBody};
    use crossterm::event::{KeyCode, KeyModifiers};

    #[test]
    fn review_action_covers_every_branch_on_and_off_production() {
        let key = |code, m| KeyEvent::new(code, m);
        let none = KeyModifiers::NONE;
        for production in [false, true] {
            let act = |code, m| review_action(key(code, m), production);
            assert_eq!(
                act(KeyCode::Char('r'), KeyModifiers::CONTROL),
                ReviewAction::Reveal
            );
            assert_eq!(act(KeyCode::Down, none), ReviewAction::Down);
            assert_eq!(act(KeyCode::PageDown, none), ReviewAction::PageDown);
            assert_eq!(act(KeyCode::Up, none), ReviewAction::Up);
            assert_eq!(act(KeyCode::PageUp, none), ReviewAction::PageUp);
            assert_eq!(act(KeyCode::Char('y'), none), ReviewAction::Send);
            assert_eq!(
                act(KeyCode::Char('y'), KeyModifiers::ALT),
                if production {
                    ReviewAction::Back
                } else {
                    ReviewAction::Ignore
                }
            );
            assert_eq!(act(KeyCode::Esc, none), ReviewAction::Back);
            let other = if production {
                ReviewAction::Back
            } else {
                ReviewAction::Ignore
            };
            assert_eq!(act(KeyCode::Char('n'), none), other);
        }
        assert_eq!(
            review_action(key(KeyCode::Enter, none), false),
            ReviewAction::Send
        );
        assert_eq!(
            review_action(key(KeyCode::Enter, none), true),
            ReviewAction::Back
        );
    }

    /// A key with no modifier to the pause dialog.
    fn press(m: &mut Model, code: KeyCode) {
        pause_key(m, KeyEvent::new(code, KeyModifiers::NONE));
    }

    #[test]
    fn confirms_takes_a_plain_y_and_enter_only_off_production() {
        let none = KeyModifiers::NONE;
        let others = [
            KeyModifiers::ALT,
            KeyModifiers::CONTROL,
            KeyModifiers::SHIFT,
        ];
        for production in [false, true] {
            for (code, plain_result) in [
                (KeyCode::Char('y'), true),
                (KeyCode::Enter, !production),
                (KeyCode::Char('n'), false),
            ] {
                assert_eq!(
                    confirms(KeyEvent::new(code, none), production),
                    plain_result,
                    "{code:?} production={production}"
                );
                for m in others {
                    assert!(
                        !confirms(KeyEvent::new(code, m), production),
                        "{code:?} {m:?} production={production}"
                    );
                }
            }
        }
    }

    const ROLE: &str = "Airflow says your role can't do this. Pause, clear, trigger and mark need the User role or higher, with access to this DAG.";

    pub(crate) fn yaml(production: bool, read_only: bool) -> String {
        format!(
            "instances:\n  - name: demo\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n    production: {production}\n    read_only: {read_only}\n  - name: other\n    kind: airflow\n    url: http://b\n    username: u\n    password: p\n"
        )
    }

    pub(crate) fn dag(id: &str, paused: bool) -> Dag {
        serde_json::from_value(serde_json::json!({
            "dag_id": id, "is_paused": paused, "fileloc": format!("/{id}.py"), "file_token": "t",
        }))
        .unwrap()
    }

    pub(crate) fn details(id: &str, paused: bool, catchup: Option<bool>) -> DagDetails {
        serde_json::from_value(serde_json::json!({
            "dag_id": id, "is_paused": paused, "fileloc": format!("/{id}.py"), "file_token": "t",
            "catchup": catchup,
        }))
        .unwrap()
    }

    /// Two connected instances, `demo` and `other`, each with DAG `a`
    /// (not paused) and DAG `p` (paused). `demo` is selected, the cursor on `a`.
    pub(crate) fn model_with(production: bool, read_only: bool) -> Model {
        let config = Config::from_yaml(&yaml(production, read_only), &|_| None).unwrap();
        let mut m = Model::from_config(&config, crate::logic::zone::Tz::UTC);
        for instance in &mut m.instances {
            instance.status = InstanceStatus::Ok {
                dag_count: 2,
                version: "2.10.5".into(),
            };
            instance.dags = vec![dag("a", false), dag("p", true)];
            instance.last_refreshed = Some(m.now);
        }
        m.sync_list_selection();
        m
    }

    pub(crate) fn model() -> Model {
        model_with(false, false)
    }

    /// Puts the list cursor on the first row `pick` accepts.
    pub(crate) fn select_row(m: &mut Model, pick: impl Fn(&ListRow) -> bool) {
        let rows: Vec<ListRow> = m.dag_rows().into_iter().flat_map(|(_, r)| r).collect();
        let at = rows.iter().position(pick).expect("a matching row");
        *m.nav.list_mut().0 = at;
        m.ui.selected_dag = Some(rows[at].key().to_string());
    }

    pub(crate) fn select(m: &mut Model, dag_id: &str) {
        select_row(m, |r| r.key() == dag_id);
    }

    fn dialog(m: &Model) -> &PauseDialog {
        match &m.ui.dialog {
            Some(Dialog::Pause(d)) => d,
            other => panic!("no pause dialog: {other:?}"),
        }
    }

    pub(crate) fn feed(m: &mut Model, instance: usize, body: ResponseBody) {
        apply(m, Response { instance, body });
    }

    pub(crate) fn toasts(m: &Model) -> Vec<(String, ToastKind)> {
        m.ui.toasts
            .iter()
            .map(|t| (t.message.clone(), t.kind))
            .collect()
    }

    pub(crate) fn info(text: &str) -> Vec<(String, ToastKind)> {
        vec![(text.to_string(), ToastKind::Info)]
    }

    /// Every `SetPaused` in the outbox: `(instance, dag id, paused)`.
    fn writes(m: &Model) -> Vec<(usize, String, bool)> {
        m.outbox
            .iter()
            .filter_map(|c| match c {
                WorkerCommand::Send {
                    instance,
                    request: Request::SetPaused { dag_id, paused },
                } => Some((*instance, dag_id.clone(), *paused)),
                _ => None,
            })
            .collect()
    }

    /// A foreground send, plain or fresh: `(instance, request)`.
    fn foreground(c: &WorkerCommand) -> Option<(usize, &Request)> {
        match c {
            WorkerCommand::Send { instance, request }
            | WorkerCommand::SendFresh { instance, request } => Some((*instance, request)),
            _ => None,
        }
    }

    /// The instances a foreground `RefreshDagList` went to.
    pub(crate) fn refreshes(m: &Model) -> Vec<usize> {
        m.outbox
            .iter()
            .filter_map(foreground)
            .filter_map(|(i, r)| matches!(r, Request::RefreshDagList).then_some(i))
            .collect()
    }

    /// Every foreground `LoadDagDetails`: `(instance, dag id)`.
    pub(crate) fn details_asked(m: &Model) -> Vec<(usize, String)> {
        m.outbox
            .iter()
            .filter_map(foreground)
            .filter_map(|(i, r)| match r {
                Request::LoadDagDetails { dag_id } => Some((i, dag_id.clone())),
                _ => None,
            })
            .collect()
    }

    fn is_paused(m: &Model, instance: usize, dag_id: &str) -> bool {
        m.instances[instance]
            .dags
            .iter()
            .find(|d| d.dag_id == dag_id)
            .expect("the DAG")
            .is_paused
    }

    fn set_paused_key(dag_id: &str, paused: bool) -> RequestKey {
        RequestKey::SetPaused {
            dag_id: dag_id.into(),
            paused,
        }
    }

    /// `p` then `y` on DAG `a` of `demo`, with the outbox emptied after.
    fn pause_a_sent(production: bool) -> Model {
        let mut m = model_with(production, false);
        open_pause(&mut m);
        press(&mut m, KeyCode::Char('y'));
        assert_eq!(writes(&m), [(0, "a".to_string(), true)]);
        m.outbox.clear();
        m
    }

    #[test]
    fn p_opens_a_pause_dialog_for_the_selected_dag() {
        let mut m = model_with(true, false);
        open_pause(&mut m);
        assert_eq!(
            dialog(&m),
            &PauseDialog {
                instance: 0,
                instance_name: "demo".into(),
                production: true,
                dag_id: "a".into(),
                pause: true,
                catchup: None,
                sending: false,
            }
        );
        assert!(m.outbox.is_empty(), "a pause doesn't need the catchup");
        assert!(m.ui.toasts.is_empty());
    }

    #[test]
    fn p_on_a_paused_dag_offers_unpause() {
        let mut m = model();
        select(&mut m, "p");
        open_pause(&mut m);
        let d = dialog(&m);
        assert_eq!((d.dag_id.as_str(), d.pause), ("p", false));
        assert!(!d.production);
    }

    #[test]
    fn p_on_a_read_only_instance_says_so_and_opens_nothing() {
        let mut m = model_with(false, true);
        // Read-only is checked first
        m.instances[0].status = InstanceStatus::NotChecked;
        open_pause(&mut m);
        assert_eq!(m.ui.dialog, None);
        assert_eq!(toasts(&m), info("This instance is read-only."));
        assert!(m.outbox.is_empty());
    }

    #[test]
    fn a_write_key_on_a_view_only_instance_names_the_role() {
        let mut m = model();
        m.instances[0].access = Access::ViewOnlyRole;
        open_pause(&mut m);
        assert_eq!(m.ui.dialog, None);
        assert_eq!(toasts(&m), info("Your Airflow role can only view demo."));
        assert!(m.outbox.is_empty());

        let mut m = model();
        m.instances[0].access = Access::ReadOnlyConfig;
        open_pause(&mut m);
        assert_eq!(toasts(&m), info("This instance is read-only."));
        assert!(m.outbox.is_empty());
    }

    #[test]
    fn p_on_an_instance_that_is_not_connected_says_so() {
        for status in [
            InstanceStatus::NotChecked,
            InstanceStatus::Checking(CheckStep::Webserver),
            InstanceStatus::Failed("a:1 not answering".into()),
        ] {
            let mut m = model();
            m.instances[0].status = status.clone();
            open_pause(&mut m);
            assert_eq!(m.ui.dialog, None, "{status:?}");
            assert_eq!(
                toasts(&m),
                info("Not connected to demo. Press r to check again."),
                "{status:?}"
            );
            assert!(m.outbox.is_empty());
        }
    }

    #[test]
    fn p_while_a_write_is_in_flight_waits() {
        let mut m = pause_a_sent(false);
        press(&mut m, KeyCode::Esc);
        select(&mut m, "p");
        open_pause(&mut m);
        assert_eq!(m.ui.dialog, None);
        assert_eq!(
            toasts(&m),
            info("Still waiting on the last change to demo.")
        );
        assert!(m.outbox.is_empty());
    }

    #[test]
    fn p_on_a_broken_file_row_says_it_is_not_a_dag() {
        let mut m = model();
        m.instances[0].import_errors = vec![
            serde_json::from_value(serde_json::json!({
                "filename": "/d/dags/broken.py", "stack_trace": "Boom", "timestamp": null,
            }))
            .unwrap(),
        ];
        m.sync_list_selection();
        select_row(&mut m, |r| matches!(r, ListRow::BrokenFile { .. }));
        open_pause(&mut m);
        assert_eq!(m.ui.dialog, None);
        assert_eq!(toasts(&m), info("This row is a broken file, not a DAG."));
    }

    #[test]
    fn p_on_a_dag_the_list_lacks_says_so() {
        let mut m = model();
        m.open_details("gone".into());
        m.outbox.clear();
        open_pause(&mut m);
        assert_eq!(m.ui.dialog, None);
        assert_eq!(toasts(&m), info("The DAG list doesn't have this DAG yet."));
    }

    #[test]
    fn p_on_the_dag_view_uses_the_open_dag() {
        let mut m = model();
        // The list cursor stays on `a` under the view of `p`
        m.open_details("p".into());
        m.outbox.clear();
        open_pause(&mut m);
        let d = dialog(&m);
        assert_eq!((d.dag_id.as_str(), d.pause), ("p", false));
    }

    #[test]
    fn y_or_enter_sends_on_a_plain_instance_and_esc_cancels() {
        for key in [KeyCode::Char('y'), KeyCode::Enter] {
            let mut m = model();
            open_pause(&mut m);
            press(&mut m, key);
            assert!(
                matches!(
                    m.outbox.as_slice(),
                    [WorkerCommand::Send {
                        instance: 0,
                        request: Request::SetPaused { dag_id, paused: true },
                    }] if dag_id == "a"
                ),
                "{key:?}: {:?}",
                m.outbox
            );
            assert!(m.instances[0].write_in_flight);
            assert!(dialog(&m).sending);
        }
        let mut m = model();
        open_pause(&mut m);
        for key in [KeyCode::Char('n'), KeyCode::Char('Y'), KeyCode::Down] {
            press(&mut m, key);
        }
        assert!(!dialog(&m).sending, "other keys do nothing");
        press(&mut m, KeyCode::Esc);
        assert_eq!(m.ui.dialog, None);
        assert!(m.outbox.is_empty());
        assert!(!m.instances[0].write_in_flight);
    }

    #[test]
    fn production_takes_only_y_and_any_other_key_cancels() {
        for key in [
            KeyCode::Enter,
            KeyCode::Esc,
            KeyCode::Char('n'),
            KeyCode::Char('Y'),
            KeyCode::Char('p'),
            KeyCode::Down,
        ] {
            let mut m = model_with(true, false);
            open_pause(&mut m);
            press(&mut m, key);
            assert_eq!(m.ui.dialog, None, "{key:?}");
            assert!(m.outbox.is_empty(), "{key:?}");
            assert!(!m.instances[0].write_in_flight);
        }
        let m = pause_a_sent(true);
        assert!(m.instances[0].write_in_flight);
        assert!(dialog(&m).sending);
    }

    /// Whether the toasts hold `text` as an info toast.
    pub(crate) fn says(m: &Model, text: &str) -> bool {
        toasts(m).contains(&(text.to_string(), ToastKind::Info))
    }

    #[test]
    fn a_wrong_key_on_production_says_only_y_confirms() {
        use crate::logic::actions::PRODUCTION_CANCELLED;
        for key in [KeyCode::Enter, KeyCode::Char('n'), KeyCode::Down] {
            let mut m = model_with(true, false);
            open_pause(&mut m);
            press(&mut m, key);
            assert_eq!(m.ui.dialog, None, "{key:?}");
            assert!(says(&m, PRODUCTION_CANCELLED), "{key:?}");
        }
        let mut m = model_with(true, false);
        open_pause(&mut m);
        press(&mut m, KeyCode::Esc);
        assert!(!says(&m, PRODUCTION_CANCELLED), "Esc is a plain cancel");
        let mut m = model();
        open_pause(&mut m);
        press(&mut m, KeyCode::Esc);
        assert!(!says(&m, PRODUCTION_CANCELLED), "not on other instances");
    }

    #[test]
    fn a_confirm_key_with_a_modifier_cancels_on_production_and_does_nothing_elsewhere() {
        let alt = |code| KeyEvent::new(code, KeyModifiers::ALT);
        let mut m = model_with(true, false);
        open_pause(&mut m);
        pause_key(&mut m, alt(KeyCode::Char('y')));
        assert_eq!(m.ui.dialog, None);
        assert!(m.outbox.is_empty());
        assert!(!m.instances[0].write_in_flight);

        let mut m = model();
        open_pause(&mut m);
        pause_key(&mut m, alt(KeyCode::Char('y')));
        pause_key(&mut m, alt(KeyCode::Enter));
        assert!(!dialog(&m).sending);
        assert!(m.outbox.is_empty());
        press(&mut m, KeyCode::Char('y'));
        assert_eq!(writes(&m), [(0, "a".to_string(), true)]);
    }

    #[test]
    fn while_sending_only_esc_works_and_the_write_continues() {
        for production in [false, true] {
            let mut m = pause_a_sent(production);
            for key in [KeyCode::Char('y'), KeyCode::Enter, KeyCode::Char('n')] {
                press(&mut m, key);
            }
            assert!(m.outbox.is_empty(), "nothing more is sent");
            assert!(dialog(&m).sending, "other keys don't close it");
            press(&mut m, KeyCode::Esc);
            assert_eq!(m.ui.dialog, None);
            assert!(m.instances[0].write_in_flight);
        }
    }

    #[test]
    fn unpause_asks_for_details_when_catchup_is_unknown() {
        let mut m = model();
        select(&mut m, "p");
        open_pause(&mut m);
        assert_eq!(dialog(&m).catchup, None);
        assert_eq!(details_asked(&m), [(0, "p".to_string())]);

        let mut m = model();
        select(&mut m, "p");
        m.instances[0]
            .details
            .entry("p".into())
            .or_default()
            .details = Some(details("p", true, Some(true)));
        open_pause(&mut m);
        assert_eq!(dialog(&m).catchup, Some(true));
        assert!(m.outbox.is_empty());
    }

    #[test]
    fn details_fill_in_catchup_on_an_open_dialog() {
        let mut m = model();
        select(&mut m, "p");
        open_pause(&mut m);
        let arrive = |m: &mut Model, instance, id: &str| {
            feed(
                m,
                instance,
                ResponseBody::DagDetails {
                    details: Box::new(details(id, true, Some(true))),
                    tasks: vec![],
                },
            );
        };
        arrive(&mut m, 1, "p");
        assert_eq!(dialog(&m).catchup, None, "another instance");
        arrive(&mut m, 0, "a");
        assert_eq!(dialog(&m).catchup, None, "another DAG");
        arrive(&mut m, 0, "p");
        assert_eq!(dialog(&m).catchup, Some(true));
        assert!(!dialog(&m).sending);
    }

    #[test]
    fn paused_set_updates_the_dag_toasts_and_refreshes() {
        let mut m = pause_a_sent(false);
        feed(
            &mut m,
            0,
            ResponseBody::PausedSet {
                dag: Box::new(dag("a", true)),
            },
        );
        assert!(is_paused(&m, 0, "a"));
        assert_eq!(toasts(&m), info("Paused a."));
        assert_eq!(refreshes(&m), [0]);
        assert!(details_asked(&m).is_empty(), "no DAG view is open");
        assert!(!m.instances[0].write_in_flight);
        assert_eq!(m.ui.dialog, None);
    }

    #[test]
    fn an_unpause_answer_says_unpaused() {
        let mut m = model();
        select(&mut m, "p");
        open_pause(&mut m);
        press(&mut m, KeyCode::Char('y'));
        assert_eq!(writes(&m), [(0, "p".to_string(), false)]);
        feed(
            &mut m,
            0,
            ResponseBody::PausedSet {
                dag: Box::new(dag("p", false)),
            },
        );
        assert!(!is_paused(&m, 0, "p"));
        assert_eq!(toasts(&m), info("Unpaused p."));
    }

    #[test]
    fn an_answer_on_the_open_dag_view_reloads_it() {
        let mut m = model();
        m.open_details("a".into());
        feed(
            &mut m,
            0,
            ResponseBody::DagDetails {
                details: Box::new(details("a", false, Some(false))),
                tasks: vec![],
            },
        );
        open_pause(&mut m);
        press(&mut m, KeyCode::Char('y'));
        m.outbox.clear();
        feed(
            &mut m,
            0,
            ResponseBody::PausedSet {
                dag: Box::new(dag("a", true)),
            },
        );
        assert_eq!(refreshes(&m), [0]);
        assert_eq!(details_asked(&m), [(0, "a".to_string())]);
        let loaded = m.instances[0].details["a"].details.as_ref().unwrap();
        assert!(loaded.dag.is_paused, "the loaded details show it at once");
    }

    #[test]
    fn a_write_refreshes_with_fresh_asks() {
        let mut m = model();
        m.ui.width = 120;
        m.open_details("a".into());
        feed(
            &mut m,
            0,
            ResponseBody::DagDetails {
                details: Box::new(details("a", false, Some(false))),
                tasks: vec![],
            },
        );
        let run: crate::airflow::types::DagRun = serde_json::from_value(serde_json::json!({
            "dag_id": "a", "dag_run_id": "r1", "run_type": "manual", "state": "failed",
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
        m.outbox.clear();
        refresh(&mut m, 0, "a");
        let fresh: Vec<&Request> = m
            .outbox
            .iter()
            .filter_map(|c| match c {
                WorkerCommand::SendFresh {
                    instance: 0,
                    request,
                } => Some(request),
                _ => None,
            })
            .collect();
        assert!(matches!(fresh[0], Request::RefreshDagList), "{fresh:?}");
        for kind in [
            "LoadDagDetails",
            "LoadDagWarnings",
            "LoadRuns",
            "LoadGridTis",
        ] {
            assert!(
                fresh.iter().any(|r| format!("{r:?}").starts_with(kind)),
                "no fresh {kind}: {fresh:?}"
            );
        }
        let plain = m.outbox.iter().any(|c| {
            matches!(
                c,
                WorkerCommand::Send {
                    request: Request::RefreshDagList
                        | Request::LoadDagDetails { .. }
                        | Request::LoadDagWarnings { .. }
                        | Request::LoadRuns { .. }
                        | Request::LoadGridTis { .. },
                    ..
                }
            )
        });
        assert!(!plain, "{:?}", m.outbox);
    }

    #[test]
    fn a_forbidden_write_toasts_the_role_text() {
        let mut m = pause_a_sent(false);
        feed(
            &mut m,
            0,
            ResponseBody::Error {
                request: set_paused_key("a", true),
                error: ClientError::Forbidden,
            },
        );
        assert_eq!(toasts(&m), [(ROLE.to_string(), ToastKind::Error)]);
        assert_eq!(m.ui.dialog, None);
        assert!(!m.instances[0].write_in_flight);
        assert!(refreshes(&m).is_empty());
        assert!(!is_paused(&m, 0, "a"));
        assert_eq!(m.instances[0].banner, None, "a write never sets the banner");
        assert!(!m.instances[0].stale);
        assert_eq!(m.errors.entries().len(), 1);

        // A background error is the same failure
        feed(
            &mut m,
            0,
            ResponseBody::BackgroundError {
                request: set_paused_key("a", true),
                error: ClientError::Forbidden,
            },
        );
        assert_eq!(m.ui.toasts.len(), 2);
        assert_eq!(m.ui.toasts[1].message, ROLE);
        assert_eq!(m.instances[0].banner, None);
    }

    #[test]
    fn a_timed_out_write_says_it_may_have_happened_and_refreshes() {
        let mut m = pause_a_sent(false);
        feed(
            &mut m,
            0,
            ResponseBody::Error {
                request: set_paused_key("a", true),
                error: ClientError::Timeout,
            },
        );
        assert_eq!(
            toasts(&m),
            [(
                "Airflow did not answer. The pause may or may not have happened. airbud will refresh to check."
                    .to_string(),
                ToastKind::Error
            )]
        );
        assert_eq!(refreshes(&m), [0]);
        assert_eq!(m.ui.dialog, None);
        assert!(!m.instances[0].write_in_flight);
        assert_eq!(m.instances[0].banner, None);
        assert!(!m.instances[0].stale);
    }

    #[test]
    fn y_sends_the_direction_the_dialog_showed() {
        let mut m = model();
        open_pause(&mut m);
        assert!(dialog(&m).pause);
        feed(
            &mut m,
            0,
            ResponseBody::DagList {
                dags: vec![dag("a", true), dag("p", true)],
                import_errors: vec![],
            },
        );
        assert!(is_paused(&m, 0, "a"));
        m.outbox.clear();
        press(&mut m, KeyCode::Char('y'));
        assert_eq!(writes(&m), [(0, "a".to_string(), true)]);
    }

    #[test]
    fn an_answer_for_another_instance_updates_that_instance() {
        let mut m = pause_a_sent(false);
        press(&mut m, KeyCode::Esc);
        crate::handlers::switch::switch_instance(&mut m, 1);
        assert_eq!(m.selected, 1);
        // A write of the same DAG on `other`, from its view, still open
        m.open_details("a".into());
        open_pause(&mut m);
        press(&mut m, KeyCode::Char('y'));
        assert_eq!(writes(&m), [(1, "a".to_string(), true)]);
        m.outbox.clear();
        feed(
            &mut m,
            0,
            ResponseBody::PausedSet {
                dag: Box::new(dag("a", true)),
            },
        );
        assert!(is_paused(&m, 0, "a"));
        assert!(!m.instances[0].write_in_flight);
        assert!(!is_paused(&m, 1, "a"));
        assert!(m.instances[1].write_in_flight);
        let d = dialog(&m);
        assert_eq!((d.instance, d.sending), (1, true), "other's dialog stays");
        assert_eq!(refreshes(&m), [0]);
        assert!(
            details_asked(&m).is_empty(),
            "other's view of `a` isn't reloaded"
        );
        assert_eq!(toasts(&m), info("Paused a on demo."), "demo isn't selected");
    }

    #[test]
    fn a_failure_on_an_instance_that_is_not_selected_names_it() {
        let mut m = pause_a_sent(false);
        let fail = |m: &mut Model, error| {
            feed(
                m,
                0,
                ResponseBody::Error {
                    request: set_paused_key("a", true),
                    error,
                },
            );
        };
        fail(&mut m, ClientError::Connect("refused".into()));
        crate::handlers::switch::switch_instance(&mut m, 1);
        fail(&mut m, ClientError::Connect("refused".into()));
        fail(&mut m, ClientError::Forbidden);
        assert_eq!(
            toasts(&m),
            [
                "Could not reach Airflow. Nothing changed.",
                "Could not reach Airflow. Nothing changed on demo.",
                "Airflow says your role can't do this. Pause, clear, trigger and mark need the User role or higher, with access to this DAG on demo.",
            ]
            .map(|t| (t.to_string(), ToastKind::Error))
        );
    }

    #[test]
    fn esc_while_sending_then_the_answer_still_toasts() {
        let mut m = pause_a_sent(false);
        press(&mut m, KeyCode::Esc);
        assert_eq!(m.ui.dialog, None);
        feed(
            &mut m,
            0,
            ResponseBody::PausedSet {
                dag: Box::new(dag("a", true)),
            },
        );
        assert_eq!(toasts(&m), info("Paused a."));
        assert_eq!(m.ui.dialog, None, "no dialog comes back");
        assert!(!m.instances[0].write_in_flight);
        assert!(is_paused(&m, 0, "a"));
    }
}
