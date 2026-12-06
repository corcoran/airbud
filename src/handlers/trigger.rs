//! The trigger form: `t` opens it from the DAG's declared params, its keys
//! edit the fields, and Airflow's answer closes it or shows why not.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

use crate::airflow::client::{ClientError, Trigger};
use crate::airflow::types::{DagDetails, DagRun};
use crate::handlers::actions::{note_wrong_key, placed, refresh, write_target};
use crate::handlers::editor::edit_request;
use crate::handlers::errors::{note_write_failure, record_write_failure};
use crate::logic::actions::{
    Action, PRODUCTION_BACK, airflow_detail, failure_text, refresh_after, shown_in_form,
    triggered_text,
};
use crate::logic::banner::short_phrase;
use crate::logic::trigger::{
    FieldKind, apply_json, build_conf, conf_json, fields_from_params, parse_logical_date,
};
use crate::model::ui::{TriggerForm, TriggerStage};
use crate::model::{Dialog, Model, Screen, Toast};
use crate::services::instance::{Request, RequestKey};

/// `t` on the DAG list or the DAG view. Opens the form for the selected DAG,
/// or says in a toast why it can't. Params not loaded yet are asked for.
pub fn open_trigger(model: &mut Model) {
    let Some((index, dag_id)) = write_target(model) else {
        return;
    };
    let instance = &model.instances[index];
    let paused = instance
        .dags
        .iter()
        .find(|d| d.dag_id == dag_id)
        .is_some_and(|d| d.is_paused);
    let fields = instance
        .details
        .get(&dag_id)
        .and_then(|d| d.details.as_ref())
        .map(|d| fields_from_params(&d.params));
    let loading = fields.is_none();
    model.ui.dialog = Some(Dialog::Trigger(TriggerForm {
        instance: index,
        instance_name: instance.name.clone(),
        production: instance.production,
        dag_id: dag_id.clone(),
        paused,
        zone: crate::logic::format::zone_label(model.tz, model.local_tz, model.now),
        fields,
        other: "{}".into(),
        logical_date: String::new(),
        note: String::new(),
        focus: 0,
        error: None,
        stage: TriggerStage::Editing,
        scroll: 0,
    }));
    if loading {
        model.request_details(dag_id);
    }
}

/// What the focused row is.
enum Row {
    Param(usize),
    Other,
    Date,
    Note,
}

fn row(form: &TriggerForm) -> Row {
    let params = form.fields.as_ref().map_or(0, Vec::len);
    match form.focus {
        f if f < params => Row::Param(f),
        f if f == params => Row::Other,
        f if f == params + 1 => Row::Date,
        _ => Row::Note,
    }
}

/// The text the focused row takes typing into, if it takes any.
fn typed_text(form: &mut TriggerForm) -> Option<&mut String> {
    match row(form) {
        Row::Param(i) => {
            let field = &mut form.fields.as_mut()?[i];
            match field.kind {
                FieldKind::Text | FieldKind::Integer | FieldKind::Number | FieldKind::List(_) => {
                    Some(&mut field.text)
                }
                _ => None,
            }
        }
        Row::Other => Some(&mut form.other),
        Row::Date => Some(&mut form.logical_date),
        Row::Note => Some(&mut form.note),
    }
}

/// A key while the form is open. While sending only Esc works. On the
/// production summary only `y` with no modifier sends, and any other key goes
/// back to the form with the edits kept.
pub fn trigger_key(model: &mut Model, key: KeyEvent) {
    let Some(Dialog::Trigger(form)) = &mut model.ui.dialog else {
        return;
    };
    match form.stage {
        TriggerStage::Sending => {
            if key.code == KeyCode::Esc {
                model.ui.dialog = None;
            }
        }
        TriggerStage::Summary => match key.code {
            KeyCode::Char('y') if key.modifiers.is_empty() => send(model),
            KeyCode::Down => form.scroll += 1,
            KeyCode::PageDown => form.scroll += 10,
            KeyCode::Up => form.scroll = form.scroll.saturating_sub(1),
            KeyCode::PageUp => form.scroll = form.scroll.saturating_sub(10),
            _ => {
                form.stage = TriggerStage::Editing;
                let production = form.production;
                note_wrong_key(model, production, key, PRODUCTION_BACK);
            }
        },
        TriggerStage::Editing => editing_key(model, key),
    }
}

fn editing_key(model: &mut Model, key: KeyEvent) {
    let Some(Dialog::Trigger(form)) = &mut model.ui.dialog else {
        return;
    };
    if key.code == KeyCode::Esc {
        model.ui.dialog = None;
        return;
    }
    let Some(fields) = &form.fields else {
        return;
    };
    let last = fields.len() + 2;
    let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
    let alt = key.modifiers.contains(KeyModifiers::ALT);
    match key.code {
        KeyCode::Char('e') if ctrl => return edit_in_editor(model),
        KeyCode::Char('u') if ctrl => {
            if let Some(text) = typed_text(form) {
                text.clear();
            }
        }
        KeyCode::Up | KeyCode::BackTab => form.focus = form.focus.saturating_sub(1),
        KeyCode::Down | KeyCode::Tab => form.focus = (form.focus + 1).min(last),
        KeyCode::Enter if key.modifiers.is_empty() => return submit(model),
        KeyCode::Left | KeyCode::Right => {
            if let Row::Param(i) = row(form)
                && let Some(field) = form.fields.as_mut().map(|f| &mut f[i])
                && let FieldKind::Choice(choices) = &field.kind
                && !choices.is_empty()
            {
                let n = choices.len();
                let right = key.code == KeyCode::Right;
                let next = match choices.iter().position(|c| *c == field.text) {
                    Some(at) if right => (at + 1) % n,
                    Some(at) => (at + n - 1) % n,
                    None if right => 0,
                    None => n - 1,
                };
                field.text = choices[next].clone();
            }
        }
        KeyCode::Char(' ') if !ctrl && !alt && toggles(form) => {
            if let Row::Param(i) = row(form)
                && let Some(field) = form.fields.as_mut().map(|f| &mut f[i])
            {
                field.on = !field.on;
            }
        }
        KeyCode::Char(c) if !ctrl && !alt => {
            if let Some(text) = typed_text(form) {
                text.push(c);
            }
        }
        KeyCode::Backspace => {
            if let Some(text) = typed_text(form) {
                text.pop();
            }
        }
        _ => return,
    }
    form.error = None;
}

fn toggles(form: &TriggerForm) -> bool {
    match row(form) {
        Row::Param(i) => form
            .fields
            .as_ref()
            .is_some_and(|f| f[i].kind == FieldKind::Bool),
        _ => false,
    }
}

/// The trigger the form describes, or the first thing wrong with it.
fn built(model: &Model, form: &TriggerForm) -> Result<Trigger, String> {
    let fields = form.fields.as_deref().unwrap_or_default();
    let conf = build_conf(fields, &form.other, !fields.is_empty())?;
    let logical_date = parse_logical_date(&form.logical_date, model.tz)?;
    let note = Some(form.note.trim().to_string()).filter(|n| !n.is_empty());
    Ok(Trigger {
        conf,
        logical_date,
        note,
    })
}

/// ⏎: a type error stays in the form; production shows the summary; elsewhere it sends.
fn submit(model: &mut Model) {
    let Some(Dialog::Trigger(form)) = &model.ui.dialog else {
        return;
    };
    let result = built(model, form);
    let Some(Dialog::Trigger(form)) = &mut model.ui.dialog else {
        return;
    };
    match result {
        Err(e) => form.error = Some(e),
        Ok(_) if form.production => {
            form.stage = TriggerStage::Summary;
            form.scroll = 0;
        }
        Ok(_) => send(model),
    }
}

fn send(model: &mut Model) {
    let Some(Dialog::Trigger(form)) = &model.ui.dialog else {
        return;
    };
    let trigger = match built(model, form) {
        Ok(t) => t,
        Err(e) => {
            if let Some(Dialog::Trigger(form)) = &mut model.ui.dialog {
                form.error = Some(e);
                form.stage = TriggerStage::Editing;
            }
            return;
        }
    };
    let Some(Dialog::Trigger(form)) = &mut model.ui.dialog else {
        return;
    };
    form.stage = TriggerStage::Sending;
    form.error = None;
    let instance = form.instance;
    let request = Request::Trigger {
        dag_id: form.dag_id.clone(),
        trigger,
    };
    if let Some(state) = model.instances.get_mut(instance) {
        state.write_in_flight = true;
    }
    model.send_to(instance, request);
}

/// Ctrl-E: the whole conf goes to a private temp file and the editor opens it.
fn edit_in_editor(model: &mut Model) {
    let Some(Dialog::Trigger(form)) = &model.ui.dialog else {
        return;
    };
    let fields = form.fields.as_deref().unwrap_or_default();
    let request = conf_json(fields, &form.other)
        .and_then(|json| edit_request(model, "conf-", ".json", &json, "the conf"));
    match request {
        Ok(r) => model.ui.terminal_requests.push(r),
        Err(e) => {
            if let Some(Dialog::Trigger(form)) = &mut model.ui.dialog {
                form.error = Some(e);
            }
        }
    }
}

/// The text of the conf file the editor wrote, or why there is none.
pub fn edited(model: &mut Model, text: Result<String, String>) {
    let Some(Dialog::Trigger(form)) = &mut model.ui.dialog else {
        return;
    };
    let Some(fields) = form.fields.as_mut() else {
        return;
    };
    form.error = text
        .and_then(|t| apply_json(fields, &mut form.other, &t))
        .err();
}

/// A paste while the form is open. Its text, control characters dropped, goes
/// into the focused field; it never submits. False when no form is open.
pub fn paste(model: &mut Model, text: &str) -> bool {
    let Some(Dialog::Trigger(form)) = &mut model.ui.dialog else {
        return false;
    };
    if form.stage == TriggerStage::Editing
        && form.fields.is_some()
        && let Some(field) = typed_text(form)
    {
        field.extend(text.chars().filter(|c| !c.is_control()));
    }
    true
}

/// A DAG's details arrived. A form still loading that DAG's params fills in.
pub fn details_arrived(model: &mut Model, instance: usize, details: &DagDetails) {
    if let Some(Dialog::Trigger(form)) = &mut model.ui.dialog
        && form.instance == instance
        && form.dag_id == details.dag.dag_id
        && form.fields.is_none()
    {
        form.fields = Some(fields_from_params(&details.params));
        form.focus = 0;
    }
}

/// A DAG's details failed to load. A form still loading that DAG's params says why.
pub fn details_failed(model: &mut Model, instance: usize, dag_id: &str, error: &ClientError) {
    if let Some(form) = open_form_for(model, instance, dag_id)
        && form.fields.is_none()
    {
        form.error = Some(format!(
            "Couldn't load the params: {}.",
            short_phrase(error)
        ));
    }
}

fn open_form_for<'m>(
    model: &'m mut Model,
    instance: usize,
    dag_id: &str,
) -> Option<&'m mut TriggerForm> {
    match &mut model.ui.dialog {
        Some(Dialog::Trigger(f)) if f.instance == instance && f.dag_id == dag_id => Some(f),
        _ => None,
    }
}

/// Airflow made the run. On the DAG's view the cursor goes to it when it loads.
pub fn triggered(model: &mut Model, instance: usize, dag_id: &str, run: DagRun) {
    if let Some(state) = model.instances.get_mut(instance) {
        state.write_in_flight = false;
    }
    if open_form_for(model, instance, dag_id).is_some() {
        model.ui.dialog = None;
    }
    let text = placed(model, instance, triggered_text(dag_id, &run.dag_run_id));
    model.ui.toasts.push(Toast::info(text));
    refresh(model, instance, dag_id);
    let open = instance == model.selected
        && matches!(model.nav.base(), Screen::DagDetails { dag_id: d, .. } if d == dag_id);
    if open {
        model.ui.pending_run = Some((dag_id.to_string(), run.dag_run_id));
    }
}

/// A trigger failed. Airflow's 400 or 409 shows in the form when it is still
/// open; anything else closes it and toasts. It never sets the banner or `stale`.
pub fn trigger_failed(
    model: &mut Model,
    instance: usize,
    request: &RequestKey,
    error: &ClientError,
) {
    let RequestKey::Trigger { dag_id, .. } = request else {
        return;
    };
    if let Some(state) = model.instances.get_mut(instance) {
        state.write_in_flight = false;
    }
    if shown_in_form(Action::Trigger, error) {
        let detail = airflow_detail(error).unwrap_or_else(|| short_phrase(error));
        if let Some(form) = open_form_for(model, instance, dag_id) {
            form.stage = TriggerStage::Editing;
            form.error = Some(detail);
            record_write_failure(model, instance, request, error);
        } else {
            let text = placed(
                model,
                instance,
                format!("Couldn't trigger {dag_id}: {detail}."),
            );
            note_write_failure(model, instance, request, error, text);
        }
        return;
    }
    if open_form_for(model, instance, dag_id).is_some() {
        model.ui.dialog = None;
    }
    let text = placed(
        model,
        instance,
        failure_text(Action::Trigger, dag_id, error),
    );
    note_write_failure(model, instance, request, error, text);
    if refresh_after(error) {
        refresh(model, instance, dag_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::airflow::client::{ClientError, Trigger};
    use crate::airflow::types::{DagDetails, DagRun};
    use crate::handlers::actions::tests::{
        details_asked, feed, info, model, model_with, refreshes, select_row, toasts,
    };
    use crate::logic::banner::short_phrase;
    use crate::logic::dag_list::ListRow;
    use crate::model::ui::{TriggerForm, TriggerStage};
    use crate::model::{Dialog, InstanceStatus, Model, TerminalRequest, ToastKind, WorkerCommand};
    use crate::services::instance::{Request, RequestKey, ResponseBody};
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
    use serde_json::{Value, json};

    fn key(m: &mut Model, code: KeyCode) {
        trigger_key(m, KeyEvent::new(code, KeyModifiers::NONE));
    }

    fn ctrl(m: &mut Model, c: char) {
        trigger_key(m, KeyEvent::new(KeyCode::Char(c), KeyModifiers::CONTROL));
    }

    fn typed(m: &mut Model, text: &str) {
        for c in text.chars() {
            key(m, KeyCode::Char(c));
        }
    }

    fn erase(m: &mut Model, n: usize) {
        for _ in 0..n {
            key(m, KeyCode::Backspace);
        }
    }

    fn down(m: &mut Model, n: usize) {
        for _ in 0..n {
            key(m, KeyCode::Down);
        }
    }

    fn params_details(dag_id: &str, params: Value) -> DagDetails {
        serde_json::from_value(json!({
            "dag_id": dag_id, "is_paused": false, "fileloc": format!("/{dag_id}.py"),
            "file_token": "t", "params": params,
        }))
        .unwrap()
    }

    fn fixture_params() -> Value {
        let v: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/v1/dag_details_manual_with_params.json"
        ))
        .unwrap();
        v["params"].clone()
    }

    fn with_params(m: &mut Model, instance: usize, dag_id: &str, params: Value) {
        m.instances[instance]
            .details
            .entry(dag_id.into())
            .or_default()
            .details = Some(params_details(dag_id, params));
    }

    /// `demo` selected, the cursor on DAG `a`, whose details carry the fixture params.
    fn ready(production: bool) -> Model {
        let mut m = model_with(production, false);
        with_params(&mut m, 0, "a", fixture_params());
        m
    }

    fn form(m: &Model) -> &TriggerForm {
        match &m.ui.dialog {
            Some(Dialog::Trigger(f)) => f,
            other => panic!("no trigger form: {other:?}"),
        }
    }

    fn field_text(m: &Model, name: &str) -> String {
        let f = form(m).fields.as_ref().unwrap();
        f.iter().find(|p| p.name == name).unwrap().text.clone()
    }

    /// Every `Trigger` in the outbox: `(instance, dag id, trigger)`.
    fn sent(m: &Model) -> Vec<(usize, String, Trigger)> {
        m.outbox
            .iter()
            .filter_map(|c| match c {
                WorkerCommand::Send {
                    instance,
                    request: Request::Trigger { dag_id, trigger },
                } => Some((*instance, dag_id.clone(), trigger.clone())),
                _ => None,
            })
            .collect()
    }

    fn a_run(dag_id: &str, run_id: &str) -> DagRun {
        serde_json::from_value(json!({
            "dag_id": dag_id, "dag_run_id": run_id, "state": "queued", "run_type": "manual",
        }))
        .unwrap()
    }

    fn http(status: u16, body: &str) -> ClientError {
        ClientError::Http {
            status,
            body: body.into(),
        }
    }

    /// `t` then ⏎ on DAG `a` of a plain `demo`, the outbox emptied after.
    fn trigger_a_sent() -> Model {
        let mut m = ready(false);
        open_trigger(&mut m);
        key(&mut m, KeyCode::Enter);
        assert_eq!(sent(&m).len(), 1);
        m.outbox.clear();
        m
    }

    fn trigger_key_of(dag_id: &str) -> RequestKey {
        RequestKey::Trigger {
            dag_id: dag_id.into(),
            body: String::new(),
        }
    }

    #[test]
    fn t_opens_a_form_from_the_params() {
        let mut m = ready(false);
        open_trigger(&mut m);
        let f = form(&m);
        assert_eq!(
            (f.instance, f.instance_name.as_str(), f.dag_id.as_str()),
            (0, "demo", "a")
        );
        assert!(!f.paused && !f.production);
        let names: Vec<&str> = f
            .fields
            .as_ref()
            .unwrap()
            .iter()
            .map(|p| p.name.as_str())
            .collect();
        assert_eq!(
            names,
            ["batch_size", "customer", "dry_run", "mode", "ratio"]
        );
        assert_eq!((f.focus, f.other.as_str()), (0, "{}"));
        assert_eq!((f.stage, &f.error), (TriggerStage::Editing, &None));
        assert!(details_asked(&m).is_empty());
    }

    #[test]
    fn t_with_params_not_loaded_shows_loading_and_asks_for_details() {
        let mut m = model();
        open_trigger(&mut m);
        assert_eq!(form(&m).fields, None);
        assert_eq!(details_asked(&m), [(0, "a".to_string())]);
        key(&mut m, KeyCode::Enter);
        assert!(sent(&m).is_empty());
        assert_eq!(form(&m).stage, TriggerStage::Editing);
    }

    #[test]
    fn t_runs_the_same_checks_as_p() {
        let mut m = model_with(false, true);
        open_trigger(&mut m);
        assert_eq!(m.ui.dialog, None);
        assert_eq!(toasts(&m), info("This instance is read-only."));

        let mut m = model();
        m.instances[0].status = InstanceStatus::Failed("no".into());
        open_trigger(&mut m);
        assert_eq!(
            toasts(&m),
            info("Not connected to demo. Press r to check again.")
        );

        let mut m = model();
        m.instances[0].write_in_flight = true;
        open_trigger(&mut m);
        assert_eq!(
            toasts(&m),
            info("Still waiting on the last change to demo.")
        );

        let mut m = model();
        m.instances[0].import_errors = vec![
            serde_json::from_value(json!({
                "filename": "/d/dags/broken.py", "stack_trace": "Boom", "timestamp": null,
            }))
            .unwrap(),
        ];
        m.sync_list_selection();
        select_row(&mut m, |r| matches!(r, ListRow::BrokenFile { .. }));
        open_trigger(&mut m);
        assert_eq!(m.ui.dialog, None);
        assert_eq!(toasts(&m), info("This row is a broken file, not a DAG."));
    }

    #[test]
    fn typing_toggling_and_choosing_edit_the_focused_field() {
        let mut m = ready(false);
        open_trigger(&mut m);
        erase(&mut m, 3);
        typed(&mut m, "250");
        assert_eq!(field_text(&m, "batch_size"), "250");
        down(&mut m, 1);
        typed(&mut m, "x");
        assert_eq!(field_text(&m, "customer"), "acmex");
        ctrl(&mut m, 'u');
        assert_eq!(field_text(&m, "customer"), "");
        down(&mut m, 1);
        key(&mut m, KeyCode::Char(' '));
        let dry = form(&m).fields.as_ref().unwrap()[2].on;
        assert!(!dry);
        down(&mut m, 1);
        key(&mut m, KeyCode::Right);
        assert_eq!(field_text(&m, "mode"), "full");
        key(&mut m, KeyCode::Left);
        key(&mut m, KeyCode::Left);
        assert_eq!(field_text(&m, "mode"), "audit");
    }

    #[test]
    fn a_choice_with_no_default_starts_empty_and_arrows_pick() {
        let mut m = model();
        with_params(
            &mut m,
            0,
            "a",
            json!({"pick": {"value": null, "schema": {"type": "string", "enum": ["x", "y", "z"]}}}),
        );
        open_trigger(&mut m);
        assert_eq!(field_text(&m, "pick"), "");
        key(&mut m, KeyCode::Right);
        assert_eq!(field_text(&m, "pick"), "x");
        let mut m2 = model();
        with_params(
            &mut m2,
            0,
            "a",
            json!({"pick": {"value": null, "schema": {"type": "string", "enum": ["x", "y", "z"]}}}),
        );
        open_trigger(&mut m2);
        key(&mut m2, KeyCode::Left);
        assert_eq!(field_text(&m2, "pick"), "z");
    }

    #[test]
    fn a_json_field_takes_no_typing() {
        let mut m = model();
        with_params(
            &mut m,
            0,
            "a",
            json!({"list": {"value": [1, 2], "schema": {}}}),
        );
        open_trigger(&mut m);
        typed(&mut m, "x");
        key(&mut m, KeyCode::Backspace);
        assert_eq!(field_text(&m, "list"), "[1,2]");
    }

    #[test]
    fn a_list_field_takes_typing() {
        let mut m = model();
        with_params(
            &mut m,
            0,
            "a",
            json!({"isos": {"value": ["PJM"], "schema": {"type": "array", "items": {"type": "string"}}}}),
        );
        open_trigger(&mut m);
        typed(&mut m, ", MISO");
        assert_eq!(field_text(&m, "isos"), "PJM, MISO");
    }

    #[test]
    fn enter_on_a_plain_instance_sends_the_whole_conf() {
        let mut m = ready(false);
        open_trigger(&mut m);
        down(&mut m, 5);
        erase(&mut m, 2);
        typed(&mut m, r#"{"extra_key": "e2e"}"#);
        key(&mut m, KeyCode::Enter);
        let expected = Trigger {
            conf: json!({
                "batch_size": 100, "customer": "acme", "dry_run": true,
                "mode": "fast", "ratio": 0.5, "extra_key": "e2e"
            })
            .as_object()
            .unwrap()
            .clone(),
            logical_date: None,
            note: None,
        };
        assert_eq!(sent(&m), [(0, "a".to_string(), expected)]);
        assert_eq!(form(&m).stage, TriggerStage::Sending);
        assert!(m.instances[0].write_in_flight);
    }

    #[test]
    fn a_type_error_stays_in_the_form() {
        let mut m = ready(false);
        open_trigger(&mut m);
        erase(&mut m, 3);
        typed(&mut m, "1.5");
        key(&mut m, KeyCode::Enter);
        assert_eq!(
            form(&m).error.as_deref(),
            Some("batch_size must be a whole number.")
        );
        assert_eq!(form(&m).stage, TriggerStage::Editing);
        erase(&mut m, 3);
        typed(&mut m, "2");
        down(&mut m, 6);
        typed(&mut m, "tomorrow");
        key(&mut m, KeyCode::Enter);
        assert_eq!(
            form(&m).error.as_deref(),
            Some("Logical date must look like 2026-12-01 06:00.")
        );
        assert!(sent(&m).is_empty());
    }

    #[test]
    fn production_shows_a_summary_and_only_plain_y_sends() {
        let mut m = ready(true);
        open_trigger(&mut m);
        erase(&mut m, 3);
        typed(&mut m, "250");
        key(&mut m, KeyCode::Enter);
        assert_eq!(form(&m).stage, TriggerStage::Summary);
        for back in [
            KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE),
            KeyEvent::new(KeyCode::Char('y'), KeyModifiers::ALT),
            KeyEvent::new(KeyCode::Char('n'), KeyModifiers::NONE),
        ] {
            trigger_key(&mut m, back);
            assert_eq!(form(&m).stage, TriggerStage::Editing, "{back:?}");
            assert_eq!(field_text(&m, "batch_size"), "250", "edits kept");
            key(&mut m, KeyCode::Enter);
            assert_eq!(form(&m).stage, TriggerStage::Summary);
        }
        assert!(sent(&m).is_empty());
        key(&mut m, KeyCode::Char('y'));
        assert_eq!(sent(&m).len(), 1);
        assert_eq!(sent(&m)[0].2.conf["batch_size"], json!(250));
        assert_eq!(form(&m).stage, TriggerStage::Sending);
    }

    #[test]
    fn a_wrong_key_on_the_production_summary_says_only_y_confirms() {
        use crate::handlers::actions::tests::says;
        use crate::logic::actions::PRODUCTION_BACK;
        let mut m = ready(true);
        open_trigger(&mut m);
        key(&mut m, KeyCode::Enter);
        assert_eq!(form(&m).stage, TriggerStage::Summary);
        key(&mut m, KeyCode::Enter);
        assert_eq!(form(&m).stage, TriggerStage::Editing);
        assert!(says(&m, PRODUCTION_BACK));
        let mut m = ready(true);
        open_trigger(&mut m);
        key(&mut m, KeyCode::Enter);
        key(&mut m, KeyCode::Esc);
        assert!(!says(&m, PRODUCTION_BACK), "Esc is a plain way back");
    }

    #[test]
    fn the_production_summary_scrolls_with_the_arrows() {
        let mut m = ready(true);
        open_trigger(&mut m);
        key(&mut m, KeyCode::Enter);
        assert_eq!(form(&m).stage, TriggerStage::Summary);
        key(&mut m, KeyCode::Down);
        key(&mut m, KeyCode::Down);
        assert_eq!(
            (form(&m).stage, form(&m).scroll),
            (TriggerStage::Summary, 2)
        );
        key(&mut m, KeyCode::Up);
        assert_eq!(form(&m).scroll, 1);
        assert!(sent(&m).is_empty());
        key(&mut m, KeyCode::Char('n'));
        assert_eq!(form(&m).stage, TriggerStage::Editing);
        key(&mut m, KeyCode::Enter);
        assert_eq!(form(&m).scroll, 0, "a new summary starts at the top");
    }

    #[test]
    fn details_arriving_fill_only_the_matching_form() {
        let mut m = model();
        open_trigger(&mut m);
        let arrive = |m: &mut Model, instance: usize, dag_id: &str| {
            feed(
                m,
                instance,
                ResponseBody::DagDetails {
                    details: Box::new(params_details(dag_id, fixture_params())),
                    tasks: vec![],
                },
            )
        };
        arrive(&mut m, 1, "a");
        assert_eq!(form(&m).fields, None, "another instance");
        arrive(&mut m, 0, "p");
        assert_eq!(form(&m).fields, None, "another DAG");
        arrive(&mut m, 0, "a");
        assert_eq!(field_text(&m, "batch_size"), "100");
        assert_eq!(form(&m).focus, 0);
        erase(&mut m, 3);
        typed(&mut m, "7");
        arrive(&mut m, 0, "a");
        assert_eq!(field_text(&m, "batch_size"), "7", "edits stay");
    }

    #[test]
    fn params_that_fail_to_load_say_why() {
        let mut m = model();
        open_trigger(&mut m);
        feed(
            &mut m,
            1,
            ResponseBody::Error {
                request: RequestKey::DagDetails("a".into()),
                error: ClientError::Forbidden,
            },
        );
        assert_eq!(form(&m).error, None, "another instance");
        feed(
            &mut m,
            0,
            ResponseBody::Error {
                request: RequestKey::DagDetails("a".into()),
                error: ClientError::Forbidden,
            },
        );
        assert_eq!(
            form(&m).error,
            Some(format!(
                "Couldn't load the params: {}.",
                short_phrase(&ClientError::Forbidden)
            ))
        );
        assert_eq!(form(&m).fields, None);
    }

    #[test]
    fn a_paste_goes_into_the_focused_field_and_never_submits() {
        let mut m = model();
        assert!(!paste(&mut m, "x"), "no form, not ours");
        let mut m = ready(false);
        open_trigger(&mut m);
        down(&mut m, 1);
        assert!(paste(&mut m, "zed\n"));
        assert_eq!(field_text(&m, "customer"), "acmezed");
        assert!(sent(&m).is_empty());
        assert_eq!(form(&m).stage, TriggerStage::Editing);
    }

    #[test]
    fn ctrl_e_writes_the_conf_and_asks_for_the_editor() {
        let dir = tempfile::tempdir().unwrap();
        let mut m = ready(false);
        m.cache_dir = dir.path().to_path_buf();
        m.editor = Some("nvim".into());
        open_trigger(&mut m);
        ctrl(&mut m, 'e');
        let Some(TerminalRequest::EditFile {
            path,
            program,
            args,
        }) = m.ui.terminal_requests.last()
        else {
            panic!("no edit request: {:?}", m.ui.terminal_requests)
        };
        assert_eq!(program, "nvim");
        assert_eq!(args, &vec![path.to_string_lossy().into_owned()]);
        let written: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        assert_eq!(written["batch_size"], json!(100));
        assert!(path.to_string_lossy().ends_with(".json"));
    }

    #[test]
    fn edited_applies_or_shows_the_error() {
        let mut m = ready(false);
        open_trigger(&mut m);
        edited(&mut m, Ok(r#"{"batch_size": 9, "x": 1}"#.into()));
        assert_eq!(field_text(&m, "batch_size"), "9");
        assert_eq!(form(&m).other, r#"{"x":1}"#);
        assert_eq!(form(&m).error, None);
        let unchanged =
            crate::logic::trigger::conf_json(form(&m).fields.as_ref().unwrap(), &form(&m).other)
                .unwrap();
        edited(&mut m, Ok(unchanged));
        assert_eq!(field_text(&m, "batch_size"), "9");
        for bad in ["{bad", ""] {
            edited(&mut m, Ok(bad.into()));
            let err = form(&m).error.clone().unwrap();
            assert!(err.starts_with("The edited conf isn't valid JSON"), "{err}");
            assert_eq!(field_text(&m, "batch_size"), "9");
        }
        edited(
            &mut m,
            Err("vim exited with an error. The conf is unchanged.".into()),
        );
        assert_eq!(
            form(&m).error.as_deref(),
            Some("vim exited with an error. The conf is unchanged.")
        );
    }

    #[test]
    fn triggered_toasts_refreshes_and_moves_the_dag_view_cursor() {
        let mut m = ready(false);
        m.open_details("a".into());
        open_trigger(&mut m);
        key(&mut m, KeyCode::Enter);
        m.outbox.clear();
        feed(
            &mut m,
            0,
            ResponseBody::Triggered {
                dag_id: "a".into(),
                run: Box::new(a_run("a", "manual__1")),
            },
        );
        assert_eq!(m.ui.dialog, None);
        assert!(!m.instances[0].write_in_flight);
        assert_eq!(toasts(&m), info("Triggered a. Run manual__1."));
        assert!(refreshes(&m).contains(&0));
        assert_eq!(
            m.ui.pending_run,
            Some(("a".to_string(), "manual__1".to_string()))
        );

        let mut m = trigger_a_sent();
        feed(
            &mut m,
            0,
            ResponseBody::Triggered {
                dag_id: "a".into(),
                run: Box::new(a_run("a", "manual__2")),
            },
        );
        assert_eq!(m.ui.pending_run, None, "the list's cursor stays");
    }

    #[test]
    fn a_400_shows_airflows_detail_in_the_form_without_a_toast() {
        let detail = "Invalid input for param batch_size: 0 is less than the minimum of 1";
        let body = json!({"detail": detail, "status": 400, "title": "Bad Request", "type": "x"})
            .to_string();
        let mut m = trigger_a_sent();
        feed(
            &mut m,
            0,
            ResponseBody::Error {
                request: trigger_key_of("a"),
                error: http(400, &body),
            },
        );
        assert_eq!(form(&m).stage, TriggerStage::Editing);
        assert_eq!(form(&m).error.as_deref(), Some(detail));
        assert!(toasts(&m).is_empty());
        assert!(!m.instances[0].write_in_flight);
        assert_eq!(m.errors.entries().len(), 1);

        let mut m = trigger_a_sent();
        key(&mut m, KeyCode::Esc);
        feed(
            &mut m,
            0,
            ResponseBody::Error {
                request: trigger_key_of("a"),
                error: http(400, &body),
            },
        );
        assert_eq!(
            toasts(&m),
            vec![(format!("Couldn't trigger a: {detail}."), ToastKind::Error)]
        );
    }

    #[test]
    fn a_504_says_the_trigger_may_have_happened_and_refreshes() {
        let mut m = trigger_a_sent();
        feed(
            &mut m,
            0,
            ResponseBody::Error {
                request: trigger_key_of("a"),
                error: http(504, ""),
            },
        );
        assert_eq!(m.ui.dialog, None);
        assert_eq!(
            toasts(&m),
            vec![(
                "Airflow did not answer. The trigger may or may not have happened. airbud will refresh to check."
                    .to_string(),
                ToastKind::Error
            )]
        );
        assert!(refreshes(&m).contains(&0));
    }

    #[test]
    fn the_instance_name_goes_before_the_colon() {
        let mut m = trigger_a_sent();
        m.selected = 1;
        feed(
            &mut m,
            0,
            ResponseBody::Error {
                request: trigger_key_of("a"),
                error: ClientError::Unauthorized,
            },
        );
        let expected = format!(
            "Couldn't trigger a on demo: {}.",
            short_phrase(&ClientError::Unauthorized)
        );
        assert_eq!(toasts(&m), vec![(expected, ToastKind::Error)]);
    }
}
