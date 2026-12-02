//! The variable dialogs and Airflow's answers to the writes they send. `a`
//! opens the edit dialog empty, `e` opens it with Airflow's copy of the
//! selected variable, and its review sends the add or the save. `d` opens the
//! delete dialog.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

use crate::airflow::client::ClientError;
use crate::airflow::types::Variable;
use crate::handlers::actions::{placed, write_instance};
use crate::handlers::errors::{note_named_write_failure, note_write_failure, record_write_failure};
use crate::handlers::log::editor_command;
use crate::handlers::varconn::shown_variable;
use crate::logic::actions::{
    Action, airflow_detail, failure_text, refresh_after, shown_in_form, stop_text, success_text,
    write_action,
};
use crate::logic::banner::short_phrase;
use crate::logic::errors::variable_write;
use crate::logic::secrets::should_hide;
use crate::logic::text_box::TextBox;
use crate::logic::varconn::one_line;
use crate::logic::variable_edit::{check_key, edit, from_editor};
use crate::model::ui::{EditStage, VariableDelete, VariableDialog, VariableField};
use crate::model::{Dialog, Model, TerminalRequest, Toast};
use crate::services::instance::{Request, RequestKey, Stop, VariableWrite};

const SLASH: &str = "airbud can't change a key with / in it. Use W.";

/// An edit opens with a stand-in for `opened` and waits for Airflow's copy.
fn new_dialog(model: &Model, instance: usize, opened: Option<Variable>) -> VariableDialog {
    let state = &model.instances[instance];
    let key = opened.as_ref().map_or("", |v| v.key.as_str());
    VariableDialog {
        instance,
        instance_name: state.name.clone(),
        production: state.production,
        key: TextBox::one_line(key),
        value: TextBox::multi_line(""),
        description: TextBox::one_line(""),
        focus: if opened.is_some() {
            VariableField::Value
        } else {
            VariableField::Key
        },
        loading: opened.is_some(),
        opened,
        revealed: false,
        editor_warned: false,
        stage: EditStage::Editing,
        error: None,
        scroll: 0,
    }
}

/// `a` on the Variables screen.
pub fn open_add(model: &mut Model) {
    let Some(instance) = write_instance(model) else {
        return;
    };
    model.ui.dialog = Some(Dialog::VariableEdit(new_dialog(model, instance, None)));
}

/// `e` on the Variables screen. The dialog opens at once and fills in when
/// Airflow's copy arrives.
pub fn open_edit(model: &mut Model) {
    let Some(instance) = write_instance(model) else {
        return;
    };
    let Some(key) = shown_variable(model).map(|v| v.key.clone()) else {
        return;
    };
    if key.contains('/') {
        model.ui.toasts.push(Toast::info(SLASH));
        return;
    }
    let stand_in = Variable {
        key: key.clone(),
        value: None,
        description: None,
    };
    let dialog = new_dialog(model, instance, Some(stand_in));
    model.ui.dialog = Some(Dialog::VariableEdit(dialog));
    model.send_fresh(instance, Request::LoadVariable(key));
}

fn loading_dialog<'m>(
    model: &'m mut Model,
    instance: usize,
    key: &str,
) -> Option<&'m mut VariableDialog> {
    match &mut model.ui.dialog {
        Some(Dialog::VariableEdit(d))
            if d.instance == instance
                && d.loading
                && d.opened.as_ref().is_some_and(|o| o.key == key) =>
        {
            Some(d)
        }
        _ => None,
    }
}

/// Airflow's copy of a variable arrived. A null value or description counts as empty.
pub fn loaded(model: &mut Model, instance: usize, variable: Variable) {
    let Some(d) = loading_dialog(model, instance, &variable.key) else {
        return;
    };
    d.value = TextBox::multi_line(variable.value.as_deref().unwrap_or(""));
    d.description = TextBox::one_line(variable.description.as_deref().unwrap_or(""));
    d.opened = Some(variable);
    d.loading = false;
}

/// The read behind `e` failed. A dialog still waiting for it closes.
pub fn load_failed(model: &mut Model, instance: usize, key: &str, error: &ClientError) {
    if loading_dialog(model, instance, key).is_none() {
        return;
    }
    model.ui.dialog = None;
    let name = one_line(key);
    let text = match error {
        ClientError::NotFound => format!("{name} no longer exists."),
        _ => format!("Couldn't load {name}: {}.", short_phrase(error)),
    };
    model.ui.toasts.push(Toast::error(text));
    reload(model, instance);
}

/// `d` on the Variables screen. The dialog shows the variable as the screen
/// has it, and the delete stops if Airflow's copy differs.
pub fn open_delete(model: &mut Model) {
    let Some(instance) = write_instance(model) else {
        return;
    };
    let Some(opened) = shown_variable(model).cloned() else {
        return;
    };
    if opened.key.contains('/') {
        model.ui.toasts.push(Toast::info(SLASH));
        return;
    }
    let state = &model.instances[instance];
    let dialog = VariableDelete {
        instance,
        instance_name: state.name.clone(),
        production: state.production,
        opened,
        revealed: false,
        sending: false,
    };
    model.ui.dialog = Some(Dialog::VariableDelete(dialog));
}

/// A key while the delete dialog is open. While sending only Esc works.
/// Ctrl-R shows or hides the value. Only a key with no modifier confirms: on
/// production that is `y` and any other key cancels; elsewhere it is `y` or
/// ⏎, Esc cancels and other keys do nothing.
pub fn delete_key(model: &mut Model, key: KeyEvent) {
    let Some(Dialog::VariableDelete(d)) = &mut model.ui.dialog else {
        return;
    };
    if d.sending {
        if key.code == KeyCode::Esc {
            model.ui.dialog = None;
        }
        return;
    }
    if key.code == KeyCode::Char('r') && key.modifiers.contains(KeyModifiers::CONTROL) {
        d.revealed = !d.revealed;
        return;
    }
    let confirms = key.modifiers.is_empty()
        && match key.code {
            KeyCode::Char('y') => true,
            KeyCode::Enter => !d.production,
            _ => false,
        };
    if !confirms {
        if d.production || key.code == KeyCode::Esc {
            model.ui.dialog = None;
        }
        return;
    }
    d.sending = true;
    let instance = d.instance;
    let request = Request::DeleteVariable {
        opened: d.opened.clone(),
    };
    if let Some(state) = model.instances.get_mut(instance) {
        state.write_in_flight = true;
    }
    model.send_to(instance, request);
}

/// Airflow made the change. The list reloads, and after an add or a save its
/// cursor goes to the key.
pub fn written(model: &mut Model, instance: usize, key: &str, write: VariableWrite) {
    end_write(model, instance);
    if sent_this(model, instance, key) {
        model.ui.dialog = None;
    }
    let action = match write {
        VariableWrite::Added => Action::AddVariable,
        VariableWrite::Saved => Action::EditVariable,
        VariableWrite::Deleted => Action::DeleteVariable,
    };
    let text = placed(model, instance, success_text(action, &one_line(key)));
    model.ui.toasts.push(Toast::info(text));
    if write != VariableWrite::Deleted && instance == model.selected {
        model.varconn.select_key = Some(key.to_string());
    }
    reload(model, instance);
}

/// The read before the write stopped it, so nothing was sent. An add whose
/// key exists goes back to its form; anything else closes the dialog, toasts
/// and reloads.
pub fn stopped(model: &mut Model, instance: usize, key: &str, write: VariableWrite, stop: Stop) {
    end_write(model, instance);
    let open = sent_this(model, instance, key);
    let text = stop_text(&one_line(key), write, &stop);
    if stop == Stop::Exists {
        if open && let Some(Dialog::VariableEdit(d)) = &mut model.ui.dialog {
            d.stage = EditStage::Editing;
            d.error = Some(text);
        } else {
            let text = placed(model, instance, text);
            model.ui.toasts.push(Toast::error(text));
        }
        return;
    }
    if open {
        model.ui.dialog = None;
    }
    let text = placed(model, instance, text);
    match &stop {
        Stop::CheckFailed(error) => {
            note_named_write_failure(model, instance, variable_write(write, key), error, text);
        }
        _ => model.ui.toasts.push(Toast::error(text)),
    }
    reload(model, instance);
}

/// A variable write failed. Airflow's 400 or 409 on an add or a save shows
/// in the form when it is still open; anything else closes the dialog and
/// toasts. It never sets the banner or `stale`.
pub fn write_failed(model: &mut Model, instance: usize, request: &RequestKey, error: &ClientError) {
    let Some((action, key)) = write_action(request).filter(|(a, _)| a.is_variable()) else {
        return;
    };
    end_write(model, instance);
    let open = sent_this(model, instance, key);
    let name = one_line(key);
    if shown_in_form(action, error) {
        let detail = airflow_detail(error).unwrap_or_else(|| short_phrase(error));
        let form = match &mut model.ui.dialog {
            Some(Dialog::VariableEdit(d)) if open => Some(d),
            _ => None,
        };
        if let Some(d) = form {
            d.stage = EditStage::Editing;
            d.error = Some(detail);
            record_write_failure(model, instance, request, error);
        } else {
            let text = format!("Couldn't {} {name}: {detail}.", action.noun());
            let text = placed(model, instance, text);
            note_write_failure(model, instance, request, error, text);
        }
        return;
    }
    if open {
        model.ui.dialog = None;
    }
    let text = placed(model, instance, failure_text(action, &name, error));
    note_write_failure(model, instance, request, error, text);
    if refresh_after(error) {
        reload(model, instance);
    }
}

fn end_write(model: &mut Model, instance: usize) {
    if let Some(state) = model.instances.get_mut(instance) {
        state.write_in_flight = false;
    }
}

/// True when the open dialog sent this write. Only one write per instance is
/// in flight, so the instance and key name it.
fn sent_this(model: &Model, instance: usize, key: &str) -> bool {
    match &model.ui.dialog {
        Some(Dialog::VariableEdit(d)) => {
            d.instance == instance && d.stage == EditStage::Sending && d.key.text() == key
        }
        Some(Dialog::VariableDelete(d)) => {
            d.instance == instance && d.sending && d.opened.key == key
        }
        _ => false,
    }
}

/// Only the selected instance's variables are held, so only its list reloads.
/// The ask is fresh, so a list read before the write landed is not the last.
fn reload(model: &mut Model, instance: usize) {
    if instance == model.selected {
        model.send_fresh(instance, Request::LoadVariables);
    }
}

/// A key while the dialog is open. While sending only Esc works. In the
/// production review only `y` with no modifier sends, and any other key goes
/// back to the form with the edits kept.
pub fn variable_key(model: &mut Model, key: KeyEvent) {
    let Some(Dialog::VariableEdit(d)) = &mut model.ui.dialog else {
        return;
    };
    match d.stage {
        EditStage::Sending => {
            if key.code == KeyCode::Esc {
                model.ui.dialog = None;
            }
        }
        EditStage::Review => review_key(model, key),
        EditStage::Editing => editing_key(model, key),
    }
}

fn review_key(model: &mut Model, key: KeyEvent) {
    let Some(Dialog::VariableEdit(d)) = &mut model.ui.dialog else {
        return;
    };
    let plain = key.modifiers.is_empty();
    match key.code {
        KeyCode::Char('r') if key.modifiers.contains(KeyModifiers::CONTROL) => {
            d.revealed = !d.revealed;
        }
        KeyCode::Down => d.scroll += 1,
        KeyCode::PageDown => d.scroll += 10,
        KeyCode::Up => d.scroll = d.scroll.saturating_sub(1),
        KeyCode::PageUp => d.scroll = d.scroll.saturating_sub(10),
        KeyCode::Char('y') if plain => send(model),
        KeyCode::Enter if plain && !d.production => send(model),
        KeyCode::Esc => d.stage = EditStage::Editing,
        _ if d.production => d.stage = EditStage::Editing,
        _ => {}
    }
}

fn editing_key(model: &mut Model, key: KeyEvent) {
    let Some(Dialog::VariableEdit(d)) = &mut model.ui.dialog else {
        return;
    };
    if key.code == KeyCode::Esc {
        model.ui.dialog = None;
        return;
    }
    if d.loading {
        return;
    }
    let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
    let alt = key.modifiers.contains(KeyModifiers::ALT);
    match key.code {
        KeyCode::Char('s') if ctrl => return open_review(model),
        KeyCode::Char('e') if ctrl => return edit_in_editor(model),
        KeyCode::Char('r') if ctrl => d.revealed = !d.revealed,
        KeyCode::Char('u') if ctrl => edit_box(d, TextBox::clear),
        KeyCode::Tab => step_focus(d, true),
        KeyCode::BackTab => step_focus(d, false),
        KeyCode::Enter if key.modifiers.is_empty() => {
            if !focused(d).is_multi_line() {
                return open_review(model);
            }
            edit_box(d, |b| {
                b.newline();
            });
        }
        KeyCode::Char(c) if !ctrl && !alt => edit_box(d, |b| b.insert(c)),
        KeyCode::Backspace => edit_box(d, TextBox::backspace),
        KeyCode::Delete => edit_box(d, TextBox::delete),
        KeyCode::Left => edit_box(d, TextBox::left),
        KeyCode::Right => edit_box(d, TextBox::right),
        KeyCode::Up => edit_box(d, TextBox::up),
        KeyCode::Down => edit_box(d, TextBox::down),
        KeyCode::Home => edit_box(d, TextBox::home),
        KeyCode::End => edit_box(d, TextBox::end),
        _ => return,
    }
    d.error = None;
}

/// Ctrl-E. The value goes to a private file and the editor opens on it. A
/// secret-looking key gets a warning, since the editor may keep its own copy.
fn edit_in_editor(model: &mut Model) {
    let Some(Dialog::VariableEdit(d)) = &mut model.ui.dialog else {
        return;
    };
    let warn = should_hide(&d.key.text());
    let text = d.value.text();
    let request = crate::files::write_private(&model.cache_dir, "value-", ".txt", &text)
        .map_err(|e| format!("Couldn't write the value for the editor: {e}."))
        .and_then(|path| {
            editor_command(
                model.editor.as_deref(),
                std::env::var("VISUAL").ok().as_deref(),
                std::env::var("EDITOR").ok().as_deref(),
                None,
                &path,
            )
            .map(|(program, args)| TerminalRequest::EditFile {
                path: path.clone(),
                program,
                args,
            })
            .ok_or_else(|| {
                let _ = std::fs::remove_file(&path);
                "Couldn't read the editor setting.".to_string()
            })
        });
    match request {
        Ok(r) => {
            d.editor_warned = warn;
            d.error = None;
            model.ui.terminal_requests.push(r);
        }
        Err(e) => d.error = Some(e),
    }
}

/// The editor closed on the value's file.
pub fn edited(model: &mut Model, text: Result<String, String>) {
    let Some(Dialog::VariableEdit(d)) = &mut model.ui.dialog else {
        return;
    };
    match text {
        Ok(after) => {
            let value = from_editor(&d.value.text(), &after);
            d.value.set_text(&value);
            d.error = None;
        }
        Err(e) => d.error = Some(e),
    }
}

/// A paste while a variable dialog is open. It goes into the focused box of
/// the form and is dropped everywhere else, so it can't answer a prompt.
/// False when no variable dialog is open.
pub fn paste(model: &mut Model, text: &str) -> bool {
    match &mut model.ui.dialog {
        Some(Dialog::VariableDelete(_)) => true,
        Some(Dialog::VariableEdit(d)) => {
            if d.stage == EditStage::Editing && !d.loading {
                d.error = None;
                edit_box(d, |b| b.paste(text));
            }
            true
        }
        _ => false,
    }
}

fn focused(d: &VariableDialog) -> &TextBox {
    match d.focus {
        VariableField::Key => &d.key,
        VariableField::Value => &d.value,
        VariableField::Description => &d.description,
    }
}

/// Runs `f` on the focused box, unless it is a hidden value or the fixed key of an edit.
fn edit_box(d: &mut VariableDialog, f: impl FnOnce(&mut TextBox)) {
    let hidden = d.hidden();
    let fixed = d.opened.is_some();
    match d.focus {
        VariableField::Key if !fixed => f(&mut d.key),
        VariableField::Value if !hidden => f(&mut d.value),
        VariableField::Description => f(&mut d.description),
        _ => {}
    }
}

fn step_focus(d: &mut VariableDialog, forward: bool) {
    let fields: &[VariableField] = if d.opened.is_some() {
        &[VariableField::Value, VariableField::Description]
    } else {
        &[
            VariableField::Key,
            VariableField::Value,
            VariableField::Description,
        ]
    };
    let n = fields.len();
    let at = fields.iter().position(|f| *f == d.focus).unwrap_or(0);
    let to = if forward { at + 1 } else { at + n - 1 };
    d.focus = fields[to % n];
}

/// Ctrl-S, or ⏎ on a one-line field. An add's key is checked first.
fn open_review(model: &mut Model) {
    let Some(Dialog::VariableEdit(d)) = &mut model.ui.dialog else {
        return;
    };
    if d.opened.is_none()
        && let Err(e) = check_key(&d.key.text())
    {
        d.error = Some(e.to_string());
        return;
    }
    d.stage = EditStage::Review;
    d.scroll = 0;
    d.error = None;
}

/// The write the dialog describes, or `None` when it changes nothing.
fn request(d: &VariableDialog) -> Option<Request> {
    let value = d.value.text();
    let description = d.description.text();
    match &d.opened {
        Some(opened) => edit(opened, &value, &description).map(|edit| Request::EditVariable {
            opened: opened.clone(),
            edit,
        }),
        None if value.is_empty() && description.is_empty() => None,
        None => Some(Request::AddVariable {
            variable: Variable {
                key: d.key.text(),
                value: Some(value),
                description: Some(description).filter(|d| !d.is_empty()),
            },
        }),
    }
}

fn send(model: &mut Model) {
    let Some(Dialog::VariableEdit(d)) = &mut model.ui.dialog else {
        return;
    };
    let Some(request) = request(d) else {
        return;
    };
    d.stage = EditStage::Sending;
    d.error = None;
    let instance = d.instance;
    if let Some(state) = model.instances.get_mut(instance) {
        state.write_in_flight = true;
    }
    model.send_to(instance, request);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::airflow::client::{ClientError, VariableEdit};
    use crate::airflow::types::Variable;
    use crate::handlers::actions::tests::{feed, info, model_with, refreshes, toasts};
    use crate::handlers::keyboard::handle_key;
    use crate::logic::banner::short_phrase;
    use crate::model::ui::{EditStage, VariableDelete, VariableDialog, VariableField};
    use crate::model::{Detail, Dialog, Model, Screen, Tab, ToastKind, WorkerCommand};
    use crate::services::instance::{Request, RequestKey, ResponseBody, Stop, VariableWrite};
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

    fn var(key: &str, value: &str, description: Option<&str>) -> Variable {
        Variable {
            key: key.into(),
            value: Some(value.into()),
            description: description.map(Into::into),
        }
    }

    fn listed() -> Vec<Variable> {
        vec![
            var("write_a", "1", Some("d")),
            var("write_token", "s3cret", None),
            var("write/b", "x", None),
        ]
    }

    /// `demo` on the Variables tab with `listed()`, the cursor on `write_a`
    /// and the outbox empty.
    fn on_variables(production: bool, read_only: bool) -> Model {
        let mut m = model_with(production, read_only);
        m.open_tab(Tab::Variables);
        feed(&mut m, 0, ResponseBody::Variables(listed()));
        m.outbox.clear();
        m
    }

    fn select(m: &mut Model, row: usize) {
        if let Screen::Variables { selected } = m.nav.base_mut() {
            *selected = row;
        }
    }

    /// `e` on `row`, with Airflow's copy, the same as the list's, fed back.
    fn editing(production: bool, row: usize) -> Model {
        let mut m = on_variables(production, false);
        select(&mut m, row);
        open_edit(&mut m);
        feed(&mut m, 0, ResponseBody::Variable(listed()[row].clone()));
        m.outbox.clear();
        m
    }

    fn event(m: &mut Model, key: KeyEvent) {
        handle_key(m, key);
    }

    fn press(m: &mut Model, code: KeyCode) {
        event(m, KeyEvent::new(code, KeyModifiers::NONE));
    }

    fn ctrl(m: &mut Model, c: char) {
        event(m, KeyEvent::new(KeyCode::Char(c), KeyModifiers::CONTROL));
    }

    fn typed(m: &mut Model, text: &str) {
        for c in text.chars() {
            press(m, KeyCode::Char(c));
        }
    }

    fn dialog(m: &Model) -> &VariableDialog {
        match &m.ui.dialog {
            Some(Dialog::VariableEdit(d)) => d,
            other => panic!("no variable dialog: {other:?}"),
        }
    }

    /// Every variable write in the outbox, with its instance.
    fn writes(m: &Model) -> Vec<(usize, Request)> {
        m.outbox
            .iter()
            .filter_map(|c| match c {
                WorkerCommand::Send { instance, request } if request.is_write() => {
                    Some((*instance, request.clone()))
                }
                _ => None,
            })
            .collect()
    }

    /// Every fresh `LoadVariable`: `(instance, key)`.
    fn fresh_loads(m: &Model) -> Vec<(usize, String)> {
        m.outbox
            .iter()
            .filter_map(|c| match c {
                WorkerCommand::SendFresh {
                    instance,
                    request: Request::LoadVariable(key),
                } => Some((*instance, key.clone())),
                _ => None,
            })
            .collect()
    }

    fn delete_dialog(m: &Model) -> &VariableDelete {
        match &m.ui.dialog {
            Some(Dialog::VariableDelete(d)) => d,
            other => panic!("no delete dialog: {other:?}"),
        }
    }

    fn error(text: &str) -> Vec<(String, ToastKind)> {
        vec![(text.to_string(), ToastKind::Error)]
    }

    fn row(m: &Model) -> usize {
        match m.nav.base() {
            Screen::Variables { selected } => *selected,
            other => panic!("not on Variables: {other:?}"),
        }
    }

    /// What each errors-page entry is about.
    fn what(m: &Model) -> Vec<String> {
        m.errors
            .entries()
            .iter()
            .map(|e| e.what.text.clone())
            .collect()
    }

    /// `write_a` edited to "12" and sent on `demo`.
    fn saving() -> Model {
        let mut m = editing(false, 0);
        typed(&mut m, "2");
        ctrl(&mut m, 's');
        press(&mut m, KeyCode::Char('y'));
        assert_eq!(writes(&m).len(), 1);
        m
    }

    /// `saving` with the outbox emptied.
    fn sent_save() -> Model {
        let mut m = saving();
        m.outbox.clear();
        m
    }

    /// `write_new` with the value "v" sent on `demo`, with the outbox emptied.
    fn sent_add() -> Model {
        let mut m = on_variables(false, false);
        press(&mut m, KeyCode::Char('a'));
        typed(&mut m, "write_new");
        press(&mut m, KeyCode::Tab);
        typed(&mut m, "v");
        ctrl(&mut m, 's');
        press(&mut m, KeyCode::Char('y'));
        assert_eq!(writes(&m).len(), 1);
        m.outbox.clear();
        m
    }

    /// The delete of `row` sent on `demo`.
    fn deleting(row: usize) -> Model {
        let mut m = on_variables(false, false);
        select(&mut m, row);
        press(&mut m, KeyCode::Char('d'));
        press(&mut m, KeyCode::Char('y'));
        assert_eq!(writes(&m).len(), 1);
        m
    }

    /// `deleting` with the outbox emptied.
    fn sent_delete(row: usize) -> Model {
        let mut m = deleting(row);
        m.outbox.clear();
        m
    }

    /// The key of the one write `m` sent.
    fn write_key(m: &Model) -> RequestKey {
        writes(m)[0].1.key()
    }

    fn answer_written(m: &mut Model, key: &str, write: VariableWrite) {
        let key = key.into();
        feed(m, 0, ResponseBody::VariableWritten { key, write });
    }

    fn answer_stopped(m: &mut Model, key: &str, write: VariableWrite, stop: Stop) {
        let key = key.into();
        feed(m, 0, ResponseBody::VariableStopped { key, write, stop });
    }

    fn answer_failed(m: &mut Model, request: RequestKey, error: ClientError) {
        feed(m, 0, ResponseBody::Error { request, error });
    }

    fn save_key() -> RequestKey {
        write_key(&saving())
    }

    /// The instances a foreground `LoadVariables` went to.
    fn list_reloads(m: &Model) -> Vec<usize> {
        m.outbox
            .iter()
            .filter_map(|c| match c {
                WorkerCommand::Send {
                    instance,
                    request: Request::LoadVariables,
                }
                | WorkerCommand::SendFresh {
                    instance,
                    request: Request::LoadVariables,
                } => Some(*instance),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_on_a_read_only_instance_toasts_and_opens_nothing() {
        let mut m = on_variables(false, true);
        press(&mut m, KeyCode::Char('a'));
        assert_eq!(m.ui.dialog, None);
        assert_eq!(toasts(&m), info("This instance is read-only."));
        assert!(m.outbox.is_empty());

        let mut m = on_variables(false, false);
        press(&mut m, KeyCode::Char('a'));
        let d = dialog(&m);
        assert_eq!((d.instance, d.instance_name.as_str()), (0, "demo"));
        assert_eq!((d.opened.as_ref(), d.loading), (None, false));
        assert_eq!(d.focus, VariableField::Key);
        assert_eq!(d.key.text(), "");
        assert!(d.value.is_multi_line() && !d.key.is_multi_line());
        assert_eq!(d.stage, EditStage::Editing);
    }

    #[test]
    fn a_and_e_do_nothing_on_the_connections_screen() {
        let mut m = model_with(false, false);
        m.open_tab(Tab::Connections);
        m.outbox.clear();
        press(&mut m, KeyCode::Char('a'));
        press(&mut m, KeyCode::Char('e'));
        assert_eq!(m.ui.dialog, None);
        assert!(m.outbox.is_empty());
        assert!(m.ui.toasts.is_empty());
    }

    #[test]
    fn e_opens_loading_then_fills_from_airflow() {
        let mut m = on_variables(false, false);
        press(&mut m, KeyCode::Char('e'));
        let d = dialog(&m);
        assert!(d.loading);
        assert_eq!(d.key.text(), "write_a");
        assert_eq!(d.focus, VariableField::Value);
        assert_eq!(fresh_loads(&m), [(0, "write_a".to_string())]);

        typed(&mut m, "x");
        ctrl(&mut m, 's');
        assert_eq!(
            dialog(&m).stage,
            EditStage::Editing,
            "nothing to review yet"
        );

        let airflow = var("write_a", "from airflow", Some("why"));
        let mut other_key = airflow.clone();
        other_key.key = "write_token".into();
        feed(&mut m, 1, ResponseBody::Variable(airflow.clone()));
        assert!(dialog(&m).loading, "another instance");
        feed(&mut m, 0, ResponseBody::Variable(other_key));
        assert!(dialog(&m).loading, "another key");

        feed(&mut m, 0, ResponseBody::Variable(airflow.clone()));
        let d = dialog(&m);
        assert!(!d.loading);
        assert_eq!(d.value.text(), "from airflow");
        assert_eq!(d.description.text(), "why");
        assert_eq!(d.focus, VariableField::Value);
        assert_eq!(d.opened, Some(airflow.clone()));

        typed(&mut m, "!");
        feed(&mut m, 0, ResponseBody::Variable(airflow));
        assert_eq!(dialog(&m).value.text(), "from airflow!", "edits stay");
    }

    #[test]
    fn e_on_the_detail_view_edits_the_variable_shown() {
        let mut m = on_variables(false, false);
        select(&mut m, 1);
        press(&mut m, KeyCode::Enter);
        press(&mut m, KeyCode::Char('e'));
        assert_eq!(dialog(&m).key.text(), "write_token");
        assert_eq!(fresh_loads(&m), [(0, "write_token".to_string())]);
    }

    #[test]
    fn e_on_a_key_with_a_slash_toasts() {
        let mut m = on_variables(false, false);
        select(&mut m, 2);
        open_edit(&mut m);
        assert_eq!(m.ui.dialog, None);
        assert_eq!(
            toasts(&m),
            info("airbud can't change a key with / in it. Use W.")
        );
        assert!(m.outbox.is_empty());
    }

    #[test]
    fn e_on_a_gone_key_closes_and_reloads() {
        let fail = |m: &mut Model, error: ClientError| {
            feed(
                m,
                0,
                ResponseBody::Error {
                    request: RequestKey::Variable("write_a".into()),
                    error,
                },
            );
        };
        let mut m = on_variables(false, false);
        open_edit(&mut m);
        m.outbox.clear();
        fail(&mut m, ClientError::NotFound);
        assert_eq!(m.ui.dialog, None);
        assert_eq!(
            toasts(&m),
            [("write_a no longer exists.".to_string(), ToastKind::Error)]
        );
        assert_eq!(list_reloads(&m), [0]);
        assert_eq!(m.errors.entries().len(), 1);
        assert_eq!(m.errors.entries()[0].what.text, "loading variable write_a");

        let mut m = on_variables(false, false);
        open_edit(&mut m);
        fail(&mut m, ClientError::Timeout);
        assert_eq!(m.ui.dialog, None);
        let text = format!(
            "Couldn't load write_a: {}.",
            short_phrase(&ClientError::Timeout)
        );
        assert_eq!(toasts(&m), [(text, ToastKind::Error)]);

        let mut m = on_variables(false, false);
        open_edit(&mut m);
        press(&mut m, KeyCode::Esc);
        m.outbox.clear();
        fail(&mut m, ClientError::NotFound);
        assert!(m.ui.toasts.is_empty(), "the dialog was closed");
        assert!(list_reloads(&m).is_empty());
    }

    #[test]
    fn tab_skips_the_fixed_key_on_edit() {
        let mut m = editing(false, 0);
        let focus = |m: &Model| dialog(m).focus;
        assert_eq!(focus(&m), VariableField::Value);
        press(&mut m, KeyCode::Tab);
        assert_eq!(focus(&m), VariableField::Description);
        press(&mut m, KeyCode::Tab);
        assert_eq!(focus(&m), VariableField::Value);
        press(&mut m, KeyCode::BackTab);
        assert_eq!(focus(&m), VariableField::Description);
        press(&mut m, KeyCode::BackTab);
        assert_eq!(focus(&m), VariableField::Value);

        let mut m = on_variables(false, false);
        open_add(&mut m);
        assert_eq!(focus(&m), VariableField::Key);
        press(&mut m, KeyCode::Tab);
        assert_eq!(focus(&m), VariableField::Value);
        press(&mut m, KeyCode::Tab);
        assert_eq!(focus(&m), VariableField::Description);
        press(&mut m, KeyCode::Tab);
        assert_eq!(focus(&m), VariableField::Key);
        press(&mut m, KeyCode::BackTab);
        assert_eq!(focus(&m), VariableField::Description);
    }

    #[test]
    fn ctrl_s_opens_the_review_and_esc_keeps_the_edits() {
        let mut m = editing(false, 0);
        typed(&mut m, "2");
        ctrl(&mut m, 's');
        assert_eq!(dialog(&m).stage, EditStage::Review);
        assert!(writes(&m).is_empty());
        press(&mut m, KeyCode::Esc);
        assert_eq!(dialog(&m).stage, EditStage::Editing);
        assert_eq!(dialog(&m).value.text(), "12");

        press(&mut m, KeyCode::Enter);
        typed(&mut m, "3");
        assert_eq!(dialog(&m).value.text(), "12\n3", "⏎ in the value is a line");
        assert_eq!(dialog(&m).stage, EditStage::Editing);
        press(&mut m, KeyCode::Left);
        press(&mut m, KeyCode::Backspace);
        press(&mut m, KeyCode::Home);
        press(&mut m, KeyCode::Delete);
        assert_eq!(dialog(&m).value.text(), "23");

        press(&mut m, KeyCode::Tab);
        typed(&mut m, "e");
        assert_eq!(dialog(&m).description.text(), "de");
        press(&mut m, KeyCode::Enter);
        assert_eq!(dialog(&m).stage, EditStage::Review, "⏎ on a one-line field");
        assert_eq!(dialog(&m).scroll, 0);
        assert!(writes(&m).is_empty());
    }

    #[test]
    fn add_with_an_empty_key_or_a_slash_shows_the_form_error() {
        let mut m = on_variables(false, false);
        open_add(&mut m);
        ctrl(&mut m, 's');
        assert_eq!(dialog(&m).stage, EditStage::Editing);
        assert_eq!(dialog(&m).error.as_deref(), Some("Type a key first."));
        typed(&mut m, "write/x");
        assert_eq!(dialog(&m).error, None, "typing clears it");
        press(&mut m, KeyCode::Enter);
        assert_eq!(dialog(&m).stage, EditStage::Editing);
        assert_eq!(dialog(&m).error.as_deref(), Some("A key can't contain /."));

        ctrl(&mut m, 'u');
        assert_eq!(dialog(&m).key.text(), "");
        typed(&mut m, "write_new");
        press(&mut m, KeyCode::Tab);
        typed(&mut m, "v");
        ctrl(&mut m, 's');
        assert_eq!(dialog(&m).stage, EditStage::Review);
        assert_eq!(dialog(&m).error, None);
        assert!(writes(&m).is_empty());
    }

    #[test]
    fn a_hidden_value_takes_no_typing_until_ctrl_r() {
        let mut m = editing(false, 1);
        assert!(dialog(&m).hidden());
        typed(&mut m, "x");
        press(&mut m, KeyCode::Backspace);
        press(&mut m, KeyCode::Enter);
        ctrl(&mut m, 'u');
        assert_eq!(dialog(&m).value.text(), "s3cret");
        ctrl(&mut m, 'r');
        assert!(dialog(&m).revealed && !dialog(&m).hidden());
        typed(&mut m, "x");
        assert_eq!(dialog(&m).value.text(), "s3cretx");
        ctrl(&mut m, 'r');
        assert!(dialog(&m).hidden());
    }

    #[test]
    fn production_review_sends_only_on_y() {
        let mut m = editing(true, 0);
        typed(&mut m, "2");
        ctrl(&mut m, 's');
        assert_eq!(dialog(&m).stage, EditStage::Review);
        for back in [
            KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE),
            KeyEvent::new(KeyCode::Char('y'), KeyModifiers::ALT),
            KeyEvent::new(KeyCode::Char('n'), KeyModifiers::NONE),
            KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE),
        ] {
            event(&mut m, back);
            assert_eq!(dialog(&m).stage, EditStage::Editing, "{back:?}");
            assert_eq!(dialog(&m).value.text(), "12", "edits kept");
            ctrl(&mut m, 's');
            assert_eq!(dialog(&m).stage, EditStage::Review);
        }
        press(&mut m, KeyCode::Down);
        ctrl(&mut m, 'r');
        let d = dialog(&m);
        assert_eq!(
            (d.stage, d.scroll, d.revealed),
            (EditStage::Review, 1, true)
        );
        assert!(writes(&m).is_empty());

        press(&mut m, KeyCode::Char('y'));
        let sent = writes(&m);
        let [(0, Request::EditVariable { opened, edit })] = sent.as_slice() else {
            panic!("no edit: {sent:?}")
        };
        assert_eq!(opened, &var("write_a", "1", Some("d")));
        assert_eq!(
            edit,
            &VariableEdit {
                value: "12".into(),
                value_changed: true,
                description: None,
            }
        );
        assert_eq!(dialog(&m).stage, EditStage::Sending);
        assert!(m.instances[0].write_in_flight);

        press(&mut m, KeyCode::Char('y'));
        press(&mut m, KeyCode::Enter);
        assert_eq!(writes(&m).len(), 1, "only Esc works while sending");
        assert_eq!(dialog(&m).stage, EditStage::Sending);
        press(&mut m, KeyCode::Esc);
        assert_eq!(m.ui.dialog, None);
        assert!(m.instances[0].write_in_flight);
    }

    #[test]
    fn other_instances_send_on_enter_in_the_review() {
        let mut m = on_variables(false, false);
        open_add(&mut m);
        typed(&mut m, "write_new");
        press(&mut m, KeyCode::Tab);
        typed(&mut m, "v");
        press(&mut m, KeyCode::Tab);
        typed(&mut m, "why");
        press(&mut m, KeyCode::Enter);
        assert_eq!(dialog(&m).stage, EditStage::Review);
        press(&mut m, KeyCode::Char('n'));
        assert_eq!(dialog(&m).stage, EditStage::Review, "other keys do nothing");
        press(&mut m, KeyCode::Esc);
        assert_eq!(dialog(&m).stage, EditStage::Editing);
        ctrl(&mut m, 's');
        assert!(writes(&m).is_empty());

        press(&mut m, KeyCode::Enter);
        let sent = writes(&m);
        let [(0, Request::AddVariable { variable })] = sent.as_slice() else {
            panic!("no add: {sent:?}")
        };
        assert_eq!(variable, &var("write_new", "v", Some("why")));
        assert_eq!(dialog(&m).stage, EditStage::Sending);
        assert!(m.instances[0].write_in_flight);

        let mut m = editing(false, 0);
        press(&mut m, KeyCode::Tab);
        ctrl(&mut m, 'u');
        ctrl(&mut m, 's');
        press(&mut m, KeyCode::Char('y'));
        let sent = writes(&m);
        let [(0, Request::EditVariable { edit, .. })] = sent.as_slice() else {
            panic!("no edit: {sent:?}")
        };
        assert_eq!(
            edit,
            &VariableEdit {
                value: "1".into(),
                value_changed: false,
                description: Some(String::new()),
            }
        );
    }

    #[test]
    fn nothing_changed_means_y_does_nothing() {
        for production in [false, true] {
            let mut m = editing(production, 0);
            ctrl(&mut m, 's');
            assert_eq!(dialog(&m).stage, EditStage::Review);
            press(&mut m, KeyCode::Char('y'));
            assert_eq!(
                dialog(&m).stage,
                EditStage::Review,
                "production {production}"
            );
            if !production {
                press(&mut m, KeyCode::Enter);
                assert_eq!(dialog(&m).stage, EditStage::Review);
            }
            assert!(writes(&m).is_empty());
            assert!(!m.instances[0].write_in_flight);
        }

        let mut m = on_variables(false, false);
        open_add(&mut m);
        typed(&mut m, "write_new");
        ctrl(&mut m, 's');
        assert_eq!(dialog(&m).stage, EditStage::Review);
        press(&mut m, KeyCode::Char('y'));
        press(&mut m, KeyCode::Enter);
        assert_eq!(dialog(&m).stage, EditStage::Review);
        assert!(writes(&m).is_empty());
    }

    #[test]
    fn a_description_with_line_breaks_is_sent_only_when_edited() {
        for raw in ["a\r\nb", "a\nb"] {
            let mut m = on_variables(false, false);
            open_edit(&mut m);
            feed(
                &mut m,
                0,
                ResponseBody::Variable(var("write_a", "1", Some(raw))),
            );
            m.outbox.clear();
            ctrl(&mut m, 's');
            press(&mut m, KeyCode::Char('y'));
            assert_eq!(dialog(&m).stage, EditStage::Review, "{raw:?}");
            assert!(writes(&m).is_empty(), "{raw:?}: nothing changed");

            press(&mut m, KeyCode::Esc);
            typed(&mut m, "2");
            ctrl(&mut m, 's');
            press(&mut m, KeyCode::Char('y'));
            let sent = writes(&m);
            let [(0, Request::EditVariable { edit, .. })] = sent.as_slice() else {
                panic!("{raw:?}: no edit: {sent:?}")
            };
            assert_eq!(
                edit,
                &VariableEdit {
                    value: "12".into(),
                    value_changed: true,
                    description: None,
                },
                "{raw:?}"
            );
        }
    }

    #[test]
    fn a_save_toasts_reloads_and_selects_the_key() {
        let mut m = sent_save();
        answer_written(&mut m, "write_a", VariableWrite::Saved);
        assert_eq!(m.ui.dialog, None);
        assert_eq!(toasts(&m), info("Saved write_a."));
        assert_eq!(list_reloads(&m), [0]);
        assert!(!m.instances[0].write_in_flight);
        let mut reloaded = listed();
        reloaded.insert(0, var("write_0", "x", None));
        feed(&mut m, 0, ResponseBody::Variables(reloaded));
        assert_eq!(row(&m), 1, "the cursor follows write_a");
        feed(&mut m, 0, ResponseBody::Variables(listed()));
        assert_eq!(row(&m), 1, "a later list keeps the row number");

        let mut m = sent_add();
        answer_written(&mut m, "write_new", VariableWrite::Added);
        assert_eq!(m.ui.dialog, None);
        assert_eq!(toasts(&m), info("Added write_new."));
        assert_eq!(list_reloads(&m), [0]);
        assert!(!m.instances[0].write_in_flight);
        let mut reloaded = listed();
        reloaded.insert(2, var("write_new", "v", None));
        feed(&mut m, 0, ResponseBody::Variables(reloaded));
        assert_eq!(row(&m), 2);
    }

    #[test]
    fn esc_while_sending_still_toasts_on_the_answer() {
        let mut m = sent_save();
        press(&mut m, KeyCode::Esc);
        assert_eq!(m.ui.dialog, None);
        assert!(m.instances[0].write_in_flight);
        answer_written(&mut m, "write_a", VariableWrite::Saved);
        assert_eq!(toasts(&m), info("Saved write_a."));
        assert_eq!(m.ui.dialog, None, "no dialog comes back");
        assert_eq!(list_reloads(&m), [0]);
        assert!(!m.instances[0].write_in_flight);

        let mut m = sent_delete(0);
        press(&mut m, KeyCode::Esc);
        assert_eq!(m.ui.dialog, None);
        answer_written(&mut m, "write_a", VariableWrite::Deleted);
        assert_eq!(toasts(&m), info("Deleted write_a."));
        assert_eq!(list_reloads(&m), [0]);
        assert!(!m.instances[0].write_in_flight);
    }

    #[test]
    fn a_second_write_while_sending_is_refused() {
        let mut m = sent_save();
        press(&mut m, KeyCode::Esc);
        for key in ['e', 'a', 'd'] {
            m.ui.toasts.clear();
            press(&mut m, KeyCode::Char(key));
            assert_eq!(m.ui.dialog, None, "{key}");
            assert_eq!(
                toasts(&m),
                info("Still waiting on the last change to demo."),
                "{key}"
            );
            assert!(m.outbox.is_empty(), "{key}");
        }
    }

    #[test]
    fn exists_goes_back_to_the_form_with_the_error() {
        let mut m = sent_add();
        answer_stopped(&mut m, "write_new", VariableWrite::Added, Stop::Exists);
        let d = dialog(&m);
        assert_eq!(d.stage, EditStage::Editing);
        assert_eq!(
            d.error.as_deref(),
            Some("A variable named write_new already exists.")
        );
        assert_eq!(
            (d.key.text(), d.value.text()),
            ("write_new".into(), "v".into())
        );
        assert!(m.ui.toasts.is_empty());
        assert!(m.errors.entries().is_empty());
        assert!(list_reloads(&m).is_empty());
        assert!(!m.instances[0].write_in_flight);

        let mut m = sent_add();
        press(&mut m, KeyCode::Esc);
        answer_stopped(&mut m, "write_new", VariableWrite::Added, Stop::Exists);
        assert_eq!(m.ui.dialog, None);
        assert_eq!(
            toasts(&m),
            error("A variable named write_new already exists.")
        );
        assert!(!m.instances[0].write_in_flight);
    }

    #[test]
    fn changed_gone_and_check_failed_toast_and_reload() {
        let phrase = short_phrase(&ClientError::Timeout);
        let cases = [
            (
                Stop::Changed,
                "Someone changed write_a since you opened it. Nothing was saved.".to_string(),
                "Someone changed write_a since you opened it. Nothing was deleted.".to_string(),
                false,
            ),
            (
                Stop::Gone,
                "write_a no longer exists. Nothing was saved.".to_string(),
                "write_a no longer exists. Nothing was deleted.".to_string(),
                false,
            ),
            (
                Stop::CheckFailed(ClientError::Timeout),
                format!("Couldn't check write_a before saving: {phrase}. Nothing was saved."),
                format!("Couldn't check write_a before deleting: {phrase}. Nothing was deleted."),
                true,
            ),
        ];
        for (stop, saved, deleted, recorded) in cases {
            for (mut m, write, text, name) in [
                (
                    sent_save(),
                    VariableWrite::Saved,
                    saved,
                    "saving variable write_a",
                ),
                (
                    sent_delete(0),
                    VariableWrite::Deleted,
                    deleted,
                    "deleting variable write_a",
                ),
            ] {
                let case = format!("{stop:?} {write:?}");
                answer_stopped(&mut m, "write_a", write, stop.clone());
                assert_eq!(m.ui.dialog, None, "{case}");
                assert_eq!(toasts(&m), error(&text), "{case}");
                assert_eq!(list_reloads(&m), [0], "{case}");
                assert!(!m.instances[0].write_in_flight, "{case}");
                let entries: &[&str] = if recorded { &[name] } else { &[] };
                assert_eq!(what(&m), entries, "{case}");
            }
        }
    }

    #[test]
    fn each_failure_has_its_sentence() {
        let cases = [
            (
                ClientError::Forbidden,
                "Airflow says your role can't do this. Changing variables and connections needs the Op role or higher.",
                false,
            ),
            (ClientError::NotFound, "write_a no longer exists.", true),
            (
                ClientError::Timeout,
                "Airflow did not answer. The change to write_a may or may not have happened. Reloading to check.",
                true,
            ),
            (
                ClientError::Connect("refused".into()),
                "Could not reach Airflow. Nothing was changed.",
                false,
            ),
        ];
        for (fail, text, reloads) in cases {
            let mut m = sent_save();
            answer_failed(&mut m, save_key(), fail.clone());
            assert_eq!(m.ui.dialog, None, "{fail:?}");
            assert_eq!(toasts(&m), error(text), "{fail:?}");
            assert_eq!(list_reloads(&m), if reloads { vec![0] } else { vec![] });
            assert_eq!(what(&m), ["saving variable write_a"], "{fail:?}");
            assert!(!m.instances[0].write_in_flight, "{fail:?}");
            assert!(refreshes(&m).is_empty(), "{fail:?}: not a DAG");
            assert_eq!(m.instances[0].banner, None, "{fail:?}");
        }

        let detail = "Variable key is too long";
        let bad = ClientError::Http {
            status: 400,
            body: format!(
                r#"{{"detail":"{detail}","status":400,"title":"Bad Request","type":"x"}}"#
            ),
        };
        let mut m = sent_save();
        answer_failed(&mut m, save_key(), bad.clone());
        let d = dialog(&m);
        assert_eq!(d.stage, EditStage::Editing);
        assert_eq!(d.error.as_deref(), Some(detail));
        assert_eq!(d.value.text(), "12", "edits kept");
        assert!(m.ui.toasts.is_empty());
        assert_eq!(what(&m), ["saving variable write_a"]);
        assert!(list_reloads(&m).is_empty());
        assert!(!m.instances[0].write_in_flight);

        let mut m = sent_save();
        press(&mut m, KeyCode::Esc);
        answer_failed(&mut m, save_key(), bad);
        assert_eq!(
            toasts(&m),
            error(&format!("Couldn't save write_a: {detail}."))
        );

        let delete_key = write_key(&deleting(0));
        let mut m = sent_delete(0);
        answer_failed(&mut m, delete_key, ClientError::Forbidden);
        assert_eq!(m.ui.dialog, None);
        assert_eq!(what(&m), ["deleting variable write_a"]);
        assert!(!m.instances[0].write_in_flight);
    }

    #[test]
    fn delete_on_production_needs_y() {
        let mut m = on_variables(true, false);
        press(&mut m, KeyCode::Char('d'));
        assert_eq!(
            delete_dialog(&m),
            &VariableDelete {
                instance: 0,
                instance_name: "demo".into(),
                production: true,
                opened: var("write_a", "1", Some("d")),
                revealed: false,
                sending: false,
            }
        );
        for cancel in [
            KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE),
            KeyEvent::new(KeyCode::Char('y'), KeyModifiers::ALT),
            KeyEvent::new(KeyCode::Char('n'), KeyModifiers::NONE),
            KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE),
        ] {
            event(&mut m, cancel);
            assert_eq!(m.ui.dialog, None, "{cancel:?}");
            press(&mut m, KeyCode::Char('d'));
        }
        ctrl(&mut m, 'r');
        assert!(delete_dialog(&m).revealed, "Ctrl-R doesn't cancel");
        assert!(writes(&m).is_empty());

        press(&mut m, KeyCode::Char('y'));
        let sent = writes(&m);
        let [(0, Request::DeleteVariable { opened })] = sent.as_slice() else {
            panic!("no delete: {sent:?}")
        };
        assert_eq!(opened, &var("write_a", "1", Some("d")));
        assert!(delete_dialog(&m).sending);
        assert!(m.instances[0].write_in_flight);
        press(&mut m, KeyCode::Char('y'));
        press(&mut m, KeyCode::Enter);
        assert_eq!(writes(&m).len(), 1, "only Esc works while sending");
        press(&mut m, KeyCode::Esc);
        assert_eq!(m.ui.dialog, None);
        assert!(m.instances[0].write_in_flight);
    }

    #[test]
    fn delete_elsewhere_takes_y_or_enter_and_checks_like_e() {
        let mut m = on_variables(false, false);
        press(&mut m, KeyCode::Char('d'));
        press(&mut m, KeyCode::Char('n'));
        assert!(!delete_dialog(&m).sending, "other keys do nothing");
        press(&mut m, KeyCode::Esc);
        assert_eq!(m.ui.dialog, None);
        press(&mut m, KeyCode::Char('d'));
        press(&mut m, KeyCode::Enter);
        assert!(delete_dialog(&m).sending);
        assert_eq!(writes(&m).len(), 1);

        let mut m = on_variables(false, false);
        select(&mut m, 2);
        press(&mut m, KeyCode::Char('d'));
        assert_eq!(m.ui.dialog, None);
        assert_eq!(
            toasts(&m),
            info("airbud can't change a key with / in it. Use W.")
        );

        let mut m = on_variables(false, true);
        press(&mut m, KeyCode::Char('d'));
        assert_eq!(m.ui.dialog, None);
        assert_eq!(toasts(&m), info("This instance is read-only."));
        assert!(m.outbox.is_empty());
    }

    #[test]
    fn after_delete_the_cursor_stays_on_the_row_number() {
        let mut m = on_variables(false, false);
        select(&mut m, 1);
        press(&mut m, KeyCode::Char('r'));
        assert!(m.varconn.revealed);
        press(&mut m, KeyCode::Char('d'));
        press(&mut m, KeyCode::Char('y'));
        answer_written(&mut m, "write_token", VariableWrite::Deleted);
        assert_eq!(toasts(&m), info("Deleted write_token."));
        assert_eq!(m.varconn.select_key, None);
        assert_eq!(list_reloads(&m), [0]);
        let mut after = listed();
        after.remove(1);
        feed(&mut m, 0, ResponseBody::Variables(after));
        assert_eq!(row(&m), 1, "now on write/b, the next variable");
        assert!(
            !m.varconn.revealed,
            "the next variable's value stays hidden"
        );

        let mut m = on_variables(false, false);
        feed(&mut m, 0, ResponseBody::Variables(listed()[..2].to_vec()));
        select(&mut m, 1);
        press(&mut m, KeyCode::Char('d'));
        press(&mut m, KeyCode::Char('y'));
        answer_written(&mut m, "write_token", VariableWrite::Deleted);
        feed(&mut m, 0, ResponseBody::Variables(listed()[..1].to_vec()));
        assert_eq!(row(&m), 0, "the last row was deleted");
    }

    #[test]
    fn the_open_detail_view_shows_the_saved_value() {
        let mut m = on_variables(false, false);
        press(&mut m, KeyCode::Enter);
        press(&mut m, KeyCode::Char('e'));
        feed(&mut m, 0, ResponseBody::Variable(listed()[0].clone()));
        typed(&mut m, "2");
        ctrl(&mut m, 's');
        press(&mut m, KeyCode::Char('y'));
        answer_written(&mut m, "write_a", VariableWrite::Saved);
        let mut saved = listed();
        saved[0].value = Some("12".into());
        feed(&mut m, 0, ResponseBody::Variables(saved.clone()));
        let Some(Detail::Variable { variable, .. }) = &m.varconn.detail else {
            panic!("no detail view: {:?}", m.varconn.detail)
        };
        assert_eq!(variable, &saved[0]);

        press(&mut m, KeyCode::Char('d'));
        assert_eq!(delete_dialog(&m).opened, saved[0], "the fresh copy");
        press(&mut m, KeyCode::Char('y'));
        answer_written(&mut m, "write_a", VariableWrite::Deleted);
        feed(&mut m, 0, ResponseBody::Variables(saved[1..].to_vec()));
        assert_eq!(m.varconn.detail, None);
        assert_eq!(row(&m), 0);
    }

    #[test]
    fn an_answer_after_switching_instance_names_it_and_leaves_the_list_alone() {
        let mut m = sent_save();
        press(&mut m, KeyCode::Esc);
        crate::handlers::switch::switch_instance(&mut m, 1);
        m.outbox.clear();
        m.ui.toasts.clear();
        answer_written(&mut m, "write_a", VariableWrite::Saved);
        assert_eq!(toasts(&m), info("Saved write_a on demo."));
        assert!(list_reloads(&m).is_empty(), "other's list isn't demo's");
        assert_eq!(m.varconn.select_key, None);
        assert!(!m.instances[0].write_in_flight);
    }

    #[test]
    fn a_key_with_a_line_break_toasts_on_one_line() {
        let mut m = on_variables(false, false);
        answer_written(&mut m, "write_a\nb", VariableWrite::Deleted);
        assert_eq!(toasts(&m), info("Deleted write_a b."));
    }

    fn edit_requests(m: &Model) -> Vec<(std::path::PathBuf, String, Vec<String>)> {
        m.ui.terminal_requests
            .iter()
            .filter_map(|r| match r {
                crate::model::TerminalRequest::EditFile {
                    path,
                    program,
                    args,
                } => Some((path.clone(), program.clone(), args.clone())),
                _ => None,
            })
            .collect()
    }

    fn with_cache(m: &mut Model) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        m.cache_dir = dir.path().to_path_buf();
        m.editor = Some("myeditor".into());
        dir
    }

    #[test]
    fn ctrl_e_writes_the_value_and_asks_for_the_editor() {
        use std::os::unix::fs::PermissionsExt;
        let mut m = editing(false, 0);
        let _dir = with_cache(&mut m);
        ctrl(&mut m, 'e');
        let requests = edit_requests(&m);
        let [(path, program, args)] = requests.as_slice() else {
            panic!("no edit request: {requests:?}")
        };
        assert_eq!(std::fs::read_to_string(path).unwrap(), "1");
        let mode = std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        let name = path.file_name().unwrap().to_string_lossy();
        assert!(
            name.starts_with("value-") && name.ends_with(".txt"),
            "{name}"
        );
        assert_eq!(program, "myeditor");
        assert_eq!(args, &[path.to_string_lossy().into_owned()]);
        assert!(!dialog(&m).editor_warned, "key is not secret-looking");
    }

    #[test]
    fn the_editor_text_replaces_the_value_without_its_final_newline() {
        let mut m = editing(false, 0);
        crate::handlers::variable_edit::edited(&mut m, Ok("new\nvalue\n".into()));
        assert_eq!(dialog(&m).value.text(), "new\nvalue");
        assert_eq!(dialog(&m).error, None);
        edited(&mut m, Ok("two\n\n".into()));
        assert_eq!(dialog(&m).value.text(), "two\n");
    }

    #[test]
    fn ctrl_e_on_a_secret_key_warns() {
        let mut m = editing(false, 1);
        let _dir = with_cache(&mut m);
        ctrl(&mut m, 'e');
        assert_eq!(edit_requests(&m).len(), 1);
        assert!(dialog(&m).editor_warned);
    }

    #[test]
    fn an_editor_error_shows_in_the_form() {
        let mut m = editing(false, 0);
        edited(
            &mut m,
            Err("vim exited with an error. Nothing was changed.".into()),
        );
        assert_eq!(
            dialog(&m).error.as_deref(),
            Some("vim exited with an error. Nothing was changed.")
        );
        assert_eq!(dialog(&m).value.text(), "1");
    }

    #[test]
    fn a_paste_keeps_line_breaks_in_the_value() {
        let mut m = editing(false, 0);
        assert!(paste(&mut m, "a\r\nb\nc"));
        assert_eq!(dialog(&m).value.text(), "1a\nb\nc");
        press(&mut m, KeyCode::Tab);
        assert!(paste(&mut m, "x\ny"));
        assert_eq!(dialog(&m).description.text(), "dx y");
    }

    #[test]
    fn a_hidden_value_takes_no_paste() {
        let mut m = editing(false, 1);
        assert!(paste(&mut m, "x"));
        assert_eq!(dialog(&m).value.text(), "s3cret");
    }

    #[test]
    fn a_paste_never_confirms() {
        let mut m = editing(true, 0);
        typed(&mut m, "2");
        ctrl(&mut m, 's');
        assert_eq!(dialog(&m).stage, EditStage::Review);
        assert!(paste(&mut m, "y"));
        assert!(writes(&m).is_empty());
        assert_eq!(dialog(&m).stage, EditStage::Review);
        assert_eq!(dialog(&m).value.text(), "12");
    }

    #[test]
    fn a_paste_is_swallowed_while_the_delete_dialog_is_open() {
        let mut m = on_variables(true, false);
        open_delete(&mut m);
        assert!(paste(&mut m, "y"));
        assert!(writes(&m).is_empty());
        assert!(matches!(m.ui.dialog, Some(Dialog::VariableDelete(_))));
    }

    #[test]
    fn no_dialog_means_no_paste_taken() {
        let mut m = on_variables(false, false);
        assert!(!paste(&mut m, "y"));
    }
}
