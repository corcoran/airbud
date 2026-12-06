//! The connection dialogs. `a` opens the edit dialog empty, `e` opens it
//! with Airflow's copy of the shown connection, and its review sends the add
//! or the save. `d` opens the delete dialog. `item_writes` handles the answers.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

use crate::airflow::client::ClientError;
use crate::airflow::types::Connection;
use crate::handlers::actions::{
    ReviewAction, confirms, note_wrong_key, reload_selected, review_action, start_write,
    write_instance,
};
use crate::handlers::editor::edit_request;
use crate::handlers::keyboard::list_step;
use crate::handlers::varconn::shown_connection;
use crate::logic::actions::{PRODUCTION_BACK, PRODUCTION_CANCELLED};
use crate::logic::banner::short_phrase;
use crate::logic::conn_types::{sample, type_list};
use crate::logic::connection_edit::{check, edit, form_of, new_connection};
use crate::logic::cursor::{Step, land};
use crate::logic::text_box::TextBox;
use crate::logic::varconn::one_line;
use crate::logic::variable_edit::from_editor;
use crate::model::ui::{ConnectionDelete, ConnectionDialog, ConnectionField, EditStage};
use crate::model::{Dialog, Loaded, Model, Toast};
use crate::services::instance::Request;

const SLASH: &str = "airbud can't change an id with / in it. Press W to change it in the web UI.";

const ALL: [ConnectionField; 9] = [
    ConnectionField::Id,
    ConnectionField::Type,
    ConnectionField::Host,
    ConnectionField::Schema,
    ConnectionField::Login,
    ConnectionField::Password,
    ConnectionField::Port,
    ConnectionField::Description,
    ConnectionField::Extra,
];

/// An edit opens with a stand-in for `opened` and waits for Airflow's copy.
fn new_dialog(model: &Model, instance: usize, opened: Option<Connection>) -> ConnectionDialog {
    let state = &model.instances[instance];
    let id = opened.as_ref().map_or("", |c| c.connection_id.as_str());
    let one = || TextBox::one_line("");
    let in_use = match &model.varconn.connections {
        Loaded::Ready(list) => list.iter().map(|c| c.conn_type.as_str()).collect(),
        _ => Vec::new(),
    };
    ConnectionDialog {
        instance,
        instance_name: state.name.clone(),
        production: state.production,
        id: TextBox::one_line(id),
        conn_type: one(),
        types: type_list(in_use),
        picker: None,
        picker_rows: std::cell::Cell::new(0),
        host: one(),
        schema: one(),
        login: one(),
        password: one(),
        port: one(),
        description: one(),
        extra: TextBox::multi_line(""),
        focus: if opened.is_some() {
            ConnectionField::Type
        } else {
            ConnectionField::Id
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

/// `a` on the Connections screen.
pub fn open_add(model: &mut Model) {
    let Some(instance) = write_instance(model) else {
        return;
    };
    model.ui.dialog = Some(Dialog::ConnectionEdit(new_dialog(model, instance, None)));
}

/// `e` on the Connections screen. The dialog opens at once and fills in when
/// Airflow's copy arrives.
pub fn open_edit(model: &mut Model) {
    let Some(instance) = write_instance(model) else {
        return;
    };
    let Some(id) = shown_connection(model) else {
        return;
    };
    if id.contains('/') {
        model.ui.toasts.push(Toast::info(SLASH));
        return;
    }
    let stand_in = Connection {
        connection_id: id.clone(),
        conn_type: String::new(),
        host: None,
        schema: None,
        login: None,
        port: None,
        description: None,
        extra: None,
    };
    let dialog = new_dialog(model, instance, Some(stand_in));
    model.ui.dialog = Some(Dialog::ConnectionEdit(dialog));
    model.send_fresh(instance, Request::LoadConnection(id));
}

/// `d` on the Connections screen. The dialog opens at once and asks Airflow
/// for its copy: the list rows leave out the extra, which the delete compares.
pub fn open_delete(model: &mut Model) {
    let Some(instance) = write_instance(model) else {
        return;
    };
    let Some(id) = shown_connection(model) else {
        return;
    };
    if id.contains('/') {
        model.ui.toasts.push(Toast::info(SLASH));
        return;
    }
    let state = &model.instances[instance];
    let dialog = ConnectionDelete {
        instance,
        instance_name: state.name.clone(),
        production: state.production,
        id: id.clone(),
        opened: None,
        sending: false,
    };
    model.ui.dialog = Some(Dialog::ConnectionDelete(dialog));
    model.send_fresh(instance, Request::LoadConnection(id));
}

fn waits_for(d: &ConnectionDialog, instance: usize, id: &str) -> bool {
    d.instance == instance && d.loading && d.opened.as_ref().is_some_and(|o| o.connection_id == id)
}

/// A dialog is waiting for this connection. Its failure toasts from
/// `load_failed`, so the generic failure toast stays quiet.
pub fn is_loading(model: &Model, instance: usize, id: &str) -> bool {
    match &model.ui.dialog {
        Some(Dialog::ConnectionEdit(d)) => waits_for(d, instance, id),
        Some(Dialog::ConnectionDelete(d)) => {
            d.instance == instance && d.opened.is_none() && d.id == id
        }
        _ => false,
    }
}

/// Airflow's copy of a connection arrived. The password never comes back, so
/// its box stays empty.
pub fn loaded(model: &mut Model, instance: usize, connection: Connection) {
    if !is_loading(model, instance, &connection.connection_id) {
        return;
    }
    match &mut model.ui.dialog {
        Some(Dialog::ConnectionEdit(d)) => {
            let form = form_of(&connection);
            d.conn_type = TextBox::one_line(&form.conn_type);
            let known = d.types.iter().map(|t| t.id.as_str());
            d.types = type_list(known.chain([form.conn_type.as_str()]));
            d.host = TextBox::one_line(&form.host);
            d.schema = TextBox::one_line(&form.schema);
            d.login = TextBox::one_line(&form.login);
            d.port = TextBox::one_line(&form.port);
            d.description = TextBox::one_line(&form.description);
            d.extra = TextBox::multi_line(&form.extra);
            d.opened = Some(connection);
            d.loading = false;
        }
        Some(Dialog::ConnectionDelete(d)) => d.opened = Some(connection),
        _ => {}
    }
}

/// The read behind `e` or `d` failed. A dialog still waiting for it closes.
pub fn load_failed(model: &mut Model, instance: usize, id: &str, error: &ClientError) {
    if !is_loading(model, instance, id) {
        return;
    }
    model.ui.dialog = None;
    let name = one_line(id);
    let text = match error {
        ClientError::NotFound => format!("{name} no longer exists."),
        _ => format!("Couldn't load {name}: {}.", short_phrase(error)),
    };
    model.ui.toasts.push(Toast::error(text));
    reload_selected(model, instance, Request::LoadConnections);
}

/// A key while the delete dialog is open. Esc cancels. Until Airflow's copy
/// arrives, and while sending, no other key counts. Then only a key with no
/// modifier confirms: on production that is `y` and any other key cancels;
/// elsewhere it is `y` or ⏎ and other keys do nothing.
pub fn delete_key(model: &mut Model, key: KeyEvent) {
    let Some(Dialog::ConnectionDelete(d)) = &mut model.ui.dialog else {
        return;
    };
    if key.code == KeyCode::Esc {
        model.ui.dialog = None;
        return;
    }
    if d.sending {
        return;
    }
    let Some(opened) = &d.opened else {
        return;
    };
    if !confirms(key, d.production) {
        let production = d.production;
        if production {
            model.ui.dialog = None;
        }
        note_wrong_key(model, production, key, PRODUCTION_CANCELLED);
        return;
    }
    let request = Request::DeleteConnection {
        opened: opened.clone(),
    };
    d.sending = true;
    let instance = d.instance;
    start_write(model, instance, request);
}

/// A key while the dialog is open. While sending only Esc works. In the
/// production review only `y` with no modifier sends, and any other key goes
/// back to the form with the edits kept.
pub fn connection_key(model: &mut Model, key: KeyEvent) {
    let Some(Dialog::ConnectionEdit(d)) = &mut model.ui.dialog else {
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
    let Some(Dialog::ConnectionEdit(d)) = &mut model.ui.dialog else {
        return;
    };
    match review_action(key, d.production) {
        ReviewAction::Reveal => d.revealed = !d.revealed,
        ReviewAction::Down => d.scroll += 1,
        ReviewAction::PageDown => d.scroll += 10,
        ReviewAction::Up => d.scroll = d.scroll.saturating_sub(1),
        ReviewAction::PageUp => d.scroll = d.scroll.saturating_sub(10),
        ReviewAction::Send => send(model),
        ReviewAction::Back => {
            d.stage = EditStage::Editing;
            let production = d.production;
            note_wrong_key(model, production, key, PRODUCTION_BACK);
        }
        ReviewAction::Ignore => {}
    }
}

fn editing_key(model: &mut Model, key: KeyEvent) {
    let Some(Dialog::ConnectionEdit(d)) = &mut model.ui.dialog else {
        return;
    };
    if d.picker.is_some() {
        return picker_key(d, key, model.ui.vim_mode, &mut model.ui.pending_g);
    }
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
        KeyCode::Char('t') if ctrl => {
            let Some(sample) = sample(&d.conn_type.text()) else {
                return;
            };
            if d.extra_hidden() {
                d.error =
                    Some("^T needs an empty extra. Show it with ^R, then empty it with ^U.".into());
                return;
            }
            if !d.extra.text().trim().is_empty() {
                d.error = Some("^T needs an empty extra. Empty it with ^U first.".into());
                return;
            }
            d.extra = TextBox::multi_line(sample);
            d.extra.top();
            d.focus = ConnectionField::Extra;
        }
        KeyCode::Char('r') if ctrl => d.revealed = !d.revealed,
        KeyCode::Char('u') if ctrl => edit_box(d, TextBox::clear),
        KeyCode::Tab => step_focus(d, true),
        KeyCode::BackTab => step_focus(d, false),
        KeyCode::Enter if key.modifiers.is_empty() => {
            if d.focus == ConnectionField::Type {
                let now = d.conn_type.text();
                d.picker = Some(d.types.iter().position(|t| t.id == now).unwrap_or(0));
            } else if d.focus != ConnectionField::Extra {
                return open_review(model);
            }
            edit_box(d, |b| {
                b.newline();
            });
        }
        KeyCode::Char(c) if !ctrl && !alt => {
            if d.focus == ConnectionField::Port && !c.is_ascii_digit() {
                return;
            }
            edit_box(d, |b| b.insert(c));
        }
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

/// The rows a page key moves the picker by before the picker has been drawn.
const PICKER_PAGE: usize = 10;

/// A key while the type picker is open. Movement keys move, ⏎ picks, Esc
/// closes it. Every other key is swallowed. The key arrives raw, before
/// `handle_press` maps ^D, ^U and `gg`, so they are read here.
fn picker_key(d: &mut ConnectionDialog, key: KeyEvent, vim: bool, pending_g: &mut bool) {
    let Some(at) = d.picker else {
        return;
    };
    let waiting = std::mem::take(pending_g);
    let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
    let alt = key.modifiers.contains(KeyModifiers::ALT);
    let page = match d.picker_rows.get() {
        0 => PICKER_PAGE,
        n => n,
    };
    let half = isize::try_from(page.div_ceil(2)).unwrap_or(isize::MAX);
    let step = match key.code {
        KeyCode::Esc => {
            d.picker = None;
            return;
        }
        KeyCode::Enter if key.modifiers.is_empty() => {
            if let Some(t) = d.types.get(at) {
                d.conn_type = TextBox::one_line(&t.id);
            }
            d.picker = None;
            d.error = None;
            return;
        }
        KeyCode::Char('d') if ctrl => Some(Step::Page(half)),
        KeyCode::Char('u') if ctrl => Some(Step::Page(-half)),
        KeyCode::Char('g') if !ctrl && !alt => {
            *pending_g = !waiting;
            waiting.then_some(Step::Top)
        }
        code => list_step(code, vim, page),
    };
    if let Some(step) = step {
        d.picker = Some(land(at, d.types.len(), step));
    }
}

/// Ctrl-E opens the extra in the editor, whatever field has focus and even
/// while the extra is hidden. The editor may keep its own copy, so it always warns.
fn edit_in_editor(model: &mut Model) {
    let Some(Dialog::ConnectionEdit(d)) = &model.ui.dialog else {
        return;
    };
    let text = d.extra.text();
    let request = edit_request(model, "value-", ".txt", &text, "the extra");
    let Some(Dialog::ConnectionEdit(d)) = &mut model.ui.dialog else {
        return;
    };
    match request {
        Ok(r) => {
            d.editor_warned = true;
            d.error = None;
            model.ui.terminal_requests.push(r);
        }
        Err(e) => d.error = Some(e),
    }
}

/// The editor closed on the extra's file.
pub fn edited(model: &mut Model, text: Result<String, String>) {
    let Some(Dialog::ConnectionEdit(d)) = &mut model.ui.dialog else {
        return;
    };
    match text {
        Ok(after) => {
            let extra = from_editor(&d.extra.text(), &after);
            d.extra.set_text(&extra);
            d.error = None;
        }
        Err(e) => d.error = Some(e),
    }
}

/// A paste while a connection dialog is open. It goes into the focused box of
/// the form (the port keeps only digits, and the password drops trailing line
/// breaks) and is dropped everywhere else, so it can't answer a prompt. False
/// when no connection dialog is open.
pub fn paste(model: &mut Model, text: &str) -> bool {
    match &mut model.ui.dialog {
        Some(Dialog::ConnectionDelete(_)) => true,
        Some(Dialog::ConnectionEdit(d)) => {
            if d.stage == EditStage::Editing && !d.loading && d.picker.is_none() {
                d.error = None;
                match d.focus {
                    ConnectionField::Port => {
                        let digits: String = text.chars().filter(char::is_ascii_digit).collect();
                        edit_box(d, |b| b.paste(&digits));
                    }
                    ConnectionField::Password => {
                        let text = text.trim_end_matches(['\r', '\n']);
                        edit_box(d, |b| b.paste(text));
                    }
                    _ => edit_box(d, |b| b.paste(text)),
                }
            }
            true
        }
        _ => false,
    }
}

/// Runs `f` on the focused box, unless it is the type (set only by the
/// picker), a hidden extra or the fixed id of an edit.
fn edit_box(d: &mut ConnectionDialog, f: impl FnOnce(&mut TextBox)) {
    let hidden = d.extra_hidden();
    let fixed = d.opened.is_some();
    match d.focus {
        ConnectionField::Id if !fixed => f(&mut d.id),
        ConnectionField::Id => {}
        ConnectionField::Type => {}
        ConnectionField::Host => f(&mut d.host),
        ConnectionField::Schema => f(&mut d.schema),
        ConnectionField::Login => f(&mut d.login),
        ConnectionField::Password => f(&mut d.password),
        ConnectionField::Port => f(&mut d.port),
        ConnectionField::Description => f(&mut d.description),
        ConnectionField::Extra if !hidden => f(&mut d.extra),
        ConnectionField::Extra => {}
    }
}

fn step_focus(d: &mut ConnectionDialog, forward: bool) {
    let fields = if d.opened.is_some() {
        &ALL[1..]
    } else {
        &ALL[..]
    };
    let n = fields.len();
    let at = fields.iter().position(|f| *f == d.focus).unwrap_or(0);
    let to = if forward { at + 1 } else { at + n - 1 };
    d.focus = fields[to % n];
}

/// Ctrl-S, or ⏎ on a one-line field. The review is reachable only after
/// `check` passes.
fn open_review(model: &mut Model) {
    let Some(Dialog::ConnectionEdit(d)) = &mut model.ui.dialog else {
        return;
    };
    if let Err(e) = check(d.opened.as_ref(), &d.form()) {
        d.error = Some(e);
        return;
    }
    d.stage = EditStage::Review;
    d.scroll = 0;
    d.error = None;
}

/// The write the dialog describes, or `None` when it changes nothing or the
/// form fails `check`.
fn request(d: &ConnectionDialog) -> Option<Request> {
    let form = d.form();
    check(d.opened.as_ref(), &form).ok()?;
    match &d.opened {
        Some(opened) => edit(opened, &form).map(|edit| Request::EditConnection {
            opened: opened.clone(),
            edit,
        }),
        None => Some(Request::AddConnection {
            connection: new_connection(&form),
        }),
    }
}

fn send(model: &mut Model) {
    let Some(Dialog::ConnectionEdit(d)) = &mut model.ui.dialog else {
        return;
    };
    let Some(request) = request(d) else {
        return;
    };
    d.stage = EditStage::Sending;
    d.error = None;
    let instance = d.instance;
    start_write(model, instance, request);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::airflow::client::{ClientError, ConnChange};
    use crate::handlers::actions::tests::{feed, info, model_with, refreshes, toasts};
    use crate::handlers::keyboard::handle_key;
    use crate::logic::banner::short_phrase;
    use crate::logic::connection_edit::form_of;
    use crate::model::ui::ConnectionDelete;
    use crate::model::{Detail, Loaded, Screen, Tab, ToastKind, WorkerCommand};
    use crate::services::instance::{Item, ItemWrite, RequestKey, ResponseBody, Stop};

    fn conn(id: &str, extra: Option<&str>) -> Connection {
        Connection {
            connection_id: id.into(),
            conn_type: "postgres".into(),
            host: Some("db.example".into()),
            schema: Some("public".into()),
            login: Some("me".into()),
            port: Some(5432),
            description: Some("main".into()),
            extra: extra.map(Into::into),
        }
    }

    fn listed() -> Vec<Connection> {
        vec![
            conn("write_a", Some("{\"k\":\"v\"}")),
            conn("write_plain", None),
            conn("write/b", None),
            conn("write_c", None),
        ]
    }

    fn on_connections(production: bool, read_only: bool) -> Model {
        let mut m = model_with(production, read_only);
        m.open_tab(Tab::Connections);
        feed(&mut m, 0, ResponseBody::Connections(listed()));
        m.outbox.clear();
        m
    }

    fn select(m: &mut Model, row: usize) {
        if let Screen::Connections { selected } = m.nav.base_mut() {
            *selected = row;
        }
    }

    fn editing(production: bool, row: usize) -> Model {
        let mut m = on_connections(production, false);
        select(&mut m, row);
        open_edit(&mut m);
        feed(
            &mut m,
            0,
            ResponseBody::Connection(Box::new(listed()[row].clone())),
        );
        m.outbox.clear();
        m
    }

    fn press(m: &mut Model, code: KeyCode) {
        handle_key(m, KeyEvent::new(code, KeyModifiers::NONE));
    }

    fn ctrl(m: &mut Model, c: char) {
        handle_key(m, KeyEvent::new(KeyCode::Char(c), KeyModifiers::CONTROL));
    }

    fn typed(m: &mut Model, text: &str) {
        for c in text.chars() {
            press(m, KeyCode::Char(c));
        }
    }

    fn dialog(m: &Model) -> &ConnectionDialog {
        match &m.ui.dialog {
            Some(Dialog::ConnectionEdit(d)) => d,
            other => panic!("no connection dialog: {other:?}"),
        }
    }

    fn writes(m: &Model) -> Vec<Request> {
        m.outbox
            .iter()
            .filter_map(|c| match c {
                WorkerCommand::Send { request, .. } if request.is_write() => Some(request.clone()),
                _ => None,
            })
            .collect()
    }

    fn focus_on(m: &mut Model, field: ConnectionField) {
        for _ in 0..10 {
            if dialog(m).focus == field {
                return;
            }
            press(m, KeyCode::Tab);
        }
        panic!("can't reach {field:?}");
    }

    /// Sets the type box directly, leaving the focus where it is.
    fn set_type(m: &mut Model, id: &str) {
        if let Some(Dialog::ConnectionEdit(d)) = &mut m.ui.dialog {
            d.conn_type = TextBox::one_line(id);
        }
    }

    fn event(m: &mut Model, key: KeyEvent) {
        handle_key(m, key);
    }

    fn delete_dialog(m: &Model) -> &ConnectionDelete {
        match &m.ui.dialog {
            Some(Dialog::ConnectionDelete(d)) => d,
            other => panic!("no delete dialog: {other:?}"),
        }
    }

    fn answer(m: &mut Model, connection: Connection) {
        feed(m, 0, ResponseBody::Connection(Box::new(connection)));
    }

    /// Every fresh `LoadConnection`: `(instance, id)`.
    fn fresh_loads(m: &Model) -> Vec<(usize, String)> {
        m.outbox
            .iter()
            .filter_map(|c| match c {
                WorkerCommand::SendFresh {
                    instance,
                    request: Request::LoadConnection(id),
                } => Some((*instance, id.clone())),
                _ => None,
            })
            .collect()
    }

    /// The instances a foreground `LoadConnections` went to.
    fn list_reloads(m: &Model) -> Vec<usize> {
        m.outbox
            .iter()
            .filter_map(|c| match c {
                WorkerCommand::Send {
                    instance,
                    request: Request::LoadConnections,
                }
                | WorkerCommand::SendFresh {
                    instance,
                    request: Request::LoadConnections,
                } => Some(*instance),
                _ => None,
            })
            .collect()
    }

    fn error(text: &str) -> Vec<(String, ToastKind)> {
        vec![(text.to_string(), ToastKind::Error)]
    }

    fn row(m: &Model) -> usize {
        match m.nav.base() {
            Screen::Connections { selected } => *selected,
            other => panic!("not on Connections: {other:?}"),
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

    fn write_key(m: &Model) -> RequestKey {
        writes(m)[0].key()
    }

    /// `write_c`'s host changed to "db.example2" and sent on `demo`.
    fn saving() -> Model {
        let mut m = editing(false, 3);
        focus_on(&mut m, ConnectionField::Host);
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

    /// `write_new` of type http sent on `demo`.
    fn adding() -> Model {
        let mut m = on_connections(false, false);
        press(&mut m, KeyCode::Char('a'));
        typed(&mut m, "write_new");
        set_type(&mut m, "http");
        ctrl(&mut m, 's');
        press(&mut m, KeyCode::Char('y'));
        assert_eq!(writes(&m).len(), 1);
        m
    }

    /// `adding` with the outbox emptied.
    fn sent_add() -> Model {
        let mut m = adding();
        m.outbox.clear();
        m
    }

    /// `d` on `row`, with Airflow's copy, the same as the list's, fed back
    /// and the outbox emptied.
    fn delete_open(production: bool, row: usize) -> Model {
        let mut m = on_connections(production, false);
        select(&mut m, row);
        press(&mut m, KeyCode::Char('d'));
        answer(&mut m, listed()[row].clone());
        m.outbox.clear();
        m
    }

    /// The delete of `row` sent on `demo`.
    fn deleting(row: usize) -> Model {
        let mut m = delete_open(false, row);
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

    fn answer_written(m: &mut Model, id: &str, write: ItemWrite) {
        let key = id.into();
        let item = Item::Connection;
        feed(m, 0, ResponseBody::ItemWritten { item, key, write });
    }

    fn answer_stopped(m: &mut Model, id: &str, write: ItemWrite, stop: Stop) {
        let key = id.into();
        let item = Item::Connection;
        feed(
            m,
            0,
            ResponseBody::ItemStopped {
                item,
                key,
                write,
                stop,
            },
        );
    }

    fn answer_failed(m: &mut Model, request: RequestKey, error: ClientError) {
        feed(m, 0, ResponseBody::Error { request, error });
    }

    fn on_type(m: &mut Model) {
        focus_on(m, ConnectionField::Type);
    }

    #[test]
    fn enter_on_the_type_field_opens_the_picker() {
        let mut m = on_connections(false, false);
        press(&mut m, KeyCode::Char('a'));
        on_type(&mut m);
        press(&mut m, KeyCode::Enter);
        assert_eq!(dialog(&m).picker, Some(0));
        assert_eq!(dialog(&m).stage, EditStage::Editing);
    }

    #[test]
    fn the_picker_moves_picks_and_cancels() {
        let mut m = on_connections(false, false);
        press(&mut m, KeyCode::Char('a'));
        on_type(&mut m);
        press(&mut m, KeyCode::Enter);
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Down);
        assert_eq!(dialog(&m).picker, Some(2));
        press(&mut m, KeyCode::Enter);
        let want = dialog(&m).types[2].id.clone();
        assert_eq!(dialog(&m).conn_type.text(), want);
        assert_eq!(dialog(&m).picker, None);

        press(&mut m, KeyCode::Enter);
        assert_eq!(dialog(&m).picker, Some(2));
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Esc);
        assert_eq!(dialog(&m).picker, None);
        assert_eq!(dialog(&m).conn_type.text(), want);
        assert!(m.ui.dialog.is_some());
    }

    #[test]
    fn the_picker_swallows_other_keys_and_pastes() {
        let mut m = on_connections(false, false);
        press(&mut m, KeyCode::Char('a'));
        typed(&mut m, "write_new");
        on_type(&mut m);
        press(&mut m, KeyCode::Enter);
        typed(&mut m, "xyz");
        press(&mut m, KeyCode::Tab);
        ctrl(&mut m, 's');
        ctrl(&mut m, 'e');
        ctrl(&mut m, 't');
        assert!(paste(&mut m, "zzz"));
        let d = dialog(&m);
        assert_eq!(d.picker, Some(0));
        assert_eq!(d.focus, ConnectionField::Type);
        assert_eq!(d.stage, EditStage::Editing);
        assert_eq!(d.conn_type.text(), "");
        assert_eq!(d.id.text(), "write_new");
        assert!(m.outbox.is_empty());
        assert!(m.ui.terminal_requests.is_empty());
    }

    #[test]
    fn typing_and_pasting_into_the_type_do_nothing() {
        let mut m = editing(false, 1);
        assert_eq!(dialog(&m).focus, ConnectionField::Type);
        typed(&mut m, "zz");
        press(&mut m, KeyCode::Backspace);
        press(&mut m, KeyCode::Delete);
        ctrl(&mut m, 'u');
        assert!(paste(&mut m, "pasted"));
        assert_eq!(dialog(&m).conn_type.text(), "postgres");
        assert_eq!(dialog(&m).picker, None);
    }

    #[test]
    fn a_custom_type_stays_and_is_not_sent() {
        let mut m = on_connections(false, false);
        select(&mut m, 3);
        open_edit(&mut m);
        let mut c = listed()[3].clone();
        c.conn_type = "custom_x".into();
        feed(&mut m, 0, ResponseBody::Connection(Box::new(c)));
        m.outbox.clear();
        let d = dialog(&m);
        let at = d.types.iter().position(|t| t.id == "custom_x").unwrap();
        assert_eq!(d.types[at].name, "custom_x");
        press(&mut m, KeyCode::Enter);
        assert_eq!(dialog(&m).picker, Some(at));
        press(&mut m, KeyCode::Esc);
        focus_on(&mut m, ConnectionField::Host);
        typed(&mut m, "2");
        ctrl(&mut m, 's');
        press(&mut m, KeyCode::Enter);
        let sent = writes(&m);
        let Request::EditConnection { edit, .. } = &sent[0] else {
            panic!("not an edit: {sent:?}");
        };
        assert_eq!(
            edit.changes,
            vec![ConnChange::Host(Some("db.example2".into()))]
        );
    }

    #[test]
    fn enter_on_the_type_field_never_sends() {
        let mut m = editing(true, 1);
        assert_eq!(dialog(&m).focus, ConnectionField::Type);
        press(&mut m, KeyCode::Enter);
        press(&mut m, KeyCode::Enter);
        assert!(writes(&m).is_empty());
        assert_eq!(dialog(&m).stage, EditStage::Editing);
        assert_eq!(dialog(&m).picker, None);
    }

    #[test]
    fn an_add_without_a_type_says_pick() {
        let mut m = on_connections(false, false);
        press(&mut m, KeyCode::Char('a'));
        typed(&mut m, "write_new");
        ctrl(&mut m, 's');
        assert_eq!(dialog(&m).error.as_deref(), Some("Pick a connection type."));
        assert_eq!(dialog(&m).stage, EditStage::Editing);
    }

    #[test]
    fn types_in_use_join_the_list() {
        let mut m = model_with(false, false);
        m.open_tab(Tab::Connections);
        let mut list = listed();
        list[0].conn_type = "custom_y".into();
        feed(&mut m, 0, ResponseBody::Connections(list));
        press(&mut m, KeyCode::Char('a'));
        assert!(dialog(&m).types.iter().any(|t| t.id == "custom_y"));
        assert!(dialog(&m).types.iter().any(|t| t.id == "postgres"));
    }

    fn set_extra(m: &mut Model, text: &str) {
        if let Some(Dialog::ConnectionEdit(d)) = &mut m.ui.dialog {
            d.extra = TextBox::multi_line(text);
        }
    }

    #[test]
    fn t_inserts_the_sample_into_an_empty_extra() {
        let mut m = on_connections(false, false);
        press(&mut m, KeyCode::Char('a'));
        on_type(&mut m);
        set_type(&mut m, "aws");
        ctrl(&mut m, 't');
        let want = crate::logic::conn_types::sample("aws").unwrap();
        assert_eq!(dialog(&m).extra.text(), want);
        assert_eq!(dialog(&m).focus, ConnectionField::Extra);
        assert_eq!(dialog(&m).error, None);
    }

    #[test]
    fn t_refuses_a_non_empty_extra_and_does_nothing_without_a_sample() {
        let mut m = on_connections(false, false);
        press(&mut m, KeyCode::Char('a'));
        on_type(&mut m);
        set_type(&mut m, "aws");
        set_extra(&mut m, "{}");
        ctrl(&mut m, 't');
        assert_eq!(
            dialog(&m).error.as_deref(),
            Some("^T needs an empty extra. Empty it with ^U first.")
        );
        assert_eq!(dialog(&m).extra.text(), "{}");
        assert_eq!(dialog(&m).focus, ConnectionField::Type);

        let mut m = on_connections(false, false);
        press(&mut m, KeyCode::Char('a'));
        on_type(&mut m);
        set_type(&mut m, "http");
        ctrl(&mut m, 't');
        assert_eq!(dialog(&m).extra.text(), "");
        assert_eq!(dialog(&m).error, None);
        assert_eq!(dialog(&m).focus, ConnectionField::Type);
    }

    #[test]
    fn t_puts_the_cursor_at_the_start_of_the_extra() {
        let mut m = on_connections(false, false);
        press(&mut m, KeyCode::Char('a'));
        on_type(&mut m);
        set_type(&mut m, "aws");
        ctrl(&mut m, 't');
        assert_eq!(dialog(&m).extra.cursor(), (0, 0));
    }

    #[test]
    fn t_on_a_hidden_extra_says_to_show_it_first() {
        let mut m = editing(false, 0);
        set_type(&mut m, "aws");
        assert!(dialog(&m).extra_hidden());
        ctrl(&mut m, 't');
        assert_eq!(
            dialog(&m).error.as_deref(),
            Some("^T needs an empty extra. Show it with ^R, then empty it with ^U.")
        );
        ctrl(&mut m, 'r');
        ctrl(&mut m, 't');
        assert_eq!(
            dialog(&m).error.as_deref(),
            Some("^T needs an empty extra. Empty it with ^U first.")
        );
        assert_eq!(dialog(&m).extra.text(), "{\"k\":\"v\"}");
    }

    #[test]
    fn t_treats_whitespace_as_empty() {
        let mut m = on_connections(false, false);
        press(&mut m, KeyCode::Char('a'));
        on_type(&mut m);
        set_type(&mut m, "aws");
        set_extra(&mut m, " \n ");
        ctrl(&mut m, 't');
        assert_eq!(
            dialog(&m).extra.text(),
            crate::logic::conn_types::sample("aws").unwrap()
        );
    }

    #[test]
    fn a_page_key_moves_the_picker_by_a_page() {
        let mut m = on_connections(false, false);
        press(&mut m, KeyCode::Char('a'));
        on_type(&mut m);
        press(&mut m, KeyCode::Enter);
        press(&mut m, KeyCode::PageDown);
        assert_eq!(dialog(&m).picker, Some(10));
        press(&mut m, KeyCode::End);
        assert_eq!(dialog(&m).picker, Some(dialog(&m).types.len() - 1));
        press(&mut m, KeyCode::Home);
        assert_eq!(dialog(&m).picker, Some(0));
    }

    #[test]
    fn ctrl_d_ctrl_u_and_gg_move_the_picker() {
        let mut m = on_connections(false, false);
        press(&mut m, KeyCode::Char('a'));
        on_type(&mut m);
        press(&mut m, KeyCode::Enter);
        ctrl(&mut m, 'd');
        assert_eq!(dialog(&m).picker, Some(5));
        ctrl(&mut m, 'd');
        assert_eq!(dialog(&m).picker, Some(10));
        ctrl(&mut m, 'u');
        assert_eq!(dialog(&m).picker, Some(5));
        press(&mut m, KeyCode::Char('g'));
        assert_eq!(dialog(&m).picker, Some(5));
        press(&mut m, KeyCode::Char('g'));
        assert_eq!(dialog(&m).picker, Some(0));

        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Char('g'));
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Char('g'));
        assert_eq!(dialog(&m).picker, Some(2));
        assert!(m.ui.pending_g);
        press(&mut m, KeyCode::Esc);
        assert!(!m.ui.pending_g);
        assert_eq!(dialog(&m).picker, None);
        assert_eq!(dialog(&m).conn_type.text(), "");
    }

    #[test]
    fn a_on_a_read_only_instance_toasts_and_opens_nothing() {
        let mut m = on_connections(false, true);
        press(&mut m, KeyCode::Char('a'));
        assert!(m.ui.dialog.is_none());
        assert_eq!(
            toasts(&m),
            vec![("This instance is read-only.".to_string(), ToastKind::Info)]
        );
    }

    #[test]
    fn e_opens_loading_then_fills_from_airflow() {
        let mut m = on_connections(false, false);
        select(&mut m, 1);
        press(&mut m, KeyCode::Char('e'));
        let d = dialog(&m);
        assert!(d.loading);
        assert_eq!(d.id.text(), "write_plain");
        assert!(m.outbox.iter().any(|c| matches!(
            c,
            WorkerCommand::SendFresh {
                request: Request::LoadConnection(id),
                ..
            } if id == "write_plain"
        )));
        feed(
            &mut m,
            0,
            ResponseBody::Connection(Box::new(listed()[1].clone())),
        );
        let d = dialog(&m);
        assert!(!d.loading);
        assert_eq!(d.focus, ConnectionField::Type);
        let f = form_of(&listed()[1]);
        let now = d.form();
        assert_eq!(now.id, f.id);
        assert_eq!(now.conn_type, f.conn_type);
        assert_eq!(now.host, f.host);
        assert_eq!(now.schema, f.schema);
        assert_eq!(now.login, f.login);
        assert_eq!(now.port, f.port);
        assert_eq!(now.description, f.description);
        assert_eq!(now.extra, f.extra);
        assert_eq!(now.password, "");
    }

    #[test]
    fn e_on_an_id_with_a_slash_toasts() {
        let mut m = on_connections(false, false);
        select(&mut m, 2);
        press(&mut m, KeyCode::Char('e'));
        assert!(m.ui.dialog.is_none());
        assert_eq!(
            toasts(&m),
            vec![(
                "airbud can't change an id with / in it. Press W to change it in the web UI."
                    .to_string(),
                ToastKind::Info
            )]
        );
    }

    #[test]
    fn e_on_a_gone_connection_closes_and_reloads() {
        let mut m = on_connections(false, false);
        press(&mut m, KeyCode::Char('e'));
        m.outbox.clear();
        feed(
            &mut m,
            0,
            ResponseBody::Error {
                request: crate::services::instance::RequestKey::Connection("write_a".into()),
                error: ClientError::NotFound,
            },
        );
        assert!(m.ui.dialog.is_none());
        assert_eq!(
            toasts(&m),
            vec![("write_a no longer exists.".to_string(), ToastKind::Error)]
        );
        assert!(m.outbox.iter().any(|c| matches!(
            c,
            WorkerCommand::SendFresh {
                request: Request::LoadConnections,
                ..
            }
        )));
    }

    #[test]
    fn tab_walks_the_fields_and_skips_the_fixed_id() {
        let mut m = editing(false, 1);
        let mut seen = vec![dialog(&m).focus];
        for _ in 0..8 {
            press(&mut m, KeyCode::Tab);
            seen.push(dialog(&m).focus);
        }
        assert_eq!(
            seen,
            ALL[1..]
                .iter()
                .chain([&ALL[1]])
                .copied()
                .collect::<Vec<_>>()
        );
        press(&mut m, KeyCode::BackTab);
        assert_eq!(dialog(&m).focus, ConnectionField::Extra);

        let mut m = on_connections(false, false);
        press(&mut m, KeyCode::Char('a'));
        assert_eq!(dialog(&m).focus, ConnectionField::Id);
        press(&mut m, KeyCode::BackTab);
        assert_eq!(dialog(&m).focus, ConnectionField::Extra);
        press(&mut m, KeyCode::Tab);
        assert_eq!(dialog(&m).focus, ConnectionField::Id);
        typed(&mut m, "new");
        assert_eq!(dialog(&m).id.text(), "new");
    }

    #[test]
    fn the_fixed_id_takes_no_typing() {
        let mut m = editing(false, 1);
        m.ui.dialog = match m.ui.dialog.take() {
            Some(Dialog::ConnectionEdit(mut d)) => {
                d.focus = ConnectionField::Id;
                Some(Dialog::ConnectionEdit(d))
            }
            other => other,
        };
        typed(&mut m, "zz");
        assert_eq!(dialog(&m).id.text(), "write_plain");
    }

    #[test]
    fn the_port_takes_only_digits() {
        let mut m = on_connections(false, false);
        press(&mut m, KeyCode::Char('a'));
        focus_on(&mut m, ConnectionField::Port);
        typed(&mut m, "8a0");
        assert_eq!(dialog(&m).port.text(), "80");
    }

    #[test]
    fn a_hidden_extra_takes_no_typing_until_ctrl_r() {
        let mut m = editing(false, 0);
        focus_on(&mut m, ConnectionField::Extra);
        assert!(dialog(&m).extra_hidden());
        typed(&mut m, "x");
        assert_eq!(dialog(&m).extra.text(), "{\"k\":\"v\"}");
        ctrl(&mut m, 'r');
        assert!(!dialog(&m).extra_hidden());
        typed(&mut m, "x");
        assert_eq!(dialog(&m).extra.text(), "{\"k\":\"v\"}x");
    }

    #[test]
    fn an_add_extra_is_never_hidden() {
        let mut m = on_connections(false, false);
        press(&mut m, KeyCode::Char('a'));
        focus_on(&mut m, ConnectionField::Extra);
        assert!(!dialog(&m).extra_hidden());
        typed(&mut m, "{}");
        assert_eq!(dialog(&m).extra.text(), "{}");
    }

    #[test]
    fn an_edit_with_an_empty_extra_is_not_hidden() {
        let m = editing(false, 1);
        assert!(!dialog(&m).extra_hidden());
    }

    #[test]
    fn ctrl_s_shows_the_form_errors() {
        let mut m = on_connections(false, false);
        press(&mut m, KeyCode::Char('a'));
        ctrl(&mut m, 's');
        assert_eq!(dialog(&m).error.as_deref(), Some("Type an id first."));
        assert_eq!(dialog(&m).stage, EditStage::Editing);

        let mut m = editing(false, 1);
        set_type(&mut m, "");
        ctrl(&mut m, 's');
        assert_eq!(dialog(&m).error.as_deref(), Some("Pick a connection type."));
        assert_eq!(dialog(&m).stage, EditStage::Editing);

        let mut m = editing(false, 1);
        focus_on(&mut m, ConnectionField::Extra);
        typed(&mut m, "{\"a\":\"***\"}");
        ctrl(&mut m, 's');
        assert!(
            dialog(&m)
                .error
                .as_deref()
                .is_some_and(|e| e.starts_with("The extra still has hidden values (***)."))
        );
        assert_eq!(dialog(&m).stage, EditStage::Editing);
    }

    #[test]
    fn a_wrong_key_on_production_says_only_y_confirms() {
        use crate::handlers::actions::tests::says;
        use crate::logic::actions::{PRODUCTION_BACK, PRODUCTION_CANCELLED};
        let mut m = editing(true, 1);
        focus_on(&mut m, ConnectionField::Host);
        typed(&mut m, "2");
        ctrl(&mut m, 's');
        press(&mut m, KeyCode::Enter);
        assert_eq!(dialog(&m).stage, EditStage::Editing);
        assert!(says(&m, PRODUCTION_BACK));
        let mut m = editing(true, 1);
        focus_on(&mut m, ConnectionField::Host);
        typed(&mut m, "2");
        ctrl(&mut m, 's');
        press(&mut m, KeyCode::Esc);
        assert!(!says(&m, PRODUCTION_BACK), "Esc is a plain way back");

        let mut m = on_connections(true, false);
        select(&mut m, 3);
        press(&mut m, KeyCode::Char('d'));
        answer(&mut m, listed()[3].clone());
        press(&mut m, KeyCode::Enter);
        assert_eq!(m.ui.dialog, None);
        assert!(says(&m, PRODUCTION_CANCELLED));
        let mut m = on_connections(true, false);
        select(&mut m, 3);
        press(&mut m, KeyCode::Char('d'));
        answer(&mut m, listed()[3].clone());
        press(&mut m, KeyCode::Esc);
        assert!(!says(&m, PRODUCTION_CANCELLED), "Esc is a plain cancel");
    }

    #[test]
    fn production_review_sends_only_on_y() {
        let mut m = editing(true, 1);
        focus_on(&mut m, ConnectionField::Host);
        typed(&mut m, "2");
        ctrl(&mut m, 's');
        assert_eq!(dialog(&m).stage, EditStage::Review);
        press(&mut m, KeyCode::Enter);
        assert_eq!(dialog(&m).stage, EditStage::Editing);
        assert!(writes(&m).is_empty());
        ctrl(&mut m, 's');
        press(&mut m, KeyCode::Char('y'));
        let sent = writes(&m);
        assert_eq!(sent.len(), 1);
        let Request::EditConnection { edit, .. } = &sent[0] else {
            panic!("not an edit: {:?}", sent[0]);
        };
        assert_eq!(
            edit.changes,
            vec![ConnChange::Host(Some("db.example2".into()))]
        );
        assert_eq!(dialog(&m).stage, EditStage::Sending);
        assert!(m.instances[0].write_in_flight);
    }

    #[test]
    fn other_instances_send_on_enter_in_the_review() {
        let mut m = editing(false, 1);
        focus_on(&mut m, ConnectionField::Host);
        typed(&mut m, "2");
        ctrl(&mut m, 's');
        press(&mut m, KeyCode::Enter);
        assert_eq!(writes(&m).len(), 1);
        assert!(m.instances[0].write_in_flight);
    }

    #[test]
    fn nothing_changed_means_y_does_nothing() {
        let mut m = editing(false, 1);
        ctrl(&mut m, 's');
        assert_eq!(dialog(&m).stage, EditStage::Review);
        press(&mut m, KeyCode::Char('y'));
        assert!(writes(&m).is_empty());
        assert_eq!(dialog(&m).stage, EditStage::Review);
        assert!(!m.instances[0].write_in_flight);
    }

    #[test]
    fn a_typed_password_is_sent_and_a_blank_one_is_not() {
        let mut m = editing(false, 1);
        focus_on(&mut m, ConnectionField::Host);
        typed(&mut m, "2");
        ctrl(&mut m, 's');
        press(&mut m, KeyCode::Char('y'));
        let Request::EditConnection { edit, .. } = &writes(&m)[0] else {
            panic!("not an edit");
        };
        assert!(
            !edit
                .changes
                .iter()
                .any(|c| matches!(c, ConnChange::Password(_)))
        );

        let mut m = editing(false, 1);
        focus_on(&mut m, ConnectionField::Password);
        typed(&mut m, "pw");
        ctrl(&mut m, 's');
        press(&mut m, KeyCode::Char('y'));
        let Request::EditConnection { edit, .. } = &writes(&m)[0] else {
            panic!("not an edit");
        };
        assert_eq!(edit.changes, vec![ConnChange::Password("pw".into())]);
    }

    #[test]
    fn an_add_sends_every_filled_field() {
        let mut m = on_connections(false, false);
        press(&mut m, KeyCode::Char('a'));
        typed(&mut m, "write_new");
        set_type(&mut m, "http");
        ctrl(&mut m, 's');
        press(&mut m, KeyCode::Enter);
        let sent = writes(&m);
        let Some(Request::AddConnection { connection }) = sent.first() else {
            panic!("not an add: {sent:?}");
        };
        assert_eq!(connection.connection_id, "write_new");
        assert_eq!(connection.conn_type, "http");
    }

    #[test]
    fn the_dialog_debug_hides_the_password_and_extra() {
        let mut m = editing(false, 0);
        focus_on(&mut m, ConnectionField::Password);
        typed(&mut m, "hunter2");
        let text = format!("{:?}", m.ui.dialog);
        assert!(!text.contains("hunter2"));
        assert!(!text.contains("\"k\""));
    }

    #[test]
    fn a_save_toasts_reloads_and_selects_the_id() {
        let mut m = sent_save();
        answer_written(&mut m, "write_c", ItemWrite::Saved);
        assert_eq!(m.ui.dialog, None);
        assert_eq!(toasts(&m), info("Saved write_c."));
        assert_eq!(list_reloads(&m), [0]);
        assert!(!m.instances[0].write_in_flight);
        let mut reloaded = listed();
        reloaded.insert(0, conn("write_0", None));
        feed(&mut m, 0, ResponseBody::Connections(reloaded));
        assert_eq!(row(&m), 4, "the cursor follows write_c");
        let mut later = listed();
        later.insert(0, conn("write_00", None));
        later.insert(0, conn("write_000", None));
        feed(&mut m, 0, ResponseBody::Connections(later));
        assert_eq!(row(&m), 4, "a later list keeps the row number");

        let mut m = sent_add();
        answer_written(&mut m, "write_new", ItemWrite::Added);
        assert_eq!(m.ui.dialog, None);
        assert_eq!(toasts(&m), info("Added write_new."));
        assert_eq!(list_reloads(&m), [0]);
        assert!(!m.instances[0].write_in_flight);
        let mut reloaded = listed();
        reloaded.insert(2, conn("write_new", None));
        feed(&mut m, 0, ResponseBody::Connections(reloaded));
        assert_eq!(row(&m), 2);
    }

    #[test]
    fn changed_gone_and_check_failed_toast_and_reload() {
        let phrase = short_phrase(&ClientError::Timeout);
        let cases = [
            (
                Stop::Changed,
                "Someone changed write_c since you opened it. Nothing was saved.".to_string(),
                "Someone changed write_c since you opened it. Nothing was deleted.".to_string(),
                false,
            ),
            (
                Stop::Gone,
                "write_c no longer exists. Nothing was saved.".to_string(),
                "write_c no longer exists. Nothing was deleted.".to_string(),
                false,
            ),
            (
                Stop::CheckFailed(ClientError::Timeout),
                format!("Couldn't check write_c before saving: {phrase}. Nothing was saved."),
                format!("Couldn't check write_c before deleting: {phrase}. Nothing was deleted."),
                true,
            ),
        ];
        for (stop, saved, deleted, recorded) in cases {
            for (mut m, write, text, name) in [
                (
                    sent_save(),
                    ItemWrite::Saved,
                    saved,
                    "Saving connection write_c",
                ),
                (
                    sent_delete(3),
                    ItemWrite::Deleted,
                    deleted,
                    "Deleting connection write_c",
                ),
            ] {
                let case = format!("{stop:?} {write:?}");
                answer_stopped(&mut m, "write_c", write, stop.clone());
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
    fn a_409_on_an_add_shows_in_the_form() {
        let exists = "A connection named write_new already exists.";
        let conflict = ClientError::Http {
            status: 409,
            body: r#"{"detail":"Connection already exist. ID: write_new","status":409,"title":"Conflict","type":"x"}"#.into(),
        };
        let add_key = write_key(&adding());
        let mut m = sent_add();
        answer_failed(&mut m, add_key.clone(), conflict.clone());
        let d = dialog(&m);
        assert_eq!(d.stage, EditStage::Editing);
        assert_eq!(d.error.as_deref(), Some(exists));
        assert_eq!(
            (d.id.text(), d.conn_type.text()),
            ("write_new".into(), "http".into()),
            "edits kept"
        );
        assert!(m.ui.toasts.is_empty());
        assert_eq!(what(&m), ["Adding connection write_new"]);
        assert!(list_reloads(&m).is_empty());
        assert!(!m.instances[0].write_in_flight);

        let mut m = sent_add();
        press(&mut m, KeyCode::Esc);
        answer_failed(&mut m, add_key, conflict);
        assert_eq!(m.ui.dialog, None);
        assert_eq!(toasts(&m), error(exists));
        assert!(!m.instances[0].write_in_flight);

        let mut m = sent_add();
        answer_stopped(&mut m, "write_new", ItemWrite::Added, Stop::Exists);
        assert_eq!(dialog(&m).stage, EditStage::Editing);
        assert_eq!(dialog(&m).error.as_deref(), Some(exists));
        assert!(m.ui.toasts.is_empty());
        assert!(m.errors.entries().is_empty());
        assert!(list_reloads(&m).is_empty());
        assert!(!m.instances[0].write_in_flight);
    }

    #[test]
    fn each_failure_has_its_sentence() {
        let cases = [
            (
                ClientError::Forbidden,
                "Airflow says your role can't do this. Changing variables and connections needs the Op role or higher.",
                false,
            ),
            (ClientError::NotFound, "write_c no longer exists.", true),
            (
                ClientError::Timeout,
                "Airflow did not answer. The change to write_c may or may not have happened. airbud will reload it to check.",
                true,
            ),
            (
                ClientError::Connect("refused".into()),
                "Could not reach Airflow. Nothing changed.",
                false,
            ),
        ];
        let save_key = write_key(&saving());
        for (fail, text, reloads) in cases {
            let mut m = sent_save();
            answer_failed(&mut m, save_key.clone(), fail.clone());
            assert_eq!(m.ui.dialog, None, "{fail:?}");
            assert_eq!(toasts(&m), error(text), "{fail:?}");
            assert_eq!(list_reloads(&m), if reloads { vec![0] } else { vec![] });
            assert_eq!(what(&m), ["Saving connection write_c"], "{fail:?}");
            assert!(!m.instances[0].write_in_flight, "{fail:?}");
            assert!(refreshes(&m).is_empty(), "{fail:?}: not a DAG");
            assert_eq!(m.instances[0].banner, None, "{fail:?}");
        }

        let detail = "Invalid port";
        let bad = ClientError::Http {
            status: 400,
            body: format!(
                r#"{{"detail":"{detail}","status":400,"title":"Bad Request","type":"x"}}"#
            ),
        };
        let mut m = sent_save();
        answer_failed(&mut m, save_key.clone(), bad.clone());
        let d = dialog(&m);
        assert_eq!(d.stage, EditStage::Editing);
        assert_eq!(d.error.as_deref(), Some(detail));
        assert_eq!(d.host.text(), "db.example2", "edits kept");
        assert!(m.ui.toasts.is_empty());
        assert_eq!(what(&m), ["Saving connection write_c"]);
        assert!(!m.instances[0].write_in_flight);

        let mut m = sent_save();
        press(&mut m, KeyCode::Esc);
        answer_failed(&mut m, save_key, bad);
        assert_eq!(
            toasts(&m),
            error(&format!("Couldn't save write_c: {detail}."))
        );

        let delete_key = write_key(&deleting(3));
        let mut m = sent_delete(3);
        answer_failed(&mut m, delete_key, ClientError::Forbidden);
        assert_eq!(m.ui.dialog, None);
        assert_eq!(what(&m), ["Deleting connection write_c"]);
        assert!(!m.instances[0].write_in_flight);
    }

    #[test]
    fn delete_waits_for_its_read() {
        let mut m = on_connections(false, false);
        select(&mut m, 3);
        press(&mut m, KeyCode::Char('d'));
        assert_eq!(
            delete_dialog(&m),
            &ConnectionDelete {
                instance: 0,
                instance_name: "demo".into(),
                production: false,
                id: "write_c".into(),
                opened: None,
                sending: false,
            }
        );
        assert_eq!(fresh_loads(&m), [(0, "write_c".to_string())]);
        m.outbox.clear();
        for key in [KeyCode::Char('y'), KeyCode::Enter, KeyCode::Char('n')] {
            press(&mut m, key);
            assert_eq!(delete_dialog(&m).opened, None, "{key:?}");
            assert!(!delete_dialog(&m).sending, "{key:?}");
        }
        assert!(writes(&m).is_empty(), "nothing counts before the read");

        let airflow = conn("write_c", Some("{\"k\":\"v\"}"));
        feed(
            &mut m,
            1,
            ResponseBody::Connection(Box::new(airflow.clone())),
        );
        assert_eq!(delete_dialog(&m).opened, None, "another instance");
        answer(&mut m, listed()[0].clone());
        assert_eq!(delete_dialog(&m).opened, None, "another id");
        answer(&mut m, airflow.clone());
        assert_eq!(delete_dialog(&m).opened.as_ref(), Some(&airflow));
        assert!(
            !format!("{:?}", m.ui.dialog).contains("\"k\""),
            "Debug leaves out the extra"
        );
        answer(&mut m, listed()[3].clone());
        assert_eq!(
            delete_dialog(&m).opened.as_ref(),
            Some(&airflow),
            "the copy on screen stays"
        );

        press(&mut m, KeyCode::Char('n'));
        assert!(!delete_dialog(&m).sending, "other keys do nothing");
        press(&mut m, KeyCode::Enter);
        let sent = writes(&m);
        let [Request::DeleteConnection { opened }] = sent.as_slice() else {
            panic!("no delete: {sent:?}")
        };
        assert_eq!(opened, &airflow);
        assert!(delete_dialog(&m).sending);
        assert!(m.instances[0].write_in_flight);

        let mut m = on_connections(false, false);
        select(&mut m, 3);
        press(&mut m, KeyCode::Char('d'));
        m.outbox.clear();
        answer_failed(
            &mut m,
            RequestKey::Connection("write_c".into()),
            ClientError::NotFound,
        );
        assert_eq!(m.ui.dialog, None);
        assert_eq!(toasts(&m), error("write_c no longer exists."));
        assert_eq!(list_reloads(&m), [0]);

        let mut m = on_connections(false, false);
        press(&mut m, KeyCode::Char('d'));
        press(&mut m, KeyCode::Esc);
        assert_eq!(m.ui.dialog, None, "Esc cancels while loading");
        answer(&mut m, listed()[0].clone());
        assert_eq!(m.ui.dialog, None, "a late answer opens nothing");
    }

    #[test]
    fn d_on_an_id_with_a_slash_or_a_read_only_instance_opens_nothing() {
        let mut m = on_connections(false, false);
        select(&mut m, 2);
        press(&mut m, KeyCode::Char('d'));
        assert!(m.ui.dialog.is_none());
        assert_eq!(toasts(&m), info(SLASH));
        assert!(m.outbox.is_empty());

        let mut m = on_connections(false, true);
        press(&mut m, KeyCode::Char('d'));
        assert!(m.ui.dialog.is_none());
        assert_eq!(toasts(&m), info("This instance is read-only."));
        assert!(m.outbox.is_empty());
    }

    #[test]
    fn delete_on_production_needs_y() {
        let mut m = on_connections(true, false);
        select(&mut m, 3);
        press(&mut m, KeyCode::Char('d'));
        press(&mut m, KeyCode::Char('n'));
        assert_eq!(
            delete_dialog(&m).opened,
            None,
            "a key while loading doesn't cancel"
        );
        answer(&mut m, listed()[3].clone());
        for cancel in [
            KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE),
            KeyEvent::new(KeyCode::Char('y'), KeyModifiers::ALT),
            KeyEvent::new(KeyCode::Char('y'), KeyModifiers::CONTROL),
            KeyEvent::new(KeyCode::Char('n'), KeyModifiers::NONE),
            KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE),
        ] {
            event(&mut m, cancel);
            assert_eq!(m.ui.dialog, None, "{cancel:?}");
            press(&mut m, KeyCode::Char('d'));
            answer(&mut m, listed()[3].clone());
        }
        assert!(writes(&m).is_empty());

        press(&mut m, KeyCode::Char('y'));
        let sent = writes(&m);
        let [Request::DeleteConnection { opened }] = sent.as_slice() else {
            panic!("no delete: {sent:?}")
        };
        assert_eq!(opened, &listed()[3]);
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
    fn after_delete_the_cursor_stays_and_the_detail_view_closes() {
        let mut m = on_connections(false, false);
        select(&mut m, 1);
        press(&mut m, KeyCode::Enter);
        answer(&mut m, listed()[1].clone());
        press(&mut m, KeyCode::Char('d'));
        assert_eq!(delete_dialog(&m).id, "write_plain");
        answer(&mut m, listed()[1].clone());
        press(&mut m, KeyCode::Char('y'));
        m.outbox.clear();
        answer_written(&mut m, "write_plain", ItemWrite::Deleted);
        assert_eq!(toasts(&m), info("Deleted write_plain."));
        assert_eq!(m.varconn.select_connection, None);
        assert_eq!(list_reloads(&m), [0]);
        assert!(fresh_loads(&m).is_empty(), "nothing to read again");
        assert!(m.varconn.detail.is_some(), "open until the list says");
        let mut after = listed();
        after.remove(1);
        feed(&mut m, 0, ResponseBody::Connections(after));
        assert_eq!(m.varconn.detail, None);
        assert_eq!(row(&m), 1, "now on write/b, the next connection");

        let mut m = sent_delete(3);
        answer_written(&mut m, "write_c", ItemWrite::Deleted);
        feed(&mut m, 0, ResponseBody::Connections(listed()[..3].to_vec()));
        assert_eq!(row(&m), 2, "the last row was deleted");
    }

    #[test]
    fn the_open_detail_view_reads_again_after_a_save() {
        let mut m = on_connections(false, false);
        select(&mut m, 3);
        press(&mut m, KeyCode::Enter);
        answer(&mut m, listed()[3].clone());
        press(&mut m, KeyCode::Char('e'));
        answer(&mut m, listed()[3].clone());
        focus_on(&mut m, ConnectionField::Host);
        typed(&mut m, "2");
        ctrl(&mut m, 's');
        press(&mut m, KeyCode::Char('y'));
        m.outbox.clear();
        answer_written(&mut m, "write_c", ItemWrite::Saved);
        assert_eq!(fresh_loads(&m), [(0, "write_c".to_string())]);
        assert_eq!(list_reloads(&m), [0]);
        let mut saved = listed()[3].clone();
        saved.host = Some("db.example2".into());
        answer(&mut m, saved.clone());
        let Some(Detail::Connection { connection, .. }) = &m.varconn.detail else {
            panic!("no detail view: {:?}", m.varconn.detail)
        };
        assert_eq!(connection, &Loaded::Ready(saved.clone()));
        let mut list = listed();
        list[3] = saved;
        feed(&mut m, 0, ResponseBody::Connections(list));
        assert!(m.varconn.detail.is_some(), "still listed, so it stays open");

        let mut m = sent_save();
        answer_written(&mut m, "write_c", ItemWrite::Saved);
        assert!(fresh_loads(&m).is_empty(), "no detail view open");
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
    fn ctrl_e_writes_the_extra_and_warns() {
        use crate::model::TerminalRequest;
        use std::os::unix::fs::PermissionsExt;
        let mut m = editing(false, 0);
        let dir = tempfile::tempdir().unwrap();
        m.cache_dir = dir.path().to_path_buf();
        m.editor = Some("myeditor".into());
        assert!(dialog(&m).extra_hidden());
        ctrl(&mut m, 'e');
        let paths: Vec<_> =
            m.ui.terminal_requests
                .iter()
                .filter_map(|r| match r {
                    TerminalRequest::EditFile { path, .. } => Some(path.clone()),
                    _ => None,
                })
                .collect();
        let [path] = paths.as_slice() else {
            panic!("no edit request: {paths:?}")
        };
        assert_eq!(std::fs::read_to_string(path).unwrap(), "{\"k\":\"v\"}");
        let mode = std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        let name = path.file_name().unwrap().to_string_lossy();
        assert!(name.starts_with("value-"), "{name}");
        assert!(dialog(&m).editor_warned);
        assert!(dialog(&m).extra_hidden(), "the dialog keeps hiding it");
    }

    #[test]
    fn the_editor_text_replaces_the_extra_without_its_final_newline() {
        let mut m = editing(false, 0);
        edited(&mut m, Ok("{}\n".into()));
        assert_eq!(dialog(&m).extra.text(), "{}");
        assert_eq!(dialog(&m).error, None);
        edited(&mut m, Err("vim exited with an error.".into()));
        assert_eq!(
            dialog(&m).error.as_deref(),
            Some("vim exited with an error.")
        );
        assert_eq!(dialog(&m).extra.text(), "{}");
    }

    #[test]
    fn a_paste_into_the_port_keeps_digits() {
        let mut m = editing(false, 1);
        focus_on(&mut m, ConnectionField::Port);
        ctrl(&mut m, 'u');
        assert!(paste(&mut m, "54 32\n"));
        assert_eq!(dialog(&m).port.text(), "5432");
    }

    #[test]
    fn a_paste_into_the_password_drops_trailing_line_breaks() {
        let mut m = editing(false, 1);
        focus_on(&mut m, ConnectionField::Password);
        assert!(paste(&mut m, "s3cret\r\n\n"));
        assert_eq!(dialog(&m).password.text(), "s3cret");
        ctrl(&mut m, 'u');
        assert!(paste(&mut m, "pw\r"));
        assert_eq!(dialog(&m).password.text(), "pw");
    }

    #[test]
    fn a_paste_is_swallowed_while_sending_or_loading() {
        let mut m = sent_save();
        let before = dialog(&m).form();
        let in_flight = m.instances[0].write_in_flight;
        assert!(in_flight);
        assert!(paste(&mut m, "y"));
        assert_eq!(dialog(&m).stage, EditStage::Sending);
        assert_eq!(dialog(&m).form(), before);
        assert!(m.outbox.is_empty());
        assert_eq!(m.instances[0].write_in_flight, in_flight);

        let mut m = on_connections(false, false);
        open_edit(&mut m);
        assert!(dialog(&m).loading);
        let before = dialog(&m).form();
        m.outbox.clear();
        assert!(paste(&mut m, "y"));
        assert_eq!(dialog(&m).form(), before);
        assert!(writes(&m).is_empty());

        let mut m = sent_delete(1);
        assert!(delete_dialog(&m).sending);
        assert!(paste(&mut m, "y"));
        assert!(delete_dialog(&m).sending);
        assert!(m.outbox.is_empty());
        assert!(m.instances[0].write_in_flight);

        let mut m = on_connections(false, false);
        select(&mut m, 1);
        press(&mut m, KeyCode::Char('d'));
        assert!(delete_dialog(&m).opened.is_none());
        m.outbox.clear();
        assert!(paste(&mut m, "y"));
        assert!(delete_dialog(&m).opened.is_none());
        assert!(!delete_dialog(&m).sending);
        assert!(writes(&m).is_empty());
        assert!(!m.instances[0].write_in_flight);
    }

    #[test]
    fn a_paste_never_reaches_a_hidden_extra_or_the_fixed_id() {
        let mut m = editing(false, 0);
        assert!(dialog(&m).extra_hidden());
        focus_on(&mut m, ConnectionField::Extra);
        let before = dialog(&m).extra.text();
        assert!(paste(&mut m, "oops"));
        assert_eq!(dialog(&m).extra.text(), before);
        ctrl(&mut m, 'r');
        assert!(paste(&mut m, "!"));
        assert_ne!(dialog(&m).extra.text(), before, "revealed takes the paste");

        let mut m = editing(false, 0);
        let Some(Dialog::ConnectionEdit(d)) = &mut m.ui.dialog else {
            panic!("no connection dialog")
        };
        d.focus = ConnectionField::Id;
        assert!(paste(&mut m, "x"));
        assert_eq!(dialog(&m).id.text(), "write_a");
    }

    #[test]
    fn a_paste_never_confirms() {
        let mut m = editing(true, 1);
        focus_on(&mut m, ConnectionField::Host);
        typed(&mut m, "2");
        ctrl(&mut m, 's');
        assert_eq!(dialog(&m).stage, EditStage::Review);
        assert!(paste(&mut m, "y"));
        assert_eq!(dialog(&m).stage, EditStage::Review);
        assert!(writes(&m).is_empty());

        let mut m = delete_open(true, 1);
        assert!(paste(&mut m, "y"));
        assert!(!delete_dialog(&m).sending);
        assert!(writes(&m).is_empty());

        m.ui.dialog = None;
        assert!(!paste(&mut m, "y"));
    }
}
