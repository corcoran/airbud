//! Airflow's answers to the variable and connection writes. The dialog that
//! sent a write may still be open, hidden with Esc, or replaced by another.

use crate::airflow::client::ClientError;
use crate::handlers::actions::{placed, reload_selected};
use crate::handlers::errors::{note_named_write_failure, note_write_failure, record_write_failure};
use crate::logic::actions::{
    Action, airflow_detail, failure_text, refresh_after, shown_in_form, stop_text, success_text,
    write_action,
};
use crate::logic::banner::short_phrase;
use crate::logic::errors::item_write;
use crate::logic::varconn::one_line;
use crate::model::ui::EditStage;
use crate::model::{Detail, Dialog, Model, Toast};
use crate::services::instance::{Item, ItemWrite, Request, RequestKey, Stop};

/// Airflow made the change. The list reloads, and after an add or a save its
/// cursor goes to the item.
pub fn written(model: &mut Model, instance: usize, item: Item, key: &str, write: ItemWrite) {
    end_write(model, instance);
    if sent_this(model, instance, item, key) {
        model.ui.dialog = None;
    }
    let text = placed(
        model,
        instance,
        success_text(action(item, write), &one_line(key)),
    );
    model.ui.toasts.push(Toast::info(text));
    if write != ItemWrite::Deleted && instance == model.selected {
        follow(model, instance, item, key);
    }
    reload(model, instance, item);
}

/// The read before the write stopped it, so nothing was sent. An add whose
/// key exists goes back to its form; anything else closes the dialog, toasts
/// and reloads.
pub fn stopped(
    model: &mut Model,
    instance: usize,
    item: Item,
    key: &str,
    write: ItemWrite,
    stop: Stop,
) {
    end_write(model, instance);
    let open = sent_this(model, instance, item, key);
    let text = stop_text(item, &one_line(key), write, &stop);
    if stop == Stop::Exists {
        if !(open && back_to_form(model, item, &text)) {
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
            note_named_write_failure(model, instance, item_write(item, write, key), error, text);
        }
        _ => model.ui.toasts.push(Toast::error(text)),
    }
    reload(model, instance, item);
}

/// A variable or connection write failed. Airflow's 400 or 409 on an add or
/// a save shows in the form when it is still open; anything else closes the
/// dialog and toasts. It never sets the banner or `stale`.
pub fn write_failed(model: &mut Model, instance: usize, request: &RequestKey, error: &ClientError) {
    let Some((action, key)) = write_action(request) else {
        return;
    };
    let Some(item) = action.item() else {
        return;
    };
    end_write(model, instance);
    let open = sent_this(model, instance, item, key);
    let name = one_line(key);
    if shown_in_form(action, error) {
        let exists = action == Action::AddConnection
            && matches!(error, ClientError::Http { status: 409, .. });
        let detail = if exists {
            stop_text(item, &name, ItemWrite::Added, &Stop::Exists)
        } else {
            airflow_detail(error).unwrap_or_else(|| short_phrase(error))
        };
        if open && back_to_form(model, item, &detail) {
            record_write_failure(model, instance, request, error);
        } else {
            let text = if exists {
                detail
            } else {
                format!("Couldn't {} {name}: {detail}.", action.noun())
            };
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
        reload(model, instance, item);
    }
}

fn action(item: Item, write: ItemWrite) -> Action {
    match (item, write) {
        (Item::Variable, ItemWrite::Added) => Action::AddVariable,
        (Item::Variable, ItemWrite::Saved) => Action::EditVariable,
        (Item::Variable, ItemWrite::Deleted) => Action::DeleteVariable,
        (Item::Connection, ItemWrite::Added) => Action::AddConnection,
        (Item::Connection, ItemWrite::Saved) => Action::EditConnection,
        (Item::Connection, ItemWrite::Deleted) => Action::DeleteConnection,
    }
}

fn end_write(model: &mut Model, instance: usize) {
    if let Some(state) = model.instances.get_mut(instance) {
        state.write_in_flight = false;
    }
}

/// True when the open dialog sent this write. Only one write per instance is
/// in flight, so the instance and key name it.
fn sent_this(model: &Model, instance: usize, item: Item, key: &str) -> bool {
    match (&model.ui.dialog, item) {
        (Some(Dialog::VariableEdit(d)), Item::Variable) => {
            d.instance == instance && d.stage == EditStage::Sending && d.key.text() == key
        }
        (Some(Dialog::VariableDelete(d)), Item::Variable) => {
            d.instance == instance && d.sending && d.opened.key == key
        }
        (Some(Dialog::ConnectionEdit(d)), Item::Connection) => {
            d.instance == instance && d.stage == EditStage::Sending && d.id.text() == key
        }
        (Some(Dialog::ConnectionDelete(d)), Item::Connection) => {
            d.instance == instance && d.sending && d.id == key
        }
        _ => false,
    }
}

/// Puts `text` in the open edit form of `item`, back in editing with the
/// edits kept. False when that form isn't open.
fn back_to_form(model: &mut Model, item: Item, text: &str) -> bool {
    let (stage, error) = match (&mut model.ui.dialog, item) {
        (Some(Dialog::VariableEdit(d)), Item::Variable) => (&mut d.stage, &mut d.error),
        (Some(Dialog::ConnectionEdit(d)), Item::Connection) => (&mut d.stage, &mut d.error),
        _ => return false,
    };
    *stage = EditStage::Editing;
    *error = Some(text.to_string());
    true
}

/// The list's cursor goes to the item when the list next arrives. A
/// connection's open detail view also reads it again, since the list leaves
/// out the extra.
fn follow(model: &mut Model, instance: usize, item: Item, key: &str) {
    match item {
        Item::Variable => model.varconn.select_key = Some(key.to_string()),
        Item::Connection => {
            model.varconn.select_connection = Some(key.to_string());
            if matches!(&model.varconn.detail, Some(Detail::Connection { id, .. }) if id == key) {
                model.send_fresh(instance, Request::LoadConnection(key.to_string()));
            }
        }
    }
}

fn reload(model: &mut Model, instance: usize, item: Item) {
    let request = match item {
        Item::Variable => Request::LoadVariables,
        Item::Connection => Request::LoadConnections,
    };
    reload_selected(model, instance, request);
}
