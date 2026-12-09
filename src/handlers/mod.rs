use crate::model::{Dialog, Model};

/// The editor closed. The text goes to whichever dialog asked for it.
pub fn edited(model: &mut Model, text: Result<String, String>) {
    match model.ui.dialog {
        Some(Dialog::VariableEdit(_)) => variable_edit::edited(model, text),
        Some(Dialog::ConnectionEdit(_)) => connection_edit::edited(model, text),
        _ => trigger::edited(model, text),
    }
}

pub mod actions;
pub mod cache;
pub mod clear;
pub mod code;
pub mod connection_edit;
pub mod dag_filter;
pub mod details;
pub mod editor;
pub mod errors;
pub mod failure;
pub mod item_writes;
pub mod keyboard;
pub mod llm;
pub mod log;
pub mod login;
pub mod mark;
pub mod responses;
pub mod search;
pub mod splash;
pub mod switch;
pub mod tags;
pub mod task_error;
pub mod terminal;
pub mod today;
pub mod trigger;
pub mod varconn;
pub mod variable_edit;
pub mod web;
pub mod week;
