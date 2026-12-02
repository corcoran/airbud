//! Keys and pasted text for an open search box.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

use crate::handlers::{dag_filter, log};
use crate::model::Model;
use crate::model::search::TypingIn;

/// True when a search box is open. The key was then the box's.
pub fn take_key(model: &mut Model, key: KeyEvent) -> bool {
    match model.typing_in() {
        Some(TypingIn::Dags) => {
            let result = model.ui.dag_search.key(key);
            dag_filter::key(model, result);
        }
        Some(TypingIn::Log) => {
            let result = model.log.search.key(key);
            log::search_key(model, result);
        }
        _ => return false,
    }
    true
}

/// Pasted text goes into an open search box as if typed, without its line
/// breaks and other control characters. With no box open it is dropped, so a
/// paste never reaches a dialog or a screen key.
pub fn paste(model: &mut Model, text: &str) {
    if model.typing_in().is_none() {
        return;
    }
    for c in text.chars().filter(|c| !c.is_control()) {
        take_key(model, KeyEvent::new(KeyCode::Char(c), KeyModifiers::NONE));
    }
}
