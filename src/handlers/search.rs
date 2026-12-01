//! Keys for an open search box.

use crossterm::event::KeyEvent;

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
