use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

use crate::model::{Model, Screen};

/// The screen whose search box is open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TypingIn {
    Dags,
    Log,
}

impl Model {
    /// The screen whose search box takes every key, if any.
    pub fn typing_in(&self) -> Option<TypingIn> {
        match self.nav.base() {
            Screen::DagList { .. } if self.ui.dag_search.typing => Some(TypingIn::Dags),
            Screen::TaskLog { .. } if self.log.search.typing => Some(TypingIn::Log),
            _ => None,
        }
    }
}

/// The text of a search and whether its box is open.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SearchBox {
    /// What was typed. Empty when no search is on.
    pub text: String,
    /// The box is open and takes keys.
    pub typing: bool,
    /// The text when `/` opened the box. Esc puts it back.
    before: String,
}

/// What a key did to the box.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoxKey {
    Changed,
    Keep,
    Cancel,
    Up,
    Down,
    Ignored,
}

impl SearchBox {
    pub fn open(&mut self) {
        self.typing = true;
        self.before = self.text.clone();
    }

    /// Opens the box blank. Esc still puts back the text that was kept.
    pub fn open_empty(&mut self) {
        self.open();
        self.text.clear();
    }

    pub fn clear(&mut self) {
        self.text.clear();
        self.typing = false;
    }

    pub fn is_kept(&self) -> bool {
        !self.typing && !self.text.is_empty()
    }

    pub fn key(&mut self, key: KeyEvent) -> BoxKey {
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        let alt = key.modifiers.contains(KeyModifiers::ALT);
        match key.code {
            KeyCode::Char('u') if ctrl && !alt => {
                self.text.clear();
                BoxKey::Changed
            }
            KeyCode::Char('w') if ctrl && !alt => {
                let trimmed = self.text.trim_end_matches(' ').len();
                let keep = self.text[..trimmed].rfind(' ').map_or(0, |i| i + 1);
                self.text.truncate(keep);
                BoxKey::Changed
            }
            KeyCode::Char(c) if !ctrl && !alt => {
                self.text.push(c);
                BoxKey::Changed
            }
            KeyCode::Backspace if self.text.is_empty() => self.cancel(),
            KeyCode::Backspace => {
                self.text.pop();
                BoxKey::Changed
            }
            KeyCode::Enter => {
                self.typing = false;
                if self.text.trim().is_empty() {
                    self.text.clear();
                }
                BoxKey::Keep
            }
            KeyCode::Esc => self.cancel(),
            KeyCode::Up => BoxKey::Up,
            KeyCode::Down => BoxKey::Down,
            _ => BoxKey::Ignored,
        }
    }

    fn cancel(&mut self) -> BoxKey {
        self.text = self.before.clone();
        self.typing = false;
        BoxKey::Cancel
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

    fn press(b: &mut SearchBox, code: KeyCode, mods: KeyModifiers) -> BoxKey {
        b.key(KeyEvent::new(code, mods))
    }

    fn type_str(b: &mut SearchBox, s: &str) {
        for c in s.chars() {
            press(b, KeyCode::Char(c), KeyModifiers::NONE);
        }
    }

    fn opened() -> SearchBox {
        let mut b = SearchBox::default();
        b.open();
        b
    }

    #[test]
    fn typing_adds_characters_including_space_and_app_keys() {
        let mut b = opened();
        for c in "q 1?gjk".chars() {
            assert_eq!(
                press(&mut b, KeyCode::Char(c), KeyModifiers::NONE),
                BoxKey::Changed
            );
        }
        assert_eq!(b.text, "q 1?gjk");
    }

    #[test]
    fn shifted_letters_are_plain_characters() {
        let mut b = opened();
        assert_eq!(
            press(&mut b, KeyCode::Char('A'), KeyModifiers::SHIFT),
            BoxKey::Changed
        );
        assert_eq!(b.text, "A");
    }

    #[test]
    fn backspace_deletes_the_last_character() {
        let mut b = opened();
        type_str(&mut b, "ab");
        assert_eq!(
            press(&mut b, KeyCode::Backspace, KeyModifiers::NONE),
            BoxKey::Changed
        );
        assert_eq!(b.text, "a");
    }

    #[test]
    fn backspace_on_empty_cancels_and_restores() {
        let mut b = opened();
        type_str(&mut b, "a");
        press(&mut b, KeyCode::Enter, KeyModifiers::NONE);
        b.open();
        press(&mut b, KeyCode::Char('u'), KeyModifiers::CONTROL);
        assert_eq!(b.text, "");
        assert_eq!(
            press(&mut b, KeyCode::Backspace, KeyModifiers::NONE),
            BoxKey::Cancel
        );
        assert_eq!(b.text, "a");
        assert!(!b.typing);
    }

    #[test]
    fn ctrl_u_clears() {
        let mut b = opened();
        type_str(&mut b, "abc");
        assert_eq!(
            press(&mut b, KeyCode::Char('u'), KeyModifiers::CONTROL),
            BoxKey::Changed
        );
        assert_eq!(b.text, "");
    }

    #[test]
    fn ctrl_w_deletes_the_last_word() {
        let mut b = opened();
        type_str(&mut b, "price data");
        assert_eq!(
            press(&mut b, KeyCode::Char('w'), KeyModifiers::CONTROL),
            BoxKey::Changed
        );
        assert_eq!(b.text, "price ");
        press(&mut b, KeyCode::Char('w'), KeyModifiers::CONTROL);
        assert_eq!(b.text, "");
    }

    #[test]
    fn enter_keeps() {
        let mut b = opened();
        type_str(&mut b, "a");
        assert_eq!(
            press(&mut b, KeyCode::Enter, KeyModifiers::NONE),
            BoxKey::Keep
        );
        assert!(!b.typing);
        assert!(b.is_kept());
    }

    #[test]
    fn enter_on_blank_clears() {
        let mut b = opened();
        type_str(&mut b, "  ");
        assert_eq!(
            press(&mut b, KeyCode::Enter, KeyModifiers::NONE),
            BoxKey::Keep
        );
        assert_eq!(b.text, "");
        assert!(!b.is_kept());
    }

    #[test]
    fn esc_restores_the_text_kept_before_open() {
        let mut b = opened();
        type_str(&mut b, "a");
        press(&mut b, KeyCode::Enter, KeyModifiers::NONE);
        b.open();
        type_str(&mut b, "b");
        assert_eq!(
            press(&mut b, KeyCode::Esc, KeyModifiers::NONE),
            BoxKey::Cancel
        );
        assert_eq!(b.text, "a");
        assert!(!b.typing);
    }

    #[test]
    fn open_empty_starts_blank_and_esc_puts_back_the_kept_text() {
        let mut b = opened();
        type_str(&mut b, "a");
        press(&mut b, KeyCode::Enter, KeyModifiers::NONE);
        b.open_empty();
        assert_eq!(b.text, "");
        assert!(b.typing);
        type_str(&mut b, "b");
        assert_eq!(b.text, "b");
        press(&mut b, KeyCode::Esc, KeyModifiers::NONE);
        assert_eq!(b.text, "a");
        assert!(b.is_kept());
    }

    #[test]
    fn up_and_down_are_reported() {
        let mut b = opened();
        assert_eq!(press(&mut b, KeyCode::Up, KeyModifiers::NONE), BoxKey::Up);
        assert_eq!(
            press(&mut b, KeyCode::Down, KeyModifiers::NONE),
            BoxKey::Down
        );
    }

    #[test]
    fn ctrl_and_alt_letters_are_ignored() {
        let mut b = opened();
        type_str(&mut b, "a");
        assert_eq!(
            press(&mut b, KeyCode::Char('x'), KeyModifiers::ALT),
            BoxKey::Ignored
        );
        assert_eq!(
            press(&mut b, KeyCode::Char('x'), KeyModifiers::CONTROL),
            BoxKey::Ignored
        );
        assert_eq!(b.text, "a");
    }

    #[test]
    fn clear_empties_and_closes() {
        let mut b = opened();
        type_str(&mut b, "a");
        b.clear();
        assert_eq!(b.text, "");
        assert!(!b.typing);
    }
}
