use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};

use chrono_tz::Tz;

use crate::model::{Model, Screen, Toast};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyOutcome {
    Continue,
    Quit,
}

pub fn handle_key(model: &mut Model, key: KeyEvent) -> KeyOutcome {
    if key.kind != KeyEventKind::Press {
        return KeyOutcome::Continue;
    }
    if key.code == KeyCode::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL) {
        return KeyOutcome::Quit;
    }
    if *model.nav.current() == Screen::Help {
        if matches!(key.code, KeyCode::Esc | KeyCode::Char('q' | '?')) {
            model.nav.pop();
        }
        return KeyOutcome::Continue;
    }
    let count = model.instances.len();
    match key.code {
        KeyCode::Esc | KeyCode::Char('q') => return KeyOutcome::Quit,
        KeyCode::Up => model.selected = model.selected.saturating_sub(1),
        KeyCode::Down => model.selected = (model.selected + 1).min(count.saturating_sub(1)),
        KeyCode::Char('k') if model.ui.vim_mode => {
            model.selected = model.selected.saturating_sub(1);
        }
        KeyCode::Char('j') if model.ui.vim_mode => {
            model.selected = (model.selected + 1).min(count.saturating_sub(1));
        }
        KeyCode::Char('i') if count > 0 => model.selected = (model.selected + 1) % count,
        KeyCode::Char('?') => model.nav.push(Screen::Help),
        KeyCode::Char('z') => toggle_time_zone(model),
        _ => {}
    }
    KeyOutcome::Continue
}

fn toggle_time_zone(model: &mut Model) {
    let message = if model.tz == Tz::UTC {
        model.tz = model.local_tz;
        "Showing local time."
    } else {
        model.tz = Tz::UTC;
        "Showing UTC."
    };
    model.ui.toasts.push(Toast::info(message));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::model::Screen;
    use crossterm::event::KeyModifiers;

    fn model(vim: bool) -> Model {
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n  - name: b\n    kind: airflow\n    url: http://b\n    username: u\n    password: p\n  - name: c\n    kind: airflow\n    url: http://c\n    username: u\n    password: p\n";
        let mut config = Config::from_yaml(yaml, &|_| None).unwrap();
        config.vim_mode = vim;
        Model::from_config(&config, Tz::UTC)
    }

    fn press(model: &mut Model, code: KeyCode) -> KeyOutcome {
        handle_key(model, KeyEvent::new(code, KeyModifiers::NONE))
    }

    #[test]
    fn i_moves_selection_and_wraps() {
        let mut m = model(false);
        press(&mut m, KeyCode::Char('i'));
        assert_eq!(m.selected, 1);
        press(&mut m, KeyCode::Char('i'));
        press(&mut m, KeyCode::Char('i'));
        assert_eq!(m.selected, 0);
    }

    #[test]
    fn arrows_move_and_clamp() {
        let mut m = model(false);
        press(&mut m, KeyCode::Up);
        assert_eq!(m.selected, 0);
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Down);
        assert_eq!(m.selected, 2);
    }

    #[test]
    fn j_and_k_only_move_in_vim_mode() {
        let mut plain = model(false);
        press(&mut plain, KeyCode::Char('j'));
        assert_eq!(plain.selected, 0);

        let mut vim = model(true);
        press(&mut vim, KeyCode::Char('j'));
        assert_eq!(vim.selected, 1);
        press(&mut vim, KeyCode::Char('k'));
        assert_eq!(vim.selected, 0);
    }

    #[test]
    fn q_quits_when_no_overlay() {
        let mut m = model(false);
        assert_eq!(press(&mut m, KeyCode::Char('q')), KeyOutcome::Quit);
        let mut m = model(false);
        assert_eq!(press(&mut m, KeyCode::Esc), KeyOutcome::Quit);
    }

    #[test]
    fn question_mark_opens_help_and_esc_or_q_closes_it() {
        let mut m = model(false);
        assert_eq!(press(&mut m, KeyCode::Char('?')), KeyOutcome::Continue);
        assert_eq!(*m.nav.current(), Screen::Help);
        assert_eq!(press(&mut m, KeyCode::Esc), KeyOutcome::Continue);
        assert_eq!(*m.nav.current(), Screen::Home);

        press(&mut m, KeyCode::Char('?'));
        assert_eq!(press(&mut m, KeyCode::Char('q')), KeyOutcome::Continue);
        assert_eq!(*m.nav.current(), Screen::Home);
    }

    #[test]
    fn help_ignores_movement_keys() {
        let mut m = model(false);
        press(&mut m, KeyCode::Char('?'));
        press(&mut m, KeyCode::Char('i'));
        press(&mut m, KeyCode::Down);
        assert_eq!(m.selected, 0);
    }

    fn model_in(timezone: &str, local: Tz) -> Model {
        let yaml = format!(
            "timezone: {timezone}\ninstances:\n  - name: a\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n"
        );
        let config = Config::from_yaml(&yaml, &|_| None).unwrap();
        Model::from_config(&config, local)
    }

    #[test]
    fn z_toggles_utc_and_local() {
        let mut m = model_in("UTC", Tz::Europe__Berlin);
        press(&mut m, KeyCode::Char('z'));
        assert_eq!(m.tz, Tz::Europe__Berlin);
        press(&mut m, KeyCode::Char('z'));
        assert_eq!(m.tz, Tz::UTC);
        let texts: Vec<_> = m.ui.toasts.iter().map(|t| t.message.as_str()).collect();
        assert_eq!(texts, ["Showing local time.", "Showing UTC."]);
    }

    #[test]
    fn z_from_an_iana_start_goes_to_utc_then_local() {
        let mut m = model_in("Asia/Tokyo", Tz::Europe__Berlin);
        assert_eq!(m.tz, Tz::Asia__Tokyo);
        press(&mut m, KeyCode::Char('z'));
        assert_eq!(m.tz, Tz::UTC);
        press(&mut m, KeyCode::Char('z'));
        assert_eq!(m.tz, Tz::Europe__Berlin);
    }

    #[test]
    fn local_config_starts_in_system_zone() {
        let m = model_in("local", Tz::Europe__Berlin);
        assert_eq!(m.tz, Tz::Europe__Berlin);
    }

    #[test]
    fn ctrl_c_quits() {
        let mut m = model(false);
        let key = KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL);
        assert_eq!(handle_key(&mut m, key), KeyOutcome::Quit);
        m.nav.push(Screen::Help);
        assert_eq!(handle_key(&mut m, key), KeyOutcome::Quit);
    }

    #[test]
    fn key_releases_are_ignored() {
        let mut m = model(false);
        let mut event = KeyEvent::new(KeyCode::Char('i'), KeyModifiers::NONE);
        event.kind = KeyEventKind::Release;
        handle_key(&mut m, event);
        assert_eq!(m.selected, 0);
    }
}
