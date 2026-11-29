use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};

use chrono_tz::Tz;

use crate::airflow::types::ImportError;
use crate::logic::dag_list::import_summary;
use crate::model::{Dialog, Model, Screen, Toast};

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
    if model.ui.dialog.is_some() {
        handle_dialog_key(model, key.code);
        return KeyOutcome::Continue;
    }
    if *model.nav.current() == Screen::Help {
        if matches!(key.code, KeyCode::Esc | KeyCode::Char('q' | '?')) {
            model.nav.pop();
        }
        return KeyOutcome::Continue;
    }
    let outcome = handle_screen_key(model, key);
    model.sync_list_selection();
    outcome
}

fn handle_screen_key(model: &mut Model, key: KeyEvent) -> KeyOutcome {
    let count = model.instances.len();
    if key.modifiers.contains(KeyModifiers::ALT)
        && let KeyCode::Char(c @ '1'..='9') = key.code
    {
        model.select_instance(c as usize - '1' as usize);
        return KeyOutcome::Continue;
    }
    let list_active = !model.shows_startup() && matches!(model.nav.base(), Screen::DagList { .. });
    let in_details = matches!(model.nav.base(), Screen::DagDetails { .. });
    let vim = model.ui.vim_mode;
    let previous = model.selected.saturating_sub(1);
    let next = (model.selected + 1).min(count.saturating_sub(1));
    match key.code {
        KeyCode::Esc if model.ui.startup_forced => model.ui.startup_forced = false,
        KeyCode::Esc | KeyCode::Char('q') if in_details => {
            model.nav.pop();
        }
        KeyCode::Esc | KeyCode::Char('q') => return KeyOutcome::Quit,
        KeyCode::Up if list_active => move_cursor(model, Move::By(-1)),
        KeyCode::Down if list_active => move_cursor(model, Move::By(1)),
        KeyCode::Char('k') if list_active && vim => move_cursor(model, Move::By(-1)),
        KeyCode::Char('j') if list_active && vim => move_cursor(model, Move::By(1)),
        KeyCode::PageUp if list_active => move_cursor(model, Move::By(-PAGE)),
        KeyCode::PageDown if list_active => move_cursor(model, Move::By(PAGE)),
        KeyCode::Home | KeyCode::Char('g') if list_active => move_cursor(model, Move::Top),
        KeyCode::End | KeyCode::Char('G') if list_active => move_cursor(model, Move::Bottom),
        KeyCode::Enter if list_active => open_selected(model),
        KeyCode::Char(c @ '0'..='9') if list_active => pick_tag_by_number(model, c),
        KeyCode::Char('#') if list_active => open_tag_list(model),
        KeyCode::Char('T') if list_active && !model.ui.banner_focus => open_tag_editor(model),
        KeyCode::Char('P') if list_active => {
            model.ui.selected_dag = model.selected_dag_id();
            let (_, hide_paused) = model.nav.list_mut();
            *hide_paused = !*hide_paused;
        }
        KeyCode::Up | KeyCode::Down | KeyCode::Char('j' | 'k') if in_details => {}
        KeyCode::Up => model.select_instance(previous),
        KeyCode::Down => model.select_instance(next),
        KeyCode::Char('k') if vim => model.select_instance(previous),
        KeyCode::Char('j') if vim => model.select_instance(next),
        KeyCode::Char('i') if count > 0 => model.select_instance((model.selected + 1) % count),
        KeyCode::Char('r') => model.begin_check(model.selected),
        KeyCode::Char('S') => model.ui.startup_forced = !model.ui.startup_forced,
        KeyCode::Char('?') => model.nav.push(Screen::Help),
        KeyCode::Char('z') => toggle_time_zone(model),
        _ => {}
    }
    KeyOutcome::Continue
}

const PAGE: isize = 10;

#[derive(Clone, Copy)]
enum Move {
    By(isize),
    Top,
    Bottom,
}

/// Moves the cursor, limited to the list. Up from the first row goes to the
/// import-error banner when there is one, and Down leaves it again.
fn move_cursor(model: &mut Model, movement: Move) {
    if model.ui.banner_focus {
        match movement {
            Move::By(n) if n < 0 => return,
            Move::By(1) => {
                model.ui.banner_focus = false;
                return;
            }
            _ => model.ui.banner_focus = false,
        }
    }
    let rows: Vec<String> = model
        .dag_rows()
        .into_iter()
        .flat_map(|(_, rows)| rows.into_iter().map(|r| r.dag_id))
        .collect();
    let has_banner = model
        .selected_instance()
        .is_some_and(|i| !i.import_errors.is_empty());
    let (selected, _) = model.nav.list_mut();
    if *selected == 0 && has_banner && matches!(movement, Move::By(-1)) {
        model.ui.banner_focus = true;
        return;
    }
    let last = rows.len().saturating_sub(1);
    *selected = match movement {
        Move::By(n) => selected.saturating_add_signed(n).min(last),
        Move::Top => 0,
        Move::Bottom => last,
    };
    model.ui.selected_dag = rows.get(*selected).cloned();
}

fn open_selected(model: &mut Model) {
    if model.ui.banner_focus {
        if let Some(dialog) = import_error_dialog(model) {
            model.ui.dialog = Some(dialog);
        }
        return;
    }
    if let Some(dag_id) = model.selected_dag_id() {
        model.ui.selected_dag = Some(dag_id.clone());
        model.nav.push(Screen::DagDetails { dag_id });
    }
}

fn import_error_dialog(model: &Model) -> Option<Dialog> {
    let instance = model.selected_instance()?;
    let remote = instance.remote_dags.as_deref();
    let errors = &instance.import_errors;
    let first = errors.first()?;
    let name = |e: &ImportError| import_summary(e, remote).file;
    if errors.len() == 1 {
        return Some(Dialog::Text {
            title: format!("Import error: {}", name(first)),
            lines: first.stack_trace.lines().map(str::to_string).collect(),
            scroll: 0,
        });
    }
    let mut lines = Vec::new();
    for error in errors {
        if !lines.is_empty() {
            lines.push(String::new());
        }
        lines.push(format!("── {} ──", name(error)));
        lines.extend(error.stack_trace.lines().map(str::to_string));
    }
    Some(Dialog::Text {
        title: format!("{} import errors", errors.len()),
        lines,
        scroll: 0,
    })
}

fn handle_dialog_key(model: &mut Model, code: KeyCode) {
    match &model.ui.dialog {
        Some(Dialog::Text { .. }) => scroll_text_dialog(model, code),
        Some(Dialog::TagList { .. }) => tag_list_key(model, code),
        Some(Dialog::TagEdit { .. }) => tag_edit_key(model, code),
        None => {}
    }
}

fn scroll_text_dialog(model: &mut Model, code: KeyCode) {
    let Some(Dialog::Text { lines, scroll, .. }) = &mut model.ui.dialog else {
        return;
    };
    let last = lines.len().saturating_sub(1);
    match code {
        KeyCode::Esc | KeyCode::Enter | KeyCode::Char('q') => model.ui.dialog = None,
        KeyCode::Up | KeyCode::Char('k') => *scroll = scroll.saturating_sub(1),
        KeyCode::Down | KeyCode::Char('j') => *scroll = (*scroll + 1).min(last),
        KeyCode::PageUp => *scroll = scroll.saturating_sub(PAGE as usize),
        KeyCode::PageDown => *scroll = (*scroll + PAGE as usize).min(last),
        _ => {}
    }
}

/// `0` clears the tag filter. `1`-`9` pick the Nth tag in the row.
fn pick_tag_by_number(model: &mut Model, digit: char) {
    let Some(n) = digit.to_digit(10) else {
        return;
    };
    let tag = match n {
        0 => None,
        n => match model.tag_row().into_iter().nth(n as usize - 1) {
            Some((label, _)) => Some(label),
            None => return,
        },
    };
    set_tag_filter(model, tag);
}

fn set_tag_filter(model: &mut Model, tag: Option<String>) {
    model.ui.selected_dag = model.selected_dag_id();
    match tag {
        Some(tag) => {
            if model.tags.filter.is_none() {
                model.tags.frozen = Some(model.tag_row().into_iter().map(|(l, _)| l).collect());
            }
            model.tags.pick(&tag);
        }
        None => {
            model.tags.filter = None;
            model.tags.frozen = None;
        }
    }
}

fn open_tag_list(model: &mut Model) {
    let items = model.tag_index().row(&[]);
    model.ui.dialog = Some(Dialog::TagList { items, selected: 0 });
}

fn tag_list_key(model: &mut Model, code: KeyCode) {
    let Some(Dialog::TagList { items, selected }) = &mut model.ui.dialog else {
        return;
    };
    let last = items.len().saturating_sub(1);
    match code {
        KeyCode::Esc | KeyCode::Char('q' | '#') => model.ui.dialog = None,
        KeyCode::Up => *selected = selected.saturating_sub(1),
        KeyCode::Down => *selected = (*selected + 1).min(last),
        KeyCode::PageUp => *selected = selected.saturating_sub(PAGE as usize),
        KeyCode::PageDown => *selected = (*selected + PAGE as usize).min(last),
        KeyCode::Home => *selected = 0,
        KeyCode::End => *selected = last,
        KeyCode::Enter => {
            let tag = items.get(*selected).map(|(label, _)| label.clone());
            model.ui.dialog = None;
            if tag.is_some() {
                set_tag_filter(model, tag);
            }
        }
        _ => {}
    }
}

fn open_tag_editor(model: &mut Model) {
    if let (Some(problem), Some(path)) = (&model.tags.problem, &model.tags.path) {
        let message = format!("Fix {} first: {problem}", path.display());
        model.ui.toasts.push(Toast::error(message));
        return;
    }
    let Some(dag_id) = model.selected_dag_id() else {
        return;
    };
    let tags = model.tags.local.exact(&dag_id);
    model.ui.dialog = Some(Dialog::TagEdit {
        dag_id,
        tags,
        selected: 0,
        input: None,
    });
}

fn tag_edit_key(model: &mut Model, code: KeyCode) {
    let Some(Dialog::TagEdit {
        dag_id,
        tags,
        selected,
        input,
    }) = &mut model.ui.dialog
    else {
        return;
    };
    if let Some(text) = input {
        match code {
            KeyCode::Esc => *input = None,
            KeyCode::Enter => {
                let name = text.trim().to_string();
                if !name.is_empty() && !tags.iter().any(|t| t.to_lowercase() == name.to_lowercase())
                {
                    tags.push(name);
                    *selected = tags.len() - 1;
                }
                *input = None;
            }
            KeyCode::Backspace => {
                text.pop();
            }
            KeyCode::Char(c) if !c.is_control() => text.push(c),
            _ => {}
        }
        return;
    }
    match code {
        KeyCode::Char('a') => *input = Some(String::new()),
        KeyCode::Char('d') | KeyCode::Delete if *selected < tags.len() => {
            tags.remove(*selected);
            *selected = (*selected).min(tags.len().saturating_sub(1));
        }
        KeyCode::Up => *selected = selected.saturating_sub(1),
        KeyCode::Down => *selected = (*selected + 1).min(tags.len().saturating_sub(1)),
        KeyCode::Esc => {
            let (dag_id, tags) = (dag_id.clone(), tags.clone());
            model.ui.dialog = None;
            save_local_tags(model, &dag_id, tags);
        }
        _ => {}
    }
}

/// Writes the DAG's local tags to `tags.yaml`. Nothing is written when they did not change.
fn save_local_tags(model: &mut Model, dag_id: &str, tags: Vec<String>) {
    if model.tags.local.exact(dag_id) == tags {
        return;
    }
    let mut local = model.tags.local.clone();
    local.set_exact(dag_id, tags);
    if let Some(path) = &model.tags.path
        && let Err(err) = crate::tags_file::save(path, &local)
    {
        crate::debug_log(&format!("saving local tags failed: {err:#}"));
        model.ui.toasts.push(Toast::error(format!(
            "Couldn't save local tags to {}.",
            path.display()
        )));
        return;
    }
    model.tags.local = local;
    model
        .ui
        .toasts
        .push(Toast::info(format!("Saved local tags for {dag_id}")));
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
    use crate::model::{InstanceStatus, Screen, WorkerCommand};
    use crate::services::instance::Request;
    use crossterm::event::KeyModifiers;

    fn model(vim: bool) -> Model {
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n  - name: b\n    kind: airflow\n    url: http://b\n    username: u\n    password: p\n  - name: c\n    kind: airflow\n    url: http://c\n    username: u\n    password: p\n";
        let mut config = Config::from_yaml(yaml, &|_| None).unwrap();
        config.vim_mode = vim;
        Model::from_config(&config, Tz::UTC)
    }

    fn list_screen(selected: usize, hide_paused: bool) -> Screen {
        Screen::DagList {
            selected,
            hide_paused,
        }
    }

    /// Instance `a` with a loaded list: `a1` fails, `a2`, `a3` are fine, `p` is paused.
    fn loaded(vim: bool) -> Model {
        let mut m = model(vim);
        let dags = ["a1", "a2", "a3", "p"].map(|id| {
            serde_json::from_value::<crate::airflow::types::Dag>(serde_json::json!({
                "dag_id": id, "is_paused": id == "p", "fileloc": format!("/{id}.py"),
                "file_token": "t", "has_import_errors": id == "a1",
            }))
            .unwrap()
        });
        m.instances[0].dags = dags.to_vec();
        m.instances[0].last_refreshed = Some(m.now);
        m.sync_list_selection();
        m
    }

    fn cursor(m: &Model) -> (usize, Option<String>) {
        (m.nav.list().0, m.selected_dag_id())
    }

    fn with_import_error(m: &mut Model) {
        m.instances[0].import_errors = vec![
            serde_json::from_value(serde_json::json!({
                "filename": "/a1.py", "stack_trace": "Traceback\nBoom: bad\n", "timestamp": null,
            }))
            .unwrap(),
        ];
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
    fn i_cycles_instances_and_activates_worker() {
        let mut m = model(false);
        press(&mut m, KeyCode::Char('i'));
        assert_eq!(m.selected, 1);
        let commands: Vec<_> = m
            .outbox
            .iter()
            .map(|c| match c {
                WorkerCommand::SetActive { instance, active } => (*instance, *active),
                other => panic!("unexpected {other:?}"),
            })
            .collect();
        assert_eq!(commands, [(0, false), (1, true)]);
    }

    #[test]
    fn alt_digits_jump_and_out_of_range_does_nothing() {
        let mut m = model(false);
        handle_key(&mut m, KeyEvent::new(KeyCode::Char('3'), KeyModifiers::ALT));
        assert_eq!(m.selected, 2);
        handle_key(&mut m, KeyEvent::new(KeyCode::Char('9'), KeyModifiers::ALT));
        assert_eq!(m.selected, 2);
        assert_eq!(m.outbox.len(), 2);
    }

    #[test]
    fn r_rechecks_current_instance() {
        let mut m = model(false);
        m.selected = 1;
        press(&mut m, KeyCode::Char('r'));
        assert!(matches!(m.instances[1].status, InstanceStatus::Checking(_)));
        assert!(matches!(m.instances[0].status, InstanceStatus::NotChecked));
        assert!(matches!(
            m.outbox.as_slice(),
            [WorkerCommand::Send {
                instance: 1,
                request: Request::Check
            }]
        ));
    }

    #[test]
    fn capital_s_toggles_the_startup_panel_and_esc_closes_it() {
        let mut m = model(false);
        press(&mut m, KeyCode::Char('S'));
        assert!(m.ui.startup_forced);
        assert_eq!(press(&mut m, KeyCode::Esc), KeyOutcome::Continue);
        assert!(!m.ui.startup_forced);
        press(&mut m, KeyCode::Char('S'));
        press(&mut m, KeyCode::Char('S'));
        assert!(!m.ui.startup_forced);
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
        assert_eq!(*m.nav.current(), list_screen(0, false));

        press(&mut m, KeyCode::Char('?'));
        assert_eq!(press(&mut m, KeyCode::Char('q')), KeyOutcome::Continue);
        assert_eq!(*m.nav.current(), list_screen(0, false));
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

    #[test]
    fn arrows_move_the_cursor_once_the_list_is_loaded() {
        let mut m = loaded(false);
        assert_eq!(cursor(&m), (0, Some("a1".to_string())));
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Down);
        assert_eq!(cursor(&m), (2, Some("a3".to_string())));
        for _ in 0..5 {
            press(&mut m, KeyCode::Down);
        }
        assert_eq!(cursor(&m), (3, Some("p".to_string())));
        press(&mut m, KeyCode::Up);
        assert_eq!(cursor(&m), (2, Some("a3".to_string())));
        assert_eq!(m.selected, 0);
        assert!(
            m.outbox
                .iter()
                .all(|c| !matches!(c, WorkerCommand::SetActive { active: false, .. }))
        );
    }

    #[test]
    fn page_keys_and_g_jump() {
        let mut m = loaded(false);
        press(&mut m, KeyCode::PageDown);
        assert_eq!(cursor(&m), (3, Some("p".to_string())));
        press(&mut m, KeyCode::PageUp);
        assert_eq!(cursor(&m), (0, Some("a1".to_string())));
        press(&mut m, KeyCode::Char('G'));
        assert_eq!(cursor(&m), (3, Some("p".to_string())));
        press(&mut m, KeyCode::Char('g'));
        assert_eq!(cursor(&m), (0, Some("a1".to_string())));
        press(&mut m, KeyCode::End);
        assert_eq!(cursor(&m), (3, Some("p".to_string())));
        press(&mut m, KeyCode::Home);
        assert_eq!(cursor(&m), (0, Some("a1".to_string())));
    }

    #[test]
    fn j_and_k_move_the_cursor_in_vim_mode_only() {
        let mut vim = loaded(true);
        press(&mut vim, KeyCode::Char('j'));
        assert_eq!(cursor(&vim), (1, Some("a2".to_string())));
        press(&mut vim, KeyCode::Char('k'));
        assert_eq!(cursor(&vim), (0, Some("a1".to_string())));
        let mut plain = loaded(false);
        press(&mut plain, KeyCode::Char('j'));
        assert_eq!(cursor(&plain), (0, Some("a1".to_string())));
    }

    #[test]
    fn enter_opens_details_and_esc_or_q_returns() {
        let mut m = loaded(false);
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Enter);
        assert_eq!(
            *m.nav.current(),
            Screen::DagDetails {
                dag_id: "a2".into()
            }
        );
        assert_eq!(press(&mut m, KeyCode::Esc), KeyOutcome::Continue);
        assert_eq!(*m.nav.current(), list_screen(1, false));
        press(&mut m, KeyCode::Enter);
        assert_eq!(press(&mut m, KeyCode::Char('q')), KeyOutcome::Continue);
        assert_eq!(*m.nav.current(), list_screen(1, false));
        assert_eq!(press(&mut m, KeyCode::Char('q')), KeyOutcome::Quit);
    }

    #[test]
    fn arrows_do_nothing_on_the_details_screen() {
        let mut m = loaded(false);
        press(&mut m, KeyCode::Enter);
        press(&mut m, KeyCode::Down);
        assert_eq!(cursor(&m), (0, Some("a1".to_string())));
        assert_eq!(m.selected, 0);
    }

    #[test]
    fn help_opens_over_details_and_closes_back_to_them() {
        let mut m = loaded(false);
        press(&mut m, KeyCode::Enter);
        press(&mut m, KeyCode::Char('?'));
        press(&mut m, KeyCode::Esc);
        assert_eq!(
            *m.nav.current(),
            Screen::DagDetails {
                dag_id: "a1".into()
            }
        );
    }

    #[test]
    fn capital_p_hides_paused_rows_and_the_cursor_stays_on_its_dag() {
        let mut m = loaded(false);
        press(&mut m, KeyCode::Char('G'));
        assert_eq!(cursor(&m), (3, Some("p".to_string())));
        press(&mut m, KeyCode::Char('P'));
        assert_eq!(m.nav.list(), (2, true));
        assert_eq!(m.selected_dag_id().as_deref(), Some("a3"));
        press(&mut m, KeyCode::Char('P'));
        assert!(!m.nav.list().1);
    }

    #[test]
    fn up_from_the_first_row_focuses_the_import_banner_and_enter_opens_the_trace() {
        let mut m = loaded(false);
        with_import_error(&mut m);
        press(&mut m, KeyCode::Up);
        assert!(m.ui.banner_focus);
        press(&mut m, KeyCode::Enter);
        let Some(crate::model::Dialog::Text { title, lines, .. }) = &m.ui.dialog else {
            panic!("no dialog");
        };
        assert!(title.contains("a1.py"), "{title}");
        assert!(lines.iter().any(|l| l == "Boom: bad"), "{lines:?}");
        assert_eq!(*m.nav.current(), list_screen(0, false));
        press(&mut m, KeyCode::Esc);
        assert!(m.ui.dialog.is_none());
        press(&mut m, KeyCode::Down);
        assert!(!m.ui.banner_focus);
        press(&mut m, KeyCode::Enter);
        assert!(matches!(m.nav.current(), Screen::DagDetails { .. }));
    }

    #[test]
    fn up_from_the_first_row_does_nothing_without_import_errors() {
        let mut m = loaded(false);
        press(&mut m, KeyCode::Up);
        assert!(!m.ui.banner_focus);
    }

    #[test]
    fn the_dialog_swallows_keys_and_scrolls() {
        let mut m = loaded(false);
        m.ui.dialog = Some(crate::model::Dialog::Text {
            title: "t".into(),
            lines: vec!["1".into(), "2".into(), "3".into()],
            scroll: 0,
        });
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Down);
        let Some(crate::model::Dialog::Text { scroll, .. }) = &m.ui.dialog else {
            panic!()
        };
        assert_eq!(*scroll, 2);
        assert_eq!(cursor(&m).0, 0);
        assert_eq!(press(&mut m, KeyCode::Char('q')), KeyOutcome::Continue);
        assert!(m.ui.dialog.is_none());
    }

    #[test]
    fn enter_with_no_rows_does_nothing() {
        let mut m = model(false);
        m.instances[0].last_refreshed = Some(m.now);
        press(&mut m, KeyCode::Enter);
        assert_eq!(*m.nav.current(), list_screen(0, false));
    }

    #[test]
    fn switching_instance_puts_the_cursor_back_on_the_first_row() {
        let mut m = loaded(false);
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Char('i'));
        press(&mut m, KeyCode::Char('i'));
        press(&mut m, KeyCode::Char('i'));
        assert_eq!(m.selected, 0);
        assert_eq!(cursor(&m), (0, Some("a1".to_string())));
    }

    #[test]
    fn enter_anchors_the_cursor_so_esc_returns_to_the_same_dag_after_a_reorder() {
        let mut m = loaded(false);
        press(&mut m, KeyCode::Enter);
        assert_eq!(
            *m.nav.current(),
            Screen::DagDetails {
                dag_id: "a1".into()
            }
        );
        // A refresh sorts a new DAG in before it
        m.instances[0].dags.push(
            serde_json::from_value(serde_json::json!({
                "dag_id": "a0", "is_paused": false, "fileloc": "/a0.py", "file_token": "t",
                "has_import_errors": true,
            }))
            .unwrap(),
        );
        m.sync_list_selection();
        press(&mut m, KeyCode::Esc);
        assert_eq!(cursor(&m), (1, Some("a1".to_string())));
    }

    #[test]
    fn capital_p_anchors_the_cursor() {
        let mut m = loaded(false);
        press(&mut m, KeyCode::Char('P'));
        assert_eq!(m.ui.selected_dag.as_deref(), Some("a1"));
    }

    #[test]
    fn switching_instance_from_details_goes_back_to_that_instances_list() {
        let mut m = loaded(false);
        press(&mut m, KeyCode::Enter);
        press(&mut m, KeyCode::Char('i'));
        assert_eq!(m.selected, 1);
        assert_eq!(*m.nav.current(), list_screen(0, false));
        press(&mut m, KeyCode::Enter);
        handle_key(&mut m, KeyEvent::new(KeyCode::Char('1'), KeyModifiers::ALT));
        assert_eq!(m.selected, 0);
        assert!(matches!(m.nav.current(), Screen::DagList { .. }));
    }

    /// `a1`, `a2` tagged `Reports`/`reports`; `a3` tagged `prices`; `p` untagged.
    fn tagged() -> Model {
        let mut m = loaded(false);
        for (dag, tags) in
            m.instances[0]
                .dags
                .iter_mut()
                .zip([&["Reports"][..], &["reports"], &["prices"], &[]])
        {
            dag.tags = tags
                .iter()
                .map(|t| crate::airflow::types::Tag {
                    name: t.to_string(),
                })
                .collect();
        }
        m
    }

    fn shown(m: &Model) -> Vec<String> {
        m.dag_rows()
            .into_iter()
            .flat_map(|(_, rows)| rows.into_iter().map(|r| r.dag_id))
            .collect()
    }

    fn tags_path(name: &str) -> std::path::PathBuf {
        let dir =
            std::env::temp_dir().join(format!("airflow-tui-kb-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir.join("tags.yaml")
    }

    fn type_text(m: &mut Model, text: &str) {
        for c in text.chars() {
            press(m, KeyCode::Char(c));
        }
    }

    fn row_names(m: &Model) -> Vec<String> {
        m.tag_row().into_iter().map(|(n, _)| n).collect()
    }

    #[test]
    fn number_key_filters_to_nth_tag() {
        let mut m = tagged();
        assert_eq!(shown(&m), ["a1", "a2", "a3", "p"]);
        assert_eq!(row_names(&m), ["reports", "prices"]);
        press(&mut m, KeyCode::Char('2'));
        assert_eq!(m.tags.filter.as_deref(), Some("prices"));
        assert_eq!(shown(&m), ["a3"]);
        assert_eq!(m.selected_dag_id().as_deref(), Some("a3"));
        press(&mut m, KeyCode::Char('1'));
        assert_eq!(m.tags.filter.as_deref(), Some("reports"));
        assert_eq!(shown(&m), ["a1", "a2"]);
        press(&mut m, KeyCode::Char('0'));
        assert_eq!(m.tags.filter, None);
        assert_eq!(shown(&m).len(), 4);
    }

    #[test]
    fn the_row_keeps_its_order_while_a_filter_is_on() {
        let mut m = tagged();
        press(&mut m, KeyCode::Char('2'));
        assert_eq!(row_names(&m), ["reports", "prices"]);
        press(&mut m, KeyCode::Char('2'));
        assert_eq!(m.tags.filter.as_deref(), Some("prices"));
        press(&mut m, KeyCode::Char('1'));
        press(&mut m, KeyCode::Char('2'));
        assert_eq!(m.tags.filter.as_deref(), Some("prices"));
        // Clearing the filter lets the tag used last come first.
        press(&mut m, KeyCode::Char('0'));
        assert_eq!(row_names(&m), ["prices", "reports"]);
    }

    #[test]
    fn the_tag_filter_works_with_hidden_paused_dags() {
        let mut m = tagged();
        m.instances[0].dags[3].tags = vec![crate::airflow::types::Tag {
            name: "prices".into(),
        }];
        press(&mut m, KeyCode::Char('1'));
        assert_eq!(shown(&m), ["a3", "p"]);
        press(&mut m, KeyCode::Char('P'));
        assert_eq!(shown(&m), ["a3"]);
        press(&mut m, KeyCode::Char('0'));
        assert_eq!(shown(&m), ["a1", "a2", "a3"]);
    }

    #[test]
    fn a_cursor_dag_that_is_filtered_away_lands_on_a_visible_row() {
        let mut m = tagged();
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Down);
        assert_eq!(m.selected_dag_id().as_deref(), Some("a3"));
        press(&mut m, KeyCode::Char('1'));
        assert_eq!(shown(&m), ["a1", "a2"]);
        assert_eq!(m.selected_dag_id().as_deref(), Some("a2"));
        assert!(m.nav.list().0 < 2);
    }

    #[test]
    fn t_on_an_unreadable_tags_file_explains_and_opens_nothing() {
        let mut m = tagged();
        crate::handlers::tags::apply_loaded(
            &mut m,
            std::path::PathBuf::from("/x/tags.yaml"),
            Err(anyhow::anyhow!("`all` must map DAG ids to lists of tags")),
        );
        assert_eq!(
            m.ui.toasts.last().unwrap().message,
            "Couldn't use /x/tags.yaml: `all` must map DAG ids to lists of tags"
        );
        m.ui.toasts.clear();
        press(&mut m, KeyCode::Char('T'));
        assert!(m.ui.dialog.is_none());
        let toast = m.ui.toasts.last().unwrap();
        assert_eq!(toast.kind, crate::model::ToastKind::Error);
        assert_eq!(
            toast.message,
            "Fix /x/tags.yaml first: `all` must map DAG ids to lists of tags"
        );
        assert!(m.tags.local.all.is_empty());
    }

    #[test]
    fn a_readable_tags_file_is_applied_without_a_toast() {
        let mut m = tagged();
        let mut local = crate::logic::tags::LocalTags::default();
        local.set_exact("a1", vec!["mine".into()]);
        crate::handlers::tags::apply_loaded(&mut m, "/x/tags.yaml".into(), Ok(local));
        assert!(m.ui.toasts.is_empty());
        assert_eq!(m.tags.local.exact("a1"), ["mine"]);
        press(&mut m, KeyCode::Char('T'));
        assert!(m.ui.dialog.is_some());
    }

    #[test]
    fn a_number_past_the_end_of_the_row_does_nothing() {
        let mut m = tagged();
        press(&mut m, KeyCode::Char('9'));
        assert_eq!(m.tags.filter, None);
        assert!(m.tags.recent.is_empty());
    }

    #[test]
    fn number_keys_do_nothing_off_the_dag_list() {
        let mut m = tagged();
        m.instances[0].last_refreshed = None;
        press(&mut m, KeyCode::Char('1'));
        assert_eq!(m.tags.filter, None);
    }

    #[test]
    fn switching_instance_clears_the_tag_filter() {
        let mut m = tagged();
        press(&mut m, KeyCode::Char('1'));
        press(&mut m, KeyCode::Char('i'));
        assert_eq!(m.tags.filter, None);
    }

    #[test]
    fn hash_lists_every_tag_and_enter_filters() {
        let mut m = tagged();
        press(&mut m, KeyCode::Char('#'));
        assert!(matches!(
            m.ui.dialog,
            Some(Dialog::TagList { selected: 0, .. })
        ));
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Enter);
        assert!(m.ui.dialog.is_none());
        assert_eq!(m.tags.filter.as_deref(), Some("prices"));
        assert_eq!(m.tags.recent, ["prices"]);
        press(&mut m, KeyCode::Char('#'));
        press(&mut m, KeyCode::Esc);
        assert!(m.ui.dialog.is_none());
        assert_eq!(m.tags.filter.as_deref(), Some("prices"));
    }

    #[test]
    fn t_adds_and_removes_local_tags_and_esc_saves() {
        let path = tags_path("edit");
        let mut m = tagged();
        m.tags.path = Some(path.clone());
        press(&mut m, KeyCode::Char('T'));
        let Some(Dialog::TagEdit { dag_id, tags, .. }) = &m.ui.dialog else {
            panic!("{:?}", m.ui.dialog);
        };
        assert_eq!((dag_id.as_str(), tags.len()), ("a1", 0));
        press(&mut m, KeyCode::Char('a'));
        type_text(&mut m, "mine");
        press(&mut m, KeyCode::Enter);
        press(&mut m, KeyCode::Char('a'));
        type_text(&mut m, "x y");
        press(&mut m, KeyCode::Backspace);
        press(&mut m, KeyCode::Enter);
        press(&mut m, KeyCode::Char('d'));
        press(&mut m, KeyCode::Esc);
        assert!(m.ui.dialog.is_none());
        assert_eq!(m.tags.local.exact("a1"), ["mine"]);
        assert_eq!(
            m.ui.toasts.last().unwrap().message,
            "Saved local tags for a1"
        );
        let saved = crate::tags_file::load(&path).unwrap();
        assert_eq!(saved, m.tags.local);
        assert!(m.tag_index().has("a1", "MINE"));
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }

    #[test]
    fn esc_in_the_name_field_cancels_only_the_field() {
        let mut m = tagged();
        press(&mut m, KeyCode::Char('T'));
        press(&mut m, KeyCode::Char('a'));
        type_text(&mut m, "oops");
        press(&mut m, KeyCode::Esc);
        assert!(matches!(
            m.ui.dialog,
            Some(Dialog::TagEdit { input: None, .. })
        ));
        press(&mut m, KeyCode::Esc);
        assert!(m.ui.dialog.is_none());
        assert!(m.tags.local.all.is_empty());
        assert!(m.ui.toasts.is_empty());
    }

    #[test]
    fn a_failed_save_says_so_and_keeps_the_old_tags() {
        let dir = tags_path("fail");
        std::fs::create_dir_all(dir.parent().unwrap()).unwrap();
        // A directory where the file should be makes the write fail.
        std::fs::create_dir_all(&dir).unwrap();
        let mut m = tagged();
        m.tags.path = Some(dir.clone());
        press(&mut m, KeyCode::Char('T'));
        press(&mut m, KeyCode::Char('a'));
        type_text(&mut m, "mine");
        press(&mut m, KeyCode::Enter);
        press(&mut m, KeyCode::Esc);
        assert!(m.tags.local.all.is_empty());
        let toast = m.ui.toasts.last().unwrap();
        assert_eq!(toast.kind, crate::model::ToastKind::Error);
        assert!(toast.message.contains("Couldn't save local tags"));
        std::fs::remove_dir_all(dir.parent().unwrap()).unwrap();
    }
}
