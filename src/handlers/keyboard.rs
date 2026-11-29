use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};

use chrono_tz::Tz;

use crate::airflow::types::ImportError;
use crate::handlers::switch::switch_instance;
use crate::handlers::{code, details, log, today, varconn, web, week};
use crate::logic::dag_list::import_summary;
use crate::logic::grid::window_start;
use crate::model::{Dialog, GridCursor, Model, Screen, Toast};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyOutcome {
    Continue,
    Quit,
}

pub fn handle_key(model: &mut Model, key: KeyEvent) -> KeyOutcome {
    if key.kind != KeyEventKind::Press {
        return KeyOutcome::Continue;
    }
    if key.modifiers.contains(KeyModifiers::CONTROL) && matches!(key.code, KeyCode::Char(_)) {
        return if key.code == KeyCode::Char('c') {
            KeyOutcome::Quit
        } else {
            KeyOutcome::Continue
        };
    }
    if model.ui.overlay.is_some() {
        details::overlay_key(model, key.code);
        return KeyOutcome::Continue;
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
        switch_instance(model, c as usize - '1' as usize);
        return KeyOutcome::Continue;
    }
    if key.code == KeyCode::Char('W') {
        web::open(model);
        return KeyOutcome::Continue;
    }
    // The startup panel covers the screen, so its keys are the panel's
    let covered = model.shows_startup();
    if !covered && screen_key(model, key.code) {
        return KeyOutcome::Continue;
    }
    let list_active = !covered && matches!(model.nav.base(), Screen::DagList { .. });
    let in_details = !covered && matches!(model.nav.base(), Screen::DagDetails { .. });
    let vim = model.ui.vim_mode;
    let previous = model.selected.saturating_sub(1);
    let next = (model.selected + 1).min(count.saturating_sub(1));
    match key.code {
        KeyCode::Esc if model.ui.startup_forced => model.ui.startup_forced = false,
        KeyCode::Esc | KeyCode::Char('q') if in_details => {
            model.nav.pop();
        }
        KeyCode::Esc | KeyCode::Char('q') => return KeyOutcome::Quit,
        KeyCode::Enter
        | KeyCode::PageUp
        | KeyCode::PageDown
        | KeyCode::Char('R' | 'X' | 'E' | '[' | ']')
            if in_details =>
        {
            details::key(model, key.code)
        }
        KeyCode::Char('s') if list_active || in_details => model.open_today(),
        KeyCode::Char('c') if in_details => code::open(model),
        KeyCode::Char('v') if list_active => varconn::open_variables(model),
        KeyCode::Char('c') if list_active => varconn::open_connections(model),
        KeyCode::Char('L') if in_details => log::open(model),
        KeyCode::Char('l') if in_details && !vim => log::open(model),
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
        KeyCode::Left if in_details => move_in_grid(model, GridMove::Older),
        KeyCode::Right if in_details => move_in_grid(model, GridMove::Newer),
        KeyCode::Up if in_details => move_in_grid(model, GridMove::Up),
        KeyCode::Down if in_details => move_in_grid(model, GridMove::Down),
        KeyCode::Char('h') if in_details && vim => move_in_grid(model, GridMove::Older),
        KeyCode::Char('l') if in_details && vim => move_in_grid(model, GridMove::Newer),
        KeyCode::Char('k') if in_details && vim => move_in_grid(model, GridMove::Up),
        KeyCode::Char('j') if in_details && vim => move_in_grid(model, GridMove::Down),
        KeyCode::Char('j' | 'k') if in_details => {}
        KeyCode::Up => switch_instance(model, previous),
        KeyCode::Down => switch_instance(model, next),
        KeyCode::Char('k') if vim => switch_instance(model, previous),
        KeyCode::Char('j') if vim => switch_instance(model, next),
        KeyCode::Char('i') if count > 0 => switch_instance(model, (model.selected + 1) % count),
        KeyCode::Char('r') => model.begin_check(model.selected),
        KeyCode::Char('S') => model.ui.startup_forced = !model.ui.startup_forced,
        KeyCode::Char('?') => model.nav.push(Screen::Help),
        KeyCode::Char('z') => toggle_time_zone(model),
        _ => {}
    }
    KeyOutcome::Continue
}

/// A key for the screen's own handler. False when it belongs to the rest of the app.
fn screen_key(model: &mut Model, code: KeyCode) -> bool {
    match model.nav.base() {
        Screen::TaskLog { .. } => log::key(model, code),
        Screen::Code { .. } => code::key(model, code),
        Screen::Today { .. } => today::key(model, code),
        Screen::Week { .. } => week::key(model, code),
        Screen::Variables { .. } | Screen::Connections { .. } => varconn::key(model, code),
        _ => false,
    }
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

#[derive(Clone, Copy)]
enum GridMove {
    /// Left: toward older runs.
    Older,
    Newer,
    Up,
    Down,
}

/// Moves the details cursor: left and right along the runs, up and down
/// between the run row and the tasks. Older than the oldest loaded run asks
/// for more. The first run column is the newest, so a cursor on nothing goes
/// there first.
fn move_in_grid(model: &mut Model, movement: GridMove) {
    let Screen::DagDetails {
        dag_id,
        cursor,
        scroll,
    } = model.nav.base().clone()
    else {
        return;
    };
    let Some(state) = model.details(&dag_id) else {
        return;
    };
    let (runs, tasks) = (state.runs.len(), state.order.len());
    let newest_run = if runs > 0 {
        GridCursor::Run(0)
    } else {
        GridCursor::None
    };
    let at_run = |c: GridCursor, run: usize| match c {
        GridCursor::Cell { task, .. } => GridCursor::Cell { task, run },
        _ => GridCursor::Run(run),
    };
    let next = match (movement, cursor) {
        (GridMove::Older | GridMove::Newer | GridMove::Down, GridCursor::None) => newest_run,
        (GridMove::Up, GridCursor::None) => GridCursor::None,
        (GridMove::Older, c) => {
            let run = c.run().unwrap_or(0);
            if run + 1 < runs {
                at_run(c, run + 1)
            } else {
                model.request_older_runs(&dag_id);
                c
            }
        }
        (GridMove::Newer, c) => at_run(c, c.run().unwrap_or(0).saturating_sub(1)),
        (GridMove::Down, GridCursor::Run(run)) if tasks > 0 => GridCursor::Cell { task: 0, run },
        (GridMove::Down, GridCursor::Cell { task, run }) => GridCursor::Cell {
            task: (task + 1).min(tasks.saturating_sub(1)),
            run,
        },
        (GridMove::Down, c) => c,
        (GridMove::Up, GridCursor::Run(_)) => GridCursor::None,
        (GridMove::Up, GridCursor::Cell { task: 0, run }) => GridCursor::Run(run),
        (GridMove::Up, GridCursor::Cell { task, run }) => GridCursor::Cell {
            task: task - 1,
            run,
        },
    };
    let visible = model.visible_runs(&dag_id);
    let new_scroll = window_start(scroll, next.run(), visible, runs);
    if let Screen::DagDetails { cursor, scroll, .. } = model.nav.base_mut() {
        *cursor = next;
        *scroll = new_scroll;
    }
    if new_scroll != scroll {
        model.request_visible_tis();
    }
    if next != cursor {
        model.ui.reset_panel();
        model.request_panel();
    }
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
        model.open_details(dag_id);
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
    today::zone_changed(model);
    week::zone_changed(model);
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
    fn letter_keys_held_with_control_do_nothing() {
        let ctrl = |c| KeyEvent::new(KeyCode::Char(c), KeyModifiers::CONTROL);
        let mut m = model_in("UTC", Tz::Europe__Berlin);
        handle_key(&mut m, ctrl('z'));
        assert_eq!(m.tz, Tz::UTC);
        handle_key(&mut m, ctrl('r'));
        assert!(matches!(m.instances[0].status, InstanceStatus::NotChecked));
        assert_eq!(handle_key(&mut m, ctrl('q')), KeyOutcome::Continue);
        assert!(m.outbox.is_empty() && m.ui.toasts.is_empty());

        let mut m = crate::ui::testing::details_model();
        if let Screen::DagDetails { cursor, .. } = m.nav.base_mut() {
            *cursor = GridCursor::Cell { task: 0, run: 0 };
        }
        handle_key(&mut m, ctrl('l'));
        assert!(matches!(m.nav.current(), Screen::DagDetails { .. }));
        press(&mut m, KeyCode::Char('l'));
        assert!(matches!(m.nav.current(), Screen::TaskLog { .. }));

        let mut m = loaded(false);
        let shift = KeyEvent::new(KeyCode::Char('G'), KeyModifiers::SHIFT);
        handle_key(&mut m, shift);
        assert_eq!(cursor(&m), (3, Some("p".to_string())), "Shift still works");
    }

    #[test]
    fn key_releases_are_ignored() {
        let mut m = model(false);
        let mut event = KeyEvent::new(KeyCode::Char('i'), KeyModifiers::NONE);
        event.kind = KeyEventKind::Release;
        handle_key(&mut m, event);
        assert_eq!(m.selected, 0);
    }

    fn log_screen() -> Screen {
        Screen::TaskLog {
            key: crate::airflow::client::TiKey {
                dag_id: "a1".into(),
                run_id: "r".into(),
                task_id: "t".into(),
                map_index: None,
            },
            try_number: 1,
        }
    }

    fn code_screen() -> Screen {
        Screen::Code {
            dag_id: "a1".into(),
            scroll: 0,
            selected_import: None,
            focus_imports: false,
        }
    }

    #[test]
    fn global_keys_work_on_the_log_and_code_screens() {
        for screen in [log_screen(), code_screen()] {
            let mut m = loaded(false);
            m.nav.push(screen.clone());
            press(&mut m, KeyCode::Char('z'));
            let toast = m.ui.toasts.last().map(|t| t.message.as_str());
            assert_eq!(toast, Some("Showing local time."), "z on {screen:?}");
            press(&mut m, KeyCode::Char('r'));
            assert!(
                matches!(m.instances[0].status, InstanceStatus::Checking(_)),
                "r on {screen:?}"
            );
            press(&mut m, KeyCode::Char('i'));
            assert_eq!(m.selected, 1, "i on {screen:?}");
            handle_key(&mut m, KeyEvent::new(KeyCode::Char('3'), KeyModifiers::ALT));
            assert_eq!(m.selected, 2, "Alt-3 on {screen:?}");
            press(&mut m, KeyCode::Char('S'));
            assert!(m.ui.startup_forced, "S on {screen:?}");
        }
    }

    #[test]
    fn z_and_capital_s_work_on_variables_and_connections() {
        for screen in [
            Screen::Variables { selected: 0 },
            Screen::Connections { selected: 0 },
        ] {
            let mut m = loaded(false);
            m.nav.push(screen.clone());
            press(&mut m, KeyCode::Char('z'));
            let toast = m.ui.toasts.last().map(|t| t.message.as_str());
            assert_eq!(toast, Some("Showing local time."), "z on {screen:?}");
            press(&mut m, KeyCode::Char('S'));
            assert!(m.ui.startup_forced, "S on {screen:?}");
        }
    }

    #[test]
    fn keys_on_the_startup_panel_act_on_the_panel_not_the_screen_under_it() {
        let mut m = loaded(false);
        m.nav.push(log_screen());
        m.ui.startup_forced = true;
        press(&mut m, KeyCode::Esc);
        assert!(!m.ui.startup_forced);
        assert_eq!(*m.nav.current(), log_screen(), "Esc closed only the panel");

        let mut m = loaded(false);
        m.nav.push(Screen::Variables { selected: 0 });
        m.ui.startup_forced = true;
        press(&mut m, KeyCode::Char('r'));
        assert!(matches!(m.instances[0].status, InstanceStatus::Checking(_)));
        press(&mut m, KeyCode::Down);
        assert_eq!(m.selected, 1, "Down moves between instances");
    }

    #[test]
    fn q_on_the_startup_panel_quits_even_over_the_details() {
        let mut m = loaded(false);
        press(&mut m, KeyCode::Enter);
        m.ui.startup_forced = true;
        assert_eq!(press(&mut m, KeyCode::Char('q')), KeyOutcome::Quit);
    }

    #[test]
    fn s_opens_the_schedule_only_from_the_list_and_the_details() {
        for screen in [log_screen(), code_screen()] {
            let mut m = loaded(false);
            m.nav.push(screen.clone());
            press(&mut m, KeyCode::Char('s'));
            assert_eq!(*m.nav.current(), screen);
        }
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
                dag_id: "a2".into(),
                cursor: GridCursor::None,
                scroll: 0,
            }
        );
        assert_eq!(press(&mut m, KeyCode::Esc), KeyOutcome::Continue);
        assert_eq!(*m.nav.current(), list_screen(1, false));
        press(&mut m, KeyCode::Enter);
        assert_eq!(press(&mut m, KeyCode::Char('q')), KeyOutcome::Continue);
        assert_eq!(*m.nav.current(), list_screen(1, false));
        assert_eq!(press(&mut m, KeyCode::Char('q')), KeyOutcome::Quit);
    }

    use crate::services::instance::{Response, ResponseBody};

    fn sent(m: &Model) -> Vec<Request> {
        m.outbox
            .iter()
            .filter_map(|c| match c {
                crate::model::WorkerCommand::Send { request, .. } => Some(request.clone()),
                _ => None,
            })
            .collect()
    }

    fn feed(m: &mut Model, body: ResponseBody) {
        crate::handlers::responses::apply(m, Response { instance: 0, body });
    }

    /// Details of `a1` with tasks `t1 -> t2 -> t3` and runs `r20`..`r27` (newest `r27`)
    /// of which three fit. The outbox is empty.
    fn grid(vim: bool) -> Model {
        let mut m = loaded(vim);
        m.ui.width = 22 + 6 * 3;
        press(&mut m, KeyCode::Enter);
        let task = |id: &str, down: &[&str]| {
            serde_json::from_value(serde_json::json!({"task_id": id, "downstream_task_ids": down}))
                .unwrap()
        };
        feed(
            &mut m,
            ResponseBody::DagDetails {
                details: serde_json::from_value(serde_json::json!({
                    "dag_id": "a1", "is_paused": false, "fileloc": "/a1.py", "file_token": "t",
                }))
                .unwrap(),
                tasks: vec![task("t1", &["t2"]), task("t2", &["t3"]), task("t3", &[])],
            },
        );
        let runs = (20..=27)
            .map(|d| {
                serde_json::from_value(serde_json::json!({
                    "dag_id": "a1", "dag_run_id": format!("r{d}"), "run_type": "scheduled",
                    "state": "success", "logical_date": format!("2026-11-{d}T06:00:00Z"),
                }))
                .unwrap()
            })
            .collect();
        feed(
            &mut m,
            ResponseBody::Runs {
                dag_id: "a1".into(),
                runs,
            },
        );
        m.outbox.clear();
        m
    }

    fn grid_cursor(m: &Model) -> (GridCursor, usize) {
        match m.nav.base() {
            Screen::DagDetails { cursor, scroll, .. } => (*cursor, *scroll),
            other => panic!("not on details: {other:?}"),
        }
    }

    #[test]
    fn opening_details_asks_for_the_dag_and_enough_runs() {
        let mut m = loaded(false);
        m.ui.width = 22 + 6 * 3;
        press(&mut m, KeyCode::Enter);
        let requests = sent(&m);
        assert!(
            matches!(
                requests.as_slice(),
                [
                    Request::LoadDagDetails { dag_id: a },
                    Request::LoadDagWarnings { dag_id: w },
                    Request::LoadRuns { dag_id: b, before: None, limit: 8 },
                ] if a == "a1" && b == "a1" && w == "a1"
            ),
            "{requests:?}"
        );
    }

    #[test]
    fn down_walks_from_nothing_to_the_run_row_then_the_tasks() {
        let mut m = grid(false);
        assert_eq!(grid_cursor(&m).0, GridCursor::None);
        press(&mut m, KeyCode::Down);
        assert_eq!(grid_cursor(&m).0, GridCursor::Run(0));
        press(&mut m, KeyCode::Down);
        assert_eq!(grid_cursor(&m).0, GridCursor::Cell { task: 0, run: 0 });
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Down);
        assert_eq!(grid_cursor(&m).0, GridCursor::Cell { task: 2, run: 0 });
        press(&mut m, KeyCode::Up);
        press(&mut m, KeyCode::Up);
        press(&mut m, KeyCode::Up);
        assert_eq!(grid_cursor(&m).0, GridCursor::Run(0));
        press(&mut m, KeyCode::Up);
        assert_eq!(grid_cursor(&m).0, GridCursor::None);
        press(&mut m, KeyCode::Up);
        assert_eq!(grid_cursor(&m).0, GridCursor::None);
        assert_eq!(m.selected, 0, "arrows never switch instance here");
    }

    #[test]
    fn left_and_right_move_between_runs_and_keep_the_row() {
        let mut m = grid(false);
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Left);
        press(&mut m, KeyCode::Left);
        assert_eq!(grid_cursor(&m), (GridCursor::Cell { task: 0, run: 2 }, 0));
        press(&mut m, KeyCode::Right);
        assert_eq!(grid_cursor(&m).0, GridCursor::Cell { task: 0, run: 1 });
        press(&mut m, KeyCode::Right);
        press(&mut m, KeyCode::Right);
        assert_eq!(grid_cursor(&m).0, GridCursor::Cell { task: 0, run: 0 });
    }

    #[test]
    fn left_with_nothing_selected_picks_the_newest_run() {
        let mut m = grid(false);
        press(&mut m, KeyCode::Left);
        assert_eq!(grid_cursor(&m).0, GridCursor::Run(0));
    }

    #[test]
    fn scrolling_past_the_window_asks_for_exactly_the_runs_now_on_screen() {
        let mut m = grid(false);
        press(&mut m, KeyCode::Down);
        for _ in 0..3 {
            press(&mut m, KeyCode::Left);
        }
        assert_eq!(grid_cursor(&m), (GridCursor::Run(3), 1));
        let requests = sent(&m);
        let [Request::LoadGridTis { dag_id, run_ids }] = requests.as_slice() else {
            panic!("{requests:?}")
        };
        assert_eq!(dag_id, "a1");
        assert_eq!(run_ids, &["r26", "r25", "r24"]);
    }

    #[test]
    fn moving_inside_the_window_asks_for_nothing() {
        let mut m = grid(false);
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Left);
        press(&mut m, KeyCode::Down);
        let requests = sent(&m);
        assert!(
            !requests
                .iter()
                .any(|r| matches!(r, Request::LoadRuns { .. } | Request::LoadGridTis { .. })),
            "no runs or task instances asked for: {requests:?}"
        );
    }

    fn older_requests(m: &Model) -> Vec<(Option<chrono::DateTime<chrono::Utc>>, u32)> {
        sent(m)
            .into_iter()
            .filter_map(|r| match r {
                Request::LoadRuns { before, limit, .. } => Some((before, limit)),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn holding_left_at_the_oldest_run_asks_once_and_stays() {
        let mut m = grid(false);
        press(&mut m, KeyCode::Down);
        for _ in 0..10 {
            press(&mut m, KeyCode::Left);
        }
        assert_eq!(grid_cursor(&m).0, GridCursor::Run(7));
        let oldest = "2026-11-20T06:00:00Z".parse().unwrap();
        assert_eq!(older_requests(&m), vec![(Some(oldest), 8)]);
    }

    #[test]
    fn an_empty_or_short_reply_ends_the_history_for_good() {
        for reply in [0, 3] {
            let mut m = grid(false);
            press(&mut m, KeyCode::Down);
            for _ in 0..8 {
                press(&mut m, KeyCode::Left);
            }
            m.outbox.clear();
            let older = (0..reply).map(|i| {
                serde_json::from_value(serde_json::json!({
                    "dag_id": "a1", "dag_run_id": format!("old{i}"), "run_type": "scheduled",
                    "state": "success", "logical_date": format!("2026-11-1{i}T06:00:00Z"),
                }))
                .unwrap()
            });
            feed(
                &mut m,
                ResponseBody::Runs {
                    dag_id: "a1".into(),
                    runs: older.collect(),
                },
            );
            m.outbox.clear();
            for _ in 0..12 {
                press(&mut m, KeyCode::Left);
            }
            assert!(older_requests(&m).is_empty(), "reply of {reply}");
        }
    }

    #[test]
    fn a_full_reply_lets_the_next_page_be_asked_for() {
        let mut m = grid(false);
        press(&mut m, KeyCode::Down);
        for _ in 0..8 {
            press(&mut m, KeyCode::Left);
        }
        m.outbox.clear();
        let older = (0..8).map(|i| {
            serde_json::from_value(serde_json::json!({
                "dag_id": "a1", "dag_run_id": format!("old{i}"), "run_type": "scheduled",
                "state": "success", "logical_date": format!("2026-11-0{}T06:00:00Z", i + 1),
            }))
            .unwrap()
        });
        feed(
            &mut m,
            ResponseBody::Runs {
                dag_id: "a1".into(),
                runs: older.collect(),
            },
        );
        assert!(
            sent(&m)
                .iter()
                .all(|r| !matches!(r, Request::LoadGridTis { .. })),
            "an older page leaves the window as it was"
        );
        m.outbox.clear();
        for _ in 0..12 {
            press(&mut m, KeyCode::Left);
        }
        let oldest = "2026-11-01T06:00:00Z".parse().unwrap();
        assert_eq!(older_requests(&m), vec![(Some(oldest), 8)]);
    }

    #[test]
    fn a_failed_older_page_can_be_asked_for_again() {
        let mut m = grid(false);
        press(&mut m, KeyCode::Down);
        for _ in 0..8 {
            press(&mut m, KeyCode::Left);
        }
        feed(
            &mut m,
            ResponseBody::Error {
                request: crate::services::instance::RequestKey::Runs {
                    dag_id: "a1".into(),
                    before: Some("2026-11-20T06:00:00Z".parse().unwrap()),
                },
                error: crate::airflow::client::ClientError::Forbidden,
            },
        );
        m.outbox.clear();
        press(&mut m, KeyCode::Left);
        assert_eq!(older_requests(&m).len(), 1);
    }

    #[test]
    fn the_tis_requested_match_the_columns_drawn_around_the_cursor() {
        let mut m = grid(false);
        *m.nav.base_mut() = Screen::DagDetails {
            dag_id: "a1".into(),
            cursor: GridCursor::Run(7),
            scroll: 0,
        };
        m.request_visible_tis();
        let requests = sent(&m);
        let [Request::LoadGridTis { run_ids, .. }] = requests.as_slice() else {
            panic!("{requests:?}")
        };
        assert_eq!(run_ids, &["r22", "r21", "r20"]);
    }

    #[test]
    fn j_k_h_move_in_vim_mode_only() {
        let mut vim = grid(true);
        press(&mut vim, KeyCode::Char('j'));
        press(&mut vim, KeyCode::Char('h'));
        assert_eq!(grid_cursor(&vim).0, GridCursor::Run(1));
        press(&mut vim, KeyCode::Char('k'));
        assert_eq!(grid_cursor(&vim).0, GridCursor::None);
        let mut plain = grid(false);
        for c in ['j', 'k', 'h', 'l'] {
            press(&mut plain, KeyCode::Char(c));
        }
        assert_eq!(grid_cursor(&plain).0, GridCursor::None);
    }

    #[test]
    fn enter_on_an_unmapped_cell_opens_nothing_and_asks_nothing_new() {
        let mut m = grid(false);
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Down);
        m.outbox.clear();
        let before = m.nav.base().clone();
        press(&mut m, KeyCode::Enter);
        assert_eq!(*m.nav.base(), before);
        assert!(m.ui.toasts.is_empty() && m.ui.dialog.is_none());
        assert!(sent(&m).is_empty());
    }

    #[test]
    fn a_dag_without_runs_has_no_cursor_to_move() {
        let mut m = loaded(false);
        press(&mut m, KeyCode::Enter);
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Left);
        assert_eq!(grid_cursor(&m).0, GridCursor::None);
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
                dag_id: "a1".into(),
                cursor: GridCursor::None,
                scroll: 0,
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
                dag_id: "a1".into(),
                cursor: GridCursor::None,
                scroll: 0,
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
    fn switching_instance_from_details_keeps_the_dag_open_where_the_target_has_it() {
        let mut m = loaded(false);
        press(&mut m, KeyCode::Enter);
        press(&mut m, KeyCode::Char('i'));
        assert_eq!(m.selected, 1);
        assert!(
            matches!(m.nav.current(), Screen::DagDetails { dag_id, .. } if dag_id == "a1"),
            "b has not answered yet, so the DAG stays"
        );
        m.instances[1].last_refreshed = Some(m.now);
        m.instances[1].dags = vec![m.instances[0].dags[0].clone()];
        m.resume = Some(crate::model::Resume::default());
        crate::handlers::switch::resume(&mut m);
        assert!(matches!(m.nav.current(), Screen::DagDetails { .. }));
        handle_key(&mut m, KeyEvent::new(KeyCode::Char('1'), KeyModifiers::ALT));
        assert_eq!(m.selected, 0);
        assert!(matches!(m.nav.current(), Screen::DagDetails { .. }));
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
