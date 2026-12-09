use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};

use chrono_tz::Tz;

use crate::handlers::switch::switch_instance;
use crate::handlers::{
    actions, code, dag_filter, details, llm, log, login, search, today, trigger, varconn,
    variable_edit, web, week,
};
use crate::logic::bars::{self, GridRow};
use crate::logic::cursor::{self, Step};
use crate::logic::dag_list::{ListRow, import_summary};
use crate::logic::grid::window_start;
use crate::model::ui::BoxFocus;
use crate::model::{Dialog, GridCursor, GridMove, Model, Screen, Tab, Toast};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyOutcome {
    Continue,
    Quit,
}

pub fn handle_key(model: &mut Model, key: KeyEvent) -> KeyOutcome {
    if key.kind != KeyEventKind::Press {
        return KeyOutcome::Continue;
    }
    if model.ui.splash.take().is_some() && !is_ctrl_c(key) {
        return KeyOutcome::Continue;
    }
    let quit_armed = std::mem::take(&mut model.ui.quit_armed);
    let outcome = handle_press(model, key);
    if outcome == KeyOutcome::Quit
        && !quit_armed
        && !is_ctrl_c(key)
        && model.instances.iter().any(|i| i.write_in_flight)
    {
        model.ui.quit_armed = true;
        return KeyOutcome::Continue;
    }
    outcome
}

fn is_ctrl_c(key: KeyEvent) -> bool {
    key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('c')
}

fn handle_press(model: &mut Model, key: KeyEvent) -> KeyOutcome {
    let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
    if is_ctrl_c(key) {
        return KeyOutcome::Quit;
    }
    // A write dialog judges every key with its modifiers, before the Ctrl
    // mapping and `second_g` below change or drop it
    match model.ui.dialog {
        Some(Dialog::Pause(_)) => {
            actions::pause_key(model, key);
            return KeyOutcome::Continue;
        }
        Some(Dialog::Trigger(_)) => {
            trigger::trigger_key(model, key);
            return KeyOutcome::Continue;
        }
        Some(Dialog::Clear(_)) => {
            crate::handlers::clear::clear_key(model, key);
            return KeyOutcome::Continue;
        }
        Some(Dialog::Mark(_)) => {
            crate::handlers::mark::mark_key(model, key);
            return KeyOutcome::Continue;
        }
        Some(Dialog::VariableEdit(_)) => {
            variable_edit::variable_key(model, key);
            return KeyOutcome::Continue;
        }
        Some(Dialog::VariableDelete(_)) => {
            variable_edit::delete_key(model, key);
            return KeyOutcome::Continue;
        }
        Some(Dialog::ConnectionEdit(_)) => {
            crate::handlers::connection_edit::connection_key(model, key);
            return KeyOutcome::Continue;
        }
        Some(Dialog::ConnectionDelete(_)) => {
            crate::handlers::connection_edit::delete_key(model, key);
            return KeyOutcome::Continue;
        }
        _ => {}
    }
    // An open search box goes first: the Ctrl mapping and `second_g`
    // below would eat its Ctrl-U, Ctrl-W and `g`
    if search::take_key(model, key) {
        return KeyOutcome::Continue;
    }
    let half = |code| (KeyEvent::new(code, KeyModifiers::NONE), true);
    let (key, half_page) = match key.code {
        KeyCode::Char(c) if ctrl => match c {
            'd' => half(KeyCode::PageDown),
            'u' => half(KeyCode::PageUp),
            _ => return KeyOutcome::Continue,
        },
        _ => (key, false),
    };
    model.ui.half_page = half_page;
    let outcome = handle_plain_key(model, key);
    model.ui.half_page = false;
    outcome
}

fn handle_plain_key(model: &mut Model, key: KeyEvent) -> KeyOutcome {
    let Some(key) = second_g(model, key) else {
        return KeyOutcome::Continue;
    };
    if model.ui.overlay.is_some() {
        details::overlay_key(model, key.code);
        return KeyOutcome::Continue;
    }
    if model.ui.dialog.is_some() {
        handle_dialog_key(model, key.code);
        return KeyOutcome::Continue;
    }
    if *model.nav.current() == Screen::Help {
        let vim = model.ui.vim_mode;
        let page = model.ui.page(PAGE as usize);
        let scroll = &model.ui.help_scroll;
        match key.code {
            KeyCode::Esc | KeyCode::Char('q' | '?') => {
                model.nav.pop();
            }
            KeyCode::Up => scroll.set(scroll.get().saturating_sub(1)),
            KeyCode::Down => scroll.set(scroll.get().saturating_add(1)),
            KeyCode::Char('k') if vim => scroll.set(scroll.get().saturating_sub(1)),
            KeyCode::Char('j') if vim => scroll.set(scroll.get().saturating_add(1)),
            KeyCode::PageUp => scroll.set(scroll.get().saturating_sub(page)),
            KeyCode::PageDown => scroll.set(scroll.get().saturating_add(page)),
            KeyCode::Home => scroll.set(0),
            KeyCode::End | KeyCode::Char('G') => scroll.set(usize::MAX),
            _ => {}
        }
        return KeyOutcome::Continue;
    }
    if *model.nav.current() == Screen::Errors {
        let vim = model.ui.vim_mode;
        let page = model.ui.page(PAGE as usize);
        let scroll = &model.ui.errors_scroll;
        match key.code {
            KeyCode::Esc | KeyCode::Char('q' | '!') => {
                model.nav.pop();
                model.errors.mark_seen();
            }
            KeyCode::Up => scroll.set(scroll.get().saturating_sub(1)),
            KeyCode::Down => scroll.set(scroll.get().saturating_add(1)),
            KeyCode::Char('k') if vim => scroll.set(scroll.get().saturating_sub(1)),
            KeyCode::Char('j') if vim => scroll.set(scroll.get().saturating_add(1)),
            KeyCode::PageUp => scroll.set(scroll.get().saturating_sub(page)),
            KeyCode::PageDown => scroll.set(scroll.get().saturating_add(page)),
            KeyCode::Home => scroll.set(0),
            KeyCode::End | KeyCode::Char('G') => scroll.set(usize::MAX),
            _ => {}
        }
        return KeyOutcome::Continue;
    }
    let outcome = handle_screen_key(model, key);
    model.sync_list_selection();
    outcome
}

/// `gg` arrives as `Home`. A first `g` waits for the next key, and any other
/// key drops it. The tag editor's name field takes `g` as text.
fn second_g(model: &mut Model, key: KeyEvent) -> Option<KeyEvent> {
    let waiting = std::mem::take(&mut model.ui.pending_g);
    let takes_g = matches!(
        model.ui.dialog,
        Some(Dialog::TagEdit { input: Some(_), .. })
    );
    if key.code != KeyCode::Char('g') || key.modifiers.contains(KeyModifiers::ALT) || takes_g {
        return Some(key);
    }
    if waiting {
        return Some(KeyEvent::new(KeyCode::Home, key.modifiers));
    }
    model.ui.pending_g = true;
    None
}

fn handle_screen_key(model: &mut Model, key: KeyEvent) -> KeyOutcome {
    let count = model.instances.len();
    if key.modifiers.contains(KeyModifiers::ALT)
        && let KeyCode::Char(c @ '1'..='9') = key.code
    {
        switch_instance(model, c as usize - '1' as usize);
        return KeyOutcome::Continue;
    }
    if key.code == KeyCode::Char('I') {
        model.ui.dialog = Some(Dialog::Instances {
            selected: model.selected,
        });
        return KeyOutcome::Continue;
    }
    if key.code == KeyCode::Char('W') {
        web::open(model);
        return KeyOutcome::Continue;
    }
    if key.code == KeyCode::Char('A') {
        login::start(model);
        return KeyOutcome::Continue;
    }
    if key.code == KeyCode::Char('!') {
        model.ui.errors_scroll.set(0);
        model.nav.push(Screen::Errors);
        return KeyOutcome::Continue;
    }
    // The startup panel covers the screen, so its keys are the panel's
    let covered = model.shows_startup();
    if !covered && screen_key(model, key.code) {
        return KeyOutcome::Continue;
    }
    let top = !covered && model.nav.at_top_level();
    let list_active = !covered && matches!(model.nav.base(), Screen::DagList { .. });
    let in_details = !covered && matches!(model.nav.base(), Screen::DagDetails { .. });
    if in_details {
        // Keys go where the focus shows, such as after a refresh took the error away
        model.ui.focus = model.focus();
        if model.ui.instance_list.is_some() && !model.instance_list_shown() {
            // The cell stopped being mapped under the list
            model.ui.instance_list = None;
        }
        let summary = model.selected_ti().is_some_and(|s| s.mapped_summary);
        if model.ui.focus == BoxFocus::Details && summary && model.ui.instance_list.is_none() {
            // The error box went away under the focus: the details of a
            // mapped cell are its instance list
            details::focus_list(model);
        }
        let taken = match model.ui.focus {
            BoxFocus::Error => details::error_key(model, key.code),
            BoxFocus::Details => details::details_key(model, key.code),
            BoxFocus::Grid => false,
        };
        if taken {
            return KeyOutcome::Continue;
        }
    }
    let vim = model.ui.vim_mode;
    if list_active && let Some(step) = list_step(key.code, vim, model.ui.page(PAGE as usize)) {
        move_cursor(model, step);
        return KeyOutcome::Continue;
    }
    let previous = model.selected.saturating_sub(1);
    let next = (model.selected + 1).min(count.saturating_sub(1));
    match key.code {
        KeyCode::Esc if model.ui.startup_forced => model.ui.startup_forced = false,
        KeyCode::Esc | KeyCode::Char('q') if in_details => {
            model.nav.pop();
            // A schedule view back on screen loads what it lacks, such as after `z`
            model.request_today(true);
            model.request_week(true);
        }
        KeyCode::Char(c @ '1'..='4') if top => {
            model.open_tab(Tab::ALL[c as usize - '1' as usize]);
        }
        KeyCode::Esc if top && model.nav.tab() != Tab::Dags => model.open_tab(Tab::Dags),
        KeyCode::Esc if list_active && model.ui.dag_search.is_kept() => dag_filter::clear(model),
        KeyCode::Esc if list_active && model.tags.filter.is_some() => {
            set_tag_filter(model, None);
        }
        KeyCode::Esc | KeyCode::Char('q') => return KeyOutcome::Quit,
        KeyCode::Enter
        | KeyCode::Tab
        | KeyCode::BackTab
        | KeyCode::PageUp
        | KeyCode::PageDown
        | KeyCode::Char('R' | 'X' | 'E' | 'D' | '[' | ']')
            if in_details =>
        {
            details::key(model, key.code)
        }
        KeyCode::Char('c') if in_details => code::open(model),
        KeyCode::Char('L') if in_details => log::open(model),
        KeyCode::Char('Y') if list_active || in_details => llm::start(model),
        KeyCode::Char('p') if list_active || in_details => actions::open_pause(model),
        KeyCode::Char('t') if list_active || in_details => trigger::open_trigger(model),
        KeyCode::Char('x') if in_details => crate::handlers::clear::open_clear(model),
        KeyCode::Char('m') if in_details => crate::handlers::mark::open_mark(model),
        KeyCode::Char('b') if in_details => toggle_bars(model),
        KeyCode::Enter if list_active => open_selected(model),
        KeyCode::Char('/') if list_active && top => dag_filter::open(model),
        KeyCode::Tab if list_active && top => cycle_tag(model, 1),
        KeyCode::BackTab if list_active && top => cycle_tag(model, -1),
        KeyCode::Char('#') if list_active => open_tag_list(model),
        KeyCode::Char('T') if list_active => open_tag_editor(model),
        KeyCode::Char('P') if list_active => {
            anchor_list_cursor(model);
            let (_, filter) = model.nav.list_mut();
            filter.hide_paused = !filter.hide_paused;
        }
        KeyCode::Char('R') if list_active => {
            anchor_list_cursor(model);
            let (_, filter) = model.nav.list_mut();
            filter.only_running = !filter.only_running;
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
        KeyCode::Char('?') => {
            model.ui.help_scroll.set(0);
            model.nav.push(Screen::Help);
        }
        KeyCode::Char('z') => toggle_time_zone(model),
        _ => {}
    }
    KeyOutcome::Continue
}

/// Pins the list cursor to its DAG before a filter changes the rows. On an
/// empty list the DAG pinned before it emptied stays.
fn anchor_list_cursor(model: &mut Model) {
    if let Some(row) = model.selected_row() {
        model.ui.selected_dag = Some(row.key().to_string());
    }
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

/// The move a key makes in a list: arrows, `j` and `k` in vim mode, the page
/// keys, Home, End and `G`. `gg` arrives as Home.
pub(crate) fn list_step(code: KeyCode, vim: bool, page: usize) -> Option<Step> {
    let page = isize::try_from(page).unwrap_or(isize::MAX);
    match code {
        KeyCode::Up => Some(Step::Up),
        KeyCode::Down => Some(Step::Down),
        KeyCode::Char('k') if vim => Some(Step::Up),
        KeyCode::Char('j') if vim => Some(Step::Down),
        KeyCode::PageUp => Some(Step::Page(-page)),
        KeyCode::PageDown => Some(Step::Page(page)),
        KeyCode::Home => Some(Step::Top),
        KeyCode::End | KeyCode::Char('G') => Some(Step::Bottom),
        _ => None,
    }
}

/// Moves the cursor in the list.
pub(crate) fn move_cursor(model: &mut Model, step: Step) {
    let rows: Vec<String> = model
        .dag_rows()
        .into_iter()
        .flat_map(|(_, rows)| rows.into_iter().map(|r| r.key().to_string()))
        .collect();
    let (selected, _) = model.nav.list_mut();
    *selected = cursor::land(*selected, rows.len(), step);
    model.ui.selected_dag = rows.get(*selected).cloned();
}

/// Whether the DAG's runs and tasks have both arrived, so a move has somewhere to go.
fn grid_ready(model: &Model, dag_id: &str) -> bool {
    model.details(dag_id).is_some_and(|s| {
        (s.loaded_at.is_some() || !s.runs.is_empty())
            && (s.details.is_some() || !s.order.is_empty())
    })
}

/// Applies the moves pressed before the open DAG's grid was ready, once it is.
pub fn apply_pending_moves(model: &mut Model) {
    let Screen::DagDetails { dag_id, .. } = model.nav.base() else {
        return;
    };
    if model.ui.pending_moves.is_empty() || !grid_ready(model, dag_id) {
        return;
    }
    for movement in std::mem::take(&mut model.ui.pending_moves) {
        move_in_grid(model, movement);
    }
}

/// Moves the details cursor: left and right along the runs, up and down
/// between the run row and the tasks. Older than the oldest loaded run asks
/// for more. The first run column is the newest, so a cursor on nothing goes
/// there first. A move before the grid is ready waits for it.
fn move_in_grid(model: &mut Model, movement: GridMove) {
    let Screen::DagDetails {
        dag_id,
        cursor,
        scroll,
    } = model.nav.base().clone()
    else {
        return;
    };
    if !grid_ready(model, &dag_id) {
        model.ui.pending_moves.push(movement);
        return;
    }
    let Some(state) = model.details(&dag_id) else {
        return;
    };
    let (runs, tasks) = (state.runs.len(), state.order.len());
    let rows = if model.ui.bars {
        state.bar_rows(&model.shown_run_ids(&dag_id, cursor, scroll))
    } else {
        Vec::new()
    };
    let pick = model.ui.mapped_pick;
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
    // A move to another cell clears the pick. With bars on the pick is the
    // instance row: ←→ keep it, and ↑↓ walk the task and instance rows.
    let mut next = next;
    let mut next_pick = if next == cursor { pick } else { None };
    if let (true, GridCursor::Cell { task, run }) = (model.ui.bars, cursor) {
        match movement {
            GridMove::Older | GridMove::Newer => next_pick = pick,
            GridMove::Up | GridMove::Down => {
                let down = movement == GridMove::Down;
                let to = bars::cursor_row(&rows, task, pick)
                    .and_then(|at| bars::next_row(&rows, at, down));
                (next, next_pick) = match to.map(|r| rows[r]) {
                    Some(GridRow::Task(task)) => (GridCursor::Cell { task, run }, None),
                    Some(GridRow::Instance { task, map_index }) => {
                        (GridCursor::Cell { task, run }, Some(map_index))
                    }
                    _ if down => (cursor, pick),
                    _ => (GridCursor::Run(run), None),
                };
            }
        }
    }
    let visible = model.visible_runs(&dag_id);
    let new_scroll = window_start(scroll, next.run(), visible, runs);
    if let Screen::DagDetails { cursor, scroll, .. } = model.nav.base_mut() {
        *cursor = next;
        *scroll = new_scroll;
    }
    if new_scroll != scroll {
        model.request_visible_tis();
    }
    if (next, next_pick) != (cursor, pick) {
        model.ui.reset_panel();
        model.ui.mapped_pick = next_pick;
        model.request_panel();
    }
}

/// Turns the DAG view's bars on or off. Off fits more runs, so their task
/// instances are asked for.
fn toggle_bars(model: &mut Model) {
    model.ui.bars = !model.ui.bars;
    if !model.ui.bars {
        model.request_visible_tis();
    }
}

fn open_selected(model: &mut Model) {
    match model.selected_row() {
        Some(ListRow::Dag(row)) => {
            model.ui.selected_dag = Some(row.dag_id.clone());
            model.open_details(row.dag_id);
        }
        Some(ListRow::BrokenFile { file, .. }) => {
            model.ui.selected_dag = Some(file.clone());
            if let Some(dialog) = import_error_dialog(model, &file) {
                model.ui.dialog = Some(dialog);
            }
        }
        None => {}
    }
}

fn import_error_dialog(model: &Model, file: &str) -> Option<Dialog> {
    let instance = model.selected_instance()?;
    let remote = instance.remote_dags.as_deref();
    let error = instance
        .import_errors
        .iter()
        .find(|e| import_summary(e, remote).file == file)?;
    Some(Dialog::Text {
        title: format!("Import error: {file}"),
        lines: error.stack_trace.lines().map(str::to_string).collect(),
        scroll: 0,
    })
}

fn handle_dialog_key(model: &mut Model, code: KeyCode) {
    match &model.ui.dialog {
        Some(Dialog::Text { .. }) => scroll_text_dialog(model, code),
        Some(Dialog::Instances { .. }) => instances_key(model, code),
        Some(Dialog::TagList { .. }) => tag_list_key(model, code),
        Some(Dialog::TagEdit { .. }) => tag_edit_key(model, code),
        // `handle_key` gives a write dialog its keys first
        Some(
            Dialog::Pause(_)
            | Dialog::Trigger(_)
            | Dialog::Clear(_)
            | Dialog::Mark(_)
            | Dialog::VariableEdit(_)
            | Dialog::VariableDelete(_)
            | Dialog::ConnectionEdit(_)
            | Dialog::ConnectionDelete(_),
        )
        | None => {}
    }
}

fn scroll_text_dialog(model: &mut Model, code: KeyCode) {
    let page = model.ui.page(PAGE as usize);
    let Some(Dialog::Text { lines, scroll, .. }) = &mut model.ui.dialog else {
        return;
    };
    let last = lines.len().saturating_sub(1);
    match code {
        KeyCode::Esc | KeyCode::Enter | KeyCode::Char('q') => model.ui.dialog = None,
        KeyCode::Up | KeyCode::Char('k') => *scroll = scroll.saturating_sub(1),
        KeyCode::Down | KeyCode::Char('j') => *scroll = (*scroll + 1).min(last),
        KeyCode::PageUp => *scroll = scroll.saturating_sub(page),
        KeyCode::PageDown => *scroll = (*scroll + page).min(last),
        KeyCode::Home => *scroll = 0,
        KeyCode::End | KeyCode::Char('G') => *scroll = last,
        _ => {}
    }
}

fn instances_key(model: &mut Model, code: KeyCode) {
    let step = list_step(code, model.ui.vim_mode, model.ui.page(PAGE as usize));
    let len = model.instances.len();
    let Some(Dialog::Instances { selected }) = &mut model.ui.dialog else {
        return;
    };
    if let Some(step) = step {
        *selected = cursor::land(*selected, len, step);
        return;
    }
    match code {
        KeyCode::Esc | KeyCode::Char('q' | 'I') => model.ui.dialog = None,
        KeyCode::Enter => {
            let index = *selected;
            model.ui.dialog = None;
            switch_instance(model, index);
        }
        _ => {}
    }
}

fn cycle_tag(model: &mut Model, step: i32) {
    let next = crate::logic::tags::cycle(&model.tag_row(), model.tags.filter.as_deref(), step);
    filter_to(model, next, false);
}

/// Filters to `tag` and puts it first in the row once the filter is cleared.
fn set_tag_filter(model: &mut Model, tag: Option<String>) {
    filter_to(model, tag, true);
}

/// Tab must not touch recency, or each lap would leave the row reversed.
fn filter_to(model: &mut Model, tag: Option<String>, remember: bool) {
    model.ui.selected_dag = model.selected_row().map(|r| r.key().to_string());
    match tag {
        Some(tag) => {
            if model.tags.filter.is_none() {
                model.tags.frozen = Some(model.tag_row().into_iter().map(|(l, _)| l).collect());
            }
            if remember {
                model.tags.pick(&tag);
            } else {
                model.tags.filter = Some(tag);
            }
        }
        None => {
            model.tags.filter = None;
            model.tags.frozen = None;
        }
    }
}

fn open_tag_list(model: &mut Model) {
    let index = model.tag_index();
    let items = index
        .row(&[])
        .into_iter()
        .map(|(label, count)| {
            let local = index.is_local(&label);
            (label, count, local)
        })
        .collect();
    model.ui.dialog = Some(Dialog::TagList { items, selected: 0 });
}

fn tag_list_key(model: &mut Model, code: KeyCode) {
    let step = list_step(code, model.ui.vim_mode, model.ui.page(PAGE as usize));
    let Some(Dialog::TagList { items, selected }) = &mut model.ui.dialog else {
        return;
    };
    if let Some(step) = step {
        *selected = cursor::land(*selected, items.len(), step);
        return;
    }
    match code {
        KeyCode::Esc | KeyCode::Char('q' | '#') => model.ui.dialog = None,
        KeyCode::Enter => {
            let tag = items.get(*selected).map(|(label, ..)| label.clone());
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
    let from_dag = model.tag_index().airflow_tags_for(&dag_id);
    model.ui.dialog = Some(Dialog::TagEdit {
        dag_id,
        from_dag,
        tags,
        selected: 0,
        input: None,
    });
}

fn tag_edit_key(model: &mut Model, code: KeyCode) {
    let step = list_step(code, model.ui.vim_mode, model.ui.page(PAGE as usize));
    let Some(Dialog::TagEdit {
        dag_id,
        tags,
        selected,
        input,
        ..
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
    if let Some(step) = step {
        *selected = cursor::land(*selected, tags.len(), step);
        return;
    }
    match code {
        KeyCode::Char('a') => *input = Some(String::new()),
        KeyCode::Char('d') | KeyCode::Delete if *selected < tags.len() => {
            tags.remove(*selected);
            *selected = (*selected).min(tags.len().saturating_sub(1));
        }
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
    if model.nav.schedule_placed() {
        model.place_schedule();
    }
    today::zone_changed(model);
    week::zone_changed(model);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::logic::dag_list::ListFilter;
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
            filter: ListFilter {
                hide_paused,
                ..ListFilter::default()
            },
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
                "filename": "/d/dags/broken.py", "stack_trace": "Traceback\nBoom: bad\n", "timestamp": null,
            }))
            .unwrap(),
        ];
    }

    fn press(model: &mut Model, code: KeyCode) -> KeyOutcome {
        handle_key(model, KeyEvent::new(code, KeyModifiers::NONE))
    }

    #[test]
    fn a_key_during_the_splash_ends_it_and_does_nothing_else() {
        let mut m = model(false);
        m.ui.splash = Some(m.now);
        let screen = m.nav.current().clone();
        assert_eq!(press(&mut m, KeyCode::Char('q')), KeyOutcome::Continue);
        assert_eq!(m.ui.splash, None);
        assert_eq!(*m.nav.current(), screen);
    }

    #[test]
    fn ctrl_c_during_the_splash_quits() {
        let mut m = model(false);
        m.ui.splash = Some(m.now);
        let ctrl_c = KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL);
        assert_eq!(handle_key(&mut m, ctrl_c), KeyOutcome::Quit);
    }

    #[test]
    fn capital_i_opens_the_instance_list() {
        let mut m = model(false);
        press(&mut m, KeyCode::Char('i'));
        press(&mut m, KeyCode::Char('I'));
        assert_eq!(m.ui.dialog, Some(Dialog::Instances { selected: 1 }));
        assert_eq!(m.selected, 1);
        press(&mut m, KeyCode::Esc);
        assert!(m.ui.dialog.is_none());
        press(&mut m, KeyCode::Char('?'));
        press(&mut m, KeyCode::Char('I'));
        assert!(m.ui.dialog.is_none());
    }

    #[test]
    fn enter_in_instance_list_switches() {
        let mut m = model(false);
        press(&mut m, KeyCode::Char('I'));
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Down);
        assert_eq!(m.ui.dialog, Some(Dialog::Instances { selected: 2 }));
        press(&mut m, KeyCode::Enter);
        assert!(m.ui.dialog.is_none());
        assert_eq!(m.selected, 2);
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
        handle_key(&mut m, ctrl('L'));
        assert!(matches!(m.nav.current(), Screen::DagDetails { .. }));
        press(&mut m, KeyCode::Char('L'));
        assert!(matches!(m.nav.current(), Screen::TaskLog { .. }));

        let mut m = loaded(false);
        let shift = KeyEvent::new(KeyCode::Char('G'), KeyModifiers::SHIFT);
        handle_key(&mut m, shift);
        assert_eq!(cursor(&m), (3, Some("p".to_string())), "Shift still works");
    }

    #[test]
    fn capital_l_opens_the_log_in_both_modes_and_small_l_never_does() {
        for vim in [false, true] {
            let mut m = crate::ui::testing::details_model();
            m.ui.vim_mode = vim;
            if let Screen::DagDetails { cursor, .. } = m.nav.base_mut() {
                *cursor = GridCursor::Cell { task: 0, run: 0 };
            }
            press(&mut m, KeyCode::Char('l'));
            assert!(
                matches!(m.nav.current(), Screen::DagDetails { .. }),
                "vim {vim}"
            );
            press(&mut m, KeyCode::Char('L'));
            assert!(
                matches!(m.nav.current(), Screen::TaskLog { .. }),
                "vim {vim}"
            );
        }
    }

    #[test]
    fn a_key_after_one_g_does_its_own_job_and_drops_the_g() {
        let mut m = loaded(false);
        press(&mut m, KeyCode::Char('G'));
        press(&mut m, KeyCode::Char('g'));
        press(&mut m, KeyCode::Up);
        assert_eq!(cursor(&m).0, 2);
        press(&mut m, KeyCode::Char('g'));
        assert_eq!(cursor(&m).0, 2, "the g before Up is gone");
        press(&mut m, KeyCode::Char('g'));
        assert_eq!(cursor(&m).0, 0);
    }

    fn ctrl(m: &mut Model, c: char) {
        handle_key(m, KeyEvent::new(KeyCode::Char(c), KeyModifiers::CONTROL));
    }

    #[test]
    fn ctrl_d_and_ctrl_u_scroll_a_text_dialog_half_a_page() {
        let mut m = loaded(false);
        m.ui.dialog = Some(Dialog::Text {
            title: "t".into(),
            lines: (0..40).map(|i| i.to_string()).collect(),
            scroll: 0,
        });
        let scroll = |m: &Model| match &m.ui.dialog {
            Some(Dialog::Text { scroll, .. }) => *scroll,
            other => panic!("{other:?}"),
        };
        ctrl(&mut m, 'd');
        assert_eq!(scroll(&m), 5);
        press(&mut m, KeyCode::PageDown);
        assert_eq!(scroll(&m), 15, "PgDn still moves a whole page");
        ctrl(&mut m, 'u');
        assert_eq!(scroll(&m), 10);
    }

    #[test]
    fn ctrl_d_and_ctrl_u_scroll_the_help_half_a_page() {
        let mut m = loaded(false);
        press(&mut m, KeyCode::Char('?'));
        ctrl(&mut m, 'd');
        assert_eq!(m.ui.help_scroll.get(), 5);
        press(&mut m, KeyCode::PageDown);
        ctrl(&mut m, 'u');
        assert_eq!(m.ui.help_scroll.get(), 10);
    }

    #[test]
    fn j_and_k_move_in_the_instance_list_in_vim_mode_only() {
        let picked = |m: &Model| match m.ui.dialog {
            Some(Dialog::Instances { selected }) => selected,
            ref other => panic!("{other:?}"),
        };
        let mut m = model(false);
        press(&mut m, KeyCode::Char('I'));
        press(&mut m, KeyCode::Char('j'));
        assert_eq!(picked(&m), 0);
        let mut m = model(true);
        press(&mut m, KeyCode::Char('I'));
        press(&mut m, KeyCode::Char('j'));
        assert_eq!(picked(&m), 1);
        press(&mut m, KeyCode::Char('k'));
        assert_eq!(picked(&m), 0);
    }

    #[test]
    fn j_and_k_move_in_the_tag_list_in_vim_mode_only() {
        let picked = |m: &Model| match m.ui.dialog {
            Some(Dialog::TagList { selected, .. }) => selected,
            ref other => panic!("{other:?}"),
        };
        let mut m = tagged();
        press(&mut m, KeyCode::Char('#'));
        press(&mut m, KeyCode::Char('j'));
        assert_eq!(picked(&m), 0);
        m.ui.vim_mode = true;
        press(&mut m, KeyCode::Char('j'));
        assert_eq!(picked(&m), 1);
        press(&mut m, KeyCode::Char('k'));
        assert_eq!(picked(&m), 0);
    }

    /// The selected row of the open list dialog.
    fn picked(m: &Model) -> usize {
        match &m.ui.dialog {
            Some(
                Dialog::Instances { selected }
                | Dialog::TagList { selected, .. }
                | Dialog::TagEdit { selected, .. },
            ) => *selected,
            other => panic!("{other:?}"),
        }
    }

    fn gg(m: &mut Model) {
        press(m, KeyCode::Char('g'));
        press(m, KeyCode::Char('g'));
    }

    #[test]
    fn up_and_down_wrap_round_the_instance_list() {
        let mut m = model(false);
        press(&mut m, KeyCode::Char('I'));
        press(&mut m, KeyCode::Up);
        assert_eq!(picked(&m), 2);
        press(&mut m, KeyCode::Down);
        assert_eq!(picked(&m), 0);
    }

    #[test]
    fn g_and_gg_jump_in_the_instance_list() {
        let mut m = model(true);
        press(&mut m, KeyCode::Char('I'));
        press(&mut m, KeyCode::Char('G'));
        assert_eq!(picked(&m), 2);
        gg(&mut m);
        assert_eq!(picked(&m), 0);
    }

    #[test]
    fn up_and_down_wrap_round_the_tag_list() {
        let mut m = tagged();
        press(&mut m, KeyCode::Char('#'));
        let Some(Dialog::TagList { items, .. }) = &m.ui.dialog else {
            panic!("{:?}", m.ui.dialog);
        };
        let last = items.len() - 1;
        press(&mut m, KeyCode::Up);
        assert_eq!(picked(&m), last);
        press(&mut m, KeyCode::Down);
        assert_eq!(picked(&m), 0);
    }

    #[test]
    fn g_and_gg_jump_in_the_tag_list() {
        let mut m = tagged();
        m.ui.vim_mode = true;
        press(&mut m, KeyCode::Char('#'));
        press(&mut m, KeyCode::Char('G'));
        assert_eq!(picked(&m), 1);
        gg(&mut m);
        assert_eq!(picked(&m), 0);
    }

    fn editing_three_tags(vim: bool) -> Model {
        let mut m = tagged();
        m.ui.vim_mode = vim;
        m.tags
            .local
            .set_exact("a1", vec!["x".into(), "y".into(), "z".into()]);
        press(&mut m, KeyCode::Char('T'));
        m
    }

    #[test]
    fn up_and_down_wrap_round_the_tag_editor() {
        let mut m = editing_three_tags(false);
        press(&mut m, KeyCode::Up);
        assert_eq!(picked(&m), 2);
        press(&mut m, KeyCode::Down);
        assert_eq!(picked(&m), 0);
    }

    #[test]
    fn the_tag_editor_moves_with_j_k_g_and_gg_in_vim_mode() {
        let mut m = editing_three_tags(true);
        press(&mut m, KeyCode::Char('j'));
        assert_eq!(picked(&m), 1);
        press(&mut m, KeyCode::Char('k'));
        assert_eq!(picked(&m), 0);
        press(&mut m, KeyCode::Char('G'));
        assert_eq!(picked(&m), 2);
        gg(&mut m);
        assert_eq!(picked(&m), 0);
    }

    #[test]
    fn g_and_gg_jump_in_a_text_dialog() {
        let mut m = loaded(true);
        m.ui.dialog = Some(Dialog::Text {
            title: "t".into(),
            lines: (0..40).map(|i| i.to_string()).collect(),
            scroll: 0,
        });
        let scroll = |m: &Model| match &m.ui.dialog {
            Some(Dialog::Text { scroll, .. }) => *scroll,
            other => panic!("{other:?}"),
        };
        press(&mut m, KeyCode::Char('G'));
        assert_eq!(scroll(&m), 39);
        gg(&mut m);
        assert_eq!(scroll(&m), 0);
        press(&mut m, KeyCode::End);
        assert_eq!(scroll(&m), 39);
        press(&mut m, KeyCode::Home);
        assert_eq!(scroll(&m), 0);
    }

    #[test]
    fn g_and_gg_jump_in_the_help() {
        let mut m = loaded(true);
        press(&mut m, KeyCode::Char('?'));
        press(&mut m, KeyCode::Char('G'));
        assert_eq!(m.ui.help_scroll.get(), usize::MAX, "drawing limits it");
        gg(&mut m);
        assert_eq!(m.ui.help_scroll.get(), 0);
        press(&mut m, KeyCode::End);
        assert_eq!(m.ui.help_scroll.get(), usize::MAX);
        press(&mut m, KeyCode::Home);
        assert_eq!(m.ui.help_scroll.get(), 0);
    }

    #[test]
    fn up_and_down_wrap_round_the_dag_list() {
        let mut m = loaded(false);
        press(&mut m, KeyCode::Up);
        assert_eq!(cursor(&m), (3, Some("p".to_string())));
        press(&mut m, KeyCode::Down);
        assert_eq!(cursor(&m), (0, Some("a1".to_string())));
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

    fn with_login(m: &mut Model) {
        m.logins.insert("work".into(), "true".into());
        m.instances[0].login = Some("work".into());
    }

    #[test]
    fn capital_a_starts_the_login_on_every_screen() {
        for screen in [log_screen(), code_screen()] {
            let mut m = loaded(false);
            with_login(&mut m);
            m.nav.push(screen.clone());
            press(&mut m, KeyCode::Char('A'));
            assert!(
                matches!(
                    m.ui.terminal_requests.as_slice(),
                    [crate::model::TerminalRequest::Login { .. }]
                ),
                "A on {screen:?}"
            );
        }
        for tab in Tab::ALL {
            let mut m = loaded(false);
            with_login(&mut m);
            m.open_tab(tab);
            press(&mut m, KeyCode::Char('A'));
            assert_eq!(m.ui.terminal_requests.len(), 1, "A on {tab:?}");
        }
    }

    #[test]
    fn capital_a_works_on_the_startup_panel() {
        let mut m = loaded(false);
        with_login(&mut m);
        m.ui.startup_forced = true;
        press(&mut m, KeyCode::Char('A'));
        assert!(matches!(
            m.ui.terminal_requests.as_slice(),
            [crate::model::TerminalRequest::Login { .. }]
        ));
    }

    #[test]
    fn z_and_capital_s_work_on_variables_and_connections() {
        for screen in [Tab::Variables, Tab::Connections] {
            let mut m = loaded(false);
            m.open_tab(screen);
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
        m.open_tab(Tab::Variables);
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
    fn page_keys_and_gg_jump() {
        let mut m = loaded(false);
        press(&mut m, KeyCode::PageDown);
        assert_eq!(cursor(&m), (3, Some("p".to_string())));
        press(&mut m, KeyCode::PageUp);
        assert_eq!(cursor(&m), (0, Some("a1".to_string())));
        press(&mut m, KeyCode::Char('G'));
        assert_eq!(cursor(&m), (3, Some("p".to_string())));
        press(&mut m, KeyCode::Char('g'));
        assert_eq!(cursor(&m).0, 3, "one g waits for the second");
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

    /// `a1` with tasks `t1 -> t2 -> t3`.
    fn a1_details() -> ResponseBody {
        let task = |id: &str, down: &[&str]| {
            serde_json::from_value(serde_json::json!({"task_id": id, "downstream_task_ids": down}))
                .unwrap()
        };
        ResponseBody::DagDetails {
            details: serde_json::from_value(serde_json::json!({
                "dag_id": "a1", "is_paused": false, "fileloc": "/a1.py", "file_token": "t",
            }))
            .unwrap(),
            tasks: vec![task("t1", &["t2"]), task("t2", &["t3"]), task("t3", &[])],
        }
    }

    /// Runs `r20`..`r27` of `a1`, newest `r27`.
    fn a1_runs() -> ResponseBody {
        let runs = (20..=27)
            .map(|d| {
                serde_json::from_value(serde_json::json!({
                    "dag_id": "a1", "dag_run_id": format!("r{d}"), "run_type": "scheduled",
                    "state": "success", "logical_date": format!("2026-11-{d}T06:00:00Z"),
                }))
                .unwrap()
            })
            .collect();
        ResponseBody::Runs {
            dag_id: "a1".into(),
            runs,
            made_last: Vec::new(),
        }
    }

    /// Details of `a1` with tasks `t1 -> t2 -> t3` and runs `r20`..`r27` (newest `r27`)
    /// of which three fit. The outbox is empty.
    fn grid(vim: bool) -> Model {
        let mut m = loaded(vim);
        m.ui.width = 22 + 6 * 3;
        press(&mut m, KeyCode::Enter);
        feed(&mut m, a1_details());
        feed(&mut m, a1_runs());
        m.outbox.clear();
        m
    }

    #[test]
    fn moves_pressed_before_the_runs_and_tasks_arrive_apply_when_both_have() {
        for runs_first in [false, true] {
            let mut m = loaded(false);
            m.ui.width = 22 + 6 * 3;
            press(&mut m, KeyCode::Enter);
            press(&mut m, KeyCode::Down);
            press(&mut m, KeyCode::Down);
            assert_eq!(grid_cursor(&m).0, GridCursor::None);
            let (first, second) = if runs_first {
                (a1_runs(), a1_details())
            } else {
                (a1_details(), a1_runs())
            };
            feed(&mut m, first);
            assert_eq!(
                grid_cursor(&m).0,
                GridCursor::None,
                "runs first: {runs_first}"
            );
            feed(&mut m, second);
            assert_eq!(
                grid_cursor(&m).0,
                GridCursor::Cell { task: 0, run: 0 },
                "runs first: {runs_first}"
            );
        }
    }

    #[test]
    fn moves_pressed_while_loading_are_dropped_when_the_dag_opens_again() {
        let mut m = loaded(false);
        press(&mut m, KeyCode::Enter);
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Esc);
        press(&mut m, KeyCode::Enter);
        feed(&mut m, a1_details());
        feed(&mut m, a1_runs());
        assert_eq!(grid_cursor(&m).0, GridCursor::None);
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
    fn b_turns_bars_on_and_off() {
        let mut m = grid(false);
        press(&mut m, KeyCode::Char('b'));
        assert!(m.ui.bars);
        press(&mut m, KeyCode::Char('b'));
        assert!(!m.ui.bars);
    }

    #[test]
    fn b_off_asks_for_the_runs_now_on_screen() {
        let mut m = grid(false);
        press(&mut m, KeyCode::Char('b'));
        m.outbox.clear();
        press(&mut m, KeyCode::Char('b'));
        let requests = sent(&m);
        let [Request::LoadGridTis { dag_id, run_ids }] = requests.as_slice() else {
            panic!("{requests:?}")
        };
        assert_eq!(dag_id, "a1");
        assert_eq!(run_ids, &["r27", "r26", "r25"]);
    }

    #[test]
    fn b_does_nothing_on_the_dag_list() {
        let mut m = loaded(false);
        press(&mut m, KeyCode::Char('b'));
        assert!(!m.ui.bars);
    }

    #[test]
    fn bars_stay_on_in_another_dag() {
        let mut m = grid(false);
        press(&mut m, KeyCode::Char('b'));
        press(&mut m, KeyCode::Esc);
        m.open_details("a2".into());
        assert!(m.ui.bars);
    }

    #[test]
    fn visible_runs_counts_wider_columns_with_bars() {
        let mut m = grid(false);
        m.ui.width = 22 + 10 * 3;
        assert_eq!(m.visible_runs("a1"), 5);
        m.ui.bars = true;
        assert_eq!(m.visible_runs("a1"), 3);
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

    fn a1_run(
        id: &str,
        run_type: &str,
        logical: &str,
        interval_end: &str,
    ) -> crate::airflow::types::DagRun {
        serde_json::from_value(serde_json::json!({
            "dag_id": "a1", "dag_run_id": id, "run_type": run_type, "state": "success",
            "logical_date": logical, "data_interval_end": interval_end,
        }))
        .unwrap()
    }

    /// The details of `a1` open with three runs visible, and `runs` and `made_last` arrived.
    fn grid_with(
        runs: Vec<crate::airflow::types::DagRun>,
        made_last: Vec<crate::airflow::types::DagRun>,
    ) -> Model {
        let mut m = loaded(false);
        m.ui.width = 22 + 6 * 3;
        press(&mut m, KeyCode::Enter);
        feed(&mut m, a1_details());
        feed(
            &mut m,
            ResponseBody::Runs {
                dag_id: "a1".into(),
                runs,
                made_last,
            },
        );
        m.outbox.clear();
        m
    }

    #[test]
    fn older_runs_are_asked_for_before_the_earliest_logical_date() {
        let run = a1_run;
        // The manual run is shown last, but the scheduled run has the earlier logical date
        let runs = vec![
            run(
                "r22",
                "scheduled",
                "2026-11-21T06:00:00Z",
                "2026-11-22T06:00:00Z",
            ),
            run(
                "manual",
                "manual",
                "2026-11-20T12:00:00Z",
                "2026-11-20T06:00:00Z",
            ),
            run(
                "r21",
                "scheduled",
                "2026-11-20T06:00:00Z",
                "2026-11-21T06:00:00Z",
            ),
        ];
        let mut m = grid_with(runs, Vec::new());
        press(&mut m, KeyCode::Down);
        for _ in 0..5 {
            press(&mut m, KeyCode::Left);
        }
        let earliest = "2026-11-20T06:00:00Z".parse().unwrap();
        assert_eq!(older_requests(&m), vec![(Some(earliest), 8)]);
    }

    #[test]
    fn older_runs_start_below_the_page_not_below_a_run_made_last() {
        let page = vec![
            a1_run(
                "manual_27",
                "manual",
                "2026-11-27T12:00:00Z",
                "2026-11-20T06:00:00Z",
            ),
            a1_run(
                "manual_26",
                "manual",
                "2026-11-26T12:00:00Z",
                "2026-11-20T06:00:00Z",
            ),
        ];
        // Ran last, but its logical date is a week before the page's
        let made_last = vec![a1_run(
            "scheduled",
            "scheduled",
            "2026-11-20T06:00:00Z",
            "2026-11-28T06:00:00Z",
        )];
        let mut m = grid_with(page, made_last);
        press(&mut m, KeyCode::Down);
        for _ in 0..5 {
            press(&mut m, KeyCode::Left);
        }
        let page_end = "2026-11-26T12:00:00Z".parse().unwrap();
        assert_eq!(older_requests(&m), vec![(Some(page_end), 8)]);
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
                    made_last: Vec::new(),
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
                made_last: Vec::new(),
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
        assert_eq!(
            m.nav.list(),
            (
                2,
                ListFilter {
                    hide_paused: true,
                    only_running: false
                }
            )
        );
        assert_eq!(m.selected_dag_id().as_deref(), Some("a3"));
        press(&mut m, KeyCode::Char('P'));
        assert!(!m.nav.list().1.hide_paused);
    }

    #[test]
    fn enter_on_broken_file_opens_its_import_error() {
        let mut m = loaded(false);
        with_import_error(&mut m);
        m.sync_list_selection();
        assert_eq!(m.selected_dag_id(), None);
        press(&mut m, KeyCode::Enter);
        let Some(crate::model::Dialog::Text { title, lines, .. }) = &m.ui.dialog else {
            panic!("no dialog");
        };
        assert!(title.contains("broken.py"), "{title}");
        assert!(lines.iter().any(|l| l == "Boom: bad"), "{lines:?}");
        assert_eq!(*m.nav.current(), list_screen(0, false));
        press(&mut m, KeyCode::Esc);
        assert!(m.ui.dialog.is_none());
        press(&mut m, KeyCode::Down);
        assert_eq!(m.selected_dag_id().as_deref(), Some("a1"));
        press(&mut m, KeyCode::Enter);
        assert!(matches!(m.nav.current(), Screen::DagDetails { .. }));
    }

    #[test]
    fn the_cursor_stays_on_a_broken_file_across_a_refresh() {
        let mut m = loaded(false);
        with_import_error(&mut m);
        m.sync_list_selection();
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Up);
        assert_eq!(m.ui.selected_dag.as_deref(), Some("broken.py"));
        m.sync_list_selection();
        assert_eq!(m.nav.list().0, 0);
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

    const RUNNING_ONLY: ListFilter = ListFilter {
        hide_paused: false,
        only_running: true,
    };

    /// Gives `dag_id` one run, in the running state.
    fn running(m: &mut Model, dag_id: &str) {
        let run = serde_json::from_value(serde_json::json!({
            "dag_id": dag_id, "dag_run_id": "r1", "run_type": "scheduled", "state": "running",
            "logical_date": "2026-11-28T09:00:00Z", "start_date": "2026-11-28T09:00:00Z", "end_date": null,
        }))
        .unwrap();
        m.instances[0].recent_runs.insert(dag_id.into(), vec![run]);
        m.sync_list_selection();
    }

    #[test]
    fn capital_r_shows_only_running_dags_and_the_cursor_stays_on_its_dag() {
        let mut m = loaded(false);
        running(&mut m, "a3");
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Down);
        assert_eq!(cursor(&m), (2, Some("a3".to_string())));
        press(&mut m, KeyCode::Char('R'));
        assert_eq!(m.nav.list(), (0, RUNNING_ONLY));
        assert_eq!(m.selected_dag_id().as_deref(), Some("a3"));
        press(&mut m, KeyCode::Char('R'));
        assert_eq!(cursor(&m), (2, Some("a3".to_string())));
        assert!(!m.nav.list().1.only_running);
    }

    #[test]
    fn capital_r_moves_a_hidden_cursor_onto_a_running_dag() {
        let mut m = loaded(false);
        running(&mut m, "a3");
        press(&mut m, KeyCode::Down);
        assert_eq!(m.selected_dag_id().as_deref(), Some("a2"));
        press(&mut m, KeyCode::Char('R'));
        assert_eq!(cursor(&m), (0, Some("a3".to_string())));
    }

    #[test]
    fn capital_r_twice_with_nothing_running_keeps_the_cursor_on_its_dag() {
        let mut m = loaded(false);
        press(&mut m, KeyCode::Down);
        assert_eq!(cursor(&m), (1, Some("a2".to_string())));
        press(&mut m, KeyCode::Char('R'));
        assert_eq!(m.selected_dag_id(), None);
        press(&mut m, KeyCode::Char('R'));
        assert_eq!(cursor(&m), (1, Some("a2".to_string())));
    }

    #[test]
    fn capital_r_in_details_leaves_the_list_filter_alone() {
        let mut m = crate::ui::testing::details_model();
        press(&mut m, KeyCode::Char('R'));
        assert_eq!(m.nav.list().1, ListFilter::default());
    }

    #[test]
    fn the_running_filter_stays_across_instance_switches() {
        let mut m = loaded(false);
        press(&mut m, KeyCode::Char('R'));
        press(&mut m, KeyCode::Char('i'));
        assert_eq!(m.selected, 1);
        assert!(m.nav.list().1.only_running);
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
            .flat_map(|(_, rows)| {
                rows.into_iter()
                    .filter_map(|r| r.dag().map(|d| d.dag_id.clone()))
            })
            .collect()
    }

    fn tags_path(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("airbud-kb-{name}-{}", std::process::id()));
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
    fn tab_steps_through_tags_and_wraps_to_all() {
        let mut m = tagged();
        assert_eq!(shown(&m), ["a1", "a2", "a3", "p"]);
        assert_eq!(row_names(&m), ["reports", "prices"]);
        press(&mut m, KeyCode::Tab);
        assert_eq!(m.tags.filter.as_deref(), Some("reports"));
        assert_eq!(shown(&m), ["a1", "a2"]);
        assert_eq!(m.selected_dag_id().as_deref(), Some("a1"));
        press(&mut m, KeyCode::Tab);
        assert_eq!(m.tags.filter.as_deref(), Some("prices"));
        assert_eq!(shown(&m), ["a3"]);
        assert_eq!(m.selected_dag_id().as_deref(), Some("a3"));
        press(&mut m, KeyCode::Tab);
        assert_eq!(m.tags.filter, None);
        assert_eq!(shown(&m).len(), 4);
    }

    #[test]
    fn shift_tab_steps_back() {
        let mut m = tagged();
        press(&mut m, KeyCode::BackTab);
        assert_eq!(m.tags.filter.as_deref(), Some("prices"));
        press(&mut m, KeyCode::BackTab);
        assert_eq!(m.tags.filter.as_deref(), Some("reports"));
        press(&mut m, KeyCode::BackTab);
        assert_eq!(m.tags.filter, None);
    }

    #[test]
    fn number_keys_no_longer_pick_tags() {
        let mut m = tagged();
        for c in ['0', '5', '9'] {
            press(&mut m, KeyCode::Char(c));
            assert_eq!(m.tags.filter, None, "{c}");
        }
        assert!(m.tags.recent.is_empty());
        press(&mut m, KeyCode::Tab);
        press(&mut m, KeyCode::Char('0'));
        assert_eq!(m.tags.filter.as_deref(), Some("reports"));
    }

    #[test]
    fn the_row_keeps_its_order_while_a_filter_is_on() {
        let mut m = tagged();
        press(&mut m, KeyCode::Tab);
        assert_eq!(row_names(&m), ["reports", "prices"]);
        press(&mut m, KeyCode::Tab);
        assert_eq!(m.tags.filter.as_deref(), Some("prices"));
        assert_eq!(row_names(&m), ["reports", "prices"]);
        press(&mut m, KeyCode::BackTab);
        press(&mut m, KeyCode::Tab);
        assert_eq!(m.tags.filter.as_deref(), Some("prices"));
        press(&mut m, KeyCode::Esc);
        assert_eq!(m.tags.filter, None);
        assert_eq!(row_names(&m), ["reports", "prices"]);
    }

    #[test]
    fn a_full_tab_lap_leaves_the_row_as_it_was() {
        let mut m = tagged();
        let before = row_names(&m);
        for _ in 0..=before.len() {
            press(&mut m, KeyCode::Tab);
        }
        assert_eq!(m.tags.filter, None);
        assert_eq!(row_names(&m), before);
        press(&mut m, KeyCode::Tab);
        assert_eq!(m.tags.filter.as_deref(), Some(before[0].as_str()));
        press(&mut m, KeyCode::Esc);
        for _ in 0..=before.len() {
            press(&mut m, KeyCode::BackTab);
        }
        assert_eq!(row_names(&m), before, "a Shift-Tab lap too");
        assert!(m.tags.recent.is_empty());
    }

    #[test]
    fn a_tag_picked_from_the_hash_list_comes_first_once_cleared() {
        let mut m = tagged();
        press(&mut m, KeyCode::Char('#'));
        press(&mut m, KeyCode::End);
        press(&mut m, KeyCode::Enter);
        assert_eq!(m.tags.filter.as_deref(), Some("prices"));
        assert_eq!(row_names(&m), ["reports", "prices"]);
        press(&mut m, KeyCode::Esc);
        assert_eq!(row_names(&m), ["prices", "reports"]);
    }

    #[test]
    fn the_tag_filter_works_with_hidden_paused_dags() {
        let mut m = tagged();
        m.instances[0].dags[3].tags = vec![crate::airflow::types::Tag {
            name: "prices".into(),
        }];
        press(&mut m, KeyCode::Tab);
        assert_eq!(shown(&m), ["a3", "p"]);
        press(&mut m, KeyCode::Char('P'));
        assert_eq!(shown(&m), ["a3"]);
        press(&mut m, KeyCode::Esc);
        assert_eq!(shown(&m), ["a1", "a2", "a3"]);
    }

    #[test]
    fn a_cursor_dag_that_is_filtered_away_lands_on_a_visible_row() {
        let mut m = tagged();
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Down);
        assert_eq!(m.selected_dag_id().as_deref(), Some("a3"));
        press(&mut m, KeyCode::Tab);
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
    fn number_keys_do_nothing_off_the_dag_list() {
        let mut m = tagged();
        m.instances[0].last_refreshed = None;
        press(&mut m, KeyCode::Char('1'));
        assert_eq!(m.tags.filter, None);
    }

    #[test]
    fn switching_instance_clears_the_tag_filter() {
        let mut m = tagged();
        press(&mut m, KeyCode::Tab);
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
    fn t_opens_the_editor_with_the_dag_files_tags() {
        let mut m = tagged();
        m.tags.local.set_exact("a1", vec!["mine".into()]);
        press(&mut m, KeyCode::Char('T'));
        let Some(Dialog::TagEdit { from_dag, tags, .. }) = &m.ui.dialog else {
            panic!("{:?}", m.ui.dialog);
        };
        assert_eq!(from_dag, &["reports"]);
        assert_eq!(tags, &["mine"]);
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
    fn the_tag_name_field_types_g() {
        let mut m = tagged();
        press(&mut m, KeyCode::Char('T'));
        press(&mut m, KeyCode::Char('a'));
        type_text(&mut m, "egg");
        let Some(Dialog::TagEdit {
            input: Some(text), ..
        }) = &m.ui.dialog
        else {
            panic!("{:?}", m.ui.dialog);
        };
        assert_eq!(text, "egg");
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

    use crate::services::instance::RequestKey;

    fn sent_keys(m: &Model) -> Vec<RequestKey> {
        sent(m).iter().map(Request::key).collect()
    }

    fn key(m: &mut Model, c: char) -> KeyOutcome {
        press(m, KeyCode::Char(c))
    }

    fn variables_arrive(m: &mut Model, n: usize) {
        let variables = (0..n)
            .map(|i| crate::airflow::types::Variable {
                key: format!("v{i}"),
                value: Some("x".into()),
                description: None,
            })
            .collect();
        feed(m, ResponseBody::Variables(variables));
    }

    #[test]
    fn dag_view_ignores_tab_and_tag_keys() {
        let mut m = crate::ui::testing::details_model();
        let before = m.nav.current().clone();
        let tab = m.nav.tab();
        for code in [
            KeyCode::Tab,
            KeyCode::BackTab,
            KeyCode::Char('#'),
            KeyCode::Char('T'),
            KeyCode::Char('P'),
            KeyCode::Char('0'),
            KeyCode::Char('1'),
            KeyCode::Char('2'),
            KeyCode::Char('3'),
            KeyCode::Char('4'),
            KeyCode::Char('5'),
        ] {
            assert_eq!(press(&mut m, code), KeyOutcome::Continue, "{code:?}");
            assert_eq!(*m.nav.current(), before, "{code:?}");
            assert_eq!(m.nav.tab(), tab, "{code:?}");
            assert!(m.ui.dialog.is_none() && m.tags.filter.is_none(), "{code:?}");
        }
        assert!(!m.nav.at_top_level());
    }

    #[test]
    fn end_then_down_before_a_frame_stays_at_the_end() {
        let mut m = model(false);
        key(&mut m, '!');
        for after in [KeyCode::Down, KeyCode::PageDown] {
            press(&mut m, KeyCode::End);
            press(&mut m, after);
            assert_eq!(m.ui.errors_scroll.get(), usize::MAX, "{after:?}");
        }
        key(&mut m, '!');
        key(&mut m, '?');
        m.ui.help_scroll.set(usize::MAX);
        for after in [KeyCode::Down, KeyCode::PageDown] {
            press(&mut m, after);
            assert_eq!(m.ui.help_scroll.get(), usize::MAX, "{after:?}");
        }
    }

    #[test]
    fn bang_opens_the_errors_page_and_closing_marks_them_seen() {
        use crate::logic::errors::What;
        let mut m = model(false);
        let what = What {
            text: "Today".into(),
            dag_id: None,
        };
        m.errors.record(m.now, 0, what, "timed out".into(), true);
        assert_eq!(m.errors.unseen(), 1);
        key(&mut m, '!');
        assert_eq!(*m.nav.current(), Screen::Errors);
        press(&mut m, KeyCode::Down);
        assert_eq!(m.ui.errors_scroll.get(), 1);
        press(&mut m, KeyCode::Home);
        assert_eq!(m.ui.errors_scroll.get(), 0);
        key(&mut m, '!');
        assert_ne!(*m.nav.current(), Screen::Errors);
        assert_eq!(m.errors.unseen(), 0);
        for close in [KeyCode::Esc, KeyCode::Char('q')] {
            key(&mut m, '!');
            assert_eq!(*m.nav.current(), Screen::Errors);
            press(&mut m, close);
            assert_ne!(*m.nav.current(), Screen::Errors, "{close:?}");
        }
    }

    #[test]
    fn bang_opens_the_errors_page_from_every_screen() {
        for screen in [log_screen(), code_screen()] {
            let mut m = loaded(false);
            m.nav.push(screen.clone());
            key(&mut m, '!');
            assert_eq!(*m.nav.current(), Screen::Errors, "! on {screen:?}");
            key(&mut m, '!');
            assert_eq!(*m.nav.current(), screen, "! closes back to {screen:?}");
        }
        for tab in Tab::ALL {
            let mut m = loaded(false);
            m.open_tab(tab);
            key(&mut m, '!');
            assert_eq!(*m.nav.current(), Screen::Errors, "! on {tab:?}");
        }
        let mut m = loaded(false);
        key(&mut m, '3');
        variables_arrive(&mut m, 1);
        press(&mut m, KeyCode::Enter);
        assert!(m.varconn.detail.is_some());
        key(&mut m, '!');
        assert_eq!(*m.nav.current(), Screen::Errors, "! on a variable");
    }

    #[test]
    fn help_scrolls_with_the_arrows_and_starts_at_the_top_each_time() {
        let mut m = model(false);
        key(&mut m, '?');
        assert_eq!(*m.nav.current(), Screen::Help);
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Down);
        assert_eq!(m.ui.help_scroll.get(), 2);
        press(&mut m, KeyCode::Up);
        assert_eq!(m.ui.help_scroll.get(), 1);
        press(&mut m, KeyCode::PageDown);
        assert_eq!(m.ui.help_scroll.get(), 11);
        press(&mut m, KeyCode::Esc);
        assert_ne!(*m.nav.current(), Screen::Help);
        key(&mut m, '?');
        assert_eq!(m.ui.help_scroll.get(), 0);
    }

    #[test]
    fn number_keys_switch_tabs_at_top_level() {
        let mut m = loaded(false);
        m.ui.width = 120;
        key(&mut m, '2');
        assert_eq!(m.nav.tab(), Tab::Schedule);
        assert_eq!(
            *m.nav.base(),
            Screen::Today {
                start: crate::logic::today::midnight(m.now, m.tz),
                cell_minutes: crate::logic::today::default_cell_minutes(120),
                scroll_row: 0,
            }
        );
        assert!(
            sent(&m)
                .iter()
                .any(|r| matches!(r, Request::LoadToday { .. })),
            "entering Schedule loads Today"
        );
        m.outbox.clear();
        key(&mut m, '3');
        assert_eq!(m.nav.tab(), Tab::Variables);
        assert_eq!(*m.nav.base(), Screen::Variables { selected: 0 });
        assert_eq!(sent_keys(&m), [RequestKey::Variables]);
        m.outbox.clear();
        key(&mut m, '4');
        assert_eq!(*m.nav.base(), Screen::Connections { selected: 0 });
        assert_eq!(sent_keys(&m), [RequestKey::Connections]);
        m.outbox.clear();
        key(&mut m, '1');
        assert_eq!(m.nav.tab(), Tab::Dags);
        assert!(matches!(m.nav.current(), Screen::DagList { .. }));
        assert!(sent(&m).is_empty());
    }

    #[test]
    fn number_keys_do_nothing_when_drilled_in() {
        let mut m = loaded(false);
        press(&mut m, KeyCode::Enter);
        m.nav.push(log_screen());
        for c in ['1', '2', '3', '4'] {
            key(&mut m, c);
            assert_eq!(m.nav.tab(), Tab::Dags, "{c} on the log");
            assert_eq!(*m.nav.current(), log_screen());
        }
        m.nav.pop();
        for c in ['2', '3', '4'] {
            key(&mut m, c);
            assert_eq!(m.nav.tab(), Tab::Dags, "{c} on the DAG view");
        }

        let mut m = loaded(false);
        key(&mut m, '3');
        variables_arrive(&mut m, 2);
        press(&mut m, KeyCode::Enter);
        assert!(m.varconn.detail.is_some());
        key(&mut m, '1');
        assert_eq!(m.nav.tab(), Tab::Variables);
        assert!(m.varconn.detail.is_some(), "the detail stays open");
    }

    #[test]
    fn tabs_keep_their_place() {
        let mut m = loaded(false);
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Down);
        assert_eq!(cursor(&m), (2, Some("a3".to_string())));
        key(&mut m, '2');
        press(&mut m, KeyCode::Right);
        let moved = m.nav.base().clone();
        key(&mut m, '1');
        assert_eq!(cursor(&m), (2, Some("a3".to_string())));
        key(&mut m, '2');
        assert_eq!(*m.nav.base(), moved, "the Today window stays where it was");
        press(&mut m, KeyCode::Tab);
        assert!(matches!(m.nav.base(), Screen::Week { .. }));
        press(&mut m, KeyCode::Left);
        let week = m.nav.base().clone();
        key(&mut m, '1');
        key(&mut m, '2');
        assert_eq!(*m.nav.base(), week, "Schedule comes back on Week");
        press(&mut m, KeyCode::Tab);
        assert_eq!(*m.nav.base(), moved);

        key(&mut m, '3');
        variables_arrive(&mut m, 3);
        press(&mut m, KeyCode::Down);
        key(&mut m, '1');
        key(&mut m, '3');
        assert_eq!(*m.nav.base(), Screen::Variables { selected: 1 });
    }

    #[test]
    fn esc_on_other_tabs_goes_to_dags() {
        for c in ['2', '3', '4'] {
            let mut m = loaded(false);
            key(&mut m, c);
            assert_eq!(press(&mut m, KeyCode::Esc), KeyOutcome::Continue, "{c}");
            assert_eq!(m.nav.tab(), Tab::Dags, "{c}");
            let mut m = loaded(false);
            key(&mut m, c);
            assert_eq!(key(&mut m, 'q'), KeyOutcome::Quit, "q quits from tab {c}");
        }
        let mut m = loaded(false);
        key(&mut m, '2');
        press(&mut m, KeyCode::Tab);
        press(&mut m, KeyCode::Esc);
        assert_eq!(m.nav.tab(), Tab::Dags, "Esc on Week");
    }

    #[test]
    fn esc_on_dags_clears_tag_filter_then_quits() {
        let mut m = tagged();
        set_tag_filter(&mut m, Some("prices".into()));
        assert_eq!(shown(&m), ["a3"]);
        assert_eq!(press(&mut m, KeyCode::Esc), KeyOutcome::Continue);
        assert_eq!(m.tags.filter, None);
        assert_eq!(shown(&m).len(), 4);
        assert_eq!(press(&mut m, KeyCode::Esc), KeyOutcome::Quit);
    }

    #[test]
    fn s_v_c_do_nothing_on_the_dag_list() {
        let mut m = loaded(false);
        for c in ['s', 'v', 'c'] {
            key(&mut m, c);
            assert_eq!(m.nav.tab(), Tab::Dags, "{c}");
            assert_eq!(*m.nav.current(), list_screen(0, false), "{c}");
            assert!(m.outbox.is_empty(), "{c}");
        }
        press(&mut m, KeyCode::Enter);
        key(&mut m, 'c');
        assert!(
            matches!(m.nav.current(), Screen::Code { .. }),
            "c is code in the DAG view"
        );
    }

    #[test]
    fn z_moves_both_schedule_views_to_the_new_zone_wherever_they_are() {
        use chrono::TimeZone;
        let fresh = || {
            let mut m = model_in("UTC", Tz::Asia__Tokyo);
            m.now = chrono::Utc
                .with_ymd_and_hms(2026, 11, 28, 20, 0, 0)
                .unwrap();
            m.instances[0].last_refreshed = Some(m.now);
            m
        };
        let tokyo_midnight = chrono::Utc
            .with_ymd_and_hms(2026, 11, 28, 15, 0, 0)
            .unwrap();
        let tokyo_day = chrono::NaiveDate::from_ymd_opt(2026, 11, 29).unwrap();

        let mut m = fresh();
        key(&mut m, '2');
        key(&mut m, '1');
        key(&mut m, 'z');
        key(&mut m, '2');
        assert!(
            matches!(m.nav.base(), Screen::Today { start, .. } if *start == tokyo_midnight),
            "{:?}",
            m.nav.base()
        );
        press(&mut m, KeyCode::Tab);
        assert!(
            matches!(m.nav.base(), Screen::Week { end_day, .. } if *end_day == tokyo_day),
            "{:?}",
            m.nav.base()
        );

        let mut m = fresh();
        key(&mut m, '2');
        key(&mut m, 'z');
        press(&mut m, KeyCode::Tab);
        assert!(
            matches!(m.nav.base(), Screen::Week { end_day, .. } if *end_day == tokyo_day),
            "the parked Week moved too: {:?}",
            m.nav.base()
        );
    }

    /// `loaded` with instance `a` connected.
    fn connected(vim: bool) -> Model {
        let mut m = loaded(vim);
        m.instances[0].status = InstanceStatus::Ok {
            dag_count: 4,
            version: "2.10.5".into(),
        };
        m
    }

    fn pause_dialog_dag(m: &Model) -> Option<&str> {
        match &m.ui.dialog {
            Some(Dialog::Pause(d)) => Some(d.dag_id.as_str()),
            _ => None,
        }
    }

    #[test]
    fn t_reaches_the_trigger_handler_on_the_list_and_the_dag_view() {
        let trigger_dag = |m: &Model| match &m.ui.dialog {
            Some(Dialog::Trigger(f)) => Some(f.dag_id.clone()),
            _ => None,
        };
        let mut m = connected(false);
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Char('t'));
        assert_eq!(trigger_dag(&m).as_deref(), Some("a2"));
        assert_eq!(press(&mut m, KeyCode::Char('q')), KeyOutcome::Continue);
        assert_eq!(
            trigger_dag(&m).as_deref(),
            Some("a2"),
            "the form has the keys"
        );
        press(&mut m, KeyCode::Esc);
        assert_eq!(m.ui.dialog, None);
        press(&mut m, KeyCode::Enter);
        assert!(matches!(m.nav.base(), Screen::DagDetails { dag_id, .. } if dag_id == "a2"));
        press(&mut m, KeyCode::Char('t'));
        assert_eq!(trigger_dag(&m).as_deref(), Some("a2"));
    }

    #[test]
    fn t_on_today_and_on_the_log_is_not_trigger() {
        let mut m = connected(false);
        press(&mut m, KeyCode::Char('2'));
        press(&mut m, KeyCode::Char('t'));
        assert!(
            !matches!(m.ui.dialog, Some(Dialog::Trigger(_))),
            "Today keeps t"
        );
        let mut m = connected(false);
        m.nav.push(Screen::TaskLog {
            key: crate::airflow::client::TiKey {
                dag_id: "a2".into(),
                run_id: "r".into(),
                task_id: "t".into(),
                map_index: None,
            },
            try_number: 1,
        });
        press(&mut m, KeyCode::Char('t'));
        assert!(
            !matches!(m.ui.dialog, Some(Dialog::Trigger(_))),
            "the log keeps t"
        );
    }

    #[test]
    fn x_on_the_dag_list_and_the_log_is_not_clear() {
        let mut m = connected(false);
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Char('x'));
        assert!(
            !matches!(m.ui.dialog, Some(Dialog::Clear(_))),
            "the list has no x"
        );
        assert!(m.ui.toasts.is_empty(), "{:?}", m.ui.toasts);
        let mut m = connected(false);
        m.nav.push(Screen::TaskLog {
            key: crate::airflow::client::TiKey {
                dag_id: "a2".into(),
                run_id: "r".into(),
                task_id: "t".into(),
                map_index: None,
            },
            try_number: 1,
        });
        press(&mut m, KeyCode::Char('x'));
        assert!(
            !matches!(m.ui.dialog, Some(Dialog::Clear(_))),
            "the log has no x"
        );
    }

    #[test]
    fn m_on_the_dag_list_and_the_log_is_not_mark() {
        let mut m = connected(false);
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Char('m'));
        assert!(
            !matches!(m.ui.dialog, Some(Dialog::Mark(_))),
            "the list has no m"
        );
        assert!(m.ui.toasts.is_empty(), "{:?}", m.ui.toasts);
        let mut m = connected(false);
        m.nav.push(Screen::TaskLog {
            key: crate::airflow::client::TiKey {
                dag_id: "a2".into(),
                run_id: "r".into(),
                task_id: "t".into(),
                map_index: None,
            },
            try_number: 1,
        });
        press(&mut m, KeyCode::Char('m'));
        assert!(
            !matches!(m.ui.dialog, Some(Dialog::Mark(_))),
            "the log has no m"
        );
        assert!(m.outbox.is_empty());
    }

    #[test]
    fn p_reaches_the_pause_handler_on_the_list_and_the_dag_view() {
        let mut m = connected(false);
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Char('p'));
        assert_eq!(pause_dialog_dag(&m), Some("a2"));
        assert_eq!(press(&mut m, KeyCode::Char('q')), KeyOutcome::Continue);
        assert_eq!(pause_dialog_dag(&m), Some("a2"), "the dialog has the keys");
        press(&mut m, KeyCode::Esc);
        assert_eq!(m.ui.dialog, None);

        press(&mut m, KeyCode::Enter);
        assert!(matches!(m.nav.base(), Screen::DagDetails { dag_id, .. } if dag_id == "a2"));
        m.outbox.clear();
        press(&mut m, KeyCode::Char('p'));
        assert_eq!(pause_dialog_dag(&m), Some("a2"));
        press(&mut m, KeyCode::Char('y'));
        assert!(
            matches!(
                sent(&m).as_slice(),
                [Request::SetPaused { dag_id, paused: true }] if dag_id == "a2"
            ),
            "{:?}",
            sent(&m)
        );
    }

    #[test]
    fn y_with_a_modifier_never_confirms_a_pause() {
        let with = |code, modifiers| KeyEvent::new(code, modifiers);
        for modifiers in [KeyModifiers::ALT, KeyModifiers::CONTROL] {
            let mut m = connected(false);
            m.instances[0].production = true;
            press(&mut m, KeyCode::Char('p'));
            handle_key(&mut m, with(KeyCode::Char('y'), modifiers));
            assert_eq!(m.ui.dialog, None, "{modifiers:?} cancels on production");
            assert!(sent(&m).is_empty(), "{modifiers:?}");

            let mut m = connected(false);
            press(&mut m, KeyCode::Char('p'));
            for code in [KeyCode::Char('y'), KeyCode::Enter] {
                handle_key(&mut m, with(code, modifiers));
            }
            assert!(sent(&m).is_empty(), "{modifiers:?} does nothing elsewhere");
            assert!(pause_dialog_dag(&m).is_some(), "{modifiers:?}");
        }
        let mut m = connected(false);
        m.instances[0].production = true;
        press(&mut m, KeyCode::Char('p'));
        press(&mut m, KeyCode::Char('y'));
        assert!(
            matches!(
                sent(&m).as_slice(),
                [Request::SetPaused { paused: true, .. }]
            ),
            "{:?}",
            sent(&m)
        );
    }

    const STILL_GOING: &str = "A change to b is still going. Press q again to quit anyway.";

    #[test]
    fn quitting_while_a_write_is_in_flight_warns_first() {
        for first in [KeyCode::Char('q'), KeyCode::Esc] {
            for second in [KeyCode::Char('q'), KeyCode::Esc] {
                let mut m = connected(false);
                m.instances[1].write_in_flight = true;
                assert_eq!(press(&mut m, first), KeyOutcome::Continue, "{first:?}");
                assert_eq!(m.quit_warning().as_deref(), Some(STILL_GOING));
                assert_eq!(press(&mut m, second), KeyOutcome::Quit, "{second:?}");
            }
        }
    }

    #[test]
    fn another_key_after_the_warning_makes_q_warn_again() {
        let mut m = connected(false);
        m.instances[1].write_in_flight = true;
        press(&mut m, KeyCode::Char('q'));
        press(&mut m, KeyCode::Down);
        assert_eq!(m.quit_warning(), None);
        assert_eq!(press(&mut m, KeyCode::Char('q')), KeyOutcome::Continue);
        assert_eq!(m.quit_warning().as_deref(), Some(STILL_GOING));
        assert_eq!(press(&mut m, KeyCode::Char('q')), KeyOutcome::Quit);
    }

    #[test]
    fn ctrl_c_quits_at_once_while_a_write_is_in_flight() {
        let mut m = connected(false);
        m.instances[1].write_in_flight = true;
        let key = KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL);
        assert_eq!(handle_key(&mut m, key), KeyOutcome::Quit);
        assert!(m.ui.toasts.is_empty());
    }

    #[test]
    fn g_cancels_a_production_pause_dialog() {
        let mut m = connected(false);
        m.instances[0].production = true;
        press(&mut m, KeyCode::Char('p'));
        assert!(pause_dialog_dag(&m).is_some());
        press(&mut m, KeyCode::Char('g'));
        assert_eq!(m.ui.dialog, None);
        press(&mut m, KeyCode::Char('y'));
        assert!(sent(&m).is_empty());
    }
}
