//! Keys and responses of the task log screen.

use std::path::{Path, PathBuf};

use crossterm::event::KeyCode;

use crate::airflow::client::{ClientError, TiKey};
use crate::airflow::types::TiState;
use crate::logic::banner::{Target, panel_banner};
use crate::logic::log_search::step;
use crate::logic::paths::{SourceMap, infer_remote_dags};
use crate::logic::tail::{FillError, TailValues, default_log_path};
use crate::logic::wrap::line_rows;
use crate::model::log::has_ended;
use crate::model::search::BoxKey;
use crate::model::{LogState, Model, Screen, TerminalRequest, TiId, Toast};

/// Rows a page key moves when no frame has said how many fit yet.
const PAGE: usize = 10;

/// Opens the log of the task instance under the grid cursor, at the try the panel shows.
pub fn open(model: &mut Model) {
    let Some(sel) = model.selected_ti() else {
        model
            .ui
            .toasts
            .push(Toast::info("Select a task instance first."));
        return;
    };
    if sel.mapped_summary {
        model
            .ui
            .toasts
            .push(Toast::info(crate::handlers::details::PICK_FIRST));
        return;
    }
    let Some((shown, _)) = model.panel_ti() else {
        return;
    };
    let id = TiId::of(&sel.key);
    let latest_state = model
        .details(&sel.key.dag_id)
        .and_then(|d| d.known_ti(&id))
        .map(|t| t.state.clone());
    let try_number = shown.try_number.max(1);
    let follow = latest_state.as_ref().is_some_and(|s| !has_ended(s))
        && is_newest(model, &sel.key, try_number);
    let source_map = source_map(model);
    let dag_file = dag_file(model, &sel.key.dag_id);
    model.request_tries();
    model.log = LogState::new(source_map, latest_state, dag_file);
    model.log.follow = follow;
    model.nav.push(Screen::TaskLog {
        key: sel.key,
        try_number,
    });
    model.request_log();
}

/// Where the DAG's file is on Airflow's machine: from its details, else the DAG list.
pub(crate) fn dag_file(model: &Model, dag_id: &str) -> Option<String> {
    let from_details = model
        .details(dag_id)
        .and_then(|d| d.details.as_ref())
        .map(|d| d.dag.fileloc.clone())
        .filter(|f| !f.is_empty());
    from_details.or_else(|| {
        model
            .selected_instance()?
            .dags
            .iter()
            .find(|d| d.dag_id == dag_id)
            .map(|d| d.fileloc.clone())
            .filter(|f| !f.is_empty())
    })
}

pub(crate) fn source_map(model: &Model) -> Option<SourceMap> {
    source_map_of(model, model.selected)
}

pub(crate) fn source_map_of(model: &Model, instance: usize) -> Option<SourceMap> {
    let instance = model.instances.get(instance)?;
    let source = instance.source.as_ref()?;
    let remote = instance.remote_dags.clone().or_else(|| {
        let filelocs: Vec<String> = instance.dags.iter().map(|d| d.fileloc.clone()).collect();
        infer_remote_dags(&filelocs)
    })?;
    Some(SourceMap::new(source, &remote))
}

fn close(model: &mut Model) {
    model.nav.pop();
    model.log = LogState::default();
}

/// A key on the log screen. False when it belongs to the rest of the app.
pub fn key(model: &mut Model, code: KeyCode) -> bool {
    let Screen::TaskLog { .. } = model.nav.base() else {
        return false;
    };
    let vim = model.ui.vim_mode;
    let page = model.ui.page(match model.log.shown.get() {
        0 => PAGE,
        lines => lines.saturating_sub(1).max(1),
    });
    match code {
        KeyCode::Char('?' | 'z' | 'i' | 'r' | 'S') => return false,
        KeyCode::Char('/') => open_search(model),
        KeyCode::Esc if model.log.search.is_kept() => {
            model.log.search.clear();
            model.log.refresh_matches();
        }
        KeyCode::Esc | KeyCode::Char('q') => close(model),
        KeyCode::Up => move_cursor(model, -1),
        KeyCode::Down => move_cursor(model, 1),
        KeyCode::Char('k') if vim => move_cursor(model, -1),
        KeyCode::Char('j') if vim => move_cursor(model, 1),
        KeyCode::PageUp => move_cursor(model, -(page as isize)),
        KeyCode::PageDown => move_cursor(model, page as isize),
        KeyCode::Home => model.log.cursor = 0,
        KeyCode::End | KeyCode::Char('G') => model.log.cursor = model.log.last(),
        KeyCode::Char('n') => jump(model, true),
        KeyCode::Char('N') => jump(model, false),
        KeyCode::Char('[') => step_try(model, -1),
        KeyCode::Char(']') => step_try(model, 1),
        KeyCode::Char('f') => toggle_follow(model),
        KeyCode::Char('t') => tail(model),
        KeyCode::Char('w') => model.ui.log_wrap = !model.ui.log_wrap,
        KeyCode::Char('c') => copy_line(model),
        KeyCode::Char('o') => open_in_pager(model),
        KeyCode::Enter => open_file_ref(model),
        _ => {}
    }
    true
}

fn move_cursor(model: &mut Model, by: isize) {
    let log = &mut model.log;
    log.cursor = log.cursor.saturating_add_signed(by).min(log.last());
}

/// `n` or `N`: the next or previous match while a search is on, else error.
fn jump(model: &mut Model, forward: bool) {
    let wrap = model.ui.log_wrap;
    let log = &mut model.log;
    let searching = !log.search.text.is_empty();
    let targets = if searching {
        &log.matches
    } else {
        &log.scan.errors
    };
    let Some(line) = step(targets, log.cursor, forward) else {
        let text = if searching {
            format!("No match for \"{}\".", log.search.text)
        } else {
            "No errors in this log.".into()
        };
        model.ui.toasts.push(Toast::info(text));
        return;
    };
    log.cursor = line;
    let top = if searching {
        top_showing(log, wrap, line, line)
    } else {
        top_for_jump(log, wrap, line)
    };
    log.top.set(top);
}

fn open_search(model: &mut Model) {
    model.log.search_from = model.log.cursor;
    model.log.search_top = model.log.top.get();
    model.log.search.open_empty();
    model.log.refresh_matches();
}

/// What a key typed into the log's search box did. A change moves the cursor to the
/// first match at or below where `/` was pressed, else the first one, else back. Going
/// back puts the window back too.
pub fn search_key(model: &mut Model, result: BoxKey) {
    let wrap = model.ui.log_wrap;
    let log = &mut model.log;
    let from = log.search_from;
    let found = match result {
        BoxKey::Changed => {
            log.refresh_matches();
            let below = log.matches.iter().find(|&&m| m >= from);
            below.or(log.matches.first()).copied()
        }
        BoxKey::Cancel => {
            log.refresh_matches();
            None
        }
        // Enter on a blank box clears the text
        BoxKey::Keep if log.search.text.is_empty() => {
            log.matches.clear();
            return;
        }
        BoxKey::Keep | BoxKey::Up | BoxKey::Down | BoxKey::Ignored => return,
    };
    if log.lines.is_empty() {
        return;
    }
    match found {
        Some(at) => {
            let at = at.min(log.last());
            log.cursor = at;
            log.top.set(top_showing(log, wrap, at, at));
        }
        None => {
            log.cursor = from.min(log.last());
            log.top.set(log.search_top);
        }
    }
}

/// The first line on screen after a jump to the error at `at`. A few lines of context
/// show above it, but never so many that the end of its traceback (the exception line)
/// falls off the bottom when the two fit on one screen.
fn top_for_jump(log: &LogState, wrap: bool, at: usize) -> usize {
    let errors = &log.scan.errors;
    let k = errors.iter().position(|i| *i == at).unwrap_or(0);
    let is_traceback = |i: usize| log.lines[i] == "Traceback (most recent call last):";
    let end = if is_traceback(at) {
        errors.get(k + 1)
    } else if errors.get(k + 1).is_some_and(|i| is_traceback(*i)) {
        errors.get(k + 2)
    } else {
        None
    }
    .copied()
    .unwrap_or(at);
    top_showing(log, wrap, at, end)
}

/// The first line on screen to show line `at` near the top, with up to `rows / 8` rows
/// of context above it, but never so much that the last row of line `end` falls off the
/// bottom. Counts rows, so wrapped lines take their full height.
fn top_showing(log: &LogState, wrap: bool, at: usize, end: usize) -> usize {
    let rows = log.height.get();
    let width = log.width.get();
    let height = |i: usize| line_rows(&log.lines[i], width, wrap);
    let span: usize = (at..=end.max(at)).map(height).sum();
    let mut room = (rows / 8).min(rows.saturating_sub(span));
    let mut top = at;
    while top > 0 && height(top - 1) <= room {
        room -= height(top - 1);
        top -= 1;
    }
    top
}

fn step_try(model: &mut Model, delta: isize) {
    let Screen::TaskLog { key, try_number } = model.nav.base().clone() else {
        return;
    };
    let tries = model.log_tries(&key);
    let at = tries.iter().position(|t| *t == try_number);
    let next = at
        .and_then(|at| at.checked_add_signed(delta))
        .and_then(|to| tries.get(to).copied());
    let Some(next) = next else {
        let word = if delta < 0 { "earlier" } else { "later" };
        model.ui.toasts.push(Toast::info(format!("No {word} try.")));
        return;
    };
    if let Screen::TaskLog { try_number, .. } = model.nav.base_mut() {
        *try_number = next;
    }
    if tries.last() != Some(&next) {
        model.log.follow = false;
    }
    model.log.clear_text();
    model.request_log();
}

fn is_newest(model: &Model, key: &TiKey, try_number: u32) -> bool {
    model.log_tries(key).last().is_none_or(|n| *n <= try_number)
}

fn toggle_follow(model: &mut Model) {
    if let Screen::TaskLog { key, try_number } = model.nav.base().clone()
        && !model.log.follow
        && !is_newest(model, &key, try_number)
    {
        model
            .ui
            .toasts
            .push(Toast::info("You can follow only the newest try."));
        return;
    }
    model.log.follow = !model.log.follow;
    if model.log.follow {
        model.log.cursor = model.log.last();
        model.log.last_poll = None;
        model.tick();
    }
}

/// The tail command has ended. The log and the task instance load again, since
/// the task may have ended meanwhile.
pub fn tail_finished(model: &mut Model, result: std::io::Result<std::process::ExitStatus>) {
    if let Err(err) = &result {
        crate::handlers::terminal::handle_spawn_error(model, "sh", err);
    }
    model.request_log_and_ti();
}

/// Hands the terminal to the instance's `tail_command`, filled from the running task on screen.
fn tail(model: &mut Model) {
    let Screen::TaskLog { key, try_number } = model.nav.base().clone() else {
        return;
    };
    let Some(instance) = model.selected_instance() else {
        return;
    };
    let Some(template) = instance.tail_command.clone() else {
        model.ui.toasts.push(Toast::info(
            "To tail a running task, set tail_command for this instance.",
        ));
        return;
    };
    let mwaa = instance.mwaa;
    let environment = instance.env.clone();
    let region = instance.region.clone();
    let aws_profile = instance.aws_profile.clone();
    if !is_newest(model, &key, try_number) {
        model
            .ui
            .toasts
            .push(Toast::info("You can tail only the newest try."));
        return;
    }
    if !matches!(
        model.log.ti_state,
        Some(TiState::Running | TiState::Deferred)
    ) {
        model
            .ui
            .toasts
            .push(Toast::info("You can tail only a running task."));
        return;
    }
    let known = model.log.ti.as_ref().or_else(|| {
        model
            .details(&key.dag_id)
            .and_then(|d| d.known_ti(&TiId::of(&key)))
    });
    let hostname = known
        .and_then(|t| t.hostname.clone())
        .filter(|h| !h.is_empty());
    let start = known.and_then(|t| t.start_date);
    let log_path = model
        .log
        .served_log_path
        .clone()
        .unwrap_or_else(|| default_log_path(&key, try_number, mwaa));
    let values = TailValues {
        dag_id: &key.dag_id,
        run_id: &key.run_id,
        task_id: &key.task_id,
        try_number,
        map_index: key.map_index.unwrap_or(-1),
        hostname: hostname.as_deref(),
        log_path: &log_path,
        start,
        environment: &environment,
        region: &region,
    };
    match template.fill(&values) {
        Ok(command) => {
            let env = aws_profile
                .map(|p| vec![("AWS_PROFILE".to_string(), p)])
                .unwrap_or_default();
            model
                .ui
                .terminal_requests
                .push(TerminalRequest::Tail { command, env });
        }
        Err(FillError::Missing(name)) => model.ui.toasts.push(Toast::info(format!(
            "Airflow hasn't given this task's {{{name}}} yet, so tail_command can't run."
        ))),
        Err(FillError::Unsafe(name)) => model.ui.toasts.push(Toast::info(format!(
            "This task's {{{name}}} looks unsafe, so tail_command won't run."
        ))),
    }
}

fn copy_line(model: &mut Model) {
    let Some(line) = model.log.lines.get(model.log.cursor) else {
        return;
    };
    let line = line.clone();
    model.ui.terminal_requests.push(TerminalRequest::Copy(line));
    model.ui.toasts.push(Toast::info("Copied the line."));
}

fn open_in_pager(model: &mut Model) {
    if !model.log.loaded {
        return;
    }
    let mut text = model.log.lines.join("\n");
    text.push('\n');
    let file = match write_private_file(&model.cache_dir, &text) {
        Ok(file) => file,
        Err(err) => {
            model.ui.toasts.push(Toast::error(format!(
                "Could not write the log to a file: {err}."
            )));
            return;
        }
    };
    let (program, args) = pager_command(std::env::var("PAGER").ok().as_deref(), &file);
    model
        .ui
        .terminal_requests
        .push(TerminalRequest::RunInTerminal { program, args });
    model
        .ui
        .terminal_requests
        .push(TerminalRequest::RemoveFile(file));
}

/// Logs can hold sensitive output: the file is created exclusively and readable only by the owner.
fn write_private_file(dir: &Path, text: &str) -> std::io::Result<PathBuf> {
    crate::files::write_private(dir, "log-", ".txt", text)
}

fn open_file_ref(model: &mut Model) {
    let Some((file_ref, local)) = model.log.refs_on(model.log.cursor).next() else {
        model
            .ui
            .toasts
            .push(Toast::info("No file path on this line."));
        return;
    };
    let local = local.filter(|path| path.exists());
    let Some(local) = local else {
        let message = format!("No local copy of {}", file_ref.path);
        model.ui.toasts.push(Toast::info(message));
        return;
    };
    let (lineno, local) = (file_ref.lineno, local.clone());
    open_in_editor(model, &local, lineno);
}

/// Asks the terminal to run the editor on `path` at `lineno`. The file must still exist now.
pub fn open_in_editor(model: &mut Model, path: &Path, lineno: u32) {
    if !path.exists() {
        let message = format!("No local copy of {}", path.display());
        model.ui.toasts.push(Toast::info(message));
        return;
    }
    let command = editor_command(
        model.editor.as_deref(),
        std::env::var("VISUAL").ok().as_deref(),
        std::env::var("EDITOR").ok().as_deref(),
        Some(lineno),
        path,
    );
    match command {
        Some((program, args)) => model
            .ui
            .terminal_requests
            .push(TerminalRequest::RunInTerminal { program, args }),
        None => model.ui.toasts.push(Toast::error(
            "Couldn't read the editor setting. Check `editor` in the config.",
        )),
    }
}

/// The text of a log arrived. Answers for another try or task instance are dropped.
pub fn apply_text(model: &mut Model, key: &TiKey, try_number: u32, text: &str) {
    if !is_open(model, key, try_number) {
        return;
    }
    model.log.pending = false;
    if model.log.follow && !is_newest(model, key, try_number) {
        model.log.follow = false;
        if let Some(newest) = model.log_tries(key).last() {
            model.ui.toasts.push(Toast::info(format!(
                "Try {newest} started. Press ] to see it."
            )));
        }
    }
    let changed = model.log.set_text(text, &|path| path.exists());
    let finished = model.log.ti_state.as_ref().is_some_and(has_ended);
    if model.log.follow && !changed && finished {
        model.log.follow = false;
        model
            .ui
            .toasts
            .push(Toast::info("The task has finished. Follow is off."));
    }
}

pub fn apply_error(model: &mut Model, key: &TiKey, try_number: u32, error: &ClientError) {
    if !is_open(model, key, try_number) {
        return;
    }
    let Some(instance) = model.selected_instance() else {
        return;
    };
    let target = Target {
        host: &instance.host,
        env: &instance.env,
        region: &instance.region,
        has_login: instance.login.is_some(),
    };
    let message = panel_banner("the log", error, &target);
    model.log.pending = false;
    model.log.error = Some(message);
}

fn is_open(model: &Model, key: &TiKey, try_number: u32) -> bool {
    matches!(
        model.nav.base(),
        Screen::TaskLog { key: k, try_number: t } if k == key && *t == try_number
    )
}

/// The task instance was loaded again while its log is open.
pub fn note_ti(model: &mut Model, ti: &crate::airflow::types::TaskInstance) {
    if let Screen::TaskLog { key, .. } = model.nav.base()
        && TiId::of(key) == TiId::of_ti(ti)
    {
        model.log.ti_state = Some(ti.state.clone());
        model.log.ti = Some(ti.clone());
    }
}

/// The program and arguments that open `path`, at `lineno` when given. The first
/// of the config, `$VISUAL` and `$EDITOR` that is set wins; it may carry
/// arguments of its own.
pub fn editor_command(
    config: Option<&str>,
    visual: Option<&str>,
    editor: Option<&str>,
    lineno: Option<u32>,
    path: &Path,
) -> Option<(String, Vec<String>)> {
    let chosen = [config, visual, editor]
        .into_iter()
        .flatten()
        .find(|e| !e.trim().is_empty())
        .unwrap_or("vi");
    let mut words = shell_words::split(chosen).ok()?.into_iter();
    let program = words.next()?;
    let mut args: Vec<String> = words.collect();
    if let Some(lineno) = lineno {
        args.push(format!("+{lineno}"));
    }
    args.push(path.to_string_lossy().into_owned());
    Some((program, args))
}

/// The pager (`$PAGER`, else `less -R`) with the file to show.
pub fn pager_command(pager: Option<&str>, file: &Path) -> (String, Vec<String>) {
    let words = pager
        .filter(|p| !p.trim().is_empty())
        .and_then(|p| shell_words::split(p).ok())
        .filter(|w| !w.is_empty())
        .unwrap_or_else(|| vec!["less".into(), "-R".into()]);
    let mut words = words.into_iter();
    let program = words.next().expect("checked non-empty");
    let mut args: Vec<String> = words.collect();
    args.push(file.to_string_lossy().into_owned());
    (program, args)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handlers::keyboard::handle_key;
    use crate::handlers::responses::apply;
    use crate::model::{GridCursor, Screen, TerminalRequest, ToastKind, WorkerCommand};
    use crate::services::instance::{Request, Response, ResponseBody};
    use crate::ui::testing::details_model;
    use chrono::Duration;
    use crossterm::event::{KeyEvent, KeyModifiers};

    const FAILED: &str = include_str!("../../tests/fixtures/v1/log_failed.txt");

    fn press(m: &mut Model, code: KeyCode) {
        handle_key(m, KeyEvent::new(code, KeyModifiers::NONE));
    }

    fn ch(m: &mut Model, c: char) {
        press(m, KeyCode::Char(c));
    }

    /// The details model with the cursor on the failed `plain` cell.
    fn on_cell() -> Model {
        let mut m = details_model();
        if let Screen::DagDetails { cursor, .. } = m.nav.base_mut() {
            *cursor = GridCursor::Cell { task: 0, run: 0 };
        }
        m
    }

    fn key() -> TiKey {
        TiKey {
            dag_id: "d".into(),
            run_id: "r1".into(),
            task_id: "plain".into(),
            map_index: None,
        }
    }

    fn feed(m: &mut Model, text: &str) {
        let body = ResponseBody::Log {
            key: key(),
            try_number: 1,
            text: text.into(),
        };
        apply(m, Response { instance: 0, body });
    }

    fn feed_try(m: &mut Model, try_number: u32, text: &str) {
        let body = ResponseBody::Log {
            key: key(),
            try_number,
            text: text.into(),
        };
        apply(m, Response { instance: 0, body });
    }

    fn opened(text: &str) -> Model {
        let mut m = on_cell();
        ch(&mut m, 'L');
        feed(&mut m, text);
        m.outbox.clear();
        m
    }

    fn log_requests(m: &Model) -> usize {
        m.outbox
            .iter()
            .filter(|c| {
                matches!(
                    c,
                    WorkerCommand::Send {
                        request: Request::LoadLog { .. },
                        ..
                    }
                )
            })
            .count()
    }

    fn toast(m: &Model) -> String {
        m.ui.toasts
            .last()
            .map(|t| t.message.clone())
            .unwrap_or_default()
    }

    #[test]
    fn capital_l_opens_the_log_of_the_selected_try() {
        let mut m = on_cell();
        ch(&mut m, 'L');
        assert_eq!(
            *m.nav.current(),
            Screen::TaskLog {
                key: key(),
                try_number: 1
            }
        );
        assert_eq!(log_requests(&m), 1);
    }

    #[test]
    fn capital_l_without_a_task_instance_toasts_and_stays() {
        let mut m = details_model();
        ch(&mut m, 'L');
        assert!(matches!(m.nav.current(), Screen::DagDetails { .. }));
        assert!(toast(&m).contains("Select a task instance"));
    }

    #[test]
    fn esc_and_q_return_to_the_details() {
        for code in [KeyCode::Esc, KeyCode::Char('q')] {
            let mut m = opened(FAILED);
            press(&mut m, code);
            assert!(matches!(m.nav.current(), Screen::DagDetails { .. }));
            assert!(!m.log.loaded);
        }
    }

    #[test]
    fn the_text_is_cleaned_and_scanned_once() {
        let m = opened("host\n*** Reading remote log\n\x1b[31mred\x1b[0m ERROR - x\n");
        assert_eq!(m.log.lines[2], "red ERROR - x");
        assert_eq!(m.log.scan.errors, vec![2]);
    }

    #[test]
    fn n_and_shift_n_walk_the_errors_and_wrap() {
        let mut m = opened(FAILED);
        let errors = m.log.scan.errors.clone();
        ch(&mut m, 'n');
        assert_eq!(m.log.cursor, errors[0]);
        ch(&mut m, 'n');
        assert_eq!(m.log.cursor, errors[1]);
        ch(&mut m, 'N');
        assert_eq!(m.log.cursor, errors[0]);
        ch(&mut m, 'N');
        assert_eq!(m.log.cursor, *errors.last().unwrap());
        ch(&mut m, 'n');
        assert_eq!(m.log.cursor, errors[0]);
        assert!(m.ui.toasts.is_empty(), "{:?}", m.ui.toasts);
        assert!(m.log.lines[errors[0]].contains("ERROR"));
        assert!(m.log.lines[errors[2]].starts_with("ValueError"));
    }

    #[test]
    fn e_no_longer_jumps() {
        let mut m = opened(FAILED);
        m.log.cursor = 1;
        assert!(super::key(&mut m, KeyCode::Char('e')));
        assert_eq!(m.log.cursor, 1);
    }

    #[test]
    fn n_without_errors_says_so() {
        let mut m = opened("host\nall fine\n");
        ch(&mut m, 'n');
        assert!(toast(&m).contains("No errors in this log."));
        assert_eq!(m.log.cursor, 0);
    }

    #[test]
    fn a_jump_puts_the_error_near_the_top_so_its_traceback_shows_below() {
        let mut m = opened(FAILED);
        m.log.height.set(20);
        ch(&mut m, 'n');
        assert_eq!(m.log.top.get(), m.log.cursor, "no room for context");
        m.log.cursor = 0;
        m.log.top.set(0);
        m.log.height.set(20);
        ch(&mut m, 'n');
        assert!(m.log.top.get() <= m.log.cursor);
    }

    #[test]
    fn a_jump_shows_the_error_and_its_exception_when_they_fit() {
        for rows in [30, 34, 40] {
            let mut m = opened(FAILED);
            m.log.height.set(rows);
            ch(&mut m, 'n');
            let top = m.log.top.get();
            let exception = m.log.scan.errors[2];
            assert!(top <= m.log.cursor, "{rows}");
            assert!(
                exception < top + rows,
                "rows {rows}: top {top}, {exception}"
            );
        }
    }

    #[test]
    fn w_toggles_wrapping_for_the_session() {
        let mut m = opened(FAILED);
        assert!(m.ui.log_wrap);
        ch(&mut m, 'w');
        assert!(!m.ui.log_wrap);
        press(&mut m, KeyCode::Esc);
        ch(&mut m, 'L');
        assert!(!m.ui.log_wrap);
        ch(&mut m, 'w');
        assert!(m.ui.log_wrap);
    }

    #[test]
    fn page_down_moves_by_the_lines_on_screen() {
        let mut m = opened(FAILED);
        m.log.shown.set(5);
        press(&mut m, KeyCode::PageDown);
        assert_eq!(m.log.cursor, 4);
    }

    #[test]
    fn a_jump_counts_rows_when_lines_wrap() {
        let text = format!(
            "h\nr\nf1\nf2\nf3\n[t] ERROR - {}\nTraceback (most recent call last):\n  File \"/x/a.py\", line 1, in f\nValueError: {}\n",
            "x".repeat(180),
            "y".repeat(196)
        );
        let mut m = opened(&text);
        m.log.width.set(30);
        m.log.height.set(20);
        ch(&mut m, 'n');
        let top = m.log.top.get();
        let exception = m.log.scan.errors[2];
        let rows: usize = (top..=exception)
            .map(|i| crate::logic::wrap::line_rows(&m.log.lines[i], 30, true))
            .sum();
        assert!(top < m.log.cursor, "some context shows");
        assert_eq!(rows, 20, "top {top}");
    }

    #[test]
    fn only_the_newest_try_can_be_followed() {
        let mut m = on_cell();
        let state = m.instances[0].details.get_mut("d").unwrap();
        let tries = (1..=3)
            .map(|n| {
                let mut t = crate::ui::testing::ti("plain", -1, "failed");
                t.try_number = n;
                t
            })
            .collect();
        state.tries.insert(
            TiId {
                run_id: "r1".into(),
                task_id: "plain".into(),
                map_index: -1,
            },
            tries,
        );
        m.ui.try_pick = Some(2);
        ch(&mut m, 'L');
        feed_try(&mut m, 2, "a\n");
        m.outbox.clear();
        ch(&mut m, 'f');
        assert!(!m.log.follow);
        assert_eq!(toast(&m), "You can follow only the newest try.");
        m.now += Duration::seconds(10);
        m.tick();
        assert!(m.outbox.is_empty());
        ch(&mut m, ']');
        ch(&mut m, 'f');
        assert!(m.log.follow);
        ch(&mut m, '[');
        assert!(!m.log.follow, "stepping back stops following");
    }

    #[test]
    fn the_cursor_moves_by_line_and_page_and_to_the_ends() {
        let mut m = opened(FAILED);
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Down);
        assert_eq!(m.log.cursor, 2);
        press(&mut m, KeyCode::Up);
        assert_eq!(m.log.cursor, 1);
        ch(&mut m, 'G');
        assert_eq!(m.log.cursor, m.log.last());
        press(&mut m, KeyCode::PageUp);
        assert!(m.log.cursor < m.log.last());
        ch(&mut m, 'G');
        ch(&mut m, 'g');
        assert_eq!(m.log.cursor, m.log.last(), "one g waits for the second");
        ch(&mut m, 'g');
        assert_eq!(m.log.cursor, 0);
        press(&mut m, KeyCode::Up);
        assert_eq!(m.log.cursor, 0);
    }

    #[test]
    fn j_and_k_move_only_in_vim_mode() {
        let mut m = opened(FAILED);
        ch(&mut m, 'j');
        assert_eq!(m.log.cursor, 0);
        m.ui.vim_mode = true;
        ch(&mut m, 'j');
        assert_eq!(m.log.cursor, 1);
        ch(&mut m, 'k');
        assert_eq!(m.log.cursor, 0);
    }

    #[test]
    fn c_copies_the_cursor_line() {
        let mut m = opened("host\nremote\nthird line\n");
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Down);
        ch(&mut m, 'c');
        assert_eq!(
            m.ui.terminal_requests,
            vec![TerminalRequest::Copy("third line".into())]
        );
    }

    fn with_source(m: &mut Model, dags: &Path) {
        m.instances[0].source = Some(crate::config::SourceConfig {
            dags: dags.to_path_buf(),
            remote_dags: Some("/opt/airflow/dags".into()),
            paths: vec![],
        });
        m.instances[0].remote_dags = Some("/opt/airflow/dags".into());
    }

    const TRACE: &str = "host\n*** Reading remote log\nTraceback (most recent call last):\n  File \"/opt/airflow/dags/lib/db_helpers.py\", line 42, in f\n    x()\nValueError: no\n";

    fn opened_with_source(dags: &Path, editor: &str) -> Model {
        let mut m = on_cell();
        with_source(&mut m, dags);
        m.editor = Some(editor.into());
        ch(&mut m, 'L');
        feed(&mut m, TRACE);
        m
    }

    #[test]
    fn enter_on_file_ref_requests_editor_at_line() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("lib")).unwrap();
        let file = dir.path().join("lib/db_helpers.py");
        std::fs::write(&file, "x").unwrap();
        let mut m = opened_with_source(dir.path(), "nvim");
        assert_eq!(m.log.local[0].as_deref(), Some(file.as_path()));
        m.log.cursor = 3;
        press(&mut m, KeyCode::Enter);
        assert_eq!(
            m.ui.terminal_requests,
            vec![TerminalRequest::RunInTerminal {
                program: "nvim".into(),
                args: vec!["+42".into(), file.to_string_lossy().into_owned()],
            }]
        );
    }

    const NAMED: &str = "host\n*** Reading remote log\n[2026-11-27T19:58:38.672+0000] {db_helpers.py:7} ERROR - no usable ncp\nTraceback (most recent call last):\n  File \"/opt/airflow/dags/lib/db_helpers.py\", line 42, in f\nValueError: no\n";

    fn named_log(dags: &Path, dag_file: Option<&str>, text: &str) -> Model {
        let mut m = on_cell();
        with_source(&mut m, dags);
        m.editor = Some("nvim".into());
        if let Some(file) = dag_file
            && let Some(d) = m.instances[0]
                .details
                .get_mut("d")
                .and_then(|d| d.details.as_mut())
        {
            d.dag.fileloc = file.into();
        }
        ch(&mut m, 'L');
        feed(&mut m, text);
        m.log.cursor = 2;
        m
    }

    fn opened_at(m: &Model) -> Vec<String> {
        match m.ui.terminal_requests.as_slice() {
            [TerminalRequest::RunInTerminal { args, .. }] => args.clone(),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn enter_on_a_name_only_line_opens_the_file_its_traceback_names() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("lib")).unwrap();
        let file = dir.path().join("lib/db_helpers.py");
        std::fs::write(&file, "x").unwrap();
        let mut m = named_log(dir.path(), None, NAMED);
        press(&mut m, KeyCode::Enter);
        assert_eq!(
            opened_at(&m),
            vec!["+7".to_string(), file.to_string_lossy().into_owned()]
        );
    }

    #[test]
    fn enter_on_a_name_only_line_opens_the_dag_file_of_that_name() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("ncp")).unwrap();
        let file = dir.path().join("ncp/last_10_days.py");
        std::fs::write(&file, "x").unwrap();
        let text = "host\n*** Reading remote log\n[2026-11-27T19:58:38.672+0000] {last_10_days.py:207} ERROR - Vuteq: no usable ncp\n";
        let mut m = named_log(
            dir.path(),
            Some("/opt/airflow/dags/ncp/last_10_days.py"),
            text,
        );
        press(&mut m, KeyCode::Enter);
        assert_eq!(
            opened_at(&m),
            vec!["+207".to_string(), file.to_string_lossy().into_owned()]
        );
    }

    #[test]
    fn an_empty_dag_file_in_the_details_falls_back_to_the_dag_list() {
        let mut m = on_cell();
        if let Some(d) = m.instances[0]
            .details
            .get_mut("d")
            .and_then(|d| d.details.as_mut())
        {
            d.dag.fileloc = String::new();
        }
        m.instances[0].dags = vec![
            serde_json::from_value(serde_json::json!({
                "dag_id": "d", "is_paused": false,
                "fileloc": "/opt/airflow/dags/d.py", "file_token": "t",
            }))
            .unwrap(),
        ];
        assert_eq!(dag_file(&m, "d").as_deref(), Some("/opt/airflow/dags/d.py"));
    }

    #[test]
    fn enter_on_a_name_nothing_places_opens_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let text =
            "host\n*** Reading remote log\n[2026-11-27T19:58:38.672+0000] {other.py:3} ERROR - x\n";
        let mut m = named_log(dir.path(), None, text);
        press(&mut m, KeyCode::Enter);
        assert!(m.ui.terminal_requests.is_empty());
        assert_eq!(toast(&m), "No file path on this line.");
    }

    #[test]
    fn enter_rechecks_that_the_file_still_exists() {
        let dir = tempfile::tempdir().unwrap();
        let mut m = opened_with_source(dir.path(), "nvim");
        m.log.local[0] = Some(dir.path().join("gone.py"));
        m.log.cursor = 3;
        press(&mut m, KeyCode::Enter);
        assert!(m.ui.terminal_requests.is_empty());
        assert_eq!(
            toast(&m),
            "No local copy of /opt/airflow/dags/lib/db_helpers.py"
        );
    }

    #[test]
    fn an_editor_setting_that_cannot_be_split_says_where_to_fix_it() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("lib")).unwrap();
        std::fs::write(dir.path().join("lib/db_helpers.py"), "x").unwrap();
        let mut m = opened_with_source(dir.path(), "code '");
        m.log.cursor = 3;
        press(&mut m, KeyCode::Enter);
        assert!(m.ui.terminal_requests.is_empty());
        assert_eq!(
            toast(&m),
            "Couldn't read the editor setting. Check `editor` in the config."
        );
    }

    #[test]
    fn an_editor_with_arguments_is_split() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("db_helpers.py"), "x").unwrap();
        let mut m = opened_with_source(dir.path(), "code -w");
        let real = dir.path().join("y.py");
        std::fs::write(&real, "x").unwrap();
        m.log.local[0] = Some(real.clone());
        m.log.cursor = 3;
        press(&mut m, KeyCode::Enter);
        assert_eq!(
            m.ui.terminal_requests,
            vec![TerminalRequest::RunInTerminal {
                program: "code".into(),
                args: vec![
                    "-w".into(),
                    "+42".into(),
                    real.to_string_lossy().into_owned()
                ],
            }]
        );
    }

    #[test]
    fn a_ref_without_a_local_file_is_not_openable() {
        let dir = tempfile::tempdir().unwrap();
        let mut m = opened_with_source(dir.path(), "nvim");
        assert_eq!(m.log.local, vec![None]);
        m.log.cursor = 3;
        press(&mut m, KeyCode::Enter);
        assert!(m.ui.terminal_requests.is_empty());
        assert_eq!(
            toast(&m),
            "No local copy of /opt/airflow/dags/lib/db_helpers.py"
        );
        assert_eq!(m.ui.toasts.last().unwrap().kind, ToastKind::Info);
    }

    #[test]
    fn enter_on_a_line_without_a_ref_does_nothing_but_say_so() {
        let mut m = opened(TRACE);
        press(&mut m, KeyCode::Enter);
        assert!(m.ui.terminal_requests.is_empty());
        assert!(toast(&m).contains("No file"));
    }

    #[test]
    fn editor_comes_from_config_then_visual_then_editor_then_vi() {
        let p = Path::new("/a.py");
        let program = |c, v, e| editor_command(c, v, e, Some(3), p).unwrap().0;
        assert_eq!(program(Some("nvim"), Some("v"), Some("e")), "nvim");
        assert_eq!(program(None, Some("v"), Some("e")), "v");
        assert_eq!(program(None, None, Some("e")), "e");
        assert_eq!(program(None, None, None), "vi");
        assert_eq!(program(Some(" "), Some("v"), None), "v");
        let (_, args) = editor_command(Some("code -w"), None, None, Some(3), p).unwrap();
        assert_eq!(args, vec!["-w", "+3", "/a.py"]);
        assert!(editor_command(Some("'unclosed"), None, None, Some(3), p).is_none());
    }

    #[test]
    fn editor_command_adds_a_line_only_when_given() {
        let p = Path::new("/conf.json");
        let (_, args) = editor_command(Some("nvim"), None, None, None, p).unwrap();
        assert_eq!(args, vec!["/conf.json"]);
        let (_, args) = editor_command(Some("nvim"), None, None, Some(9), p).unwrap();
        assert_eq!(args, vec!["+9", "/conf.json"]);
    }

    #[test]
    fn pager_defaults_to_less_r() {
        let f = Path::new("/c/log.txt");
        assert_eq!(
            pager_command(None, f),
            ("less".into(), vec!["-R".into(), "/c/log.txt".into()])
        );
        assert_eq!(
            pager_command(Some("bat --paging=always"), f),
            (
                "bat".into(),
                vec!["--paging=always".into(), "/c/log.txt".into()]
            )
        );
    }

    #[test]
    fn o_writes_the_log_to_a_file_runs_the_pager_and_removes_the_file() {
        let cache = tempfile::tempdir().unwrap();
        let mut m = opened("host\nremote\nERROR line\n");
        m.cache_dir = cache.path().to_path_buf();
        ch(&mut m, 'o');
        let [
            TerminalRequest::RunInTerminal { args, .. },
            TerminalRequest::RemoveFile(file),
        ] = &m.ui.terminal_requests[..]
        else {
            panic!("{:?}", m.ui.terminal_requests);
        };
        assert_eq!(args.last().unwrap(), &file.to_string_lossy());
        assert!(file.starts_with(cache.path()));
        assert_eq!(
            std::fs::read_to_string(file).unwrap(),
            "host\nremote\nERROR line\n"
        );
    }

    #[test]
    fn brackets_step_through_the_tries() {
        let mut m = on_cell();
        let state = m.instances[0].details.get_mut("d").unwrap();
        let mut tries = vec![];
        for n in 1..=3 {
            let mut t = crate::ui::testing::ti("plain", -1, "failed");
            t.try_number = n;
            tries.push(t);
        }
        state.tries.insert(
            TiId {
                run_id: "r1".into(),
                task_id: "plain".into(),
                map_index: -1,
            },
            tries,
        );
        m.ui.try_pick = Some(3);
        ch(&mut m, 'L');
        m.outbox.clear();
        assert!(matches!(
            m.nav.current(),
            Screen::TaskLog { try_number: 3, .. }
        ));
        ch(&mut m, '[');
        assert!(matches!(
            m.nav.current(),
            Screen::TaskLog { try_number: 2, .. }
        ));
        assert_eq!(log_requests(&m), 1);
        ch(&mut m, ']');
        ch(&mut m, ']');
        assert!(matches!(
            m.nav.current(),
            Screen::TaskLog { try_number: 3, .. }
        ));
        assert!(toast(&m).contains("later"));
    }

    fn plain_try(n: u32, state: &str) -> crate::airflow::types::TaskInstance {
        let mut t = crate::ui::testing::ti("plain", -1, state);
        t.try_number = n;
        t
    }

    fn feed_body(m: &mut Model, body: ResponseBody) {
        apply(m, Response { instance: 0, body });
    }

    fn load_tries_sent(m: &Model) -> bool {
        m.outbox.iter().any(|c| {
            matches!(
                c,
                WorkerCommand::Send {
                    request: Request::LoadTries(_),
                    ..
                }
            )
        })
    }

    #[test]
    fn a_try_that_starts_while_following_can_be_reached_with_the_bracket() {
        let mut m = opened("a\n");
        feed_body(
            &mut m,
            ResponseBody::Tries {
                key: key(),
                tries: vec![plain_try(1, "running")],
            },
        );
        set_state(&mut m, TiState::Running);
        ch(&mut m, 'f');
        assert!(m.log.follow);
        feed_body(&mut m, ResponseBody::Ti(Box::new(plain_try(2, "running"))));
        feed(&mut m, "a\nb\n");
        assert!(!m.log.follow, "try 1 has ended");
        assert_eq!(toast(&m), "Try 2 started. Press ] to see it.");
        ch(&mut m, ']');
        assert_eq!(
            *m.nav.current(),
            Screen::TaskLog {
                key: key(),
                try_number: 2
            }
        );
        m.ui.toasts.clear();
        let out = crate::ui::testing::render_to_string(120, 20, |f| crate::ui::render(f, &m));
        assert!(out.contains("▸ try 2 of 2"), "{out}");
    }

    #[test]
    fn a_newer_try_lets_the_tries_be_asked_for_again() {
        let mut m = on_cell();
        ch(&mut m, 'L');
        assert!(load_tries_sent(&m));
        feed_body(
            &mut m,
            ResponseBody::Tries {
                key: key(),
                tries: vec![plain_try(1, "failed")],
            },
        );
        press(&mut m, KeyCode::Esc);
        m.outbox.clear();
        ch(&mut m, 'L');
        assert!(!load_tries_sent(&m), "the tries are up to date");
        press(&mut m, KeyCode::Esc);
        feed_body(&mut m, ResponseBody::Ti(Box::new(plain_try(2, "running"))));
        m.outbox.clear();
        ch(&mut m, 'L');
        assert!(load_tries_sent(&m), "try 2 is newer than the loaded tries");
    }

    #[test]
    fn an_answer_for_another_try_is_ignored() {
        let mut m = opened("a\nb\n");
        apply(
            &mut m,
            Response {
                instance: 0,
                body: ResponseBody::Log {
                    key: key(),
                    try_number: 2,
                    text: "other\n".into(),
                },
            },
        );
        assert_eq!(m.log.lines, vec!["a", "b"]);
    }

    fn set_state(m: &mut Model, state: TiState) {
        if matches!(m.nav.base(), Screen::TaskLog { .. }) {
            m.log.ti_state = Some(state);
        }
    }

    #[test]
    fn follow_asks_every_two_seconds_while_running() {
        let mut m = opened("a\nb\n");
        set_state(&mut m, TiState::Running);
        m.tick();
        assert_eq!(log_requests(&m), 0, "follow is off");
        ch(&mut m, 'f');
        assert!(m.log.follow);
        m.tick();
        assert_eq!(log_requests(&m), 1);
        m.tick();
        assert_eq!(log_requests(&m), 1, "one is on its way");
        feed(&mut m, "a\nb\nc\n");
        m.now += Duration::milliseconds(1900);
        m.tick();
        assert_eq!(log_requests(&m), 1);
        m.now += Duration::milliseconds(200);
        m.tick();
        assert_eq!(log_requests(&m), 2);
        assert!(m.outbox.iter().any(|c| matches!(
            c,
            WorkerCommand::Send {
                request: Request::LoadTi(_),
                ..
            }
        )));
        ch(&mut m, 'f');
        assert!(!m.log.follow);
    }

    #[test]
    fn follow_stops_after_finish() {
        let mut m = opened("a\nb\n");
        set_state(&mut m, TiState::Running);
        ch(&mut m, 'f');
        feed(&mut m, "a\nb\nc\n");
        assert!(m.log.follow, "new lines while running");
        feed(&mut m, "a\nb\nc\n");
        assert!(m.log.follow, "still running");
        set_state(&mut m, TiState::Success);
        feed(&mut m, "a\nb\nc\nd\n");
        assert!(m.log.follow, "the finished task still wrote a line");
        feed(&mut m, "a\nb\nc\nd\n");
        assert!(!m.log.follow);
        assert_eq!(toast(&m), "The task has finished. Follow is off.");
        m.outbox.clear();
        m.now += Duration::seconds(10);
        m.tick();
        assert!(m.outbox.is_empty());
    }

    #[test]
    fn follow_keeps_waiting_for_a_task_that_has_not_started() {
        for state in [
            Some(TiState::Scheduled),
            Some(TiState::NoStatus),
            Some(TiState::UpForReschedule),
            None,
        ] {
            let mut m = opened("a\n");
            set_state(&mut m, TiState::Running);
            ch(&mut m, 'f');
            m.log.ti_state = state.clone();
            feed(&mut m, "a\n");
            feed(&mut m, "a\n");
            assert!(m.log.follow, "{state:?}");
            assert!(!toast(&m).contains("finished"), "{state:?}: {}", toast(&m));
        }
    }

    #[test]
    fn opening_a_scheduled_tasks_log_follows_it() {
        let mut m = on_cell();
        feed_body(
            &mut m,
            ResponseBody::GridTis {
                dag_id: "d".into(),
                tis: vec![crate::ui::testing::ti("plain", -1, "scheduled")],
            },
        );
        ch(&mut m, 'L');
        assert!(m.log.follow);
    }

    #[test]
    fn follow_keeps_the_place_unless_the_view_was_at_the_bottom() {
        let mut m = opened("a\nb\nc\nd\n");
        press(&mut m, KeyCode::Down);
        feed(&mut m, "a\nb\nc\nd\ne\n");
        assert_eq!(m.log.cursor, 1);
        ch(&mut m, 'G');
        feed(&mut m, "a\nb\nc\nd\ne\nf\n");
        assert_eq!(m.log.cursor, 5);
    }

    fn ctrl(m: &mut Model, c: char) -> crate::handlers::keyboard::KeyOutcome {
        handle_key(m, KeyEvent::new(KeyCode::Char(c), KeyModifiers::CONTROL))
    }

    fn type_str(m: &mut Model, text: &str) {
        for c in text.chars() {
            ch(m, c);
        }
    }

    /// Lines 39 and 101 of `FAILED` name db_helpers.py.
    fn kept(query: &str) -> Model {
        let mut m = opened(FAILED);
        ch(&mut m, '/');
        type_str(&mut m, query);
        press(&mut m, KeyCode::Enter);
        m
    }

    #[test]
    fn slash_opens_the_box_and_letters_go_into_it() {
        let mut m = opened(FAILED);
        ch(&mut m, '/');
        assert!(m.log.search.typing);
        type_str(&mut m, "q1?gjkw");
        assert_eq!(m.log.search.text, "q1?gjkw");
        assert!(matches!(m.nav.current(), Screen::TaskLog { .. }));
        assert!(m.ui.log_wrap);
        assert!(!m.ui.pending_g);
    }

    #[test]
    fn typing_jumps_to_the_first_match_below() {
        let mut m = opened(FAILED);
        m.log.cursor = 50;
        ch(&mut m, '/');
        type_str(&mut m, "db_helpers");
        assert_eq!(m.log.matches, vec![39, 101]);
        assert_eq!(m.log.cursor, 101);
        assert!(m.log.top.get() <= 101);
    }

    #[test]
    fn typing_wraps_to_the_first_match_above() {
        let mut m = opened(FAILED);
        m.log.cursor = 102;
        ch(&mut m, '/');
        type_str(&mut m, "db_helpers");
        assert_eq!(m.log.cursor, 39);
    }

    #[test]
    fn no_match_puts_the_cursor_back() {
        let mut m = opened(FAILED);
        m.log.cursor = 50;
        ch(&mut m, '/');
        type_str(&mut m, "db_h");
        assert_eq!(m.log.cursor, 101);
        type_str(&mut m, "zz");
        assert!(m.log.matches.is_empty());
        assert_eq!(m.log.cursor, 50);
    }

    /// `FAILED` with lines 40 to 59 on screen and the cursor on line 50.
    fn mid_screen() -> Model {
        let mut m = opened(FAILED);
        m.log.height.set(20);
        m.log.width.set(80);
        m.log.top.set(40);
        m.log.cursor = 50;
        m
    }

    #[test]
    fn esc_after_slash_leaves_the_window_where_it_was() {
        let mut m = mid_screen();
        ch(&mut m, '/');
        press(&mut m, KeyCode::Esc);
        assert_eq!((m.log.cursor, m.log.top.get()), (50, 40));
        ch(&mut m, '/');
        type_str(&mut m, "db_h");
        assert_eq!(m.log.cursor, 101);
        press(&mut m, KeyCode::Esc);
        assert_eq!((m.log.cursor, m.log.top.get()), (50, 40));
    }

    #[test]
    fn a_key_with_no_match_leaves_the_window_where_it_was() {
        let mut m = mid_screen();
        ch(&mut m, '/');
        ch(&mut m, '~');
        assert!(m.log.matches.is_empty());
        assert_eq!((m.log.cursor, m.log.top.get()), (50, 40));
        ctrl(&mut m, 'u');
        type_str(&mut m, "db_h");
        assert_eq!(m.log.cursor, 101);
        type_str(&mut m, "zz");
        assert_eq!((m.log.cursor, m.log.top.get()), (50, 40));
    }

    #[test]
    fn enter_keeps_and_n_walks_matches_and_wraps() {
        let mut m = kept("db_helpers");
        assert!(m.log.search.is_kept());
        assert_eq!(m.log.cursor, 39);
        ch(&mut m, 'n');
        assert_eq!(m.log.cursor, 101);
        ch(&mut m, 'n');
        assert_eq!(m.log.cursor, 39);
        ch(&mut m, 'N');
        assert_eq!(m.log.cursor, 101);
        assert!(m.ui.toasts.is_empty(), "{:?}", m.ui.toasts);
    }

    #[test]
    fn esc_while_typing_restores_the_cursor_and_the_old_search() {
        let mut m = kept("db_helpers");
        press(&mut m, KeyCode::Down);
        assert_eq!(m.log.cursor, 40);
        ch(&mut m, '/');
        ctrl(&mut m, 'u');
        type_str(&mut m, "ValueError:");
        assert_eq!(m.log.cursor, 41);
        press(&mut m, KeyCode::Esc);
        assert_eq!(m.log.search.text, "db_helpers");
        assert!(m.log.search.is_kept());
        assert_eq!(m.log.matches, vec![39, 101]);
        assert_eq!(m.log.cursor, 40);
        assert!(matches!(m.nav.current(), Screen::TaskLog { .. }));
    }

    #[test]
    fn slash_after_a_kept_search_starts_a_new_one() {
        let mut m = kept("db_helpers");
        ch(&mut m, '/');
        assert_eq!(m.log.search.text, "");
        assert!(m.log.search.typing);
        assert!(m.log.matches.is_empty());
        type_str(&mut m, "ValueError:");
        assert_eq!(m.log.search.text, "ValueError:");
        press(&mut m, KeyCode::Enter);
        assert!(m.log.search.is_kept());
        assert!(m.log.lines[m.log.cursor].contains("ValueError:"));
    }

    #[test]
    fn esc_clears_a_kept_search_then_closes() {
        let mut m = kept("db_helpers");
        press(&mut m, KeyCode::Esc);
        assert!(matches!(m.nav.current(), Screen::TaskLog { .. }));
        assert_eq!(m.log.search.text, "");
        assert!(m.log.matches.is_empty());
        press(&mut m, KeyCode::Esc);
        assert!(matches!(m.nav.current(), Screen::DagDetails { .. }));
    }

    #[test]
    fn q_closes_with_a_kept_search() {
        let mut m = kept("db_helpers");
        ch(&mut m, 'q');
        assert!(matches!(m.nav.current(), Screen::DagDetails { .. }));
        assert_eq!(m.log.search.text, "");
        assert!(m.log.matches.is_empty());
    }

    #[test]
    fn ctrl_u_clears_the_box_but_pages_outside_it() {
        let mut m = opened(FAILED);
        m.log.shown.set(11);
        m.log.cursor = 50;
        ch(&mut m, '/');
        type_str(&mut m, "db");
        assert_eq!(m.log.cursor, 101);
        ctrl(&mut m, 'u');
        assert!(m.log.search.typing);
        assert_eq!(m.log.search.text, "");
        assert_eq!(m.log.cursor, 50);
        press(&mut m, KeyCode::Enter);
        ctrl(&mut m, 'u');
        assert_eq!(m.log.cursor, 45);
    }

    #[test]
    fn ctrl_c_quits_while_typing() {
        let mut m = opened(FAILED);
        ch(&mut m, '/');
        assert_eq!(
            ctrl(&mut m, 'c'),
            crate::handlers::keyboard::KeyOutcome::Quit
        );
    }

    #[test]
    fn new_text_refreshes_matches() {
        let mut m = opened("h\nr\nkey one\nb\nkey two\nc\nkey three\nend\n");
        ch(&mut m, '/');
        type_str(&mut m, "key");
        press(&mut m, KeyCode::Enter);
        ch(&mut m, 'N');
        assert_eq!(m.log.matches.len(), 3);
        assert_eq!(m.log.cursor, 6);
        feed(&mut m, "h\nr\nb\nkey one\nend\n");
        ch(&mut m, 'n');
        assert_eq!(m.log.matches, vec![3]);
        assert_eq!(m.log.cursor, 3);
    }

    #[test]
    fn another_try_keeps_the_search() {
        let mut m = on_cell();
        let state = m.instances[0].details.get_mut("d").unwrap();
        state.tries.insert(
            TiId {
                run_id: "r1".into(),
                task_id: "plain".into(),
                map_index: -1,
            },
            vec![plain_try(1, "failed"), plain_try(2, "failed")],
        );
        m.ui.try_pick = Some(1);
        ch(&mut m, 'L');
        feed_try(&mut m, 1, "h\nr\nkey one\nkey two\n");
        ch(&mut m, '/');
        type_str(&mut m, "key");
        press(&mut m, KeyCode::Enter);
        assert_eq!(m.log.matches, vec![2, 3]);
        ch(&mut m, ']');
        assert!(matches!(
            m.nav.current(),
            Screen::TaskLog { try_number: 2, .. }
        ));
        assert_eq!(m.log.search.text, "key");
        assert!(m.log.matches.is_empty());
        feed_try(&mut m, 2, "h\nr\nb\nc\nkey\n");
        assert_eq!(m.log.search.text, "key");
        assert_eq!(m.log.matches, vec![4]);
    }

    #[test]
    fn enter_on_a_blank_box_leaves_no_matches() {
        let mut m = opened(FAILED);
        ch(&mut m, '/');
        type_str(&mut m, "  ");
        assert!(!m.log.matches.is_empty());
        press(&mut m, KeyCode::Enter);
        assert_eq!(m.log.search.text, "");
        assert!(m.log.matches.is_empty());
    }

    #[test]
    fn n_with_a_kept_search_and_no_matches_says_so() {
        let mut m = kept("zzz");
        m.log.cursor = 5;
        ch(&mut m, 'n');
        assert_eq!(toast(&m), "No match for \"zzz\".");
        assert_eq!(m.log.cursor, 5);
    }

    #[test]
    fn a_failed_load_keeps_the_text_and_says_why() {
        let mut m = opened("a\nb\n");
        apply(
            &mut m,
            Response {
                instance: 0,
                body: ResponseBody::Error {
                    request: crate::services::instance::RequestKey::Log(key(), 1),
                    error: ClientError::NotFound,
                },
            },
        );
        assert_eq!(m.log.lines.len(), 2);
        assert!(m.log.error.as_deref().unwrap().contains("log"));
        assert!(m.instances[0].banner.is_none());
        feed(&mut m, "a\nb\n");
        assert!(m.log.error.is_none());
    }

    const SERVED: &str = "host\n*** Could not read served logs: HTTPConnectionPool(host='h', port=8793): Max retries exceeded with url: /log/custom/plain/attempt=1.log (Caused by X)\n";

    /// The `plain` log of the first instance of `yaml`, open and running.
    fn tailing_in(yaml: &str, text: &str) -> Model {
        let mut m = crate::ui::testing::details_model_for(yaml);
        if let Screen::DagDetails { cursor, .. } = m.nav.base_mut() {
            *cursor = GridCursor::Cell { task: 0, run: 0 };
        }
        ch(&mut m, 'L');
        feed(&mut m, text);
        set_state(&mut m, TiState::Running);
        m.outbox.clear();
        m.ui.terminal_requests.clear();
        m
    }

    fn tailing(template: &str, text: &str) -> Model {
        tailing_in(
            &format!(
                "instances:\n  - name: demo\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n    tail_command: \"{template}\"\n"
            ),
            text,
        )
    }

    /// The words of the one queued tail command, and its environment.
    fn tail_request(m: &Model) -> (Vec<String>, Vec<(String, String)>) {
        match m.ui.terminal_requests.as_slice() {
            [TerminalRequest::Tail { command, env }] => {
                (shell_words::split(command).unwrap(), env.clone())
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn t_hands_the_filled_command_to_the_terminal() {
        let mut m = tailing("tail {dag_id} {run_id} {task_id} {try} {log_path}", SERVED);
        ch(&mut m, 't');
        let (args, env) = tail_request(&m);
        assert_eq!(
            args,
            vec![
                "tail",
                "d",
                "r1",
                "plain",
                "1",
                "custom/plain/attempt=1.log"
            ]
        );
        assert!(env.is_empty());
    }

    #[test]
    fn t_keeps_the_served_log_path_when_the_band_hides_its_line() {
        let text = "host\n*** Unable to read remote logs from Cloudwatch (log_group: g, log_stream: s)\n*** An error occurred (ResourceNotFoundException) when calling the GetLogEvents operation: The specified log stream does not exist.\n\n*** Could not read served logs: Max retries exceeded with url: /log/custom/plain/attempt=1.log (Caused by X)\n";
        let mut m = tailing("tail {log_path}", text);
        ch(&mut m, 't');
        assert_eq!(
            tail_request(&m).0,
            vec!["tail", "custom/plain/attempt=1.log"]
        );
    }

    #[test]
    fn t_falls_back_to_airflows_log_path() {
        let mut m = tailing("tail {log_path}", "host\n");
        ch(&mut m, 't');
        assert_eq!(
            tail_request(&m).0,
            vec!["tail", "dag_id=d/run_id=r1/task_id=plain/attempt=1.log"]
        );
    }

    #[test]
    fn t_passes_aws_profile_to_the_command() {
        let yaml = "instances:\n  - name: demo\n    kind: mwaa\n    environment: e\n    region: us-east-1\n    aws_profile: work\n    tail_command: \"aws logs tail {log_path}\"\n";
        let mut m = tailing_in(yaml, SERVED);
        ch(&mut m, 't');
        assert_eq!(
            tail_request(&m).1,
            vec![("AWS_PROFILE".to_string(), "work".to_string())]
        );
    }

    #[test]
    fn t_without_tail_command_says_how_to_set_it() {
        let mut m = opened(SERVED);
        set_state(&mut m, TiState::Running);
        ch(&mut m, 't');
        assert_eq!(
            toast(&m),
            "To tail a running task, set tail_command for this instance."
        );
        assert!(m.ui.terminal_requests.is_empty());
    }

    #[test]
    fn t_on_a_finished_task_says_only_running_tasks() {
        let mut m = tailing("tail {log_path}", SERVED);
        set_state(&mut m, TiState::Failed);
        ch(&mut m, 't');
        assert_eq!(toast(&m), "You can tail only a running task.");
        assert!(m.ui.terminal_requests.is_empty());
    }

    #[test]
    fn t_on_an_earlier_try_says_only_the_newest() {
        let mut m = tailing("tail {log_path}", SERVED);
        feed_body(&mut m, ResponseBody::Ti(Box::new(plain_try(2, "running"))));
        ch(&mut m, 't');
        assert_eq!(toast(&m), "You can tail only the newest try.");
        assert!(m.ui.terminal_requests.is_empty());
    }

    #[test]
    fn opening_a_running_tasks_log_follows_it() {
        let mut m = on_cell();
        feed_body(
            &mut m,
            ResponseBody::GridTis {
                dag_id: "d".into(),
                tis: vec![crate::ui::testing::ti("plain", -1, "running")],
            },
        );
        ch(&mut m, 'L');
        assert!(m.log.follow);
    }

    #[test]
    fn opening_a_finished_tasks_log_does_not_follow() {
        let mut m = on_cell();
        ch(&mut m, 'L');
        assert!(!m.log.follow);
    }

    /// The `plain` log of a running task, open, with `text` loaded.
    fn following(text: &str) -> Model {
        let mut m = on_cell();
        feed_body(
            &mut m,
            ResponseBody::GridTis {
                dag_id: "d".into(),
                tis: vec![crate::ui::testing::ti("plain", -1, "running")],
            },
        );
        ch(&mut m, 'L');
        feed(&mut m, text);
        m
    }

    #[test]
    fn a_followed_log_opens_on_its_last_line() {
        let m = following("a\nb\nc\n");
        assert_eq!(m.log.cursor, 2);
    }

    #[test]
    fn blank_lines_at_the_end_are_dropped_so_follow_lands_on_text() {
        let m = following("a\nb\n\n  \n");
        assert_eq!(m.log.lines, vec!["a", "b"]);
        assert_eq!(m.log.cursor, 1);
    }

    #[test]
    fn following_keeps_the_last_line_as_lines_arrive() {
        let mut m = following("a\nb\nc\n");
        feed(&mut m, "a\nb\nc\nd\ne\n");
        assert_eq!(m.log.cursor, 4);
    }

    #[test]
    fn moving_up_while_following_keeps_your_place_until_end() {
        let mut m = following("a\nb\nc\n");
        press(&mut m, KeyCode::Up);
        feed(&mut m, "a\nb\nc\nd\n");
        assert_eq!(m.log.cursor, 1);
        press(&mut m, KeyCode::End);
        feed(&mut m, "a\nb\nc\nd\ne\n");
        assert_eq!(m.log.cursor, 4);
    }

    #[test]
    fn turning_follow_on_moves_to_the_last_line() {
        let mut m = opened("a\nb\nc\n");
        set_state(&mut m, TiState::Running);
        assert_eq!(m.log.cursor, 0);
        ch(&mut m, 'f');
        assert!(m.log.follow);
        assert_eq!(m.log.cursor, 2);
    }

    #[test]
    fn tail_finished_reloads_the_log_and_the_task_instance() {
        use std::os::unix::process::ExitStatusExt;
        let mut m = tailing("tail {log_path}", SERVED);
        let toasts = m.ui.toasts.len();
        let ctrl_c = std::process::ExitStatus::from_raw(signal_hook::consts::SIGINT);
        tail_finished(&mut m, Ok(ctrl_c));
        assert_eq!(log_requests(&m), 1);
        assert!(m.outbox.iter().any(|c| matches!(
            c,
            WorkerCommand::Send {
                request: Request::LoadTi(_),
                ..
            }
        )));
        assert_eq!(m.ui.toasts.len(), toasts);
    }

    #[test]
    fn tail_finished_that_could_not_start_toasts() {
        let mut m = tailing("tail {log_path}", SERVED);
        tail_finished(&mut m, Err(std::io::ErrorKind::NotFound.into()));
        assert!(
            toast(&m).starts_with("Could not start sh:"),
            "{}",
            toast(&m)
        );
    }

    #[test]
    fn t_with_an_unsafe_host_name_refuses() {
        let mut m = tailing("ssh {hostname} x", SERVED);
        let mut ti = plain_try(1, "failed");
        ti.hostname = Some("-oProxyCommand=touch x".into());
        feed_body(&mut m, ResponseBody::Ti(Box::new(ti)));
        set_state(&mut m, TiState::Running);
        ch(&mut m, 't');
        assert_eq!(
            toast(&m),
            "This task's {hostname} looks unsafe, so tail_command won't run."
        );
        assert!(m.ui.terminal_requests.is_empty());
    }

    #[test]
    fn t_uses_the_task_instance_follow_fetched_last() {
        use chrono::TimeZone;
        // The grid still has the task from before it started; follow has since
        // fetched it running, with a start time and a host.
        let mut m = tailing("tail {start} {hostname}", SERVED);
        let mut ti = plain_try(1, "running");
        ti.start_date = Some(
            chrono::Utc
                .with_ymd_and_hms(2026, 12, 1, 20, 30, 5)
                .unwrap(),
        );
        ti.hostname = Some("ip-10-0-0-1".into());
        feed_body(&mut m, ResponseBody::Ti(Box::new(ti)));
        ch(&mut m, 't');
        assert_eq!(
            tail_request(&m).0,
            vec!["tail", "2026-12-01T20:30:05Z", "ip-10-0-0-1"],
            "{}",
            toast(&m)
        );
    }

    #[test]
    fn a_try_that_has_not_happened_is_not_counted() {
        let mut m = opened("a\n");
        feed_body(
            &mut m,
            ResponseBody::Tries {
                key: key(),
                tries: vec![plain_try(0, "queued")],
            },
        );
        feed_body(&mut m, ResponseBody::Ti(Box::new(plain_try(1, "running"))));
        assert_eq!(m.log_tries(&key()), vec![1]);
        ch(&mut m, '[');
        assert_eq!(toast(&m), "No earlier try.");
    }

    #[test]
    fn t_with_a_missing_host_name_names_it() {
        let mut m = tailing("ssh {hostname} x", SERVED);
        ch(&mut m, 't');
        assert_eq!(
            toast(&m),
            "Airflow hasn't given this task's {hostname} yet, so tail_command can't run."
        );
        assert!(m.ui.terminal_requests.is_empty());
    }
}
