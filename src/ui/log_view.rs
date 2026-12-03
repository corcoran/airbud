//! The task log: one line cursor over the text, errors in red, file references underlined.

use std::ops::Range;

use ratatui::{
    Frame,
    layout::{Alignment, Constraint, Layout, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::Paragraph,
};

use crate::logic::format::short_duration;
use crate::logic::log_search::{count_label, find_in_line, slide_start};
use crate::logic::runs::run_time;
use crate::logic::traceback::HEADER_LINES;
use crate::logic::wrap::{INDENT, line_rows, window_top, wrap_line};
use crate::model::log::writes_log;
use crate::model::{LogState, Model, Screen, TiId};
use crate::ui::frame::fit_spans;
use crate::ui::{search_box, theme};

pub fn render(f: &mut Frame, area: Rect, model: &Model) {
    if !matches!(model.nav.base(), Screen::TaskLog { .. }) {
        return;
    }
    let area = crate::ui::frame::pad(area);
    let [body, rule_below, hint] = Layout::vertical([
        Constraint::Min(0),
        Constraint::Length(1),
        Constraint::Length(1),
    ])
    .areas(area);
    let width = usize::from(area.width);
    let line = "─".repeat(width);

    f.render_widget(
        Paragraph::new(Line::styled(line, theme::BORDER)),
        rule_below,
    );

    let body = match notice(model) {
        Some(notice) if body.height > 3 => {
            let then_rows = u16::from(notice.then.is_some());
            let [top, then, _blank, rest] = Layout::vertical([
                Constraint::Length(1),
                Constraint::Length(then_rows),
                Constraint::Length(1),
                Constraint::Min(0),
            ])
            .areas(body);
            let band = Span::styled(format!(" {} ", notice.text), notice.style);
            f.render_widget(Paragraph::new(fit_spans(vec![band], width)), top);
            if let Some(next) = notice.then {
                let line = fit_spans(vec![Span::raw(next)], width);
                f.render_widget(Paragraph::new(line), then);
            }
            rest
        }
        _ => body,
    };

    let log = &model.log;
    let rows = usize::from(body.height);
    let wrap = model.ui.log_wrap;
    log.height.set(rows);
    log.width.set(width);
    let mut started = 0;
    let shown: Vec<Line<'static>> = if !log.loaded {
        vec![Line::styled(
            log.error
                .clone()
                .unwrap_or_else(|| "Loading the log…".into()),
            theme::SECONDARY,
        )]
    } else if log.lines.is_empty() {
        vec![Line::styled("The log is empty.", theme::SECONDARY)]
    } else {
        let top = window_top(
            log.top.get(),
            log.cursor,
            log.lines.len(),
            rows.max(1),
            &|i| line_rows(&log.lines[i], width, wrap),
        );
        log.top.set(top);
        let mut out = Vec::new();
        for i in top..log.lines.len() {
            if out.len() >= rows {
                break;
            }
            out.extend(screen_rows(log, i, width, wrap, rows - out.len()));
            started += 1;
        }
        out
    };
    log.shown.set(started);
    f.render_widget(Paragraph::new(shown), body);

    let search = &log.search;
    let at = if search.text.is_empty() {
        (log.loaded && !log.lines.is_empty())
            .then(|| format!("line {} of {}", log.cursor + 1, log.lines.len()))
    } else {
        log.loaded.then(|| count_label(&log.matches, log.cursor))
    };
    let room = width.saturating_sub(at.as_ref().map_or(0, |a| a.chars().count() + 2));
    let left = match (&log.error, log.loaded) {
        _ if search.typing => search_box::line(search, room),
        (Some(error), true) => fit_spans(vec![Span::styled(error.clone(), theme::WARNING)], room),
        _ if search.is_kept() => search_box::line(search, room),
        _ => fit_spans(vec![Span::styled(hint_text(model), theme::SECONDARY)], room),
    };
    f.render_widget(Paragraph::new(left), hint);
    if let Some(at) = at {
        f.render_widget(
            Paragraph::new(Line::styled(at, theme::SECONDARY)).alignment(Alignment::Right),
            hint,
        );
    }
}

pub fn title(model: &Model, key: &crate::airflow::client::TiKey, try_number: u32) -> Line<'static> {
    let state = model.details(&key.dag_id);
    let run = state
        .and_then(|d| d.runs.iter().find(|r| r.dag_run_id == key.run_id))
        .and_then(run_time)
        .map_or_else(
            || key.run_id.clone(),
            |at| {
                at.with_timezone(&model.tz)
                    .format("%m-%d %H:%M")
                    .to_string()
            },
        );
    let tries = model
        .log_try_count(key)
        .map_or(String::new(), |n| format!(" of {n}"));
    let task = match key.map_index {
        Some(i) => format!("{}[{i}]", key.task_id),
        None => key.task_id.clone(),
    };
    Line::from(vec![
        Span::raw(format!(
            "{} ▸ {} ▸ {run} ▸ ",
            crate::ui::frame::crumb(model),
            key.dag_id
        )),
        Span::styled(task, Style::new().fg(Color::Blue)),
        Span::raw(format!(" ▸ try {try_number}{tries}")),
    ])
}

/// The state of the task instance, with how long it took when it is over, and follow.
pub fn status_line(model: &Model, key: &crate::airflow::client::TiKey) -> Option<Line<'static>> {
    let text = status(model, key);
    (!text.is_empty()).then(|| Line::styled(text.trim_end().to_string(), theme::SECONDARY))
}

fn status(model: &Model, key: &crate::airflow::client::TiKey) -> String {
    let mut parts = Vec::new();
    let known = model
        .details(&key.dag_id)
        .and_then(|d| d.known_ti(&TiId::of(key)));
    let state = model.log.ti_state.as_ref().or(known.map(|t| &t.state));
    if let Some(name) = state.and_then(|s| s.as_str()) {
        let took = known
            .filter(|_| state.is_some_and(|s| !writes_log(s)))
            .and_then(|t| t.duration)
            .map(|secs| format!(" after {}", short_duration(secs)));
        parts.push(format!("{name}{}", took.unwrap_or_default()));
    }
    if model.log.follow {
        parts.push("following".into());
    }
    if parts.is_empty() {
        String::new()
    } else {
        format!("{} ", parts.join(" · "))
    }
}

/// What the band above the log says when Airflow could not read it from CloudWatch.
struct Notice {
    text: String,
    style: Style,
    /// A plain line under the band: what happens next.
    then: Option<&'static str>,
}

/// The band above the log when Airflow could not read it from CloudWatch.
/// Airflow's own lines under it give the detail.
fn notice(model: &Model) -> Option<Notice> {
    use crate::airflow::types::TiState;
    use crate::logic::traceback::CloudWatchError;
    let log = &model.log;
    if !log.loaded {
        return None;
    }
    match log.cloudwatch.as_ref()? {
        CloudWatchError::NoStream => {
            let (text, then) = match log.ti_state {
                Some(TiState::Running | TiState::Deferred) => (
                    "This task hasn't written its log yet.",
                    Some("The log shows here once it does."),
                ),
                Some(
                    TiState::Success
                    | TiState::Failed
                    | TiState::UpstreamFailed
                    | TiState::Skipped
                    | TiState::Removed,
                ) => ("CloudWatch has no log for this task.", None),
                _ => (
                    "This task hasn't started, so it has no log yet.",
                    Some("The log shows here once the task starts."),
                ),
            };
            Some(Notice {
                text: text.to_string(),
                style: theme::NOTICE_INFO,
                then,
            })
        }
        CloudWatchError::Failed(code) => {
            let text = match code {
                Some(code) => format!("Airflow couldn't read this log from CloudWatch: {code}."),
                None => "Airflow couldn't read this log from CloudWatch.".to_string(),
            };
            Some(Notice {
                text,
                style: theme::NOTICE_WARNING,
                then: None,
            })
        }
    }
}

/// What Enter does on the cursor line, else why a running task's log is not live.
fn hint_text(model: &Model) -> String {
    let file = map_hint(model);
    if !file.is_empty() {
        return file;
    }
    let running = model.log.ti_state.as_ref().is_some_and(writes_log);
    if !(running && model.log.live_log_unreachable) {
        return String::new();
    }
    let tail = model
        .selected_instance()
        .is_some_and(|i| i.tail_command.is_some());
    let then = if tail {
        "Press t to tail it here."
    } else if model.log.follow {
        "The log shows here once Airflow can read it."
    } else {
        "Press f to show the log once Airflow can read it."
    };
    format!("Airflow cannot read the live log yet. {then}")
}

/// What Enter does on the cursor line. Blank when the line holds no file.
fn map_hint(model: &Model) -> String {
    let log = &model.log;
    let Some((r, local)) = log.refs_on(log.cursor).next() else {
        return String::new();
    };
    let name = r.path.rsplit('/').next().unwrap_or(&r.path);
    let has_source = model
        .selected_instance()
        .is_some_and(|i| i.source.is_some());
    match local {
        Some(path) => format!("⏎ open {}:{}", shown_path(model, path), r.lineno),
        None if has_source => format!("{name} has no local copy"),
        None => format!("Set source.dags to open {name}"),
    }
}

/// `path` under the configured DAGs folder, or in full when it is elsewhere.
fn shown_path(model: &Model, path: &std::path::Path) -> String {
    let dags = model
        .selected_instance()
        .and_then(|i| i.source.as_ref())
        .map(|s| s.dags.as_path());
    dags.and_then(|d| path.strip_prefix(d).ok())
        .unwrap_or(path)
        .display()
        .to_string()
}

fn line_style(log: &LogState, index: usize) -> Style {
    if index < HEADER_LINES {
        theme::SECONDARY
    } else if log.scan.errors.binary_search(&index).is_ok() {
        Style::new().fg(Color::Red)
    } else if log.lines[index].contains(" WARNING ") {
        theme::WARNING
    } else {
        Style::new()
    }
}

/// The first `room` screen rows of one log line. Wrapped, continuation rows start with
/// `INDENT` spaces. Cut, the line is one row with `…` where text was lost. The cursor
/// line, cut, starts at its first match when that would be past the edge. The line's
/// style, underlines, matches and cursor reversal apply to every row.
fn screen_rows(
    log: &LogState,
    index: usize,
    width: usize,
    wrap: bool,
    room: usize,
) -> Vec<Line<'static>> {
    let line = &log.lines[index];
    let base = line_style(log, index);
    let matched = find_in_line(line, &log.search.text);
    if wrap && width > 0 {
        let chars: Vec<char> = line.chars().collect();
        return wrap_line(line, width)
            .into_iter()
            .take(room)
            .enumerate()
            .map(|(n, range)| {
                let indent = if n == 0 { 0 } else { INDENT.min(width) };
                let row = &chars[range.clone()];
                segment(log, index, base, row, range.start, indent, width, &matched)
            })
            .collect();
    }
    let slide = match matched.first() {
        Some(first) if index == log.cursor => slide_start(line.chars().count(), first, width),
        _ => 0,
    };
    // A slid row's leading `…` stands for the char before `slide`
    let (mut chars, start): (Vec<char>, usize) = if slide > 0 {
        let rest = std::iter::once('…').chain(line.chars().skip(slide));
        (rest.take(width + 1).collect(), slide - 1)
    } else {
        (line.chars().take(width + 1).collect(), 0)
    };
    if chars.len() > width {
        chars.truncate(width.saturating_sub(1));
        chars.push('…');
    }
    vec![segment(log, index, base, &chars, start, 0, width, &matched)]
}

/// One row in the line's `base` style: `indent` spaces, then `chars`, which begin at
/// char `start` of the line. `matched` holds the char ranges of the whole line's matches.
#[allow(clippy::too_many_arguments)]
fn segment(
    log: &LogState,
    index: usize,
    base: Style,
    chars: &[char],
    start: usize,
    indent: usize,
    width: usize,
    matched: &[Range<usize>],
) -> Line<'static> {
    let end = start + chars.len();
    let in_row = |r: &Range<usize>| {
        let r = r.start.max(start)..r.end.min(end);
        (r.start < r.end).then(|| r.start - start..r.end - start)
    };
    let cursor = index == log.cursor;
    let plain = if cursor {
        base.add_modifier(Modifier::REVERSED)
    } else {
        base
    };
    let mut styles = vec![plain; chars.len()];
    let underlined = log
        .refs_on(index)
        .filter(|(_, local)| local.is_some())
        .filter_map(|(r, _)| in_row(&r.span));
    for range in underlined {
        for style in &mut styles[range] {
            *style = style.add_modifier(Modifier::UNDERLINED);
        }
    }
    let lit = if cursor {
        theme::CURRENT_MATCH
    } else {
        theme::MATCH
    };
    for range in matched.iter().filter_map(in_row) {
        for style in &mut styles[range] {
            *style = style.patch(lit).remove_modifier(Modifier::REVERSED);
        }
    }
    let mut spans = Vec::new();
    if indent > 0 {
        spans.push(Span::styled(" ".repeat(indent), plain));
    }
    let mut at = 0;
    while at < chars.len() {
        let style = styles[at];
        let run = styles[at..].iter().take_while(|s| **s == style).count();
        spans.push(Span::styled(text(&chars[at..at + run]), style));
        at += run;
    }
    if cursor {
        spans.push(Span::styled(
            " ".repeat(width.saturating_sub(indent + chars.len())),
            Style::new().add_modifier(Modifier::REVERSED),
        ));
    }
    Line::from(spans)
}

fn text(chars: &[char]) -> String {
    chars.iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handlers::keyboard::handle_key;
    use crate::handlers::responses::apply;
    use crate::model::GridCursor;
    use crate::services::instance::{Response, ResponseBody};
    use crate::ui::testing::{details_model, render_to_buffer, render_to_string};
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
    use ratatui::style::Modifier;

    const TRACE: &str = "host\n*** Reading remote log from Cloudwatch\n[t] {x.py:1} INFO - start\n[t] {x.py:2} ERROR - Task failed\nTraceback (most recent call last):\n  File \"/opt/airflow/dags/a.py\", line 42, in f\n    x()\n  File \"/usr/lib/other.py\", line 7, in g\nValueError: no\n";

    fn opened(text: &str) -> Model {
        reopen(details_model(), text)
    }

    fn reopen(mut m: Model, text: &str) -> Model {
        if let Screen::DagDetails { cursor, .. } = m.nav.base_mut() {
            *cursor = GridCursor::Cell { task: 0, run: 0 };
        }
        handle_key(
            &mut m,
            KeyEvent::new(KeyCode::Char('L'), KeyModifiers::NONE),
        );
        let key = match m.nav.base() {
            Screen::TaskLog { key, .. } => key.clone(),
            other => panic!("{other:?}"),
        };
        apply(
            &mut m,
            Response {
                instance: 0,
                body: ResponseBody::Log {
                    key,
                    try_number: 1,
                    text: text.into(),
                },
            },
        );
        m
    }

    fn draw(m: &Model, w: u16, h: u16) -> String {
        render_to_string(w, h, |f| render(f, f.area(), m))
    }

    fn full(m: &Model, w: u16, h: u16) -> String {
        render_to_string(w, h, |f| crate::ui::render(f, m))
    }

    #[test]
    fn shows_where_you_are_the_text_and_the_hint() {
        let m = opened(TRACE);
        let out = full(&m, 100, 24);
        assert!(
            out.contains("┌ DAGs ▸ d ▸ 11-27 06:00 ▸ plain ▸ try 1 of 1 "),
            "{out}"
        );
        assert!(out.contains("host"), "{out}");
        assert!(
            out.contains("*** Reading remote log from Cloudwatch"),
            "{out}"
        );
        assert!(out.contains("ValueError: no"), "{out}");
        assert!(out.contains("failed"), "{out}");
        let hint = out.lines().find(|l| l.contains("line 1 of 9")).unwrap();
        assert_eq!(hint.trim_matches(['│', ' ']), "line 1 of 9", "{out}");
    }

    const NAMED: &str = "host\n*** Reading remote log\n[t] {a.py:3} ERROR - boom\n[t] {x.py:1} INFO - start\nTraceback (most recent call last):\n  File \"/opt/airflow/dags/a.py\", line 42, in f\nValueError: no\n";

    fn hint_on(m: &mut Model, line: usize) -> String {
        m.log.cursor = line;
        let out = draw(m, 120, 12);
        out.lines().last().unwrap().trim().to_string()
    }

    fn with_source(mut m: Model, dags: &std::path::Path) -> Model {
        m.instances[0].source = Some(crate::config::SourceConfig {
            dags: dags.to_path_buf(),
            remote_dags: Some("/opt/airflow/dags".into()),
            paths: vec![],
        });
        m.instances[0].remote_dags = Some("/opt/airflow/dags".into());
        m
    }

    #[test]
    fn the_hint_says_which_file_a_name_only_line_opens() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a.py"), "x").unwrap();
        let mut m = reopen(with_source(details_model(), dir.path()), NAMED);
        let hint = hint_on(&mut m, 2);
        assert!(hint.starts_with("⏎ open a.py:3  "), "{hint}");
    }

    #[test]
    fn the_hint_says_only_that_a_named_file_has_no_local_copy() {
        let dir = tempfile::tempdir().unwrap();
        let mut m = reopen(with_source(details_model(), dir.path()), NAMED);
        let hint = hint_on(&mut m, 2);
        assert!(hint.starts_with("a.py has no local copy  "), "{hint}");
        assert!(
            !hint.contains("its path") && !hint.contains("/opt/"),
            "{hint}"
        );
    }

    #[test]
    fn without_a_source_the_hint_on_a_file_line_says_how_to_open_it() {
        let mut m = opened(NAMED);
        let hint = hint_on(&mut m, 2);
        assert!(hint.starts_with("Set source.dags to open a.py  "), "{hint}");
        let hint = hint_on(&mut m, 5);
        assert!(hint.starts_with("Set source.dags to open a.py  "), "{hint}");
    }

    #[test]
    fn the_hint_is_blank_on_a_line_with_no_file_to_open() {
        let dir = tempfile::tempdir().unwrap();
        let mut m = reopen(with_source(details_model(), dir.path()), NAMED);
        for line in [0, 3, 4, 6] {
            let hint = hint_on(&mut m, line);
            assert!(hint.starts_with("line "), "line {line}: {hint}");
        }
    }

    #[test]
    fn on_a_traceback_line_the_hint_says_which_file_opens() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("b.py"), "x").unwrap();
        let text = "host\n*** Reading remote log\n[t] {x.py:1} ERROR - in File \"/opt/airflow/dags/b.py\", line 4\n";
        let mut m = reopen(with_source(details_model(), dir.path()), text);
        let hint = hint_on(&mut m, 2);
        assert!(hint.starts_with("⏎ open b.py:4  "), "{hint}");
    }

    #[test]
    fn the_title_names_the_run_by_its_scheduled_time() {
        let mut m = opened(TRACE);
        let state = m.instances[0].details.get_mut("d").unwrap();
        state.runs[0].logical_date = Some("2026-11-26T06:00:00Z".parse().unwrap());
        state.runs[0].data_interval_end = Some("2026-11-27T06:00:00Z".parse().unwrap());
        let out = full(&m, 100, 24);
        assert!(out.contains("┌ DAGs ▸ d ▸ 11-27 06:00 ▸ plain"), "{out}");
    }

    #[test]
    fn errors_are_red_and_the_header_lines_are_not() {
        let m = opened(TRACE);
        let buf = render_to_buffer(100, 14, |f| render(f, f.area(), &m));
        let at = |row: u16| buf[(2, row)].fg;
        assert_eq!(at(3), Color::Red, "the ERROR line");
        assert_eq!(at(8), Color::Red, "the exception line");
        assert_ne!(at(2), Color::Red, "an INFO line");
        assert_eq!(at(1), theme::GRAY, "the remote log line");
    }

    #[test]
    fn only_file_refs_with_a_local_file_are_underlined() {
        let mut m = opened(TRACE);
        m.log.local[0] = Some("/x/a.py".into());
        let buf = render_to_buffer(100, 14, |f| render(f, f.area(), &m));
        let underlined =
            |row: u16, col: u16| buf[(col, row)].modifier.contains(Modifier::UNDERLINED);
        let first = m.log.scan.file_refs[0].span.clone();
        assert!(underlined(5, first.start as u16 + 1));
        assert!(underlined(5, first.end as u16));
        assert!(!underlined(5, first.start as u16));
        assert!(!underlined(5, first.end as u16 + 1));
        assert!(!underlined(
            7,
            m.log.scan.file_refs[1].span.start as u16 + 1
        ));
    }

    #[test]
    fn the_cursor_line_is_reversed_across_the_row() {
        let mut m = opened(TRACE);
        m.log.cursor = 2;
        let buf = render_to_buffer(60, 14, |f| render(f, f.area(), &m));
        assert!(buf[(1, 2)].modifier.contains(Modifier::REVERSED));
        assert!(buf[(58, 2)].modifier.contains(Modifier::REVERSED));
        assert!(!buf[(1, 3)].modifier.contains(Modifier::REVERSED));
    }

    #[test]
    fn long_lines_are_cut_with_an_ellipsis() {
        let mut m = opened(&format!("h\nr\n{}\n", "x".repeat(300)));
        m.ui.log_wrap = false;
        let out = draw(&m, 40, 10);
        let row = out.lines().nth(2).unwrap();
        assert_eq!(row.chars().count(), 39);
        assert!(row.ends_with('…'), "{row}");
    }

    const LONG: &str =
        "[t] {x.py:2} ERROR - Task failed but this line keeps going and going past the edge";

    fn with_long() -> Model {
        opened(&format!("host\nr\n{LONG}\nafter\n"))
    }

    #[test]
    fn long_lines_wrap_with_an_indent_by_default() {
        let m = with_long();
        let out = draw(&m, 40, 14);
        let rows: Vec<&str> = out.lines().collect();
        let at = rows
            .iter()
            .position(|l| l.contains("[t] {x.py:2} ERROR - Task failed"))
            .unwrap_or_else(|| panic!("{out}"));
        assert!(rows[at + 1].starts_with("  "), "{out}");
        assert!(rows[at + 1].trim().len() > 5, "{out}");
        assert!(out.contains("the edge"), "{out}");
        assert!(!rows[..=at + 2].iter().any(|l| l.contains('…')), "{out}");
    }

    #[test]
    fn w_off_cuts_lines_with_an_ellipsis() {
        let mut m = with_long();
        m.ui.log_wrap = false;
        let out = draw(&m, 40, 14);
        let rows: Vec<&str> = out.lines().collect();
        let at = rows
            .iter()
            .position(|l| l.contains("[t] {x.py:2} ERROR"))
            .unwrap_or_else(|| panic!("{out}"));
        assert!(rows[at].trim_end().ends_with('…'), "{out}");
        assert!(rows[at + 1].trim().starts_with("after"), "{out}");
    }

    #[test]
    fn every_row_of_the_cursor_line_is_reversed() {
        let mut m = with_long();
        m.log.cursor = 2;
        let buf = render_to_buffer(40, 14, |f| render(f, f.area(), &m));
        let reversed = |row: u16| buf[(1, row)].modifier.contains(Modifier::REVERSED);
        assert!(reversed(2) && reversed(3) && reversed(4), "rows 2 to 4");
        assert!(
            buf[(1, 3)].modifier.contains(Modifier::REVERSED),
            "the indent"
        );
        assert!(!reversed(1));
        assert!(!reversed(5));
    }

    #[test]
    fn a_space_after_a_hard_break_does_not_start_the_next_row() {
        let mut m = opened(&format!("h\nr\n{} ab\n", "x".repeat(38)));
        m.log.cursor = 2;
        let out = draw(&m, 40, 10);
        let rows: Vec<&str> = out.lines().collect();
        assert_eq!(rows[2], format!(" {}", "x".repeat(38)), "{out}");
        assert_eq!(rows[3], "   ab", "{out}");
    }

    #[test]
    fn errors_are_red_on_every_row() {
        let m = with_long();
        let buf = render_to_buffer(40, 14, |f| render(f, f.area(), &m));
        assert_eq!(buf[(2, 2)].fg, Color::Red);
        assert_eq!(buf[(4, 3)].fg, Color::Red, "the continuation row");
    }

    #[test]
    fn the_window_follows_the_cursor() {
        let text: String = (0..100).map(|i| format!("line {i}\n")).collect();
        let mut m = opened(&text);
        let out = draw(&m, 60, 12);
        assert!(out.contains("line 0") && !out.contains("line 20"), "{out}");
        m.log.cursor = 50;
        let out = draw(&m, 60, 12);
        assert!(out.contains("line 50"), "{out}");
        assert!(!out.contains("line 0\n"), "{out}");
        m.log.cursor = 49;
        let out = draw(&m, 60, 12);
        assert!(out.contains("line 49") && out.contains("line 50"), "{out}");
    }

    #[test]
    fn a_huge_log_draws_only_what_is_on_screen() {
        let text: String = (0..200_000).map(|i| format!("line {i}\n")).collect();
        let mut m = opened(&text);
        m.log.cursor = 150_000;
        let started = std::time::Instant::now();
        let out = draw(&m, 80, 20);
        assert!(out.contains("line 150000"), "{out}");
        assert!(started.elapsed().as_millis() < 500);
    }

    #[test]
    fn a_huge_line_draws_its_first_rows_quickly() {
        let mut line: String = ('a'..='z').cycle().take(300_000).collect();
        line.push_str(" WARNING end");
        let mut m = opened(&format!("h\nr\n{line}\nafter\n"));
        type_keys(&mut m, "/xyz");
        enter(&mut m);
        assert_eq!(m.log.cursor, 2);
        let started = std::time::Instant::now();
        let buf = render_to_buffer(80, 24, |f| render(f, f.area(), &m));
        let elapsed = started.elapsed();
        let row = |y: u16| (1..79).map(|x| buf[(x, y)].symbol()).collect::<String>();
        assert_eq!(row(0), line[..78]);
        for y in 1..22 {
            let from = 78 + (usize::from(y) - 1) * 76;
            assert_eq!(row(y), format!("  {}", &line[from..from + 76]), "row {y}");
        }
        assert_eq!(buf[(1, 21)].fg, Color::Yellow, "the warning style");
        assert_eq!(buf[(24, 0)].bg, Color::Cyan, "the first match");
        assert_ne!(buf[(23, 0)].bg, Color::Cyan);
        assert!(elapsed < std::time::Duration::from_secs(3), "{elapsed:?}");
    }

    #[test]
    fn says_so_while_loading_and_when_the_log_fails() {
        let mut m = opened(TRACE);
        m.log.clear_text();
        assert!(draw(&m, 80, 10).contains("Loading the log…"));
        m.log.error = Some("Couldn't load the log: Airflow does not have that.".into());
        assert!(draw(&m, 80, 10).contains("Airflow does not have that"));
    }

    const UNREACHABLE: &str = "ip-10-0-0-1.ec2.internal\n*** Could not read served logs: HTTPConnectionPool(host='ip-10-0-0-1', port=8793): Max retries exceeded\n";

    fn running(text: &str) -> Model {
        let mut m = opened(text);
        m.log.ti_state = Some(crate::airflow::types::TiState::Running);
        m
    }

    fn bottom_line(m: &Model) -> String {
        let out = draw(m, 120, 12);
        out.lines().last().unwrap().trim().to_string()
    }

    #[test]
    fn a_live_log_out_of_reach_says_f_shows_it_once_airflow_can() {
        let m = running(UNREACHABLE);
        let line = bottom_line(&m);
        assert!(
            line.starts_with(
                "Airflow cannot read the live log yet. Press f to show the log once Airflow can read it. "
            ),
            "{line}"
        );
    }

    #[test]
    fn a_live_log_out_of_reach_while_following_says_it_shows_once_airflow_can() {
        let mut m = running(UNREACHABLE);
        m.log.follow = true;
        let line = bottom_line(&m);
        assert!(
            line.starts_with("Airflow cannot read the live log yet. The log shows here once Airflow can read it. "),
            "{line}"
        );
    }

    #[test]
    fn a_live_log_out_of_reach_with_tail_command_says_t() {
        let yaml = "instances:\n  - name: demo\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n    tail_command: \"tail {log_path}\"\n";
        let mut m = reopen(crate::ui::testing::details_model_for(yaml), UNREACHABLE);
        m.log.ti_state = Some(crate::airflow::types::TiState::Running);
        let line = bottom_line(&m);
        assert!(
            line.starts_with("Airflow cannot read the live log yet. Press t to tail it here. "),
            "{line}"
        );
    }

    const NO_STREAM: &str = "ip-10-0-0-1.ec2.internal\n*** Unable to read remote logs from Cloudwatch (log_group: g, log_stream: s)\n*** An error occurred (ResourceNotFoundException) when calling the GetLogEvents operation: The specified log stream does not exist.\n";

    const THROTTLED: &str = "ip-10-0-0-1.ec2.internal\n*** Unable to read remote logs from Cloudwatch (log_group: g, log_stream: s)\n*** An error occurred (ThrottlingException) when calling the GetLogEvents operation: Rate exceeded\n\n*** Could not read served logs: timed out\n";

    /// The first two rows of the log area, trimmed.
    fn top_rows(m: &Model) -> (String, String) {
        let out = draw(m, 120, 12);
        let mut rows = out.lines().map(|l| l.trim().to_string());
        (rows.next().unwrap(), rows.next().unwrap())
    }

    #[test]
    fn a_task_that_has_not_started_says_so_above_the_log() {
        let mut m = opened(NO_STREAM);
        m.log.ti_state = Some(crate::airflow::types::TiState::Queued);
        assert_eq!(
            top_rows(&m),
            (
                "This task hasn't started, so it has no log yet.".into(),
                "The log shows here once the task starts.".into()
            )
        );
        let buf = render_to_buffer(120, 12, |f| render(f, f.area(), &m));
        let start = &buf[(1, 0)];
        assert_eq!((start.fg, start.bg), (Color::Black, Color::Cyan));
        assert!(start.modifier.contains(Modifier::BOLD));
        assert_eq!(
            buf[(1, 1)].bg,
            Color::Reset,
            "the line under the band is plain"
        );
        assert_eq!(draw(&m, 120, 12).lines().nth(2).unwrap().trim(), "");
    }

    #[test]
    fn a_missing_stream_hides_the_host_and_aws_lines() {
        let m = running(NO_STREAM);
        let out = draw(&m, 120, 12);
        assert!(!out.contains("ip-10-0-0-1.ec2.internal"), "{out}");
        assert!(!out.contains("ResourceNotFoundException"), "{out}");
        let fourth = out.lines().nth(3).unwrap().trim();
        assert!(
            fourth.starts_with("*** Unable to read remote logs"),
            "{out}"
        );
    }

    #[test]
    fn a_missing_stream_hides_the_served_logs_lines_but_keeps_the_hint() {
        let text = format!("{NO_STREAM}\n*** Could not read served logs: timed out\n");
        let m = running(&text);
        let out = draw(&m, 120, 12);
        assert!(!out.contains("Could not read served logs"), "{out}");
        assert!(
            bottom_line(&m).starts_with("Airflow cannot read the live log yet."),
            "{out}"
        );
    }

    #[test]
    fn a_finished_task_with_no_stream_says_cloudwatch_has_none() {
        let mut m = opened(NO_STREAM);
        m.log.ti_state = Some(crate::airflow::types::TiState::Skipped);
        assert_eq!(
            top_rows(&m),
            ("CloudWatch has no log for this task.".into(), String::new())
        );
    }

    #[test]
    fn a_running_task_with_no_stream_says_it_has_not_written_yet() {
        let m = running(NO_STREAM);
        assert_eq!(
            top_rows(&m),
            (
                "This task hasn't written its log yet.".into(),
                "The log shows here once it does.".into()
            )
        );
    }

    #[test]
    fn a_cloudwatch_failure_names_its_code_above_the_log() {
        let m = running(THROTTLED);
        assert_eq!(
            top_rows(&m),
            (
                "Airflow couldn't read this log from CloudWatch: ThrottlingException.".into(),
                String::new()
            )
        );
        let buf = render_to_buffer(120, 12, |f| render(f, f.area(), &m));
        assert_eq!(
            (buf[(1, 0)].fg, buf[(1, 0)].bg),
            (Color::Black, Color::Yellow)
        );
    }

    #[test]
    fn a_log_without_a_cloudwatch_error_has_no_notice() {
        let m = running(TRACE);
        assert_eq!(top_rows(&m).0, "host");
    }

    #[test]
    fn a_finished_task_gives_no_live_log_hint() {
        let mut m = running(UNREACHABLE);
        m.log.ti_state = Some(crate::airflow::types::TiState::Failed);
        assert_eq!(bottom_line(&m), "line 1 of 2");
    }

    #[test]
    fn a_running_task_with_a_reachable_log_gives_no_live_log_hint() {
        let m = running(TRACE);
        assert_eq!(bottom_line(&m), "line 1 of 9");
    }

    #[test]
    fn the_file_hint_wins_over_the_live_log_hint() {
        let text = format!("{UNREACHABLE}  File \"/usr/lib/other.py\", line 7, in g\n");
        let mut m = running(&text);
        m.log.cursor = 2;
        assert!(
            bottom_line(&m).starts_with("Set source.dags to open other.py"),
            "{}",
            bottom_line(&m)
        );
    }

    #[test]
    fn follow_shows_in_the_header() {
        let mut m = opened(TRACE);
        m.log.follow = true;
        assert!(full(&m, 100, 24).contains("following"));
    }

    #[test]
    fn at_80_by_24_the_hint_gives_way_to_the_line_count() {
        let long = "a_module_name_long_enough_to_need_cutting_at_eighty_columns.py";
        let text = format!(
            "host\n*** Reading remote log\n  File \"/opt/airflow/dags/{long}\", line 42, in f\n"
        );
        let mut m = opened(&text);
        m.log.cursor = 2;
        let out = full(&m, 80, 24);
        let hint = out
            .lines()
            .find(|l| l.contains("Set source.dags to open a_module"))
            .unwrap_or_else(|| panic!("{out}"));
        assert!(hint.ends_with("…  line 3 of 3 │"), "{hint}");
    }

    #[test]
    fn at_80_columns_a_long_title_gives_way_to_the_status() {
        let mut m = opened(TRACE);
        if let Screen::TaskLog { key, .. } = m.nav.base_mut() {
            key.task_id = "transform_and_load_customer_orders_daily".into();
        }
        m.log.ti_state = Some(crate::airflow::types::TiState::Running);
        m.log.follow = true;
        let out = full(&m, 80, 24);
        let top = out
            .lines()
            .find(|l| l.starts_with("┌ DAGs ▸ d ▸"))
            .unwrap_or_else(|| panic!("{out}"));
        assert!(top.ends_with(" running · following ┐"), "{top}");
        assert!(top.contains('…'), "{top}");
    }

    fn type_keys(m: &mut Model, keys: &str) {
        for c in keys.chars() {
            handle_key(m, KeyEvent::new(KeyCode::Char(c), KeyModifiers::NONE));
        }
    }

    fn enter(m: &mut Model) {
        handle_key(m, KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
    }

    fn last_row(out: &str) -> String {
        out.lines().last().unwrap_or_default().to_string()
    }

    #[test]
    fn matches_are_highlighted() {
        let mut m = opened(TRACE);
        type_keys(&mut m, "/File");
        enter(&mut m);
        assert_eq!(m.log.cursor, 5);
        let buf = render_to_buffer(100, 14, |f| render(f, f.area(), &m));
        let bg = |row: u16, col: u16| buf[(col, row)].bg;
        for (row, color) in [(5, Color::Cyan), (7, Color::Yellow)] {
            assert!((3..7).all(|col| bg(row, col) == color), "row {row}");
            assert!(bg(row, 2) != color && bg(row, 7) != color, "row {row}");
        }
        assert_eq!(buf[(3, 7)].fg, Color::Black);
        assert_ne!(bg(6, 4), Color::Yellow);
    }

    #[test]
    fn a_match_on_the_cursor_line_is_black_on_cyan() {
        let mut m = opened(TRACE);
        type_keys(&mut m, "/File");
        enter(&mut m);
        assert_eq!(m.log.cursor, 5);
        let buf = render_to_buffer(100, 14, |f| render(f, f.area(), &m));
        let lit = &buf[(3, 5)];
        assert_eq!((lit.fg, lit.bg), (Color::Black, Color::Cyan));
        assert!(!lit.modifier.contains(Modifier::REVERSED));
        assert!(buf[(2, 5)].modifier.contains(Modifier::REVERSED));
        assert!(buf[(7, 5)].modifier.contains(Modifier::REVERSED));
    }

    #[test]
    fn a_match_on_a_warning_cursor_line_does_not_blend_into_the_bar() {
        let mut m = opened("host\n*** Reading remote log\n[t] {x.py:2} WARNING - slow disk\n");
        type_keys(&mut m, "/slow");
        enter(&mut m);
        assert_eq!(m.log.cursor, 2);
        let buf = render_to_buffer(100, 14, |f| render(f, f.area(), &m));
        let bar = &buf[(2, 2)];
        assert_eq!(bar.fg, Color::Yellow);
        assert!(bar.modifier.contains(Modifier::REVERSED));
        let lit = &buf[(24, 2)];
        assert_eq!(lit.symbol(), "s");
        assert_eq!((lit.fg, lit.bg), (Color::Black, Color::Cyan));
        assert!(!lit.modifier.contains(Modifier::REVERSED));
    }

    #[test]
    fn a_match_split_across_wrapped_rows_is_highlighted_on_both() {
        let mut m = opened(&format!("h\nr\n{} needle\n", "x".repeat(33)));
        type_keys(&mut m, "/x needle");
        enter(&mut m);
        let buf = render_to_buffer(40, 10, |f| render(f, f.area(), &m));
        let lit = |row: u16, col: u16| buf[(col, row)].bg == Color::Cyan;
        assert!(lit(2, 33) && lit(2, 34), "the end of the first row");
        assert!(lit(3, 3) && lit(3, 8), "the continuation row");
        assert!(!lit(2, 32));
    }

    #[test]
    fn typing_shows_the_box_on_the_hint_line() {
        let mut m = opened(TRACE);
        type_keys(&mut m, "/fail");
        let out = draw(&m, 80, 14);
        let hint = last_row(&out);
        assert!(hint.contains("/ fail█"), "{out}");
        assert!(hint.ends_with("match 1 of 1"), "{out}");
        assert!(!out.contains("Set source.dags"), "{out}");
    }

    #[test]
    fn a_kept_search_shows_its_count() {
        let mut m = opened(TRACE);
        type_keys(&mut m, "/File");
        enter(&mut m);
        let hint = last_row(&draw(&m, 80, 14));
        assert!(hint.trim_start().starts_with("/ File "), "{hint}");
        assert!(!hint.contains('█'), "{hint}");
        assert!(hint.ends_with("match 1 of 2"), "{hint}");
        handle_key(&mut m, KeyEvent::new(KeyCode::Down, KeyModifiers::NONE));
        let hint = last_row(&draw(&m, 80, 14));
        assert!(hint.ends_with("2 matches"), "{hint}");
        assert!(!hint.contains("line "), "{hint}");
    }

    #[test]
    fn a_load_error_wins_over_a_kept_search() {
        let mut m = opened(TRACE);
        type_keys(&mut m, "/File");
        enter(&mut m);
        m.log.error = Some("Couldn't load the log.".into());
        let hint = last_row(&draw(&m, 80, 14));
        assert!(hint.contains("Couldn't load the log."), "{hint}");
        assert!(!hint.contains("/ File"), "{hint}");
        assert!(hint.ends_with("match 1 of 2"), "{hint}");
    }

    #[test]
    fn no_match_shows_on_the_right() {
        let mut m = opened(TRACE);
        type_keys(&mut m, "/zzz");
        let hint = last_row(&draw(&m, 80, 14));
        assert!(hint.ends_with("no match"), "{hint}");
    }

    #[test]
    fn a_cut_cursor_line_slides_to_show_its_match() {
        let mut m = opened(&format!(
            "h\nr\n{}needle tail\n{}\n",
            "x".repeat(60),
            "y".repeat(60)
        ));
        m.ui.log_wrap = false;
        type_keys(&mut m, "/needle");
        enter(&mut m);
        assert_eq!(m.log.cursor, 2);
        let out = draw(&m, 40, 10);
        let rows: Vec<&str> = out.lines().collect();
        let cursor = rows[2].trim_start_matches(' ');
        assert!(cursor.starts_with('…'), "{out}");
        assert!(cursor.contains("needle"), "{out}");
        assert!(rows[3].trim_start().starts_with("yyy"), "{out}");
        assert!(rows[3].trim_end().ends_with('…'), "{out}");
        let buf = render_to_buffer(40, 10, |f| render(f, f.area(), &m));
        let at = 1 + 1 + crate::logic::log_search::SLIDE_CONTEXT as u16;
        assert_eq!(buf[(at, 2)].bg, Color::Cyan, "{out}");
        assert_ne!(buf[(at - 1, 2)].bg, Color::Cyan, "{out}");
    }

    #[test]
    fn a_long_slid_line_is_cut_at_the_end_too() {
        let line = format!("{}needle{}", "x".repeat(60), "z".repeat(60));
        let mut m = opened(&format!("h\nr\n{line}\n"));
        m.ui.log_wrap = false;
        type_keys(&mut m, "/needle");
        enter(&mut m);
        let out = draw(&m, 40, 10);
        let row = out.lines().nth(2).unwrap().trim_start_matches(' ');
        assert!(row.starts_with('…') && row.ends_with('…'), "{out}");
        assert_eq!(row.chars().count(), 38, "{out}");
    }

    #[test]
    fn renders_at_a_tiny_size_without_panic() {
        let m = opened(TRACE);
        for (w, h) in [(40, 5), (20, 3), (10, 1)] {
            draw(&m, w, h);
        }
    }
    #[test]
    fn no_text_is_dark_gray() {
        let m = opened(TRACE);
        let b = render_to_buffer(120, 30, |f| render(f, f.area(), &m));
        crate::ui::testing::assert_no_dark_gray_text(&b, "log");
    }
}
