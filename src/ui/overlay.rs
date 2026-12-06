//! Full-screen views over the details page: mapped instances, rendered
//! templates, XCom and the event log. They share one scrollable view.

use std::cell::Cell;

use ratatui::{
    Frame,
    layout::Rect,
    style::{Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Clear, Paragraph},
};

use crate::logic::details::{event_rows, json_lines, wrap};
use crate::logic::secrets::should_hide;
use crate::model::{Model, Overlay, Screen, TiId};
use crate::ui::theme;

/// What the view draws: wrapped lines, and the lines of the selected row to keep in sight.
struct View {
    title: String,
    lines: Vec<Line<'static>>,
    selected: Option<(usize, usize)>,
}

pub fn render(f: &mut Frame, area: Rect, model: &Model) {
    let Some(overlay) = &model.ui.overlay else {
        return;
    };
    let rect = area;
    let inner_w = usize::from(rect.width.saturating_sub(2)).max(1);
    let view = build(model, overlay, inner_w);
    draw(f, rect, view, &model.ui.overlay_scroll);
}

/// Draws `view` in a box. The scroll moves only as far as the content allows,
/// and far enough to keep the selected row in sight; the result is written back.
fn draw(f: &mut Frame, rect: Rect, view: View, scroll: &Cell<usize>) {
    let room = usize::from(rect.height.saturating_sub(2)).max(1);
    let mut top = scroll.get().min(view.lines.len().saturating_sub(room));
    if let Some((first, last)) = view.selected {
        if first < top {
            top = first;
        } else if last >= top + room {
            top = (last + 1).saturating_sub(room).min(first);
        }
    }
    scroll.set(top);
    let shown: Vec<Line<'static>> = view
        .lines
        .iter()
        .enumerate()
        .skip(top)
        .take(room)
        .map(|(i, line)| match view.selected {
            Some((first, last)) if (first..=last).contains(&i) => reversed(line.clone()),
            _ => line.clone(),
        })
        .collect();
    f.render_widget(Clear, rect);
    f.render_widget(
        Paragraph::new(shown).block(
            Block::default()
                .borders(Borders::ALL)
                .title(format!(" {} ", view.title))
                .border_style(theme::HEADER),
        ),
        rect,
    );
}

fn reversed(line: Line<'static>) -> Line<'static> {
    let spans = line
        .spans
        .into_iter()
        .map(|s| Span::styled(s.content, s.style.add_modifier(Modifier::REVERSED)))
        .collect::<Vec<_>>();
    Line::from(spans)
}

fn build(model: &Model, overlay: &Overlay, width: usize) -> View {
    let Screen::DagDetails { dag_id, .. } = model.nav.base() else {
        return text_view("", &["Nothing to show.".into()]);
    };
    let task = model
        .selected_ti()
        .map(|s| s.key.task_id)
        .unwrap_or_default();
    match overlay {
        Overlay::Rendered { selected } => rendered(model, &task, *selected, width),
        Overlay::Xcom { selected } => xcom(model, &task, *selected),
        Overlay::XcomValue { key } => xcom_value(model, key, width),
        Overlay::Events => events(model, dag_id, width),
        Overlay::Docs { task } => docs(model, dag_id, task.as_deref(), width),
    }
}

fn docs(model: &Model, dag_id: &str, task: Option<&str>, width: usize) -> View {
    let state = model.details(dag_id);
    let (title, md) = match task {
        Some(t) => (
            format!("Docs · {t}"),
            state.and_then(|s| s.task(t)).and_then(|t| t.doc_md.clone()),
        ),
        None => (
            format!("Docs · DAG {dag_id}"),
            state
                .and_then(|s| s.details.as_ref())
                .and_then(|d| d.doc_md.clone()),
        ),
    };
    let mut lines = Vec::new();
    for doc in crate::logic::markdown::lines(md.as_deref().unwrap_or_default()) {
        let spans: Vec<Span<'static>> = doc
            .pieces
            .iter()
            .map(|p| Span::styled(p.text.clone(), doc_style(p.mark)))
            .collect();
        let room = width.saturating_sub(1 + doc.rest.chars().count()).max(1);
        for (i, row) in super::dialogs::one_row_each(Line::from(spans), room)
            .into_iter()
            .enumerate()
        {
            let lead = if i == 0 { &doc.first } else { &doc.rest };
            let mut spans = vec![Span::raw(format!(" {lead}"))];
            spans.extend(row.spans);
            lines.push(Line::from(spans));
        }
    }
    View {
        title,
        lines,
        selected: None,
    }
}

fn doc_style(mark: crate::logic::markdown::Mark) -> Style {
    let mut style = Style::new();
    if mark.heading {
        style = style.patch(theme::HEADER);
    }
    if mark.strong {
        style = style.add_modifier(Modifier::BOLD);
    }
    if mark.emphasis {
        style = style.add_modifier(Modifier::ITALIC);
    }
    if mark.code {
        style = style.fg(ratatui::style::Color::Green);
    }
    if mark.link {
        style = style.add_modifier(Modifier::UNDERLINED);
    }
    if mark.quiet {
        style = style.patch(theme::SECONDARY);
    }
    style
}

fn text_view(title: &str, lines: &[String]) -> View {
    View {
        title: title.into(),
        lines: lines
            .iter()
            .map(|l| Line::styled(format!(" {l}"), theme::SECONDARY))
            .collect(),
        selected: None,
    }
}

fn error_line(model: &Model) -> Option<Line<'static>> {
    let error = model.current_error()?;
    Some(Line::styled(format!(" {error}"), theme::WARNING))
}

fn rendered(model: &Model, task: &str, selected: usize, width: usize) -> View {
    let title = if model.ui.try_pick.is_some() {
        format!("Rendered templates · {task} · rendered fields of the latest try")
    } else {
        format!("Rendered templates · {task}")
    };
    let rows = model.rendered_fields();
    let mut lines: Vec<Line<'static>> = error_line(model).into_iter().collect();
    let mut ranges = Vec::new();
    for (key, value) in &rows {
        let first = lines.len();
        lines.push(Line::styled(
            format!(" {key}"),
            Style::new().add_modifier(Modifier::BOLD),
        ));
        if should_hide(key) && !model.ui.revealed.contains(&format!("rendered/{key}")) {
            lines.push(Line::styled("   *** hidden · r reveals", theme::WARNING));
        } else {
            for line in json_lines(value) {
                for piece in wrap(&line, width.saturating_sub(4)) {
                    lines.push(Line::from(format!("   {piece}")));
                }
            }
        }
        ranges.push((first, lines.len() - 1));
    }
    if rows.is_empty() {
        let loaded = model
            .selected_ti()
            .and_then(|s| {
                model
                    .details(&s.key.dag_id)
                    .map(|d| d.ti_full.contains_key(&TiId::of(&s.key)))
            })
            .unwrap_or(false);
        lines.push(Line::styled(
            if loaded {
                " This task instance has no rendered fields."
            } else {
                " loading…"
            },
            theme::SECONDARY,
        ));
    }
    View {
        title,
        lines,
        selected: ranges.get(selected).copied(),
    }
}

fn xcom(model: &Model, task: &str, selected: usize) -> View {
    let title = format!("XCom · {task}");
    let entries = model.xcom_entries();
    let mut lines: Vec<Line<'static>> = error_line(model).into_iter().collect();
    let skip = lines.len();
    for e in &entries {
        lines.push(Line::from(format!(" {}", e.key)));
    }
    if entries.is_empty() {
        let loaded = model
            .selected_ti()
            .and_then(|s| {
                model
                    .details(&s.key.dag_id)
                    .map(|d| d.xcom.contains_key(&TiId::of(&s.key)))
            })
            .unwrap_or(false);
        lines.push(Line::styled(
            if loaded {
                " This task instance has no XCom values."
            } else {
                " loading…"
            },
            theme::SECONDARY,
        ));
    }
    View {
        title,
        lines,
        selected: (!entries.is_empty()).then_some((selected + skip, selected + skip)),
    }
}

fn xcom_value(model: &Model, key: &str, width: usize) -> View {
    let title = format!("XCom value · {key}");
    let mut lines: Vec<Line<'static>> = error_line(model).into_iter().collect();
    if should_hide(key) && !model.ui.revealed.contains(&format!("xcom/{key}")) {
        lines.push(Line::styled(" *** hidden · r reveals", theme::WARNING));
    } else if let Some(entry) = model.xcom_value(key) {
        match &entry.value {
            Some(v) => {
                for line in json_lines(v) {
                    for piece in wrap(&line, width.saturating_sub(2)) {
                        lines.push(Line::from(format!(" {piece}")));
                    }
                }
            }
            None => lines.push(Line::styled(" (no value)", theme::SECONDARY)),
        }
    } else {
        lines.push(Line::styled(" loading…", theme::SECONDARY));
    }
    View {
        title,
        lines,
        selected: None,
    }
}

fn events(model: &Model, dag_id: &str, width: usize) -> View {
    let title = format!("Event log · {dag_id}");
    let mut lines: Vec<Line<'static>> = error_line(model).into_iter().collect();
    match model.details(dag_id).and_then(|d| d.events.as_ref()) {
        None => lines.push(Line::styled(" loading…", theme::SECONDARY)),
        Some(events) if events.is_empty() => {
            lines.push(Line::styled(" No events for this DAG.", theme::SECONDARY));
        }
        Some(events) => {
            lines.push(Line::styled(
                format!(
                    " {:<19}  {:<16} {:<22} {:>3} {:>3}  {}",
                    "when", "event", "task", "map", "try", "user"
                ),
                theme::SECONDARY,
            ));
            for row in event_rows(events, model.tz) {
                let [when, task, run, map, tries, event, user, extra] = row;
                lines.push(Line::from(format!(
                    " {when:<19}  {event:<16} {task:<22} {map:>3} {tries:>3}  {user}"
                )));
                for (label, text) in [("run", run), ("details", extra)] {
                    if text != "—" {
                        for piece in wrap(&text, width.saturating_sub(12)) {
                            lines.push(Line::styled(
                                format!("    {label:<8} {piece}"),
                                theme::SECONDARY,
                            ));
                        }
                    }
                }
            }
        }
    }
    View {
        title,
        lines,
        selected: None,
    }
}

#[cfg(test)]
mod tests {
    use crate::airflow::client::TiKey;
    use crate::airflow::types::{EventLog, XComEntry};
    use crate::handlers::keyboard::handle_key;
    use crate::handlers::responses::apply;
    use crate::model::Model;
    use crate::services::instance::{Response, ResponseBody};
    use crate::ui::testing::{details_model, render_to_string, ti};
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

    fn press(m: &mut Model, code: KeyCode) {
        handle_key(m, KeyEvent::new(code, KeyModifiers::NONE));
    }

    fn feed(m: &mut Model, body: ResponseBody) {
        apply(m, Response { instance: 0, body });
    }

    fn draw(m: &Model) -> String {
        render_to_string(100, 30, |f| crate::ui::render(f, m))
    }

    fn key(task: &str) -> TiKey {
        TiKey {
            dag_id: "d".into(),
            run_id: "r1".into(),
            task_id: task.into(),
            map_index: None,
        }
    }

    /// The cursor on `plain`, whose rendered fields hold a password and a long query.
    fn plain() -> Model {
        let mut m = details_model();
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Down);
        let mut full = ti("plain", -1, "failed");
        full.rendered_fields = Some(serde_json::json!({
            "db_password": "hunter2",
            "sql": format!("select {}", "column_name, ".repeat(12)),
        }));
        feed(&mut m, ResponseBody::Ti(Box::new(full)));
        m
    }

    #[test]
    fn rendered_templates_hide_secrets_until_revealed() {
        let mut m = plain();
        press(&mut m, KeyCode::Char('R'));
        let out = draw(&m);
        assert!(out.contains("Rendered templates"), "{out}");
        assert!(out.contains("db_password"), "{out}");
        assert!(out.contains("*** hidden · r reveals"), "{out}");
        assert!(!out.contains("hunter2"), "{out}");
        press(&mut m, KeyCode::Char('r'));
        let out = draw(&m);
        assert!(
            out.contains("hunter2") && !out.contains("*** hidden"),
            "{out}"
        );
    }

    #[test]
    fn an_older_try_says_the_templates_are_the_latest_tries() {
        let mut m = plain();
        m.ui.try_pick = Some(1);
        press(&mut m, KeyCode::Char('R'));
        assert!(
            draw(&m).contains("rendered fields of the latest try"),
            "{}",
            draw(&m)
        );
    }

    #[test]
    fn event_log_details_do_not_show_secrets() {
        let mut m = details_model();
        press(&mut m, KeyCode::Char('E'));
        let event: EventLog = serde_json::from_value(serde_json::json!({
            "when": "2026-11-27T06:12:00Z", "event": "cli",
            "extra": "{\"password\": \"hunter2\"}",
        }))
        .unwrap();
        feed(
            &mut m,
            ResponseBody::EventLog {
                dag_id: "d".into(),
                events: vec![event],
            },
        );
        let out = draw(&m);
        assert!(
            out.contains("*** hidden") && !out.contains("hunter2"),
            "{out}"
        );
    }

    #[test]
    fn long_rendered_values_wrap_inside_the_view() {
        let mut m = plain();
        press(&mut m, KeyCode::Char('R'));
        let out = draw(&m);
        for line in out.lines() {
            assert!(line.chars().count() <= 100, "{line}");
        }
        let sql: Vec<&str> = out.lines().filter(|l| l.contains("column_name")).collect();
        assert!(sql.len() >= 2, "wrapped onto lines:\n{out}");
    }

    #[test]
    fn the_overlay_covers_the_grid_and_esc_brings_it_back() {
        let mut m = plain();
        press(&mut m, KeyCode::Char('R'));
        assert!(!draw(&m).contains("duration"), "the grid is hidden");
        press(&mut m, KeyCode::Esc);
        assert!(draw(&m).contains("duration"));
    }

    #[test]
    fn xcom_lists_keys_and_shows_a_pretty_value() {
        let mut m = plain();
        press(&mut m, KeyCode::Char('X'));
        assert!(draw(&m).contains("loading"));
        feed(
            &mut m,
            ResponseBody::Xcom {
                key: key("plain"),
                entries: vec![XComEntry {
                    key: "return_value".into(),
                    value: None,
                }],
            },
        );
        assert!(draw(&m).contains("return_value"));
        press(&mut m, KeyCode::Enter);
        feed(
            &mut m,
            ResponseBody::XcomValue {
                key: key("plain"),
                entry: XComEntry {
                    key: "return_value".into(),
                    value: Some(serde_json::json!({"rows": [1, 2]})),
                },
            },
        );
        let out = draw(&m);
        assert!(out.contains("XCom value · return_value"), "{out}");
        assert!(out.contains("\"rows\": ["), "pretty printed:\n{out}");
    }

    #[test]
    fn a_secret_looking_xcom_key_is_hidden_until_revealed() {
        let mut m = plain();
        press(&mut m, KeyCode::Char('X'));
        feed(
            &mut m,
            ResponseBody::Xcom {
                key: key("plain"),
                entries: vec![XComEntry {
                    key: "api_token".into(),
                    value: None,
                }],
            },
        );
        press(&mut m, KeyCode::Enter);
        feed(
            &mut m,
            ResponseBody::XcomValue {
                key: key("plain"),
                entry: XComEntry {
                    key: "api_token".into(),
                    value: Some(serde_json::json!("abc123")),
                },
            },
        );
        let out = draw(&m);
        assert!(
            out.contains("*** hidden") && !out.contains("abc123"),
            "{out}"
        );
        press(&mut m, KeyCode::Char('r'));
        assert!(draw(&m).contains("abc123"));
    }

    #[test]
    fn the_event_log_lists_events_with_their_task_and_details() {
        let mut m = details_model();
        press(&mut m, KeyCode::Char('E'));
        assert!(draw(&m).contains("loading"));
        let event: EventLog = serde_json::from_value(serde_json::json!({
            "when": "2026-11-27T06:12:00Z", "task_id": "plain", "run_id": "r1",
            "map_index": -1, "try_number": 1, "event": "failed", "owner": "airflow",
            "extra": "{\"reason\": \"boom\"}",
        }))
        .unwrap();
        feed(
            &mut m,
            ResponseBody::EventLog {
                dag_id: "d".into(),
                events: vec![event],
            },
        );
        let out = draw(&m);
        assert!(out.contains("Event log · d"), "{out}");
        for want in [
            "2026-11-27 06:12:00",
            "failed",
            "plain",
            "airflow",
            "boom",
            "r1",
        ] {
            assert!(out.contains(want), "{want}\n{out}");
        }
    }

    #[test]
    fn a_long_list_scrolls_to_keep_the_selection_in_view() {
        let mut m = plain();
        press(&mut m, KeyCode::Char('X'));
        let entries = (0..60)
            .map(|i| XComEntry {
                key: format!("key_{i:02}"),
                value: None,
            })
            .collect();
        feed(
            &mut m,
            ResponseBody::Xcom {
                key: key("plain"),
                entries,
            },
        );
        for _ in 0..45 {
            press(&mut m, KeyCode::Down);
        }
        let out = draw(&m);
        assert!(out.contains("key_45") && !out.contains("key_00"), "{out}");
        for _ in 0..45 {
            press(&mut m, KeyCode::Up);
        }
        assert!(draw(&m).contains("key_00"));
    }

    const DOCS: &str = "# Load forecast\n\nScores **forecasts** against actual load.\n\n\
        - gold load data from the curated bucket, refreshed every night at two\n\
        - run `score.py` by hand\n";

    fn with_docs(m: &mut Model, dag: Option<&str>, plain: Option<&str>) {
        let state = m.instances[0].details.get_mut("d").unwrap();
        state.details.as_mut().unwrap().doc_md = dag.map(Into::into);
        let task = state
            .tasks
            .iter_mut()
            .find(|t| t.task_id == "plain")
            .unwrap();
        task.doc_md = plain.map(Into::into);
    }

    #[test]
    fn the_docs_view_renders_markdown() {
        use ratatui::style::{Color, Modifier};
        let mut m = details_model();
        with_docs(&mut m, Some(DOCS), None);
        press(&mut m, KeyCode::Char('D'));
        let b = crate::ui::testing::render_to_buffer(60, 30, |f| crate::ui::render(f, &m));
        let out = render_to_string(60, 30, |f| crate::ui::render(f, &m));
        assert!(out.contains("Docs · DAG d"), "{out}");
        assert!(!out.contains('#') && !out.contains("**"), "{out}");
        let at = |needle: &str| {
            (0..b.area.height)
                .find_map(|y| {
                    let row: String = (0..b.area.width).map(|x| b[(x, y)].symbol()).collect();
                    row.find(needle)
                        .map(|i| (row[..i].chars().count() as u16, y))
                })
                .unwrap_or_else(|| panic!("{needle:?} missing:\n{out}"))
        };
        let (x, y) = at("Load forecast");
        assert!(b[(x, y)].modifier.contains(Modifier::BOLD), "{out}");
        let (x, y) = at("forecasts");
        assert!(b[(x, y)].modifier.contains(Modifier::BOLD), "{out}");
        let (x, y) = at("score.py");
        assert_eq!(b[(x, y)].fg, Color::Green, "{out}");
        // The long bullet wraps under its text, not under the bullet
        let (bullet, first) = at("• gold");
        let (x, y) = at("night at two");
        assert!(y > first, "{out}");
        let before: String = (bullet..x).map(|x| b[(x, y)].symbol()).collect();
        assert_eq!(before.trim(), "", "{out}");
        assert_eq!(x, bullet + 2, "{out}");
    }

    #[test]
    fn the_docs_view_shows_the_tasks_docs_when_a_task_has_them() {
        let mut m = details_model();
        with_docs(&mut m, Some(DOCS), Some("Loads *rows*."));
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Char('D'));
        let out = draw(&m);
        assert!(out.contains("Docs · plain"), "{out}");
        assert!(out.contains("Loads rows."), "{out}");
        assert!(!out.contains("Load forecast"), "{out}");
    }
}
