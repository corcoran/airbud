//! The variables screen and its detail view. The connections screen shares
//! this file's frame, messages and column helpers.

use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
    style::Style,
    text::{Line, Span},
    widgets::Paragraph,
};

use crate::airflow::types::Variable;
use crate::logic::varconn::{HIDDEN, NONE, one_line, variable_cell, variable_lines};
use crate::model::{Detail, Loaded, Model, Screen};
use crate::ui::theme;

/// Said under the list: what Airflow's API sends, and what it can't see.
const LIMITS_NOTE: &str =
    "Airflow sends the values as plain text. Variables in a secrets backend don't appear here.";

pub fn render(f: &mut Frame, area: Rect, model: &Model) {
    let Screen::Variables { selected } = *model.nav.base() else {
        return;
    };
    let state = &model.varconn;
    let body = area;
    if let Some(Detail::Variable {
        variable,
        revealed,
        scroll,
    }) = &state.detail
    {
        render_variable_detail(f, body, model, variable, *revealed, *scroll);
        return;
    }
    let Loaded::Ready(variables) = &state.variables else {
        f.render_widget(
            Paragraph::new(message(model, &state.variables, "variables")),
            body,
        );
        return;
    };
    let body = render_note(f, body, LIMITS_NOTE);
    if variables.is_empty() {
        f.render_widget(
            Paragraph::new(Line::styled(" No variables.", theme::SECONDARY)),
            body,
        );
        return;
    }
    let width = usize::from(area.width).saturating_sub(1);
    let [key_w, value_w, desc_w] = columns(variables, width);
    let [titles, list] = Layout::vertical([Constraint::Length(1), Constraint::Min(0)]).areas(body);
    let title = format!(
        " {:<key_w$}  {:<value_w$}  {}",
        "key", "value", "description"
    );
    f.render_widget(
        Paragraph::new(Line::styled(title, theme::SECONDARY)),
        titles,
    );
    let offset = window_offset(state, selected, variables.len(), list.height);
    let lines: Vec<Line> = variables
        .iter()
        .enumerate()
        .skip(offset)
        .take(usize::from(list.height))
        .map(|(i, v)| {
            let shown = i == selected && state.revealed;
            let cell = variable_cell(v, shown);
            let mut line = row(
                [
                    (one_line(&v.key), Style::default()),
                    (cell.clone(), hidden_style(&cell)),
                    (
                        v.description.as_deref().map(one_line).unwrap_or_default(),
                        theme::SECONDARY,
                    ),
                ],
                [key_w, value_w, desc_w],
                width,
            );
            if i == selected {
                line = selected_line(line);
            }
            line
        })
        .collect();
    f.render_widget(Paragraph::new(lines), list);
}

/// Draws `note` at the bottom of `area`, wrapped at spaces and one column in
/// from each side. Returns the rows above it.
pub fn render_note(f: &mut Frame, area: Rect, note: &str) -> Rect {
    let room = crate::ui::frame::pad(area);
    let lines: Vec<Line> = crate::logic::details::wrap(note, usize::from(room.width))
        .into_iter()
        .map(|l| Line::styled(l, theme::SECONDARY))
        .collect();
    let rows = u16::try_from(lines.len()).unwrap_or(u16::MAX);
    let [above, below] =
        Layout::vertical([Constraint::Min(0), Constraint::Length(rows)]).areas(area);
    f.render_widget(Paragraph::new(lines), crate::ui::frame::pad(below));
    above
}

fn render_variable_detail(
    f: &mut Frame,
    body: Rect,
    model: &Model,
    variable: &Variable,
    revealed: bool,
    scroll: usize,
) {
    let mut lines = Vec::new();
    if let Some(description) = variable.description.as_deref().filter(|d| !d.is_empty()) {
        lines.push(Line::styled(
            format!(" {}", one_line(description)),
            theme::SECONDARY,
        ));
        lines.push(Line::raw(""));
    }
    let room = usize::from(body.height).saturating_sub(lines.len());
    model.varconn.height.set(room);
    let text = variable_lines(variable, revealed);
    let scroll = scroll.min(text.len().saturating_sub(room));
    lines.extend(text.into_iter().skip(scroll).take(room).map(|t| {
        let style = hidden_style(&t);
        Line::styled(format!(" {t}"), style)
    }));
    f.render_widget(Paragraph::new(lines), body);
}

/// `Variables · 23`, or `Variables ▸ key` in the detail view, and `loading…` at the right.
pub fn title(model: &Model) -> (Line<'static>, Option<Line<'static>>) {
    let state = &model.varconn;
    if let Some(Detail::Variable { variable, .. }) = &state.detail {
        return (
            Line::raw(format!("Variables ▸ {}", one_line(&variable.key))),
            None,
        );
    }
    let text = match state.variable_count() {
        Some(n) => format!("Variables · {n}"),
        None => "Variables".to_string(),
    };
    (
        Line::raw(text),
        loading(matches!(state.variables, Loaded::Loading)),
    )
}

/// `loading…` in the secondary color, while a list is on its way.
pub fn loading(loading: bool) -> Option<Line<'static>> {
    loading.then(|| Line::styled("loading…", theme::SECONDARY))
}

fn instance_name(model: &Model) -> String {
    model
        .selected_instance()
        .map_or(String::new(), |i| one_line(&i.name))
}

/// What the body says while there is nothing to list.
pub fn message(model: &Model, loaded: &Loaded<impl Sized>, what: &str) -> Line<'static> {
    match loaded {
        Loaded::Loading => Line::raw(""),
        Loaded::Failed(text) => Line::styled(format!(" {text}"), theme::WARNING),
        Loaded::Forbidden => Line::styled(
            format!(
                " You don't have permission to see {what} on {}.",
                instance_name(model)
            ),
            theme::WARNING,
        ),
        Loaded::Ready(_) => Line::raw(""),
    }
}

/// The line in the selection colors alone: the cells' own styles would clash with them.
pub fn selected_line(line: Line<'static>) -> Line<'static> {
    let text: String = line.spans.iter().map(|s| s.content.as_ref()).collect();
    Line::styled(text, theme::SELECTED)
}

/// Dim for a placeholder that stands in for a value, plain for anything else.
pub fn hidden_style(text: &str) -> Style {
    if text == HIDDEN || text == NONE || text == crate::logic::varconn::PASSWORD {
        theme::SECONDARY
    } else {
        Style::default()
    }
}

/// First row on screen. Keeps `selected` inside the `room` rows.
pub fn window_offset(
    state: &crate::model::VarConnState,
    selected: usize,
    len: usize,
    room: u16,
) -> usize {
    let room = usize::from(room);
    state.height.set(room);
    let mut offset = state.offset.get();
    if selected < offset {
        offset = selected;
    } else if room > 0 && selected >= offset + room {
        offset = selected + 1 - room;
    }
    offset = offset.min(len.saturating_sub(room));
    state.offset.set(offset);
    offset
}

/// Cells padded to their widths. The last cell takes what is left of `total`;
/// its own width is ignored. A cell that is too wide ends in `…`.
pub fn row<const N: usize>(
    cells: [(String, Style); N],
    widths: [usize; N],
    total: usize,
) -> Line<'static> {
    let mut spans = vec![Span::raw(" ")];
    for (i, ((text, style), width)) in cells.into_iter().zip(widths).enumerate() {
        if i + 1 == N {
            let used: usize = spans.iter().map(|s| s.content.chars().count()).sum();
            spans.push(Span::styled(fit(&text, total.saturating_sub(used)), style));
        } else {
            spans.push(Span::styled(
                format!("{:<width$}", fit(&text, width)),
                style,
            ));
            spans.push(Span::raw("  "));
        }
    }
    Line::from(spans)
}

/// `text` cut to `width` characters, ending in `…` when it was cut.
pub fn fit(text: &str, width: usize) -> String {
    if text.chars().count() <= width {
        return text.to_string();
    }
    let keep = width.saturating_sub(1);
    let mut cut: String = text.chars().take(keep).collect();
    if width > 0 {
        cut.push('…');
    }
    cut
}

/// Widths of the key, value and description columns for `width` screen columns.
fn columns(variables: &[Variable], width: usize) -> [usize; 3] {
    let longest = |f: fn(&Variable) -> usize| variables.iter().map(f).max().unwrap_or(0);
    let key = longest(|v| one_line(&v.key).chars().count()).clamp(8, 30);
    let desc = longest(|v| {
        v.description
            .as_deref()
            .map_or(0, |d| one_line(d).chars().count())
    });
    let room = width.saturating_sub(1 + key + 2 + 2);
    let desc = desc.min(room / 3);
    let value = room.saturating_sub(desc);
    [key, value, desc]
}

#[cfg(test)]
pub(crate) mod tests {
    use crate::airflow::types::Variable;
    use crate::config::Config;
    use crate::handlers::keyboard::handle_key;
    use crate::handlers::responses::apply;
    use crate::model::Model;
    use crate::services::instance::{Response, ResponseBody};
    use crate::ui::testing::render_to_string;
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

    fn variable(key: &str, value: Option<&str>, description: Option<&str>) -> Variable {
        Variable {
            key: key.into(),
            value: value.map(Into::into),
            description: description.map(Into::into),
        }
    }

    fn model_with(variables: Vec<Variable>) -> Model {
        let yaml = "instances:\n  - name: production\n    kind: airflow\n    url: http://a:1\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, crate::logic::zone::Tz::UTC);
        m.instances[0].last_refreshed = Some(m.now);
        press(&mut m, '3');
        apply(
            &mut m,
            Response {
                instance: 0,
                body: ResponseBody::Variables(variables),
            },
        );
        m
    }

    fn press(m: &mut Model, c: char) {
        handle_key(m, KeyEvent::new(KeyCode::Char(c), KeyModifiers::NONE));
    }

    fn sample() -> Model {
        model_with(vec![
            variable(
                "reports_sites",
                Some(r#"["north", "south", "east", "west"]"#),
                Some("Sites the report DAGs cover"),
            ),
            variable(
                "season_end",
                Some("2026-12-31"),
                Some("Last day of the reporting season"),
            ),
            variable(
                "demo_api_key",
                Some("demo-not-a-real-key"),
                Some("Placeholder"),
            ),
            variable("alert_channel", Some("#data-alerts"), None),
        ])
    }

    fn draw(m: &Model, w: u16, h: u16) -> String {
        render_to_string(w, h, |f| crate::ui::render(f, m))
    }

    #[test]
    fn variables_snapshot() {
        insta::assert_snapshot!(draw(&sample(), 100, 22));
    }

    #[test]
    fn a_hidden_value_reads_hidden_until_r_and_only_for_the_selected_row() {
        let mut m = sample();
        let out = draw(&m, 100, 22);
        assert!(out.contains("*** hidden · r reveals"), "{out}");
        assert!(!out.contains("demo-not-a-real-key"), "{out}");
        press(&mut m, 'r');
        assert!(
            !draw(&m, 100, 22).contains("demo-not-a-real-key"),
            "row 0 is selected"
        );
        handle_key(&mut m, KeyEvent::new(KeyCode::End, KeyModifiers::NONE));
        handle_key(&mut m, KeyEvent::new(KeyCode::Up, KeyModifiers::NONE));
        press(&mut m, 'r');
        let out = draw(&m, 100, 22);
        assert!(out.contains("demo-not-a-real-key"), "{out}");
        assert!(!out.contains("*** hidden"), "{out}");
    }

    #[test]
    fn a_value_cannot_send_terminal_escapes() {
        let m = model_with(vec![variable(
            "notes",
            Some("first\x1b[2J\nsecond\x07"),
            Some("d\x1b]0;title\x07esc"),
        )]);
        let out = draw(&m, 100, 20);
        assert!(!out.contains('\x1b'), "{out:?}");
        assert!(!out.contains('\x07'), "{out:?}");
        let row = out.lines().find(|l| l.contains("notes")).unwrap();
        assert!(row.contains("first second"), "{row:?}");
        let mut m = m;
        handle_key(&mut m, KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
        let out = draw(&m, 100, 20);
        assert!(!out.contains('\x1b'), "{out:?}");
        let inside = |l: &str| l.trim_matches(|c| c == '│' || c == ' ').to_string();
        assert!(out.lines().any(|l| inside(l) == "first"), "{out}");
        assert!(out.lines().any(|l| inside(l) == "second"), "{out}");
    }

    #[test]
    fn the_detail_pretty_prints_json_and_keeps_a_hidden_value_hidden() {
        let mut m = sample();
        press(&mut m, 'r');
        handle_key(&mut m, KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
        let out = draw(&m, 100, 22);
        assert!(out.contains("┌ Variables ▸ reports_sites "), "{out}");
        assert!(
            out.contains("  \"north\"") || out.contains("\"north\","),
            "{out}"
        );
        handle_key(&mut m, KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE));
        handle_key(&mut m, KeyEvent::new(KeyCode::Down, KeyModifiers::NONE));
        handle_key(&mut m, KeyEvent::new(KeyCode::Down, KeyModifiers::NONE));
        handle_key(&mut m, KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
        let out = draw(&m, 100, 22);
        assert!(out.contains("*** hidden · r reveals"), "{out}");
        press(&mut m, 'r');
        assert!(draw(&m, 100, 22).contains("demo-not-a-real-key"));
    }

    #[test]
    fn a_403_names_the_instance() {
        let mut m = model_with(vec![]);
        apply(
            &mut m,
            Response {
                instance: 0,
                body: ResponseBody::Error {
                    request: crate::services::instance::RequestKey::Variables,
                    error: crate::airflow::client::ClientError::Forbidden,
                },
            },
        );
        let out = draw(&m, 100, 20);
        assert!(
            out.contains("You don't have permission to see variables on production."),
            "{out}"
        );
    }

    #[test]
    fn the_cursor_stays_on_screen_in_a_long_list() {
        let vars = (0..60)
            .map(|i| variable(&format!("key_{i:02}"), Some("v"), None))
            .collect();
        let mut m = model_with(vars);
        handle_key(&mut m, KeyEvent::new(KeyCode::End, KeyModifiers::NONE));
        let out = draw(&m, 80, 20);
        assert!(out.contains("key_59"), "{out}");
        assert!(!out.contains("key_00"), "{out}");
        handle_key(&mut m, KeyEvent::new(KeyCode::Home, KeyModifiers::NONE));
        assert!(draw(&m, 80, 20).contains("key_00"));
    }

    #[test]
    fn an_empty_list_says_so() {
        let m = model_with(vec![]);
        assert!(draw(&m, 100, 20).contains("No variables."));
    }

    const NOTE: &str =
        "Airflow sends the values as plain text. Variables in a secrets backend don't appear here.";

    #[test]
    fn the_list_states_its_limits_on_one_line() {
        for m in [sample(), model_with(vec![])] {
            let out = draw(&m, 100, 22);
            assert!(out.contains(NOTE), "{out}");
        }
    }

    /// The note's rows, joined, and whether every row of the main box keeps off the left border.
    pub(crate) fn note_at(out: &str, first_words: &str) -> (String, bool) {
        let lines = crate::ui::testing::main_box_lines(out);
        let padded = lines.iter().all(|l| l.is_empty() || l.starts_with(' '));
        let start = lines.iter().position(|l| l.contains(first_words)).unwrap();
        let note = lines[start..]
            .iter()
            .map(|l| l.trim())
            .collect::<Vec<_>>()
            .join(" ");
        (note, padded)
    }

    #[test]
    fn the_note_wraps_inside_the_padding_at_80_columns() {
        for m in [sample(), model_with(vec![])] {
            for width in [80, 60, 45] {
                let out = draw(&m, width, 22);
                let (note, padded) = note_at(&out, "Airflow sends the values");
                assert!(padded, "{out}");
                assert_eq!(note, NOTE, "{out}");
            }
        }
    }

    #[test]
    fn the_last_variable_stays_above_the_note() {
        let vars = (0..60)
            .map(|i| variable(&format!("key_{i:02}"), Some("v"), None))
            .collect();
        let mut m = model_with(vars);
        handle_key(&mut m, KeyEvent::new(KeyCode::End, KeyModifiers::NONE));
        let out = draw(&m, 100, 28);
        let lines: Vec<&str> = out.lines().collect();
        let last = lines.iter().position(|l| l.contains("key_59")).unwrap();
        let note = lines.iter().position(|l| l.contains(NOTE)).unwrap();
        assert!(last < note, "{out}");
    }
    #[test]
    fn no_text_is_dark_gray() {
        let b = crate::ui::testing::render_to_buffer(120, 30, |f| crate::ui::render(f, &sample()));
        crate::ui::testing::assert_no_dark_gray_text(&b, "variables");
    }
}
