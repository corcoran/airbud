//! The code screen: the deployed source with line numbers, and the local modules it imports.

use ratatui::{
    Frame,
    layout::{Alignment, Constraint, Layout, Rect},
    style::{Modifier, Style},
    text::{Line, Span},
    widgets::Paragraph,
};

use crate::logic::imports::Comparison;
use crate::model::{CodeState, Model, Screen};
use crate::ui::theme;

/// The side list needs this much width; narrower screens show the source alone.
const SIDE_MIN_SCREEN: u16 = 70;
const SIDE_WIDTH: u16 = 32;

pub fn render(f: &mut Frame, area: Rect, model: &Model) {
    let Screen::Code {
        dag_id,
        scroll,
        selected_import,
        focus_imports,
    } = model.nav.base()
    else {
        return;
    };
    let [head, rule, body, rule_below, hint] = Layout::vertical([
        Constraint::Length(1),
        Constraint::Length(1),
        Constraint::Min(0),
        Constraint::Length(1),
        Constraint::Length(1),
    ])
    .areas(area);
    let line = "─".repeat(usize::from(area.width));
    f.render_widget(Paragraph::new(header(model, dag_id)), head);
    f.render_widget(
        Paragraph::new(Line::styled(line.clone(), theme::SECONDARY)),
        rule,
    );
    f.render_widget(
        Paragraph::new(Line::styled(line, theme::SECONDARY)),
        rule_below,
    );

    let code = &model.code;
    let (source, side) = if area.width >= SIDE_MIN_SCREEN {
        let [source, side] =
            Layout::horizontal([Constraint::Min(0), Constraint::Length(SIDE_WIDTH)]).areas(body);
        (source, Some(side))
    } else {
        (body, None)
    };
    code.height.set(usize::from(source.height));
    f.render_widget(Paragraph::new(source_rows(code, *scroll, source)), source);
    if let Some(side) = side {
        let bars = vec![Line::styled(" │", theme::SECONDARY); usize::from(side.height)];
        f.render_widget(Paragraph::new(bars), side);
        let side = Rect {
            x: side.x + 3,
            width: side.width.saturating_sub(3),
            ..side
        };
        f.render_widget(
            Paragraph::new(import_rows(
                code,
                *selected_import,
                *focus_imports,
                usize::from(side.height),
            )),
            side,
        );
    }

    let left = match (&code.error, code.loaded) {
        (Some(error), _) => Line::styled(error.clone(), theme::WARNING),
        (None, true) if code.local_dag.is_some() => Line::styled(
            format!("local copy: {}", code.local_dag.as_ref().unwrap().display()),
            theme::SECONDARY,
        ),
        _ => Line::raw(""),
    };
    f.render_widget(Paragraph::new(left), hint);
    if code.loaded && !code.lines.is_empty() {
        let last = (*scroll + source.height as usize).min(code.lines.len());
        let at = format!("lines {}–{} of {}", scroll + 1, last, code.lines.len());
        f.render_widget(
            Paragraph::new(Line::styled(at, theme::SECONDARY)).alignment(Alignment::Right),
            hint,
        );
    }
}

/// The words after `Deployed source`.
pub fn comparison_text(comparison: Comparison) -> &'static str {
    match comparison {
        Comparison::Matches => "matches your local copy",
        Comparison::Differs => "differs from your local copy",
        Comparison::NoLocal => "no local copy",
    }
}

fn header(model: &Model, dag_id: &str) -> Line<'static> {
    let instance = model.selected_instance().map_or("", |i| i.name.as_str());
    let mut spans = vec![Span::styled(
        format!(" {instance} ▸ {dag_id} ▸ "),
        theme::HEADER,
    )];
    if model.code.loaded {
        let style = match model.code.comparison {
            Comparison::Matches => theme::OK,
            Comparison::Differs => theme::WARNING,
            Comparison::NoLocal => theme::SECONDARY,
        };
        spans.push(Span::raw("Deployed source · "));
        spans.push(Span::styled(comparison_text(model.code.comparison), style));
    } else {
        spans.push(Span::styled(
            model
                .code
                .error
                .as_ref()
                .map_or("Loading the source…", |_| "Deployed source"),
            theme::SECONDARY,
        ));
    }
    Line::from(spans)
}

/// Only the rows on screen are built.
fn source_rows(code: &CodeState, scroll: usize, area: Rect) -> Vec<Line<'static>> {
    if !code.loaded {
        return Vec::new();
    }
    if code.lines.is_empty() {
        return vec![Line::styled("The source is empty.", theme::SECONDARY)];
    }
    let rows = usize::from(area.height);
    let width = usize::from(area.width);
    let digits = code.lines.len().to_string().len();
    let room = width.saturating_sub(digits + 2);
    (scroll..code.lines.len().min(scroll + rows))
        .map(|i| {
            let mut text: Vec<char> = code.lines[i].chars().take(room + 1).collect();
            if text.len() > room {
                text.truncate(room.saturating_sub(1));
                text.push('…');
            }
            Line::from(vec![
                Span::styled(format!("{:>digits$} ", i + 1), theme::SECONDARY),
                Span::raw(format!(" {}", text.iter().collect::<String>())),
            ])
        })
        .collect()
}

fn import_rows(
    code: &CodeState,
    selected: Option<usize>,
    focused: bool,
    rows: usize,
) -> Vec<Line<'static>> {
    let title_style = if focused {
        theme::HEADER
    } else {
        Style::new().add_modifier(Modifier::BOLD)
    };
    let mut lines = vec![Line::styled("Local imports", title_style)];
    if code.loaded && code.imports.is_empty() {
        lines.push(Line::styled("none found", theme::SECONDARY));
        return lines;
    }
    let room = rows.saturating_sub(1).max(1);
    let at = selected.unwrap_or(0);
    let first = (at + 1).saturating_sub(room);
    for (i, path) in code.imports.iter().enumerate().skip(first).take(room) {
        let shown = code
            .dags_root
            .as_ref()
            .and_then(|root| path.strip_prefix(root).ok())
            .unwrap_or(path);
        let name = shown.display().to_string();
        let width = usize::from(SIDE_WIDTH).saturating_sub(4).max(2);
        let name = if name.chars().count() > width {
            let tail: String = name
                .chars()
                .rev()
                .take(width - 1)
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
                .collect();
            format!("…{tail}")
        } else {
            name
        };
        let on = selected == Some(i);
        let style = match (on, focused) {
            (true, true) => theme::SELECTED,
            (true, false) => Style::new().add_modifier(Modifier::BOLD),
            _ => Style::new(),
        };
        lines.push(Line::styled(name, style));
    }
    lines
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::SourceConfig;
    use crate::handlers::keyboard::handle_key;
    use crate::handlers::responses::apply;
    use crate::services::instance::{Response, ResponseBody};
    use crate::ui::testing::{details_model, render_to_buffer, render_to_string};
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

    const DEPLOYED: &str = "import os\n\ndef f():\n    from lib.x import X\n    return X\n";

    fn press(m: &mut Model, code: KeyCode) {
        handle_key(m, KeyEvent::new(code, KeyModifiers::NONE));
    }

    /// The code screen of DAG `d`. The checkout holds `local` as `d.py` and `lib/x.py`, unless `local` is `None`.
    fn opened(dir: &std::path::Path, local: Option<&str>, deployed: &str) -> Model {
        std::fs::create_dir_all(dir.join("lib")).unwrap();
        std::fs::write(dir.join("lib/x.py"), "X = 1\n").unwrap();
        if let Some(text) = local {
            std::fs::write(dir.join("d.py"), text).unwrap();
        }
        let mut m = details_model();
        m.instances[0].source = Some(SourceConfig {
            dags: dir.to_path_buf(),
            remote_dags: None,
            paths: vec![],
        });
        m.instances[0].remote_dags = Some("/".into());
        press(&mut m, KeyCode::Char('c'));
        let body = ResponseBody::Source {
            dag_id: "d".into(),
            text: deployed.into(),
        };
        apply(&mut m, Response { instance: 0, body });
        m
    }

    fn draw(m: &Model, width: u16, height: u16) -> String {
        render_to_string(width, height, |f| crate::ui::render(f, m))
    }

    #[test]
    fn header_reports_match_differs_missing() {
        let dir = tempfile::tempdir().unwrap();
        let screen = draw(&opened(dir.path(), Some(DEPLOYED), DEPLOYED), 100, 14);
        assert!(
            screen.contains("Deployed source · matches your local copy"),
            "{screen}"
        );
        let dir = tempfile::tempdir().unwrap();
        let screen = draw(&opened(dir.path(), Some("x = 1\n"), DEPLOYED), 100, 14);
        assert!(
            screen.contains("Deployed source · differs from your local copy"),
            "{screen}"
        );
        let dir = tempfile::tempdir().unwrap();
        let screen = draw(&opened(dir.path(), None, DEPLOYED), 100, 14);
        assert!(
            screen.contains("Deployed source · no local copy"),
            "{screen}"
        );
    }

    #[test]
    fn it_shows_numbered_lines_and_the_import_list() {
        let dir = tempfile::tempdir().unwrap();
        let screen = draw(&opened(dir.path(), Some(DEPLOYED), DEPLOYED), 100, 14);
        assert!(screen.contains("1  import os"), "{screen}");
        assert!(screen.contains("4      from lib.x import X"), "{screen}");
        assert!(screen.contains("Local imports"), "{screen}");
        assert!(screen.contains("lib/x.py"), "{screen}");
        assert!(screen.contains("lines 1–5 of 5"), "{screen}");
    }

    #[test]
    fn no_imports_says_so() {
        let dir = tempfile::tempdir().unwrap();
        let screen = draw(
            &opened(dir.path(), Some("import os\n"), "import os\n"),
            100,
            14,
        );
        assert!(screen.contains("none found"), "{screen}");
    }

    #[test]
    fn scrolling_moves_the_window_and_only_visible_rows_draw() {
        let dir = tempfile::tempdir().unwrap();
        let text: String = (1..=100).map(|i| format!("row{i}\n")).collect();
        let mut m = opened(dir.path(), Some(&text), &text);
        let first = draw(&m, 100, 12);
        assert!(
            first.contains("row1\n") || first.contains("  row1"),
            "{first}"
        );
        assert!(!first.contains("row50"), "{first}");
        for _ in 0..49 {
            press(&mut m, KeyCode::Down);
        }
        let later = draw(&m, 100, 12);
        assert!(later.contains("row50"), "{later}");
        assert!(!later.contains("row1 "), "{later}");
    }

    #[test]
    fn a_long_line_is_cut_with_an_ellipsis() {
        let dir = tempfile::tempdir().unwrap();
        let long = format!("x = '{}'\n", "a".repeat(300));
        let screen = draw(&opened(dir.path(), Some(&long), &long), 80, 12);
        assert!(screen.contains('…'), "{screen}");
    }

    #[test]
    fn the_focused_import_is_highlighted() {
        let dir = tempfile::tempdir().unwrap();
        let mut m = opened(dir.path(), Some(DEPLOYED), DEPLOYED);
        let reversed = |m: &Model| {
            let buf = render_to_buffer(100, 14, |f| crate::ui::render(f, m));
            (0..14).any(|y| {
                (0..100).any(|x| {
                    let cell = &buf[(x, y)];
                    cell.symbol() == "l"
                        && cell.modifier.contains(Modifier::REVERSED)
                        && buf[(x + 1, y)].symbol() == "i"
                })
            })
        };
        assert!(!reversed(&m));
        press(&mut m, KeyCode::Tab);
        assert!(reversed(&m));
    }

    #[test]
    fn a_failed_load_shows_why_and_a_pending_one_says_loading() {
        let mut m = details_model();
        press(&mut m, KeyCode::Char('c'));
        assert!(draw(&m, 100, 12).contains("Loading the source…"));
        m.code.error = Some("Could not load the source.".into());
        let screen = draw(&m, 100, 12);
        assert!(screen.contains("Could not load the source."), "{screen}");
    }

    #[test]
    fn a_narrow_screen_drops_the_side_list() {
        let dir = tempfile::tempdir().unwrap();
        let screen = draw(&opened(dir.path(), Some(DEPLOYED), DEPLOYED), 60, 12);
        assert!(!screen.contains("Local imports"), "{screen}");
        assert!(screen.contains("import os"), "{screen}");
    }
    #[test]
    fn no_text_is_dark_gray() {
        let dir = tempfile::tempdir().unwrap();
        let m = opened(dir.path(), Some("x = 1\n"), DEPLOYED);
        let b = render_to_buffer(120, 30, |f| crate::ui::render(f, &m));
        crate::ui::testing::assert_no_dark_gray_text(&b, "code");
    }
}
