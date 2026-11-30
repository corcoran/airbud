//! The code screen: the deployed source with line numbers, and the local modules it imports.

use std::ops::Range;

use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::Paragraph,
};

use crate::logic::highlight::{Kind, LineRanges};
use crate::logic::imports::Comparison;
use crate::model::{CodeState, Model, Screen};
use crate::ui::theme;

/// The side list needs this much width; narrower screens show the source alone.
const SIDE_MIN_SCREEN: u16 = 70;
const SIDE_WIDTH: u16 = 32;

/// Draws the source box and, on a wide enough screen, the imports box beside it,
/// into `area`, the whole main area.
pub fn render(f: &mut Frame, area: Rect, model: &Model) {
    let Screen::Code {
        scroll,
        selected_import,
        focus_imports,
        ..
    } = model.nav.base()
    else {
        return;
    };
    let code = &model.code;
    let (source, side) = if area.width >= SIDE_MIN_SCREEN {
        let [source, side] =
            Layout::horizontal([Constraint::Min(0), Constraint::Length(SIDE_WIDTH)]).areas(area);
        (source, Some(side))
    } else {
        (area, None)
    };
    let focus_imports = *focus_imports && side.is_some();

    let lines_shown = (code.loaded && !code.lines.is_empty()).then(|| {
        let last = (*scroll + usize::from(source.height.saturating_sub(3))).min(code.lines.len());
        Line::styled(
            format!("lines {}–{} of {}", scroll + 1, last, code.lines.len()),
            theme::SECONDARY,
        )
    });
    let (title, _) = crate::ui::frame::main_title(model);
    let inner = crate::ui::frame::render_box(
        f,
        source,
        title,
        lines_shown,
        !focus_imports,
        crate::ui::frame::Keep::Left,
    );
    let [body, hint] = Layout::vertical([Constraint::Min(0), Constraint::Length(1)])
        .areas(crate::ui::frame::pad(inner));
    code.height.set(usize::from(body.height));
    f.render_widget(Paragraph::new(source_rows(code, *scroll, body)), body);
    let left = match (&code.error, code.loaded) {
        (Some(error), _) => Line::styled(error.clone(), theme::WARNING),
        (None, true) if code.local_dag.is_some() => Line::styled(
            format!("local copy: {}", code.local_dag.as_ref().unwrap().display()),
            theme::SECONDARY,
        ),
        _ => Line::raw(""),
    };
    f.render_widget(Paragraph::new(left), hint);

    if let Some(side) = side {
        let inner = crate::ui::frame::render_box(
            f,
            side,
            Line::raw("Local imports"),
            None,
            focus_imports,
            crate::ui::frame::Keep::Left,
        );
        let inner = crate::ui::frame::pad(inner);
        f.render_widget(
            Paragraph::new(import_rows(
                code,
                *selected_import,
                focus_imports,
                inner.height,
                inner.width,
            )),
            inner,
        );
    }
}

/// The words after `code ·`.
pub fn comparison_text(comparison: Comparison) -> &'static str {
    match comparison {
        Comparison::Matches => "matches your local copy",
        Comparison::Differs => "differs from your local copy",
        Comparison::NoLocal => "no local copy",
    }
}

/// `DAGs ▸ dag_id ▸ code`, then how the deployed source compares with the local copy.
pub fn title(model: &Model, dag_id: &str) -> Line<'static> {
    let mut spans = vec![Span::raw(format!(
        "{} ▸ {dag_id} ▸ code",
        crate::ui::frame::crumb(model)
    ))];
    if model.code.loaded {
        let style = match model.code.comparison {
            Comparison::Matches => theme::OK,
            Comparison::Differs => theme::WARNING,
            Comparison::NoLocal => theme::SECONDARY,
        };
        spans.push(Span::raw(" · "));
        spans.push(Span::styled(comparison_text(model.code.comparison), style));
    } else if model.code.error.is_none() {
        spans.push(Span::styled(" · loading…", theme::SECONDARY));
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
            let mut spans = vec![
                Span::styled(format!("{:>digits$} ", i + 1), theme::SECONDARY),
                Span::raw(" "),
            ];
            spans.extend(code_spans(&text, code.highlights.get(i)));
            Line::from(spans)
        })
        .collect()
}

/// `text` cut into spans, colored by the highlighted ranges.
fn code_spans(text: &[char], ranges: Option<&LineRanges>) -> Vec<Span<'static>> {
    let slice = |range: Range<usize>| text[range].iter().collect::<String>();
    let mut spans = Vec::new();
    let mut at = 0;
    for (range, kind) in ranges.into_iter().flatten() {
        let end = range.end.min(text.len());
        if range.start >= end || range.start < at {
            continue;
        }
        if range.start > at {
            spans.push(Span::raw(slice(at..range.start)));
        }
        spans.push(Span::styled(slice(range.start..end), kind_style(*kind)));
        at = end;
    }
    if at < text.len() {
        spans.push(Span::raw(slice(at..text.len())));
    }
    spans
}

fn kind_style(kind: Kind) -> Style {
    match kind {
        Kind::Keyword => Style::new().fg(Color::Magenta),
        Kind::String => Style::new().fg(Color::Green),
        Kind::Comment => theme::SECONDARY,
        Kind::Number => Style::new().fg(Color::Yellow),
        Kind::Function | Kind::Builtin => Style::new().fg(Color::Blue),
        Kind::Class | Kind::Decorator => Style::new().fg(Color::Cyan),
    }
}

fn import_rows(
    code: &CodeState,
    selected: Option<usize>,
    focused: bool,
    rows: u16,
    width: u16,
) -> Vec<Line<'static>> {
    let mut lines = Vec::new();
    if code.loaded && code.imports.is_empty() {
        lines.push(Line::styled("none found", theme::SECONDARY));
        return lines;
    }
    let room = usize::from(rows).max(1);
    let at = selected.unwrap_or(0);
    let first = (at + 1).saturating_sub(room);
    for (i, path) in code.imports.iter().enumerate().skip(first).take(room) {
        let shown = code
            .dags_root
            .as_ref()
            .and_then(|root| path.strip_prefix(root).ok())
            .unwrap_or(path);
        let name = shown.display().to_string();
        let width = usize::from(width).max(2);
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
        // What the app's dispatch does off the UI thread
        if let Some(lines) = m.code.to_highlight.take() {
            let highlights = crate::logic::highlight::python(&lines);
            let body = ResponseBody::Highlighted { lines, highlights };
            apply(&mut m, Response { instance: 0, body });
        }
        m
    }

    fn draw(m: &Model, width: u16, height: u16) -> String {
        render_to_string(width, height, |f| crate::ui::render(f, m))
    }

    #[test]
    fn code_view_has_two_boxes() {
        let dir = tempfile::tempdir().unwrap();
        let mut m = opened(dir.path(), Some(DEPLOYED), DEPLOYED);
        let screen = draw(&m, 100, 20);
        let top: Vec<&str> = screen.lines().filter(|l| l.starts_with("┌")).collect();
        let row = top.iter().find(|l| l.contains("code ·")).unwrap();
        assert_eq!(row.matches('┌').count(), 2, "{screen}");
        assert!(row.contains("┌ Local imports "), "{screen}");
        let x_of = |buf: &ratatui::buffer::Buffer, y: u16| {
            (0..100u16)
                .find(|x| buf[(*x, y)].symbol() == "┌" && *x > 0)
                .unwrap()
        };
        let buf = render_to_buffer(100, 20, |f| crate::ui::render(f, &m));
        let imports = x_of(&buf, 3);
        assert_eq!(buf[(0, 3)].fg, Color::Cyan);
        assert_eq!(buf[(imports, 3)].fg, theme::GRAY);
        press(&mut m, KeyCode::Tab);
        let buf = render_to_buffer(100, 20, |f| crate::ui::render(f, &m));
        assert_eq!(buf[(0, 3)].fg, theme::GRAY);
        assert_eq!(buf[(imports, 3)].fg, Color::Cyan);
    }

    #[test]
    fn at_80_columns_the_title_keeps_its_match_status() {
        let dir = tempfile::tempdir().unwrap();
        let screen = draw(&opened(dir.path(), Some(DEPLOYED), DEPLOYED), 80, 24);
        let title = screen.lines().nth(3).unwrap();
        assert!(title.contains("code · matches"), "{screen}");
        assert!(!title.contains("lines "), "{screen}");
        // With room, the line range is back
        let screen = draw(&opened(dir.path(), Some(DEPLOYED), DEPLOYED), 100, 24);
        assert!(screen.lines().nth(3).unwrap().contains("lines 1–5 of 5"));
    }

    #[test]
    fn header_reports_match_differs_missing() {
        let dir = tempfile::tempdir().unwrap();
        let screen = draw(&opened(dir.path(), Some(DEPLOYED), DEPLOYED), 100, 14);
        assert!(
            screen.contains("code · matches your local copy"),
            "{screen}"
        );
        let dir = tempfile::tempdir().unwrap();
        let screen = draw(&opened(dir.path(), Some("x = 1\n"), DEPLOYED), 100, 14);
        assert!(
            screen.contains("code · differs from your local copy"),
            "{screen}"
        );
        let dir = tempfile::tempdir().unwrap();
        let screen = draw(&opened(dir.path(), None, DEPLOYED), 100, 14);
        assert!(screen.contains("code · no local copy"), "{screen}");
    }

    #[test]
    fn it_shows_numbered_lines_and_the_import_list() {
        let dir = tempfile::tempdir().unwrap();
        let screen = draw(&opened(dir.path(), Some(DEPLOYED), DEPLOYED), 100, 20);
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
        assert!(draw(&m, 100, 12).contains("code · loading…"));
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
    /// The style of the first cell of `word` in the source rows of the screen.
    fn style_of(m: &Model, word: &str) -> ratatui::style::Style {
        let buf = render_to_buffer(100, 20, |f| crate::ui::render(f, m));
        let rows: Vec<String> = (0..20)
            .map(|y| (0..100).map(|x| buf[(x, y)].symbol().to_string()).collect())
            .collect();
        let (y, row) = rows
            .iter()
            .enumerate()
            .find(|(_, r)| r.contains(word))
            .unwrap_or_else(|| panic!("{word} not drawn"));
        let x = row[..row.find(word).unwrap()].chars().count();
        buf[(x as u16, y as u16)].style()
    }

    #[test]
    fn python_is_colored_and_other_files_are_not() {
        let dir = tempfile::tempdir().unwrap();
        let src = "def f():\n    # note\n    return \"a\" + 12\n";
        let m = opened(dir.path(), Some(src), src);
        assert_eq!(style_of(&m, "def").fg, Some(Color::Magenta));
        assert_eq!(style_of(&m, "f()").fg, Some(Color::Blue));
        assert_eq!(style_of(&m, "# note").fg, theme::SECONDARY.fg);
        assert_eq!(style_of(&m, "\"a\"").fg, Some(Color::Green));
        assert_eq!(style_of(&m, "12").fg, Some(Color::Yellow));
        let mut plain = opened(dir.path(), Some(src), src);
        plain.code.highlights.clear();
        assert_eq!(style_of(&plain, "def").fg, Some(Color::Reset));
    }

    #[test]
    fn rendering_twice_does_not_recompute_the_highlights() {
        let dir = tempfile::tempdir().unwrap();
        let mut m = opened(dir.path(), Some("x = 1\n"), "x = 1\n");
        // Highlights are data from the handler, so a stale value is drawn as is.
        m.code.highlights = vec![vec![(0..1, Kind::Class)]];
        assert_eq!(style_of(&m, "x").fg, Some(Color::Cyan));
        assert_eq!(style_of(&m, "x").fg, Some(Color::Cyan));
        assert_eq!(m.code.highlights, vec![vec![(0..1, Kind::Class)]]);
    }

    #[test]
    fn no_text_is_dark_gray() {
        let dir = tempfile::tempdir().unwrap();
        let m = opened(dir.path(), Some("x = 1\n"), DEPLOYED);
        let b = render_to_buffer(120, 30, |f| crate::ui::render(f, &m));
        crate::ui::testing::assert_no_dark_gray_text(&b, "code");
    }
}
