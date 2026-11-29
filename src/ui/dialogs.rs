use ratatui::{
    Frame,
    layout::Rect,
    text::Line,
    widgets::{Block, Borders, Clear, Paragraph, Wrap},
};

use crate::model::{Dialog, InstanceStatus, Model};
use crate::ui::theme;

pub fn render_dialog(f: &mut Frame, area: Rect, dialog: &Dialog) {
    match dialog {
        Dialog::Text {
            title,
            lines,
            scroll,
        } => {
            let width = area.width.saturating_sub(4).clamp(1, 110).min(area.width);
            let inner = usize::from(width.saturating_sub(2)).max(1);
            let wrapped: usize = lines
                .iter()
                .map(|l| l.chars().count().max(1).div_ceil(inner))
                .sum();
            let rect = centered(area, width, wrapped + 2);
            f.render_widget(Clear, rect);
            f.render_widget(
                Paragraph::new(
                    lines
                        .iter()
                        .map(|l| Line::from(l.as_str()))
                        .collect::<Vec<_>>(),
                )
                .wrap(Wrap { trim: false })
                .scroll((u16::try_from(*scroll).unwrap_or(u16::MAX), 0))
                .block(frame(title, " Esc closes  ↑↓ scroll ")),
                rect,
            );
        }
        Dialog::TagList { items, selected } => render_tag_list(f, area, items, *selected),
        Dialog::TagEdit {
            dag_id,
            tags,
            selected,
            input,
        } => render_tag_edit(f, area, dag_id, tags, *selected, input.as_deref()),
    }
}

fn frame<'a>(title: &str, hint: &'a str) -> Block<'a> {
    Block::default()
        .borders(Borders::ALL)
        .title(format!(" {title} "))
        .title_bottom(Line::styled(hint.to_string(), theme::DIM))
        .border_style(theme::HEADER)
}

/// A box of `height` lines (limited to the screen) in the middle of `area`.
fn centered(area: Rect, width: u16, height: usize) -> Rect {
    let height = u16::try_from(height)
        .unwrap_or(u16::MAX)
        .min(area.height.saturating_sub(2).max(1))
        .min(area.height);
    Rect {
        x: area.x + area.width.saturating_sub(width) / 2,
        y: area.y + area.height.saturating_sub(height) / 2,
        width,
        height,
    }
}

/// The window of `len` lines that keeps `selected` in view in `room` lines.
fn window(len: usize, selected: usize, room: usize) -> std::ops::Range<usize> {
    let start = (selected + 1)
        .saturating_sub(room.max(1))
        .min(len.saturating_sub(room));
    start..(start + room).min(len)
}

fn render_tag_list(f: &mut Frame, area: Rect, items: &[(String, usize)], selected: usize) {
    let label = items
        .iter()
        .map(|(l, _)| l.chars().count())
        .max()
        .unwrap_or(0);
    let width = u16::try_from(label + 12)
        .unwrap_or(u16::MAX)
        .clamp(34, 60)
        .min(area.width);
    let rect = centered(area, width, items.len().max(1) + 2);
    let room = usize::from(rect.height.saturating_sub(2));
    let lines: Vec<Line> = if items.is_empty() {
        vec![Line::styled(
            "No tags yet. Press T on a DAG to add one.",
            theme::DIM,
        )]
    } else {
        window(items.len(), selected, room)
            .map(|i| {
                let (name, count) = &items[i];
                let text = format!(" {name:<label$}  {count:>4} ");
                if i == selected {
                    let inner = usize::from(rect.width.saturating_sub(2));
                    Line::styled(format!("{text:<inner$}"), theme::SELECTED)
                } else {
                    Line::from(text)
                }
            })
            .collect()
    };
    f.render_widget(Clear, rect);
    f.render_widget(
        Paragraph::new(lines).block(frame("Tags", " ↑↓ move  ⏎ filter  Esc closes ")),
        rect,
    );
}

fn render_tag_edit(
    f: &mut Frame,
    area: Rect,
    dag_id: &str,
    tags: &[String],
    selected: usize,
    input: Option<&str>,
) {
    let mut lines: Vec<Line> = if tags.is_empty() {
        vec![Line::styled(" No local tags.", theme::DIM)]
    } else {
        tags.iter()
            .enumerate()
            .map(|(i, t)| {
                if i == selected && input.is_none() {
                    Line::styled(format!(" {t} "), theme::SELECTED)
                } else {
                    Line::from(format!(" {t}"))
                }
            })
            .collect()
    };
    if let Some(text) = input {
        lines.push(Line::default());
        lines.push(Line::from(format!(" New tag: {text}█")));
    }
    let hint = if input.is_some() {
        " ⏎ add  Esc cancels "
    } else {
        " a add  d remove  ↑↓ move  Esc saves "
    };
    let width = u16::try_from(dag_id.chars().count() + 24)
        .unwrap_or(u16::MAX)
        .clamp(40, 80)
        .min(area.width);
    let rect = centered(area, width, lines.len() + 2);
    f.render_widget(Clear, rect);
    f.render_widget(
        Paragraph::new(lines).block(frame(&format!("Local tags: {dag_id}"), hint)),
        rect,
    );
}

pub fn render_help(f: &mut Frame, area: Rect, model: &Model) {
    let move_keys = if model.ui.vim_mode {
        "↑/↓ or j/k"
    } else {
        "↑/↓"
    };
    let rows = [
        (move_keys, "move (PgUp/PgDn page, g/G first or last)"),
        ("Enter", "open a DAG, or show an import error"),
        ("P", "hide or show paused DAGs"),
        (
            "1-9, 0",
            "filter to the Nth tag in the tag row, or clear it",
        ),
        ("#", "list every tag"),
        ("T", "edit this DAG's local tags"),
        (
            "R X E [ ]",
            "on a DAG: templates, XCom, events, tries (PgUp/PgDn scroll)",
        ),
        (
            if model.ui.vim_mode { "L log" } else { "l log" },
            "on a task: open its log (e error, f follow, o pager)",
        ),
        ("c", "on a DAG: its deployed source and local imports"),
        ("i", "next instance (Alt-1 to Alt-9 jump)"),
        ("r", "check the selected instance again"),
        ("S", "show or hide the startup check"),
        ("z", "switch between UTC and local time"),
        ("?", "show or hide this help"),
        ("Esc or q", "close help, or quit"),
    ];
    let mut lines: Vec<Line> = rows
        .iter()
        .map(|(key, what)| Line::from(format!("{key:<12}{what}")))
        .collect();
    lines.push(Line::default());
    lines.push(Line::styled("Instances", theme::HEADER));
    for instance in &model.instances {
        let version = match &instance.status {
            InstanceStatus::Ok { version, .. } => format!("Airflow {version}"),
            _ => "not connected".to_string(),
        };
        lines.push(Line::from(format!("  {}  {version}", instance.name)));
        if let Some(warning) = &instance.version_warning {
            lines.push(Line::styled(format!("    {warning}"), theme::WARNING));
        }
    }
    lines.push(Line::styled("Press Esc to close.", theme::DIM));

    let width = 68.min(area.width);
    let height = (lines.len() as u16 + 2).min(area.height);
    let rect = Rect {
        x: area.x + area.width.saturating_sub(width) / 2,
        y: area.y + area.height.saturating_sub(height) / 2,
        width,
        height,
    };
    f.render_widget(Clear, rect);
    f.render_widget(
        Paragraph::new(lines).block(
            Block::default()
                .borders(Borders::ALL)
                .title(" Keys ")
                .border_style(theme::HEADER),
        ),
        rect,
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ui::testing::render_to_string;

    #[test]
    fn tag_list_shows_names_and_counts_and_marks_the_selection() {
        let dialog = Dialog::TagList {
            items: vec![("prices".into(), 12), ("reports".into(), 3)],
            selected: 1,
        };
        let out = render_to_string(60, 12, |f| render_dialog(f, f.area(), &dialog));
        assert!(out.contains("prices") && out.contains("12"), "{out}");
        assert!(out.contains("Esc closes"), "{out}");
    }

    #[test]
    fn a_long_tag_list_scrolls_to_keep_the_selection_visible() {
        let items: Vec<_> = (0..40).map(|i| (format!("tag{i:02}"), 1)).collect();
        let dialog = Dialog::TagList {
            items,
            selected: 35,
        };
        let out = render_to_string(60, 10, |f| render_dialog(f, f.area(), &dialog));
        assert!(out.contains("tag35") && !out.contains("tag00"), "{out}");
    }

    #[test]
    fn tag_editor_shows_the_name_field_while_typing() {
        let dialog = Dialog::TagEdit {
            dag_id: "daily_raw".into(),
            tags: vec!["mine".into()],
            selected: 0,
            input: Some("ab".into()),
        };
        let out = render_to_string(80, 14, |f| render_dialog(f, f.area(), &dialog));
        assert!(out.contains("Local tags: daily_raw"), "{out}");
        assert!(out.contains("New tag: ab"), "{out}");
        assert!(out.contains("Esc cancels"), "{out}");
    }

    #[test]
    fn dialogs_draw_on_a_tiny_screen() {
        for dialog in [
            Dialog::TagList {
                items: Vec::new(),
                selected: 0,
            },
            Dialog::TagEdit {
                dag_id: "x".into(),
                tags: Vec::new(),
                selected: 0,
                input: None,
            },
        ] {
            render_to_string(20, 5, |f| render_dialog(f, f.area(), &dialog));
        }
    }
}
