use ratatui::{
    Frame,
    layout::Rect,
    style::{Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Clear, Paragraph, Wrap},
};

use crate::logic::banner::instance_status;
use crate::logic::format::short_duration;
use crate::logic::keys::{HelpLine, ScreenKind, help_lines, help_rows, shown_keys};
use crate::model::{Dialog, Model, PauseDialog};
use crate::ui::frame::fit_spans;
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
        // Needs the model; see `render_instances`.
        Dialog::Instances { .. } => {}
        Dialog::TagList { items, selected } => render_tag_list(f, area, items, *selected),
        Dialog::TagEdit {
            dag_id,
            from_dag,
            tags,
            selected,
            input,
        } => render_tag_edit(f, area, dag_id, from_dag, tags, *selected, input.as_deref()),
        Dialog::Pause(d) => render_pause(f, area, d),
    }
}

pub(super) fn frame<'a>(title: &str, hint: &'a str) -> Block<'a> {
    Block::default()
        .borders(Borders::ALL)
        .title(format!(" {title} "))
        .title_bottom(Line::styled(hint.to_string(), theme::SECONDARY))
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

fn render_tag_list(f: &mut Frame, area: Rect, items: &[(String, usize, bool)], selected: usize) {
    let label = items
        .iter()
        .map(|(l, ..)| l.chars().count())
        .max()
        .unwrap_or(0);
    const EMPTY: &str = " No tags yet. Press T on a DAG to add a local tag. ";
    let inner = if items.is_empty() {
        EMPTY.chars().count()
    } else {
        label + 10
    };
    let width = u16::try_from(inner + 2)
        .unwrap_or(u16::MAX)
        .clamp(34, 60)
        .min(area.width);
    let rect = centered(area, width, items.len().max(1) + 2);
    let room = usize::from(rect.height.saturating_sub(2));
    let lines: Vec<Line> = if items.is_empty() {
        vec![Line::styled(EMPTY, theme::SECONDARY)]
    } else {
        window(items.len(), selected, room)
            .map(|i| {
                let (name, count, local) = &items[i];
                let name_part = format!(" {name:<label$}");
                let rest = format!("  {count:>4} ");
                let name_style = if *local {
                    theme::LOCAL_TAG
                } else {
                    Style::new()
                };
                if i == selected {
                    let inner = usize::from(rect.width.saturating_sub(2));
                    let pad = inner.saturating_sub(name_part.chars().count());
                    Line::from(vec![
                        Span::styled(name_part, name_style.patch(theme::SELECTED)),
                        Span::styled(format!("{rest:<pad$}"), theme::SELECTED),
                    ])
                } else {
                    Line::from(vec![Span::styled(name_part, name_style), Span::raw(rest)])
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

pub fn render_instances(f: &mut Frame, area: Rect, model: &Model, selected: usize) {
    let rows: Vec<(String, String, bool)> = model
        .instances
        .iter()
        .map(|i| {
            let stale_age = i.stale.then_some(i.last_refreshed).flatten().map(|at| {
                format!(
                    "{} ago",
                    short_duration((model.now - at).num_seconds().max(0) as f64)
                )
            });
            let status = instance_status(&i.status, i.failing_count(), stale_age.as_deref());
            (i.name.clone(), status, i.production)
        })
        .collect();
    let label = rows
        .iter()
        .map(|(n, _, _)| n.chars().count())
        .max()
        .unwrap_or(0);
    let text = rows
        .iter()
        .map(|(_, s, _)| s.chars().count())
        .max()
        .unwrap_or(0);
    let width = u16::try_from(label + text + 8)
        .unwrap_or(u16::MAX)
        .clamp(40, 80)
        .min(area.width);
    let rect = centered(area, width, rows.len().max(1) + 2);
    let room = usize::from(rect.height.saturating_sub(2));
    let inner = usize::from(rect.width.saturating_sub(2));
    let lines: Vec<Line> = window(rows.len(), selected, room)
        .map(|i| {
            let (name, status, production) = &rows[i];
            let mark = if i == model.selected { '●' } else { ' ' };
            let line = format!(" {mark} {name:<label$}  {status}");
            let chosen = i == selected;
            let line = if chosen {
                format!("{line:<inner$}")
            } else {
                line
            };
            let style = match (*production, chosen) {
                (true, true) => theme::PRODUCTION.add_modifier(Modifier::REVERSED),
                (true, false) => theme::PRODUCTION,
                (false, true) => theme::SELECTED,
                (false, false) => Style::default(),
            };
            Line::styled(line, style)
        })
        .collect();
    f.render_widget(Clear, rect);
    f.render_widget(
        Paragraph::new(lines).block(frame("Instances", " ↑↓ move  ⏎ switch  Esc closes ")),
        rect,
    );
}

fn render_tag_edit(
    f: &mut Frame,
    area: Rect,
    dag_id: &str,
    from_dag: &[String],
    tags: &[String],
    selected: usize,
    input: Option<&str>,
) {
    let from_line = if from_dag.is_empty() {
        " No tags in the DAG file.".to_string()
    } else {
        format!(" From the DAG file: {}", from_dag.join(", "))
    };
    let from_width = from_line.chars().count() + 3;
    let mut lines = vec![Line::default(), Line::default()];
    lines.extend(if tags.is_empty() {
        vec![Line::styled(" No local tags.", theme::SECONDARY)]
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
    });
    if let Some(text) = input {
        lines.push(Line::default());
        lines.push(Line::from(format!(" New tag: {text}█")));
    }
    let hint = if input.is_some() {
        " ⏎ add  Esc cancels "
    } else {
        " a add  d remove  ↑↓ move  Esc saves "
    };
    let width = u16::try_from((dag_id.chars().count() + 24).max(from_width))
        .unwrap_or(u16::MAX)
        .clamp(40, 80)
        .min(area.width);
    let inner = usize::from(width.saturating_sub(2));
    lines[0] = fit_spans(vec![Span::styled(from_line, theme::SECONDARY)], inner);
    let rect = centered(area, width, lines.len() + 2);
    f.render_widget(Clear, rect);
    f.render_widget(
        Paragraph::new(lines).block(frame(&format!("Local tags: {dag_id}"), hint)),
        rect,
    );
}

/// The pause dialog's bottom hint. The keys box shows it too, trimmed.
pub fn pause_hint(d: &PauseDialog) -> String {
    let verb = if d.pause { "pause" } else { "unpause" };
    if d.sending {
        " Esc hides this ".to_string()
    } else if d.production {
        format!(" y {verb}   any other key cancels ")
    } else {
        format!(" y or ⏎ {verb}   Esc cancel ")
    }
}

fn render_pause(f: &mut Frame, area: Rect, d: &PauseDialog) {
    let (verb, name) = if d.production {
        (
            if d.pause { "Pause" } else { "Unpause" },
            d.instance_name.to_uppercase(),
        )
    } else {
        (
            if d.pause { "Pause" } else { "Unpause" },
            d.instance_name.clone(),
        )
    };
    let mut lines = vec![
        Line::from(format!(" {verb} {}?", d.dag_id)),
        Line::default(),
    ];
    if d.pause {
        lines.push(Line::from(" No new runs start while it is paused."));
        lines.push(Line::from(" Runs already going will finish."));
    } else {
        lines.push(Line::from(" Airflow starts scheduling it again."));
        if d.catchup == Some(true) {
            lines.push(Line::from(
                " Catchup is on. Airflow may start a run for every interval it missed while paused.",
            ));
        }
    }
    if d.sending {
        lines.push(Line::default());
        lines.push(Line::from(" Sending…"));
    }
    let width = area.width.saturating_sub(4).clamp(1, 72).min(area.width);
    let inner = usize::from(width.saturating_sub(2)).max(1);
    let rows: usize = lines.iter().map(|l| l.width().max(1).div_ceil(inner)).sum();
    let rect = centered(area, width, rows + 2);
    let hint = pause_hint(d);
    let mut block = frame(&format!("{verb} on {name}"), &hint);
    if d.production {
        block = block
            .border_style(theme::PRODUCTION)
            .title_style(theme::PRODUCTION);
    }
    f.render_widget(Clear, rect);
    f.render_widget(
        Paragraph::new(lines)
            .wrap(Wrap { trim: false })
            .block(block),
        rect,
    );
}

/// The help for the screen under it, inside the main box. It scrolls when it is taller than the room.
pub fn render_help(f: &mut Frame, area: Rect, model: &Model) {
    let area = Block::bordered().inner(area);
    let width = 68.min(area.width);
    let inner = usize::from(width.saturating_sub(2));
    let kind = ScreenKind::of(model);
    let lines: Vec<Line> = help_lines(&shown_keys(model), &kind.everywhere())
        .into_iter()
        .flat_map(|line| match line {
            HelpLine::Heading(text) => vec![Line::styled(
                text,
                theme::HEADER.add_modifier(Modifier::BOLD),
            )],
            HelpLine::Key(hint) => help_rows(&hint, inner)
                .into_iter()
                .map(Line::from)
                .collect(),
            HelpLine::Blank => vec![Line::default()],
        })
        .collect();

    let height = (lines.len() as u16 + 2).min(area.height);
    let rect = Rect {
        x: area.x + area.width.saturating_sub(width) / 2,
        y: area.y + area.height.saturating_sub(height) / 2,
        width,
        height,
    };
    let room = usize::from(height.saturating_sub(2));
    let scroll = model
        .ui
        .help_scroll
        .get()
        .min(lines.len().saturating_sub(room));
    model.ui.help_scroll.set(scroll);
    let hint = if lines.len() > room {
        " ↑↓ scroll  Esc closes "
    } else {
        " Esc closes "
    };
    f.render_widget(Clear, rect);
    f.render_widget(
        Paragraph::new(lines)
            .scroll((u16::try_from(scroll).unwrap_or(u16::MAX), 0))
            .block(frame("Help", hint)),
        rect,
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ui::testing::{render_to_buffer, render_to_string};
    use ratatui::style::{Color, Modifier};

    fn find(b: &ratatui::buffer::Buffer, needle: &str) -> (u16, u16) {
        (0..b.area.height)
            .find_map(|y| {
                let row: String = (0..b.area.width).map(|x| b[(x, y)].symbol()).collect();
                row.find(needle)
                    .map(|at| (row[..at].chars().count() as u16, y))
            })
            .unwrap_or_else(|| panic!("{needle:?} not drawn"))
    }

    fn pause_dialog(production: bool, pause: bool, catchup: Option<bool>, sending: bool) -> Dialog {
        Dialog::Pause(crate::model::PauseDialog {
            instance: 0,
            instance_name: "demo-prod".into(),
            production,
            dag_id: "weather_daily".into(),
            pause,
            catchup,
            sending,
        })
    }

    #[test]
    fn a_production_pause_dialog_is_red_and_names_the_instance_in_capitals() {
        let d = pause_dialog(true, true, None, false);
        let b = render_to_buffer(90, 14, |f| render_dialog(f, f.area(), &d));
        let out = render_to_string(90, 14, |f| render_dialog(f, f.area(), &d));
        assert!(out.contains("Pause on DEMO-PROD"), "{out}");
        assert!(out.contains("Pause weather_daily?"), "{out}");
        assert!(
            out.contains("No new runs start while it is paused."),
            "{out}"
        );
        assert!(out.contains("Runs already going will finish."), "{out}");
        assert!(out.contains("y pause   any other key cancels"), "{out}");
        let (x, y) = find(&b, "┌");
        assert_eq!(b[(x, y)].fg, Color::Red);
        let (x, y) = find(&b, "Pause on");
        assert_eq!(b[(x, y)].fg, Color::Red);
    }

    #[test]
    fn a_plain_pause_dialog_uses_the_normal_frame() {
        let d = pause_dialog(false, true, None, false);
        let b = render_to_buffer(90, 14, |f| render_dialog(f, f.area(), &d));
        let out = render_to_string(90, 14, |f| render_dialog(f, f.area(), &d));
        assert!(out.contains("Pause on demo-prod"), "{out}");
        assert!(out.contains("y or ⏎ pause   Esc cancel"), "{out}");
        let (x, y) = find(&b, "┌");
        assert_eq!(b[(x, y)].fg, Color::Cyan);
    }

    #[test]
    fn unpause_warns_when_catchup_is_on() {
        const WARN: &str = "Catchup is on.";
        let draw = |catchup| {
            let d = pause_dialog(false, false, catchup, false);
            render_to_string(100, 14, |f| render_dialog(f, f.area(), &d))
        };
        let on = draw(Some(true));
        assert!(on.contains("Unpause on demo-prod"), "{on}");
        assert!(on.contains("Unpause weather_daily?"), "{on}");
        assert!(on.contains("Airflow starts scheduling it again."), "{on}");
        assert!(on.contains(WARN), "{on}");
        assert!(on.contains("y or ⏎ unpause"), "{on}");
        for off in [Some(false), None] {
            let out = draw(off);
            assert!(out.contains("Airflow starts scheduling it again."), "{out}");
            assert!(!out.contains(WARN), "{out}");
        }
    }

    #[test]
    fn a_sending_dialog_says_sending_and_only_esc() {
        let d = pause_dialog(true, true, None, true);
        let out = render_to_string(90, 14, |f| render_dialog(f, f.area(), &d));
        assert!(out.contains("Sending…"), "{out}");
        assert!(out.contains("Esc hides this"), "{out}");
        assert!(!out.contains("any other key"), "{out}");
    }

    #[test]
    fn tag_list_shows_names_and_counts_and_marks_the_selection() {
        let dialog = Dialog::TagList {
            items: vec![("prices".into(), 12, false), ("reports".into(), 3, false)],
            selected: 1,
        };
        let out = render_to_string(60, 12, |f| render_dialog(f, f.area(), &dialog));
        assert!(out.contains("prices") && out.contains("12"), "{out}");
        assert!(out.contains("Esc closes"), "{out}");
    }

    #[test]
    fn the_tag_list_draws_local_tags_magenta() {
        let dialog = Dialog::TagList {
            items: vec![("ops".into(), 3, false), ("mine".into(), 1, true)],
            selected: 0,
        };
        let b = render_to_buffer(60, 12, |f| render_dialog(f, f.area(), &dialog));
        let (x, y) = find(&b, "mine");
        assert_eq!(b[(x, y)].fg, Color::Magenta);
        let (x, y) = find(&b, "ops");
        assert_ne!(b[(x, y)].fg, Color::Magenta);
    }

    #[test]
    fn a_selected_local_tag_in_the_list_stays_magenta_and_reversed() {
        let dialog = Dialog::TagList {
            items: vec![("mine".into(), 1, true)],
            selected: 0,
        };
        let b = render_to_buffer(60, 12, |f| render_dialog(f, f.area(), &dialog));
        let (x, y) = find(&b, "mine");
        assert_eq!(b[(x, y)].fg, Color::Magenta);
        assert!(b[(x, y)].modifier.contains(Modifier::REVERSED));
    }

    #[test]
    fn a_long_tag_list_scrolls_to_keep_the_selection_visible() {
        let items: Vec<_> = (0..40).map(|i| (format!("tag{i:02}"), 1, false)).collect();
        let dialog = Dialog::TagList {
            items,
            selected: 35,
        };
        let out = render_to_string(60, 10, |f| render_dialog(f, f.area(), &dialog));
        assert!(out.contains("tag35") && !out.contains("tag00"), "{out}");
    }

    #[test]
    fn instance_list_marks_the_current_instance_and_shows_status() {
        let yaml = "instances:\n  - name: alpha\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n  - name: beta\n    kind: airflow\n    url: http://b\n    username: u\n    password: p\n    production: true\n";
        let config = crate::config::Config::from_yaml(yaml, &|_| None).unwrap();
        let mut model = Model::from_config(&config, chrono_tz::Tz::UTC);
        model.instances[1].status = crate::model::InstanceStatus::Failed("no answer".into());
        let out = render_to_string(60, 8, |f| render_instances(f, f.area(), &model, 1));
        assert!(out.contains("Instances"), "{out}");
        assert!(out.contains("● alpha  not checked yet"), "{out}");
        assert!(out.contains("  beta   failed · no answer"), "{out}");
    }

    #[test]
    fn the_tag_editor_shows_the_dag_files_tags() {
        let dialog = Dialog::TagEdit {
            dag_id: "daily_raw".into(),
            from_dag: vec!["ops".into(), "reports".into()],
            tags: vec!["mine".into()],
            selected: 0,
            input: None,
        };
        let out = render_to_string(80, 14, |f| render_dialog(f, f.area(), &dialog));
        let lines: Vec<&str> = out.lines().collect();
        let at = lines
            .iter()
            .position(|l| l.contains("│ From the DAG file: ops, reports"))
            .unwrap_or_else(|| panic!("{out}"));
        let blank = lines[at + 1].replace('│', "");
        assert!(blank.trim().is_empty(), "{out}");
        assert!(lines[at + 2].contains("│ mine"), "{out}");
        let b = render_to_buffer(80, 14, |f| render_dialog(f, f.area(), &dialog));
        let (x, y) = find(&b, "From the DAG file");
        assert_eq!(b[(x, y)].fg, crate::ui::theme::GRAY);
    }

    #[test]
    fn a_long_dag_file_line_ends_with_an_ellipsis() {
        let from_dag: Vec<String> = [
            "team:data-eng",
            "domain:finance",
            "tier:1",
            "source:salesforce",
            "schedule:daily",
            "pii",
        ]
        .map(String::from)
        .to_vec();
        let dialog = Dialog::TagEdit {
            dag_id: "daily_raw".into(),
            from_dag,
            tags: Vec::new(),
            selected: 0,
            input: None,
        };
        let out = render_to_string(120, 14, |f| render_dialog(f, f.area(), &dialog));
        let line = out
            .lines()
            .find(|l| l.contains("From the DAG file:"))
            .unwrap_or_else(|| panic!("{out}"));
        assert!(line.trim_end().ends_with("…│"), "{line}");
    }

    #[test]
    fn the_tag_editor_says_when_the_dag_file_has_no_tags() {
        let dialog = Dialog::TagEdit {
            dag_id: "daily_raw".into(),
            from_dag: Vec::new(),
            tags: Vec::new(),
            selected: 0,
            input: None,
        };
        let out = render_to_string(80, 14, |f| render_dialog(f, f.area(), &dialog));
        assert!(out.contains("│ No tags in the DAG file."), "{out}");
        assert!(out.contains("│ No local tags."), "{out}");
    }

    #[test]
    fn an_empty_tag_list_says_t_adds_a_local_tag() {
        let dialog = Dialog::TagList {
            items: Vec::new(),
            selected: 0,
        };
        let out = render_to_string(80, 14, |f| render_dialog(f, f.area(), &dialog));
        assert!(
            out.contains("No tags yet. Press T on a DAG to add a local tag."),
            "{out}"
        );
    }

    #[test]
    fn tag_editor_shows_the_name_field_while_typing() {
        let dialog = Dialog::TagEdit {
            dag_id: "daily_raw".into(),
            from_dag: Vec::new(),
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
                from_dag: Vec::new(),
                tags: Vec::new(),
                selected: 0,
                input: None,
            },
        ] {
            render_to_string(20, 5, |f| render_dialog(f, f.area(), &dialog));
        }
    }
}
