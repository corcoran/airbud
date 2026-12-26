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
use crate::model::ui::{ClearDialog, Preview, TriggerForm, TriggerStage};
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
        Dialog::Trigger(t) => render_trigger(f, area, t),
        Dialog::Clear(d) => render_clear(f, area, d),
        Dialog::Mark(d) => render_mark(f, area, d),
        Dialog::VariableEdit(d) => crate::ui::variable_dialogs::render_variable_edit(f, area, d),
        Dialog::VariableDelete(d) => {
            crate::ui::variable_dialogs::render_variable_delete(f, area, d);
        }
        Dialog::ConnectionEdit(d) => {
            crate::ui::connection_dialogs::render_connection_edit(f, area, d);
        }
        Dialog::ConnectionDelete(d) => {
            crate::ui::connection_dialogs::render_connection_delete(f, area, d);
        }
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
pub(super) fn centered(area: Rect, width: u16, height: usize) -> Rect {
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
pub(super) fn window(len: usize, selected: usize, room: usize) -> std::ops::Range<usize> {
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
                    short_duration((model.now - at).as_secs().max(0) as f64)
                )
            });
            let status =
                instance_status(&i.status, i.access, i.failing_count(), stale_age.as_deref());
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
        format!(" y {verb}  any other key cancels ")
    } else {
        format!(" y or ⏎ {verb}  Esc cancel ")
    }
}

/// The clear dialog's bottom hint. The keys box shows it too, trimmed.
pub fn clear_hint(d: &ClearDialog) -> &'static str {
    if d.sending {
        " Esc hides this "
    } else if d.production {
        " 1-2 choose  y clear  any other key cancels "
    } else {
        " 1-2 choose  y or ⏎ clear  Esc cancel "
    }
}

/// The mark dialog's bottom hint. The keys box shows it too, trimmed.
pub fn mark_hint(d: &crate::model::ui::MarkDialog) -> &'static str {
    if d.sending {
        " Esc hides this "
    } else if d.production {
        " 1-2 choose   y mark   any other key cancels "
    } else {
        " 1-2 choose   y or ⏎ mark   Esc cancel "
    }
}

/// The trigger form's bottom hint for its stage.
pub fn trigger_hint(t: &TriggerForm) -> &'static str {
    match t.stage {
        TriggerStage::Editing => " ⏎ trigger  Esc cancel ",
        TriggerStage::Summary => " y trigger  any other key goes back ",
        TriggerStage::Sending => " Esc hides this ",
    }
}

const TRIGGER_KEYS: &str = " ↑↓ field  Space toggle  ←→ choose  ^E edit as JSON ";

/// The keys box text while the trigger form is open.
pub fn trigger_legend(t: &TriggerForm) -> String {
    match t.stage {
        TriggerStage::Editing => format!("{}  {}", TRIGGER_KEYS.trim(), trigger_hint(t).trim()),
        _ => trigger_hint(t).trim().to_string(),
    }
}

fn render_trigger(f: &mut Frame, area: Rect, t: &TriggerForm) {
    let name = if t.production {
        t.instance_name.to_uppercase()
    } else {
        t.instance_name.clone()
    };
    let gray = theme::SECONDARY;
    let date = if t.logical_date.trim().is_empty() {
        format!("now ({})", t.zone)
    } else {
        format!("{} ({})", t.logical_date.trim(), t.zone)
    };
    let summary = t.stage == TriggerStage::Summary;
    let (title, body, focus) = if summary {
        let fields = t.fields.as_deref().unwrap_or_default();
        let conf = crate::logic::trigger::conf_json(fields, &t.other).unwrap_or_default();
        let mut lines = vec![
            Line::from(format!(" DAG           {}", t.dag_id)),
            Line::from(format!(" instance      {name}")),
            Line::from(format!(" logical date  {date}")),
            Line::from(format!(" note          {}", t.note.trim())),
            Line::default(),
            Line::from(" conf"),
        ];
        lines.extend(conf.lines().map(|l| Line::from(format!("   {l}"))));
        (format!("Trigger on {name}"), lines, None)
    } else {
        let (lines, focus) = trigger_rows(t, trigger_inner(area));
        (format!("Trigger {} on {name}", t.dag_id), lines, focus)
    };
    let mut pinned = Vec::new();
    if t.paused && t.stage == TriggerStage::Editing {
        pinned.push(Line::default());
        pinned.push(Line::styled(
            " This DAG is paused. The run waits in the queue until you unpause it.",
            theme::WARNING,
        ));
    }
    if let Some(error) = &t.error {
        pinned.push(Line::default());
        pinned.push(Line::styled(format!(" {error}"), theme::ERROR));
    }
    match t.stage {
        TriggerStage::Editing if t.fields.is_some() => {
            pinned.push(Line::default());
            pinned.push(Line::styled(TRIGGER_KEYS, gray));
        }
        TriggerStage::Sending => {
            pinned.push(Line::default());
            pinned.push(Line::from(" Sending…"));
        }
        _ => {}
    }
    let inner = trigger_inner(area);
    let width = u16::try_from(inner + 2).unwrap_or(u16::MAX).min(area.width);
    let rows_of = |l: &Line| l.width().max(1).div_ceil(inner);
    // `centered` keeps a dialog two rows short of the screen; two more are its borders
    let room = usize::from(area.height.saturating_sub(4)).max(1);
    let budget = room.saturating_sub(pinned.iter().map(rows_of).sum());
    let mut lines = if summary {
        scrolled(body, t.scroll, budget, rows_of)
    } else {
        around(body, focus, budget, rows_of)
    };
    lines.extend(pinned);
    let rows: usize = lines.iter().map(rows_of).sum();
    let rect = centered(area, width, rows.min(room) + 2);
    let mut block = frame(&title, trigger_hint(t));
    if t.production {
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

/// As many of `lines` as fit in `budget` rows, keeping line `focus` in view,
/// with a gray mark where lines are left out above or below.
pub(super) fn around(
    lines: Vec<Line<'static>>,
    focus: Option<usize>,
    budget: usize,
    rows_of: impl Fn(&Line) -> usize,
) -> Vec<Line<'static>> {
    if lines.iter().map(&rows_of).sum::<usize>() <= budget {
        return lines;
    }
    let focus = focus.unwrap_or(0).min(lines.len().saturating_sub(1));
    let fits = |start: usize| {
        let mut room = budget.saturating_sub(1 + usize::from(start > 0));
        let mut end = start;
        while end < lines.len() && rows_of(&lines[end]) <= room {
            room -= rows_of(&lines[end]);
            end += 1;
        }
        end
    };
    let mut start = 0;
    while start < focus && fits(start) <= focus {
        start += 1;
    }
    let end = fits(start).max(start + 1).min(lines.len());
    let mark = |text: &str| Line::styled(format!("   {text}"), theme::SECONDARY);
    let mut out = Vec::new();
    if start > 0 {
        out.push(mark("↑ more above"));
    }
    out.extend(lines[start..end].iter().cloned());
    if end < lines.len() {
        out.push(mark("↓ more below"));
    }
    out
}

/// `line`, or its start ending in `…` when it needs more than `room` rows. The
/// cut text keeps the line's style, not its spans' own.
fn cut_to(line: Line<'static>, room: usize, rows_of: &impl Fn(&Line) -> usize) -> Line<'static> {
    if rows_of(&line) <= room {
        return line;
    }
    let mut text: String = line.spans.iter().map(|s| s.content.as_ref()).collect();
    while !text.is_empty() && rows_of(&Line::from(format!("{text}…"))) > room {
        text.pop();
    }
    text.push('…');
    Line::from(text).style(line.style)
}

/// `lines` from `scroll` on, as many as fit in `budget` rows, with a gray line
/// that says how many are left and that ↑↓ scroll. The window never runs past
/// the end.
pub(super) fn scrolled(
    lines: Vec<Line<'static>>,
    scroll: usize,
    budget: usize,
    rows_of: impl Fn(&Line) -> usize,
) -> Vec<Line<'static>> {
    if lines.iter().map(&rows_of).sum::<usize>() <= budget {
        return lines;
    }
    let room = budget.saturating_sub(1).max(1);
    let lines: Vec<Line<'static>> = lines
        .into_iter()
        .map(|l| cut_to(l, room, &rows_of))
        .collect();
    let mut last_start = lines.len();
    let mut used = 0;
    while last_start > 0 && used + rows_of(&lines[last_start - 1]) <= room {
        last_start -= 1;
        used += rows_of(&lines[last_start]);
    }
    let start = scroll.min(last_start);
    let mut end = start;
    let mut used = 0;
    while end < lines.len() && used + rows_of(&lines[end]) <= room {
        used += rows_of(&lines[end]);
        end += 1;
    }
    let mut out: Vec<Line<'static>> = lines[start..end].to_vec();
    let note = if end < lines.len() {
        format!("   ↓ {} more lines · ↑↓ scroll", lines.len() - end)
    } else {
        format!("   ↑ {start} more lines above · ↑↓ scroll")
    };
    out.push(Line::styled(note, theme::SECONDARY));
    out
}

/// The columns inside the trigger form's box on `area`.
fn trigger_inner(area: Rect) -> usize {
    let width = area.width.saturating_sub(4).clamp(1, 115).min(area.width);
    usize::from(width.saturating_sub(2)).max(1)
}

/// The fewest columns a hint or description keeps under the hint column.
/// With less room they start at the left edge and wrap there.
const HINT_ROOM: usize = 20;

/// The columns the value column leaves for the hints when it can.
const VALUE_HINT_ROOM: usize = 30;

/// The form's rows (the params, the other-conf line, then the run's fields)
/// and which of them is the focused field. Hints and descriptions wrap to
/// `inner` columns under the hint column.
fn trigger_rows(t: &TriggerForm, inner: usize) -> (Vec<Line<'static>>, Option<usize>) {
    use crate::logic::trigger::FieldKind;
    let gray = theme::SECONDARY;
    let Some(fields) = &t.fields else {
        return (vec![Line::styled(" Loading params…", gray)], None);
    };
    let other_label = if fields.is_empty() {
        "conf"
    } else {
        "other conf"
    };
    let label_width = fields
        .iter()
        .map(|p| p.name.chars().count())
        .chain([other_label.len(), "logical date".len()])
        .max()
        .unwrap_or(0);
    let value_of = |p: &crate::logic::trigger::ParamField| match &p.kind {
        FieldKind::Bool => if p.on { "[x]" } else { "[ ]" }.to_string(),
        FieldKind::Choice(_) => format!("‹{}›", p.text),
        _ => p.text.clone(),
    };
    let typable = |p: &crate::logic::trigger::ParamField| {
        matches!(
            p.kind,
            FieldKind::Text | FieldKind::Integer | FieldKind::Number | FieldKind::List(_)
        )
    };
    // Sized by the box, not the values, so typing never moves the hints. A
    // longer value scrolls inside the column.
    let value_width = (inner / 3)
        .min(inner.saturating_sub(label_width + 6 + VALUE_HINT_ROOM))
        .max(12);
    let hanging = |text: &str, inner: usize| -> Vec<String> {
        let at = label_width + value_width + 6;
        if text.is_empty() {
            return Vec::new();
        }
        if inner < at + HINT_ROOM {
            return vec![text.to_string()];
        }
        one_row_each(Line::from(text.to_string()), inner - at)
            .into_iter()
            .enumerate()
            .map(|(i, l)| {
                let piece: String = l.spans.iter().map(|s| s.content.as_ref()).collect();
                let pad = if i == 0 { 0 } else { at };
                format!("{:pad$}{piece}", "")
            })
            .collect()
    };
    let row = |focused: bool, label: &str, value: String, cursor: bool, hint: &str| {
        let mark = if focused { "▸" } else { " " };
        let value = if focused && cursor {
            format!("{value}_")
        } else {
            value
        };
        let len = value.chars().count();
        let value = if len <= value_width {
            value
        } else if focused {
            let tail: String = value.chars().skip(len + 1 - value_width).collect();
            format!("…{tail}")
        } else {
            let head: String = value.chars().take(value_width - 1).collect();
            format!("{head}…")
        };
        let name = format!("{mark} {label:<label_width$}");
        let name = if focused {
            Span::styled(name, theme::SELECTED)
        } else {
            Span::raw(name)
        };
        let mut hint = hanging(hint, inner).into_iter();
        let mut out = vec![Line::from(vec![
            Span::raw(" "),
            name,
            Span::raw(format!("  {value:<value_width$} ")),
            Span::raw(hint.next().unwrap_or_default()),
        ])];
        out.extend(hint.map(Line::from));
        out
    };
    let indent = " ".repeat(label_width + value_width + 6);
    let mut lines = Vec::new();
    if !fields.is_empty() {
        lines.push(Line::from(" Params"));
    }
    for (i, p) in fields.iter().enumerate() {
        lines.extend(row(t.focus == i, &p.name, value_of(p), typable(p), &p.hint));
        let under = |text: &str| {
            hanging(text, inner)
                .into_iter()
                .map(|piece| format!("{indent}{}", piece.trim_start()))
                .collect::<Vec<_>>()
        };
        if let Some(d) = &p.description {
            lines.extend(under(d).into_iter().map(|l| Line::styled(l, gray)));
        }
        let default = match (&p.kind, &p.default) {
            (_, serde_json::Value::Null) => "none".to_string(),
            (_, serde_json::Value::String(s)) => s.clone(),
            (_, serde_json::Value::Array(items)) if items.is_empty() => "empty list".to_string(),
            (FieldKind::List(item), serde_json::Value::Array(items)) => {
                crate::logic::trigger::list_text(*item, items).unwrap_or_default()
            }
            (_, v) => v.to_string(),
        };
        lines.extend(
            under(&format!("default: {default}"))
                .into_iter()
                .map(|l| Line::styled(l, gray)),
        );
    }
    let n = fields.len();
    let other_hint = if fields.is_empty() {
        ""
    } else {
        "keys no param declares"
    };
    lines.extend(row(
        t.focus == n,
        other_label,
        t.other.clone(),
        true,
        other_hint,
    ));
    lines.push(Line::default());
    lines.push(Line::from(" Run"));
    let date_value = if t.logical_date.is_empty() && t.focus != n + 1 {
        format!("now ({})", t.zone)
    } else {
        t.logical_date.clone()
    };
    let date_hint = if t.focus == n + 1 {
        format!("YYYY-MM-DD HH:MM in {}", t.zone)
    } else {
        String::new()
    };
    lines.extend(row(
        t.focus == n + 1,
        "logical date",
        date_value,
        true,
        &date_hint,
    ));
    lines.extend(row(t.focus == n + 2, "note", t.note.clone(), true, ""));
    let focus = lines.iter().position(|l| {
        l.spans
            .get(1)
            .is_some_and(|span| span.content.starts_with('▸'))
    });
    (lines, focus)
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
        lines.push(Line::from(" Runs that already started will finish."));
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

/// The clear dialog: what it clears, the two choices, then Airflow's preview.
/// The preview's task list scrolls when it doesn't fit; the rest stays.
fn render_clear(f: &mut Frame, area: Rect, d: &ClearDialog) {
    use crate::logic::clear::{PreviewRow, choices, nothing_text};
    let name = if d.production {
        d.instance_name.to_uppercase()
    } else {
        d.instance_name.clone()
    };
    let mut header = format!(" {} · run {}", d.dag_id, d.run_label);
    if let Some(task) = &d.task_id {
        header.push_str(&format!(" · {task}"));
    }
    let options = choices(d.task_id.is_some());
    let mut top = vec![Line::from(header), Line::default()];
    for (i, choice) in options.iter().enumerate() {
        let mark = if i == d.choice { "▸" } else { " " };
        top.push(Line::from(format!(" {mark} {}  {}", i + 1, choice.label())));
    }
    top.push(Line::default());
    let mut list = Vec::new();
    match &d.preview {
        Preview::Asking => top.push(Line::from(" Asking Airflow…")),
        Preview::Failed(why) => top.push(Line::styled(format!(" {why}"), theme::ERROR)),
        Preview::Rows(rows) if rows.is_empty() => {
            top.push(Line::from(format!(" {}", nothing_text(options[d.choice]))));
        }
        Preview::Rows(rows) => {
            top.push(Line::from(match rows.len() {
                1 => " This task will run again:".to_string(),
                n => format!(" These {n} tasks will run again:"),
            }));
            let label = |r: &PreviewRow| match r.count {
                1 => r.task_id.clone(),
                n => format!("{} ×{n}", r.task_id),
            };
            let state = |r: &PreviewRow| {
                r.state
                    .as_ref()
                    .and_then(|s| s.as_str())
                    .unwrap_or("")
                    .to_string()
            };
            let name_w = rows
                .iter()
                .map(|r| label(r).chars().count())
                .max()
                .unwrap_or(0);
            let state_w = rows.iter().map(|r| state(r).len()).max().unwrap_or(0);
            for r in rows {
                let mut spans = vec![Span::raw(format!(
                    "   {:<name_w$}  {:<state_w$}",
                    label(r),
                    state(r)
                ))];
                if let Some(warning) = r.warning {
                    spans.push(Span::styled(format!("  {warning}"), theme::SECONDARY));
                }
                list.push(Line::from(spans));
            }
        }
    }
    let mut bottom = Vec::new();
    if d.mapped {
        bottom.push(Line::default());
        bottom.push(Line::from(
            " Airflow clears every mapped instance of this task in this run.",
        ));
    }
    if d.sending {
        bottom.push(Line::default());
        bottom.push(Line::from(" Sending…"));
    }
    let width = area.width.saturating_sub(4).clamp(1, 80).min(area.width);
    let (lines, rect) = scrolling_dialog(area, width, d.scroll, top, list, bottom);
    let mut block = frame(&format!("Clear on {name}"), clear_hint(d));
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

/// `line` cut at spaces into pieces at most `width` columns wide. Each piece
/// keeps the line's style and its spans' own. A word wider than `width` is cut
/// anywhere.
pub(super) fn one_row_each(line: Line<'static>, width: usize) -> Vec<Line<'static>> {
    let columns = |c: char| Span::raw(c.to_string()).width();
    let mut rest: Vec<(char, Style)> = line
        .spans
        .iter()
        .flat_map(|s| s.content.chars().map(move |c| (c, s.style)))
        .collect();
    let piece = |chars: &[(char, Style)]| {
        let mut spans: Vec<Span<'static>> = Vec::new();
        for &(c, style) in chars {
            match spans.last_mut() {
                Some(last) if last.style == style => last.content.to_mut().push(c),
                _ => spans.push(Span::styled(c.to_string(), style)),
            }
        }
        Line::from(spans).style(line.style)
    };
    let mut out = Vec::new();
    loop {
        let mut used = 0;
        let mut fit = 0;
        while fit < rest.len() && (fit == 0 || used + columns(rest[fit].0) <= width) {
            used += columns(rest[fit].0);
            fit += 1;
        }
        if fit == rest.len() {
            break;
        }
        let cut = if rest[fit].0 == ' ' {
            fit
        } else {
            rest[..fit]
                .iter()
                .rposition(|(c, _)| *c == ' ')
                .filter(|at| *at > 0)
                .unwrap_or(fit)
        };
        out.push(piece(&rest[..cut]));
        rest.drain(..cut);
        while rest.first().is_some_and(|(c, _)| *c == ' ') {
            rest.remove(0);
        }
    }
    out.push(piece(&rest));
    out
}

/// The lines and box of a dialog `width` wide whose `list` scrolls between
/// `top` and `bottom`, each line cut to one row first. On a terminal too short
/// for the list to scroll on its own, the box takes the whole height, the
/// header (the lines of `top` before its first blank line) stays, and the rest
/// scrolls as one block.
fn scrolling_dialog(
    area: Rect,
    width: u16,
    scroll: usize,
    top: Vec<Line<'static>>,
    list: Vec<Line<'static>>,
    bottom: Vec<Line<'static>>,
) -> (Vec<Line<'static>>, Rect) {
    let inner = usize::from(width.saturating_sub(2)).max(1);
    let cut = |lines: Vec<Line<'static>>| -> Vec<Line<'static>> {
        lines
            .into_iter()
            .flat_map(|l| one_row_each(l, inner))
            .collect()
    };
    let (top, list, bottom) = (cut(top), cut(list), cut(bottom));
    // `centered` keeps a dialog two rows short of the screen; two more are its borders
    let room = usize::from(area.height.saturating_sub(4)).max(1);
    let fixed = top.len() + bottom.len();
    let list_budget = room.saturating_sub(fixed);
    if fixed + list.len() <= room || (!list.is_empty() && list_budget >= 2) {
        let mut lines = top;
        lines.extend(scrolled(list, scroll, list_budget, |_| 1));
        lines.extend(bottom);
        let rect = centered(area, width, lines.len().min(room) + 2);
        return (lines, rect);
    }
    let room = usize::from(area.height.saturating_sub(2)).max(1);
    let mut top = top;
    let head_len = top.iter().position(|l| l.width() == 0).unwrap_or(1);
    let mut body = top.split_off(head_len);
    body.extend(list);
    body.extend(bottom);
    let mut lines = if room >= head_len + 2 {
        top
    } else {
        body.splice(0..0, top);
        Vec::new()
    };
    let budget = room - lines.len();
    lines.extend(scrolled(body, scroll, budget, |_| 1));
    let height = u16::try_from(lines.len() + 2)
        .unwrap_or(u16::MAX)
        .min(area.height);
    let rect = Rect {
        x: area.x + area.width.saturating_sub(width) / 2,
        y: area.y + area.height.saturating_sub(height) / 2,
        width,
        height,
    };
    (lines, rect)
}

/// The mark dialog: what it marks, the two choices, then what changes. The
/// rows scroll when they don't fit; the notes and the hint stay.
fn render_mark(f: &mut Frame, area: Rect, d: &crate::model::ui::MarkDialog) {
    use crate::logic::mark::{CHOICES, run_notes, task_notes};
    use crate::model::ui::{MarkRows, MarkTarget};
    let name = if d.production {
        d.instance_name.to_uppercase()
    } else {
        d.instance_name.clone()
    };
    let choice = CHOICES[d.choice.min(CHOICES.len() - 1)];
    let mut header = format!(" {} · run {}", d.dag_id, d.run_label);
    match &d.target {
        MarkTarget::Task {
            task_id,
            map_index,
            state,
        } => {
            header.push_str(&format!(" · {task_id}"));
            if let Some(i) = map_index {
                header.push_str(&format!(" [{i}]"));
            }
            if let Some(s) = state.as_ref().and_then(|s| s.as_str()) {
                header.push_str(&format!(" ({s})"));
            }
        }
        MarkTarget::Run => header.push_str(&format!(" ({})", d.run_state.as_str())),
    }
    let mut top = vec![Line::from(header), Line::default()];
    for (i, c) in CHOICES.iter().enumerate() {
        let mark = if i == d.choice { "▸" } else { " " };
        top.push(Line::from(format!(" {mark} {}  {}", i + 1, c.as_str())));
    }
    top.push(Line::default());
    let mut list: Vec<Line<'static>> = Vec::new();
    let mut notes: Vec<String> = Vec::new();
    let counted = |task: &str, count: usize| match count {
        1 => task.to_string(),
        n => format!("{task} ×{n}"),
    };
    match &d.rows {
        MarkRows::Asking => top.push(Line::from(" Asking Airflow…")),
        MarkRows::Failed(why) => top.push(Line::styled(format!(" {why}"), theme::ERROR)),
        MarkRows::Task(reruns) => {
            let state = match &d.target {
                MarkTarget::Task { state, .. } => state.as_ref(),
                MarkTarget::Run => None,
            };
            notes = task_notes(state, choice, &d.run_state, reruns).0;
            if !reruns.here.is_empty() {
                top.push(Line::from(" Airflow will run these again:"));
                let name_w = reruns
                    .here
                    .iter()
                    .map(|r| counted(&r.task_id, r.count).chars().count())
                    .max()
                    .unwrap_or(0);
                for r in &reruns.here {
                    let state = r.state.as_ref().and_then(|s| s.as_str()).unwrap_or("");
                    list.push(Line::from(format!(
                        "   {:<name_w$}  {state}",
                        counted(&r.task_id, r.count)
                    )));
                }
            }
            if !reruns.other_dags.is_empty() {
                if reruns.here.is_empty() {
                    top.push(Line::from(" And these failed tasks in other DAGs:"));
                } else {
                    list.push(Line::default());
                    list.push(Line::from(" And these failed tasks in other DAGs:"));
                }
                for o in &reruns.other_dags {
                    list.push(Line::styled(
                        format!("   {} · {} · {}", o.dag_id, o.task_id, o.run_label),
                        theme::ERROR,
                    ));
                }
            }
        }
        MarkRows::Run(change) => {
            notes = run_notes(&d.run_state, choice, change).0;
            if !change.rows.is_empty() && !notes.is_empty() {
                top.push(Line::from(format!(" {}", notes.remove(0))));
            }
            let name_w = change
                .rows
                .iter()
                .map(|r| counted(&r.task_id, r.count).chars().count())
                .max()
                .unwrap_or(0);
            for r in &change.rows {
                let stopped = if r.stopped { " (stopped)" } else { "" };
                list.push(Line::from(format!(
                    "   {:<name_w$}  {} → {}{stopped}",
                    counted(&r.task_id, r.count),
                    r.from,
                    r.to.as_str().unwrap_or("")
                )));
            }
        }
    }
    let mut bottom = Vec::new();
    if !notes.is_empty() {
        bottom.push(Line::default());
        bottom.extend(notes.iter().map(|n| Line::from(format!(" {n}"))));
    }
    if d.sending {
        bottom.push(Line::default());
        bottom.push(Line::from(" Sending…"));
    }
    let width = area.width.saturating_sub(4).clamp(1, 80).min(area.width);
    let (lines, rect) = scrolling_dialog(area, width, d.scroll, top, list, bottom);
    let mut block = frame(&format!("Mark on {name}"), mark_hint(d));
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
    let note = model
        .selected_instance()
        .and_then(|i| crate::logic::banner::access_note(i.access))
        .map(|text| vec![Line::styled(text, theme::SECONDARY), Line::default()])
        .unwrap_or_default();
    let lines: Vec<Line> = note
        .into_iter()
        .chain(
            help_lines(&shown_keys(model), &kind.everywhere())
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
                }),
        )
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

    fn trigger_form(production: bool, fields: Option<serde_json::Value>) -> Dialog {
        use crate::model::ui::{TriggerForm, TriggerStage};
        Dialog::Trigger(TriggerForm {
            instance: 0,
            instance_name: if production { "demo-prod" } else { "demo" }.into(),
            production,
            dag_id: "a".into(),
            paused: false,
            zone: "UTC".into(),
            fields: fields
                .map(|p| crate::logic::trigger::fields_from_params(p.as_object().unwrap())),
            other: "{}".into(),
            logical_date: String::new(),
            note: String::new(),
            focus: 0,
            error: None,
            stage: TriggerStage::Editing,
            scroll: 0,
        })
    }

    fn fixture_params() -> serde_json::Value {
        let v: serde_json::Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/v1/dag_details_manual_with_params.json"
        ))
        .unwrap();
        v["params"].clone()
    }

    fn with(mut d: Dialog, change: impl FnOnce(&mut crate::model::ui::TriggerForm)) -> Dialog {
        if let Dialog::Trigger(f) = &mut d {
            change(f);
        }
        d
    }

    #[test]
    fn the_form_draws_each_field_kind_with_its_hint() {
        let d = trigger_form(false, Some(fixture_params()));
        let out = render_to_string(110, 30, |f| render_dialog(f, f.area(), &d));
        for text in [
            "Trigger a on demo",
            "Params",
            "▸ batch_size",
            "integer (1 to 1000)",
            "acme",
            "string (^[a-z]+$)",
            "Lowercase customer code",
            "[x]",
            "‹fast›",
            "fast · full · audit",
            "other conf",
            "keys no param declares",
            "Run",
            "logical date",
            "now (UTC)",
            "note",
            "↑↓ field  Space toggle  ←→ choose  ^E edit as JSON",
            "⏎ trigger  Esc cancel",
        ] {
            assert!(out.contains(text), "{text:?} missing:\n{out}");
        }
    }

    fn long_text_params() -> serde_json::Value {
        let words = "Only score these sites. Leave blank for the Variable's value. \
                     An empty list means no filter at all for this run.";
        serde_json::json!({
            "site_tags": {
                "value": null, "description": words,
                "schema": {"type": ["null", "string"], "pattern": "^[A-Za-z_][A-Za-z0-9_]{0,62}(?!\\n)$"},
            },
            "n": {"value": 1, "schema": {"type": "integer"}},
        })
    }

    #[test]
    fn each_param_shows_a_gray_description_and_default_under_a_plain_hint() {
        let d = trigger_form(false, Some(long_text_params()));
        let b = render_to_buffer(160, 30, |f| render_dialog(f, f.area(), &d));
        let out = render_to_string(160, 30, |f| render_dialog(f, f.area(), &d));
        let (hint, hint_y) = {
            let (x, y) = find(&b, "string (");
            (b[(x, y)].fg, y)
        };
        assert_ne!(hint, theme::SECONDARY.fg.unwrap(), "{out}");
        let (x, desc_y) = find(&b, "Only score");
        assert_eq!(b[(x, desc_y)].fg, theme::SECONDARY.fg.unwrap(), "{out}");
        let (x, none_y) = find(&b, "default: none");
        assert_eq!(b[(x, none_y)].fg, theme::SECONDARY.fg.unwrap(), "{out}");
        assert!(hint_y < desc_y && desc_y < none_y, "{out}");
        let (_, n_y) = find(&b, "▸ n ");
        let (_, one_y) = find(&b, "default: 1");
        assert_eq!(one_y, n_y + 1, "{out}");
    }

    #[test]
    fn the_focused_params_name_is_reversed() {
        let d = trigger_form(false, Some(long_text_params()));
        let b = render_to_buffer(160, 30, |f| render_dialog(f, f.area(), &d));
        let out = render_to_string(160, 30, |f| render_dialog(f, f.area(), &d));
        let (x, y) = find(&b, "▸ n ");
        for x in x..x + 3 {
            assert!(b[(x, y)].modifier.contains(Modifier::REVERSED), "{out}");
        }
        let (x, y) = find(&b, "site_tags");
        assert!(!b[(x, y)].modifier.contains(Modifier::REVERSED), "{out}");
        let (x, y) = find(&b, "1_");
        assert!(
            !b[(x, y)].modifier.contains(Modifier::REVERSED),
            "the value stays plain:\n{out}"
        );
    }

    #[test]
    fn a_list_field_shows_its_items_and_default_comma_separated() {
        let d = trigger_form(
            false,
            Some(serde_json::json!({
                "isos": {
                    "value": ["PJM", "ERCOT"],
                    "schema": {"type": "array", "items": {"type": "string"}},
                },
                "sites": {"value": [], "schema": {"type": "array", "items": {"type": "string"}}},
            })),
        );
        let out = render_to_string(140, 20, |f| render_dialog(f, f.area(), &d));
        for text in [
            "PJM, ERCOT_",
            "string list (comma-separated)",
            "default: PJM, ERCOT",
            "default: empty list",
        ] {
            assert!(out.contains(text), "{text:?} missing:\n{out}");
        }
    }

    const LONG_URI: &str = "s3://foo.bar.test.caasdfasfadsfadsfasdfasdfasdfasdfasdfdasf/asdfasdfasdfasdfasdf.fasdfasdf";

    fn with_uri(focused: bool) -> Dialog {
        let mut params = long_text_params();
        params["predictions_uri"] = serde_json::json!({
            "value": null, "description": "S3 URI of the forecast predictions.",
            "schema": {"type": ["null", "string"], "pattern": "^s3://.+"},
        });
        with(trigger_form(false, Some(params)), |f| {
            let fields = f.fields.as_mut().unwrap();
            let at = fields
                .iter()
                .position(|p| p.name == "predictions_uri")
                .unwrap();
            fields[at].text = LONG_URI.into();
            f.focus = if focused { at } else { 0 };
        })
    }

    #[test]
    fn a_long_value_scrolls_in_its_column_and_moves_no_hint() {
        for width in [80u16, 160] {
            let blank = with(with_uri(true), |f| {
                let fields = f.fields.as_mut().unwrap();
                fields.iter_mut().for_each(|p| p.text.clear());
            });
            let b = render_to_buffer(width, 40, |f| render_dialog(f, f.area(), &blank));
            let before = find(&b, "integer");
            let desc_before = find(&b, "S3 URI of the");
            for (d, shown) in [
                (
                    with_uri(true),
                    format!("{}_ ", &LONG_URI[LONG_URI.len() - 8..]),
                ),
                (with_uri(false), LONG_URI[..8].to_string()),
            ] {
                let b = render_to_buffer(width, 40, |f| render_dialog(f, f.area(), &d));
                let out = render_to_string(width, 40, |f| render_dialog(f, f.area(), &d));
                assert_eq!(find(&b, "integer"), before, "{width} cols:\n{out}");
                assert_eq!(
                    find(&b, "S3 URI of the"),
                    desc_before,
                    "{width} cols:\n{out}"
                );
                let row = out.lines().find(|l| l.contains("predictions_uri")).unwrap();
                assert!(row.contains(&shown), "{shown:?} at {width} cols:\n{out}");
                assert!(row.contains('…'), "{width} cols:\n{out}");
                assert!(row.contains("string (^s3://.+)"), "{width} cols:\n{out}");
            }
        }
    }

    #[test]
    fn the_form_is_115_columns_wide_on_a_wide_screen() {
        let d = trigger_form(false, Some(long_text_params()));
        let b = render_to_buffer(160, 30, |f| render_dialog(f, f.area(), &d));
        let (left, y) = find(&b, "┌");
        let row: String = (0..b.area.width).map(|x| b[(x, y)].symbol()).collect();
        let right = row.chars().position(|c| c == '┐').unwrap();
        assert_eq!(right as u16 - left + 1, 115, "{row}");
    }

    #[test]
    fn long_hints_and_descriptions_wrap_under_the_hint_column() {
        for width in [70u16, 80, 160] {
            let d = trigger_form(false, Some(long_text_params()));
            let b = render_to_buffer(width, 30, |f| render_dialog(f, f.area(), &d));
            let (left, _) = find(&b, "┌");
            let (hint_x, _) = find(&b, "string");
            for word in ["Only", "Variable's", "filter", "(^[A-Za", "default:"] {
                let (x, y) = find(&b, word);
                let row: String = (left + 1..x).map(|x| b[(x, y)].symbol()).collect();
                assert!(x >= hint_x, "{word:?} at {width} cols is left of the hints");
                if row.contains("site_tags") {
                    continue;
                }
                let start = row
                    .find(|c: char| c != ' ')
                    .map_or(x, |i| left + 1 + i as u16);
                assert_eq!(start, hint_x, "{word:?} at {width} cols starts at {start}");
            }
        }
    }

    #[test]
    fn a_form_with_no_params_shows_the_conf_line() {
        let d = trigger_form(false, Some(serde_json::json!({})));
        let out = render_to_string(110, 24, |f| render_dialog(f, f.area(), &d));
        assert!(out.contains("▸ conf"), "{out}");
        assert!(
            !out.contains("other conf") && !out.contains("Params"),
            "{out}"
        );
    }

    #[test]
    fn loading_params_says_so() {
        let d = trigger_form(false, None);
        let out = render_to_string(110, 24, |f| render_dialog(f, f.area(), &d));
        assert!(out.contains("Loading params…"), "{out}");
    }

    #[test]
    fn a_paused_dag_shows_the_note() {
        let d = with(trigger_form(false, Some(fixture_params())), |f| {
            f.paused = true
        });
        let out = render_to_string(110, 30, |f| render_dialog(f, f.area(), &d));
        assert!(
            out.contains("This DAG is paused. The run waits in the queue until you unpause it."),
            "{out}"
        );
    }

    #[test]
    fn the_error_line_is_red() {
        let d = with(trigger_form(false, Some(fixture_params())), |f| {
            f.error = Some("batch_size must be a whole number.".into())
        });
        let b = render_to_buffer(110, 30, |f| render_dialog(f, f.area(), &d));
        let (x, y) = find(&b, "batch_size must be a whole number.");
        assert_eq!(b[(x, y)].fg, Color::Red);
    }

    #[test]
    fn the_production_summary_is_red_and_shows_the_conf() {
        let d = with(trigger_form(true, Some(fixture_params())), |f| {
            f.stage = crate::model::ui::TriggerStage::Summary;
            f.note = "rerun for ops".into();
        });
        let b = render_to_buffer(110, 34, |f| render_dialog(f, f.area(), &d));
        let out = render_to_string(110, 34, |f| render_dialog(f, f.area(), &d));
        for text in [
            "Trigger on DEMO-PROD",
            "DEMO-PROD",
            "now (UTC)",
            "rerun for ops",
            "\"batch_size\": 100",
            "y trigger  any other key goes back",
        ] {
            assert!(out.contains(text), "{text:?} missing:\n{out}");
        }
        let (x, y) = find(&b, "┌");
        assert_eq!(b[(x, y)].fg, Color::Red);
    }

    #[test]
    fn a_production_form_is_red_with_the_name_in_capitals() {
        let d = trigger_form(true, Some(fixture_params()));
        let b = render_to_buffer(110, 30, |f| render_dialog(f, f.area(), &d));
        let out = render_to_string(110, 30, |f| render_dialog(f, f.area(), &d));
        assert!(out.contains("Trigger a on DEMO-PROD"), "{out}");
        let (x, y) = find(&b, "┌");
        assert_eq!(b[(x, y)].fg, Color::Red);
    }

    #[test]
    fn the_trigger_legend_spaces_its_keys_like_the_others() {
        let Dialog::Trigger(t) = trigger_form(false, Some(fixture_params())) else {
            unreachable!()
        };
        assert_eq!(
            trigger_legend(&t),
            "↑↓ field  Space toggle  ←→ choose  ^E edit as JSON  ⏎ trigger  Esc cancel"
        );
    }

    fn many_params(n: usize) -> serde_json::Value {
        let mut map = serde_json::Map::new();
        for i in 0..n {
            map.insert(
                format!("param_{i:02}"),
                serde_json::json!({
                    "value": i, "schema": {"type": "integer"},
                    "description": format!("What param {i} is for"),
                }),
            );
        }
        serde_json::Value::Object(map)
    }

    #[test]
    fn a_long_form_keeps_the_focused_row_the_error_and_the_hints_in_view() {
        let d = with(trigger_form(false, Some(many_params(14))), |f| {
            f.focus = 14 + 2;
            f.error = Some("param_03 must be a whole number.".into());
        });
        let out = render_to_string(110, 30, |f| render_dialog(f, f.area(), &d));
        for text in [
            "▸ note",
            "param_03 must be a whole number.",
            "^E edit as JSON",
            "⏎ trigger  Esc cancel",
        ] {
            assert!(out.contains(text), "{text:?} missing:\n{out}");
        }
        let top = with(trigger_form(false, Some(many_params(14))), |f| f.focus = 0);
        let out = render_to_string(110, 30, |f| render_dialog(f, f.area(), &top));
        assert!(out.contains("▸ param_00"), "{out}");
        assert!(out.contains("more below"), "{out}");
    }

    #[test]
    fn a_long_summary_scrolls() {
        let d = with(trigger_form(true, Some(many_params(30))), |f| {
            f.stage = crate::model::ui::TriggerStage::Summary;
        });
        let out = render_to_string(110, 30, |f| render_dialog(f, f.area(), &d));
        assert!(out.contains("more lines · ↑↓ scroll"), "{out}");
        assert!(!out.contains("param_29"), "{out}");
        let end = with(d.clone(), |f| f.scroll = 1000);
        let out = render_to_string(110, 30, |f| render_dialog(f, f.area(), &end));
        assert!(out.contains("param_29"), "{out}");
        assert!(out.contains("y trigger  any other key goes back"), "{out}");
    }

    fn clear_dialog(production: bool, preview: crate::model::ui::Preview) -> Dialog {
        Dialog::Clear(crate::model::ui::ClearDialog {
            instance: 0,
            instance_name: if production { "demo-prod" } else { "demo" }.into(),
            production,
            dag_id: "write_clear".into(),
            run_id: "r1".into(),
            run_label: "12-01 06:00".into(),
            task_id: Some("load".into()),
            mapped: false,
            choice: 1,
            asked: None,
            preview,
            scroll: 0,
            sending: false,
        })
    }

    fn preview_row(
        task: &str,
        count: usize,
        state: Option<crate::airflow::types::TiState>,
        warning: Option<&'static str>,
    ) -> crate::logic::clear::PreviewRow {
        crate::logic::clear::PreviewRow {
            task_id: task.into(),
            count,
            state,
            warning,
        }
    }

    fn with_clear(
        mut d: Dialog,
        change: impl FnOnce(&mut crate::model::ui::ClearDialog),
    ) -> Dialog {
        if let Dialog::Clear(c) = &mut d {
            change(c);
        }
        d
    }

    #[test]
    fn the_clear_dialog_shows_choices_preview_and_warnings() {
        use crate::airflow::types::TiState;
        use crate::model::ui::Preview;
        let d = clear_dialog(
            false,
            Preview::Rows(vec![
                preview_row("load", 1, Some(TiState::Success), Some("already succeeded")),
                preview_row(
                    "publish",
                    1,
                    Some(TiState::Running),
                    Some("will be stopped first"),
                ),
            ]),
        );
        let out = render_to_string(110, 30, |f| render_dialog(f, f.area(), &d));
        for text in [
            "Clear on demo",
            "write_clear · run 12-01 06:00 · load",
            "  1  this task",
            "▸ 2  this task + downstream",
            "These 2 tasks will run again:",
            "success",
            "already succeeded",
            "running",
            "will be stopped first",
            "1-2 choose  y or ⏎ clear  Esc cancel",
        ] {
            assert!(out.contains(text), "{text:?} missing:\n{out}");
        }
    }

    #[test]
    fn the_production_clear_dialog_is_red_and_names_the_instance_in_capitals() {
        let d = clear_dialog(true, crate::model::ui::Preview::Asking);
        let b = render_to_buffer(110, 30, |f| render_dialog(f, f.area(), &d));
        let out = render_to_string(110, 30, |f| render_dialog(f, f.area(), &d));
        assert!(out.contains("Clear on DEMO-PROD"), "{out}");
        assert!(
            out.contains("1-2 choose  y clear  any other key cancels"),
            "{out}"
        );
        let (x, y) = find(&b, "┌");
        assert_eq!(b[(x, y)].fg, Color::Red);
        let (x, y) = find(&b, "Clear on DEMO-PROD");
        assert_eq!(b[(x, y)].fg, Color::Red);
    }

    #[test]
    fn a_clear_dialog_says_asking_failed_nothing_mapped_and_sending() {
        use crate::model::ui::Preview;
        let draw = |d: &Dialog| render_to_string(110, 30, |f| render_dialog(f, f.area(), d));
        assert!(draw(&clear_dialog(false, Preview::Asking)).contains("Asking Airflow…"));
        let failed = clear_dialog(
            false,
            Preview::Failed(
                "Couldn't get the tasks to clear from Airflow: timed out after 30 s.".into(),
            ),
        );
        let b = render_to_buffer(110, 30, |f| render_dialog(f, f.area(), &failed));
        let (x, y) = find(&b, "Couldn't get the tasks to clear from Airflow");
        assert_eq!(b[(x, y)].fg, Color::Red);
        let run = with_clear(clear_dialog(false, Preview::Rows(vec![])), |c| {
            c.task_id = None;
            c.choice = 0;
        });
        let out = draw(&run);
        assert!(
            out.contains("No task in this run failed. Nothing to clear."),
            "{out}"
        );
        assert!(out.contains("▸ 1  only the failed tasks"), "{out}");
        assert!(out.contains("  2  every task in the run"), "{out}");
        assert!(
            out.contains("write_clear · run 12-01 06:00 │") || !out.contains("12-01 06:00 · "),
            "{out}"
        );
        let one = clear_dialog(
            false,
            Preview::Rows(vec![preview_row("fanout", 3, None, None)]),
        );
        let out = draw(&one);
        assert!(out.contains("This task will run again:"), "{out}");
        assert!(out.contains("fanout ×3"), "{out}");
        let mapped = with_clear(clear_dialog(false, Preview::Asking), |c| c.mapped = true);
        assert!(
            draw(&mapped)
                .contains("Airflow clears every mapped instance of this task in this run.")
        );
        let sending = with_clear(clear_dialog(false, Preview::Asking), |c| c.sending = true);
        let out = draw(&sending);
        assert!(
            out.contains("Sending…") && out.contains("Esc hides this"),
            "{out}"
        );
    }

    #[test]
    fn a_long_clear_list_scrolls() {
        let rows = (0..30)
            .map(|i| preview_row(&format!("task_{i:02}"), 1, None, None))
            .collect();
        let d = clear_dialog(false, crate::model::ui::Preview::Rows(rows));
        let out = render_to_string(110, 20, |f| render_dialog(f, f.area(), &d));
        assert!(out.contains("more lines · ↑↓ scroll"), "{out}");
        assert!(
            out.contains("1-2 choose  y or ⏎ clear  Esc cancel"),
            "{out}"
        );
        assert!(
            out.contains("▸ 2  this task + downstream"),
            "the choices stay: {out}"
        );
        assert!(!out.contains("task_29"), "{out}");
        let end = with_clear(d, |c| c.scroll = 1000);
        let out = render_to_string(110, 20, |f| render_dialog(f, f.area(), &end));
        assert!(out.contains("task_29"), "{out}");
    }

    fn mark_dialog(production: bool, rows: crate::model::ui::MarkRows) -> Dialog {
        use crate::airflow::types::{RunState, TiState};
        use crate::model::ui::MarkTarget;
        Dialog::Mark(crate::model::ui::MarkDialog {
            instance: 0,
            instance_name: if production { "demo-prod" } else { "demo" }.into(),
            production,
            dag_id: "write_mark".into(),
            run_id: "r1".into(),
            run_label: "12-01 06:00".into(),
            run_state: RunState::Failed,
            target: MarkTarget::Task {
                task_id: "load".into(),
                map_index: None,
                state: Some(TiState::Failed),
            },
            choice: 0,
            rows,
            scroll: 0,
            sending: false,
        })
    }

    fn with_mark(mut d: Dialog, change: impl FnOnce(&mut crate::model::ui::MarkDialog)) -> Dialog {
        if let Dialog::Mark(m) = &mut d {
            change(m);
        }
        d
    }

    fn reruns() -> crate::logic::mark::Reruns {
        use crate::airflow::types::TiState;
        crate::logic::mark::Reruns {
            here: vec![preview_row("publish", 1, Some(TiState::Queued), None)],
            other_dags: vec![crate::logic::mark::OtherDagRow {
                dag_id: "write_mark_linked".into(),
                task_id: "wait".into(),
                run_label: "12-01 06:00".into(),
            }],
            run_differs: false,
        }
    }

    #[test]
    fn the_task_mark_dialog_shows_reruns_other_dags_and_notes() {
        use crate::model::ui::MarkRows;
        let d = mark_dialog(false, MarkRows::Task(reruns()));
        let b = render_to_buffer(110, 30, |f| render_dialog(f, f.area(), &d));
        let out = render_to_string(110, 30, |f| render_dialog(f, f.area(), &d));
        for text in [
            "Mark on demo",
            "write_mark · run 12-01 06:00 · load (failed)",
            "▸ 1  success",
            "  2  failed",
            "Airflow will run these again:",
            "publish",
            "And these failed tasks in other DAGs:",
            "write_mark_linked · wait · 12-01 06:00",
            "Finished runs among these go back to queued.",
            "1-2 choose   y or ⏎ mark   Esc cancel",
        ] {
            assert!(out.contains(text), "{text:?} missing:\n{out}");
        }
        let (x, y) = find(&b, "write_mark_linked · wait");
        assert_eq!(b[(x, y)].fg, Color::Red);
        let mapped = with_mark(d, |m| {
            m.target = crate::model::ui::MarkTarget::Task {
                task_id: "fan".into(),
                map_index: Some(2),
                state: None,
            };
        });
        let out = render_to_string(110, 30, |f| render_dialog(f, f.area(), &mapped));
        assert!(
            out.contains("write_mark · run 12-01 06:00 · fan [2]"),
            "{out}"
        );
        assert!(!out.contains("fan [2] ("), "{out}");
    }

    #[test]
    fn the_run_mark_dialog_shows_changes_and_no_state() {
        use crate::airflow::types::TiState;
        use crate::model::ui::{MarkRows, MarkTarget};
        let change = crate::logic::mark::RunChange {
            rows: vec![
                crate::logic::mark::RunRow {
                    task_id: "load".into(),
                    count: 1,
                    from: "running".into(),
                    to: TiState::Failed,
                    stopped: true,
                },
                crate::logic::mark::RunRow {
                    task_id: "fan".into(),
                    count: 3,
                    from: "2 success, 1 running".into(),
                    to: TiState::Failed,
                    stopped: false,
                },
            ],
            no_state: vec!["report".into()],
        };
        let d = with_mark(mark_dialog(false, MarkRows::Run(change)), |m| {
            m.target = MarkTarget::Run;
            m.choice = 1;
        });
        let out = render_to_string(110, 30, |f| render_dialog(f, f.area(), &d));
        for text in [
            "write_mark · run 12-01 06:00 (failed)",
            "The run becomes failed. These tasks change:",
            "running → failed (stopped)",
            "fan ×3",
            "2 success, 1 running → failed",
            "report has no state and never runs.",
        ] {
            assert!(out.contains(text), "{text:?} missing:\n{out}");
        }
        let heading = out.find("The run becomes").unwrap();
        let first = out.find("running → failed").unwrap();
        let note = out.find("report has no state").unwrap();
        assert!(heading < first && first < note, "{out}");
    }

    #[test]
    fn the_production_mark_dialog_is_red_and_names_the_instance_in_capitals() {
        let d = mark_dialog(true, crate::model::ui::MarkRows::Asking);
        let b = render_to_buffer(110, 30, |f| render_dialog(f, f.area(), &d));
        let out = render_to_string(110, 30, |f| render_dialog(f, f.area(), &d));
        assert!(out.contains("Mark on DEMO-PROD"), "{out}");
        assert!(
            out.contains("1-2 choose   y mark   any other key cancels"),
            "{out}"
        );
        let (x, y) = find(&b, "┌");
        assert_eq!(b[(x, y)].fg, Color::Red);
        let (x, y) = find(&b, "Mark on DEMO-PROD");
        assert_eq!(b[(x, y)].fg, Color::Red);
    }

    #[test]
    fn a_mark_dialog_says_asking_failed_and_sending() {
        use crate::model::ui::MarkRows;
        let draw = |d: &Dialog| render_to_string(110, 30, |f| render_dialog(f, f.area(), d));
        assert!(draw(&mark_dialog(false, MarkRows::Asking)).contains("Asking Airflow…"));
        let failed = mark_dialog(
            false,
            MarkRows::Failed("Couldn't get the mark preview from Airflow: timed out.".into()),
        );
        let b = render_to_buffer(110, 30, |f| render_dialog(f, f.area(), &failed));
        let (x, y) = find(&b, "Couldn't get the mark preview");
        assert_eq!(b[(x, y)].fg, Color::Red);
        let sending = with_mark(mark_dialog(false, MarkRows::Asking), |m| m.sending = true);
        let out = draw(&sending);
        assert!(
            out.contains("Sending…") && out.contains("Esc hides this"),
            "{out}"
        );
    }

    #[test]
    fn a_long_mark_list_scrolls_and_keeps_the_notes() {
        use crate::model::ui::MarkRows;
        let mut r = reruns();
        r.here = (0..30)
            .map(|i| preview_row(&format!("task_{i:02}"), 1, None, None))
            .collect();
        let d = mark_dialog(false, MarkRows::Task(r));
        let out = render_to_string(110, 20, |f| render_dialog(f, f.area(), &d));
        assert!(out.contains("more lines · ↑↓ scroll"), "{out}");
        assert!(out.contains("1-2 choose   y or ⏎ mark"), "{out}");
        assert!(out.contains("Finished runs among these"), "{out}");
        assert!(!out.contains("task_29"), "{out}");
    }

    #[test]
    fn a_short_terminal_scrolls_every_line_of_the_mark_dialog_into_view() {
        use crate::model::ui::MarkRows;
        let mut r = reruns();
        r.run_differs = true;
        r.other_dags = (0..4)
            .map(|i| crate::logic::mark::OtherDagRow {
                dag_id: "other_dag".into(),
                task_id: format!("wait_{i}"),
                run_label: "12-01 06:00".into(),
            })
            .collect();
        let mut d = mark_dialog(false, MarkRows::Task(r));
        // 45x12 is the whole screen; 45x5 is the room the DAG view leaves at that size.
        for height in [12, 5] {
            let mut seen = String::new();
            for step in 0..40 {
                if let Dialog::Mark(m) = &mut d {
                    m.scroll = step;
                }
                let out = render_to_string(45, 12, |f| {
                    let area = Rect::new(0, 12 - height, 45, height);
                    render_dialog(f, area, &d)
                });
                assert!(out.contains("1-2 choose"), "hint kept:\n{out}");
                assert!(out.contains("more lines"), "no indicator:\n{out}");
                if height == 12 {
                    assert!(out.contains("write_mark · run"), "header pinned:\n{out}");
                }
                seen.push_str(&out);
            }
            for text in [
                "write_mark · run",
                "wait_0",
                "wait_1",
                "wait_2",
                "wait_3",
                "publish",
                "Finished runs among",
                "queued.",
                "The DAG's tasks changed",
                "match.",
            ] {
                assert!(
                    seen.contains(text),
                    "{text:?} never on screen at height {height}:\n{seen}"
                );
            }
        }
    }

    /// Every word of `wanted` shows up on some frame while scrolling down.
    fn sweep(d: &mut Dialog, wanted: &[String], what: &str) {
        let mut missing = Vec::new();
        for width in [45u16, 80] {
            for height in 4..=40u16 {
                let mut seen = String::new();
                for step in 0..80 {
                    match d {
                        Dialog::Mark(m) => m.scroll = step,
                        Dialog::Clear(c) => c.scroll = step,
                        _ => {}
                    }
                    seen.push_str(&render_to_string(width, height, |f| {
                        render_dialog(f, f.area(), d)
                    }));
                }
                for line in wanted {
                    for word in line.split_whitespace() {
                        if !seen.contains(word) {
                            missing.push(format!("{what} {width}x{height}: {word:?} of {line:?}"));
                        }
                    }
                }
            }
        }
        assert!(
            missing.is_empty(),
            "{:#?}",
            &missing[..missing.len().min(20)]
        );
    }

    #[test]
    fn every_row_and_note_of_the_task_dialog_scrolls_into_view_at_any_height() {
        use crate::model::ui::MarkRows;
        let mut r = reruns();
        r.run_differs = true;
        r.other_dags = (0..3)
            .map(|i| crate::logic::mark::OtherDagRow {
                dag_id: "write_mark_linked".into(),
                task_id: format!("wait_{i}"),
                run_label: if i == 2 {
                    format!("manual__2026-12-0{i}T06:00:00+00:00")
                } else {
                    "12-01 06:00".into()
                },
            })
            .collect();
        let rows: Vec<String> = r
            .other_dags
            .iter()
            .map(|o| format!("{} · {} · {}", o.dag_id, o.task_id, o.run_label))
            .collect();
        let mut wanted = rows;
        wanted.push("And these failed tasks in other DAGs:".into());
        wanted.push("Finished runs among these go back to queued.".into());
        wanted.push(
            "The DAG's tasks changed since this run. Airflow also adds or removes task instances in this run to match. Added ones run if the run goes back to queued."
                .into(),
        );
        let mut d = mark_dialog(false, MarkRows::Task(r));
        sweep(&mut d, &wanted, "task");
    }

    #[test]
    fn every_row_of_the_run_dialog_scrolls_into_view_at_any_height() {
        use crate::airflow::types::TiState;
        use crate::model::ui::{MarkRows, MarkTarget};
        let change = crate::logic::mark::RunChange {
            rows: (0..4)
                .map(|i| crate::logic::mark::RunRow {
                    task_id: format!("a_long_task_name_{i}"),
                    count: 12,
                    from: "6 success, 3 running, 3 up_for_retry".into(),
                    to: TiState::Failed,
                    stopped: true,
                })
                .collect(),
            no_state: vec!["report".into(), "notify".into()],
        };
        let wanted: Vec<String> = (0..4)
            .map(|i| format!("a_long_task_name_{i} ×12 6 success, 3 running, 3 up_for_retry → failed (stopped)"))
            .chain([
                "The run becomes failed. These tasks change:".to_string(),
                "report and notify have no state and never run.".to_string(),
            ])
            .collect();
        let mut d = with_mark(mark_dialog(false, MarkRows::Run(change)), |m| {
            m.target = MarkTarget::Run;
            m.choice = 1;
        });
        sweep(&mut d, &wanted, "run");
    }

    fn long_clear_rows() -> Vec<crate::logic::clear::PreviewRow> {
        use crate::airflow::types::TiState;
        vec![
            preview_row(
                "load_customers_from_the_warehouse",
                1,
                Some(TiState::Success),
                Some("already succeeded"),
            ),
            preview_row(
                "publish_the_daily_report",
                1,
                Some(TiState::Running),
                Some("will be stopped first"),
            ),
            preview_row("fanout", 40, Some(TiState::Failed), None),
            preview_row(
                "notify_team",
                3,
                Some(TiState::Success),
                Some("already succeeded"),
            ),
            preview_row("archive", 1, Some(TiState::UpstreamFailed), None),
        ]
    }

    #[test]
    fn every_row_and_note_of_the_clear_dialog_scrolls_into_view_at_any_height() {
        let rows = long_clear_rows();
        let mut wanted: Vec<String> = rows
            .iter()
            .map(|r| {
                let count = if r.count == 1 {
                    String::new()
                } else {
                    format!(" ×{}", r.count)
                };
                let state = r.state.as_ref().and_then(|s| s.as_str()).unwrap_or("");
                format!(
                    "{}{count} {state} {}",
                    r.task_id,
                    r.warning.unwrap_or_default()
                )
            })
            .collect();
        wanted.extend([
            "write_clear · run 12-01 06:00 · load_customers_from_the_warehouse".to_string(),
            "These 5 tasks will run again:".to_string(),
            "Airflow clears every mapped instance of this task in this run.".to_string(),
        ]);
        let mut d = with_clear(
            clear_dialog(false, crate::model::ui::Preview::Rows(rows)),
            |c| {
                c.task_id = Some("load_customers_from_the_warehouse".into());
                c.mapped = true;
            },
        );
        sweep(&mut d, &wanted, "clear");
    }

    #[test]
    fn a_clear_row_cut_to_the_width_keeps_its_warning_gray() {
        let d = clear_dialog(false, crate::model::ui::Preview::Rows(long_clear_rows()));
        let b = render_to_buffer(45, 30, |f| render_dialog(f, f.area(), &d));
        let (x, y) = find(&b, "stopped first");
        assert_eq!(b[(x, y)].fg, Color::Indexed(244));
        let (x, y) = find(&b, "publish_the_daily_report");
        assert_ne!(b[(x, y)].fg, Color::Indexed(244));
    }

    #[test]
    fn a_cut_line_ends_with_an_ellipsis() {
        let line = Line::from("y".repeat(30));
        let rows_of = |l: &Line| l.width().max(1).div_ceil(10);
        let cut = cut_to(line, 2, &rows_of);
        let text = cut.to_string();
        assert!(text.ends_with('…') && rows_of(&cut) <= 2, "{text:?}");
        let fits = cut_to(Line::from("short"), 2, &rows_of);
        assert_eq!(fits.to_string(), "short");
    }

    #[test]
    fn one_row_each_keeps_each_span_style() {
        let gray = theme::SECONDARY;
        let line = Line::from(vec![
            Span::raw("   publish  running"),
            Span::styled("  will be stopped first", gray),
        ]);
        let rows = one_row_each(line, 24);
        let text: Vec<String> = rows
            .iter()
            .map(|l| l.to_string().trim_end().to_string())
            .collect();
        assert_eq!(text, ["   publish  running", "will be stopped first"]);
        assert_eq!(rows[0].spans[0].style, Style::default());
        assert!(rows[1].spans.iter().all(|s| s.style == gray), "{rows:?}");
        let mixed = one_row_each(
            Line::from(vec![Span::raw("ab "), Span::styled("cd", gray)]),
            10,
        );
        assert_eq!(mixed.len(), 1);
        assert_eq!(mixed[0].spans[1].style, gray);
        assert_eq!(mixed[0].to_string(), "ab cd");
    }

    #[test]
    fn scrolled_shows_a_line_taller_than_the_room_cut_to_it() {
        let lines: Vec<Line<'static>> = ["one", "two", "x".repeat(25).leak(), "four"]
            .into_iter()
            .map(Line::from)
            .collect();
        let rows_of = |l: &Line| l.width().max(1).div_ceil(10);
        let seen = |scroll| {
            scrolled(lines.clone(), scroll, 3, rows_of)
                .iter()
                .map(|l| l.to_string())
                .collect::<Vec<_>>()
        };
        let all: Vec<String> = (0..6).flat_map(seen).collect();
        assert!(all.iter().any(|l| l.starts_with("xxxxx")), "{all:?}");
        assert!(all.iter().any(|l| l == "four"), "{all:?}");
        assert!(
            all.iter().all(|l| !l.starts_with('x') || l.len() < 25),
            "{all:?}"
        );
    }

    #[test]
    fn a_sending_form_says_sending() {
        let d = with(trigger_form(false, Some(fixture_params())), |f| {
            f.stage = crate::model::ui::TriggerStage::Sending
        });
        let out = render_to_string(110, 30, |f| render_dialog(f, f.area(), &d));
        assert!(
            out.contains("Sending…") && out.contains("Esc hides this"),
            "{out}"
        );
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
        assert!(
            out.contains("Runs that already started will finish."),
            "{out}"
        );
        assert!(out.contains("y pause  any other key cancels"), "{out}");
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
        assert!(out.contains("y or ⏎ pause  Esc cancel"), "{out}");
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
        let mut model = Model::from_config(&config, crate::logic::zone::Tz::UTC);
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
