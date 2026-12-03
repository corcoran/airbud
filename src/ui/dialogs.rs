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
        let (lines, focus) = trigger_rows(t);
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
    let width = area.width.saturating_sub(4).clamp(1, 96).min(area.width);
    let inner = usize::from(width.saturating_sub(2)).max(1);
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

/// The form's rows (the params, the other-conf line, then the run's fields)
/// and which of them is the focused field.
fn trigger_rows(t: &TriggerForm) -> (Vec<Line<'static>>, Option<usize>) {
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
            FieldKind::Text | FieldKind::Integer | FieldKind::Number
        )
    };
    let value_width = fields
        .iter()
        .map(|p| value_of(p).chars().count() + 1)
        .chain([t.other.chars().count() + 1, 12])
        .max()
        .unwrap_or(12);
    let row = |focused: bool, label: &str, value: String, cursor: bool, hint: &str| {
        let mark = if focused { "▸" } else { " " };
        let value = if focused && cursor {
            format!("{value}_")
        } else {
            value
        };
        let mut spans = vec![Span::raw(format!(
            " {mark} {label:<label_width$}  {value:<value_width$} "
        ))];
        if !hint.is_empty() {
            spans.push(Span::styled(hint.to_string(), gray));
        }
        Line::from(spans)
    };
    let indent = " ".repeat(label_width + value_width + 6);
    let mut lines = Vec::new();
    if !fields.is_empty() {
        lines.push(Line::from(" Params"));
    }
    for (i, p) in fields.iter().enumerate() {
        lines.push(row(t.focus == i, &p.name, value_of(p), typable(p), &p.hint));
        if let Some(d) = &p.description {
            lines.push(Line::styled(format!("{indent}{d}"), gray));
        }
    }
    let n = fields.len();
    let other_hint = if fields.is_empty() {
        ""
    } else {
        "keys no param declares"
    };
    lines.push(row(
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
    lines.push(row(
        t.focus == n + 1,
        "logical date",
        date_value,
        true,
        &date_hint,
    ));
    lines.push(row(t.focus == n + 2, "note", t.note.clone(), true, ""));
    let focus = lines.iter().position(|l| {
        l.spans
            .first()
            .is_some_and(|span| span.content.starts_with(" ▸"))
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
    let inner = usize::from(width.saturating_sub(2)).max(1);
    let rows_of = |l: &Line| l.width().max(1).div_ceil(inner);
    // `centered` keeps a dialog two rows short of the screen; two more are its borders
    let room = usize::from(area.height.saturating_sub(4)).max(1);
    let fixed: usize = top.iter().chain(&bottom).map(rows_of).sum();
    let mut lines = top;
    lines.extend(scrolled(
        list,
        d.scroll,
        room.saturating_sub(fixed),
        rows_of,
    ));
    lines.extend(bottom);
    let rows: usize = lines.iter().map(rows_of).sum();
    let rect = centered(area, width, rows.min(room) + 2);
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
            "integer · 1 to 1000",
            "acme",
            "string · ^[a-z]+$",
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
