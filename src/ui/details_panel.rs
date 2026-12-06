//! The panel under the grid. It shows the DAG, the selected run or the selected
//! task instance as a list of `label  value` rows.

use ratatui::{
    Frame,
    layout::Rect,
    style::{Modifier, Style},
    text::{Line, Span},
    widgets::Paragraph,
};

use crate::airflow::types::{DagRun, Task, TiState};
use crate::logic::details::{Fields, dag_fields, mapped_fields, run_fields, ti_fields, wrap};
use crate::logic::format::cut;
use crate::logic::mapped::{InstanceRow, instance_rows};
use crate::logic::states::ti_symbol;
use crate::logic::today::Zone;
use crate::model::today::zone_of;
use crate::model::{GridCursor, Model, Screen, TiId};
use crate::ui::theme;

/// Dates, three bar rows, durations, a spacer and the run row.
const GRID_FIXED: usize = 7;
/// Rows of the grid the panel never takes: everything above the tasks and one task row.
/// The other tasks scroll.
const GRID_MIN: usize = GRID_FIXED + 1;
const PANEL_MIN: usize = 8;
/// The smallest panel worth drawing, in rows inside its box.
const PANEL_SMALLEST: usize = 4;
const LABEL_MAX: usize = 30;

/// How many of `body` rows the panel takes: about 40%, at least 8, more when
/// the grid has fewer rows than that leaves it, and never so many that the
/// grid drops below `GRID_MIN`. A panel that would be tiny is left out.
pub fn height(body: usize, tasks: usize) -> usize {
    // The grid's rows above the tasks, and one for each task
    let keep = (GRID_FIXED + tasks).min(body);
    let wanted = (body * 2 / 5).max(PANEL_MIN).max(body - keep);
    let room = body.saturating_sub(GRID_MIN.min(keep));
    let rows = wanted.min(room);
    if rows < PANEL_SMALLEST { 0 } else { rows }
}

/// The label of the row that holds the error box's exception line when the
/// panel is too short for the box.
const ERROR_ROW: &str = "Error";

/// Draws the panel in a box of its own. `focused` picks the border color.
/// `error_row` puts the error box's exception line first, for a panel too short for the box.
pub fn render(f: &mut Frame, area: Rect, model: &Model, focused: bool, error_row: bool) {
    if area.height == 0 || area.width == 0 {
        return;
    }
    let mut content = content(model);
    let mut error_style = theme::SECONDARY;
    if error_row && let Some((value, style)) = error_row_value(model) {
        content.fields.insert(0, (ERROR_ROW.into(), value));
        error_style = style;
    }
    let width = usize::from(area.width.saturating_sub(2));
    let mut lines = Vec::new();
    if let Some(error) = model.current_error() {
        lines.push(Line::styled(error, theme::WARNING));
    }
    lines.extend(rows(
        &content.fields,
        width,
        &content.status_row,
        error_style,
    ));
    lines.extend(
        content
            .notes
            .iter()
            .map(|n| Line::styled(format!(" {n}"), theme::SECONDARY)),
    );
    let mut cursor_line = None;
    // The list's heading, one line below where the list starts
    let mut heading = 0;
    if let Some(list) = &content.list {
        let focus = model
            .ui
            .instance_list
            .map(|c| c.min(list.rows.len().saturating_sub(1)));
        let (list_lines, at) = instance_lines(list, width, focus, model.error_focused());
        heading = lines.len() + 1;
        cursor_line = at.map(|i| lines.len() + i);
        lines.extend(list_lines);
    }

    let room = usize::from(area.height.saturating_sub(2));
    model.ui.panel_view.set(crate::model::ui::View {
        rows: room,
        max: lines.len().saturating_sub(room),
    });
    let mut top = model
        .ui
        .panel_scroll
        .get()
        .min(lines.len().saturating_sub(room));
    if let Some(c) = cursor_line {
        if c < top {
            top = c;
        } else if c >= top + room {
            top = (c + 1).saturating_sub(room);
        }
        if top > heading && c < heading + room {
            top = heading;
        }
    }
    model.ui.panel_scroll.set(top);
    // The Keys box lists a focused box's keys
    let more =
        (lines.len() > room && !focused).then(|| Line::styled("Tab to scroll", theme::SECONDARY));
    let inner = crate::ui::frame::render_box(
        f,
        area,
        Line::raw(content.title),
        more,
        focused,
        crate::ui::frame::Keep::Right,
    );
    let shown: Vec<Line> = lines.into_iter().skip(top).take(room).collect();
    f.render_widget(Paragraph::new(shown), inner);
}

/// The `Error` row's value and style: the exception line in red once it is
/// known, else a gray word on the state of the log. Always a row while there
/// is an error, so the rows below it stay put.
fn error_row_value(model: &Model) -> Option<(String, Style)> {
    use crate::logic::task_error::ErrorText;
    let target = model.error_target().filter(|t| t.has_error)?;
    let gray = |text: &str| Some((text.to_string(), theme::SECONDARY));
    match model.error_text(&target) {
        None => gray("loading…"),
        Some(ErrorText::Found {
            summary: Some(summary),
            ..
        }) => Some((summary.clone(), theme::ERROR)),
        Some(ErrorText::Found { summary: None, .. }) => gray("Shift-Tab shows the error."),
        Some(ErrorText::NoError(_)) => gray("No error found in the log."),
        Some(ErrorText::Unreadable(reason)) => gray(reason),
    }
}

struct Content {
    title: String,
    fields: Fields,
    /// Label of the row whose value is a state, to color it.
    status_row: String,
    notes: Vec<String>,
    /// A mapped cell's instances, listed under the fields.
    list: Option<InstanceList>,
}

struct InstanceList {
    rows: Vec<InstanceRow>,
    /// No task instance of any run has arrived yet.
    loading: bool,
}

fn zone_here(model: &Model, dag_id: &str) -> Zone {
    model
        .selected_instance()
        .map_or(Zone::Loading, |i| zone_of(i, dag_id, model.tz))
}

fn content(model: &Model) -> Content {
    let Screen::DagDetails { dag_id, cursor, .. } = model.nav.base() else {
        return empty("Details");
    };
    let Some(state) = model.details(dag_id) else {
        return empty("Details");
    };
    match cursor {
        GridCursor::None => {
            let title = format!("DAG {dag_id}");
            match &state.details {
                Some(d) => Content {
                    title,
                    fields: dag_fields(
                        d,
                        &state.runs,
                        &state.tasks,
                        &zone_here(model, dag_id),
                        model.tz,
                        model.now,
                    ),
                    status_row: String::new(),
                    notes: Vec::new(),
                    list: None,
                },
                None => Content {
                    notes: if state.error.is_some() {
                        Vec::new()
                    } else {
                        vec!["loading…".into()]
                    },
                    ..empty(&title)
                },
            }
        }
        GridCursor::Run(i) | GridCursor::Cell { run: i, .. } if state.runs.get(*i).is_none() => {
            empty("Details")
        }
        GridCursor::Run(i) => {
            let run: &DagRun = &state.runs[*i];
            Content {
                title: run_heading(model, run),
                fields: run_fields(run, model.tz, model.now),
                status_row: "Status".into(),
                notes: Vec::new(),
                list: None,
            }
        }
        GridCursor::Cell { task, run } => cell(model, dag_id, *task, *run),
    }
}

/// `Run 2026-11-29 06:00`: the run's time as the grid labels it, in the display zone.
fn run_heading(model: &Model, run: &DagRun) -> String {
    match crate::logic::runs::run_time(run) {
        Some(t) => format!(
            "Run {}",
            t.with_timezone(&model.tz).format("%Y-%m-%d %H:%M")
        ),
        None => format!("Run {}", run.dag_run_id),
    }
}

fn empty(title: &str) -> Content {
    Content {
        title: title.into(),
        fields: Vec::new(),
        status_row: String::new(),
        notes: Vec::new(),
        list: None,
    }
}

fn cell(model: &Model, dag_id: &str, task: usize, run: usize) -> Content {
    let state = model.details(dag_id).expect("checked by the caller");
    let (Some(task_id), Some(run)) = (state.order.get(task), state.runs.get(run)) else {
        return empty("Details");
    };
    let task_def = state.task(task_id).cloned().unwrap_or_else(|| Task {
        task_id: task_id.clone(),
        task_display_name: None,
        operator_name: None,
        downstream_task_ids: Vec::new(),
        is_mapped: None,
        trigger_rule: None,
        doc_md: None,
    });
    let title = format!("{} · {task_id}", run_heading(model, run));
    let Some(sel) = model.selected_ti() else {
        return empty(&title);
    };
    if model.instance_list_shown() {
        let tis = state.task_tis(&run.dag_run_id, task_id);
        return Content {
            title,
            fields: mapped_fields(&task_def, &tis),
            status_row: "Overall status".into(),
            notes: Vec::new(),
            list: Some(InstanceList {
                rows: instance_rows(&model.mapped_refs(), &model.mapped_labels(), model.now),
                loading: state.tis.is_empty(),
            }),
        };
    }
    let Some((ti, tries)) = model.panel_ti() else {
        return Content {
            notes: vec!["No task instance for this run yet.".into()],
            ..empty(&title)
        };
    };
    let mut fields = ti_fields(&ti, &task_def, model.tz, model.now);
    let at = fields
        .iter()
        .position(|(l, _)| l == "Try number")
        .map_or(fields.len(), |i| i + 1);
    if let Some((try_number, total)) = tries {
        fields.insert(
            at,
            ("Showing".into(), format!("try {try_number} of {total}")),
        );
    }
    if ti.map_index >= 0
        && let Some(label) = model.mapped_labels().get(&ti.map_index)
    {
        let at = fields
            .iter()
            .position(|(l, _)| l == "Task")
            .map_or(fields.len(), |i| i + 1);
        fields.insert(at, ("Label".into(), label.clone()));
    }
    let id = TiId::of(&sel.key);
    if let Some(deps) = state.deps.get(&id).filter(|d| !d.is_empty())
        && matches!(
            ti.state,
            TiState::NoStatus | TiState::Scheduled | TiState::Queued | TiState::UpForRetry
        )
    {
        let text = deps
            .iter()
            .map(|(name, reason)| format!("{name}: {reason}"))
            .collect::<Vec<_>>()
            .join("\n");
        fields.insert(2, ("Waiting on".into(), text));
    }
    let loaded = state.ti_full.contains_key(&id) && !state.is_stale(&id);
    let mut title = if ti.map_index >= 0 {
        match model.mapped_labels().get(&ti.map_index) {
            Some(label) => format!("{title} · instance {} · {label}", ti.map_index),
            None => format!("{title} · instance {}", ti.map_index),
        }
    } else {
        title
    };
    if !loaded {
        title.push_str(" · loading the rest…");
    }
    if model.ui.pending_try.is_some() {
        title.push_str(" · loading tries…");
    }
    Content {
        title,
        fields,
        status_row: "Status".into(),
        notes: Vec::new(),
        list: None,
    }
}

/// The instance list: a heading, a header and one row per instance, each on
/// one line `width` wide at most, and which of these lines `focus` is on.
/// `marked` draws the focus row gray: the error box has the focus and shows that instance.
fn instance_lines(
    list: &InstanceList,
    width: usize,
    focus: Option<usize>,
    marked: bool,
) -> (Vec<Line<'static>>, Option<usize>) {
    let (list, loading) = (&list.rows[..], list.loading);
    let mut lines = vec![
        Line::raw(""),
        Line::styled(" Instances · Tab to pick", theme::SECONDARY),
    ];
    if list.is_empty() {
        let empty = if loading {
            " loading…"
        } else {
            " No instances yet."
        };
        lines.push(Line::styled(empty, theme::SECONDARY));
        return (lines, None);
    }
    let state_of = |r: &InstanceRow| r.state.as_str().unwrap_or("none").to_string();
    let widest = |header: &str, values: Vec<usize>| {
        values
            .into_iter()
            .chain([header.chars().count()])
            .max()
            .unwrap_or(0)
    };
    let iw = widest(
        "#",
        list.iter().map(|r| r.map_index.to_string().len()).collect(),
    );
    let sw = widest("state", list.iter().map(|r| state_of(r).len()).collect());
    let dw = widest(
        "duration",
        list.iter().map(|r| r.duration.chars().count()).collect(),
    );
    let labelled = list.iter().any(|r| r.label.is_some());
    let mut header = format!(" {:>iw$}  {:<sw$}  {:>dw$}", "#", "state", "duration");
    if labelled {
        header.push_str("  label");
    }
    lines.push(Line::styled(header, theme::SECONDARY));
    let room = width.saturating_sub(1 + iw + 2 + sw + 2 + dw + 2);
    let mut at = None;
    for (i, r) in list.iter().enumerate() {
        let color = Style::new().fg(theme::color(ti_symbol(&r.state).1));
        let mut spans = vec![
            Span::raw(format!(" {:>iw$}  ", r.map_index)),
            Span::styled(format!("{:<sw$}", state_of(r)), color),
            Span::raw(format!("  {:>dw$}", r.duration)),
        ];
        if let Some(label) = r.label.as_deref().filter(|_| room > 0) {
            spans.push(Span::raw(format!("  {}", cut(label, room))));
        }
        if focus == Some(i) {
            at = Some(lines.len());
            spans = spans
                .into_iter()
                .map(|s| {
                    let style = if marked { theme::SECONDARY } else { s.style };
                    Span::styled(s.content, style.add_modifier(Modifier::REVERSED))
                })
                .collect();
        }
        lines.push(Line::from(spans));
    }
    (lines, at)
}

/// The label column and wrapped values. Values that are states are colored,
/// and the `Error` row's value takes `error_style`.
fn rows(fields: &Fields, width: usize, status_row: &str, error_style: Style) -> Vec<Line<'static>> {
    let label_w = fields
        .iter()
        .map(|(l, _)| l.chars().count())
        .max()
        .unwrap_or(0)
        .min(LABEL_MAX);
    let value_w = width.saturating_sub(label_w + 3).max(8);
    let mut out = Vec::new();
    for (label, value) in fields {
        let style = if label == status_row {
            state_style(value)
        } else if label == ERROR_ROW {
            error_style
        } else if value.starts_with('—') {
            theme::SECONDARY
        } else {
            Style::new()
        };
        for (i, piece) in wrap(value, value_w).into_iter().enumerate() {
            let shown_label = if i == 0 {
                format!(" {label:<label_w$}  ")
            } else {
                " ".repeat(label_w + 3)
            };
            out.push(Line::from(vec![
                Span::styled(shown_label, theme::SECONDARY),
                Span::styled(piece, style),
            ]));
        }
    }
    out
}

fn state_style(value: &str) -> Style {
    let state: TiState = serde_json::from_value(serde_json::Value::String(value.to_string()))
        .unwrap_or(TiState::NoStatus);
    Style::new().fg(theme::color(ti_symbol(&state).1))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::airflow::client::TiKey;
    use crate::handlers::keyboard::handle_key;
    use crate::handlers::responses::apply;
    use crate::services::instance::{Response, ResponseBody};
    use crate::ui::testing::{details_model, render_to_buffer, render_to_string, ti};
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
    use ratatui::style::{Color, Modifier};

    fn press(m: &mut Model, code: KeyCode) {
        handle_key(m, KeyEvent::new(code, KeyModifiers::NONE));
    }

    fn feed(m: &mut Model, body: ResponseBody) {
        apply(m, Response { instance: 0, body });
    }

    fn draw(m: &Model) -> String {
        render_to_string(119, 40, |f| crate::ui::render(f, m))
    }

    /// A failed mapped cell gives half its panel to the error box, so the whole
    /// instance list needs a taller screen.
    fn draw_tall(m: &Model) -> String {
        render_to_string(119, 60, |f| crate::ui::render(f, m))
    }

    fn key(task: &str) -> TiKey {
        TiKey {
            dag_id: "d".into(),
            run_id: "r1".into(),
            task_id: task.into(),
            map_index: None,
        }
    }

    #[test]
    fn nothing_selected_shows_the_dag() {
        let mut m = details_model();
        let out = draw(&m);
        for want in ["DAG d", "Runs shown", "Max / Mean / Min run duration"] {
            assert!(out.contains(want), "{want}\n{out}");
        }
        press(&mut m, KeyCode::PageDown);
        let paged = draw(&m);
        assert!(
            paged.contains("DAG docs") && !paged.contains("Runs shown"),
            "{paged}"
        );
    }

    #[test]
    fn the_title_is_the_run_time_and_the_task() {
        let mut m = details_model();
        press(&mut m, KeyCode::Down);
        assert!(
            draw(&m).contains("┌ Run 2026-11-27 06:00 ─"),
            "{}",
            draw(&m)
        );
        press(&mut m, KeyCode::Down);
        assert!(
            draw(&m).contains("┌ Run 2026-11-27 06:00 · plain"),
            "{}",
            draw(&m)
        );
        m.tz = chrono_tz::Tz::Asia__Tokyo;
        assert!(
            draw(&m).contains("┌ Run 2026-11-27 15:00 · plain"),
            "{}",
            draw(&m)
        );
    }

    #[test]
    fn a_run_shows_the_queued_at_gap() {
        let mut m = details_model();
        press(&mut m, KeyCode::Down);
        let out = draw(&m);
        assert!(out.contains("Queued at"), "{out}");
        assert!(out.contains("— (not available from the API)"), "{out}");
        assert!(out.contains("┌ Run 2026-11-27 06:00 ─"), "{out}");
    }

    #[test]
    fn a_task_instance_shows_its_fields_once_loaded() {
        let mut m = details_model();
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Down);
        let out = draw(&m);
        assert!(
            out.contains("Try number") && out.contains("Hostname"),
            "{out}"
        );
        assert!(out.contains("loading the rest"), "{out}");
        let mut full = ti("plain", -1, "failed");
        full.hostname = Some("worker-9".into());
        feed(&mut m, ResponseBody::Ti(Box::new(full)));
        let out = draw(&m);
        assert!(out.contains("worker-9"), "{out}");
        assert!(!out.contains("loading the rest"), "{out}");
    }

    #[test]
    fn the_status_value_takes_its_state_color() {
        let mut m = details_model();
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Down);
        let buffer = render_to_buffer(119, 40, |f| crate::ui::render(f, &m));
        let out = draw(&m);
        let (y, x) = out
            .lines()
            .enumerate()
            .find_map(|(y, l)| {
                let inside = l.trim_start_matches(['│', ' ']);
                (inside.starts_with("Status") && l.contains("failed"))
                    .then(|| (y, l[..l.find("failed").unwrap()].chars().count()))
            })
            .expect("a Status row");
        assert_eq!(buffer[(x as u16, y as u16)].fg, Color::Red);
    }

    fn on_fan(m: &mut Model) {
        for _ in 0..3 {
            press(m, KeyCode::Down);
        }
    }

    /// `n` instances of `fan`, the second one failed, each with `fields(i)` as its rendered fields.
    fn fan_tis(
        n: usize,
        fields: impl Fn(usize) -> serde_json::Value,
    ) -> Vec<crate::airflow::types::TaskInstance> {
        (0..n)
            .map(|i| {
                let mut t = ti("fan", i as i64, if i == 1 { "failed" } else { "success" });
                t.rendered_fields = Some(fields(i));
                t
            })
            .collect()
    }

    /// The grid and the full list both get `tis` as `fan`'s instances.
    fn feed_fan(m: &mut Model, tis: Vec<crate::airflow::types::TaskInstance>) {
        let mut grid = vec![ti("plain", -1, "failed")];
        grid.extend(tis.iter().cloned());
        feed(
            m,
            ResponseBody::GridTis {
                dag_id: "d".into(),
                tis: grid,
            },
        );
        feed(
            m,
            ResponseBody::Mapped {
                key: key("fan"),
                tis,
            },
        );
    }

    /// Three instances whose inputs are `item=1` to `item=3`.
    fn labelled(m: &mut Model) {
        feed_fan(
            m,
            fan_tis(3, |i| serde_json::json!({"op_kwargs": {"item": i + 1}})),
        );
    }

    /// Screen rows that hold an instance-list row: they contain `needle`.
    fn rows_with<'a>(out: &'a str, needle: &str) -> Vec<&'a str> {
        out.lines().filter(|l| l.contains(needle)).collect()
    }

    #[test]
    fn a_short_terminal_shows_the_focused_list_in_place_of_the_grid() {
        let mut m = details_model();
        on_fan(&mut m);
        let short = |m: &Model| render_to_string(100, 20, |f| crate::ui::render(f, m));
        assert!(!short(&m).contains("Instances"), "no room for the panel");
        press(&mut m, KeyCode::Tab);
        let out = short(&m);
        assert!(out.contains("Instances · Tab to pick"), "{out}");
        assert!(out.contains(" 0  success"), "{out}");
        press(&mut m, KeyCode::Esc);
        assert!(!short(&m).contains("Instances"));
    }

    #[test]
    fn labels_are_worked_out_once_per_data_change() {
        let mut m = details_model();
        on_fan(&mut m);
        labelled(&mut m);
        let first = m.mapped_labels();
        assert_eq!(first.get(&1).map(String::as_str), Some("item=2"));
        draw(&m);
        draw(&m);
        assert!(std::rc::Rc::ptr_eq(&first, &m.mapped_labels()));
        labelled(&mut m);
        assert!(!std::rc::Rc::ptr_eq(&first, &m.mapped_labels()));
        press(&mut m, KeyCode::Up);
        assert!(m.mapped_labels().is_empty(), "plain is not mapped");
    }

    #[test]
    fn a_mapped_cell_lists_its_instances_under_the_summary() {
        let mut m = details_model();
        on_fan(&mut m);
        let out = draw_tall(&m);
        for want in [
            "Mapped instances",
            "2 success, 1 failed",
            "Instances · Tab to pick",
        ] {
            assert!(out.contains(want), "{want}\n{out}");
        }
        assert!(!out.contains("Enter lists"), "{out}");
        assert!(!out.contains("Hostname"), "{out}");
        assert!(!out.contains("label"), "no instance has a label:\n{out}");
        let at = |needle: &str| {
            out.find(needle)
                .unwrap_or_else(|| panic!("{needle}\n{out}"))
        };
        assert!(at("Task docs") < at("Instances · Tab to pick"), "{out}");
        assert!(at(" 0  success") < at(" 1  failed"), "{out}");
        assert!(at(" 1  failed") < at(" 2  success"), "{out}");
    }

    #[test]
    fn labels_show_once_the_instances_have_rendered_fields() {
        let mut m = details_model();
        on_fan(&mut m);
        labelled(&mut m);
        let out = draw_tall(&m);
        assert!(out.contains("label"), "{out}");
        for want in ["item=1", "item=2", "item=3"] {
            assert_eq!(rows_with(&out, want).len(), 1, "{want}\n{out}");
        }
        assert!(rows_with(&out, "item=2")[0].contains("failed"), "{out}");
    }

    #[test]
    fn the_focused_list_reverses_its_cursor_row_and_takes_the_cyan_border() {
        let mut m = details_model();
        on_fan(&mut m);
        press(&mut m, KeyCode::Tab);
        let out = draw(&m);
        let buf = render_to_buffer(119, 40, |f| crate::ui::render(f, &m));
        let (y, line) = out
            .lines()
            .enumerate()
            .find(|(_, l)| l.contains(" 1  failed"))
            .unwrap_or_else(|| panic!("{out}"));
        let x = line[..line.find(" 1  failed").unwrap()].chars().count() as u16 + 1;
        assert!(
            buf[(x, y as u16)].modifier.contains(Modifier::REVERSED),
            "{out}"
        );
        let other = out.lines().position(|l| l.contains(" 0  success")).unwrap() as u16;
        assert!(!buf[(x, other)].modifier.contains(Modifier::REVERSED));
        let panel_corner = |buf: &ratatui::buffer::Buffer| {
            let y = (4..40).find(|&y| buf[(0, y)].symbol() == "┌").unwrap();
            buf[(0, y)].fg
        };
        assert_eq!(
            buf[(0, 3)].fg,
            crate::ui::theme::GRAY,
            "the grid gives up the focus"
        );
        assert_eq!(panel_corner(&buf), Color::Cyan);
        press(&mut m, KeyCode::Esc);
        let buf = render_to_buffer(119, 40, |f| crate::ui::render(f, &m));
        assert_eq!(buf[(0, 3)].fg, Color::Cyan);
        assert_eq!(panel_corner(&buf), crate::ui::theme::GRAY);
    }

    #[test]
    fn a_picked_instance_lists_its_full_label() {
        let mut m = details_model();
        on_fan(&mut m);
        labelled(&mut m);
        press(&mut m, KeyCode::Tab);
        press(&mut m, KeyCode::Enter);
        let out = draw(&m);
        let lines: Vec<&str> = out.lines().collect();
        let at = |name: &str| {
            lines
                .iter()
                .position(|l| l.contains(&format!(" {name} ")))
                .unwrap_or_else(|| panic!("no {name} row:\n{out}"))
        };
        assert!(lines[at("Label")].contains("item=2"), "{out}");
        assert_eq!(at("Label"), at("Task") + 1, "right under the task: {out}");
    }

    #[test]
    fn a_picked_instance_titles_the_panel_with_its_label() {
        let mut m = details_model();
        on_fan(&mut m);
        labelled(&mut m);
        press(&mut m, KeyCode::Tab);
        press(&mut m, KeyCode::Enter);
        let out = draw_tall(&m);
        assert!(out.contains("· fan · instance 1 · item=2"), "{out}");
        assert!(out.contains("Hostname"), "{out}");
        assert!(!out.contains("Instances · Tab to pick"), "{out}");
    }

    #[test]
    fn the_heading_comes_back_into_view_at_the_top_of_the_list() {
        let mut m = details_model();
        on_fan(&mut m);
        feed_fan(
            &mut m,
            fan_tis(30, |i| serde_json::json!({"op_kwargs": {"item": i}})),
        );
        let small = |m: &Model| render_to_string(100, 24, |f| crate::ui::render(f, m));
        press(&mut m, KeyCode::Tab);
        press(&mut m, KeyCode::End);
        small(&m);
        press(&mut m, KeyCode::Home);
        let out = small(&m);
        for want in ["Instances · Tab to pick", "#  state", "  0  success"] {
            assert!(out.contains(want), "{want}\n{out}");
        }
    }

    #[test]
    fn the_list_says_loading_until_the_grid_has_instances() {
        let mut m = details_model();
        m.instances[0].details.get_mut("d").unwrap().tis.clear();
        on_fan(&mut m);
        let out = draw(&m);
        assert!(out.contains("loading…"), "{out}");
        assert!(!out.contains("No instances yet."), "{out}");
        feed(
            &mut m,
            ResponseBody::GridTis {
                dag_id: "d".into(),
                tis: vec![ti("plain", -1, "failed")],
            },
        );
        assert!(draw(&m).contains("No instances yet."), "{}", draw(&m));
    }

    #[test]
    fn the_scroll_hint_leaves_while_the_list_has_focus() {
        let mut m = details_model();
        on_fan(&mut m);
        feed_fan(
            &mut m,
            fan_tis(30, |i| serde_json::json!({"op_kwargs": {"item": i}})),
        );
        let small = |m: &Model| render_to_string(100, 24, |f| crate::ui::render(f, m));
        assert!(small(&m).contains("Tab to scroll"), "{}", small(&m));
        press(&mut m, KeyCode::Tab);
        let out = small(&m);
        assert!(!out.contains("Tab to scroll"), "{out}");
        assert!(
            out.contains("PgUp/PgDn page"),
            "the keys box still says it:\n{out}"
        );
        press(&mut m, KeyCode::Esc);
        assert!(small(&m).contains("Tab to scroll"));
    }

    #[test]
    fn the_list_scrolls_to_keep_the_cursor_in_sight() {
        let mut m = details_model();
        on_fan(&mut m);
        feed_fan(
            &mut m,
            fan_tis(30, |i| serde_json::json!({"op_kwargs": {"item": i}})),
        );
        press(&mut m, KeyCode::Tab);
        press(&mut m, KeyCode::End);
        let small = |m: &Model| render_to_string(100, 24, |f| crate::ui::render(f, m));
        let out = small(&m);
        assert!(out.lines().any(|l| l.contains(" 29  success")), "{out}");
        press(&mut m, KeyCode::Home);
        let out = small(&m);
        assert!(out.lines().any(|l| l.contains("  0  success")), "{out}");
    }

    #[test]
    fn a_long_label_is_cut_to_one_line() {
        let mut m = details_model();
        on_fan(&mut m);
        feed_fan(
            &mut m,
            fan_tis(
                3,
                |i| serde_json::json!({"op_kwargs": {"item": format!("{}{i}", "x".repeat(200))}}),
            ),
        );
        let out = draw_tall(&m);
        let rows = rows_with(&out, "item=xxx");
        assert_eq!(rows.len(), 3, "one line each:\n{out}");
        for row in rows {
            assert!(row.trim_end_matches(['│', ' ']).ends_with('…'), "{row}");
        }
    }

    #[test]
    fn a_shrunk_list_draws_without_panicking() {
        let mut m = details_model();
        on_fan(&mut m);
        press(&mut m, KeyCode::Tab);
        press(&mut m, KeyCode::End);
        feed(
            &mut m,
            ResponseBody::GridTis {
                dag_id: "d".into(),
                tis: vec![ti("plain", -1, "failed"), ti("fan", 0, "success")],
            },
        );
        let out = draw(&m);
        assert!(out.contains(" 0  success"), "{out}");
    }

    #[test]
    fn the_keys_box_shows_the_list_keys_while_it_has_focus() {
        let mut m = details_model();
        on_fan(&mut m);
        press(&mut m, KeyCode::Tab);
        let rows = crate::ui::testing::keys_box_rows(&draw(&m));
        assert!(
            rows.iter()
                .any(|r| r.contains("⏎ pick  ↑↓ move  PgUp/PgDn page  D docs  Tab error  Esc back")),
            "on a failed instance, Tab goes on to its error: {rows:?}"
        );
        m.ui.vim_mode = true;
        let rows = crate::ui::testing::keys_box_rows(&draw(&m));
        assert!(rows.iter().any(|r| r.contains("↑↓/jk move")), "{rows:?}");
    }

    #[test]
    fn a_picked_try_says_which_try() {
        let mut m = details_model();
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Down);
        let tries = (1..=3)
            .map(|n| {
                let mut t = ti("plain", -1, "failed");
                t.try_number = n;
                t
            })
            .collect();
        press(&mut m, KeyCode::Char('['));
        feed(
            &mut m,
            ResponseBody::Tries {
                key: key("plain"),
                tries,
            },
        );
        let out = draw(&m);
        assert!(out.contains("try 2 of 3"), "{out}");
    }

    #[test]
    fn the_status_value_is_not_bold_so_failed_stays_the_grids_red() {
        let mut m = details_model();
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Down);
        let buffer = render_to_buffer(119, 40, |f| crate::ui::render(f, &m));
        let out = draw(&m);
        let (y, line) = out
            .lines()
            .enumerate()
            .find(|(_, l)| l.trim_start_matches(['│', ' ']).starts_with("Status"))
            .unwrap();
        let x = line[..line.find("failed").unwrap()].chars().count() as u16;
        assert!(!buffer[(x, y as u16)].modifier.contains(Modifier::BOLD));
    }

    #[test]
    fn a_waiting_instance_lists_what_it_waits_on() {
        let mut m = details_model();
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Down);
        feed(
            &mut m,
            ResponseBody::GridTis {
                dag_id: "d".into(),
                tis: vec![{
                    let mut t = ti("plain", -1, "failed");
                    t.state = crate::airflow::types::TiState::Scheduled;
                    t
                }],
            },
        );
        feed(
            &mut m,
            ResponseBody::Deps {
                key: key("plain"),
                deps: vec![(
                    "Trigger Rule".into(),
                    "upstream tasks have not succeeded".into(),
                )],
            },
        );
        let out = draw(&m);
        assert!(out.contains("Waiting on"), "{out}");
        assert!(
            out.contains("Trigger Rule: upstream tasks have not succeeded"),
            "{out}"
        );
    }

    #[test]
    fn dag_warnings_are_one_yellow_line_under_the_header() {
        let mut m = details_model();
        feed(
            &mut m,
            ResponseBody::DagWarnings {
                dag_id: "d".into(),
                warnings: vec![
                    crate::airflow::types::DagWarning {
                        warning_type: "non-existent pool".into(),
                        message: "Tasks ['a'] use pool 'x'".into(),
                    },
                    crate::airflow::types::DagWarning {
                        warning_type: "other".into(),
                        message: "m".into(),
                    },
                ],
            },
        );
        let buffer = render_to_buffer(119, 40, |f| crate::ui::render(f, &m));
        let out = draw(&m);
        let (y, line) = out
            .lines()
            .enumerate()
            .find(|(_, l)| l.contains('⚠'))
            .expect("a warning line");
        assert!(
            line.contains("non-existent pool") && line.contains("+1 more"),
            "{line}"
        );
        assert!(y <= 4, "under the header: row {y}");
        let x = line.chars().position(|c| c == '⚠').unwrap() as u16;
        assert_eq!(buffer[(x, y as u16)].fg, Color::Yellow);
    }

    #[test]
    fn long_values_wrap_inside_the_value_column() {
        let fields = vec![("Params".to_string(), "word ".repeat(40))];
        let lines = rows(&fields, 50, "", theme::SECONDARY);
        assert!(lines.len() > 3);
        for line in &lines {
            let width: usize = line.spans.iter().map(|s| s.content.chars().count()).sum();
            assert!(width <= 50, "{line:?}");
        }
        assert!(
            lines[1].spans[0].content.trim().is_empty(),
            "labels show once"
        );
    }

    #[test]
    fn the_panel_takes_forty_percent_and_shrinks_before_the_grid() {
        assert_eq!(height(28, 50), 11);
        assert_eq!(height(20, 50), 8);
        assert_eq!(height(60, 50), 24);
        assert_eq!(height(18, 50), 8);
        assert_eq!(height(14, 50), 6, "the grid keeps 8 rows");
        assert_eq!(height(12, 50), 4);
        assert_eq!(height(11, 50), 0, "a panel under four rows is dropped");
        assert_eq!(height(9, 50), 0);
    }

    #[test]
    fn a_short_grid_gives_its_spare_rows_to_the_panel() {
        // Two tasks need 7 + 2 rows; the rest is the panel's
        assert_eq!(height(34, 2), 25);
        assert_eq!(height(34, 10), 17);
    }

    #[test]
    fn the_panel_scrolls_when_it_overflows_and_stops_at_the_end() {
        let mut m = details_model();
        let top = draw(&m);
        assert!(top.contains("Tab to scroll"), "{top}");
        for _ in 0..30 {
            press(&mut m, KeyCode::PageDown);
        }
        let end = draw(&m);
        assert!(!end.contains("Runs shown"), "{end}");
        assert!(end.contains("DAG docs"), "the last row shows:\n{end}");
        let scrolled = m.ui.panel_scroll.get();
        assert_eq!(
            scrolled,
            m.ui.panel_view.get().max,
            "clamped to the content"
        );
        press(&mut m, KeyCode::PageUp);
        let page = m.ui.panel_view.get().rows - 1;
        assert_eq!(m.ui.panel_scroll.get(), scrolled.saturating_sub(page));
    }

    #[test]
    fn the_scroll_hint_stays_when_the_title_is_long() {
        let mut m = details_model();
        if let Screen::DagDetails { cursor, .. } = m.nav.base_mut() {
            *cursor = GridCursor::Run(0);
        }
        let out = render_to_string(34, 8, |f| render(f, f.area(), &m, false, false));
        let top = out.lines().next().unwrap();
        assert!(top.contains(" Tab to scroll "), "{top}");
        assert!(top.starts_with("┌ Run 2026-11-2"), "{top}");
        assert!(top.contains('…'), "{top}");
    }

    #[test]
    fn small_terminals_do_not_panic_with_the_panel_or_an_overlay() {
        let mut m = details_model();
        for (w, h) in [(80, 24), (40, 10), (20, 5), (1, 1), (120, 12)] {
            render_to_string(w, h, |f| crate::ui::render(f, &m));
        }
        for keys in ['E', 'R', 'X'] {
            press(&mut m, KeyCode::Down);
            press(&mut m, KeyCode::Down);
            press(&mut m, KeyCode::Char(keys));
            for (w, h) in [(80, 24), (40, 10), (20, 5), (1, 1)] {
                render_to_string(w, h, |f| crate::ui::render(f, &m));
            }
            press(&mut m, KeyCode::Esc);
        }
        let mut m = details_model();
        on_fan(&mut m);
        feed_fan(
            &mut m,
            fan_tis(30, |i| serde_json::json!({"op_kwargs": {"item": i}})),
        );
        press(&mut m, KeyCode::Tab);
        press(&mut m, KeyCode::End);
        for (w, h) in [(80, 24), (40, 10), (20, 5), (1, 1), (120, 12), (200, 14)] {
            render_to_string(w, h, |f| crate::ui::render(f, &m));
        }
    }
}
