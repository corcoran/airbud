//! The panel under the grid. It shows the DAG, the selected run or the selected
//! task instance as a list of `label  value` rows.

use ratatui::{
    Frame,
    layout::Rect,
    style::Style,
    text::{Line, Span},
    widgets::Paragraph,
};

use crate::airflow::types::{DagRun, Task, TiState};
use crate::logic::details::{Fields, dag_fields, mapped_fields, run_fields, ti_fields, wrap};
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

/// Draws the panel in a box of its own. `focused` picks the border color.
pub fn render(f: &mut Frame, area: Rect, model: &Model, focused: bool) {
    if area.height == 0 || area.width == 0 {
        return;
    }
    let content = content(model);
    let width = usize::from(area.width.saturating_sub(2));
    let mut lines = Vec::new();
    if let Some(error) = model.current_error() {
        lines.push(Line::styled(error, theme::WARNING));
    }
    lines.extend(rows(&content.fields, width, &content.status_row));
    lines.extend(
        content
            .notes
            .iter()
            .map(|n| Line::styled(format!(" {n}"), theme::SECONDARY)),
    );

    let room = usize::from(area.height.saturating_sub(2));
    let top = model
        .ui
        .panel_scroll
        .get()
        .min(lines.len().saturating_sub(room));
    model.ui.panel_scroll.set(top);
    let more = (lines.len() > room).then(|| Line::styled("PgUp/PgDn scroll", theme::SECONDARY));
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

struct Content {
    title: String,
    fields: Fields,
    /// Label of the row whose value is a state, to color it.
    status_row: String,
    notes: Vec<String>,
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
    if sel.mapped_summary {
        let tis = state.task_tis(&run.dag_run_id, task_id);
        return Content {
            title,
            fields: mapped_fields(&task_def, &tis),
            status_row: "Overall status".into(),
            notes: vec!["Enter lists the mapped instances. Pick one for its details.".into()],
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
        format!("{title} · instance {}", ti.map_index)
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
    }
}

/// The label column and wrapped values. Values that are states are colored.
fn rows(fields: &Fields, width: usize, status_row: &str) -> Vec<Line<'static>> {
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
        for _ in 0..3 {
            press(&mut m, KeyCode::PageDown);
        }
        assert!(draw(&m).contains("Timezone"));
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

    #[test]
    fn a_mapped_cell_shows_the_summary_and_how_to_open_it() {
        let mut m = details_model();
        for _ in 0..3 {
            press(&mut m, KeyCode::Down);
        }
        let out = draw(&m);
        assert!(out.contains("Mapped instances"), "{out}");
        assert!(out.contains("2 success, 1 failed"), "{out}");
        assert!(out.contains("Enter lists the mapped instances"), "{out}");
        assert!(!out.contains("Hostname"), "{out}");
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
        let lines = rows(&fields, 50, "");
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
        assert!(top.contains("PgUp/PgDn scroll"), "{top}");
        for _ in 0..30 {
            press(&mut m, KeyCode::PageDown);
        }
        let end = draw(&m);
        assert!(!end.contains("Runs shown"), "{end}");
        assert!(end.contains("DAG docs"), "the last row shows:\n{end}");
        let scrolled = m.ui.panel_scroll.get();
        assert!(scrolled < 30 * 5, "clamped to the content: {scrolled}");
        press(&mut m, KeyCode::PageUp);
        assert_eq!(m.ui.panel_scroll.get(), scrolled.saturating_sub(5));
    }

    #[test]
    fn the_scroll_hint_stays_when_the_title_is_long() {
        let mut m = details_model();
        if let Screen::DagDetails { cursor, .. } = m.nav.base_mut() {
            *cursor = GridCursor::Run(0);
        }
        let out = render_to_string(40, 8, |f| render(f, f.area(), &m, true));
        let top = out.lines().next().unwrap();
        assert!(top.contains(" PgUp/PgDn scroll "), "{top}");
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
    }
}
