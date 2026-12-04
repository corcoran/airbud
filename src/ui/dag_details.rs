use std::collections::HashMap;

use chrono::{DateTime, Utc};
use ratatui::{
    Frame,
    layout::Rect,
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::Paragraph,
};

use crate::airflow::types::{DagRun, RunState, TaskInstance, TiState};
use crate::logic::bars::{GridRow, TaskTime, bar_text, cursor_row, longest_time, task_time};
use crate::logic::format::{clock, next_run_label, short_duration};
use crate::logic::grid::{
    BAR_ROWS, MAPPED_MARK, cell, duration_bars, label_width, mapped_summary, run_duration,
    visible_run_count, window_start,
};
use crate::logic::mapped::label_map;
use crate::logic::runs::run_time;
use crate::logic::states::{run_symbol, ti_symbol};
use crate::model::ui::{BoxFocus, View};
use crate::model::{DetailsState, GridCursor, Model, Screen};
use crate::ui::frame::{Keep, fit_spans};
use crate::ui::{details_panel, error_box, theme};

/// Rows above the tasks: dates, bars, durations, spacer, run row.
const FIXED_ROWS: usize = 4 + BAR_ROWS as usize;
const BAR: Style = Style::new().fg(Color::Cyan);

/// From this width on, the grid and the panel sit side by side.
const SIDE_BY_SIDE: u16 = 160;
const PANEL_MIN_WIDTH: u16 = 48;

/// The panel box's width when the boxes sit side by side.
fn side_panel_width(total: u16) -> u16 {
    (total * 2 / 5).max(PANEL_MIN_WIDTH)
}

/// The width of the room inside the grid box for a screen `total` columns wide.
/// `Model::ui.width` holds this on the DAG view.
pub fn grid_width(total: u16) -> u16 {
    let outer = if total >= SIDE_BY_SIDE {
        total - side_panel_width(total)
    } else {
        total
    };
    outer.saturating_sub(2)
}

/// The grid box and, when there is room, the panel box.
fn boxes(area: Rect, head: usize, tasks: usize) -> (Rect, Option<Rect>) {
    if area.width >= SIDE_BY_SIDE {
        let panel = side_panel_width(area.width);
        let grid = Rect {
            width: area.width - panel,
            ..area
        };
        let panel = Rect {
            x: grid.x + grid.width,
            width: panel,
            ..area
        };
        return (grid, Some(panel));
    }
    let body = usize::from(area.height).saturating_sub(4 + head);
    let rows = details_panel::height(body, tasks) as u16;
    if rows == 0 {
        return (area, None);
    }
    let panel_height = rows + 2;
    let grid = Rect {
        height: area.height - panel_height,
        ..area
    };
    let panel = Rect {
        y: grid.y + grid.height,
        height: panel_height,
        ..area
    };
    (grid, Some(panel))
}

/// Draws the grid box and the panel box into `area`, the whole main area.
pub fn render(f: &mut Frame, area: Rect, model: &Model) {
    // A box not drawn this frame has no size until it is drawn again
    model.ui.panel_view.set(View::default());
    model.ui.error_view.set(View::default());
    let tasks = match model.nav.base() {
        Screen::DagDetails {
            dag_id,
            cursor,
            scroll,
        } => model.details(dag_id).map_or(0, |d| {
            if model.ui.bars {
                d.bar_rows(&model.shown_run_ids(dag_id, *cursor, *scroll))
                    .len()
            } else {
                d.order.len()
            }
        }),
        _ => 0,
    };
    let (grid, panel) = boxes(area, head_rows(model), tasks);
    let focus = model.focus();
    let details = focus == BoxFocus::Details;
    let error = focus == BoxFocus::Error;
    let target = model.error_target();
    if panel.is_none() {
        // Too short for both boxes: the focused box takes the grid's place
        if let (true, Some(target)) = (error, &target) {
            error_box::render(f, area, model, target, true);
            return;
        }
        if details {
            details_panel::render(f, area, model, true, false);
            return;
        }
    }
    let (title, _) = crate::ui::frame::main_title(model);
    let grid_focused = focus == BoxFocus::Grid;
    let inner = crate::ui::frame::render_box(f, grid, title, None, grid_focused, Keep::Left);
    f.render_widget(
        Paragraph::new(lines(model, inner.width, inner.height)),
        inner,
    );
    let Some(panel) = panel else {
        return;
    };
    match (&target, error_box::split(panel)) {
        (Some(target), Some((top, bottom))) => {
            details_panel::render(f, top, model, details, false);
            error_box::render(f, bottom, model, target, error);
        }
        (Some(target), None) if error => error_box::render(f, panel, model, target, true),
        (Some(target), None) => details_panel::render(f, panel, model, details, target.has_error),
        (None, _) => details_panel::render(f, panel, model, details, false),
    }
}

/// Rows above the grid: the load error and DAG warnings, when there are any.
fn head_rows(model: &Model) -> usize {
    let Screen::DagDetails { dag_id, .. } = model.nav.base() else {
        return 0;
    };
    let state = model.details(dag_id);
    usize::from(state.is_some_and(|s| s.error.is_some()))
        + usize::from(state.is_some_and(|s| !s.warnings.is_empty()))
}

fn lines(model: &Model, width: u16, height: u16) -> Vec<Line<'static>> {
    let Screen::DagDetails {
        dag_id,
        cursor,
        scroll,
    } = model.nav.base()
    else {
        return Vec::new();
    };
    let state = model.details(dag_id);
    let mut out = Vec::new();
    let empty = DetailsState::default();
    let state = state.unwrap_or(&empty);
    if let Some(error) = &state.error {
        out.push(Line::styled(format!(" {error}"), theme::WARNING));
    }
    if let Some(first) = state.warnings.first() {
        let more = match state.warnings.len() {
            1 => String::new(),
            n => format!(" (+{} more)", n - 1),
        };
        out.push(fit_spans(
            vec![Span::styled(
                format!(" ⚠ {}: {}{more}", first.warning_type, first.message),
                theme::WARNING,
            )],
            usize::from(width),
        ));
    }
    out.extend(grid(
        model,
        state,
        *cursor,
        *scroll,
        width,
        usize::from(height).saturating_sub(out.len()),
    ));
    out
}

/// `DAGs ▸ dag_id   active   At 06:00   next tmrw 06:00   owner airflow   tags reports`.
pub fn title(model: &Model, dag_id: &str) -> Line<'static> {
    let dag = model
        .details(dag_id)
        .and_then(|s| s.details.as_ref().map(|d| &d.dag))
        .or_else(|| {
            model
                .selected_instance()
                .and_then(|i| i.dags.iter().find(|d| d.dag_id == dag_id))
        });
    let mut parts: Vec<Span<'static>> = vec![Span::raw(format!(
        "{} ▸ {dag_id}",
        crate::ui::frame::crumb(model)
    ))];
    if let Some(dag) = dag {
        let gap = |text: String, style: Style| Span::styled(format!("   {text}"), style);
        parts.push(if dag.is_paused {
            gap("paused".into(), theme::WARNING)
        } else {
            gap("active".into(), theme::OK)
        });
        if let Some(timetable) = &dag.timetable_description {
            parts.push(gap(timetable.clone(), Style::new()));
        }
        if !dag.is_paused
            && let Some(next) = dag.next_dagrun_create_after
        {
            let label = next_run_label(next, model.now, model.tz);
            parts.push(gap(format!("next {label}"), Style::new()));
        }
        if !dag.owners.is_empty() {
            parts.push(gap(
                format!("owner {}", dag.owners.join(", ")),
                Style::new(),
            ));
        }
    }
    // Last, so a narrow title loses the tags first
    let index = model.tag_index();
    let tags = index.tags_for(dag_id);
    if !tags.is_empty() {
        parts.push(Span::styled("   tags", theme::SECONDARY));
        for tag in tags {
            let style = if index.is_local_on(dag_id, &tag) {
                theme::LOCAL_TAG
            } else {
                theme::SECONDARY
            };
            parts.push(Span::styled(" ", theme::SECONDARY));
            parts.push(Span::styled(tag, style));
        }
    }
    Line::from(parts)
}

fn pad(text: &str, width: usize) -> String {
    let len = text.chars().count();
    if len > width {
        let kept: String = text.chars().take(width.saturating_sub(1)).collect();
        format!("{kept}…")
    } else {
        format!("{text}{}", " ".repeat(width - len))
    }
}

/// A run column `width` wide: the text in all but the last cell, styled, then an unstyled gap.
fn column(spans: &mut Vec<Span<'static>>, text: &str, style: Style, width: u16) {
    let width = usize::from(width) - 1;
    let shown: String = text.chars().take(width).collect();
    spans.push(Span::styled(format!("{shown:<width$}"), style));
    spans.push(Span::raw(" "));
}

/// What the grid draws: the run columns, oldest on the left, and their durations.
struct Grid<'a> {
    model: &'a Model,
    state: &'a DetailsState,
    cursor: GridCursor,
    label_cols: usize,
    columns: Vec<(usize, &'a DagRun)>,
    durations: Vec<Option<f64>>,
    /// Width of one run column.
    col_width: u16,
    /// The time a full bar stands for, when bars are on.
    scale: Option<f64>,
}

fn grid(
    model: &Model,
    state: &DetailsState,
    cursor: GridCursor,
    scroll: usize,
    width: u16,
    height: usize,
) -> Vec<Line<'static>> {
    let label = label_width(state.task_labels());
    let col_width = model.col_width();
    let visible = visible_run_count(width, label, col_width).max(1);
    let start = window_start(scroll, cursor.run(), visible, state.runs.len());
    let columns: Vec<(usize, &DagRun)> = state
        .runs
        .iter()
        .enumerate()
        .skip(start)
        .take(visible)
        .rev()
        .collect();
    let durations = columns
        .iter()
        .map(|(_, run)| run_duration(run, model.now))
        .collect();
    let scale = model.ui.bars.then(|| {
        crate::logic::bars::scale(columns.iter().flat_map(|(_, run)| {
            state.order.iter().filter_map(|task_id| {
                let tis = state.task_tis(&run.dag_run_id, task_id);
                cell_time(state.task_is_mapped(task_id), &tis, model.now)
            })
        }))
    });
    let grid = Grid {
        model,
        state,
        cursor,
        label_cols: usize::from(label),
        columns,
        durations,
        col_width,
        scale,
    };
    let mut rows = vec![grid.dates_row()];
    rows.extend(grid.bar_rows());
    rows.push(grid.durations_row());
    rows.push(Line::raw(""));
    rows.push(grid.run_row());
    rows.extend(grid.task_rows(height));
    rows
}

/// The time a cell's bar shows: a plain task's own, or a mapped task's longest instance.
fn cell_time(is_mapped: bool, tis: &[&TaskInstance], now: DateTime<Utc>) -> Option<TaskTime> {
    if is_mapped || tis.iter().any(|t| t.map_index >= 0) {
        longest_time(tis, now)
    } else {
        tis.first().and_then(|ti| task_time(ti, now))
    }
}

impl Grid<'_> {
    /// A task cell's text and the state that colors it: the square's mark,
    /// or with bars on a bar when the task has a time.
    fn task_cell(&self, is_mapped: bool, tis: &[&TaskInstance]) -> (String, TiState) {
        let square = cell(is_mapped, tis);
        let Some(scale) = self.scale else {
            return (square.text, square.state);
        };
        let mapped = is_mapped || tis.iter().any(|t| t.map_index >= 0);
        let state = if mapped {
            mapped_summary(tis).overall
        } else {
            square.state
        };
        let text = match cell_time(is_mapped, tis, self.model.now) {
            Some(time) => bar_text(time, scale, usize::from(self.col_width) - 1),
            None if mapped => ti_symbol(&state).0.to_string(),
            None => square.text,
        };
        (text, state)
    }

    /// How the cursor's cell stands out: a reversed square, or a gray
    /// background behind a bar, which reversing would hollow out. Gray text
    /// turns black there, or it would vanish into the background.
    fn cursor_style(&self, style: Style) -> Style {
        if self.scale.is_none() {
            return style.add_modifier(Modifier::REVERSED);
        }
        let style = style.bg(theme::GRAY);
        if style.fg == Some(theme::GRAY) {
            style.fg(Color::Black)
        } else {
            style
        }
    }

    fn blank(&self) -> Span<'static> {
        Span::raw(" ".repeat(self.label_cols))
    }

    /// The runs have arrived and there are none to show.
    fn empty_and_loaded(&self) -> bool {
        self.columns.is_empty() && self.state.loaded_at.is_some()
    }

    /// The run column's style, reversed when the cursor is on the run row there.
    fn on_run_row(&self, run: usize, style: Style) -> Style {
        match self.cursor {
            GridCursor::Run(r) if r == run => style.add_modifier(Modifier::REVERSED),
            _ => style,
        }
    }

    fn dates_row(&self) -> Line<'static> {
        let model = self.model;
        let same_day = {
            let days: Vec<_> = self
                .columns
                .iter()
                .filter_map(|(_, r)| run_time(r))
                .map(|t| t.with_timezone(&model.tz).date_naive())
                .collect();
            days.windows(2).any(|w| w[0] == w[1])
        };
        let mut spans = vec![self.blank()];
        if self.columns.is_empty() {
            let text = if self.state.order.is_empty() {
                ""
            } else if self.state.loaded_at.is_none() {
                "loading runs…"
            } else {
                "no runs yet"
            };
            spans.push(Span::styled(text, theme::SECONDARY));
        }
        for (i, run) in &self.columns {
            let text = match run_time(run) {
                Some(t) if same_day => clock(t, model.tz),
                Some(t) => t.with_timezone(&model.tz).format("%m-%d").to_string(),
                None => String::new(),
            };
            column(
                &mut spans,
                &text,
                self.on_run_row(*i, theme::SECONDARY),
                self.col_width,
            );
        }
        Line::from(spans)
    }

    /// The chart, with the scale label in front.
    fn bar_rows(&self) -> Vec<Line<'static>> {
        let max = self
            .durations
            .iter()
            .flatten()
            .copied()
            .fold(0.0_f64, f64::max);
        let scale = [
            format!("duration {}", short_duration(max)),
            "│".to_string(),
            "0".to_string(),
        ];
        duration_bars(&self.durations, BAR_ROWS)
            .iter()
            .zip(scale)
            .map(|(row, scale)| {
                let joint = if scale == "│" { "" } else { " ┤" };
                let text = format!("{scale}{joint}");
                let mut spans = vec![Span::styled(
                    format!("{text:>w$} ", w = self.label_cols - 1),
                    theme::SECONDARY,
                )];
                for ((_, run), c) in self.columns.iter().zip(row) {
                    let color = match run.state {
                        RunState::Failed => Style::new().fg(Color::Red),
                        RunState::Running => Style::new().fg(Color::Yellow),
                        _ => BAR,
                    };
                    column(&mut spans, &format!("{c}{c}"), color, self.col_width);
                }
                Line::from(spans)
            })
            .collect()
    }

    fn durations_row(&self) -> Line<'static> {
        let mut spans = vec![self.blank()];
        for d in &self.durations {
            let text = d.map(short_duration).unwrap_or_default();
            column(&mut spans, &text, theme::SECONDARY, self.col_width);
        }
        Line::from(spans)
    }

    fn run_row(&self) -> Line<'static> {
        let mut spans = vec![Span::raw(pad(" run", self.label_cols))];
        if self.empty_and_loaded() {
            column(
                &mut spans,
                "·",
                Style::new().fg(theme::GRAY),
                self.col_width,
            );
        }
        for (i, run) in &self.columns {
            let (symbol, color) = run_symbol(&run.state);
            let style = self.on_run_row(*i, Style::new().fg(theme::color(color)));
            column(&mut spans, &symbol.to_string(), style, self.col_width);
        }
        Line::from(spans)
    }

    /// The task column of one row. A mapped task's name is cut, when it must
    /// be, so that its gray mark still fits.
    fn label(&self, task_id: &str, mapped: bool, style: Style) -> Vec<Span<'static>> {
        let name = format!(" {task_id}");
        if !mapped {
            return vec![Span::styled(pad(&name, self.label_cols), style)];
        }
        let room = self.label_cols.saturating_sub(MAPPED_MARK.len() + 1);
        let shown = if name.chars().count() > room {
            pad(&name, room)
        } else {
            name
        };
        let used = shown.chars().count() + MAPPED_MARK.len();
        vec![
            Span::styled(shown, style),
            Span::styled(MAPPED_MARK, theme::SECONDARY),
            Span::raw(" ".repeat(self.label_cols.saturating_sub(used))),
        ]
    }

    /// One row per task that fits in `height` (counting the rows above them),
    /// scrolled so the cursor's task is the last one shown at most.
    fn task_rows(&self, height: usize) -> Vec<Line<'static>> {
        let state = self.state;
        let room = height.saturating_sub(FIXED_ROWS).max(1);
        let grid_rows: Vec<GridRow> = if self.scale.is_some() {
            let runs: Vec<String> = self
                .columns
                .iter()
                .map(|(_, run)| run.dag_run_id.clone())
                .collect();
            state.bar_rows(&runs)
        } else {
            (0..state.order.len()).map(GridRow::Task).collect()
        };
        let cursor_at = match self.cursor {
            GridCursor::Cell { task, .. } if self.scale.is_some() => {
                cursor_row(&grid_rows, task, self.model.ui.mapped_pick)
            }
            GridCursor::Cell { task, .. } => Some(task),
            _ => None,
        };
        let top = cursor_at.map_or(0, |r| (r + 1).saturating_sub(room));
        let mut rows = Vec::new();
        if state.order.is_empty() && state.error.is_none() {
            rows.push(Line::styled(" loading…", theme::SECONDARY));
        }
        let mut labels: Option<(usize, HashMap<i64, String>)> = None;
        for (r, row) in grid_rows.iter().enumerate().skip(top).take(room) {
            let on_row = cursor_at == Some(r);
            let line = match *row {
                GridRow::Task(t) => self.task_row(t, on_row),
                GridRow::Instance { task, map_index } => {
                    if labels.as_ref().is_none_or(|(t, _)| *t != task) {
                        labels = Some((task, self.newest_labels(task)));
                    }
                    let label = labels.as_ref().and_then(|(_, l)| l.get(&map_index));
                    self.instance_row(task, map_index, label, on_row)
                }
                GridRow::More { hidden, .. } => Line::styled(
                    format!("   … {hidden} more · Tab lists them all"),
                    theme::SECONDARY,
                ),
            };
            rows.push(line);
        }
        rows
    }

    /// A bar under the cursor draws its full characters shaded, so the gray
    /// cursor background shows even through a bar that fills the cell.
    fn cell_text(&self, text: String, on_row: bool, run: usize) -> String {
        if self.scale.is_some() && on_row && self.cursor.run() == Some(run) {
            text.replace('█', "▓")
        } else {
            text
        }
    }

    /// The style of a cell on the cursor's row, in run `run`.
    fn cell_style(&self, state: &TiState, on_row: bool, run: usize) -> Style {
        let style = Style::new().fg(theme::color(ti_symbol(state).1));
        if on_row && self.cursor.run() == Some(run) {
            self.cursor_style(style)
        } else {
            style
        }
    }

    fn task_row(&self, t: usize, on_row: bool) -> Line<'static> {
        let state = self.state;
        let task_id = &state.order[t];
        let is_mapped = state.task_is_mapped(task_id);
        let label_style = if on_row {
            Style::new().add_modifier(Modifier::BOLD)
        } else {
            Style::new()
        };
        let mut spans = self.label(task_id, is_mapped, label_style);
        if self.empty_and_loaded() {
            column(
                &mut spans,
                "·",
                Style::new().fg(theme::GRAY),
                self.col_width,
            );
        }
        for (i, run) in &self.columns {
            let tis = state.task_tis(&run.dag_run_id, task_id);
            let (text, cell_state) = self.task_cell(is_mapped, &tis);
            let text = self.cell_text(text, on_row, *i);
            let style = self.cell_style(&cell_state, on_row, *i);
            column(&mut spans, &text, style, self.col_width);
        }
        Line::from(spans)
    }

    /// The labels of task `t`'s instances, each from the newest run on screen that has one.
    fn newest_labels(&self, t: usize) -> HashMap<i64, String> {
        let task_id = &self.state.order[t];
        let mut labels = HashMap::new();
        // Oldest first, so a newer run's label wins
        for (_, run) in &self.columns {
            let tis: Vec<TaskInstance> = self
                .state
                .task_tis(&run.dag_run_id, task_id)
                .into_iter()
                .cloned()
                .collect();
            labels.extend(label_map(&tis));
        }
        labels
    }

    /// One mapped instance's row: its index and label, then its bar in each run.
    fn instance_row(
        &self,
        t: usize,
        map_index: i64,
        label: Option<&String>,
        on_row: bool,
    ) -> Line<'static> {
        let task_id = &self.state.order[t];
        let name = match label {
            Some(label) => format!("   {map_index} {label}"),
            None => format!("   {map_index}"),
        };
        let label_style = if on_row {
            Style::new().add_modifier(Modifier::BOLD)
        } else {
            Style::new()
        };
        let mut spans = vec![Span::styled(pad(&name, self.label_cols), label_style)];
        for (i, run) in &self.columns {
            let ti = self
                .state
                .task_tis(&run.dag_run_id, task_id)
                .into_iter()
                .find(|ti| ti.map_index == map_index);
            let Some(ti) = ti else {
                let style = self.cell_style(&TiState::NoStatus, on_row, *i);
                column(&mut spans, "", style, self.col_width);
                continue;
            };
            let text = match (task_time(ti, self.model.now), self.scale) {
                (Some(time), Some(scale)) => bar_text(time, scale, usize::from(self.col_width) - 1),
                _ => ti_symbol(&ti.state).0.to_string(),
            };
            let text = self.cell_text(text, on_row, *i);
            let style = self.cell_style(&ti.state, on_row, *i);
            column(&mut spans, &text, style, self.col_width);
        }
        Line::from(spans)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::handlers::responses::apply;
    use crate::services::instance::{Response, ResponseBody};
    use crate::ui::testing::{render_to_buffer, render_to_string};
    use chrono::{TimeZone, Utc};

    fn model() -> Model {
        let yaml = "hide_tags_matching: '^DEMO-\\d+$'\ninstances:\n  - name: demo\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, chrono_tz::Tz::UTC);
        m.now = Utc.with_ymd_and_hms(2026, 11, 28, 9, 10, 0).unwrap();
        m.instances[0].last_refreshed = Some(m.now);
        m
    }

    fn feed(m: &mut Model, body: ResponseBody) {
        apply(m, Response { instance: 0, body });
    }

    fn task(id: &str, down: &[&str], mapped: bool) -> crate::airflow::types::Task {
        serde_json::from_value(serde_json::json!({
            "task_id": id, "downstream_task_ids": down, "is_mapped": mapped,
        }))
        .unwrap()
    }

    fn ti(
        run: &str,
        task: &str,
        map_index: i64,
        state: &str,
    ) -> crate::airflow::types::TaskInstance {
        serde_json::from_value(serde_json::json!({
            "dag_id": "reports_ingest", "dag_run_id": run, "task_id": task,
            "map_index": map_index, "state": state, "try_number": 1,
        }))
        .unwrap()
    }

    /// Ten runs from 11-19 to 11-28; the last fails in `load_rows`.
    fn reports_ingest() -> Model {
        let mut m = model();
        m.instances[0].dags = vec![
            serde_json::from_value(serde_json::json!({
                "dag_id": "reports_ingest", "is_paused": false, "fileloc": "/r.py",
                "file_token": "t", "tags": [{"name": "reports"}, {"name": "DEMO-101"}],
            }))
            .unwrap(),
        ];
        m.open_details("reports_ingest".into());
        feed(
            &mut m,
            ResponseBody::DagDetails {
                details: serde_json::from_value(serde_json::json!({
                    "dag_id": "reports_ingest", "is_paused": false, "fileloc": "/r.py",
                    "file_token": "t", "owners": ["data-eng"],
                    "timetable_description": "At 06:00",
                    "next_dagrun_create_after": "2026-11-29T06:00:00Z",
                }))
                .unwrap(),
                tasks: vec![
                    task("extract_reports", &["validate_schema"], false),
                    task("validate_schema", &["fan_out", "load_rows"], false),
                    task("fan_out", &["load_rows"], true),
                    task("load_rows", &[], false),
                ],
            },
        );
        let minutes = [13, 12, 15, 13, 12, 16, 19, 41, 21, 17];
        let mut runs = Vec::new();
        let mut tis = Vec::new();
        for (i, mins) in minutes.iter().enumerate() {
            let day = 19 + i;
            let failed = day == 28;
            let id = format!("scheduled__{day}");
            runs.push(
                serde_json::from_value(serde_json::json!({
                    "dag_id": "reports_ingest", "dag_run_id": id, "run_type": "scheduled",
                    "state": if failed { "failed" } else { "success" },
                    "logical_date": format!("2026-11-{day}T06:00:00Z"),
                    "start_date": format!("2026-11-{day}T06:00:00Z"),
                    "end_date": format!("2026-11-{day}T06:{mins:02}:00Z"),
                }))
                .unwrap(),
            );
            tis.push(ti(&id, "extract_reports", -1, "success"));
            tis.push(ti(&id, "validate_schema", -1, "success"));
            for k in 0..12 {
                let bad = failed && k == 6;
                tis.push(ti(
                    &id,
                    "fan_out",
                    k,
                    if bad { "failed" } else { "success" },
                ));
            }
            tis.push(ti(
                &id,
                "load_rows",
                -1,
                if failed { "failed" } else { "success" },
            ));
        }
        feed(
            &mut m,
            ResponseBody::Runs {
                dag_id: "reports_ingest".into(),
                runs,
                made_last: Vec::new(),
            },
        );
        feed(
            &mut m,
            ResponseBody::GridTis {
                dag_id: "reports_ingest".into(),
                tis,
            },
        );
        m
    }

    fn draw(m: &Model, w: u16, h: u16) -> String {
        render_to_string(w, h, |f| crate::ui::render(f, m))
    }

    /// The rows inside the main box.
    fn body(m: &Model, w: u16, h: u16) -> String {
        crate::ui::testing::main_box_lines(&draw(m, w, h)).join("\n")
    }

    /// Columns of the `┌` that start each box on screen row `y`.
    fn box_starts(out: &str, y: usize) -> Vec<usize> {
        out.lines()
            .nth(y)
            .unwrap()
            .chars()
            .enumerate()
            .filter(|(_, c)| *c == '┌')
            .map(|(x, _)| x)
            .collect()
    }

    #[test]
    fn dag_view_side_by_side_at_160_stacked_below() {
        let m = reports_ingest();
        let wide = draw(&m, 160, 30);
        assert_eq!(box_starts(&wide, 3).len(), 2, "{wide}");
        let narrow = draw(&m, 159, 30);
        assert_eq!(box_starts(&narrow, 3).len(), 1, "{narrow}");
        let top = narrow
            .lines()
            .position(|l| l.starts_with("┌ DAG reports"))
            .unwrap();
        assert!(top > 3, "{narrow}");
        // The grid box is on top, the panel box under it, both whole
        let lines: Vec<&str> = narrow.lines().collect();
        assert!(lines[top - 1].starts_with('└'), "{narrow}");
        assert!(lines[top].ends_with('┐'), "{narrow}");
    }

    /// `reports_ingest` with `n` tasks in a row.
    fn with_tasks(n: usize) -> Model {
        let mut m = reports_ingest();
        let tasks = (0..n).map(|i| task(&format!("t{i}"), &[], false)).collect();
        feed(
            &mut m,
            ResponseBody::DagDetails {
                details: serde_json::from_value(serde_json::json!({
                    "dag_id": "reports_ingest", "is_paused": false, "fileloc": "/r.py",
                    "file_token": "t",
                }))
                .unwrap(),
                tasks,
            },
        );
        m
    }

    #[test]
    fn at_80_by_24_the_panel_keeps_four_rows_and_the_grid_its_run_row() {
        for n in [2, 3, 4, 10] {
            let out = draw(&with_tasks(n), 80, 24);
            let lines: Vec<&str> = out.lines().collect();
            let top = lines
                .iter()
                .position(|l| l.starts_with("┌ DAG reports"))
                .unwrap_or_else(|| panic!("{n} tasks, no panel box:\n{out}"));
            let bottom = top
                + lines[top..]
                    .iter()
                    .position(|l| l.starts_with('└'))
                    .unwrap();
            assert!(bottom - top > 4, "{n} tasks:\n{out}");
            assert!(lines[bottom + 1].starts_with("┌ Keys"), "{n}:\n{out}");
            assert!(lines[top - 1].starts_with('└'), "{n}:\n{out}");
            let grid = &lines[3..top];
            assert!(grid.iter().any(|l| l.starts_with("│ run ")), "{n}:\n{out}");
            assert!(grid.iter().any(|l| l.starts_with("│ t")), "{n}:\n{out}");
        }
    }

    #[test]
    fn the_grid_width_the_handlers_use_is_the_grid_boxs_inner_width() {
        for width in [80_u16, 119, 159, 160, 200] {
            let m = reports_ingest();
            let out = draw(&m, width, 30);
            let first_box_end = out
                .lines()
                .nth(3)
                .unwrap()
                .chars()
                .position(|c| c == '┐')
                .unwrap();
            assert_eq!(
                usize::from(grid_width(width)),
                first_box_end - 1,
                "{width}\n{out}"
            );
        }
    }

    #[test]
    fn the_header_with_tags_fits_the_grid_box_at_160() {
        let out = draw(&reports_ingest(), 160, 30);
        let line = out.lines().nth(3).unwrap();
        assert!(line.contains("tags reports"), "{line}");
        assert!(!line.contains('…'), "{line}");
    }

    #[test]
    fn focused_box_is_cyan() {
        let m = reports_ingest();
        for (w, h) in [(160, 30), (100, 30)] {
            let buf = render_to_buffer(w, h, |f| crate::ui::render(f, &m));
            // The grid box starts under the top box, at row 3
            assert_eq!(buf[(0, 3)].fg, Color::Cyan, "{w}");
            let panel = (0..h)
                .flat_map(|y| (0..w).map(move |x| (x, y)))
                .find(|&(x, y)| (x, y) != (0, 3) && buf[(x, y)].symbol() == "┌" && y >= 3)
                .unwrap();
            assert_eq!(buf[panel].fg, theme::GRAY, "{w}");
        }
    }

    fn find(out: &str, needle: &str) -> (usize, usize) {
        for (y, line) in out.lines().enumerate() {
            if let Some(i) = line.find(needle) {
                return (y, line[..i].chars().count());
            }
        }
        panic!("{needle:?} not on screen:\n{out}");
    }

    #[test]
    fn a_mapped_task_has_a_gray_marker_after_its_name() {
        let m = reports_ingest();
        let out = draw(&m, 120, 30);
        let row = |name: &str| {
            out.lines()
                .find(|l| l.trim_start_matches(['│', ' ']).starts_with(name))
                .unwrap_or_else(|| panic!("no {name} row:\n{out}"))
                .to_string()
        };
        assert!(row("fan_out").contains("fan_out [ ]"), "{out}");
        for plain in ["extract_reports", "validate_schema", "load_rows"] {
            assert!(!row(plain).contains("[ ]"), "{out}");
        }
        let (y, x) = find(&out, "fan_out [ ]");
        let buf = render_to_buffer(120, 30, |f| crate::ui::render(f, &m));
        let mark = (x + "fan_out ".len()) as u16;
        assert_eq!(buf[(mark, y as u16)].symbol(), "[");
        assert_eq!(buf[(mark, y as u16)].fg, theme::GRAY);
        assert_ne!(buf[(x as u16, y as u16)].fg, theme::GRAY);
    }

    #[test]
    fn a_long_mapped_name_is_cut_before_its_marker() {
        let mut m = reports_ingest();
        let long = "x".repeat(40);
        feed(
            &mut m,
            ResponseBody::DagDetails {
                details: serde_json::from_value(serde_json::json!({
                    "dag_id": "reports_ingest", "is_paused": false, "fileloc": "/r.py",
                    "file_token": "t",
                }))
                .unwrap(),
                tasks: vec![task(&long, &[], true), task("short", &[], false)],
            },
        );
        let out = draw(&m, 120, 30);
        let row = out
            .lines()
            .find(|l| l.contains("xxxx"))
            .unwrap_or_else(|| panic!("{out}"));
        let label: String = row.chars().skip(1).take(34).collect();
        assert!(label.ends_with("… [ ] "), "{label:?}\n{out}");
    }

    #[test]
    fn details_snapshot() {
        insta::assert_snapshot!(draw(&reports_ingest(), 120, 30));
    }

    #[test]
    fn side_by_side_details_snapshot() {
        insta::assert_snapshot!(draw(&reports_ingest(), 160, 30));
    }

    #[test]
    fn header_names_the_dag_and_its_schedule() {
        let out = draw(&reports_ingest(), 119, 30);
        let line = out.lines().nth(3).unwrap();
        assert!(
            line.starts_with(
                "┌ DAGs ▸ reports_ingest   active   At 06:00   next tmrw 06:00   owner data-eng   tags reports "
            ),
            "{line}"
        );
    }

    #[test]
    fn the_header_draws_local_tags_magenta() {
        use ratatui::style::Color;
        let mut m = reports_ingest();
        m.tags
            .local
            .set_exact("reports_ingest", vec!["mine".into()]);
        let b = render_to_buffer(160, 30, |f| crate::ui::render(f, &m));
        let y = 3;
        let row: String = (0..b.area.width).map(|x| b[(x, y)].symbol()).collect();
        let at = |needle: &str| row[..row.find(needle).unwrap()].chars().count() as u16;
        // The header cuts `reports` short at this width
        assert!(row.contains("tags mine re"), "{row}");
        let x = at("tags mine");
        assert_eq!(b[(x, y)].fg, theme::GRAY);
        assert_eq!(b[(x + 5, y)].fg, Color::Magenta);
        assert_eq!(b[(x + 10, y)].fg, theme::GRAY);
    }

    #[test]
    fn a_dag_without_tags_shows_no_tags_in_the_header() {
        let mut m = reports_ingest();
        m.instances[0].dags[0].tags.clear();
        let out = draw(&m, 119, 30);
        let line = out.lines().nth(3).unwrap();
        assert!(line.contains("owner data-eng ─"), "{line}");
        assert!(!line.contains("tags"), "{line}");
    }

    #[test]
    fn the_tags_are_cut_first_in_a_narrow_header() {
        let out = draw(&reports_ingest(), 82, 30);
        let line = out.lines().nth(3).unwrap();
        assert!(
            line.contains("owner data-eng") && !line.contains("tags"),
            "{line}"
        );
        assert!(line.contains("… "), "{line}");
    }

    #[test]
    fn a_narrow_header_ends_in_an_ellipsis() {
        let out = draw(&reports_ingest(), 50, 30);
        let line = out.lines().nth(3).unwrap();
        assert_eq!(line.chars().count(), 50, "{line}");
        assert!(line.contains('…'), "{line}");
    }

    #[test]
    fn a_paused_dag_says_so_and_shows_no_next_run() {
        let mut m = reports_ingest();
        m.instances[0]
            .details
            .get_mut("reports_ingest")
            .unwrap()
            .details
            .as_mut()
            .unwrap()
            .dag
            .is_paused = true;
        let line = draw(&m, 119, 30).lines().nth(3).unwrap().to_string();
        assert!(line.contains("paused") && !line.contains("next"), "{line}");
    }

    #[test]
    fn each_bar_sits_over_its_runs_column() {
        let out = body(&reports_ingest(), 119, 30);
        let run_row = out.lines().find(|l| l.starts_with(" run")).unwrap();
        let run_col = run_row.chars().position(|c| c == '✗').unwrap();
        let bottom = out.lines().find(|l| l.contains("0 ┤")).unwrap();
        let bar_col =
            bottom.chars().count() - bottom.chars().rev().position(|c| c == '█').unwrap() - 2;
        assert_eq!(bar_col, run_col, "{out}");
        let (date_row, date_col) = find(&out, "11-27");
        assert!(date_row < out.lines().position(|l| l.contains("0 ┤")).unwrap());
        assert_eq!(date_col + 6, run_col, "11-27 is one column left of 11-28");
        let (_, dur_col) = find(&out, "41m");
        let (_, label) = find(&out, "duration 41m");
        assert!(dur_col > label);
    }

    #[test]
    fn the_failed_run_has_a_red_bar_and_a_red_cell() {
        let m = reports_ingest();
        let buffer = render_to_buffer(119, 30, |f| crate::ui::render(f, &m));
        let at = |needle: &str| {
            let out = draw(&m, 119, 30);
            let (y, x) = find(&out, needle);
            (x as u16, y as u16)
        };
        let (x, y) = at("✗");
        assert_eq!(buffer[(x, y)].fg, Color::Red);
        // 28th is the failed run; its bar is the only red one in the chart
        let out = draw(&m, 119, 30);
        let bar_row = out.lines().position(|l| l.contains("0 ┤")).unwrap() as u16;
        let reds = (0..119)
            .filter(|x| {
                buffer[(*x, bar_row)].fg == Color::Red && buffer[(*x, bar_row)].symbol() != " "
            })
            .count();
        assert_eq!(reds, 2, "one failed bar is two cells wide");
        let cyans = (0..119)
            .filter(|x| {
                buffer[(*x, bar_row)].fg == Color::Cyan && buffer[(*x, bar_row)].symbol() != " "
            })
            .count();
        assert!(cyans >= 2);
    }

    #[test]
    fn mapped_cells_show_the_failure_count() {
        let out = body(&reports_ingest(), 119, 30);
        let line = out.lines().find(|l| l.contains("fan_out")).unwrap();
        assert!(line.trim_end().ends_with("1✗/12"), "{line}");
        assert!(line.contains('■'), "{line}");
    }

    #[test]
    fn tasks_are_listed_upstream_first() {
        let out = body(&reports_ingest(), 119, 30);
        let rows: Vec<usize> = ["extract_reports", "validate_schema", "fan_out", "load_rows"]
            .iter()
            .map(|t| find(&out, t).0)
            .collect();
        assert!(rows.windows(2).all(|w| w[0] < w[1]), "{rows:?}");
    }

    #[test]
    fn the_cursor_cell_is_reversed() {
        let mut m = reports_ingest();
        *m.nav.base_mut() = Screen::DagDetails {
            dag_id: "reports_ingest".into(),
            cursor: GridCursor::Cell { task: 3, run: 0 },
            scroll: 0,
        };
        let buffer = render_to_buffer(119, 30, |f| crate::ui::render(f, &m));
        let out = draw(&m, 119, 30);
        let (row, _) = find(&out, "load_rows");
        let reversed = (0..119)
            .filter(|x| {
                buffer[(*x, row as u16)]
                    .modifier
                    .contains(Modifier::REVERSED)
            })
            .count();
        assert_eq!(reversed, 5);
    }

    #[test]
    fn older_runs_scroll_into_view_and_the_newest_leaves() {
        let mut m = reports_ingest();
        m.ui.width = 22 + 6 * 3;
        *m.nav.base_mut() = Screen::DagDetails {
            dag_id: "reports_ingest".into(),
            cursor: GridCursor::Run(9),
            scroll: 0,
        };
        let out = body(&m, 42, 24);
        assert!(out.contains("11-19") && out.contains("11-21"), "{out}");
        assert!(!out.contains("11-28") && !out.contains('✗'), "{out}");
    }

    #[test]
    fn a_scheduled_run_is_labelled_with_its_scheduled_time_not_its_logical_date() {
        let mut m = reports_ingest();
        let state = m.instances[0].details.get_mut("reports_ingest").unwrap();
        for run in &mut state.runs {
            let start = run.logical_date.unwrap();
            run.data_interval_end = Some(start);
            run.logical_date = Some(start - chrono::Duration::days(1));
        }
        let out = body(&m, 119, 30);
        let (_, newest) = find(&out, "11-28");
        let run_row = out.lines().find(|l| l.starts_with(" run")).unwrap();
        assert_eq!(
            newest,
            run_row.chars().position(|c| c == '✗').unwrap(),
            "{out}"
        );
        assert!(!out.contains("11-18"), "{out}");
    }

    #[test]
    fn the_grid_says_loading_runs_until_the_runs_arrive() {
        let mut m = model();
        m.open_details("empty".into());
        feed(
            &mut m,
            ResponseBody::DagDetails {
                details: serde_json::from_value(serde_json::json!({
                    "dag_id": "empty", "is_paused": false, "fileloc": "/e.py", "file_token": "t",
                }))
                .unwrap(),
                tasks: vec![task("only", &[], false)],
            },
        );
        let out = body(&m, 100, 20);
        assert!(out.contains("loading runs…"), "{out}");
        assert!(!out.contains("no runs yet"), "{out}");
        for row in [" run", " only"] {
            let line = out.lines().find(|l| l.starts_with(row)).unwrap();
            assert!(!line.contains('·'), "{line}");
        }
        feed(
            &mut m,
            ResponseBody::Runs {
                dag_id: "empty".into(),
                runs: vec![],
                made_last: Vec::new(),
            },
        );
        let out = body(&m, 100, 20);
        assert!(
            out.contains("no runs yet") && !out.contains("loading runs"),
            "{out}"
        );
    }

    #[test]
    fn a_dag_without_runs_shows_tasks_with_dots_and_an_empty_chart() {
        let mut m = model();
        m.open_details("empty".into());
        feed(
            &mut m,
            ResponseBody::DagDetails {
                details: serde_json::from_value(serde_json::json!({
                    "dag_id": "empty", "is_paused": false, "fileloc": "/e.py", "file_token": "t",
                }))
                .unwrap(),
                tasks: vec![task("only", &[], false)],
            },
        );
        feed(
            &mut m,
            ResponseBody::Runs {
                dag_id: "empty".into(),
                runs: vec![],
                made_last: Vec::new(),
            },
        );
        let out = body(&m, 100, 20);
        assert!(out.contains("no runs yet"), "{out}");
        let line = out.lines().find(|l| l.contains("only")).unwrap();
        assert!(line.contains('·'), "{line}");
        assert!(!out.contains('█'), "{out}");
    }

    #[test]
    fn a_failed_details_load_does_not_also_say_loading() {
        let mut m = model();
        m.open_details("gone".into());
        feed(
            &mut m,
            ResponseBody::Error {
                request: crate::services::instance::RequestKey::DagDetails("gone".into()),
                error: crate::airflow::client::ClientError::NotFound,
            },
        );
        assert!(!body(&m, 100, 20).contains("loading"));
    }

    #[test]
    fn a_failed_details_load_shows_one_plain_line() {
        let mut m = model();
        m.open_details("gone".into());
        feed(
            &mut m,
            ResponseBody::Error {
                request: crate::services::instance::RequestKey::DagDetails("gone".into()),
                error: crate::airflow::client::ClientError::NotFound,
            },
        );
        let out = body(&m, 100, 20);
        assert_eq!(
            out.lines().next().unwrap(),
            " Couldn't load this DAG: Airflow doesn't have that page."
        );
        assert!(!out.contains("NotFound"), "{out}");
    }

    #[test]
    fn a_running_run_with_no_end_date_draws_a_bar_up_to_now() {
        let mut m = reports_ingest();
        let r = serde_json::from_value(serde_json::json!({
            "dag_id": "reports_ingest", "dag_run_id": "now", "run_type": "scheduled",
            "state": "running", "logical_date": "2026-11-29T06:00:00Z",
            "start_date": "2026-11-28T08:40:00Z",
        }))
        .unwrap();
        feed(
            &mut m,
            ResponseBody::Runs {
                dag_id: "reports_ingest".into(),
                runs: vec![r],
                made_last: Vec::new(),
            },
        );
        let out = body(&m, 119, 30);
        assert!(out.contains("30m"), "{out}");
        assert!(out.contains('▶'), "{out}");
    }

    #[test]
    fn tasks_that_do_not_fit_scroll_with_the_cursor() {
        let mut m = reports_ingest();
        *m.nav.base_mut() = Screen::DagDetails {
            dag_id: "reports_ingest".into(),
            cursor: GridCursor::Cell { task: 3, run: 0 },
            scroll: 0,
        };
        // Body is 11 rows: 9 fixed, 2 for tasks
        let out = body(&m, 120, 17);
        assert!(out.contains("load_rows"), "{out}");
        assert!(!out.contains("extract_reports"), "{out}");
    }

    #[test]
    fn small_terminals_do_not_panic() {
        let m = reports_ingest();
        for (w, h) in [(80, 24), (40, 10), (20, 5), (1, 1)] {
            body(&m, w, h);
        }
    }
    /// Times for every task instance of `reports_ingest()`. On 11-28,
    /// `load_rows` waits 9 minutes in the queue, then runs 22 and fails.
    fn with_times(m: &mut Model) {
        let at = |day: usize, clock: &str| format!("2026-11-{day}T06:{clock}Z");
        let timed = |id: &str, task: &str, map_index: i64, state: &str, times: [String; 3]| {
            serde_json::from_value(serde_json::json!({
                "dag_id": "reports_ingest", "dag_run_id": id, "task_id": task,
                "map_index": map_index, "state": state, "try_number": 1,
                "queued_when": times[0], "start_date": times[1], "end_date": times[2],
            }))
            .unwrap()
        };
        let mut tis = Vec::new();
        for day in 19..=28 {
            let failed = day == 28;
            let id = format!("scheduled__{day}");
            let t = |q: &str, s: &str, e: &str| [at(day, q), at(day, s), at(day, e)];
            tis.push(timed(
                &id,
                "extract_reports",
                -1,
                "success",
                t("00:00", "00:10", "02:00"),
            ));
            tis.push(timed(
                &id,
                "validate_schema",
                -1,
                "success",
                t("02:00", "02:05", "03:00"),
            ));
            for k in 0..12 {
                let (state, end) = if failed && k == 6 {
                    ("failed", "09:00")
                } else {
                    ("success", "05:00")
                };
                tis.push(timed(&id, "fan_out", k, state, t("03:00", "03:10", end)));
            }
            let load = if failed {
                timed(&id, "load_rows", -1, "failed", t("10:00", "19:00", "41:00"))
            } else {
                timed(
                    &id,
                    "load_rows",
                    -1,
                    "success",
                    t("05:00", "05:05", "12:00"),
                )
            };
            tis.push(load);
        }
        feed(
            m,
            ResponseBody::GridTis {
                dag_id: "reports_ingest".into(),
                tis,
            },
        );
    }

    fn timed_bars() -> Model {
        let mut m = reports_ingest();
        with_times(&mut m);
        m.ui.bars = true;
        m
    }

    const BAR_GLYPHS: &str = "░█▏▎▍▌▋▊▉";

    fn line_of<'a>(out: &'a str, needle: &str) -> &'a str {
        out.lines()
            .find(|l| l.contains(needle))
            .unwrap_or_else(|| panic!("{needle:?} not on screen:\n{out}"))
    }

    #[test]
    fn bars_replace_the_squares() {
        // Tall enough for fan_out's 12 instance rows above load_rows
        let out = draw(&timed_bars(), 120, 60);
        let line = line_of(&out, "load_rows");
        assert!(!line.contains('■') && !line.contains('✗'), "{line}");
        assert!(line.chars().any(|c| BAR_GLYPHS.contains(c)), "{line}");
    }

    #[test]
    fn a_mapped_task_bar_is_its_longest_instance() {
        let mut m = crate::ui::testing::details_model();
        let timed = |task: &str, map_index: i64, state: &str, end: &str| {
            serde_json::from_value(serde_json::json!({
                "dag_id": "d", "dag_run_id": "r1", "task_id": task, "map_index": map_index,
                "state": state, "try_number": 1,
                "start_date": "2026-11-27T06:00:00Z", "end_date": format!("2026-11-27T06:{end}Z"),
            }))
            .unwrap()
        };
        feed(
            &mut m,
            ResponseBody::GridTis {
                dag_id: "d".into(),
                tis: vec![
                    timed("plain", -1, "success", "01:00"),
                    timed("fan", 0, "success", "01:00"),
                    timed("fan", 1, "failed", "05:00"),
                    timed("fan", 2, "success", "02:00"),
                ],
            },
        );
        m.ui.bars = true;
        let out = draw(&m, 120, 30);
        let (row, _) = find(&out, "fan [ ]");
        let line = out.lines().nth(row).unwrap();
        assert!(line.contains("█████████"), "{line}");
        assert!(!line.contains("✗/"), "{line}");
        let col = line[..line.find('█').unwrap()].chars().count();
        let b = render_to_buffer(120, 30, |f| crate::ui::render(f, &m));
        assert_eq!(b[(col as u16, row as u16)].fg, Color::Red);
    }

    #[test]
    fn the_bar_cursor_has_a_gray_background() {
        let mut m = timed_bars();
        *m.nav.base_mut() = Screen::DagDetails {
            dag_id: "reports_ingest".into(),
            cursor: GridCursor::Cell { task: 3, run: 0 },
            scroll: 0,
        };
        let buffer = render_to_buffer(119, 30, |f| crate::ui::render(f, &m));
        let (row, _) = find(&draw(&m, 119, 30), "load_rows");
        let row = |x: u16| &buffer[(x, row as u16)];
        assert_eq!((0..119).filter(|x| row(*x).bg == theme::GRAY).count(), 9);
        assert!(
            (0..119).all(|x| !row(x).modifier.contains(Modifier::REVERSED)),
            "bars are not reversed"
        );
    }

    #[test]
    fn bars_before_task_instances_arrive_draw_no_bars() {
        let mut m = reports_ingest();
        m.instances[0]
            .details
            .get_mut("reports_ingest")
            .unwrap()
            .tis
            .clear();
        m.ui.bars = true;
        let out = draw(&m, 120, 30);
        for task in ["extract_reports", "validate_schema", "load_rows"] {
            let line = line_of(&out, task);
            assert!(!line.chars().any(|c| BAR_GLYPHS.contains(c)), "{line}");
        }
    }

    #[test]
    fn bars_fit_one_run_in_a_narrow_terminal() {
        let out = draw(&timed_bars(), 40, 30);
        let dates = line_of(&out, "11-28");
        assert!(!dates.contains("11-27"), "{dates}");
    }

    #[test]
    fn bars_snapshot() {
        insta::assert_snapshot!(draw(&timed_bars(), 120, 50));
    }

    /// A dated task instance of DAG `d` in `run`, started 06:00 and run `minutes`.
    fn timed_d(run: &str, task: &str, map_index: i64, minutes: u32) -> TaskInstance {
        serde_json::from_value(serde_json::json!({
            "dag_id": "d", "dag_run_id": run, "task_id": task, "map_index": map_index,
            "state": "success", "try_number": 1,
            "start_date": "2026-11-27T06:00:00Z",
            "end_date": format!("2026-11-27T06:{minutes:02}:00Z"),
        }))
        .unwrap()
    }

    /// `details_model()` with bars on and `n` dated `fan` instances in run `r1`.
    fn fan_bars(n: i64) -> Model {
        let mut m = crate::ui::testing::details_model();
        let mut tis = vec![timed_d("r1", "plain", -1, 1)];
        tis.extend((0..n).map(|i| timed_d("r1", "fan", i, 1 + (i % 5) as u32)));
        feed(
            &mut m,
            ResponseBody::GridTis {
                dag_id: "d".into(),
                tis,
            },
        );
        m.ui.bars = true;
        m
    }

    fn set_cursor(m: &mut Model, cursor: GridCursor) {
        if let Screen::DagDetails { cursor: c, .. } = m.nav.base_mut() {
            *c = cursor;
        }
    }

    #[test]
    fn bars_list_instances_under_a_mapped_task() {
        let mut m = fan_bars(3);
        let out = draw(&m, 120, 40);
        let (fan, _) = find(&out, "fan [ ]");
        let lines: Vec<&str> = out.lines().collect();
        for (i, index) in ["│   0 ", "│   1 ", "│   2 "].iter().enumerate() {
            assert!(
                lines[fan + 1 + i].starts_with(index),
                "{}",
                lines[fan + 1 + i]
            );
        }
        m.ui.bars = false;
        assert!(!draw(&m, 120, 40).contains("│   0 "));
    }

    #[test]
    fn instance_rows_show_the_newest_label() {
        let mut m = fan_bars(1);
        feed(
            &mut m,
            ResponseBody::Runs {
                dag_id: "d".into(),
                runs: vec![
                    serde_json::from_value(serde_json::json!({
                        "dag_id": "d", "dag_run_id": "r0", "run_type": "scheduled",
                        "state": "success", "logical_date": "2026-11-26T06:00:00Z",
                    }))
                    .unwrap(),
                ],
                made_last: Vec::new(),
            },
        );
        let labelled = |run: &str, label: &str| {
            let mut t = timed_d(run, "fan", 0, 2);
            t.rendered_map_index = Some(label.into());
            t
        };
        feed(
            &mut m,
            ResponseBody::GridTis {
                dag_id: "d".into(),
                tis: vec![labelled("r1", "item=1"), labelled("r0", "item=9")],
            },
        );
        let out = draw(&m, 120, 30);
        assert!(out.contains("│   0 item=1 "), "{out}");
    }

    #[test]
    fn instance_rows_stop_at_fifty() {
        let out = draw(&fan_bars(60), 160, 80);
        assert!(out.contains("… 10 more · Tab lists them all"), "{out}");
        assert!(out.contains("│   49 "), "{out}");
        assert!(!out.contains("│   50 "), "{out}");
    }

    #[test]
    fn the_bar_cursor_follows_the_picked_instance() {
        let mut m = fan_bars(3);
        set_cursor(&mut m, GridCursor::Cell { task: 1, run: 0 });
        m.ui.mapped_pick = Some(1);
        let out = draw(&m, 120, 30);
        let (row, _) = find(&out, "│   1 ");
        let buffer = render_to_buffer(120, 30, |f| crate::ui::render(f, &m));
        let gray = (0..120)
            .filter(|x| buffer[(*x, row as u16)].bg == theme::GRAY)
            .count();
        assert_eq!(gray, 9);
    }

    #[test]
    fn instance_rows_scroll_with_the_cursor() {
        let mut m = fan_bars(12);
        set_cursor(&mut m, GridCursor::Cell { task: 1, run: 0 });
        m.ui.mapped_pick = Some(11);
        let out = draw(&m, 120, 24);
        assert!(out.contains("│   11 "), "{out}");
        assert!(!out.contains("│   0 "), "{out}");
    }

    #[test]
    fn the_bar_cursor_shows_on_a_run_without_that_instance() {
        let mut m = fan_bars(3);
        feed(
            &mut m,
            ResponseBody::Runs {
                dag_id: "d".into(),
                runs: vec![
                    serde_json::from_value(serde_json::json!({
                        "dag_id": "d", "dag_run_id": "r0", "run_type": "scheduled",
                        "state": "success", "logical_date": "2026-11-26T06:00:00Z",
                    }))
                    .unwrap(),
                ],
                made_last: Vec::new(),
            },
        );
        feed(
            &mut m,
            ResponseBody::GridTis {
                dag_id: "d".into(),
                tis: vec![timed_d("r0", "fan", 0, 2)],
            },
        );
        set_cursor(&mut m, GridCursor::Cell { task: 1, run: 1 });
        m.ui.mapped_pick = Some(2);
        let out = draw(&m, 120, 40);
        let (row, col) = find(&out, "│   2 ");
        let buffer = render_to_buffer(120, 40, |f| crate::ui::render(f, &m));
        let cell = |x: u16| &buffer[(x, row as u16)];
        assert_eq!((0..120).filter(|x| cell(*x).bg == theme::GRAY).count(), 9);
        assert!(
            cell(col as u16 + 4).modifier.contains(Modifier::BOLD),
            "the cursor row's label is bold"
        );
    }

    #[test]
    fn a_gray_cell_under_the_bar_cursor_turns_black() {
        let mut m = fan_bars(3);
        let queued: TaskInstance = serde_json::from_value(serde_json::json!({
            "dag_id": "d", "dag_run_id": "r1", "task_id": "plain", "map_index": -1,
            "state": "queued", "try_number": 1, "queued_when": "2026-11-28T09:00:00Z",
        }))
        .unwrap();
        let mut tis = vec![queued];
        tis.extend((0..3).map(|i| timed_d("r1", "fan", i, 2)));
        feed(
            &mut m,
            ResponseBody::GridTis {
                dag_id: "d".into(),
                tis,
            },
        );
        set_cursor(&mut m, GridCursor::Cell { task: 0, run: 0 });
        let out = draw(&m, 120, 40);
        let (row, _) = find(&out, "│ plain");
        let line = out.lines().nth(row).unwrap();
        let col = line[..line.find('░').expect("a queued bar")]
            .chars()
            .count();
        let buffer = render_to_buffer(120, 40, |f| crate::ui::render(f, &m));
        let cell = &buffer[(col as u16, row as u16)];
        assert_eq!((cell.fg, cell.bg), (Color::Black, theme::GRAY));
    }

    #[test]
    fn instance_rows_come_from_the_runs_on_screen() {
        let mut m = fan_bars(3);
        feed(
            &mut m,
            ResponseBody::Runs {
                dag_id: "d".into(),
                runs: vec![
                    serde_json::from_value(serde_json::json!({
                        "dag_id": "d", "dag_run_id": "r0", "run_type": "scheduled",
                        "state": "success", "logical_date": "2026-11-26T06:00:00Z",
                    }))
                    .unwrap(),
                ],
                made_last: Vec::new(),
            },
        );
        feed(
            &mut m,
            ResponseBody::GridTis {
                dag_id: "d".into(),
                tis: (0..12).map(|i| timed_d("r0", "fan", i, 2)).collect(),
            },
        );
        // One bar column fits, so only the newest run, r1, is on screen
        let out = draw(&m, 40, 40);
        assert!(out.contains("│   2 "), "{out}");
        assert!(!out.contains("│   3 "), "{out}");
    }

    #[test]
    fn a_full_bar_under_the_cursor_shades_so_the_gray_shows() {
        let mut m = timed_bars();
        // load_rows on 11-28 is the longest bar, so it fills its cell
        *m.nav.base_mut() = Screen::DagDetails {
            dag_id: "reports_ingest".into(),
            cursor: GridCursor::Cell { task: 3, run: 0 },
            scroll: 0,
        };
        let out = draw(&m, 120, 60);
        let line = line_of(&out, "load_rows");
        assert!(line.contains("░░░▓▓▓▓▓▓"), "{line}");
        assert!(!line.contains("░░░█"), "{line}");
    }

    #[test]
    fn no_text_is_dark_gray() {
        let b = render_to_buffer(119, 30, |f| crate::ui::render(f, &model()));
        crate::ui::testing::assert_no_dark_gray_text(&b, "details");
    }
}
