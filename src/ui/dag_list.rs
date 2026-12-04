use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
    style::{Modifier, Style},
    text::{Line, Span},
    widgets::Paragraph,
};

use crate::airflow::types::RunState;
use crate::logic::dag_list::{DagGroup, DagRow, ListRow, import_summary, name_width};
use crate::logic::dag_search::{MatchField, RowMatch};
use crate::logic::failing::failing_dags;
use crate::logic::failure::{FailureLine, newest_failed_run};
use crate::logic::format::{next_run_label, run_time_label, short_duration};
use crate::logic::states::{StateColor, run_symbol};
use crate::model::Model;
use crate::ui::frame::fit_spans;
use crate::ui::{search_box, theme};

const MARK: usize = 2;
const ID: usize = 35;
/// Wide enough for `Sun 17:00` and a space.
const SCHEDULE: usize = 10;
const LAST_RUN: usize = 15;
const LAST_TEN: usize = 12;
/// Wide enough for `Mon 30 06:00` and a space.
const NEXT_RUN: usize = 13;
const TAGS_MIN: usize = 8;
const NAME_MIN: usize = 8;
const ID_MIN: usize = 12;

/// A group of rows, each with what the DAG filter matched in it.
type Group = (DagGroup, Vec<(ListRow, Option<RowMatch>)>);

/// Which columns fit. When the terminal narrows, tags go first, then the
/// name shrinks and goes, then next run, then schedule; after that the DAG id shrinks.
#[derive(Debug, PartialEq, Eq)]
struct Columns {
    id: usize,
    schedule: bool,
    next_run: bool,
    /// The name cell's width with its trailing space. `0` when hidden.
    name: usize,
    tags: bool,
}

/// `longest` is the longest display name, `0` when there are none.
fn columns(width: usize, longest: usize) -> Columns {
    let base = MARK + ID + LAST_RUN + LAST_TEN;
    let schedule = width >= base + SCHEDULE;
    let next_run = schedule && width >= base + SCHEDULE + NEXT_RUN;
    let room = if next_run {
        width - (base + SCHEDULE + NEXT_RUN)
    } else {
        0
    };
    let natural = if longest == 0 {
        0
    } else {
        longest.max("name".len()) + 1
    };
    let fit = natural.min(room);
    let name = if fit >= natural.min(NAME_MIN) { fit } else { 0 };
    let tags = next_run && room - name >= TAGS_MIN;
    let id = if width >= base {
        ID
    } else {
        width.saturating_sub(MARK + LAST_RUN + LAST_TEN).max(ID_MIN)
    };
    Columns {
        id,
        schedule,
        next_run,
        name,
        tags,
    }
}

/// `text` with each control character as a space, so it stays on one line.
fn one_line(text: &str) -> String {
    text.chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect()
}

/// `text` cut to `width` characters with `…`, then padded with spaces to `width`.
fn fit(text: &str, width: usize) -> String {
    let len = text.chars().count();
    if len <= width {
        format!("{text:<width$}")
    } else {
        let head: String = text.chars().take(width.saturating_sub(1)).collect();
        format!("{head}…")
    }
}

/// An id column cell: the text cut to leave one space before the next column.
fn cell(text: &str, width: usize) -> String {
    fit(text, width.saturating_sub(1)) + " "
}

/// How many leading characters of a `len`-character text `fit(text, width)` shows.
fn shown_chars(len: usize, width: usize) -> usize {
    if len <= width {
        len
    } else {
        width.saturating_sub(1)
    }
}

/// The matched letters of `text` that `cell(text, width)` still shows.
fn cell_marks(positions: &[u32], text: &str, width: usize) -> Vec<usize> {
    let shown = shown_chars(text.chars().count(), width.saturating_sub(1));
    positions
        .iter()
        .map(|&p| p as usize)
        .filter(|&p| p < shown)
        .collect()
}

/// The matched letters of a display name inside the name cell, when the
/// column shows and none of them is cut off. `None` means the `↳` line shows them.
fn name_marks(name: &str, positions: &[u32], cols: &Columns) -> Option<Vec<usize>> {
    if cols.name == 0 {
        return None;
    }
    let marks = cell_marks(positions, name, cols.name);
    (marks.len() == positions.len()).then_some(marks)
}

/// `text` in `style`, with the characters at `marks` in `theme::MATCH`.
fn marked(text: &str, marks: &[usize], style: Style) -> Vec<Span<'static>> {
    let mut spans = Vec::new();
    let mut run = String::new();
    let mut run_marked = false;
    for (at, c) in text.chars().enumerate() {
        let is_marked = marks.contains(&at);
        if is_marked != run_marked && !run.is_empty() {
            let style = if run_marked { theme::MATCH } else { style };
            spans.push(Span::styled(std::mem::take(&mut run), style));
        }
        run_marked = is_marked;
        run.push(c);
    }
    if !run.is_empty() {
        spans.push(Span::styled(
            run,
            if run_marked { theme::MATCH } else { style },
        ));
    }
    spans
}

/// `DAGs · 17 · 3 failing · 1 broken file`, without the parts that are zero.
/// `DAGs · 3 of 47 match "prce"` while the DAG filter is on. Both end in
/// ` · running only` while `R` is on.
pub fn title(model: &Model) -> Line<'static> {
    let Some(instance) = model.selected_instance() else {
        return Line::raw("DAGs");
    };
    let running_only = if model.nav.list().1.only_running {
        " · running only"
    } else {
        ""
    };
    if let Some(found) = model.dag_matches() {
        return Line::raw(format!(
            "DAGs · {} of {} match \"{}\"{running_only}",
            found.len(),
            model.dag_row_total(),
            model.ui.dag_search.text
        ));
    }
    let mut text = "DAGs".to_string();
    let count = instance.dags.len();
    if count > 0 {
        text += &format!(" · {count}");
    }
    let failing = failing_dags(
        &instance.dags,
        &instance.recent_runs,
        &instance.import_errors,
    );
    if failing > 0 {
        text += &format!(" · {failing} failing");
    }
    match instance.broken_file_count() {
        0 => {}
        1 => text += " · 1 broken file",
        n => text += &format!(" · {n} broken files"),
    }
    text += running_only;
    Line::raw(text)
}

pub fn render(f: &mut Frame, area: Rect, model: &Model) {
    let Some(instance) = model.selected_instance() else {
        return;
    };
    let [tag_row, header, list] = Layout::vertical([
        Constraint::Length(1),
        Constraint::Length(1),
        Constraint::Min(0),
    ])
    .areas(area);

    let inset = |r: Rect| Rect {
        x: r.x + 1.min(r.width),
        width: r.width.saturating_sub(2),
        ..r
    };
    let (tag_row, header, list) = (inset(tag_row), inset(header), inset(list));
    f.render_widget(
        Paragraph::new(tag_row_line(model, tag_row.width as usize)),
        tag_row,
    );
    let cols = columns(header.width as usize, name_width(&instance.dags));
    f.render_widget(Paragraph::new(header_line(&cols)), header);

    let list = if model.ui.dag_search.typing {
        let [list, search] =
            Layout::vertical([Constraint::Min(0), Constraint::Length(1)]).areas(list);
        let line = search_box::line(&model.ui.dag_search, search.width as usize);
        f.render_widget(Paragraph::new(line), search);
        list
    } else {
        list
    };

    let groups: Vec<Group> = match model.dag_matches() {
        Some(found) if found.is_empty() => {
            f.render_widget(Paragraph::new(no_match_lines(model)), list);
            return;
        }
        Some(found) => vec![(
            DagGroup::Matches,
            found.into_iter().map(|(row, m)| (row, Some(m))).collect(),
        )],
        None if model.running_waits_for_runs() => {
            let line = Line::styled("  Loading runs…", theme::SECONDARY);
            f.render_widget(Paragraph::new(line), list);
            return;
        }
        None if model.running_hides_every_row() => {
            f.render_widget(Paragraph::new(nothing_running_line(model)), list);
            return;
        }
        None => model
            .dag_rows()
            .into_iter()
            .map(|(group, rows)| (group, rows.into_iter().map(|r| (r, None)).collect()))
            .collect(),
    };
    let (selected, _) = model.nav.list();
    let mut lines: Vec<Line> = Vec::new();
    let mut kinds: Vec<LineKind> = Vec::new();
    let mut cursor_line = 0;
    let mut cursor_end = 0;
    let mut index = 0;
    for (group, rows) in &groups {
        if *group != DagGroup::Matches {
            lines.push(Line::styled(group_title(*group), theme::SECONDARY));
            kinds.push(LineKind::Header);
        }
        for (row, found) in rows {
            let is_selected = index == selected;
            if is_selected {
                cursor_line = lines.len();
            }
            let width = list.width as usize;
            let id_marks = found
                .as_ref()
                .filter(|m| m.field == MatchField::Id)
                .map_or(&[][..], |m| m.positions.as_slice());
            // A display-name match lights the name cell, or else gets a `↳` line
            let name_in_cell = match (row, found) {
                (ListRow::Dag(dag), Some(m)) if m.field == MatchField::DisplayName => dag
                    .display_name
                    .as_deref()
                    .and_then(|name| name_marks(name, &m.positions, &cols)),
                _ => None,
            };
            match row {
                ListRow::Dag(row) => {
                    lines.push(row_line(
                        row,
                        &cols,
                        model,
                        is_selected,
                        width,
                        id_marks,
                        name_in_cell.as_deref().unwrap_or_default(),
                    ));
                }
                ListRow::BrokenFile { file, .. } => {
                    lines.push(broken_file_line(file, &cols, is_selected, width, id_marks));
                }
            }
            kinds.push(LineKind::Row);
            let detail = match row {
                ListRow::BrokenFile { line, message, .. } => {
                    Some(import_detail(*line, message, width))
                }
                ListRow::Dag(row) => dag_detail(row, model, width),
            };
            if let Some(detail) = detail {
                lines.push(detail);
                kinds.push(LineKind::Detail);
            }
            if let (ListRow::Dag(row), Some(found)) = (row, found) {
                let field = match found.field {
                    MatchField::DisplayName if name_in_cell.is_none() => {
                        row.display_name.as_deref()
                    }
                    MatchField::Description => row.description.as_deref(),
                    MatchField::Id | MatchField::DisplayName => None,
                };
                if let Some(text) = field {
                    lines.push(match_detail(text, &found.positions, width));
                    kinds.push(LineKind::Detail);
                }
            }
            if is_selected {
                cursor_end = lines.len() - 1;
            }
            index += 1;
        }
    }

    let height = list.height as usize;
    let mut offset = model.ui.list_offset.get();
    let mut window = height;
    for _ in 0..2 {
        if cursor_line < offset {
            offset = cursor_line;
            if offset > 0 && kinds[offset - 1] == LineKind::Header {
                offset -= 1;
            }
        } else if cursor_end >= offset + window {
            offset = cursor_end + 1 - window;
        }
        if offset + window < lines.len() && window == height {
            window = height.saturating_sub(1).max(1);
        } else {
            break;
        }
    }
    offset = offset.min(lines.len().saturating_sub(window));
    while kinds.get(offset) == Some(&LineKind::Detail) && offset < cursor_line {
        offset += 1;
    }
    model.ui.list_offset.set(offset);

    let below = lines.len().saturating_sub(offset + window);
    let mut shown: Vec<Line> = lines.into_iter().skip(offset).take(window).collect();
    if below > 0 {
        let hidden_rows = kinds[offset + window..]
            .iter()
            .filter(|k| **k == LineKind::Row)
            .count();
        let indent = " ".repeat(MARK + cols.id + if cols.schedule { SCHEDULE } else { 0 });
        shown.push(Line::styled(
            format!("{indent}… {hidden_rows} more"),
            theme::SECONDARY,
        ));
    }
    f.render_widget(Paragraph::new(shown), list);
}

/// `tags  all  label count …`. The selected tag is reversed. `‹` and `›` mark tags
/// scrolled out of view.
fn tag_row_line(model: &Model, width: usize) -> Line<'static> {
    let mut tags = model.tag_row();
    let filter = model.tags.filter.as_deref().map(str::to_lowercase);
    if let Some(wanted) = &filter
        && !tags
            .iter()
            .any(|(label, _)| label.to_lowercase() == *wanted)
    {
        tags.insert(0, (model.tags.filter.clone().unwrap_or_default(), 0));
    }

    let mut items: Vec<(String, Option<usize>)> = vec![("all".to_string(), None)];
    items.extend(tags.into_iter().map(|(label, count)| (label, Some(count))));
    let selected = filter.as_deref().map_or(0, |wanted| {
        items
            .iter()
            .position(|(label, _)| label.to_lowercase() == wanted)
            .unwrap_or(0)
    });
    let texts: Vec<String> = items
        .iter()
        .map(|(label, count)| match count {
            Some(count) => format!("{label} {count}"),
            None => label.clone(),
        })
        .collect();
    let (window, more_left, more_right) =
        crate::logic::tags::row_window(&texts, selected, width.saturating_sub(4));

    let index = model.tag_index();
    let mut spans = vec![Span::styled("tags", theme::SECONDARY)];
    if more_left {
        spans.push(Span::styled(" ‹", theme::SECONDARY));
    }
    for i in window {
        let (label, count) = &items[i];
        let local = count.is_some() && index.is_local(label);
        spans.push(Span::raw("  "));
        spans.extend(item(label, *count, i == selected, local));
    }
    if more_right {
        spans.push(Span::styled(" ›", theme::SECONDARY));
    }
    Line::from(spans)
}

/// A local tag's label stays magenta when picked, under the reverse.
fn item(label: &str, count: Option<usize>, picked: bool, local: bool) -> Vec<Span<'static>> {
    let label_style = match (local, picked) {
        (true, true) => theme::LOCAL_TAG.patch(theme::SELECTED),
        (true, false) => theme::LOCAL_TAG,
        (false, true) => theme::SELECTED,
        (false, false) => Style::new(),
    };
    let mut spans = vec![Span::styled(label.to_string(), label_style)];
    if let Some(count) = count {
        let style = if picked {
            theme::SELECTED
        } else {
            theme::SECONDARY
        };
        spans.push(Span::styled(format!(" {count}"), style));
    }
    spans
}

fn group_title(group: DagGroup) -> &'static str {
    match group {
        DagGroup::FailingNow => "failing now",
        DagGroup::RecoveredRecently => "failed in the last 24h, ok now",
        DagGroup::Other => "everything else",
        DagGroup::Matches => "",
    }
}

fn header_line(cols: &Columns) -> Line<'static> {
    let mut text = " ".repeat(MARK);
    text += &cell("DAG", cols.id);
    if cols.schedule {
        text += &cell("sched", SCHEDULE);
    }
    text += &cell("last run", LAST_RUN);
    text += &cell("last 10", LAST_TEN);
    if cols.next_run {
        text += &cell("next run", NEXT_RUN);
    }
    if cols.name > 0 {
        text += &cell("name", cols.name);
    }
    if cols.tags {
        text += "tags";
    }
    Line::styled(text, theme::SECONDARY)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LineKind {
    Header,
    Row,
    /// The second line of a row. The cursor never lands on it.
    Detail,
}

/// What the list says when `R` hides every row.
fn nothing_running_line(model: &Model) -> Line<'static> {
    let text = match model.tags.filter.as_deref() {
        Some(tag) => format!("  No DAG tagged {tag} is running now. Press R to show all."),
        None => "  No DAG is running now. Press R to show all.".to_string(),
    };
    Line::styled(text, theme::SECONDARY)
}

/// `No DAG matches "xyz".`, and how many DAGs the tag filter, `P` or `R` hides
/// that would match.
fn no_match_lines(model: &Model) -> Vec<Line<'static>> {
    let mut lines = vec![Line::styled(
        format!("  No DAG matches \"{}\".", model.ui.dag_search.text),
        theme::SECONDARY,
    )];
    let hidden = match model.hidden_dag_matches() {
        0 => None,
        1 => Some("  1 hidden DAG matches.".to_string()),
        n => Some(format!("  {n} hidden DAGs match.")),
    };
    if let Some(hidden) = hidden {
        let keys = if model.nav.list().1.only_running {
            "press P, or press R"
        } else {
            "or press P"
        };
        lines.push(Line::styled(
            format!("{hidden} Press Tab to go to \"all\", {keys}."),
            theme::SECONDARY,
        ));
    }
    lines
}

/// `↳` and the display name or description the filter matched, on one line.
fn match_detail(text: &str, positions: &[u32], width: usize) -> Line<'static> {
    const HEAD: &str = "    ↳ ";
    // Each control char becomes one space, so the match positions still line up
    let full = format!("{HEAD}{}", one_line(text));
    let shown = shown_chars(full.chars().count(), width);
    let marks: Vec<usize> = positions
        .iter()
        .map(|&p| HEAD.chars().count() + p as usize)
        .filter(|&at| at < shown)
        .collect();
    Line::from(marked(
        fit(&full, width).trim_end(),
        &marks,
        theme::SECONDARY,
    ))
}

/// A file that failed to load: no schedule, runs or tags to show.
fn broken_file_line<'a>(
    file: &str,
    cols: &Columns,
    selected: bool,
    width: usize,
    marks: &[u32],
) -> Line<'a> {
    let mut spans = vec![Span::styled("✗ ", theme::PRODUCTION)];
    let in_cell = cell_marks(marks, file, cols.id);
    spans.extend(marked(&cell(file, cols.id), &in_cell, theme::PRODUCTION));
    if cols.schedule {
        spans.push(Span::styled(cell("—", SCHEDULE), theme::SECONDARY));
    }
    spans.push(Span::styled(cell("import error", LAST_RUN), Style::new()));
    spans.push(Span::styled(cell("—", LAST_TEN), theme::SECONDARY));
    if cols.next_run {
        spans.push(Span::styled(cell("—", NEXT_RUN), theme::SECONDARY));
    }
    if cols.name > 0 {
        spans.push(Span::styled(cell("—", cols.name), theme::SECONDARY));
    }
    if cols.tags {
        spans.push(Span::styled("—", theme::SECONDARY));
    }
    if selected {
        let marks: Vec<usize> = in_cell.iter().map(|at| MARK + at).collect();
        return selected_bar(&spans, width, &marks);
    }
    Line::from(spans)
}

/// The cursor row as one reversed bar. Reversing each coloured span would
/// paint a patchwork. The characters at `marks`, counted from the start of the
/// row, keep `theme::MATCH`.
fn selected_bar<'a>(spans: &[Span], width: usize, marks: &[usize]) -> Line<'a> {
    let text: String = spans.iter().map(|s| s.content.as_ref()).collect();
    Line::from(marked(&format!("{text:<width$}"), marks, theme::SELECTED))
}

/// How many characters `spans` take up.
fn spans_width(spans: &[Span]) -> usize {
    spans.iter().map(|s| s.content.chars().count()).sum()
}

fn import_detail<'a>(line: Option<u32>, message: &str, width: usize) -> Line<'a> {
    let text = match line {
        Some(n) => format!("    ↳ line {n}: {message}"),
        None => format!("    ↳ {message}"),
    };
    Line::styled(fit(&text, width).trim_end().to_string(), theme::SECONDARY)
}

/// The line under a failing DAG: its import error, or else the failed task and its error.
fn dag_detail<'a>(row: &DagRow, model: &Model, width: usize) -> Option<Line<'a>> {
    if row.group != DagGroup::FailingNow {
        return None;
    }
    let instance = model.selected_instance()?;
    let import_error = row
        .import_error
        .then(|| {
            let dag = instance.dags.iter().find(|d| d.dag_id == row.dag_id)?;
            instance
                .import_errors
                .iter()
                .find(|e| e.filename == dag.fileloc)
        })
        .flatten();
    if let Some(error) = import_error {
        let summary = import_summary(error, instance.remote_dags.as_deref());
        return Some(import_detail(summary.line, &summary.message, width));
    }
    let failed_run = (!row.paused)
        .then(|| instance.recent_runs.get(&row.dag_id))
        .flatten()
        .and_then(|runs| newest_failed_run(runs));
    let line = failed_run
        .and_then(|run| {
            instance
                .failure_lines
                .get(&(row.dag_id.clone(), run.dag_run_id.clone()))
        })
        .filter(|line| line.task.is_some());
    let Some(FailureLine {
        task: Some(task),
        error,
        ..
    }) = line
    else {
        return None;
    };
    Some(failure_detail(task, error.as_deref(), width))
}

/// `↳ task: error` with the task part dim, or `↳ task failed` while there is no error.
fn failure_detail<'a>(task: &str, error: Option<&str>, width: usize) -> Line<'a> {
    let Some(error) = error else {
        let text = format!("    ↳ {task} failed");
        return Line::styled(fit(&text, width).trim_end().to_string(), theme::SECONDARY);
    };
    let head = format!("    ↳ {task}:");
    let text = fit(&format!("{head} {error}"), width);
    let text = text.trim_end();
    let split = text
        .char_indices()
        .nth(head.chars().count())
        .map_or(text.len(), |(at, _)| at);
    let (dim, plain) = text.split_at(split);
    Line::from(vec![
        Span::styled(dim.to_string(), theme::SECONDARY),
        Span::raw(plain.to_string()),
    ])
}

fn state_style(color: StateColor) -> Style {
    Style::new().fg(theme::color(color))
}

/// `id_marks` are matched letters of the DAG id, as `RowMatch` gives them.
/// `name_in_cell` are matched characters of the name cell.
fn row_line<'a>(
    row: &DagRow,
    cols: &Columns,
    model: &Model,
    selected: bool,
    width: usize,
    id_marks: &[u32],
    name_in_cell: &[usize],
) -> Line<'a> {
    let mut spans: Vec<Span> = Vec::new();
    let mut bar_marks = Vec::new();

    let (mark, mark_style) = match row.group {
        DagGroup::FailingNow => ("✗", theme::PRODUCTION),
        DagGroup::RecoveredRecently => ("!", theme::WARNING),
        DagGroup::Other if row.running => ("▶", theme::WARNING),
        DagGroup::Other if row.paused => ("⏸", Style::new()),
        DagGroup::Other | DagGroup::Matches => (" ", Style::new()),
    };
    spans.push(Span::styled(format!("{mark} "), mark_style));

    let id_style = if row.group == DagGroup::FailingNow {
        theme::PRODUCTION
    } else {
        Style::new()
    };
    let in_cell = cell_marks(id_marks, &row.dag_id, cols.id);
    bar_marks.extend(in_cell.iter().map(|at| MARK + at));
    spans.extend(marked(&cell(&row.dag_id, cols.id), &in_cell, id_style));
    if cols.schedule {
        spans.push(Span::raw(cell(&row.schedule, SCHEDULE)));
    }

    spans.extend(last_run_spans(row, model));
    spans.extend(strip_spans(row));

    if cols.next_run {
        let text = row.next_run.map_or("—".to_string(), |at| {
            next_run_label(at, model.now, model.tz)
        });
        spans.push(Span::raw(cell(&text, NEXT_RUN)));
    }
    if cols.name > 0 {
        let name = row
            .display_name
            .as_deref()
            .map(one_line)
            .unwrap_or_default();
        let start = spans_width(&spans);
        bar_marks.extend(name_in_cell.iter().map(|at| start + at));
        spans.extend(marked(&cell(&name, cols.name), name_in_cell, Style::new()));
    }
    if cols.tags {
        if row.group == DagGroup::RecoveredRecently {
            spans.push(Span::styled(
                format!("✗{} 24h  ", row.failures_24h),
                theme::WARNING,
            ));
        }
        let mut tags = Vec::new();
        for (i, tag) in row.tags.iter().enumerate() {
            if i > 0 {
                tags.push(Span::styled(" ", theme::SECONDARY));
            }
            let style = if row.local_tags.contains(tag) {
                theme::LOCAL_TAG
            } else {
                theme::SECONDARY
            };
            tags.push(Span::styled(tag.clone(), style));
        }
        let room = width.saturating_sub(spans_width(&spans));
        spans.extend(fit_spans(tags, room).spans);
    }
    if selected {
        return selected_bar(&spans, width, &bar_marks);
    }
    if row.paused {
        return spans
            .into_iter()
            .map(|span| span.patch_style(Modifier::DIM))
            .collect();
    }
    Line::from(spans)
}

fn last_run_spans<'a>(row: &DagRow, model: &Model) -> Vec<Span<'a>> {
    let Some((state, started, secs)) = &row.last_run else {
        return vec![Span::styled(cell("—", LAST_RUN), theme::SECONDARY)];
    };
    let (symbol, color) = run_symbol(state);
    let when = run_time_label(*started, model.now, model.tz);
    let took = match (state, secs) {
        (_, Some(secs)) => short_duration(*secs),
        (RunState::Running, None) => {
            format!(
                "{}…",
                short_duration((model.now - *started).num_seconds() as f64)
            )
        }
        _ => String::new(),
    };
    let rest = format!("{when} {took}");
    vec![
        Span::styled(format!("{symbol} "), state_style(color)),
        Span::raw(fit(rest.trim_end(), LAST_RUN - 3) + " "),
    ]
}

fn strip_spans<'a>(row: &DagRow) -> Vec<Span<'a>> {
    if row.recent.is_empty() {
        return vec![Span::styled(cell("—", LAST_TEN), theme::SECONDARY)];
    }
    let mut spans: Vec<Span> = row
        .recent
        .iter()
        .map(|state| {
            let (symbol, color) = run_symbol(state);
            Span::styled(symbol.to_string(), state_style(color))
        })
        .collect();
    spans.push(Span::raw(" ".repeat(LAST_TEN - row.recent.len())));
    spans
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::model::Screen;
    use crate::ui::testing::{render_to_buffer, render_to_string};
    use chrono::{TimeZone, Utc};
    use ratatui::style::{Color, Modifier};

    fn model() -> Model {
        let yaml = "instances:\n  - name: demo\n    kind: airflow\n    url: http://127.0.0.1:18080\n    username: u\n    password: p\n    source:\n      dags: demo/dags\n      remote_dags: /opt/airflow/dags\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, chrono_tz::Tz::UTC);
        m.now = Utc.with_ymd_and_hms(2026, 11, 28, 9, 10, 0).unwrap();
        m
    }

    fn dag(
        id: &str,
        schedule: &str,
        tags: &[&str],
        next: Option<&str>,
        paused: bool,
    ) -> serde_json::Value {
        serde_json::json!({
            "dag_id": id, "is_paused": paused, "fileloc": format!("/opt/airflow/dags/{id}.py"),
            "file_token": "t", "tags": tags.iter().map(|t| serde_json::json!({"name": t})).collect::<Vec<_>>(),
            "schedule_interval": schedule.is_empty().then_some(serde_json::Value::Null)
                .unwrap_or(serde_json::json!({"__type": "CronExpression", "value": schedule})),
            "next_dagrun_create_after": next,
        })
    }

    fn run(dag_id: &str, n: u32, state: &str, start: &str, end: Option<&str>) -> serde_json::Value {
        serde_json::json!({
            "dag_id": dag_id, "dag_run_id": format!("r{n}"), "run_type": "scheduled",
            "state": state, "logical_date": start, "start_date": start, "end_date": end,
        })
    }

    /// Four DAGs per group, one running, one paused, one with no runs, one with an import error.
    fn loaded() -> Model {
        let mut m = model();
        let dags = [
            dag(
                "daily_raw_ingestion",
                "0 6 * * *",
                &["dwh"],
                Some("2026-11-29T06:00:00Z"),
                false,
            ),
            dag(
                "weather_historical_daily",
                "5 2 * * *",
                &["weather"],
                Some("2026-11-29T02:05:00Z"),
                false,
            ),
            dag(
                "price_data_5_mins",
                "*/2 * * * *",
                &["coast", "pricing"],
                Some("2026-11-28T09:12:00Z"),
                false,
            ),
            dag(
                "price_projected",
                "5 * * * *",
                &["isle"],
                Some("2026-11-28T10:05:00Z"),
                false,
            ),
            dag(
                "address_geocoding",
                "0 4 * * *",
                &["geo"],
                Some("2026-11-29T04:00:00Z"),
                false,
            ),
            dag("never_run", "", &[], None, false),
            dag(
                "weather_sync_forecast_prod_to_staging_long_name_x",
                "",
                &["weather"],
                None,
                true,
            ),
        ];
        m.instances[0].dags = dags
            .iter()
            .map(|d| serde_json::from_value(d.clone()).unwrap())
            .collect();
        let mut runs = Vec::new();
        for n in 0..8u32 {
            let state = if n == 3 || n == 7 {
                "failed"
            } else {
                "success"
            };
            let start = format!("2026-11-{:02}T06:00:00Z", 20 + n);
            let end = format!("2026-11-{:02}T06:41:00Z", 20 + n);
            runs.push(run("daily_raw_ingestion", n, state, &start, Some(&end)));
        }
        for n in 0..4u32 {
            let start = format!("2026-11-{:02}T02:05:00Z", 25 + n);
            let end = format!("2026-11-{:02}T02:08:00Z", 25 + n);
            runs.push(run(
                "weather_historical_daily",
                n,
                if n == 3 { "failed" } else { "success" },
                &start,
                Some(&end),
            ));
        }
        runs.push(run(
            "price_data_5_mins",
            1,
            "success",
            "2026-11-28T09:08:00Z",
            Some("2026-11-28T09:09:00Z"),
        ));
        runs.push(run(
            "price_projected",
            1,
            "success",
            "2026-11-28T08:05:00Z",
            Some("2026-11-28T08:10:00Z"),
        ));
        runs.push(run(
            "price_projected",
            2,
            "running",
            "2026-11-28T09:05:00Z",
            None,
        ));
        runs.push(run(
            "address_geocoding",
            1,
            "success",
            "2026-11-28T04:00:00Z",
            Some("2026-11-28T04:52:00Z"),
        ));
        runs.push(run(
            "weather_sync_forecast_prod_to_staging_long_name_x",
            1,
            "success",
            "2026-11-20T04:00:00Z",
            Some("2026-11-20T04:04:00Z"),
        ));
        let runs: Vec<crate::airflow::types::DagRun> = runs
            .into_iter()
            .map(|r| serde_json::from_value(r).unwrap())
            .collect();
        crate::logic::runs::merge_recent(&mut m.instances[0].recent_runs, runs, 10);
        m.instances[0].runs_loaded = true;
        m.instances[0]
            .failures_24h
            .insert("price_data_5_mins".into(), 2);
        m.instances[0].import_errors = vec![serde_json::from_value(serde_json::json!({
            "filename": "/opt/airflow/dags/broken_dag.py",
            "stack_trace": "Traceback (most recent call last):\n  File \"/opt/airflow/dags/broken_dag.py\", line 2, in <module>\n    import module_that_does_not_exist\nModuleNotFoundError: No module named 'module_that_does_not_exist'\n",
            "timestamp": null,
        }))
        .unwrap()];
        m.instances[0].last_refreshed = Some(m.now);
        m.sync_list_selection();
        m
    }

    fn draw(m: &Model, w: u16, h: u16) -> String {
        render_to_string(w, h, |f| crate::ui::render(f, m))
    }

    /// The rows inside the main box.
    fn body(m: &Model, w: u16, h: u16) -> String {
        crate::ui::testing::main_box_lines(&draw(m, w, h)).join("\n")
    }

    #[test]
    fn dag_list_snapshot_120x30() {
        insta::assert_snapshot!(draw(&loaded(), 120, 30));
    }

    #[test]
    fn dag_list_snapshot_80x24() {
        insta::assert_snapshot!(draw(&loaded(), 80, 24));
    }

    #[test]
    fn long_dag_id_truncates_with_ellipsis() {
        let out = body(&loaded(), 80, 24);
        let line = out
            .lines()
            .find(|l| l.contains("weather_sync_forecast"))
            .unwrap();
        assert!(line.contains("…"), "{line}");
        assert!(!out.contains("long_name_x"), "{out}");
        // Tags and next run are the first columns to go.
        let header = out
            .lines()
            .find(|l| l.trim_start().starts_with("DAG "))
            .unwrap();
        assert!(
            !header.contains("tags") && !header.contains("next run"),
            "{header}"
        );
        assert!(header.contains("sched"), "{header}");
        let wide = body(&loaded(), 120, 30);
        let header = wide
            .lines()
            .find(|l| l.trim_start().starts_with("DAG "))
            .unwrap();
        assert!(
            header.contains("tags") && header.contains("next run"),
            "{header}"
        );
    }

    #[test]
    fn columns_drop_in_order_as_the_terminal_narrows() {
        let m = loaded();
        let header = |w| {
            body(&m, w, 24)
                .lines()
                .find(|l| l.trim_start().starts_with("DAG "))
                .unwrap()
                .to_string()
        };
        let h = header(92);
        assert!(h.contains("next run") && !h.contains("tags"), "{h}");
        let h = header(72);
        assert!(!h.contains("sched") && h.contains("last 10"), "{h}");
        body(&m, 40, 10);
        body(&m, 20, 5);
    }

    /// `loaded()` with display names on two DAGs and a 53-character one on the paused DAG.
    fn named() -> Model {
        let mut m = loaded();
        let dags = &mut m.instances[0].dags;
        dags[0].dag_display_name = Some("Raw vendor ingestion".into());
        dags[3].dag_display_name = Some("Projected prices".into());
        dags[6].dag_display_name =
            Some("Forecast sync from production into staging, kept long".into());
        m
    }

    /// The character column where `needle` starts in `line`.
    fn col(line: &str, needle: &str) -> usize {
        let at = line
            .find(needle)
            .unwrap_or_else(|| panic!("{needle:?} not in {line:?}"));
        line[..at].chars().count()
    }

    fn line_with<'a>(out: &'a str, needle: &str) -> &'a str {
        out.lines()
            .find(|l| l.contains(needle))
            .unwrap_or_else(|| panic!("{needle:?} not in\n{out}"))
    }

    fn header_of(out: &str) -> &str {
        out.lines()
            .find(|l| l.trim_start().starts_with("DAG "))
            .unwrap_or_else(|| panic!("no header in\n{out}"))
    }

    #[test]
    fn dag_list_named_snapshot_160x30() {
        insta::assert_snapshot!(draw(&named(), 160, 30));
    }

    #[test]
    fn columns_give_the_name_room_before_tags() {
        // Without the name, everything up to next run takes 87 characters
        assert_eq!(columns(140, 20).name, 21);
        assert!(columns(140, 20).tags);
        assert_eq!(columns(110, 20).name, 21);
        assert!(!columns(110, 20).tags);
        assert_eq!(columns(97, 20).name, 10);
        assert_eq!(columns(94, 20).name, 0);
        assert_eq!(columns(140, 0).name, 0);
        assert!(columns(140, 0).tags);
        assert_eq!(columns(90, 2).name, 0);
        assert_eq!(columns(92, 2).name, 5);
    }

    #[test]
    fn the_name_column_sits_between_next_run_and_tags() {
        let out = body(&named(), 160, 30);
        let header = header_of(&out);
        let (next, name, tags) = (
            col(header, "next run"),
            col(header, "name"),
            col(header, "tags"),
        );
        assert!(next < name && name < tags, "{header}");
        assert_eq!(
            col(line_with(&out, "price_projected"), "Projected prices"),
            name
        );
        let geo = line_with(&out, "address_geocoding");
        let last = geo.rfind("geo").unwrap();
        assert_eq!(geo[..last].chars().count(), tags, "{geo}");
    }

    #[test]
    fn a_long_name_is_cut_at_forty_and_a_paused_one_is_dim() {
        let m = named();
        let b = render_to_buffer(160, 30, |f| crate::ui::render(f, &m));
        let (x, y) = find(&b, "Forecast sync");
        assert_eq!(b[(x + 39, y)].symbol(), "…");
        assert_eq!(b[(x + 40, y)].symbol(), " ");
        assert_eq!(
            (b[(x, y)].fg, b[(x, y)].modifier),
            (Color::Reset, Modifier::DIM)
        );
        let (x, y) = find(&b, "Projected prices");
        assert!(!b[(x, y)].modifier.contains(Modifier::DIM));
    }

    #[test]
    fn a_name_with_a_newline_stays_on_one_row() {
        let mut m = named();
        m.instances[0].dags[4].dag_display_name = Some("Geocode\naddresses".into());
        let out = body(&m, 160, 30);
        assert!(
            line_with(&out, "address_geocoding").contains("Geocode addresses"),
            "{out}"
        );
    }

    #[test]
    fn a_tag_filter_keeps_the_name_column_width() {
        let before = body(&named(), 160, 30);
        let mut m = named();
        m.tags.pick("geo");
        m.sync_list_selection();
        let after = body(&m, 160, 30);
        assert!(!after.contains("price_projected"), "{after}");
        assert_eq!(header_of(&after), header_of(&before));
    }

    #[test]
    fn a_name_with_a_tab_stays_on_one_row() {
        let mut m = named();
        m.instances[0].dags[4].dag_display_name = Some("Geocode\taddresses".into());
        let out = body(&m, 160, 30);
        assert!(
            line_with(&out, "address_geocoding").contains("Geocode addresses"),
            "{out}"
        );
    }

    #[test]
    fn hiding_paused_dags_keeps_the_name_column_width() {
        // The paused DAG holds the longest name
        let before = body(&named(), 160, 30);
        let mut m = named();
        press(&mut m, crossterm::event::KeyCode::Char('P'));
        let after = body(&m, 160, 30);
        assert!(!after.contains("weather_sync_forecast"), "{after}");
        assert_eq!(header_of(&after), header_of(&before));
    }

    #[test]
    fn a_broken_file_shows_a_dash_for_its_name() {
        let out = body(&named(), 160, 30);
        let name = col(header_of(&out), "name");
        let row = line_with(&out, "broken_dag.py");
        assert_eq!(row.chars().nth(name), Some('—'), "{row}");
    }

    #[test]
    fn the_recovered_marker_sits_before_the_tags() {
        let out = body(&named(), 160, 30);
        let tags = col(header_of(&out), "tags");
        assert_eq!(col(line_with(&out, "price_data_5_mins"), "✗2 24h"), tags);
    }

    #[test]
    fn dag_list_with_no_runs_shows_dashes() {
        let out = body(&loaded(), 120, 30);
        let line = out.lines().find(|l| l.contains("never_run")).unwrap();
        assert!(line.matches('—').count() >= 3, "{line}");
        assert!(line.contains("manual"), "{line}");
    }

    #[test]
    fn selected_row_is_reversed_and_follows_the_cursor() {
        let mut m = loaded();
        let reversed_row = |m: &Model| -> String {
            let b = render_to_buffer(120, 30, |f| crate::ui::render(f, m));
            (0..b.area.height)
                .find(|&y| b[(8, y)].modifier.contains(Modifier::REVERSED) && y > 5)
                .map(|y| {
                    (0..b.area.width)
                        .map(|x| b[(x, y)].symbol())
                        .collect::<String>()
                })
                .unwrap_or_default()
        };
        assert!(reversed_row(&m).contains("broken_dag"));
        *m.nav.list_mut().0 = 1;
        m.ui.selected_dag = None;
        m.sync_list_selection();
        assert!(reversed_row(&m).contains("daily_raw_ingestion"));
    }

    #[test]
    fn failing_rows_are_red_and_paused_rows_dim_with_their_colors() {
        let m = loaded();
        let b = render_to_buffer(120, 30, |f| crate::ui::render(f, &m));
        let at = |needle: &str| {
            (0..b.area.height)
                .find_map(|y| {
                    let row: String = (0..b.area.width).map(|x| b[(x, y)].symbol()).collect();
                    row.find(needle).map(|x| (x as u16, y))
                })
                .unwrap()
        };
        let (x, y) = at("weather_historical_daily");
        assert_eq!(b[(x + 3, y)].fg, Color::Red);
        assert!(!b[(x + 3, y)].modifier.contains(Modifier::DIM));
        let (x, y) = find(&b, "weather_sync_forecast");
        let row: Vec<_> = (x - 2..b.area.width - 1)
            .map(|c| &b[(c, y)])
            .filter(|cell| !cell.symbol().trim().is_empty())
            .collect();
        assert!(
            row.iter().all(|cell| cell.modifier.contains(Modifier::DIM)),
            "{row:?}"
        );
        assert_eq!((row[0].symbol(), row[0].fg), ("⏸", Color::Reset));
        assert_eq!(b[(x, y)].fg, Color::Reset);
        assert!(
            row.iter().any(|cell| cell.fg == Color::Green),
            "the last run keeps its color: {row:?}"
        );
        let (x, y) = at("✗2 24h");
        assert_eq!(b[(x, y)].fg, Color::Yellow);
    }

    #[test]
    fn the_cursor_on_a_paused_row_is_a_plain_bar() {
        let mut m = loaded();
        let paused = "weather_sync_forecast_prod_to_staging_long_name_x";
        for _ in 0..20 {
            if m.selected_dag_id().as_deref() == Some(paused) {
                break;
            }
            press(&mut m, crossterm::event::KeyCode::Down);
        }
        assert_eq!(m.selected_dag_id().as_deref(), Some(paused));
        let b = render_to_buffer(120, 30, |f| crate::ui::render(f, &m));
        let (x, y) = find(&b, "weather_sync_forecast");
        assert!(b[(x, y)].modifier.contains(Modifier::REVERSED));
        assert!(!b[(x, y)].modifier.contains(Modifier::DIM));
    }

    #[test]
    fn broken_file_row_text() {
        let out = body(&loaded(), 100, 30);
        let lines: Vec<&str> = out.lines().collect();
        let at = lines
            .iter()
            .position(|l| l.contains("broken_dag.py"))
            .unwrap();
        let row = lines[at];
        assert!(row.contains("import error"), "{row}");
        assert!(row.contains("—"), "{row}");
        assert!(!row.contains("/opt/airflow"), "{row}");
        assert!(
            lines[at + 1].contains(
                "    ↳ line 2: ModuleNotFoundError: No module named 'module_that_does_not_exist'"
            ),
            "{}",
            lines[at + 1]
        );
        assert!(lines[at - 1].contains("failing now"), "{}", lines[at - 1]);
    }

    fn with_failures() -> Model {
        let mut m = loaded();
        let lines = &mut m.instances[0].failure_lines;
        lines.insert(
            ("daily_raw_ingestion".into(), "r7".into()),
            crate::logic::failure::FailureLine {
                task: Some("load_rows".into()),
                error: Some("ValueError: duplicate key value violates unique constraint".into()),
                settled: true,
            },
        );
        lines.insert(
            ("weather_historical_daily".into(), "r3".into()),
            crate::logic::failure::FailureLine {
                task: Some("publish".into()),
                ..Default::default()
            },
        );
        m
    }

    #[test]
    fn failure_line_text_states() {
        let out = body(&with_failures(), 120, 30);
        let lines: Vec<&str> = out.lines().collect();
        let under = |dag: &str| {
            let at = lines.iter().position(|l| l.contains(dag)).unwrap();
            lines[at + 1].trim_end()
        };
        assert_eq!(
            under("daily_raw_ingestion"),
            "     ↳ load_rows: ValueError: duplicate key value violates unique constraint"
        );
        assert_eq!(under("weather_historical_daily"), "     ↳ publish failed");
        assert!(
            !under("price_data_5_mins").contains('↳'),
            "a DAG that is not failing has no line"
        );
        assert_eq!(
            lines.iter().filter(|l| l.contains('↳')).count(),
            3,
            "the broken file and the two failing DAGs: {out}"
        );
    }

    #[test]
    fn a_failing_dag_with_an_unknown_task_has_no_line() {
        let mut m = with_failures();
        m.instances[0].failure_lines.clear();
        let out = body(&m, 120, 30);
        assert_eq!(out.lines().filter(|l| l.contains('↳')).count(), 1, "{out}");
    }

    #[test]
    fn a_placeholder_line_with_no_task_yet_draws_nothing() {
        let mut m = with_failures();
        for line in m.instances[0].failure_lines.values_mut() {
            *line = crate::logic::failure::FailureLine::default();
        }
        let out = body(&m, 120, 30);
        assert_eq!(out.lines().filter(|l| l.contains('↳')).count(), 1, "{out}");
        assert!(!out.contains("↳  failed"), "{out}");
    }

    #[test]
    fn a_dag_failing_by_import_error_shows_the_error() {
        let mut m = loaded();
        m.instances[0].import_errors.push(
            serde_json::from_value(serde_json::json!({
                "filename": "/opt/airflow/dags/never_run.py",
                "stack_trace": "Traceback (most recent call last):\n  File \"/opt/airflow/dags/never_run.py\", line 4, in <module>\n    x\nNameError: name 'x' is not defined\n",
                "timestamp": null,
            }))
            .unwrap(),
        );
        let out = body(&m, 120, 30);
        let lines: Vec<&str> = out.lines().collect();
        let at = lines.iter().position(|l| l.contains("never_run")).unwrap();
        assert!(
            lines[at + 1].contains("    ↳ line 4: NameError: name 'x' is not defined"),
            "{out}"
        );
    }

    #[test]
    fn an_import_error_wins_over_a_failed_task() {
        let mut m = with_failures();
        m.instances[0].import_errors.push(
            serde_json::from_value(serde_json::json!({
                "filename": "/opt/airflow/dags/daily_raw_ingestion.py",
                "stack_trace": "Traceback (most recent call last):\n  File \"/opt/airflow/dags/daily_raw_ingestion.py\", line 9, in <module>\n    import nope\nModuleNotFoundError: No module named 'nope'\n",
                "timestamp": null,
            }))
            .unwrap(),
        );
        let out = body(&m, 120, 30);
        let lines: Vec<&str> = out.lines().collect();
        let at = lines
            .iter()
            .position(|l| l.contains("daily_raw_ingestion"))
            .unwrap();
        assert!(
            lines[at + 1].contains("↳ line 9: ModuleNotFoundError: No module named 'nope'"),
            "{out}"
        );
        assert!(!out.contains("↳ load_rows"), "{out}");
    }

    #[test]
    fn the_failure_line_is_dim_then_plain_and_never_reversed() {
        let mut m = with_failures();
        *m.nav.list_mut().0 = 1;
        m.ui.selected_dag = None;
        m.sync_list_selection();
        assert_eq!(m.selected_dag_id().as_deref(), Some("daily_raw_ingestion"));
        let b = render_to_buffer(120, 30, |f| crate::ui::render(f, &m));
        let (x, y) = (0..b.area.height)
            .find_map(|y| {
                let row: String = (0..b.area.width).map(|x| b[(x, y)].symbol()).collect();
                row.find("↳ load_rows").map(|x| (x as u16, y))
            })
            .unwrap();
        assert_eq!(b[(x, y)].fg, theme::GRAY);
        assert_eq!(b[(x + 12, y)].fg, Color::Reset);
        assert!(!b[(x, y)].modifier.contains(Modifier::REVERSED));
        assert!(b[(8, y - 1)].modifier.contains(Modifier::REVERSED));
    }

    #[test]
    fn cursor_skips_failure_lines() {
        let mut m = with_failures();
        let before = m.dag_rows();
        let ids = |m: &Model| -> Vec<String> {
            m.dag_rows()
                .into_iter()
                .flat_map(|(_, rows)| rows.into_iter().map(|r| r.key().to_string()))
                .collect()
        };
        assert_eq!(ids(&m), ids(&loaded()));
        assert_eq!(before.len(), m.dag_rows().len());
        let down = || {
            crossterm::event::KeyEvent::new(
                crossterm::event::KeyCode::Down,
                crossterm::event::KeyModifiers::NONE,
            )
        };
        let order = ids(&m);
        let mut seen = vec![m.selected_row().unwrap().key().to_string()];
        for _ in 0..3 {
            crate::handlers::keyboard::handle_key(&mut m, down());
            seen.push(m.selected_row().unwrap().key().to_string());
        }
        assert_eq!(seen, order[..4].to_vec());
    }

    #[test]
    fn a_failure_line_scrolls_with_its_row() {
        let mut m = with_failures();
        let extra: Vec<crate::airflow::types::Dag> = (0..10)
            .map(|i| {
                serde_json::from_value(dag(&format!("zz_{i:02}"), "", &[], None, false)).unwrap()
            })
            .collect();
        m.instances[0].dags.extend(extra);
        *m.nav.list_mut().0 = 2;
        m.ui.selected_dag = None;
        m.sync_list_selection();
        assert_eq!(
            m.selected_dag_id().as_deref(),
            Some("weather_historical_daily")
        );
        let out = body(&m, 100, 17);
        assert!(out.contains("↳ publish failed"), "{out}");
    }

    #[test]
    fn picking_a_tag_leaves_no_broken_file_row() {
        let mut m = loaded();
        assert!(
            m.dag_rows()
                .iter()
                .flat_map(|(_, rows)| rows)
                .any(|r| r.dag().is_none())
        );
        m.tags.pick("weather");
        assert!(
            m.dag_rows()
                .iter()
                .flat_map(|(_, rows)| rows)
                .all(|r| r.dag().is_some())
        );
        assert!(!body(&m, 100, 30).contains("broken_dag.py"));
    }

    #[test]
    fn the_old_import_error_line_is_gone() {
        let out = body(&loaded(), 120, 30);
        assert!(!out.contains("⚠ Import error"), "{out}");
        assert!(!out.contains("Import error"), "{out}");
    }

    #[test]
    fn the_detail_line_is_cut_to_fit() {
        let out = body(&loaded(), 60, 24);
        let line = out.lines().find(|l| l.contains("↳")).unwrap();
        assert!(line.trim_end().ends_with('…'), "{line}");
        assert!(line.chars().count() <= 60, "{line}");
    }

    #[test]
    fn a_selected_broken_file_row_is_one_bar_and_its_detail_is_not() {
        let m = loaded();
        let b = render_to_buffer(100, 30, |f| crate::ui::render(f, &m));
        let find = |needle: &str| {
            (0..b.area.height)
                .find(|&y| {
                    (0..b.area.width)
                        .map(|x| b[(x, y)].symbol())
                        .collect::<String>()
                        .contains(needle)
                })
                .unwrap()
        };
        let row = find("broken_dag.py");
        let detail = find("↳");
        assert_eq!(detail, row + 1);
        assert!(b[(10, row)].modifier.contains(Modifier::REVERSED));
        assert!(!b[(10, detail)].modifier.contains(Modifier::REVERSED));
    }

    #[test]
    fn a_broken_file_at_the_bottom_scrolls_whole_into_view() {
        let mut m = loaded();
        let extra: Vec<crate::airflow::types::Dag> = (0..10)
            .map(|i| {
                serde_json::from_value(dag(&format!("zz_{i:02}"), "", &[], None, false)).unwrap()
            })
            .collect();
        m.instances[0].dags.extend(extra);
        m.sync_list_selection();
        let out = body(&m, 100, 20);
        assert!(out.contains("broken_dag.py"), "{out}");
        assert!(out.contains("↳ line 2"), "{out}");
    }

    #[test]
    fn a_long_list_scrolls_to_the_cursor_and_says_how_many_are_below() {
        let mut m = loaded();
        let extra: Vec<crate::airflow::types::Dag> = (0..40)
            .map(|i| {
                serde_json::from_value(dag(&format!("zz_{i:02}"), "", &[], None, false)).unwrap()
            })
            .collect();
        m.instances[0].dags.extend(extra);
        m.sync_list_selection();
        let out = body(&m, 100, 20);
        assert!(out.contains("more"), "{out}");
        assert!(!out.contains("zz_39"));
        *m.nav.list_mut().0 = 47;
        m.ui.selected_dag = None;
        m.sync_list_selection();
        let out = body(&m, 100, 20);
        assert!(out.contains("zz_39"), "{out}");
        assert!(!out.contains("more"), "{out}");
        assert_eq!(
            *m.nav.current(),
            Screen::DagList {
                selected: 47,
                filter: crate::logic::dag_list::ListFilter::default()
            }
        );
    }

    #[test]
    fn import_error_dialog_shows_the_full_trace() {
        let mut m = loaded();
        crate::handlers::keyboard::handle_key(
            &mut m,
            crossterm::event::KeyEvent::new(
                crossterm::event::KeyCode::Enter,
                crossterm::event::KeyModifiers::NONE,
            ),
        );
        let out = body(&m, 80, 24);
        assert!(out.contains("Import error: broken_dag.py"), "{out}");
        assert!(out.contains("import module_that_does_not_exist"), "{out}");
        assert!(out.contains("Esc closes"), "{out}");
    }

    #[test]
    fn a_next_run_on_the_30th_is_not_truncated() {
        let mut m = loaded();
        m.instances[0].dags[4].next_dagrun_create_after =
            Some("2026-11-30T06:00:00Z".parse().unwrap());
        let out = body(&m, 120, 30);
        let line = out
            .lines()
            .find(|l| l.contains("address_geocoding"))
            .unwrap();
        assert!(line.contains("Mon 30 06:00"), "{line}");
        assert!(line.contains("Mon 30 06:00 geo"), "{line}");
    }

    #[test]
    fn tag_row_sits_right_above_the_header_with_counts() {
        let out = body(&loaded(), 120, 30);
        let lines: Vec<&str> = out.lines().collect();
        let row = lines.iter().position(|l| l.contains("tags  all")).unwrap();
        let header = lines
            .iter()
            .position(|l| l.trim_start().starts_with("DAG "))
            .unwrap();
        assert_eq!(row + 1, header, "{out}");
        assert!(
            lines[row].contains("weather 2  coast 1  dwh 1  geo 1"),
            "{}",
            lines[row]
        );
        assert!(!lines[row].contains("search"), "{}", lines[row]);
    }

    #[test]
    fn the_filtered_tag_is_highlighted_and_the_list_shows_only_its_dags() {
        let mut m = loaded();
        m.tags.pick("weather");
        m.sync_list_selection();
        let b = render_to_buffer(120, 30, |f| crate::ui::render(f, &m));
        let (x, y) = (0..b.area.height)
            .find_map(|y| {
                let row: String = (0..b.area.width).map(|x| b[(x, y)].symbol()).collect();
                row.find("weather 2").map(|x| (x as u16, y))
            })
            .unwrap();
        assert!(b[(x, y)].modifier.contains(Modifier::REVERSED));
        let all = (0..b.area.width)
            .find(|&x| b[(x, y)].symbol() == "a" && b[(x + 1, y)].symbol() == "l")
            .unwrap();
        assert!(!b[(all, y)].modifier.contains(Modifier::REVERSED));
        let out = body(&m, 120, 30);
        assert!(out.contains("weather_historical_daily"), "{out}");
        assert!(!out.contains("price_projected"), "{out}");
    }

    #[test]
    fn all_is_highlighted_when_nothing_is_filtered() {
        let m = loaded();
        let b = render_to_buffer(120, 30, |f| crate::ui::render(f, &m));
        let (x, y) = (0..b.area.height)
            .find_map(|y| {
                let row: String = (0..b.area.width).map(|x| b[(x, y)].symbol()).collect();
                row.find("tags  all").map(|x| (x as u16 + 6, y))
            })
            .unwrap();
        assert!(b[(x, y)].modifier.contains(Modifier::REVERSED));
    }

    #[test]
    fn rows_show_merged_tags_with_hidden_ones_removed() {
        let mut m = loaded();
        m.tags.hide = vec!["PRICING".into()];
        m.tags.local.set_exact("never_run", vec!["mine".into()]);
        let out = body(&m, 120, 30);
        let line = out
            .lines()
            .find(|l| l.contains("price_data_5_mins"))
            .unwrap();
        assert!(line.ends_with("coast"), "{line}");
        let line = out.lines().find(|l| l.contains("never_run")).unwrap();
        assert!(line.ends_with("mine"), "{line}");
        let row = out.lines().find(|l| l.contains("tags  all")).unwrap();
        assert!(!row.contains("pricing") && row.contains("mine 1"), "{row}");
    }

    /// Where the last `needle` starts on the row that holds `row_has`.
    fn last_in_row(b: &ratatui::buffer::Buffer, row_has: &str, needle: &str) -> (u16, u16) {
        let (_, y) = find(b, row_has);
        let row: String = (0..b.area.width).map(|x| b[(x, y)].symbol()).collect();
        let at = row
            .rfind(needle)
            .unwrap_or_else(|| panic!("{needle:?} not in {row}"));
        (row[..at].chars().count() as u16, y)
    }

    #[test]
    fn local_tags_are_magenta_in_the_tag_row() {
        let mut m = loaded();
        m.tags.local.set_exact("never_run", vec!["mine".into()]);
        let b = render_to_buffer(120, 30, |f| crate::ui::render(f, &m));
        let (x, y) = find(&b, "mine 1");
        assert_eq!(b[(x, y)].fg, Color::Magenta);
        assert_eq!(b[(x + 5, y)].fg, theme::GRAY);
        let (x, y) = find(&b, "weather 2");
        assert_eq!(b[(x, y)].fg, Color::Reset);
    }

    #[test]
    fn a_selected_local_tag_stays_magenta_and_reversed() {
        let mut m = loaded();
        m.tags.local.set_exact("never_run", vec!["mine".into()]);
        m.tags.pick("mine");
        m.sync_list_selection();
        let b = render_to_buffer(120, 30, |f| crate::ui::render(f, &m));
        let (x, y) = find(&b, "mine 1");
        assert_eq!(b[(x, y)].fg, Color::Magenta);
        assert!(b[(x, y)].modifier.contains(Modifier::REVERSED));
    }

    #[test]
    fn local_tags_are_magenta_in_the_tags_column() {
        let mut m = loaded();
        m.tags
            .local
            .set_exact("address_geocoding", vec!["mine".into()]);
        let b = render_to_buffer(120, 30, |f| crate::ui::render(f, &m));
        let (x, y) = last_in_row(&b, "address_geocoding", "geo mine");
        assert_eq!(b[(x, y)].fg, theme::GRAY);
        assert_eq!(b[(x + 4, y)].fg, Color::Magenta);
    }

    #[test]
    fn a_cut_tags_column_keeps_colors_up_to_the_cut() {
        let mut m = loaded();
        let many: Vec<String> = (1..=12).map(|i| format!("team-{i}")).collect();
        m.tags.local.set_exact("address_geocoding", many);
        let b = render_to_buffer(120, 30, |f| crate::ui::render(f, &m));
        let (x, y) = last_in_row(&b, "address_geocoding", "geo team-1 ");
        assert_eq!(b[(x, y)].fg, theme::GRAY);
        assert_eq!(b[(x + 4, y)].fg, Color::Magenta);
        let (end, _) = last_in_row(&b, "address_geocoding", "…");
        assert_eq!(b[(end, y)].fg, theme::GRAY);
        assert_eq!(b[(end - 1, y)].fg, Color::Magenta);
    }

    #[test]
    fn tags_that_do_not_fit_end_with_an_ellipsis() {
        let mut m = loaded();
        let many: Vec<String> = (1..=12).map(|i| format!("team-{i}")).collect();
        m.tags.local.set_exact("never_run", many);
        for width in [120, 100] {
            let out = body(&m, width, 30);
            let line = out.lines().find(|l| l.contains("never_run")).unwrap();
            assert!(line.ends_with('…'), "{line}");
            assert_eq!(line.chars().count(), usize::from(width) - 3, "{line}");
        }
        let out = body(&m, 300, 30);
        let line = out.lines().find(|l| l.contains("never_run")).unwrap();
        assert!(line.contains("team-12") && !line.ends_with('…'), "{line}");
    }

    #[test]
    fn a_tag_row_wider_than_the_screen_ends_with_an_arrow() {
        let out = body(&loaded(), 40, 24);
        let row = out.lines().find(|l| l.contains("tags  all")).unwrap();
        assert!(row.trim_end().ends_with('›') && !row.contains('‹'), "{row}");
        assert!(row.chars().count() <= 40, "{row}");
    }

    #[test]
    fn the_tag_row_scrolls_to_keep_the_filtered_tag_in_view() {
        let mut m = loaded();
        m.tags.filter = Some("pricing".into());
        let out = body(&m, 40, 24);
        let row = out
            .lines()
            .find(|l| l.contains("tags") && l.contains("pricing"))
            .unwrap();
        assert!(row.contains('‹'), "{row}");
        assert!(row.chars().count() <= 40, "{row}");
    }

    #[test]
    fn a_filter_with_no_matching_dags_is_still_shown() {
        let mut m = loaded();
        m.tags.pick("gone");
        let out = body(&m, 120, 30);
        assert!(out.lines().any(|l| l.contains("gone 0")), "{out}");
    }

    #[test]
    fn the_legend_names_the_tag_keys() {
        let out = draw(&loaded(), 160, 30);
        let legend = crate::ui::testing::keys_box_rows(&out).join(" ");
        for key in ["Tab next tag", "# tags", "T local tags"] {
            assert!(legend.contains(key), "{legend}");
        }
    }
    fn press(m: &mut Model, code: crossterm::event::KeyCode) {
        crate::handlers::keyboard::handle_key(
            m,
            crossterm::event::KeyEvent::new(code, crossterm::event::KeyModifiers::NONE),
        );
    }

    fn typing(m: &mut Model, text: &str) {
        press(m, crossterm::event::KeyCode::Char('/'));
        for c in text.chars() {
            press(m, crossterm::event::KeyCode::Char(c));
        }
    }

    fn kept(mut m: Model, text: &str) -> Model {
        typing(&mut m, text);
        press(&mut m, crossterm::event::KeyCode::Enter);
        m
    }

    /// `daily_raw_ingestion` fails with a task error and has a two-line description.
    fn described() -> Model {
        let mut m = with_failures();
        let dags = &mut m.instances[0].dags;
        dags[0].description =
            Some("Loads raw vendor files\ninto the warehouse each morning".into());
        dags[3].description = Some("Projects prices for the warehouse".into());
        m
    }

    /// The screen row that holds `needle`, and the column it starts at.
    fn find(b: &ratatui::buffer::Buffer, needle: &str) -> (u16, u16) {
        (0..b.area.height)
            .find_map(|y| {
                let row: String = (0..b.area.width).map(|x| b[(x, y)].symbol()).collect();
                row.find(needle)
                    .map(|at| (row[..at].chars().count() as u16, y))
            })
            .unwrap_or_else(|| panic!("{needle:?} not drawn"))
    }

    #[test]
    fn dag_list_filter_typing_80x24() {
        let mut m = loaded();
        typing(&mut m, "ing");
        insta::assert_snapshot!(draw(&m, 80, 24));
    }

    #[test]
    fn dag_list_filter_kept_120x30() {
        let m = kept(described(), "warehouse");
        insta::assert_snapshot!(draw(&m, 120, 30));
    }

    #[test]
    fn typing_draws_the_box_on_the_last_row_and_drops_the_headings() {
        let mut m = loaded();
        typing(&mut m, "ing");
        let lines = crate::ui::testing::main_box_lines(&draw(&m, 80, 24));
        assert_eq!(lines.last().map(|l| l.trim()), Some("/ ing█"), "{lines:?}");
        let out = lines.join("\n");
        assert!(
            !out.contains("failing now") && !out.contains("everything else"),
            "{out}"
        );
        press(&mut m, crossterm::event::KeyCode::Enter);
        let out = body(&m, 80, 24);
        assert!(!out.contains("/ ing"), "{out}");
    }

    #[test]
    fn a_description_match_shows_under_the_error_line() {
        let out = body(&kept(described(), "warehouse"), 120, 30);
        let lines: Vec<&str> = out.lines().collect();
        let at = lines
            .iter()
            .position(|l| l.contains("daily_raw_ingestion"))
            .unwrap();
        assert!(lines[at + 1].contains("↳ load_rows: ValueError"), "{out}");
        assert_eq!(
            lines[at + 2].trim_end(),
            "     ↳ Loads raw vendor files into the warehouse each morning"
        );
        assert!(
            out.contains("     ↳ Projects prices for the warehouse"),
            "{out}"
        );
    }

    #[test]
    fn the_title_counts_matches() {
        let m = kept(loaded(), "geocod");
        let out = draw(&m, 120, 30);
        assert!(out.contains("┌ DAGs · 1 of 8 match \"geocod\" ─"), "{out}");
        assert!(
            !out.contains("failing ─") && !out.contains("broken file"),
            "{out}"
        );
    }

    #[test]
    fn matched_letters_are_highlighted() {
        let m = kept(loaded(), "price");
        let b = render_to_buffer(120, 30, |f| crate::ui::render(f, &m));
        for id in ["price_data_5_mins", "price_projected"] {
            let (x, y) = find(&b, id);
            for i in 0..5 {
                assert_eq!(b[(x + i, y)].bg, Color::Yellow, "{id} at {i}");
                assert_eq!(b[(x + i, y)].fg, Color::Black, "{id} at {i}");
            }
            assert_ne!(b[(x + 5, y)].bg, Color::Yellow, "{id} after the match");
        }
        let (x, y) = find(&b, "price_data_5_mins");
        assert!(
            b[(x + 6, y)].modifier.contains(Modifier::REVERSED),
            "the cursor row is still one bar"
        );
        let m = kept(described(), "warehouse");
        let b = render_to_buffer(120, 30, |f| crate::ui::render(f, &m));
        let (x, y) = find(&b, "↳ Projects prices for the warehouse");
        let at = x + "↳ Projects prices for the ".chars().count() as u16;
        assert_eq!(b[(at, y)].bg, Color::Yellow);
        assert_eq!(b[(at - 2, y)].fg, theme::GRAY);
    }

    #[test]
    fn a_display_name_match_lights_the_name_column_and_has_no_line() {
        let m = kept(named(), "vendor");
        let b = render_to_buffer(160, 30, |f| crate::ui::render(f, &m));
        let (x, y) = find(&b, "Raw vendor ingestion");
        let at = x + "Raw ".len() as u16;
        for i in 0..6 {
            assert_eq!(b[(at + i, y)].bg, Color::Yellow, "at {i}");
        }
        assert_ne!(b[(at + 6, y)].bg, Color::Yellow, "after the match");
        assert!(
            b[(at + 7, y)].modifier.contains(Modifier::REVERSED),
            "the cursor row is still one bar"
        );
        let out = body(&m, 160, 30);
        assert!(!out.contains("↳ Raw vendor ingestion"), "{out}");
    }

    #[test]
    fn a_hidden_name_column_falls_back_to_the_line() {
        let out = body(&kept(named(), "vendor"), 80, 24);
        assert!(!header_of(&out).contains("name"), "{out}");
        assert!(out.contains("↳ Raw vendor ingestion"), "{out}");
    }

    #[test]
    fn a_match_cut_off_in_the_column_falls_back_to_the_line() {
        let m = kept(named(), "kept");
        let out = body(&m, 160, 30);
        assert!(
            out.contains("↳ Forecast sync from production into staging, kept long"),
            "{out}"
        );
        let b = render_to_buffer(160, 30, |f| crate::ui::render(f, &m));
        let (x, y) = find(&b, "Forecast sync from production into stag…");
        assert!((x..x + 41).all(|c| b[(c, y)].bg != Color::Yellow));
    }

    #[test]
    fn name_matches_off_the_cursor_row_are_yellow_and_a_paused_one_is_dim() {
        let mut m = named();
        m.instances[0].dags[6].dag_display_name = Some("Copy prices to staging".into());
        let mut m = kept(m, "prices");
        press(&mut m, crossterm::event::KeyCode::Down);
        press(&mut m, crossterm::event::KeyCode::Down);
        let b = render_to_buffer(160, 30, |f| crate::ui::render(f, &m));
        let (x, y) = find(&b, "price_data_5_mins");
        assert!(
            b[(x + "price_".len() as u16, y)]
                .modifier
                .contains(Modifier::REVERSED),
            "the cursor is on the id match"
        );
        for (name, paused) in [
            ("Projected prices", false),
            ("Copy prices to staging", true),
        ] {
            let (x, y) = find(&b, name);
            let at = x + name.find("prices").unwrap() as u16;
            for i in 0..6 {
                assert_eq!(b[(at + i, y)].bg, Color::Yellow, "{name} at {i}");
            }
            assert!(!b[(x, y)].modifier.contains(Modifier::REVERSED), "{name}");
            assert_eq!(b[(x, y)].modifier.contains(Modifier::DIM), paused, "{name}");
            assert_eq!(b[(x, y)].fg, Color::Reset, "{name}");
        }
    }

    #[test]
    fn a_long_id_highlights_only_what_shows() {
        let m = kept(loaded(), "name_x");
        let b = render_to_buffer(80, 24, |f| crate::ui::render(f, &m));
        let (x, y) = find(&b, "weather_sync_forecast");
        let cut = (x..b.area.width)
            .find(|&c| b[(c, y)].symbol() == "…")
            .unwrap();
        assert!((x..=cut).all(|c| b[(c, y)].bg != Color::Yellow));
    }

    #[test]
    fn no_match_says_so_and_counts_hidden_matches() {
        let mut m = loaded();
        m.tags.pick("weather");
        let m = kept(m, "geocod");
        let out = body(&m, 100, 24);
        assert!(out.contains("No DAG matches \"geocod\"."), "{out}");
        assert!(
            out.contains("1 hidden DAG matches. Press Tab to go to \"all\", or press P."),
            "{out}"
        );
        let mut m = loaded();
        m.tags.pick("weather");
        let m = kept(m, "price");
        let out = body(&m, 100, 24);
        assert!(
            out.contains("2 hidden DAGs match. Press Tab to go to \"all\", or press P."),
            "{out}"
        );
        assert!(draw(&m, 100, 24).contains("DAGs · 0 of 2 match \"price\""));
        let m = kept(loaded(), "zzz");
        let out = body(&m, 100, 24);
        assert!(out.contains("No DAG matches \"zzz\"."), "{out}");
        assert!(!out.contains("hidden"), "{out}");
    }

    fn running_only(mut m: Model) -> Model {
        m.nav.list_mut().1.only_running = true;
        m.sync_list_selection();
        m
    }

    #[test]
    fn running_only_shows_running_dags_and_says_so_in_the_title() {
        let m = running_only(loaded());
        let out = body(&m, 120, 30);
        assert!(out.contains("price_projected"), "{out}");
        for gone in ["daily_raw_ingestion", "broken_dag.py", "never_run"] {
            assert!(!out.contains(gone), "{gone}: {out}");
        }
        assert!(draw(&m, 120, 30).contains(" · 1 broken file · running only ─"));
        let m = kept(running_only(loaded()), "price");
        assert!(draw(&m, 120, 30).contains("DAGs · 1 of 1 match \"price\" · running only ─"));
    }

    #[test]
    fn running_only_with_nothing_running_says_why() {
        let mut m = loaded();
        m.instances[0].recent_runs.remove("price_projected");
        let m = running_only(m);
        assert!(m.running_hides_every_row());
        assert!(body(&m, 120, 30).contains("No DAG is running now. Press R to show all."));
        let mut m = loaded();
        m.instances[0].recent_runs.remove("price_projected");
        m.tags.pick("weather");
        let m = running_only(m);
        assert!(
            body(&m, 120, 30)
                .contains("No DAG tagged weather is running now. Press R to show all.")
        );
    }

    #[test]
    fn a_finished_run_drops_its_dag_from_the_running_list() {
        let mut m = running_only(loaded());
        assert_eq!(m.selected_dag_id().as_deref(), Some("price_projected"));
        m.instances[0].recent_runs.remove("price_projected");
        m.sync_list_selection();
        assert_eq!(m.selected_dag_id(), None);
        assert!(body(&m, 120, 30).contains("No DAG is running now."));
    }

    #[test]
    fn running_only_waits_for_the_runs_before_saying_none_run() {
        let mut m = loaded();
        m.instances[0].recent_runs.clear();
        m.instances[0].runs_loaded = false;
        let m = running_only(m);
        assert!(!m.running_hides_every_row());
        let out = body(&m, 120, 30);
        assert!(out.contains("Loading runs…"), "{out}");
        assert!(!out.contains("No DAG is running now"), "{out}");
    }

    #[test]
    fn no_running_line_before_the_dags_load() {
        let mut m = model();
        m.nav.list_mut().1.only_running = true;
        assert!(!m.running_hides_every_row());
    }

    #[test]
    fn hidden_matches_name_r_when_it_hides_them() {
        let m = kept(running_only(loaded()), "geocod");
        let out = body(&m, 100, 24);
        assert!(out.contains("No DAG matches \"geocod\"."), "{out}");
        assert!(
            out.contains("1 hidden DAG matches. Press Tab to go to \"all\", press P, or press R."),
            "{out}"
        );
    }

    #[test]
    fn no_text_is_dark_gray() {
        for m in [loaded(), with_failures(), kept(described(), "warehouse")] {
            let b = render_to_buffer(120, 30, |f| crate::ui::render(f, &m));
            crate::ui::testing::assert_no_dark_gray_text(&b, "dag list");
        }
    }
}
