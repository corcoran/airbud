use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
    style::Style,
    text::{Line, Span},
    widgets::Paragraph,
};

use crate::airflow::types::RunState;
use crate::logic::dag_list::{DagGroup, DagRow, import_summary};
use crate::logic::format::{next_run_label, run_time_label, short_duration};
use crate::logic::states::{StateColor, run_symbol};
use crate::model::Model;
use crate::ui::theme;

const MARK: usize = 2;
const ID: usize = 35;
/// Wide enough for `Sun 17:00` and a space.
const SCHEDULE: usize = 10;
const LAST_RUN: usize = 15;
const LAST_TEN: usize = 12;
/// Wide enough for `Mon 30 06:00` and a space.
const NEXT_RUN: usize = 13;
const TAGS_MIN: usize = 8;
const ID_MIN: usize = 12;

/// Which columns fit. Tags go first when the terminal narrows, then next run,
/// then schedule; after that the DAG id shrinks.
#[derive(Debug, PartialEq, Eq)]
struct Columns {
    id: usize,
    schedule: bool,
    next_run: bool,
    tags: bool,
}

fn columns(width: usize) -> Columns {
    let base = MARK + ID + LAST_RUN + LAST_TEN;
    let schedule = width >= base + SCHEDULE;
    let next_run = schedule && width >= base + SCHEDULE + NEXT_RUN;
    let tags = next_run && width >= base + SCHEDULE + NEXT_RUN + TAGS_MIN;
    let id = if width >= base {
        ID
    } else {
        width.saturating_sub(MARK + LAST_RUN + LAST_TEN).max(ID_MIN)
    };
    Columns {
        id,
        schedule,
        next_run,
        tags,
    }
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

pub fn render(f: &mut Frame, area: Rect, model: &Model) {
    let Some(instance) = model.selected_instance() else {
        return;
    };
    let banner = u16::from(!instance.import_errors.is_empty());
    let [banner_row, tag_row, header, list] = Layout::vertical([
        Constraint::Length(banner),
        Constraint::Length(1),
        Constraint::Length(1),
        Constraint::Min(0),
    ])
    .areas(area);

    if banner == 1 {
        render_banner(f, banner_row, model);
    }
    let inset = |r: Rect| Rect {
        x: r.x + 1.min(r.width),
        width: r.width.saturating_sub(1),
        ..r
    };
    let (tag_row, header, list) = (inset(tag_row), inset(header), inset(list));
    f.render_widget(
        Paragraph::new(tag_row_line(model, tag_row.width as usize)),
        tag_row,
    );
    let cols = columns(header.width as usize);
    f.render_widget(Paragraph::new(header_line(&cols)), header);

    let (selected, _) = model.nav.list();
    let groups = model.dag_rows();
    let mut lines: Vec<Line> = Vec::new();
    let mut headers: Vec<bool> = Vec::new();
    let mut cursor_line = 0;
    let mut index = 0;
    for (group, rows) in &groups {
        lines.push(Line::styled(group_title(*group), theme::DIM));
        headers.push(true);
        for row in rows {
            let is_selected = index == selected && !model.ui.banner_focus;
            if is_selected {
                cursor_line = lines.len();
            }
            lines.push(row_line(
                row,
                &cols,
                model,
                is_selected,
                list.width as usize,
            ));
            headers.push(false);
            index += 1;
        }
    }

    let height = list.height as usize;
    let mut offset = model.ui.list_offset.get();
    let mut window = height;
    for _ in 0..2 {
        if cursor_line < offset {
            offset = cursor_line;
            if offset > 0 && headers[offset - 1] {
                offset -= 1;
            }
        } else if cursor_line >= offset + window {
            offset = cursor_line + 1 - window;
        }
        if offset + window < lines.len() && window == height {
            window = height.saturating_sub(1).max(1);
        } else {
            break;
        }
    }
    offset = offset.min(lines.len().saturating_sub(window));
    model.ui.list_offset.set(offset);

    let below = lines.len().saturating_sub(offset + window);
    let mut shown: Vec<Line> = lines.into_iter().skip(offset).take(window).collect();
    if below > 0 {
        let hidden_rows = headers[offset + window..].iter().filter(|h| !**h).count();
        let indent = " ".repeat(MARK + cols.id + if cols.schedule { SCHEDULE } else { 0 });
        shown.push(Line::styled(
            format!("{indent}… {hidden_rows} more"),
            theme::DIM,
        ));
    }
    f.render_widget(Paragraph::new(shown), list);
}

/// `tags  0 all  1 label count …`. Numbers `1`-`9` are the keys that pick a tag.
/// The row ends in `…` where it ran out of room.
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

    let mut items: Vec<Vec<Span>> = vec![item(None, "all", None, filter.is_none())];
    for (n, (label, count)) in tags.iter().enumerate() {
        let picked = filter.as_deref() == Some(label.to_lowercase().as_str());
        items.push(item(Some(n + 1), label, Some(*count), picked));
    }

    let width_of = |spans: &[Span]| {
        spans
            .iter()
            .map(|s| s.content.chars().count())
            .sum::<usize>()
    };
    let mut spans = vec![Span::styled("tags", theme::DIM)];
    let mut used = 4;
    let total = items.len();
    for (i, parts) in items.into_iter().enumerate() {
        let need = 2 + width_of(&parts);
        let last = i + 1 == total;
        if used + need + if last { 0 } else { 2 } > width {
            spans.push(Span::styled(" …", theme::DIM));
            break;
        }
        used += need;
        spans.push(Span::raw("  "));
        spans.extend(parts);
    }
    Line::from(spans)
}

/// One tag row entry. Number `0` is `all`, which has no count.
fn item(
    number: Option<usize>,
    label: &str,
    count: Option<usize>,
    picked: bool,
) -> Vec<Span<'static>> {
    let key = match number {
        None => Some("0".to_string()),
        Some(n @ 1..=9) => Some(n.to_string()),
        Some(_) => None,
    };
    let mut parts = Vec::new();
    if let Some(key) = key {
        parts.push((format!("{key} "), theme::DIM));
    }
    parts.push((label.to_string(), Style::new()));
    if let Some(count) = count {
        parts.push((format!(" {count}"), theme::DIM));
    }
    parts
        .into_iter()
        .map(|(text, style)| Span::styled(text, if picked { theme::SELECTED } else { style }))
        .collect()
}

fn group_title(group: DagGroup) -> &'static str {
    match group {
        DagGroup::FailingNow => "failing now",
        DagGroup::RecoveredRecently => "failed in the last 24h, ok now",
        DagGroup::Other => "everything else",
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
    if cols.tags {
        text += "tags";
    }
    Line::styled(text, theme::DIM)
}

fn render_banner(f: &mut Frame, area: Rect, model: &Model) {
    let Some(instance) = model.selected_instance() else {
        return;
    };
    let Some(first) = instance.import_errors.first() else {
        return;
    };
    let summary = import_summary(first, instance.remote_dags.as_deref());
    let (dir, name) = match summary.file.rsplit_once('/') {
        Some((dir, name)) => (format!("{dir}/"), name.to_string()),
        None => (String::new(), summary.file.clone()),
    };
    let line_no = summary.line.map(|n| format!(":{n}")).unwrap_or_default();
    let more = match instance.import_errors.len() {
        1 => String::new(),
        n => format!("  (+{} more)", n - 1),
    };
    let fixed = " ⚠ Import error  ".chars().count()
        + dir.chars().count()
        + name.chars().count()
        + line_no.chars().count()
        + 2
        + more.chars().count();
    let room = (area.width as usize).saturating_sub(fixed);
    let message = if summary.message.chars().count() > room {
        fit(&summary.message, room.max(1)).trim_end().to_string()
    } else {
        summary.message.clone()
    };
    let mut spans = vec![
        Span::styled(" ⚠ Import error", theme::WARNING),
        Span::raw("  "),
        Span::styled(dir, theme::DIM),
        Span::raw(name),
        Span::styled(line_no, theme::DIM),
        Span::raw("  "),
        Span::raw(message),
        Span::styled(more, theme::DIM),
    ];
    if model.ui.banner_focus {
        for span in &mut spans {
            span.style = span.style.patch(theme::SELECTED);
        }
    }
    f.render_widget(Paragraph::new(Line::from(spans)), area);
}

fn state_style(color: StateColor) -> Style {
    Style::new().fg(theme::color(color))
}

fn row_line<'a>(
    row: &DagRow,
    cols: &Columns,
    model: &Model,
    selected: bool,
    width: usize,
) -> Line<'a> {
    let dim = |style: Style| if row.paused { theme::DIM } else { style };
    let mut spans: Vec<Span> = Vec::new();

    let (mark, mark_style) = match row.group {
        DagGroup::FailingNow => ("✗", theme::PRODUCTION),
        DagGroup::RecoveredRecently => ("!", theme::WARNING),
        DagGroup::Other if row.running => ("▶", theme::WARNING),
        DagGroup::Other if row.paused => ("⏸", theme::DIM),
        DagGroup::Other => (" ", Style::new()),
    };
    spans.push(Span::styled(format!("{mark} "), dim(mark_style)));

    let id_style = if row.group == DagGroup::FailingNow {
        theme::PRODUCTION
    } else {
        Style::new()
    };
    spans.push(Span::styled(cell(&row.dag_id, cols.id), dim(id_style)));
    if cols.schedule {
        spans.push(Span::styled(
            cell(&row.schedule, SCHEDULE),
            dim(Style::new()),
        ));
    }

    spans.extend(last_run_spans(row, model));
    spans.extend(strip_spans(row));

    if cols.next_run {
        let text = row.next_run.map_or("—".to_string(), |at| {
            next_run_label(at, model.now, model.tz)
        });
        spans.push(Span::styled(cell(&text, NEXT_RUN), dim(Style::new())));
    }
    if cols.tags {
        if row.group == DagGroup::RecoveredRecently {
            spans.push(Span::styled(
                format!("✗{} 24h  ", row.failures_24h),
                dim(theme::WARNING),
            ));
        }
        let used: usize = spans.iter().map(|s| s.content.chars().count()).sum();
        let tags = row.tags.join(" ");
        let room = width.saturating_sub(used);
        if tags.chars().count() > room {
            spans.push(Span::styled(fit(&tags, room), theme::DIM));
        } else {
            spans.push(Span::styled(tags, theme::DIM));
        }
    }
    if selected {
        // One reversed bar. Reversing each coloured span would paint a patchwork.
        let text: String = spans.iter().map(|s| s.content.as_ref()).collect();
        return Line::styled(format!("{text:<width$}"), theme::SELECTED);
    }
    Line::from(spans)
}

fn last_run_spans<'a>(row: &DagRow, model: &Model) -> Vec<Span<'a>> {
    let Some((state, started, secs)) = &row.last_run else {
        return vec![Span::styled(cell("—", LAST_RUN), theme::DIM)];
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
    let style = if row.paused {
        theme::DIM
    } else {
        state_style(color)
    };
    vec![
        Span::styled(format!("{symbol} "), style),
        Span::styled(
            fit(rest.trim_end(), LAST_RUN - 3) + " ",
            if row.paused { theme::DIM } else { Style::new() },
        ),
    ]
}

fn strip_spans<'a>(row: &DagRow) -> Vec<Span<'a>> {
    if row.recent.is_empty() {
        return vec![Span::styled(cell("—", LAST_TEN), theme::DIM)];
    }
    let mut spans: Vec<Span> = row
        .recent
        .iter()
        .map(|state| {
            let (symbol, color) = run_symbol(state);
            let style = if row.paused {
                theme::DIM
            } else {
                state_style(color)
            };
            Span::styled(symbol.to_string(), style)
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
            dag("broken_dag", "", &[], None, false),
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
        m.instances[0]
            .failures_24h
            .insert("price_data_5_mins".into(), 2);
        m.instances[0].import_errors = vec![serde_json::from_value(serde_json::json!({
            "filename": "/opt/airflow/dags/broken_dag.py",
            "stack_trace": "Traceback (most recent call last):\n  File \"/opt/airflow/dags/broken_dag.py\", line 2, in <module>\n    import nope\nModuleNotFoundError: No module named 'nope'\n",
            "timestamp": null,
        }))
        .unwrap()];
        m.instances[0].dags[7].has_import_errors = Some(true);
        m.instances[0].last_refreshed = Some(m.now);
        m.sync_list_selection();
        m
    }

    fn draw(m: &Model, w: u16, h: u16) -> String {
        render_to_string(w, h, |f| crate::ui::render(f, m))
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
        let out = draw(&loaded(), 80, 24);
        let line = out
            .lines()
            .find(|l| l.contains("weather_sync_forecast"))
            .unwrap();
        assert!(line.contains("…"), "{line}");
        assert!(!out.contains("long_name_x"), "{out}");
        // Tags and next run are the first columns to go.
        let header = out.lines().find(|l| l.contains("DAG")).unwrap();
        assert!(
            !header.contains("tags") && !header.contains("next run"),
            "{header}"
        );
        assert!(header.contains("sched"), "{header}");
        let wide = draw(&loaded(), 120, 30);
        let header = wide.lines().find(|l| l.contains("DAG")).unwrap();
        assert!(
            header.contains("tags") && header.contains("next run"),
            "{header}"
        );
    }

    #[test]
    fn columns_drop_in_order_as_the_terminal_narrows() {
        let m = loaded();
        let header = |w| {
            draw(&m, w, 24)
                .lines()
                .find(|l| l.contains("DAG"))
                .unwrap()
                .to_string()
        };
        let h = header(90);
        assert!(h.contains("next run") && !h.contains("tags"), "{h}");
        let h = header(70);
        assert!(!h.contains("sched") && h.contains("last 10"), "{h}");
        draw(&m, 40, 10);
        draw(&m, 20, 5);
    }

    #[test]
    fn dag_list_with_no_runs_shows_dashes() {
        let out = draw(&loaded(), 120, 30);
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
                .find(|&y| b[(8, y)].modifier.contains(Modifier::REVERSED) && y > 2)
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
    fn failing_rows_are_red_and_paused_rows_dim() {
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
        let (x, y) = at("weather_sync_forecast");
        assert_eq!(b[(x, y)].fg, Color::DarkGray);
        let (x, y) = at("✗2 24h");
        assert_eq!(b[(x, y)].fg, Color::Yellow);
    }

    #[test]
    fn import_error_banner_shows_file_line_and_message() {
        let out = draw(&loaded(), 120, 30);
        let banner = out.lines().nth(1).unwrap();
        assert!(banner.contains("Import error"), "{banner}");
        assert!(banner.contains("broken_dag.py:2"), "{banner}");
        assert!(
            banner.contains("ModuleNotFoundError: No module named 'nope'"),
            "{banner}"
        );
        assert!(!banner.contains("/opt/airflow"), "{banner}");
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
        let out = draw(&m, 100, 20);
        assert!(out.contains("more"), "{out}");
        assert!(!out.contains("zz_39"));
        *m.nav.list_mut().0 = 47;
        m.ui.selected_dag = None;
        m.sync_list_selection();
        let out = draw(&m, 100, 20);
        assert!(out.contains("zz_39"), "{out}");
        assert!(!out.contains("more"), "{out}");
        assert_eq!(
            *m.nav.current(),
            Screen::DagList {
                selected: 47,
                hide_paused: false
            }
        );
    }

    #[test]
    fn import_error_dialog_shows_the_full_trace() {
        let mut m = loaded();
        m.ui.banner_focus = true;
        crate::handlers::keyboard::handle_key(
            &mut m,
            crossterm::event::KeyEvent::new(
                crossterm::event::KeyCode::Enter,
                crossterm::event::KeyModifiers::NONE,
            ),
        );
        let out = draw(&m, 80, 24);
        assert!(out.contains("Import error: broken_dag.py"), "{out}");
        assert!(out.contains("import nope"), "{out}");
        assert!(out.contains("Esc closes"), "{out}");
    }

    #[test]
    fn a_next_run_on_the_30th_is_not_truncated() {
        let mut m = loaded();
        m.instances[0].dags[4].next_dagrun_create_after =
            Some("2026-11-30T06:00:00Z".parse().unwrap());
        let out = draw(&m, 120, 30);
        let line = out
            .lines()
            .find(|l| l.contains("address_geocoding"))
            .unwrap();
        assert!(line.contains("Mon 30 06:00"), "{line}");
        assert!(line.contains("Mon 30 06:00 geo"), "{line}");
    }

    #[test]
    fn tag_row_sits_between_the_banner_and_the_header_with_counts() {
        let out = draw(&loaded(), 120, 30);
        let lines: Vec<&str> = out.lines().collect();
        let row = lines.iter().position(|l| l.contains("0 all")).unwrap();
        let header = lines.iter().position(|l| l.contains("DAG")).unwrap();
        assert_eq!(row + 1, header, "{out}");
        assert!(lines[row - 1].contains("Import error"), "{out}");
        assert!(
            lines[row].contains("1 weather 2  2 coast 1  3 dwh 1  4 geo 1"),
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
                row.find("1 weather 2").map(|x| (x as u16, y))
            })
            .unwrap();
        assert!(b[(x, y)].modifier.contains(Modifier::REVERSED));
        let all = (0..b.area.width)
            .find(|&x| b[(x, y)].symbol() == "a" && b[(x + 1, y)].symbol() == "l")
            .unwrap();
        assert!(!b[(all, y)].modifier.contains(Modifier::REVERSED));
        let out = draw(&m, 120, 30);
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
                row.find("0 all").map(|x| (x as u16, y))
            })
            .unwrap();
        assert!(b[(x, y)].modifier.contains(Modifier::REVERSED));
    }

    #[test]
    fn rows_show_merged_tags_with_hidden_ones_removed() {
        let mut m = loaded();
        m.tags.hide = vec!["PRICING".into()];
        m.tags.local.set_exact("never_run", vec!["mine".into()]);
        let out = draw(&m, 120, 30);
        let line = out
            .lines()
            .find(|l| l.contains("price_data_5_mins"))
            .unwrap();
        assert!(line.ends_with("coast"), "{line}");
        let line = out.lines().find(|l| l.contains("never_run")).unwrap();
        assert!(line.ends_with("mine"), "{line}");
        let row = out.lines().find(|l| l.contains("0 all")).unwrap();
        assert!(!row.contains("pricing") && row.contains("mine 1"), "{row}");
    }

    #[test]
    fn tags_that_do_not_fit_end_with_an_ellipsis() {
        let mut m = loaded();
        let many: Vec<String> = (1..=12).map(|i| format!("team-{i}")).collect();
        m.tags.local.set_exact("never_run", many);
        for width in [120, 100] {
            let out = draw(&m, width, 30);
            let line = out.lines().find(|l| l.contains("never_run")).unwrap();
            assert!(line.ends_with('…'), "{line}");
            assert_eq!(line.chars().count(), usize::from(width), "{line}");
        }
        let out = draw(&m, 300, 30);
        let line = out.lines().find(|l| l.contains("never_run")).unwrap();
        assert!(line.contains("team-12") && !line.ends_with('…'), "{line}");
    }

    #[test]
    fn a_tag_row_wider_than_the_screen_ends_with_an_ellipsis() {
        let out = draw(&loaded(), 40, 24);
        let row = out.lines().find(|l| l.contains("0 all")).unwrap();
        assert!(row.ends_with('…'), "{row}");
        assert!(row.chars().count() <= 40, "{row}");
    }

    #[test]
    fn a_filter_with_no_matching_dags_is_still_shown() {
        let mut m = loaded();
        m.tags.pick("gone");
        let out = draw(&m, 120, 30);
        assert!(out.lines().any(|l| l.contains("gone 0")), "{out}");
    }

    #[test]
    fn the_legend_names_the_tag_keys() {
        let out = draw(&loaded(), 160, 30);
        let legend = out.lines().last().unwrap();
        for key in ["0–9 tag", "# tags", "T edit tags"] {
            assert!(legend.contains(key), "{legend}");
        }
    }
}
