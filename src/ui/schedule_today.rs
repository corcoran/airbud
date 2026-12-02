use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use ratatui::{
    Frame,
    layout::Rect,
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::Paragraph,
};

use crate::logic::format::clock;
use crate::logic::states::run_symbol;
use crate::logic::today::{self, Cell, Row, SCHEDULE_WIDTH};
use crate::model::Model;
use crate::ui::theme;

/// Rows around the DAG rows: header, blank, hour labels, ticks, blank, legend.
const CHROME_ROWS: u16 = 6;
/// Hour labels are at least this many cells apart.
const LABEL_SPACING: usize = 10;

pub fn render(f: &mut Frame, area: Rect, model: &Model) {
    let area = crate::ui::frame::render_schedule_tabs(f, area, true);
    let Some(frame) = model.today_frame(area.width) else {
        return;
    };
    let (name_width, _) = today::layout(area.width);
    let rows = model.today_rows(&frame);
    let height = usize::from(area.height.saturating_sub(CHROME_ROWS));
    let cursor = model.today_cursor(&rows);
    let mut offset = model.ui.today_offset.get();
    if cursor < offset {
        offset = cursor;
    } else if height > 0 && cursor >= offset + height {
        offset = cursor + 1 - height;
    }
    offset = offset.min(rows.len().saturating_sub(height));
    model.ui.today_offset.set(offset);

    let pad = " ".repeat(1 + name_width + 1 + SCHEDULE_WIDTH + 1);
    let mut lines = vec![
        header(model, &frame, usize::from(area.width)),
        Line::raw(""),
        Line::styled(
            format!("{pad}{}", hour_labels(&frame, model.tz)),
            theme::SECONDARY,
        ),
        Line::styled(format!("{pad}{}", ticks(&frame)), theme::SECONDARY),
    ];
    lines.extend(
        rows.iter()
            .enumerate()
            .skip(offset)
            .take(height)
            .map(|(i, row)| row_line(row, name_width, i == cursor)),
    );
    let used = lines.len() as u16;
    f.render_widget(
        Paragraph::new(lines),
        Rect {
            height: used.min(area.height),
            ..area
        },
    );
    let marked = rows
        .iter()
        .any(|r| r.schedule.ends_with('~') || r.schedule.ends_with('?'));
    if marked && area.height > used + 1 {
        let note = Rect {
            y: area.y + area.height - 2,
            height: 1,
            ..area
        };
        f.render_widget(
            Paragraph::new(Line::styled(
                " ~ time zone loading · ? time zone not known",
                theme::SECONDARY,
            )),
            note,
        );
    }
    if area.height > used {
        let legend = Rect {
            y: area.y + area.height - 1,
            height: 1,
            ..area
        };
        let width = usize::from(legend.width).saturating_sub(1);
        f.render_widget(Paragraph::new(legend_line(&frame, model.tz, width)), legend);
    }
}

fn header(model: &Model, frame: &today::Frame, width: usize) -> Line<'static> {
    let instance = model.selected_instance();
    let tz = model.tz;
    let start = frame.start.with_timezone(&tz);
    let head = |cell: &str| {
        format!(
            " {} {}   {} → {}   {} {cell}",
            start.format("%a %Y-%m-%d"),
            zone_name(tz),
            clock(frame.start, tz),
            end_label(frame, tz),
            frame.cell_minutes,
        )
    };
    let text = if head("min per cell").chars().count() <= width {
        head("min per cell")
    } else {
        head("min/cell")
    };
    let mut spans = vec![Span::styled(text, theme::SECONDARY)];
    if instance.is_some_and(|i| i.today.loaded.is_none()) {
        spans.push(Span::styled("   loading…", theme::SECONDARY));
    }
    Line::from(spans)
}

fn zone_name(tz: Tz) -> String {
    if tz == Tz::UTC {
        "UTC".into()
    } else {
        tz.name().into()
    }
}

/// The right edge of the window. A window that ends at midnight reads `24:00`.
fn end_label(frame: &today::Frame, tz: Tz) -> String {
    let end = frame.end();
    let day = |t: DateTime<Utc>| t.with_timezone(&tz).date_naive();
    let text = clock(end, tz);
    if day(end) == day(frame.start) {
        text
    } else if text == "00:00" && day(end) == day(frame.start).succ_opt().unwrap_or(day(end)) {
        "24:00".into()
    } else {
        format!("{text} +1d")
    }
}

fn cells_per_hour(frame: &today::Frame) -> usize {
    (60 / frame.cell_minutes.max(1)).max(1) as usize
}

/// A label every few hours, set at the cell where the hour starts. A label that
/// would run past the last cell is left out.
fn hour_labels(frame: &today::Frame, tz: Tz) -> String {
    let per_hour = cells_per_hour(frame);
    let hours_apart = [1, 2, 3, 4, 6, 12, 24]
        .into_iter()
        .find(|k| k * per_hour >= LABEL_SPACING)
        .unwrap_or(24);
    let mut out: Vec<char> = vec![' '; frame.cols];
    for i in (0..frame.cols).step_by(hours_apart * per_hour) {
        let label: Vec<char> = clock(frame.cell_start(i), tz).chars().collect();
        if let Some(slots) = out.get_mut(i..i + label.len()) {
            slots.copy_from_slice(&label);
        }
    }
    out.into_iter().collect()
}

/// A tick at each hour, and a cross where now is.
fn ticks(frame: &today::Frame) -> String {
    let per_hour = cells_per_hour(frame);
    let now = frame.col_of(frame.now);
    (0..frame.cols)
        .map(|i| match i {
            _ if Some(i) == now => '┼',
            _ if i % per_hour == 0 => '┴',
            _ => '─',
        })
        .collect()
}

fn row_line(row: &Row, name_width: usize, selected: bool) -> Line<'static> {
    let dim = if row.paused {
        Modifier::DIM
    } else {
        Modifier::empty()
    };
    let name_style = if row.failed {
        Style::new().fg(Color::Red)
    } else {
        Style::new()
    };
    let name_style = if selected {
        name_style.patch(theme::SELECTED)
    } else {
        name_style.add_modifier(dim)
    };
    let mut spans = vec![
        Span::raw(" "),
        Span::styled(fit(&row.dag_id, name_width), name_style),
        Span::raw(" "),
        Span::styled(
            fit(&row.schedule, SCHEDULE_WIDTH),
            theme::SECONDARY.add_modifier(dim),
        ),
        Span::raw(" "),
    ];
    let mut cells = row.cells.iter().map(glyph).peekable();
    while let Some((ch, style)) = cells.next() {
        let mut text = ch.to_string();
        while let Some((next, _)) = cells.next_if(|(c, s)| *c == ch && *s == style) {
            text.push(next);
        }
        spans.push(Span::styled(text, style.add_modifier(dim)));
    }
    Line::from(spans)
}

fn glyph(cell: &Cell) -> (char, Style) {
    let fg = |c| Style::new().fg(c);
    match cell {
        Cell::Empty => (' ', Style::new()),
        Cell::Ran(state) => ('█', fg(theme::color(run_symbol(state).1))),
        Cell::Running | Cell::BandRunning => ('█', fg(Color::Yellow)),
        Cell::Expected => ('░', fg(theme::GRAY)),
        Cell::Band => ('▒', fg(Color::Green)),
        Cell::BandFailed => ('█', fg(Color::Red)),
        Cell::Now => ('│', fg(Color::Magenta)),
    }
}

/// `text` cut to `width` columns with `…`, or padded to it.
fn fit(text: &str, width: usize) -> String {
    if text.chars().count() > width {
        let head: String = text.chars().take(width.saturating_sub(1)).collect();
        format!("{head}…")
    } else {
        format!("{text:<width$}")
    }
}

fn legend_line(frame: &today::Frame, tz: Tz, width: usize) -> Line<'static> {
    let key = |ch: &str, color: Color| Span::styled(ch.to_string(), Style::new().fg(color));
    let text = |t: String| Span::styled(t, theme::SECONDARY);
    let spans = vec![
        text(" ".into()),
        key("█", Color::Green),
        text(" ran  ".into()),
        key("█", Color::Red),
        text(" failed  ".into()),
        key("█", Color::Yellow),
        text(" running  ".into()),
        key("░", theme::GRAY),
        text(" expected (length from recent runs)  ".into()),
        key("▒", Color::Green),
        text(" runs every few minutes  ".into()),
        key("│", Color::Magenta),
        text(format!(" now {}", clock(frame.now, tz))),
    ];
    crate::ui::frame::fit_spans(spans, width)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::handlers::responses::apply;
    use crate::model::Screen;
    use crate::services::instance::{Response, ResponseBody};
    use crate::ui::testing::{render_to_buffer, render_to_string};
    use chrono::TimeZone;

    fn dag(id: &str, schedule: serde_json::Value, paused: bool) -> crate::airflow::types::Dag {
        serde_json::from_value(serde_json::json!({
            "dag_id": id, "is_paused": paused, "fileloc": "/x.py", "file_token": "t",
            "schedule_interval": schedule,
        }))
        .unwrap()
    }

    fn cron(expr: &str) -> serde_json::Value {
        serde_json::json!({"__type": "CronExpression", "value": expr})
    }

    fn run(
        dag_id: &str,
        state: &str,
        start: &str,
        end: Option<&str>,
    ) -> crate::airflow::types::DagRun {
        serde_json::from_value(serde_json::json!({
            "dag_id": dag_id, "dag_run_id": format!("{dag_id}-{start}"), "run_type": "scheduled",
            "state": state, "logical_date": start, "start_date": start, "end_date": end,
            "data_interval_end": start,
        }))
        .unwrap()
    }

    fn model() -> Model {
        let yaml = "instances:\n  - name: production\n    kind: airflow\n    url: http://a:1\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, chrono_tz::Tz::UTC);
        m.now = Utc.with_ymd_and_hms(2026, 11, 28, 9, 10, 0).unwrap();
        m.ui.width = 140;
        let dags = vec![
            dag("coast_price_data_5_mins", cron("*/2 * * * *"), false),
            dag("isle_price_real_time", cron("*/5 * * * *"), false),
            dag("sensors_forecast_ingestion", cron("0 */1 * * *"), false),
            dag("weather_historical_daily", cron("5 2 * * *"), false),
            dag("daily_dwh_raw_ingestion", cron("0 6 * * *"), false),
            dag(
                "internal_timescaledb_daily_backup_and_verify",
                cron("0 6 * * *"),
                false,
            ),
            dag("daily_dwh_health_digest", cron("30 8 * * *"), false),
            dag("coast_daily_batch_pipeline", cron("0 13 * * *"), false),
            dag("weather_sync_forecast_paused", cron("0 4 * * *"), true),
            dag("manual_only", serde_json::Value::Null, false),
        ];
        apply(
            &mut m,
            Response {
                instance: 0,
                body: ResponseBody::DagList {
                    dags,
                    import_errors: vec![],
                },
            },
        );
        let mut runs = vec![
            run(
                "coast_price_data_5_mins",
                "failed",
                "2026-11-28T05:30:00Z",
                Some("2026-11-28T05:31:00Z"),
            ),
            run(
                "coast_price_data_5_mins",
                "running",
                "2026-11-28T09:09:00Z",
                None,
            ),
            run(
                "isle_price_real_time",
                "failed",
                "2026-11-28T03:00:00Z",
                Some("2026-11-28T03:01:00Z"),
            ),
            run(
                "weather_historical_daily",
                "success",
                "2026-11-28T02:05:00Z",
                Some("2026-11-28T02:40:00Z"),
            ),
            run(
                "daily_dwh_raw_ingestion",
                "failed",
                "2026-11-28T06:00:00Z",
                Some("2026-11-28T06:41:00Z"),
            ),
            run(
                "internal_timescaledb_daily_backup_and_verify",
                "success",
                "2026-11-28T06:00:00Z",
                Some("2026-11-28T07:12:00Z"),
            ),
            run(
                "daily_dwh_health_digest",
                "success",
                "2026-11-28T08:30:00Z",
                Some("2026-11-28T08:35:00Z"),
            ),
        ];
        for h in 0..9 {
            runs.push(run(
                "sensors_forecast_ingestion",
                "success",
                &format!("2026-11-28T{h:02}:00:00Z"),
                Some(&format!("2026-11-28T{h:02}:20:00Z")),
            ));
        }
        runs.push(run(
            "daily_dwh_health_digest",
            "success",
            "2026-11-27T08:30:00Z",
            Some("2026-11-27T08:55:00Z"),
        ));
        let at = m.now;
        apply(
            &mut m,
            Response {
                instance: 0,
                body: ResponseBody::Today {
                    from: Utc.with_ymd_and_hms(2026, 11, 28, 0, 0, 0).unwrap(),
                    to: None,
                    at,
                    full: true,
                    band_dag_ids: vec![
                        "coast_price_data_5_mins".into(),
                        "isle_price_real_time".into(),
                    ],
                    runs,
                },
            },
        );
        crate::ui::testing::know_zones(&mut m, "UTC");
        m.instances[0].last_refreshed = Some(m.now);
        m.nav.set_tab(crate::model::Tab::Schedule);
        *m.nav.base_mut() = Screen::Today {
            start: Utc.with_ymd_and_hms(2026, 11, 28, 0, 0, 0).unwrap(),
            cell_minutes: 15,
            scroll_row: 0,
        };
        m
    }

    fn draw(m: &Model, w: u16, h: u16) -> String {
        render_to_string(w, h, |f| crate::ui::render(f, m))
    }

    /// The rows inside the main box, under the `Today · Daily` row.
    fn body(m: &Model, w: u16, h: u16) -> String {
        let lines = crate::ui::testing::main_box_lines(&draw(m, w, h));
        assert_eq!(lines[0], " Today · Daily");
        lines[1..].join("\n")
    }

    #[test]
    fn schedule_sub_row_shows_today_week() {
        let m = model();
        let full = draw(&m, 120, 30);
        let lines: Vec<&str> = full.lines().collect();
        assert!(lines[4].starts_with("│ Today · Daily"), "{full}");
        let b = render_to_buffer(120, 30, |f| crate::ui::render(f, &m));
        assert!(b[(2, 4)].modifier.contains(Modifier::REVERSED), "Today");
        assert!(!b[(10, 4)].modifier.contains(Modifier::REVERSED), "Week");
    }

    #[test]
    fn today_snapshot() {
        insta::assert_snapshot!(draw(&model(), 140, 40));
    }

    #[test]
    fn the_header_names_the_window_and_the_cell_size() {
        let out = body(&model(), 102, 30);
        assert_eq!(
            out.lines().next().unwrap(),
            " Sat 2026-11-28 UTC   00:00 → 18:00   15 min per cell"
        );
        let full = draw(&model(), 100, 30);
        assert!(
            full.lines()
                .nth(3)
                .unwrap()
                .starts_with("┌ Schedule · Today "),
            "{full}"
        );
    }

    #[test]
    fn the_window_ends_at_midnight_when_it_is_a_whole_day() {
        let out = body(&model(), 142, 30);
        assert!(out.contains("00:00 → 24:00   15 min per cell"), "{out}");
    }

    #[test]
    fn the_legend_row_and_key_row_match_the_mockup() {
        let out = body(&model(), 142, 30);
        assert_eq!(
            out.lines().last().unwrap(),
            " █ ran  █ failed  █ running  ░ expected (length from recent runs)  ▒ runs every few minutes  │ now 09:10"
        );
        let full = draw(&model(), 150, 30);
        assert_eq!(
            crate::ui::testing::keys_box_rows(&full)[0],
            "←→ hour  W web UI  +/- zoom  t today  Tab daily  ⏎ open run  ↑↓ rows  Esc back  │  1-4 tabs  i instance  I instances  z time zone  ? help  q quit"
        );
    }

    #[test]
    fn the_axis_has_hour_labels_and_a_now_cross() {
        let out = body(&model(), 102, 30);
        let lines: Vec<&str> = out.lines().collect();
        assert!(
            lines[2].contains("00:00") && lines[2].contains("03:00"),
            "{}",
            lines[2]
        );
        // 09:10 is cell 36 of a timeline that starts after the name and schedule
        let col = 1 + today::layout(100).0 + 1 + 7 + 1 + 36;
        assert_eq!(lines[3].chars().nth(col), Some('┼'), "{}", lines[3]);
    }

    #[test]
    fn rows_show_runs_bands_expected_runs_and_the_now_line() {
        let out = body(&model(), 102, 30);
        let row = |name: &str| out.lines().find(|l| l.contains(name)).unwrap().to_string();
        let name = today::layout(100).0;
        let timeline = |l: &str| l.chars().skip(1 + name + 1 + 7 + 1).collect::<String>();
        let busy = timeline(&row("coast_price_data"));
        assert!(busy.starts_with("▒▒▒"), "{busy}");
        assert_eq!(busy.chars().nth(22), Some('█'), "the 05:30 failure: {busy}");
        assert_eq!(busy.chars().nth(36), Some('█'), "running now: {busy}");
        assert!(busy.ends_with("░░░░"), "{busy}");
        let daily = timeline(&row("weather_historic"));
        assert_eq!(
            daily.chars().filter(|c| *c == '█').count(),
            3,
            "02:05-02:40: {daily}"
        );
        assert_eq!(daily.chars().nth(36), Some('│'), "{daily}");
        let later = timeline(&row("coast_daily_batc"));
        assert_eq!(later.chars().nth(52), Some('░'), "13:00: {later}");
    }

    #[test]
    fn rows_are_ordered_by_first_run_and_empty_ones_come_last() {
        let out = body(&model(), 142, 30);
        let names: Vec<&str> = out
            .lines()
            .skip(4)
            .take(10)
            .filter_map(|l| l.split_whitespace().next())
            .collect();
        assert_eq!(names[0], "coast_price_data_5_mins");
        assert_eq!(names[1], "isle_price_real_time");
        let last2 = &names[names.len() - 2..];
        assert_eq!(last2, ["manual_only", "weather_sync_forecast_paused"]);
    }

    #[test]
    fn long_names_are_cut_with_an_ellipsis() {
        let out = body(&model(), 142, 30);
        assert!(out.contains("internal_timescaledb_daily_back…"), "{out}");
    }

    #[test]
    fn failing_dag_names_are_red_and_paused_ones_dim() {
        let m = model();
        let buf = render_to_buffer(140, 30, |f| crate::ui::render(f, &m));
        let line_of = |name: &str| {
            (0..30)
                .find(|y| {
                    (0..140)
                        .map(|x| buf[(x, *y)].symbol())
                        .collect::<String>()
                        .contains(name)
                })
                .unwrap()
        };
        assert_eq!(buf[(2, line_of("daily_dwh_raw"))].fg, Color::Red);
        assert_ne!(buf[(2, line_of("daily_dwh_health"))].fg, Color::Red);
        let y = line_of("weather_sync");
        assert_eq!(buf[(2, y)].fg, Color::Reset);
        let row: Vec<_> = (1..140 - 1)
            .map(|x| &buf[(x, y)])
            .filter(|cell| !cell.symbol().trim().is_empty())
            .collect();
        assert!(
            row.iter().all(|cell| cell.modifier.contains(Modifier::DIM)),
            "{row:?}"
        );
        assert!(
            !buf[(2, line_of("daily_dwh_raw"))]
                .modifier
                .contains(Modifier::DIM)
        );
    }

    #[test]
    fn the_cursor_row_is_highlighted_and_scrolls_into_view() {
        let mut m = model();
        let buf = render_to_buffer(100, 19, |f| crate::ui::render(f, &m));
        assert!(buf[(2, 9)].modifier.contains(Modifier::REVERSED));
        // Four DAG rows fit; the cursor on the 8th pushes the first ones off
        if let Screen::Today { scroll_row, .. } = m.nav.base_mut() {
            *scroll_row = 7;
        }
        let out = body(&m, 102, 19);
        assert!(out.contains("coast_daily_batc"), "{out}");
        assert!(!out.contains("coast_price_data"), "{out}");
        let buf = render_to_buffer(100, 19, |f| crate::ui::render(f, &m));
        assert!(buf[(2, 12)].modifier.contains(Modifier::REVERSED));
    }

    #[test]
    fn nothing_touches_the_right_border_and_hour_labels_are_whole() {
        for width in [80u16, 120] {
            let mut m = model();
            m.nav = crate::model::Nav::new();
            m.ui.width = width - 2;
            m.open_tab(crate::model::Tab::Schedule);
            let lines = crate::ui::testing::main_box_lines(&draw(&m, width, 30));
            let inner = usize::from(width - 2);
            for line in &lines {
                assert!(
                    line.chars().count() < inner,
                    "{width}: touches the border: {line}"
                );
            }
            let labels = &lines[3];
            assert!(labels.contains("00:00"), "{width}: {labels}");
            for label in labels.split_whitespace() {
                assert!(
                    label.len() == 5 && label.as_bytes()[2] == b':',
                    "{width}: cut label {label:?} in {labels}"
                );
            }
            let legend = lines.last().unwrap();
            assert!(legend.starts_with(" █ ran  █ failed"), "{width}: {legend}");
            if width == 80 {
                assert!(legend.ends_with('…'), "{legend}");
            }
        }
    }

    #[test]
    fn a_narrow_terminal_shrinks_the_name_then_the_cells() {
        let mut m = model();
        m.nav = crate::model::Nav::new();
        m.ui.width = 78;
        m.open_tab(crate::model::Tab::Schedule);
        let out = body(&m, 80, 30);
        assert!(out.contains("30 min"), "{out}");
        for line in out.lines() {
            assert!(line.chars().count() <= 80, "{line}");
        }
        let row = out.lines().find(|l| l.contains("weather_hist")).unwrap();
        assert!(
            row.starts_with(" weather_histori… "),
            "name is 16 wide: {row}"
        );
        let tiny = draw(&model(), 40, 18);
        assert!(tiny.contains("Schedule"), "{tiny}");
    }

    #[test]
    fn loading_is_said_until_the_first_answer() {
        let mut m = model();
        m.instances[0].today.loaded = None;
        assert!(body(&m, 142, 30).contains("loading…"));
        assert!(!body(&model(), 142, 30).contains("loading…"));
    }

    #[test]
    fn the_legend_follows_vim_mode_and_width() {
        let mut m = model();
        m.ui.vim_mode = true;
        let full = draw(&m, 140, 30);
        assert!(
            crate::ui::testing::keys_box_rows(&full)[0].starts_with("←→/hl hour"),
            "{full}"
        );
        let narrow = draw(&model(), 40, 18);
        assert!(crate::ui::testing::keys_box_rows(&narrow)[0].contains("? help"));
    }
    #[test]
    fn no_text_is_dark_gray() {
        let b = render_to_buffer(120, 30, |f| crate::ui::render(f, &model()));
        crate::ui::testing::assert_no_dark_gray_text(&b, "today");
    }
}
