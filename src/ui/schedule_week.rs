use ratatui::{
    Frame,
    layout::Rect,
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::Paragraph,
};

use crate::logic::format::day_label;
use crate::logic::week::{Cell, SCHEDULE_WIDTH, WeekRow, cell_text, layout_for, week_days};
use crate::model::{Model, Screen};
use crate::ui::theme;

/// Rows around the DAG rows: header, blank, day labels, rule, blank, legend.
const CHROME_ROWS: u16 = 6;

pub fn render(f: &mut Frame, area: Rect, model: &Model) {
    let area = crate::ui::frame::render_schedule_tabs(f, area, false);
    let Screen::Week { end_day, .. } = *model.nav.base() else {
        return;
    };
    let day_count = model.week_day_count();
    let cur = model.week_col();
    let (name_width, pitch) = layout_for(area.width, day_count);
    let cell_width = pitch - 1;
    let rows = model.week_rows();
    model
        .ui
        .week_shown
        .replace(Some(crate::model::ui::ShownWeek {
            instance: model.selected,
            end_day,
            tz: model.tz,
            rows: rows.clone(),
        }));
    let height = usize::from(area.height.saturating_sub(CHROME_ROWS));
    let cursor = model.week_cursor(&rows);
    let mut offset = model.ui.week_offset.get();
    if cursor < offset {
        offset = cursor;
    } else if height > 0 && cursor >= offset + height {
        offset = cursor + 1 - height;
    }
    offset = offset.min(rows.len().saturating_sub(height));
    model.ui.week_offset.set(offset);

    let pad = " ".repeat(1 + name_width + 1 + SCHEDULE_WIDTH + 1);
    let days = week_days(end_day, day_count);
    let labels = days.iter().enumerate().map(|(i, d)| {
        let style = if i == cur {
            Style::new().add_modifier(Modifier::BOLD)
        } else {
            theme::SECONDARY
        };
        Span::styled(format!("{:<pitch$}", day_label(*d)), style)
    });
    let rule = "─".repeat(cell_width);
    let mut lines = vec![
        header(model, usize::from(area.width)),
        Line::raw(""),
        Line::from(
            std::iter::once(Span::raw(pad.clone()))
                .chain(labels)
                .collect::<Vec<_>>(),
        ),
        Line::styled(
            format!("{pad}{}", vec![rule; day_count].join(" ")),
            theme::SECONDARY,
        ),
    ];
    lines.extend(
        rows.iter()
            .enumerate()
            .skip(offset)
            .take(height)
            .map(|(i, row)| row_line(row, name_width, cell_width, i == cursor, cur)),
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
        f.render_widget(Paragraph::new(legend_line(usize::from(area.width))), legend);
    }
}

fn header(model: &Model, width: usize) -> Line<'static> {
    let instance = model.selected_instance();
    let zone = if model.tz == crate::logic::zone::Tz::UTC {
        "UTC".to_string()
    } else {
        model.tz.name().to_string()
    };
    let loading = instance.is_some_and(|i| i.week.covered.is_empty());
    let suffix = if loading { "   loading…" } else { "" };
    let long = format!(" did every scheduled run happen, and on time?   {zone}");
    let text = if (long.chars().count() + suffix.chars().count()) <= width {
        long
    } else {
        format!(" {zone}")
    };
    let mut spans = vec![Span::styled(text, theme::SECONDARY)];
    spans.push(Span::styled(suffix, theme::SECONDARY));
    Line::from(spans)
}

fn row_line(
    row: &WeekRow,
    name_width: usize,
    cell_width: usize,
    selected: bool,
    cursor_col: usize,
) -> Line<'static> {
    let dim = if row.paused {
        Modifier::DIM
    } else {
        Modifier::empty()
    };
    let name_style = if row.red {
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
    for (i, cell) in row.cells.iter().enumerate() {
        let mut style = cell_style(cell).add_modifier(dim);
        if selected && i == cursor_col {
            style = style.patch(theme::SELECTED);
        }
        spans.push(Span::styled(
            fit(&label(cell, cell_width), cell_width),
            style,
        ));
        if i + 1 < row.cells.len() {
            spans.push(Span::raw(" "));
        }
    }
    Line::from(spans)
}

/// The cell's text, shortened to fit `width` where it can be.
fn label(cell: &Cell, width: usize) -> String {
    let text = cell_text(cell);
    if text.chars().count() <= width {
        return text;
    }
    match cell {
        Cell::Counts { total, .. } => format!("{total}+"),
        Cell::Next(date) => date.clone(),
        _ => text,
    }
}

fn cell_style(cell: &Cell) -> Style {
    let fg = |c| Style::new().fg(c);
    match cell {
        Cell::OnTime(_) => fg(Color::Green),
        Cell::Late(_) | Cell::Running(_) => fg(Color::Yellow),
        Cell::Failed(_) | Cell::Missed => fg(Color::Red),
        Cell::Counts { failed: 1.., .. } => fg(Color::Red),
        Cell::Counts {
            missing: 1..,
            so_far: false,
            ..
        } => fg(Color::Yellow),
        Cell::Counts { so_far: true, .. } => Style::new(),
        Cell::Counts { .. } => fg(Color::Green),
        Cell::LaterToday(_)
        | Cell::NotScheduled
        | Cell::Next(_)
        | Cell::NotLoaded
        | Cell::ZoneLoading
        | Cell::ZoneUnknown => theme::SECONDARY,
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

fn legend_line(width: usize) -> Line<'static> {
    let long: [(&str, Color, &str); 6] = [
        ("✓", Color::Green, " ran on time  "),
        ("◷", Color::Yellow, " started late  "),
        ("✗", Color::Red, " failed  "),
        ("○", Color::Yellow, " some runs missing  "),
        ("missed", Color::Red, " no run at all  "),
        ("░", theme::GRAY, " later today"),
    ];
    let short: [(&str, Color, &str); 6] = [
        ("✓", Color::Green, " on time  "),
        ("◷", Color::Yellow, " late  "),
        ("✗", Color::Red, " failed  "),
        ("○", Color::Yellow, " runs missing  "),
        ("missed", Color::Red, " no run  "),
        ("░", theme::GRAY, " later"),
    ];
    let len = |items: &[(&str, Color, &str); 6]| {
        1 + items
            .iter()
            .map(|(k, _, t)| k.chars().count() + t.chars().count())
            .sum::<usize>()
    };
    let items = if len(&long) <= width { long } else { short };
    let mut spans = vec![Span::styled(" ", theme::SECONDARY)];
    for (key, color, text) in items {
        spans.push(Span::styled(key, Style::new().fg(color)));
        spans.push(Span::styled(text, theme::SECONDARY));
    }
    Line::from(spans)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::DayCounts;
    use crate::config::Config;
    use crate::handlers::responses::apply;
    use crate::logic::zone::Tz;
    use crate::logic::zone::{date, instant};
    use crate::services::instance::{Response, ResponseBody};
    use crate::ui::testing::{render_to_buffer, render_to_string};
    use jiff::Timestamp;
    use jiff::civil::Date;

    fn at(d: u32, h: u32, m: u32) -> Timestamp {
        instant(2026, 11, d, h, m, 0)
    }

    fn day(d: u32) -> Date {
        date(2026, 11, d)
    }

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

    /// A scheduled run for the interval ending at `end` (like `2026-11-27T06:00:00Z`).
    fn run(dag_id: &str, end: &str, start: &str, state: &str) -> crate::airflow::types::DagRun {
        serde_json::from_value(serde_json::json!({
            "dag_id": dag_id, "dag_run_id": format!("{dag_id}-{end}"), "run_type": "scheduled",
            "state": state, "start_date": start, "data_interval_end": end,
        }))
        .unwrap()
    }

    /// A daily run on `d` at `hhmm` that started on time.
    fn daily(dag_id: &str, d: u32, hhmm: &str, state: &str) -> crate::airflow::types::DagRun {
        let t = format!("2026-11-{d:02}T{hhmm}:00Z");
        run(dag_id, &t, &t, state)
    }

    fn model() -> Model {
        let yaml = "instances:\n  - name: production\n    kind: airflow\n    url: http://a:1\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, Tz::UTC);
        m.now = at(28, 9, 10);
        m.ui.width = 120;
        let dags = vec![
            dag("coast_price_data_5_mins", cron("*/2 * * * *"), false),
            dag("sensors_forecast_ingestion", cron("0 */1 * * *"), false),
            dag("weather_historical_daily", cron("5 2 * * *"), false),
            dag("daily_dwh_raw_ingestion", cron("0 6 * * *"), false),
            dag(
                "internal_timescaledb_daily_backup_and_verify",
                cron("0 6 * * *"),
                false,
            ),
            dag("daily_dwh_transform_staging", cron("0 10 * * *"), false),
            dag("isle_price_plan", cron("0 8 1 * *"), false),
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
        crate::ui::testing::know_zones(&mut m, "UTC");
        let mut runs = Vec::new();
        for d in 22..=28 {
            if d != 27 {
                runs.push(daily("weather_historical_daily", d, "02:05", "success"));
            }
            if d != 24 {
                runs.push(daily(
                    "internal_timescaledb_daily_backup_and_verify",
                    d,
                    "06:00",
                    "success",
                ));
            }
            if d <= 27 {
                runs.push(daily(
                    "daily_dwh_raw_ingestion",
                    d,
                    "06:00",
                    if d == 26 { "failed" } else { "success" },
                ));
                runs.push(daily("daily_dwh_transform_staging", d, "10:00", "success"));
            }
        }
        runs.push(daily("daily_dwh_raw_ingestion", 28, "06:00", "failed"));
        runs.push(run(
            "weather_historical_daily",
            "2026-11-27T02:05:00Z",
            "2026-11-27T02:30:00Z",
            "success",
        ));
        let week = &mut m.instances[0].week;
        week.apply_runs(at(22, 0, 0), at(29, 0, 0), at(29, 0, 0), runs);
        for d in 22..=28 {
            let busy = DayCounts {
                total: if d == 28 { 276 } else { 720 },
                failed: if d == 27 { 2 } else { 0 },
            };
            week.apply_counts(
                "coast_price_data_5_mins".into(),
                Tz::UTC,
                day(d),
                busy,
                d < 28,
            );
            let hourly = DayCounts {
                total: if d == 25 {
                    21
                } else if d == 28 {
                    9
                } else {
                    24
                },
                failed: 0,
            };
            week.apply_counts(
                "sensors_forecast_ingestion".into(),
                Tz::UTC,
                day(d),
                hourly,
                d < 28,
            );
        }
        m.instances[0].last_refreshed = Some(m.now);
        m.nav.set_tab(crate::model::Tab::Schedule);
        m.nav.toggle_schedule_view();
        *m.nav.base_mut() = Screen::Week {
            end_day: day(28),
            back: 0,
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

    fn row<'a>(out: &'a str, name: &str) -> &'a str {
        out.lines()
            .find(|l| l.contains(name))
            .unwrap_or_else(|| panic!("{name} in\n{out}"))
    }

    #[test]
    fn schedule_sub_row_shows_today_week() {
        let m = model();
        let full = draw(&m, 120, 30);
        let lines: Vec<&str> = full.lines().collect();
        assert!(lines[4].starts_with("│ Today · Daily"), "{full}");
        let b = render_to_buffer(120, 30, |f| crate::ui::render(f, &m));
        assert!(!b[(2, 4)].modifier.contains(Modifier::REVERSED), "Today");
        assert!(b[(10, 4)].modifier.contains(Modifier::REVERSED), "Week");
    }

    #[test]
    fn week_snapshot() {
        insta::assert_snapshot!(draw(&model(), 120, 30));
    }

    #[test]
    fn the_header_names_the_tab_and_the_zone() {
        let out = body(&model(), 122, 30);
        assert_eq!(
            out.lines().next().unwrap(),
            " did every scheduled run happen, and on time?   UTC"
        );
        let narrow = body(&model(), 52, 30);
        assert_eq!(narrow.lines().next().unwrap(), " UTC");
        let full = draw(&model(), 122, 30);
        assert!(
            full.lines()
                .nth(3)
                .unwrap()
                .starts_with("┌ Schedule · Daily "),
            "{full}"
        );
    }

    #[test]
    fn a_wide_screen_shows_up_to_four_weeks_of_days() {
        let mut m = model();
        m.ui.box_width = 300;
        let out = body(&m, 302, 30);
        let labels = out.lines().nth(2).unwrap();
        assert!(
            labels.contains("Fri 6") && labels.contains("Sat 28"),
            "{labels}"
        );
        assert!(!labels.contains("Thu 5"), "{labels}");
        assert!(labels.find("Fri 6").unwrap() < labels.find("Sat 28").unwrap());
    }

    #[test]
    fn the_columns_are_the_seven_days_with_today_on_the_right() {
        let out = body(&model(), 122, 30);
        let labels = out.lines().nth(2).unwrap();
        for d in [
            "Sun 22", "Mon 23", "Tue 24", "Wed 25", "Thu 26", "Fri 27", "Sat 28",
        ] {
            assert!(labels.contains(d), "{labels}");
        }
        assert!(labels.find("Sun 22").unwrap() < labels.find("Sat 28").unwrap());
        assert!(out.lines().nth(3).unwrap().contains("──────────"));
    }

    #[test]
    fn cells_read_like_the_mockup() {
        let out = body(&model(), 122, 30);
        let busy = row(&out, "coast_price_data");
        assert!(busy.contains("720 ✓"), "{busy}");
        assert!(busy.contains("718 ✗2") || busy.contains("720 ✗2"), "{busy}");
        assert!(busy.trim_end().ends_with("276 so far"), "{busy}");
        let hourly = row(&out, "sensors_forecast");
        assert!(hourly.contains("21 ○3"), "{hourly}");
        assert!(hourly.trim_end().ends_with("9 so far"), "{hourly}");
        let raw = row(&out, "daily_dwh_raw");
        assert!(raw.contains("06:00 ✗"), "{raw}");
        assert!(raw.contains("06:00 ✓"), "{raw}");
        let ign = row(&out, "internal_timescaledb_daily");
        assert!(ign.contains("missed"), "{ign}");
        let weather = row(&out, "weather_historical");
        assert!(weather.contains("02:30 ◷"), "{weather}");
        let later = row(&out, "daily_dwh_transform");
        assert!(later.trim_end().ends_with("10:00 ░"), "{later}");
        let monthly = row(&out, "isle_price_plan");
        assert!(monthly.trim_end().ends_with("next Dec 1"), "{monthly}");
        assert!(monthly.contains('·'), "{monthly}");
    }

    #[test]
    fn rows_are_frequent_first_then_by_time_then_the_rest() {
        let out = body(&model(), 122, 30);
        let names: Vec<&str> = out
            .lines()
            .skip(4)
            .take(9)
            .filter_map(|l| l.split_whitespace().next())
            .collect();
        assert_eq!(
            names,
            [
                "coast_price_data_5_mins",
                "sensors_forecast_ingestion",
                "weather_historical_daily",
                "daily_dwh_raw_ingestion",
                "internal_timescaledb_daily_back…",
                "isle_price_plan",
                "daily_dwh_transform_staging",
                "manual_only",
                "weather_sync_forecast_paused",
            ]
        );
    }

    #[test]
    fn failing_names_are_red_and_paused_ones_dim() {
        let m = model();
        let buf = render_to_buffer(120, 30, |f| crate::ui::render(f, &m));
        let line_of = |name: &str| {
            (0..30)
                .find(|y| {
                    (0..120)
                        .map(|x| buf[(x, *y)].symbol())
                        .collect::<String>()
                        .contains(name)
                })
                .unwrap()
        };
        // A failed day, a missed day and a day with failed runs
        assert_eq!(buf[(2, line_of("daily_dwh_raw"))].fg, Color::Red);
        assert_eq!(buf[(2, line_of("internal_timescaledb"))].fg, Color::Red);
        assert_eq!(buf[(2, line_of("coast_price_data"))].fg, Color::Red);
        assert_ne!(buf[(2, line_of("sensors_forecast"))].fg, Color::Red);
        let y = line_of("weather_sync");
        assert_eq!(buf[(2, y)].fg, Color::Reset);
        let row: Vec<_> = (1..120 - 1)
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
    fn the_cursor_cell_is_highlighted() {
        let mut m = model();
        let buf = render_to_buffer(122, 30, |f| crate::ui::render(f, &m));
        // Row 0, the last day: border + name column 32 + schedule 7 + the first six days
        let x = (1 + 1 + 32 + 1 + 7 + 1 + 6 * 11) as u16;
        assert!(buf[(x, 9)].modifier.contains(Modifier::REVERSED));
        assert!(!buf[(x - 11, 9)].modifier.contains(Modifier::REVERSED));
        assert!(buf[(2, 9)].modifier.contains(Modifier::REVERSED));
        if let Screen::Week { back, .. } = m.nav.base_mut() {
            *back = 6;
        }
        let buf = render_to_buffer(122, 30, |f| crate::ui::render(f, &m));
        assert!(
            buf[(1 + 1 + 32 + 1 + 7 + 1, 9)]
                .modifier
                .contains(Modifier::REVERSED)
        );
    }

    #[test]
    fn the_legend_and_key_hints_match_the_mockup() {
        let out = body(&model(), 122, 30);
        assert_eq!(
            out.lines().last().unwrap(),
            " ✓ ran on time  ◷ started late  ✗ failed  ○ some runs missing  missed no run at all  ░ later today"
        );
        let full = draw(&model(), 122, 30);
        assert_eq!(
            crate::ui::testing::keys_box_rows(&full).join("  "),
            "←→ day  W web UI  ↑↓ row  t today  Tab timeline  ⏎ open  Esc back  │  1-4 tabs  i instance  I instances  z time zone  ? help  q quit"
        );
    }

    #[test]
    fn a_narrow_terminal_keeps_every_column_the_legend_and_the_keys() {
        let screen = draw(&model(), 80, 24);
        for line in screen.lines() {
            assert!(line.chars().count() <= 80, "{line}");
        }
        let out = body(&model(), 80, 24);
        let busy = row(&out, "coast_price");
        assert!(
            busy.contains("720 ✓") && busy.trim_end().ends_with("276+"),
            "{busy}"
        );
        let ign = row(&out, "internal_ti");
        assert!(ign.contains('…') && ign.contains("06:00 ✓"), "{ign}");
        let monthly = row(&out, "isle_price");
        assert!(monthly.trim_end().ends_with("Dec 1"), "{monthly}");
        let lines: Vec<&str> = screen.lines().collect();
        assert!(
            lines[lines.len() - 5].contains("░ later"),
            "{}",
            lines[lines.len() - 5]
        );
        assert!(lines[lines.len() - 2].contains("? help"));
        assert!(out.contains("Sun 22") && out.contains("Sat 28"), "{out}");
    }

    #[test]
    fn a_dag_with_no_known_zone_is_marked_everywhere_and_explained() {
        let mut m = model();
        m.instances[0].details.remove("daily_dwh_raw_ingestion");
        let out = body(&m, 122, 30);
        let raw = row(&out, "daily_dwh_raw");
        assert!(raw.contains("06:00~"), "{raw}");
        assert_eq!(raw.matches('~').count(), 8, "{raw}");
        assert!(!raw.contains("06:00 ✗"), "{raw}");
        assert!(
            out.contains("~ time zone loading · ? time zone not known"),
            "{out}"
        );
        // The frequent DAGs need no zone
        assert!(!row(&out, "coast_price").contains('~'));
        assert!(!body(&model(), 122, 30).contains("time zone loading"));
    }

    #[test]
    fn nothing_is_judged_before_the_runs_arrive() {
        let mut m = model();
        m.instances[0].week.covered.clear();
        let out = body(&m, 122, 30);
        assert!(out.contains("loading…"), "{out}");
        assert!(
            !row(&out, "internal_timescaledb").contains("missed"),
            "{out}"
        );
        assert!(row(&out, "daily_dwh_raw").contains('…'));
    }

    #[test]
    fn manual_dags_show_their_runs_and_no_expectations() {
        let mut m = model();
        let runs = &mut m.instances[0].week.runs;
        let manual = |id: &str, t: &str, state: &str| {
            let mut r = run("manual_only", t, t, state);
            r.dag_run_id = id.into();
            r.run_type = "manual".into();
            r
        };
        runs.insert(
            "manual_only".into(),
            vec![
                manual("a", "2026-11-24T08:15:00Z", "success"),
                manual("b", "2026-11-25T08:15:00Z", "failed"),
                manual("c", "2026-11-26T08:15:00Z", "success"),
                manual("d", "2026-11-26T09:15:00Z", "failed"),
            ],
        );
        let out = body(&m, 122, 30);
        let r = row(&out, "manual_only");
        assert!(
            r.contains("08:15 ✓") && r.contains("08:15 ✗") && r.contains("2 ✗1"),
            "{r}"
        );
        assert!(r.contains('·') && !r.contains("missed"), "{r}");
    }
    #[test]
    fn no_text_is_dark_gray() {
        let b = render_to_buffer(120, 30, |f| crate::ui::render(f, &model()));
        crate::ui::testing::assert_no_dark_gray_text(&b, "week");
    }
}
