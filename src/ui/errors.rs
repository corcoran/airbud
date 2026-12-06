//! The errors page: the errors since airbud started, newest first.

use ratatui::{
    Frame,
    layout::Rect,
    style::{Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Clear, Paragraph},
};

use crate::logic::format::cut;
use crate::model::Model;
use crate::model::errors::ErrorEntry;
use crate::ui::dialogs::frame;
use crate::ui::theme;

/// The marker column: `• ` or two spaces.
const MARK: usize = 2;
/// `HH:MM:SS` and two spaces.
const TIME: usize = 10;
const GAP: usize = 2;
/// The instance column is never wider than this, or than a quarter of the
/// page. A longer name is cut.
const INSTANCE_MAX: usize = 32;

/// The page, filling `area` (the inside of the main box). It scrolls when it is taller than the room.
pub fn render(f: &mut Frame, area: Rect, model: &Model) {
    let rect = Block::bordered().inner(area);
    let entries = model.errors.entries();
    let room = usize::from(rect.height.saturating_sub(3));
    let scroll = model
        .ui
        .errors_scroll
        .get()
        .min(entries.len().saturating_sub(room));
    model.ui.errors_scroll.set(scroll);
    let hint = if entries.len() > room {
        " ↑↓ scroll  Esc closes "
    } else {
        " Esc closes "
    };
    let block = frame("Errors", hint);
    let inner = block.inner(rect);
    f.render_widget(Clear, rect);
    f.render_widget(block, rect);
    if inner.height == 0 {
        return;
    }
    if entries.is_empty() {
        f.render_widget(
            Paragraph::new(Line::styled(
                "No errors since airbud started.",
                theme::SECONDARY,
            )),
            inner,
        );
        return;
    }

    let width = usize::from(inner.width);
    let instance_w = entries
        .iter()
        .filter_map(|e| model.instances.get(e.instance))
        .map(|i| i.name.chars().count())
        .max()
        .unwrap_or(0)
        .clamp(
            "instance".len(),
            INSTANCE_MAX.min(width / 4).max("instance".len()),
        );
    let fixed = MARK + TIME + instance_w + GAP;
    let rest = width.saturating_sub(fixed + GAP);
    let widest_what = entries
        .iter()
        .map(|e| e.what.text.chars().count())
        .max()
        .unwrap_or(0)
        .max("request".len());
    let widest_why = entries.iter().map(why_width).max().unwrap_or(0);
    let what_w = widest_what.min(rest.saturating_sub(widest_why).max(rest / 2));
    let why_w = rest.saturating_sub(what_w);

    let header = format!(
        "{:MARK$}{:<TIME$}{:<instance_w$}{:GAP$}{:<what_w$}{:GAP$}why",
        "", "when", "instance", "", "request", ""
    );
    f.render_widget(
        Paragraph::new(Line::styled(cut(&header, width), theme::SECONDARY)),
        Rect { height: 1, ..inner },
    );
    let body = Rect {
        y: inner.y + 1,
        height: inner.height - 1,
        ..inner
    };
    let lines: Vec<Line> = entries
        .iter()
        .skip(scroll)
        .take(usize::from(body.height))
        .map(|e| row(model, e, instance_w, what_w, why_w))
        .collect();
    f.render_widget(Paragraph::new(lines), body);
}

fn why_width(e: &ErrorEntry) -> usize {
    e.why.chars().count() + count_text(e).chars().count()
}

fn count_text(e: &ErrorEntry) -> String {
    if e.count > 1 {
        format!(" ×{}", e.count)
    } else {
        String::new()
    }
}

fn row(
    model: &Model,
    e: &ErrorEntry,
    instance_w: usize,
    what_w: usize,
    why_w: usize,
) -> Line<'static> {
    let instance = model.instances.get(e.instance);
    let instance_style = if instance.is_some_and(|i| i.production) {
        theme::PRODUCTION
    } else {
        Style::default()
    };
    let mark = if e.seen {
        Span::raw("  ")
    } else {
        Span::styled("• ", theme::FOCUS)
    };
    let time = e.at.with_timezone(&model.tz).format("%H:%M:%S");
    let name = instance.map_or("", |i| i.name.as_str());

    let what = cut(&e.what.text, what_w);
    let mut spans = vec![
        mark,
        Span::styled(format!("{time}  "), theme::SECONDARY),
        Span::styled(
            format!("{:<instance_w$}", cut(name, instance_w)),
            instance_style,
        ),
        Span::raw("  "),
    ];
    spans.extend(what_spans(&what, e.what.dag_id.as_deref()));
    let pad = what_w.saturating_sub(what.chars().count()) + GAP;
    spans.push(Span::raw(" ".repeat(pad)));

    let suffix = count_text(e);
    let why_style = if e.transient {
        theme::WARNING
    } else {
        theme::TOAST_ERROR
    };
    let suffix_w = suffix.chars().count();
    let mut why = e.why.chars();
    let why: String = why
        .next()
        .map(|c| c.to_uppercase().chain(why).collect())
        .unwrap_or_default();
    spans.push(Span::styled(
        cut(&why, why_w.saturating_sub(suffix_w)),
        why_style,
    ));
    if suffix_w <= why_w {
        spans.push(Span::styled(suffix, theme::WARNING));
    }
    Line::from(spans)
}

/// `text` with the DAG id in bold where it starts or ends the text, when the
/// cut left it whole.
fn what_spans(text: &str, dag_id: Option<&str>) -> Vec<Span<'static>> {
    let bold = |id: &str| {
        Span::styled(
            id.to_string(),
            Style::default().add_modifier(Modifier::BOLD),
        )
    };
    let Some(id) = dag_id else {
        return vec![Span::raw(text.to_string())];
    };
    if let Some(after) = text.strip_prefix(id) {
        return vec![bold(id), Span::raw(after.to_string())];
    }
    if let Some(before) = text.strip_suffix(id) {
        return vec![Span::raw(before.to_string()), bold(id)];
    }
    vec![Span::raw(text.to_string())]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::logic::errors::What;
    use crate::ui::testing::{render_to_buffer, render_to_string};
    use crate::ui::theme;
    use chrono::{TimeZone, Utc};
    use ratatui::style::Color;

    fn model() -> Model {
        let yaml = "instances:\n  - name: dev\n    kind: airflow\n    url: http://127.0.0.1:18080\n    username: u\n    password: p\n  - name: prod\n    kind: airflow\n    url: http://127.0.0.1:18081\n    username: u\n    password: p\n    production: true\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, chrono_tz::Tz::UTC);
        m.now = Utc.with_ymd_and_hms(2026, 11, 30, 10, 42, 7).unwrap();
        m
    }

    fn what(text: &str, dag_id: Option<&str>) -> What {
        What {
            text: text.to_string(),
            dag_id: dag_id.map(str::to_string),
        }
    }

    fn at(secs: u32) -> chrono::DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 11, 30, 10, 0, secs).unwrap()
    }

    fn cell(
        buffer: &ratatui::buffer::Buffer,
        needle: &str,
    ) -> (ratatui::style::Style, usize, usize) {
        for y in 0..buffer.area.height {
            let row: String = (0..buffer.area.width)
                .map(|x| buffer[(x, y)].symbol())
                .collect();
            if let Some(byte) = row.find(needle) {
                let x = row[..byte].chars().count();
                return (buffer[(x as u16, y)].style(), x, y as usize);
            }
        }
        panic!("{needle:?} not on screen");
    }

    #[test]
    fn the_page_lists_errors_newest_first_with_their_colors() {
        let mut m = model();
        m.errors.record(
            at(1),
            0,
            what("DAG list query", None),
            "HTTP 500".into(),
            false,
        );
        m.errors.mark_seen();
        for secs in [2, 3, 4] {
            m.errors.record(
                at(secs),
                1,
                what("reports_ingest runs query", Some("reports_ingest")),
                "timed out after 30 s".into(),
                true,
            );
        }
        let buffer = render_to_buffer(100, 12, |f| render(f, f.area(), &m));
        let out = render_to_string(100, 12, |f| render(f, f.area(), &m));
        assert!(out.contains("Errors"), "{out}");
        let (header, _, header_row) = cell(&buffer, "instance");
        assert_eq!(header.fg, theme::SECONDARY.fg, "{out}");
        let (_, _, newest) = cell(&buffer, "reports_ingest");
        let (_, _, older) = cell(&buffer, "DAG list query");
        assert!(header_row < newest && newest < older, "{out}");

        let (time, ..) = cell(&buffer, "10:00:04");
        assert_eq!(time.fg, theme::SECONDARY.fg, "{out}");
        let (prod, ..) = cell(&buffer, "prod ");
        assert_eq!(prod.fg, Some(Color::Red), "{out}");
        let (dev, ..) = cell(&buffer, "dev ");
        assert_ne!(dev.fg, Some(Color::Red), "{out}");
        let (id, ..) = cell(&buffer, "reports_ingest");
        assert!(id.add_modifier.contains(Modifier::BOLD), "{out}");
        let (plain, ..) = cell(&buffer, "runs query");
        assert!(!plain.add_modifier.contains(Modifier::BOLD), "{out}");
        let (timeout, ..) = cell(&buffer, "Timed out");
        assert_eq!(timeout.fg, Some(Color::Yellow), "{out}");
        let (http, ..) = cell(&buffer, "HTTP 500");
        assert_eq!(http.fg, theme::TOAST_ERROR.fg, "{out}");
        let (times, ..) = cell(&buffer, "×3");
        assert_eq!(times.fg, Some(Color::Yellow), "{out}");

        let (dot, x, y) = cell(&buffer, "•");
        assert_eq!(dot.fg, Some(Color::Cyan), "{out}");
        assert_eq!(y, newest, "{out}");
        assert!(x < 4, "{out}");
        assert_eq!(
            out.matches('•').count(),
            1,
            "only the unseen entry has a dot\n{out}"
        );
    }

    #[test]
    fn a_long_line_is_cut_with_an_ellipsis() {
        let mut m = model();
        m.errors.record(
            at(1),
            0,
            what(&"the runs of a_very_long_name ".repeat(6), None),
            "HTTP 500".into(),
            false,
        );
        let out = render_to_string(60, 8, |f| render(f, f.area(), &m));
        assert!(out.contains('…'), "{out}");
        assert!(out.lines().all(|l| l.chars().count() <= 60), "{out}");
    }

    const LONG: &str = "analytics_platform_eu_west_1_stage";

    fn with_long_instance() -> Model {
        let yaml = format!(
            "instances:\n  - name: dev\n    kind: airflow\n    url: http://127.0.0.1:18080\n    username: u\n    password: p\n  - name: {LONG}\n    kind: airflow\n    url: http://127.0.0.1:18081\n    username: u\n    password: p\n"
        );
        let config = Config::from_yaml(&yaml, &|_| None).unwrap();
        Model::from_config(&config, chrono_tz::Tz::UTC)
    }

    #[test]
    fn a_long_instance_name_is_cut_so_what_and_why_stay_readable_at_80_columns() {
        assert_eq!(LONG.chars().count(), 34);
        let mut m = with_long_instance();
        m.errors.record(
            at(1),
            1,
            what("reports_ingest runs query", Some("reports_ingest")),
            "HTTP 500".into(),
            false,
        );
        let buffer = render_to_buffer(80, 8, |f| render(f, f.area(), &m));
        let out = render_to_string(80, 8, |f| render(f, f.area(), &m));
        let line = out.lines().find(|l| l.contains("runs query")).unwrap();
        assert!(line.contains("reports_ingest runs query"), "{out}");
        assert!(line.contains("HTTP 500"), "{out}");
        // A quarter of the 76 columns inside the page
        let kept: String = LONG.chars().take(18).collect();
        assert!(
            line.contains(&format!("{kept}…  reports_ingest runs")),
            "{out}"
        );
        let (id, ..) = cell(&buffer, "reports_ingest");
        assert!(id.add_modifier.contains(Modifier::BOLD), "{out}");
    }

    #[test]
    fn the_instance_column_fits_the_instances_with_errors() {
        let mut m = with_long_instance();
        m.errors
            .record(at(1), 0, what("Today", None), "HTTP 500".into(), false);
        let out = render_to_string(80, 8, |f| render(f, f.area(), &m));
        assert!(out.contains("when      instance  request"), "{out}");
    }

    #[test]
    fn a_wide_page_shows_an_instance_name_of_up_to_32_columns_in_full() {
        let name = "staging-electivire-airflow";
        let yaml = format!(
            "instances:\n  - name: {name}\n    kind: airflow\n    url: http://127.0.0.1:18080\n    username: u\n    password: p\n"
        );
        let config = Config::from_yaml(&yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, chrono_tz::Tz::UTC);
        m.errors.record(
            at(1),
            0,
            what("DAG list query", None),
            "HTTP 500".into(),
            false,
        );
        let out = render_to_string(120, 8, |f| render(f, f.area(), &m));
        assert!(out.contains(&format!("{name}  DAG list query")), "{out}");

        let mut m = with_long_instance();
        m.errors.record(
            at(1),
            1,
            what("DAG list query", None),
            "HTTP 500".into(),
            false,
        );
        let out = render_to_string(160, 8, |f| render(f, f.area(), &m));
        let kept: String = LONG.chars().take(31).collect();
        assert!(out.contains(&format!("{kept}…  DAG list query")), "{out}");
    }

    #[test]
    fn the_dag_id_is_bold_where_it_ends_the_line() {
        let mut m = model();
        m.errors.record(
            at(1),
            0,
            what("the runs of run", Some("run")),
            "HTTP 500".into(),
            false,
        );
        let buffer = render_to_buffer(80, 8, |f| render(f, f.area(), &m));
        let (runs, ..) = cell(&buffer, "runs");
        assert!(!runs.add_modifier.contains(Modifier::BOLD));
        let (_, x, y) = cell(&buffer, "of run");
        let id = buffer[(x as u16 + 3, y as u16)].style();
        assert!(id.add_modifier.contains(Modifier::BOLD));
        let cut = what_spans("the log of try 1 of etl in e…", Some("etl"));
        assert_eq!(cut.len(), 1, "a cut line bolds nothing: {cut:?}");
    }

    #[test]
    fn the_dag_id_is_bold_where_it_starts_the_line() {
        let spans = what_spans("weather.load try 1 log query", Some("weather"));
        assert_eq!(spans[0].content, "weather");
        assert!(spans[0].style.add_modifier.contains(Modifier::BOLD));
        assert_eq!(spans[1].content, ".load try 1 log query");
        assert!(!spans[1].style.add_modifier.contains(Modifier::BOLD));
    }

    #[test]
    fn the_why_starts_with_a_capital() {
        let mut m = model();
        m.errors.record(
            at(1),
            0,
            what("DAG list query", None),
            "timed out after 30 s".into(),
            true,
        );
        let out = render_to_string(100, 8, |f| render(f, f.area(), &m));
        assert!(out.contains("Timed out after 30 s"), "{out}");
    }

    #[test]
    fn an_empty_page_says_so() {
        let m = model();
        let buffer = render_to_buffer(80, 8, |f| render(f, f.area(), &m));
        let out = render_to_string(80, 8, |f| render(f, f.area(), &m));
        assert!(out.contains("Errors"), "{out}");
        assert!(out.contains("No errors since airbud started."), "{out}");
        let (style, ..) = cell(&buffer, "No errors");
        assert_eq!(style.fg, theme::SECONDARY.fg);
    }
}
