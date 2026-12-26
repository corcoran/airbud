//! The frame every screen shares: a top box, a main box and a keys box.

use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
    style::Modifier,
    text::{Line, Span},
    widgets::{Block, Paragraph},
};

use crate::logic::format::{short_duration, zone_label};
use crate::model::{Model, Screen, Tab};
use crate::ui::{
    code_view, connections, dag_details, dag_list, legend, log_view, startup, theme, variables,
};

/// Below this width the tab line shows only the numbers. It also does when the
/// full labels and the instance name don't fit side by side.
const NARROW: u16 = 60;

/// The top box (3 rows, 4 with a banner), the main box and the keys box
/// (`key_rows` plus its borders).
pub fn split(area: Rect, banner: bool, key_rows: u16) -> (Rect, Rect, Rect) {
    let [top, main, keys] = Layout::vertical([
        Constraint::Length(3 + u16::from(banner)),
        Constraint::Min(0),
        Constraint::Length(key_rows + 2),
    ])
    .areas(area);
    (top, main, keys)
}

fn border(focused: bool) -> ratatui::style::Style {
    if focused { theme::FOCUS } else { theme::BORDER }
}

/// A box with all four borders and ` {title} ` in the top one.
pub fn main_block(title: &str, focused: bool) -> Block<'static> {
    main_block_line(Line::raw(title.to_string()), focused)
}

fn main_block_line(title: Line<'static>, focused: bool) -> Block<'static> {
    Block::bordered()
        .border_style(border(focused))
        .title(padded(title))
}

/// `area` without a column on each side, so text doesn't touch the box.
pub fn pad(area: Rect) -> Rect {
    Rect {
        x: area.x + 1.min(area.width),
        width: area.width.saturating_sub(2),
        ..area
    }
}

fn padded(line: Line<'static>) -> Line<'static> {
    let mut spans = vec![Span::raw(" ")];
    spans.extend(line.spans);
    spans.push(Span::raw(" "));
    Line::from(spans)
}

fn width_of(spans: &[Span]) -> usize {
    spans.iter().map(|s| s.content.chars().count()).sum()
}

/// Cuts the spans to `width` columns and ends with `…` where text was lost.
pub fn fit_spans(spans: Vec<Span<'static>>, width: usize) -> Line<'static> {
    if width_of(&spans) <= width {
        return Line::from(spans);
    }
    let mut room = width.saturating_sub(1);
    let mut out = Vec::new();
    for span in spans {
        let len = span.content.chars().count();
        if len <= room {
            room -= len;
            out.push(span);
            continue;
        }
        let kept: String = span.content.chars().take(room).collect();
        out.push(Span::styled(kept, span.style));
        break;
    }
    out.push(Span::styled("…", theme::SECONDARY));
    Line::from(out)
}

pub fn render_top(f: &mut Frame, area: Rect, model: &Model) {
    let block = Block::bordered()
        .border_style(theme::BORDER)
        .title(" airbud ");
    let inner = block.inner(area);
    f.render_widget(block, area);
    let inner = Rect {
        x: inner.x + 1.min(inner.width),
        width: inner.width.saturating_sub(2),
        ..inner
    };
    if inner.height == 0 {
        return;
    }
    let row = Rect { height: 1, ..inner };
    let name_width = width_of(&right_spans(model, 0));
    let full = tab_spans(model, false);
    let left = if area.width < NARROW || width_of(&full) + 2 + name_width > usize::from(row.width) {
        tab_spans(model, true)
    } else {
        full
    };
    let room = usize::from(row.width).saturating_sub(width_of(&left) + 2);
    let right = if room == 0 {
        Line::default()
    } else {
        fit_spans(right_spans(model, room), room)
    };
    f.render_widget(Paragraph::new(Line::from(left)), row);
    let right_width = (width_of(&right.spans) as u16).min(row.width);
    f.render_widget(
        Paragraph::new(right),
        Rect {
            x: row.x + row.width - right_width,
            width: right_width,
            ..row
        },
    );
    if inner.height > 1
        && let Some(text) = model.selected_instance().and_then(|i| i.banner.as_deref())
    {
        let banner = Rect {
            y: inner.y + 1,
            height: 1,
            ..inner
        };
        f.render_widget(
            Paragraph::new(fit_spans(
                vec![Span::styled(text.to_string(), theme::WARNING)],
                usize::from(banner.width),
            )),
            banner,
        );
    }
}

fn tab_spans(model: &Model, narrow: bool) -> Vec<Span<'static>> {
    let mut spans = Vec::new();
    for (at, tab) in Tab::ALL.into_iter().enumerate() {
        if at > 0 {
            spans.push(Span::raw(if narrow { " " } else { "   " }));
        }
        let text = if narrow {
            format!("{}", at + 1)
        } else {
            format!("{} {}", at + 1, tab.label())
        };
        let style = if tab == model.nav.tab() {
            theme::SELECTED
        } else {
            Default::default()
        };
        spans.push(Span::styled(text, style));
    }
    spans
}

/// The selected instance with its access label, a mark for each other one with
/// a problem, the count of unseen errors, then the zone and the age. Parts are
/// dropped until the rest fits `room`: the label, the age, then the marks, then
/// the count, and the zone last.
fn right_spans(model: &Model, room: usize) -> Vec<Span<'static>> {
    let mut name = Vec::new();
    if let Some(instance) = model.selected_instance() {
        let style = if instance.production {
            theme::PRODUCTION
        } else {
            Default::default()
        };
        name.push(Span::styled(instance.name.clone(), style));
    }
    let label: Vec<Span<'static>> = model
        .selected_instance()
        .and_then(|i| crate::logic::banner::access_label(i.access))
        .map(|text| vec![Span::styled(format!(" · {text}"), theme::SECONDARY)])
        .unwrap_or_default();
    let mut marks = Vec::new();
    for (index, instance) in model.instances.iter().enumerate() {
        if index == model.selected || !instance.has_problem() {
            continue;
        }
        let dimmed = if instance.production {
            theme::PRODUCTION.add_modifier(Modifier::DIM)
        } else {
            theme::SECONDARY
        };
        marks.push(Span::styled(" ⚠ ", theme::WARNING));
        marks.push(Span::styled(instance.name.clone(), dimmed));
    }
    let zone = zone_label(model.tz, model.local_tz, model.now);
    let age = model
        .selected_instance()
        .and_then(|i| i.last_refreshed.map(|at| (i, at)))
        .map(|(instance, at)| {
            let secs = (model.now - at).as_secs().max(0);
            let word = if instance.cached { "cached" } else { "updated" };
            format!(" · {word} {} ago", short_duration(secs as f64))
        })
        .unwrap_or_default();
    let tail = |text: String| Span::styled(format!("   {text}"), theme::SECONDARY);
    let unseen = model.errors.unseen();
    let count = if unseen == 0 || *model.nav.current() == Screen::Errors {
        Vec::new()
    } else {
        let noun = if unseen == 1 { "error" } else { "errors" };
        vec![Span::styled(format!("   {unseen} {noun}"), theme::WARNING)]
    };
    let options: [Vec<Span<'static>>; 8] = [
        [
            name.clone(),
            label,
            marks.clone(),
            count.clone(),
            vec![tail(format!("{zone}{age}"))],
        ]
        .concat(),
        [
            name.clone(),
            marks.clone(),
            count.clone(),
            vec![tail(format!("{zone}{age}"))],
        ]
        .concat(),
        [
            name.clone(),
            marks.clone(),
            count.clone(),
            vec![tail(zone.clone())],
        ]
        .concat(),
        [name.clone(), count, vec![tail(zone.clone())]].concat(),
        [
            name.clone(),
            marks.clone(),
            vec![tail(format!("{zone}{age}"))],
        ]
        .concat(),
        [name.clone(), marks, vec![tail(zone.clone())]].concat(),
        [name.clone(), vec![tail(zone)]].concat(),
        name,
    ];
    options
        .iter()
        .find(|spans| width_of(spans) <= room)
        .unwrap_or(&options[7])
        .clone()
}

/// The keys box. The legend draws inside it.
pub fn render_keys(f: &mut Frame, area: Rect, model: &Model) {
    let block = Block::bordered()
        .border_style(theme::BORDER)
        .title(" Keys ");
    let inner = block.inner(area);
    f.render_widget(block, area);
    let inner = Rect {
        x: inner.x + 1.min(inner.width),
        width: inner.width.saturating_sub(2),
        ..inner
    };
    legend::render(f, inner, model);
}

/// Screens that draw their own two boxes in the main area instead of one main box.
fn draws_own_boxes(model: &Model) -> bool {
    !startup::visible(model)
        && matches!(
            model.nav.base(),
            Screen::DagDetails { .. } | Screen::Code { .. }
        )
}

/// Draws the main box around `area` and returns the room inside it. Screens
/// with two boxes get `area` back untouched.
pub fn render_main(f: &mut Frame, area: Rect, model: &Model) -> Rect {
    if draws_own_boxes(model) {
        return area;
    }
    let (left, right) = main_title(model);
    let keep = match model.nav.base() {
        Screen::TaskLog { .. } => Keep::Right,
        _ => Keep::Left,
    };
    render_box(f, area, left, right, true, keep)
}

/// Which title of a box gives way when both don't fit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Keep {
    /// The right title is dropped first.
    Left,
    /// The left title is cut first, down to `LEFT_MIN` columns.
    Right,
}

/// How far a left title is cut before a kept right title is dropped.
const LEFT_MIN: usize = 12;

/// A box around `area` with `left` cut to fit and `right` at the right of its
/// top edge. Returns the room inside.
pub fn render_box(
    f: &mut Frame,
    area: Rect,
    left: Line<'static>,
    right: Option<Line<'static>>,
    focused: bool,
    keep: Keep,
) -> Rect {
    let mut right = right.map(padded);
    let reserved =
        |right: &Option<Line<'static>>| right.as_ref().map_or(0, |r| width_of(&r.spans) + 1);
    let width = usize::from(area.width);
    let left_room = width.saturating_sub(4 + reserved(&right));
    let too_narrow = match keep {
        Keep::Left => width_of(&left.spans) > left_room,
        Keep::Right => left_room < width_of(&left.spans).min(LEFT_MIN),
    };
    if too_narrow {
        right = None;
    }
    let room = width.saturating_sub(4 + reserved(&right));
    let mut block = main_block_line(fit_spans(left.spans, room), focused);
    if let Some(right) = right {
        block = block.title_top(right.right_aligned());
    }
    let inner = block.inner(area);
    f.render_widget(block, area);
    inner
}

/// The `Today · Daily` row at the top of the schedule box, with the shown view
/// reversed. Returns the room under it.
pub fn render_schedule_tabs(f: &mut Frame, area: Rect, today: bool) -> Rect {
    if area.height == 0 {
        return area;
    }
    let tab = |text: &'static str, on: bool| {
        if on {
            Span::styled(text, theme::SELECTED)
        } else {
            Span::raw(text)
        }
    };
    let line = Line::from(vec![
        Span::raw(" "),
        tab("Today", today),
        Span::styled(" · ", theme::SECONDARY),
        tab("Daily", !today),
    ]);
    f.render_widget(Paragraph::new(line), Rect { height: 1, ..area });
    Rect {
        y: area.y + 1,
        height: area.height - 1,
        ..area
    }
}

/// The word in front of `▸` on a drilled-in screen: the tab it came from.
pub fn crumb(model: &Model) -> &'static str {
    model.nav.tab().label()
}

/// What the main box says about where you are, and an optional status at its right.
pub fn main_title(model: &Model) -> (Line<'static>, Option<Line<'static>>) {
    if startup::visible(model) {
        return (startup::title(model), None);
    }
    match model.nav.base() {
        Screen::DagDetails { dag_id, .. } => (dag_details::title(model, dag_id), None),
        Screen::TaskLog { key, try_number } => (
            log_view::title(model, key, *try_number),
            log_view::status_line(model, key),
        ),
        Screen::Code { dag_id, .. } => (code_view::title(model, dag_id), None),
        Screen::Today { .. } => (Line::raw("Schedule · Today"), None),
        Screen::Week { .. } => (Line::raw("Schedule · Daily"), None),
        Screen::Variables { .. } => variables::title(model),
        Screen::Connections { .. } => connections::title(model),
        _ => (dag_list::title(model), None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::logic::zone::instant;
    use crate::model::{InstanceStatus, Screen, Tab};
    use crate::ui::render::render;
    use crate::ui::testing::{render_to_buffer, render_to_string};
    use jiff::SignedDuration;
    use ratatui::style::{Color, Modifier};

    fn model() -> Model {
        let yaml = "instances:\n  - name: demo\n    kind: airflow\n    url: http://127.0.0.1:18080\n    username: u\n    password: p\n  - name: beta\n    kind: airflow\n    url: http://127.0.0.1:18081\n    username: u\n    password: p\n  - name: production\n    kind: mwaa\n    environment: p\n    region: eu-west-1\n    production: true\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, crate::logic::zone::Tz::UTC);
        m.now = instant(2026, 11, 28, 10, 42, 0);
        for i in &mut m.instances {
            i.status = InstanceStatus::Ok {
                dag_count: 0,
                version: "2.10.0".into(),
            };
            i.last_refreshed = Some(m.now - SignedDuration::from_secs(3));
        }
        m
    }

    fn top(m: &Model, width: u16) -> String {
        let banner = m.selected_instance().is_some_and(|i| i.banner.is_some());
        let height = if banner { 4 } else { 3 };
        render_to_string(width, height, |f| render_top(f, f.area(), m))
    }

    #[test]
    fn top_box_shows_tabs_instance_and_zone() {
        let m = model();
        let out = top(&m, 100);
        assert!(out.starts_with("┌ airbud "), "{out}");
        assert!(
            out.contains("1 DAGs   2 Schedule   3 Variables   4 Connections"),
            "{out}"
        );
        let line = out.lines().nth(1).unwrap();
        assert!(line.contains("demo"), "{out}");
        assert!(line.contains("UTC · updated 3s ago"), "{out}");
        assert!(line.starts_with("│ 1 DAGs"), "{out}");
    }

    fn fail(m: &mut Model, text: &str) {
        let what = crate::logic::errors::What {
            text: text.to_string(),
            dag_id: None,
        };
        m.errors.record(m.now, 0, what, "timed out".into(), true);
    }

    #[test]
    fn the_top_bar_counts_unseen_errors() {
        let mut m = model();
        assert!(!top(&m, 100).contains("error"));
        fail(&mut m, "Today");
        let out = top(&m, 100);
        let line = out.lines().nth(1).unwrap();
        assert!(line.contains("1 error   UTC"), "{out}");
        assert!(!line.contains("1 errors"), "{out}");
        fail(&mut m, "the DAG list");
        let out = top(&m, 100);
        assert!(
            out.lines().nth(1).unwrap().contains("2 errors   UTC"),
            "{out}"
        );
        let buffer = render_to_buffer(100, 3, |f| render_top(f, f.area(), &m));
        let row: String = (0..100).map(|x| buffer[(x, 1)].symbol()).collect();
        let at = row[..row.find("2 errors").unwrap()].chars().count() as u16;
        assert_eq!(buffer[(at, 1)].fg, Color::Yellow);

        m.nav.push(Screen::Errors);
        assert!(
            !top(&m, 100).contains("error"),
            "hidden while the page is open"
        );
        m.errors.mark_seen();
        m.nav.pop();
        assert!(!top(&m, 100).contains("error"), "cleared once seen");
    }

    #[test]
    fn the_count_shows_at_80_columns_for_a_loaded_instance() {
        let mut m = model();
        fail(&mut m, "Today");
        let out = top(&m, 80);
        let line = out.lines().nth(1).unwrap();
        assert!(line.contains("demo   1 error   UTC"), "{out}");
    }

    #[test]
    fn the_count_never_pushes_the_zone_off_at_80_columns() {
        let mut dropped = false;
        for len in 1..40 {
            let mut m = model();
            m.instances[0].name = "n".repeat(len);
            let without = top(&m, 80);
            fail(&mut m, "Today");
            fail(&mut m, "the DAG list");
            let with = top(&m, 80);
            let line = with.lines().nth(1).unwrap();
            if without.lines().nth(1).unwrap().contains("UTC") {
                assert!(line.contains("UTC"), "name of {len}\n{with}");
                dropped |= !line.contains("errors");
            }
            assert!(line.chars().count() <= 80, "{with}");
        }
        assert!(dropped, "some width must force the count out");
    }

    #[test]
    fn the_active_tab_is_reversed_and_the_instance_name_is_not() {
        let mut m = model();
        m.nav.set_tab(Tab::Schedule);
        let buffer = render_to_buffer(100, 3, |f| render_top(f, f.area(), &m));
        let row: String = (0..100).map(|x| buffer[(x, 1)].symbol()).collect();
        let at = |needle: &str| row[..row.find(needle).unwrap()].chars().count() as u16;
        assert!(
            buffer[(at("2 Schedule"), 1)]
                .modifier
                .contains(Modifier::REVERSED)
        );
        assert!(
            !buffer[(at("1 DAGs"), 1)]
                .modifier
                .contains(Modifier::REVERSED)
        );
        assert!(
            !buffer[(at("demo"), 1)]
                .modifier
                .contains(Modifier::REVERSED)
        );
    }

    #[test]
    fn production_name_is_red() {
        let mut m = model();
        m.selected = 2;
        let buffer = render_to_buffer(100, 3, |f| render_top(f, f.area(), &m));
        let row: String = (0..100).map(|x| buffer[(x, 1)].symbol()).collect();
        let x = row[..row.find("production").unwrap()].chars().count() as u16;
        assert_eq!(buffer[(x, 1)].fg, Color::Red);
        assert!(!buffer[(x, 1)].modifier.contains(Modifier::REVERSED));
    }

    #[test]
    fn the_top_bar_names_a_view_only_instance() {
        let mut m = model();
        m.instances[0].access = crate::model::Access::ViewOnlyRole;
        assert!(
            top(&m, 100).contains("demo · view only"),
            "{}",
            top(&m, 100)
        );
        m.instances[0].access = crate::model::Access::ReadOnlyConfig;
        assert!(
            top(&m, 100).contains("demo · read-only"),
            "{}",
            top(&m, 100)
        );
        m.instances[0].access = crate::model::Access::Writable;
        assert!(!top(&m, 100).contains("demo ·"), "{}", top(&m, 100));
    }

    #[test]
    fn a_narrow_top_bar_drops_the_label_before_the_name() {
        let mut m = model();
        m.instances[0].access = crate::model::Access::ViewOnlyRole;
        let fits = (40..200)
            .find(|w| top(&m, *w).contains("view only"))
            .expect("the label fits somewhere");
        let narrower = top(&m, fits - 1);
        assert!(narrower.contains("demo"), "{narrower}");
        assert!(!narrower.contains("view only"), "{narrower}");
    }

    #[test]
    fn other_instance_problem_is_marked() {
        let mut m = model();
        assert!(!top(&m, 100).contains('⚠'));
        m.instances[1].status = InstanceStatus::Failed("no".into());
        let out = top(&m, 100);
        assert!(out.contains("demo ⚠ beta"), "{out}");
        m.selected = 1;
        assert!(!top(&m, 100).contains('⚠'));
    }

    #[test]
    fn banner_goes_inside_the_top_box() {
        let mut m = model();
        m.instances[0].banner = Some("Couldn't refresh: can't reach Airflow.".into());
        let out = top(&m, 100);
        let line = out.lines().nth(2).unwrap();
        assert!(line.starts_with("│ Couldn't refresh"), "{out}");
        assert!(line.ends_with('│'), "{out}");
        assert!(out.lines().nth(3).unwrap().starts_with('└'), "{out}");
    }

    #[test]
    fn narrow_tab_line_shows_numbers_only() {
        let m = model();
        let out = top(&m, 50);
        let line = out.lines().nth(1).unwrap();
        assert!(line.contains("1 2 3 4"), "{out}");
        assert!(!line.contains("DAGs"), "{out}");
        assert!(line.contains("demo"), "{out}");
    }

    #[test]
    fn the_tab_line_never_runs_into_the_instance_name() {
        let mut m = model();
        m.instances[0].name = "production-eu".into();
        let out = top(&m, 62);
        let line = out.lines().nth(1).unwrap();
        assert!(line.starts_with("│ 1 2 3 4  "), "{line}");
        assert!(line.contains("  production-eu"), "{line}");
        for width in 14..=120 {
            let out = top(&m, width);
            let line = out.lines().nth(1).unwrap();
            let tabs_end = match line.find("4 Connections") {
                Some(at) => at + "4 Connections".len(),
                None => line.find('4').unwrap() + 1,
            };
            assert!(line[tabs_end..].starts_with("  "), "{width}: {line}");
        }
    }

    #[test]
    fn the_right_side_gives_way_when_the_line_is_short() {
        let m = model();
        for width in [20, 30, 40, 60, 70] {
            top(&m, width);
        }
    }

    #[test]
    fn split_sizes() {
        let area = Rect::new(0, 0, 100, 30);
        let (top, main, keys) = split(area, false, 1);
        assert_eq!((top.height, keys.height), (3, 3));
        assert_eq!(main.height, 24);
        assert_eq!(main.y, 3);
        assert_eq!(keys.y, 27);
        let (top, main, keys) = split(area, true, 2);
        assert_eq!((top.height, main.height, keys.height), (4, 22, 4));
    }

    #[test]
    fn main_block_borders_follow_focus() {
        let draw = |focused| {
            render_to_buffer(20, 3, |f| {
                f.render_widget(main_block("Hi", focused), f.area());
            })
        };
        let b = draw(true);
        assert_eq!(b[(0, 0)].fg, Color::Cyan);
        assert_eq!(b[(0, 2)].fg, Color::Cyan);
        let b = draw(false);
        assert_eq!(b[(0, 0)].fg, crate::ui::theme::GRAY);
        let out = render_to_string(20, 3, |f| f.render_widget(main_block("Hi", true), f.area()));
        assert!(out.starts_with("┌ Hi ──"), "{out}");
    }

    #[test]
    fn main_box_titles_per_screen() {
        let mut m = model();
        m.instances[0].dags.push(
            serde_json::from_value(serde_json::json!({
                "dag_id": "d1", "is_paused": false, "fileloc": "/x.py",
                "file_token": "t", "has_import_errors": true,
            }))
            .unwrap(),
        );
        let title = |m: &Model| {
            render_to_string(100, 24, |f| render(f, m))
                .lines()
                .nth(3)
                .unwrap()
                .to_string()
        };
        assert!(
            title(&m).starts_with("┌ DAGs · 1 · 1 failing "),
            "{}",
            title(&m)
        );
        m.instances[0].dags.clear();
        assert!(title(&m).starts_with("┌ DAGs ─"), "{}", title(&m));
        m.nav.set_tab(Tab::Schedule);
        assert!(
            title(&m).starts_with("┌ Schedule · Today ─"),
            "{}",
            title(&m)
        );
        m.nav.toggle_schedule_view();
        assert!(
            title(&m).starts_with("┌ Schedule · Daily ─"),
            "{}",
            title(&m)
        );
        m.nav.set_tab(Tab::Variables);
        assert!(title(&m).starts_with("┌ Variables"), "{}", title(&m));
        m.nav.set_tab(Tab::Connections);
        assert!(title(&m).starts_with("┌ Connections"), "{}", title(&m));
        m.nav.set_tab(Tab::Dags);
        m.open_details("d".into());
        assert!(title(&m).starts_with("┌ DAGs ▸ d"), "{}", title(&m));
        m.nav.push(Screen::Code {
            dag_id: "d".into(),
            scroll: 0,
            selected_import: None,
            focus_imports: false,
        });
        assert!(title(&m).starts_with("┌ DAGs ▸ d ▸ code"), "{}", title(&m));
        m.nav.pop();
        m.nav.push(Screen::TaskLog {
            key: crate::airflow::client::TiKey {
                dag_id: "d".into(),
                run_id: "r1".into(),
                task_id: "t1".into(),
                map_index: None,
            },
            try_number: 2,
        });
        let t = title(&m);
        assert!(t.starts_with("┌ DAGs ▸ d ▸ r1 ▸ t1 ▸ try 2"), "{t}");
    }

    #[test]
    fn a_long_title_is_cut_with_an_ellipsis() {
        let mut m = model();
        m.open_details("a_dag_with_a_very_long_name_that_will_not_fit_anywhere".into());
        let out = render_to_string(40, 20, |f| render(f, &m));
        let t = out.lines().nth(3).unwrap();
        assert!(t.ends_with("… ┐"), "{t}");
        assert_eq!(t.chars().count(), 40, "{t}");
    }

    const SCREENS: [&str; 8] = [
        "list", "today", "week", "vars", "conns", "details", "code", "log",
    ];

    fn screen(name: &str) -> Model {
        let mut m = model();
        match name {
            "today" => m.nav.set_tab(Tab::Schedule),
            "week" => {
                m.nav.set_tab(Tab::Schedule);
                m.nav.toggle_schedule_view();
            }
            "vars" => m.nav.set_tab(Tab::Variables),
            "conns" => m.nav.set_tab(Tab::Connections),
            "details" | "code" | "log" => m.open_details("d".into()),
            _ => {}
        }
        if name == "code" {
            m.nav.push(Screen::Code {
                dag_id: "d".into(),
                scroll: 0,
                selected_import: None,
                focus_imports: false,
            });
        }
        if name == "log" {
            m.nav.push(Screen::TaskLog {
                key: crate::airflow::client::TiKey {
                    dag_id: "d".into(),
                    run_id: "r1".into(),
                    task_id: "t1".into(),
                    map_index: None,
                },
                try_number: 1,
            });
        }
        m
    }

    #[test]
    fn frame_fits_every_screen_at_small_sizes() {
        for (w, h) in [(60, 20), (80, 24), (120, 30)] {
            for name in SCREENS {
                let m = screen(name);
                let out = render_to_string(w, h, |f| render(f, &m));
                let lines: Vec<&str> = out.lines().collect();
                let keys = usize::from(crate::ui::legend::key_rows(h)) + 2;
                let last = lines.last().unwrap();
                assert!(
                    last.starts_with('└') && last.ends_with('┘'),
                    "{name} {w}x{h}\n{out}"
                );
                assert!(
                    lines[lines.len() - keys].starts_with("┌ Keys"),
                    "{name} {w}x{h}\n{out}"
                );
                assert!(
                    crate::ui::testing::keys_box_rows(&out)
                        .join(" ")
                        .contains("? help"),
                    "{name} {w}x{h}\n{out}"
                );
                assert!(lines[0].starts_with("┌ airbud"), "{name} {w}x{h}\n{out}");
            }
        }
    }

    #[test]
    fn help_stays_between_the_top_and_keys_boxes() {
        let mut m = model();
        m.nav.push(Screen::Help);
        let out = render_to_string(80, 24, |f| render(f, &m));
        let lines: Vec<&str> = out.lines().collect();
        assert!(lines[0].starts_with("┌ airbud"), "{out}");
        assert!(lines[2].starts_with('└'), "{out}");
        assert!(lines[21].starts_with("┌ Keys"), "{out}");
        assert!(
            lines[22].contains("? help") || lines[22].contains("Esc"),
            "{out}"
        );
    }
}
