use ratatui::{
    Frame,
    buffer::Buffer,
    layout::Rect,
    style::{Color, Modifier},
};

use crate::model::{Dialog, Model, Screen};
use crate::ui::{
    code_view, connections, dag_details, dag_list, dialogs, errors, frame, legend, log_view,
    overlay, schedule_today, schedule_week, splash, startup, toast, variables,
};

pub fn render(f: &mut Frame, model: &Model) {
    let banner = model
        .selected_instance()
        .is_some_and(|i| i.banner.is_some());
    let (top, main, keys) = frame::split(f.area(), banner, legend::key_rows(f.area().height));
    frame::render_top(f, top, model);
    let body = frame::render_main(f, main, model);
    if startup::visible(model) {
        startup::render(f, body, model);
    } else {
        match model.nav.base() {
            Screen::DagDetails { .. } => dag_details::render(f, body, model),
            Screen::TaskLog { .. } => log_view::render(f, body, model),
            Screen::Code { .. } => code_view::render(f, body, model),
            Screen::Today { .. } => schedule_today::render(f, body, model),
            Screen::Week { .. } => schedule_week::render(f, body, model),
            Screen::Variables { .. } => variables::render(f, body, model),
            Screen::Connections { .. } => connections::render(f, body, model),
            _ => dag_list::render(f, body, model),
        }
    }
    frame::render_keys(f, keys, model);
    if model.ui.overlay.is_some() && !startup::visible(model) {
        overlay::render(f, main, model);
    }
    let modal =
        model.ui.dialog.is_some() || matches!(model.nav.current(), Screen::Help | Screen::Errors);
    if modal {
        fade(f.buffer_mut(), top.union(main));
    }
    if *model.nav.current() == Screen::Help {
        dialogs::render_help(f, main, model);
    }
    if *model.nav.current() == Screen::Errors {
        errors::render(f, main, model);
    }
    if let Some(dialog) = &model.ui.dialog {
        match dialog {
            Dialog::Instances { selected } => dialogs::render_instances(f, main, model, *selected),
            _ => dialogs::render_dialog(f, main, dialog),
        }
    }
    if let Some(warning) = model.quit_warning() {
        toast::render(f, f.area(), &crate::model::Toast::info(warning));
    } else if let Some(latest) = model.ui.toasts.last() {
        toast::render(f, f.area(), latest);
    } else if matches!(model.nav.current(), Screen::Today { .. })
        && model
            .selected_instance()
            .is_some_and(|i| i.today.reloading.is_some())
    {
        toast::render(f, f.area(), &crate::model::Toast::info("Loading runs…"));
    }
    splash::render(f, model);
}

/// Dims what is drawn in `area` and keeps its colors, so a box drawn over it stands out.
/// Dim only darkens text, so a bar or a colored background becomes dim text in that color.
fn fade(buffer: &mut Buffer, area: Rect) {
    for position in area.intersection(buffer.area).positions() {
        let cell = &mut buffer[position];
        if cell.bg != Color::Reset {
            cell.fg = cell.bg;
            cell.bg = Color::Reset;
        }
        cell.modifier.remove(Modifier::REVERSED);
        cell.modifier.insert(Modifier::DIM);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::model::Screen;
    use crate::ui::testing::{render_to_buffer, render_to_string};
    use crate::ui::theme;

    fn model(production_second: bool) -> Model {
        let yaml = format!(
            "instances:\n  - name: dev\n    kind: airflow\n    url: http://127.0.0.1:18080\n    username: u\n    password: p\n  - name: staging\n    kind: mwaa\n    environment: stg-env\n    region: eu-west-1\n    production: {production_second}\n  - name: production\n    kind: mwaa\n    environment: prod-env\n    region: eu-west-1\n    production: true\n"
        );
        let config = Config::from_yaml(&yaml, &|_| None).unwrap();
        Model::from_config(&config, chrono_tz::Tz::UTC)
    }

    #[test]
    fn startup_panel_lists_instances_in_config_order() {
        let m = model(false);
        let out = render_to_string(100, 20, |f| render(f, &m));
        insta::assert_snapshot!(out);
    }

    #[test]
    fn production_name_is_red() {
        let m = model(false);
        let buffer = render_to_buffer(100, 20, |f| render(f, &m));
        let (x, y) = find(&buffer, "production");
        assert_eq!(buffer[(x, y)].fg, Color::Red);
        let (x, y) = find(&buffer, "staging");
        assert_ne!(buffer[(x, y)].fg, Color::Red);
    }

    fn loaded(production_second: bool) -> Model {
        let mut m = model(production_second);
        m.instances[0].last_refreshed = Some(m.now);
        m
    }

    #[test]
    fn help_lists_this_screen_then_everywhere() {
        let mut m = loaded(false);
        m.open_details("daily".into());
        m.nav.push(Screen::Help);
        let out = render_to_string(100, 40, |f| render(f, &m));
        let at = |needle: &str| {
            out.find(needle)
                .unwrap_or_else(|| panic!("{needle:?}:\n{out}"))
        };
        assert!(at("On this screen") < at("L          open the log"));
        assert!(at("L          open the log") < at("Everywhere"));
        assert!(at("Everywhere") < at("W          open this page"));
        assert!(
            !out.contains("add or remove this DAG's local tags"),
            "{out}"
        );
        assert!(!out.contains("1-4"), "{out}");
    }

    #[test]
    fn help_says_why_the_write_keys_are_gone() {
        let note = "Your Airflow role can only view this instance.";
        let mut m = loaded(false);
        m.instances[0].access = crate::model::Access::ViewOnlyRole;
        m.nav.push(Screen::Help);
        let out = render_to_string(100, 40, |f| render(f, &m));
        let at = |needle: &str| {
            out.find(needle)
                .unwrap_or_else(|| panic!("{needle:?}:\n{out}"))
        };
        assert!(at(note) < at("On this screen"));

        let mut m = loaded(false);
        m.nav.push(Screen::Help);
        let out = render_to_string(100, 40, |f| render(f, &m));
        assert!(!out.contains(note), "{out}");
        assert!(!out.contains("read-only in your config"), "{out}");
    }

    #[test]
    fn the_list_help_names_the_list_keys_and_the_tabs() {
        let mut m = loaded(false);
        m.nav.push(Screen::Help);
        let out = render_to_string(100, 40, |f| render(f, &m));
        for text in [
            "On this screen",
            "T          add or remove this DAG's local tags (kept in tags.yaml",
            "Everywhere",
            "1-4",
        ] {
            assert!(out.contains(text), "{text}:\n{out}");
        }
        assert!(out.contains("┌ Help "), "{out}");
    }

    #[test]
    fn help_fits_80_by_24_and_scrolls() {
        let mut m = loaded(false);
        m.nav.push(Screen::Help);
        let out = render_to_string(80, 24, |f| render(f, &m));
        let lines: Vec<&str> = out.lines().collect();
        assert!(lines[1].starts_with("│ 1 DAGs"), "{out}");
        assert!(lines[21].starts_with("┌ Keys"), "{out}");
        assert!(lines[23].starts_with('└'), "{out}");
        // The main box's own borders stay whole around the help.
        assert!(
            lines[3].starts_with("┌ DAGs") && lines[3].ends_with('┐'),
            "{out}"
        );
        assert!(
            lines[20].starts_with('└') && lines[20].ends_with('┘'),
            "{out}"
        );
        assert!(
            out.contains("On this screen") && out.contains("↑↓ scroll"),
            "{out}"
        );
        m.ui.help_scroll.set(100);
        let out = render_to_string(80, 24, |f| render(f, &m));
        assert!(
            out.contains("Everywhere") && !out.contains("On this screen"),
            "{out}"
        );
        assert!(out.contains("q          quit"), "{out}");
        assert!(m.ui.help_scroll.get() < 100);
    }

    #[test]
    fn help_does_not_scroll_when_it_fits() {
        let mut m = loaded(false);
        m.nav.push(Screen::Help);
        let out = render_to_string(100, 60, |f| render(f, &m));
        assert!(!out.contains("↑↓ scroll"), "{out}");
        assert!(out.contains("Esc closes"), "{out}");
    }

    #[test]
    fn no_help_line_is_cut_at_80_columns() {
        let mut m = loaded(false);
        m.nav.push(Screen::Help);
        let out = render_to_string(80, 60, |f| render(f, &m));
        let rows: Vec<&str> = out
            .lines()
            .filter(|l| l.matches('│').count() == 4)
            .filter_map(|l| l.split('│').nth(2))
            .collect();
        assert!(rows.len() > 10, "{out}");
        for row in rows {
            assert!(row.ends_with(' '), "cut: {row}");
        }
    }

    #[test]
    fn a_long_help_sentence_wraps_under_its_description_at_80_columns() {
        let mut m = loaded(false);
        m.nav.push(Screen::Help);
        let out = render_to_string(80, 60, |f| render(f, &m));
        let inside: Vec<&str> = out.lines().filter_map(|l| l.split('│').nth(2)).collect();
        let at = inside
            .iter()
            .position(|l| l.starts_with("Y          "))
            .unwrap_or_else(|| panic!("{out}"));
        assert_eq!(
            inside[at].trim_end(),
            "Y          copy a summary of this DAG or broken file for an LLM:",
            "{out}"
        );
        assert_eq!(
            inside[at + 1].trim_end(),
            "           runs, failures, logs and links, no source files",
            "{out}"
        );
    }

    #[test]
    fn stale_banner_is_drawn_under_the_bar() {
        let mut m = model(false);
        m.instances[0].banner =
            Some("Couldn't refresh: can't reach Airflow. The data is from 10:42.".into());
        let out = render_to_string(100, 20, |f| render(f, &m));
        assert!(
            out.lines()
                .nth(2)
                .unwrap()
                .starts_with("│ Couldn't refresh: can't reach Airflow. The data is from 10:42."),
            "{out}"
        );
        m.selected = 1;
        let out = render_to_string(100, 20, |f| render(f, &m));
        assert!(!out.contains("Couldn't refresh"));
    }

    #[test]
    fn header_shows_utc_the_local_zones_short_name_or_the_zone_name() {
        use chrono::{TimeZone, Utc};
        let mut m = model(false);
        m.local_tz = chrono_tz::Tz::America__New_York;
        let first = |m: &Model| {
            render_to_string(100, 20, |f| render(f, m))
                .lines()
                .nth(1)
                .unwrap()
                .trim_end_matches('│')
                .trim_end()
                .to_string()
        };
        assert!(first(&m).ends_with("UTC"));
        m.tz = chrono_tz::Tz::America__New_York;
        m.now = Utc.with_ymd_and_hms(2026, 11, 30, 18, 0, 0).unwrap();
        assert!(first(&m).ends_with("   EST"), "{}", first(&m));
        m.now = Utc.with_ymd_and_hms(2026, 7, 1, 18, 0, 0).unwrap();
        assert!(first(&m).ends_with("   EDT"), "{}", first(&m));
        m.tz = chrono_tz::Tz::Asia__Tokyo;
        assert!(first(&m).ends_with("Asia/Tokyo"));
    }

    #[test]
    fn renders_at_minimum_size_without_panic() {
        let mut m = model(false);
        for (w, h) in [(80, 24), (40, 10)] {
            render_to_string(w, h, |f| render(f, &m));
        }
        m.nav.push(Screen::Help);
        for (w, h) in [(80, 24), (40, 10)] {
            render_to_string(w, h, |f| render(f, &m));
        }
    }

    fn find(buffer: &ratatui::buffer::Buffer, needle: &str) -> (u16, u16) {
        for y in 0..buffer.area.height {
            let row: String = (0..buffer.area.width)
                .map(|x| buffer[(x, y)].symbol())
                .collect();
            if let Some(i) = row.find(needle) {
                return (i as u16, y);
            }
        }
        panic!("{needle:?} not on screen");
    }
    #[test]
    fn a_toast_sits_on_the_bottom_rows_over_the_keys_box() {
        for height in [20, 34] {
            let mut m = model(false);
            m.ui.toasts.push(crate::model::Toast::info("Showing UTC."));
            let out = render_to_string(100, height, |f| render(f, &m));
            let rows: Vec<&str> = out.lines().collect();
            let at = rows.iter().position(|r| r.contains("Showing UTC."));
            assert_eq!(at, Some(usize::from(height) - 2), "{out}");
            assert!(rows[3].starts_with("┌ "), "{out}");
        }
    }

    #[test]
    fn the_quit_warning_stays_over_a_newer_toast() {
        let mut m = model(false);
        m.instances[1].write_in_flight = true;
        m.ui.quit_armed = true;
        m.ui.toasts.push(crate::model::Toast::info(
            "Some background loads failed. Press ! to see them.",
        ));
        let out = render_to_string(120, 24, |f| render(f, &m));
        assert!(
            out.contains("A change to staging is still going. Press q again to quit anyway."),
            "{out}"
        );
        assert!(!out.contains("Some background loads failed"), "{out}");
    }

    /// The box whose top border starts `┌ {title} `.
    fn modal_box(b: &Buffer, title: &str) -> Rect {
        let symbols =
            |y: u16| -> Vec<&str> { (0..b.area.width).map(|x| b[(x, y)].symbol()).collect() };
        let start: Vec<String> = format!("┌ {title} ").chars().map(String::from).collect();
        for y in 0..b.area.height {
            let row = symbols(y);
            let Some(x) = row.windows(start.len()).position(|w| w == start) else {
                continue;
            };
            let x = x as u16;
            let right = (x..b.area.width)
                .find(|&r| b[(r, y)].symbol() == "┐")
                .unwrap();
            let bottom = (y..b.area.height)
                .find(|&d| b[(x, d)].symbol() == "└")
                .unwrap();
            return Rect::new(x, y, right - x + 1, bottom - y + 1);
        }
        panic!("no box titled {title:?}");
    }

    /// Every drawn cell above the keys box and outside `modal` is the cell from `plain`, dimmed.
    /// A bar or background behind the box turns into dim text in that color.
    fn assert_dimmed_around(b: &Buffer, plain: &Buffer, modal: Rect) {
        let keys = modal_box(b, "Keys").y;
        let (mut checked, mut colored, mut bars) = (0, 0, 0);
        for y in 0..keys {
            for x in 0..b.area.width {
                let cell = &b[(x, y)];
                if modal.contains((x, y).into()) || cell.symbol().trim().is_empty() {
                    continue;
                }
                let under = &plain[(x, y)];
                let fg = if under.bg == Color::Reset {
                    under.fg
                } else {
                    under.bg
                };
                assert_eq!(
                    (cell.symbol(), cell.fg, cell.bg, cell.modifier),
                    (
                        under.symbol(),
                        fg,
                        Color::Reset,
                        under.modifier.difference(Modifier::REVERSED) | Modifier::DIM
                    ),
                    "at ({x}, {y})"
                );
                checked += 1;
                if ![Color::Reset, theme::GRAY].contains(&cell.fg) {
                    colored += 1;
                }
                if under.modifier.contains(Modifier::REVERSED) {
                    bars += 1;
                }
            }
        }
        assert!(checked > 20, "only {checked} cells behind the box");
        assert!(colored > 0, "no colored cell behind the box");
        assert!(bars > 0, "no reversed bar behind the box");
    }

    #[test]
    fn a_colored_background_behind_a_modal_becomes_dim_text_in_that_color() {
        let b = render_to_buffer(10, 3, |f| {
            let area = f.area();
            f.buffer_mut()[(1, 1)].set_style(theme::MATCH);
            fade(f.buffer_mut(), area);
        });
        let cell = &b[(1, 1)];
        assert_eq!(
            (cell.fg, cell.bg, cell.modifier),
            (Color::Yellow, Color::Reset, Modifier::DIM)
        );
    }

    #[test]
    fn a_dialog_dims_the_screen_behind_it_and_keeps_its_colors() {
        let mut m = model(false);
        let plain = render_to_buffer(100, 30, |f| render(f, &m));
        m.ui.dialog = Some(Dialog::Text {
            title: "Boom".into(),
            lines: vec!["one".into(), "two".into()],
            scroll: 0,
        });
        let b = render_to_buffer(100, 30, |f| render(f, &m));
        let modal = modal_box(&b, "Boom");
        assert_dimmed_around(&b, &plain, modal);
        let corner = &b[(modal.x, modal.y)];
        assert_eq!(
            (corner.fg, corner.modifier.contains(Modifier::DIM)),
            (Color::Cyan, false),
            "the dialog stays bright"
        );
    }

    #[test]
    fn the_help_and_errors_dim_the_screen_behind_them() {
        for (screen, title) in [(Screen::Help, "Help"), (Screen::Errors, "Errors")] {
            let mut m = loaded(true);
            let plain = render_to_buffer(100, 30, |f| render(f, &m));
            m.nav.push(screen);
            let b = render_to_buffer(100, 30, |f| render(f, &m));
            assert_dimmed_around(&b, &plain, modal_box(&b, title));
        }
    }

    #[test]
    fn no_text_is_dark_gray() {
        let mut m = model(false);
        let b = render_to_buffer(120, 30, |f| render(f, &m));
        crate::ui::testing::assert_no_dark_gray_text(&b, "startup");
        m.nav.push(Screen::Help);
        let b = render_to_buffer(120, 30, |f| render(f, &m));
        crate::ui::testing::assert_no_dark_gray_text(&b, "help");
    }
}
