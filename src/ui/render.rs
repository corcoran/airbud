use ratatui::{
    Frame,
    layout::{Constraint, Layout},
    text::Line,
    widgets::Paragraph,
};

use crate::model::{Model, Screen};
use crate::ui::{
    code_view, connections, dag_details, dag_list, dialogs, instance_bar, legend, log_view,
    overlay, schedule_today, schedule_week, startup, theme, toast, variables,
};

pub fn render(f: &mut Frame, model: &Model) {
    let banner = model.selected_instance().and_then(|i| i.banner.as_deref());
    let [bar, banner_row, body, footer] = Layout::vertical([
        Constraint::Length(1),
        Constraint::Length(u16::from(banner.is_some())),
        Constraint::Min(0),
        Constraint::Length(1),
    ])
    .areas(f.area());

    instance_bar::render(f, bar, model);
    if let Some(text) = banner {
        f.render_widget(
            Paragraph::new(Line::styled(text, theme::WARNING)),
            banner_row,
        );
    }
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
    legend::render(f, footer, model);
    if model.ui.overlay.is_some() && !startup::visible(model) {
        overlay::render(f, body, model);
    }
    if *model.nav.current() == Screen::Help {
        // Not over the instance bar or the key legend
        let full = f.area();
        let inner = ratatui::layout::Rect {
            y: full.y + 1,
            height: full.height.saturating_sub(2),
            ..full
        };
        dialogs::render_help(f, inner, model);
    }
    if let Some(dialog) = &model.ui.dialog {
        dialogs::render_dialog(f, f.area(), dialog);
    }
    if let Some(latest) = model.ui.toasts.last() {
        toast::render(f, f.area(), latest);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::model::Screen;
    use crate::ui::testing::{render_to_buffer, render_to_string};
    use ratatui::style::Color;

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

    #[test]
    fn help_overlay_lists_keys() {
        let mut m = model(false);
        m.nav.push(Screen::Help);
        let out = render_to_string(100, 24, |f| render(f, &m));
        for key in [
            "Esc",
            "move",
            "next instance",
            "check the selected",
            "UTC",
            "quit",
        ] {
            assert!(out.contains(key), "help is missing {key:?}:\n{out}");
        }
        insta::assert_snapshot!(out);
    }

    #[test]
    fn help_does_not_cover_the_footer_at_80_by_24() {
        let mut m = model(false);
        m.nav.push(Screen::Help);
        let out = render_to_string(80, 24, |f| render(f, &m));
        let last = out.lines().last().unwrap();
        assert!(last.starts_with("↑↓ move"), "{out}");
        assert!(
            out.lines().next().unwrap().starts_with("airflow-tui"),
            "{out}"
        );
        assert!(
            out.contains("Esc or q") && out.contains("production"),
            "{out}"
        );
        assert!(out.contains("web UI"), "{out}");
    }

    #[test]
    fn no_help_line_is_cut_at_80_columns() {
        let mut m = model(false);
        m.nav.push(Screen::Help);
        let out = render_to_string(80, 30, |f| render(f, &m));
        let tries = out.lines().find(|l| l.contains("R X E [ ]")).unwrap();
        assert!(tries.contains("events, tries "), "{out}");
        for line in out.lines().filter(|l| l.matches('│').count() == 2) {
            let inside = line.rsplit_once('│').unwrap().0;
            assert!(inside.ends_with(' '), "cut: {line}");
        }
    }

    #[test]
    fn help_lists_the_log_key() {
        let mut m = model(false);
        m.nav.push(Screen::Help);
        let out = render_to_string(100, 30, |f| render(f, &m));
        assert!(out.contains("l log"), "{out}");
        m.ui.vim_mode = true;
        let out = render_to_string(100, 30, |f| render(f, &m));
        assert!(out.contains("L log"), "{out}");
    }

    #[test]
    fn help_shows_the_version_warning_under_its_instance() {
        let mut m = model(false);
        m.nav.push(Screen::Help);
        m.instances[0].status = crate::model::InstanceStatus::Ok {
            dag_count: 3,
            version: "2.9.0".into(),
        };
        m.instances[0].version_warning =
            Some("Airflow 2.9.0 is older than 2.10. Some details may be missing.".into());
        let out = render_to_string(100, 30, |f| render(f, &m));
        assert!(out.contains("Airflow 2.9.0 is older than 2.10"), "{out}");
    }

    #[test]
    fn stale_banner_is_drawn_under_the_bar() {
        let mut m = model(false);
        m.instances[0].banner =
            Some("Couldn't refresh: can't reach Airflow. Showing data from 10:42.".into());
        let out = render_to_string(100, 20, |f| render(f, &m));
        assert_eq!(
            out.lines().nth(1).unwrap(),
            "Couldn't refresh: can't reach Airflow. Showing data from 10:42."
        );
        m.selected = 1;
        let out = render_to_string(100, 20, |f| render(f, &m));
        assert!(!out.contains("Couldn't refresh"));
    }

    #[test]
    fn header_shows_utc_local_or_the_zone_name() {
        let mut m = model(false);
        m.local_tz = chrono_tz::Tz::Europe__Berlin;
        let first = |m: &Model| {
            render_to_string(100, 20, |f| render(f, m))
                .lines()
                .next()
                .unwrap()
                .to_string()
        };
        assert!(first(&m).ends_with("UTC"));
        m.tz = chrono_tz::Tz::Europe__Berlin;
        assert!(first(&m).ends_with("local"));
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
    fn no_text_is_dark_gray() {
        let mut m = model(false);
        let b = render_to_buffer(120, 30, |f| render(f, &m));
        crate::ui::testing::assert_no_dark_gray_text(&b, "startup");
        m.nav.push(Screen::Help);
        let b = render_to_buffer(120, 30, |f| render(f, &m));
        crate::ui::testing::assert_no_dark_gray_text(&b, "help");
    }
}
