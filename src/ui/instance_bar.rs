use chrono_tz::Tz;
use ratatui::{
    Frame,
    layout::{Alignment, Rect},
    style::Modifier,
    text::{Line, Span},
    widgets::Paragraph,
};

use crate::logic::format::short_duration;
use crate::model::Model;
use crate::ui::theme;

pub fn zone_label(model: &Model) -> String {
    if model.tz == Tz::UTC {
        "UTC".to_string()
    } else if model.tz == model.local_tz {
        "local".to_string()
    } else {
        model.tz.name().to_string()
    }
}

pub fn render(f: &mut Frame, area: Rect, model: &Model) {
    let mut left = vec![Span::styled("airflow-tui", theme::HEADER)];
    for (index, instance) in model.instances.iter().enumerate() {
        left.push(Span::raw("  "));
        let name_style = if instance.production {
            theme::PRODUCTION
        } else {
            Default::default()
        };
        if index == model.selected {
            left.push(Span::styled(
                format!(" {} ", instance.name),
                name_style.patch(theme::SELECTED),
            ));
            continue;
        }
        let failing = instance.failing_count();
        if instance.has_problem() {
            let dimmed = if instance.production {
                theme::PRODUCTION.add_modifier(Modifier::DIM)
            } else {
                theme::SECONDARY
            };
            left.push(Span::styled(instance.name.clone(), dimmed));
            left.push(Span::styled(" ⚠", theme::WARNING));
            if failing > 0 {
                left.push(Span::styled(format!(" ✗{failing}"), theme::SECONDARY));
            }
            continue;
        }
        left.push(Span::styled(instance.name.clone(), name_style));
        if failing > 0 {
            left.push(Span::styled(format!(" ✗{failing}"), theme::PRODUCTION));
        }
    }
    f.render_widget(Paragraph::new(Line::from(left)), area);

    let mut right = zone_label(model);
    if let Some(instance) = model.selected_instance()
        && let Some(at) = instance.last_refreshed
    {
        let secs = (model.now - at).num_seconds().max(0);
        let word = if instance.cached { "cached" } else { "updated" };
        right.push_str(&format!(" · {word} {} ago", short_duration(secs as f64)));
    }
    f.render_widget(
        Paragraph::new(Line::styled(right, theme::SECONDARY)).alignment(Alignment::Right),
        area,
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::model::InstanceStatus;
    use crate::ui::testing::{render_to_buffer, render_to_string};
    use chrono::{Duration, TimeZone, Utc};
    use ratatui::style::{Color, Modifier};

    fn model() -> Model {
        let yaml = "instances:\n  - name: production\n    kind: mwaa\n    environment: p\n    region: eu-west-1\n    production: true\n  - name: staging\n    kind: mwaa\n    environment: s\n    region: eu-west-1\n  - name: demo\n    kind: airflow\n    url: http://127.0.0.1:18080\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, chrono_tz::Tz::UTC);
        m.now = Utc.with_ymd_and_hms(2026, 11, 28, 10, 42, 0).unwrap();
        m
    }

    fn failing_dag_on(m: &mut Model, instance: usize, n: usize) {
        for i in 0..n {
            m.instances[instance].dags.push(
                serde_json::from_value(serde_json::json!({
                    "dag_id": format!("d{i}"), "is_paused": false, "fileloc": "/x.py",
                    "file_token": "t", "has_import_errors": true,
                }))
                .unwrap(),
            );
        }
    }

    #[test]
    fn instance_bar_shows_failure_counts() {
        let mut m = model();
        failing_dag_on(&mut m, 1, 1);
        m.instances[0].last_refreshed = Some(m.now - Duration::seconds(4));
        let out = render_to_string(100, 1, |f| render(f, f.area(), &m));
        assert!(out.contains("staging ✗1"), "{out}");
        assert!(!out.contains("demo ✗"), "{out}");
        insta::assert_snapshot!(out);
    }

    #[test]
    fn a_failed_or_stale_instance_is_marked_and_its_old_count_dimmed() {
        let mut m = model();
        failing_dag_on(&mut m, 1, 1);
        m.instances[1].status = InstanceStatus::Failed("no".into());
        m.instances[2].stale = true;
        let out = render_to_string(100, 1, |f| render(f, f.area(), &m));
        assert!(out.contains("staging ⚠ ✗1  demo ⚠"), "{out}");
        let buffer = render_to_buffer(100, 1, |f| render(f, f.area(), &m));
        let row: String = (0..100).map(|x| buffer[(x, 0)].symbol()).collect();
        let at = |needle: &str| row[..row.find(needle).unwrap()].chars().count() as u16;
        assert_eq!(buffer[(at("staging"), 0)].fg, theme::GRAY);
        assert_eq!(buffer[(at("✗1"), 0)].fg, theme::GRAY);
        assert_eq!(buffer[(at("⚠"), 0)].fg, Color::Yellow);
    }

    #[test]
    fn a_failed_production_instance_stays_red_but_dim() {
        let mut m = model();
        m.selected = 1;
        m.instances[0].status = InstanceStatus::Failed("no".into());
        let out = render_to_string(100, 1, |f| render(f, f.area(), &m));
        assert!(out.contains("production ⚠"), "{out}");
        let buffer = render_to_buffer(100, 1, |f| render(f, f.area(), &m));
        let x = out.find("production").unwrap() as u16;
        assert_eq!(buffer[(x, 0)].fg, Color::Red);
        assert!(buffer[(x, 0)].modifier.contains(Modifier::DIM));
    }

    #[test]
    fn the_selected_instance_gets_no_mark() {
        let mut m = model();
        m.instances[0].status = InstanceStatus::Failed("no".into());
        m.instances[0].stale = true;
        let out = render_to_string(100, 1, |f| render(f, f.area(), &m));
        assert!(!out.contains('⚠'), "{out}");
    }

    #[test]
    fn selected_instance_is_highlighted_and_shows_no_count() {
        let mut m = model();
        failing_dag_on(&mut m, 0, 2);
        let buffer = render_to_buffer(100, 1, |f| render(f, f.area(), &m));
        let row: String = (0..100).map(|x| buffer[(x, 0)].symbol()).collect();
        assert!(!row.contains("production ✗"), "{row}");
        let x = row.find("production").unwrap() as u16;
        assert!(buffer[(x, 0)].modifier.contains(Modifier::REVERSED));
        let y = row.find("demo").unwrap() as u16;
        assert!(!buffer[(y, 0)].modifier.contains(Modifier::REVERSED));
    }

    #[test]
    fn production_name_is_red_when_not_selected() {
        let mut m = model();
        m.selected = 1;
        let buffer = render_to_buffer(100, 1, |f| render(f, f.area(), &m));
        let row: String = (0..100).map(|x| buffer[(x, 0)].symbol()).collect();
        let x = row.find("production").unwrap() as u16;
        assert_eq!(buffer[(x, 0)].fg, Color::Red);
    }

    #[test]
    fn right_side_names_the_zone_and_the_age() {
        let mut m = model();
        assert!(render_to_string(100, 1, |f| render(f, f.area(), &m)).ends_with("UTC"));
        m.instances[0].last_refreshed = Some(m.now - Duration::seconds(4));
        assert!(
            render_to_string(100, 1, |f| render(f, f.area(), &m)).ends_with("UTC · updated 4s ago")
        );
        m.instances[0].last_refreshed = Some(m.now - Duration::seconds(184));
        assert!(
            render_to_string(100, 1, |f| render(f, f.area(), &m)).ends_with("updated 3m04s ago")
        );
    }

    #[test]
    fn cached_data_is_labelled_cached_until_a_live_refresh() {
        let mut m = model();
        m.instances[0].last_refreshed = Some(m.now - Duration::hours(3));
        m.instances[0].cached = true;
        let out = render_to_string(100, 1, |f| render(f, f.area(), &m));
        assert!(out.ends_with("UTC · cached 3h00m ago"), "{out}");
        m.instances[0].cached = false;
        let out = render_to_string(100, 1, |f| render(f, f.area(), &m));
        assert!(out.ends_with("updated 3h00m ago"), "{out}");
    }

    #[test]
    fn narrow_bar_does_not_panic() {
        let m = model();
        for w in [1, 10, 30] {
            render_to_string(w, 1, |f| render(f, f.area(), &m));
        }
    }
}
