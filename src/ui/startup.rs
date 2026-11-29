use ratatui::{
    Frame,
    layout::Rect,
    text::{Line, Span},
    widgets::{Paragraph, Wrap},
};

use crate::logic::startup::CheckStep;
use crate::model::{InstanceState, InstanceStatus, Model};
use crate::ui::theme;

const SPINNER: [&str; 10] = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];

/// The panel stays until the selected instance's first DAG list arrives,
/// and `S` brings it back.
pub fn visible(model: &Model) -> bool {
    model.shows_startup()
}

/// The main box title.
pub fn title(model: &Model) -> Line<'static> {
    let checking = model
        .instances
        .iter()
        .any(|i| matches!(i.status, InstanceStatus::Checking(_)));
    Line::raw(if checking {
        "Checking instances…"
    } else {
        "Instances"
    })
}

/// The check results, one line per instance.
pub fn render(f: &mut Frame, area: Rect, model: &Model) {
    let mut lines = Vec::new();
    for instance in &model.instances {
        lines.extend(instance_lines(model, instance));
    }
    f.render_widget(Paragraph::new(lines).wrap(Wrap { trim: false }), area);
}

fn step_label(step: CheckStep) -> &'static str {
    match step {
        CheckStep::Credentials => "AWS credentials",
        CheckStep::LoginToken => "the web login token",
        CheckStep::Webserver => "the webserver",
        CheckStep::Api => "the Airflow API",
    }
}

fn instance_lines<'a>(model: &Model, instance: &'a InstanceState) -> Vec<Line<'a>> {
    let name_width = model
        .instances
        .iter()
        .map(|i| i.name.chars().count())
        .max()
        .unwrap_or(0);
    let detail_width = model
        .instances
        .iter()
        .map(|i| i.detail.chars().count())
        .max()
        .unwrap_or(0);
    let name_style = if instance.production {
        theme::PRODUCTION
    } else {
        Default::default()
    };
    let name = Span::styled(format!("{:<name_width$}", instance.name), name_style);
    let detail = Span::raw(format!("{:<detail_width$}", instance.detail));
    let mut spans = vec![Span::raw(" ")];
    match &instance.status {
        InstanceStatus::NotChecked => {
            spans.extend([
                Span::styled("·", theme::SECONDARY),
                Span::raw(" "),
                name,
                Span::raw("  "),
                detail,
                Span::raw("  "),
                Span::styled("not checked yet", theme::SECONDARY),
            ]);
        }
        InstanceStatus::Checking(step) => {
            let frame = (model.now.timestamp_millis() / 100).rem_euclid(SPINNER.len() as i64);
            spans.extend([
                Span::styled(SPINNER[frame as usize], theme::WARNING),
                Span::raw(" "),
                name,
                Span::raw("  "),
                detail,
                Span::raw("  "),
                Span::styled(format!("checking {}", step_label(*step)), theme::SECONDARY),
            ]);
        }
        InstanceStatus::Ok { dag_count, .. } => {
            let noun = if *dag_count == 1 { "DAG" } else { "DAGs" };
            let mut summary = format!("{dag_count} {noun}");
            if instance.last_refreshed.is_some() {
                summary.push_str(&format!(", {} failing", instance.failing_count()));
            }
            spans.extend([
                Span::styled("✓", theme::OK),
                Span::raw(" "),
                name,
                Span::raw("  "),
                detail,
                Span::raw("  "),
                Span::raw(summary),
            ]);
        }
        InstanceStatus::Failed(message) => {
            spans.extend([
                Span::styled("✗", theme::PRODUCTION),
                Span::raw(" "),
                name,
                Span::raw("  "),
                Span::raw(message.clone()),
            ]);
        }
    }
    let mut lines = vec![Line::from(spans)];
    if let Some(warning) = &instance.version_warning {
        lines.push(Line::styled(format!("   {warning}"), theme::WARNING));
    }
    lines
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::logic::startup::CheckStep;
    use crate::model::InstanceStatus;
    use crate::ui::testing::{render_to_buffer, render_to_string};
    use chrono::{TimeZone, Utc};
    use ratatui::style::Color;

    fn model() -> Model {
        let yaml = "instances:\n  - name: production\n    kind: mwaa\n    environment: prod-env\n    region: eu-west-1\n  - name: demo\n    kind: airflow\n    url: http://localhost:18080\n    username: u\n    password: p\n  - name: other\n    kind: mwaa\n    environment: o\n    region: eu-west-1\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, chrono_tz::Tz::UTC);
        m.now = Utc.with_ymd_and_hms(2026, 11, 28, 10, 42, 0).unwrap();
        m
    }

    fn squash(text: &str) -> String {
        text.lines()
            .map(|l| l.split_whitespace().collect::<Vec<_>>().join(" "))
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn with_failing_dags(m: &mut Model, instance: usize, total: usize, failing: usize) {
        for i in 0..total {
            m.instances[instance].dags.push(
                serde_json::from_value(serde_json::json!({
                    "dag_id": format!("d{i}"), "is_paused": false, "fileloc": "/x.py",
                    "file_token": "t", "has_import_errors": i < failing,
                }))
                .unwrap(),
            );
        }
        m.instances[instance].last_refreshed = Some(m.now);
    }

    #[test]
    fn startup_panel_lists_each_instance() {
        let mut m = model();
        m.instances[0].status = InstanceStatus::Ok {
            dag_count: 48,
            version: "2.10.3".into(),
        };
        with_failing_dags(&mut m, 0, 48, 2);
        m.instances[1].status = InstanceStatus::Failed("localhost:18080 not answering".into());
        m.instances[2].status = InstanceStatus::Checking(CheckStep::Credentials);
        let out = render_to_string(100, 8, |f| render(f, f.area(), &m));
        assert_eq!(title(&m).to_string(), "Checking instances…");
        let squashed = squash(&out);
        assert!(
            squashed.contains("✓ production prod-env 48 DAGs, 2 failing"),
            "{out}"
        );
        assert!(
            squashed.contains("✗ demo localhost:18080 not answering"),
            "{out}"
        );
        assert!(out.contains("other"), "{out}");
        insta::assert_snapshot!(out);
    }

    #[test]
    fn failing_count_waits_for_the_dag_list() {
        let mut m = model();
        m.instances[1].status = InstanceStatus::Ok {
            dag_count: 16,
            version: "2.10.3".into(),
        };
        let out = render_to_string(100, 8, |f| render(f, f.area(), &m));
        assert!(
            squash(&out).contains("✓ demo localhost:18080 16 DAGs"),
            "{out}"
        );
        assert!(!out.contains("failing"), "{out}");
    }

    #[test]
    fn one_dag_is_singular() {
        let mut m = model();
        m.instances[1].status = InstanceStatus::Ok {
            dag_count: 1,
            version: "2.10.3".into(),
        };
        let out = render_to_string(100, 8, |f| render(f, f.area(), &m));
        assert!(
            squash(&out).contains("1 DAG\n") || squash(&out).ends_with("1 DAG"),
            "{out}"
        );
    }

    #[test]
    fn checking_line_names_the_step() {
        let mut m = model();
        m.instances[1].status = InstanceStatus::Checking(CheckStep::Webserver);
        let out = render_to_string(100, 8, |f| render(f, f.area(), &m));
        assert!(out.contains("checking the webserver"), "{out}");
    }

    #[test]
    fn version_warning_is_yellow_under_its_instance() {
        let mut m = model();
        m.instances[1].status = InstanceStatus::Ok {
            dag_count: 2,
            version: "2.9.0".into(),
        };
        m.instances[1].version_warning = Some("Airflow 2.9.0 is older than 2.10.".into());
        let buffer = render_to_buffer(100, 8, |f| render(f, f.area(), &m));
        let rows: Vec<String> = (0..8)
            .map(|y| (0..100).map(|x| buffer[(x, y)].symbol()).collect())
            .collect();
        let demo = rows.iter().position(|r| r.contains("✓ demo")).unwrap();
        assert!(
            rows[demo + 1].contains("Airflow 2.9.0 is older"),
            "{rows:?}"
        );
        let x = rows[demo + 1].find("Airflow").unwrap() as u16;
        assert_eq!(buffer[(x, demo as u16 + 1)].fg, Color::Yellow);
    }

    #[test]
    fn failed_and_ok_marks_are_coloured() {
        let mut m = model();
        m.instances[0].status = InstanceStatus::Ok {
            dag_count: 1,
            version: "2.10.3".into(),
        };
        m.instances[1].status = InstanceStatus::Failed("x".into());
        let buffer = render_to_buffer(100, 8, |f| render(f, f.area(), &m));
        let find = |needle: &str| {
            (0..8u16)
                .find_map(|y| {
                    let row: String = (0..100).map(|x| buffer[(x, y)].symbol()).collect();
                    row.find(needle).map(|x| (x as u16, y))
                })
                .unwrap()
        };
        let (x, y) = find("✓");
        assert_eq!(buffer[(x, y)].fg, Color::Green);
        let (x, y) = find("✗");
        assert_eq!(buffer[(x, y)].fg, Color::Red);
    }

    #[test]
    fn visible_until_the_selected_dag_list_arrives_or_when_forced() {
        let mut m = model();
        assert!(visible(&m));
        m.instances[0].last_refreshed = Some(m.now);
        assert!(!visible(&m));
        m.ui.startup_forced = true;
        assert!(visible(&m));
        m.ui.startup_forced = false;
        m.selected = 1;
        assert!(visible(&m), "only the selected instance counts");
    }

    #[test]
    fn small_area_does_not_panic() {
        let m = model();
        for (w, h) in [(10, 1), (40, 2), (5, 0)] {
            render_to_string(w, h.max(1), |f| render(f, f.area(), &m));
        }
    }
    #[test]
    fn no_text_is_dark_gray() {
        let mut m = model();
        m.instances[1].status = InstanceStatus::Failed("localhost:18080 not answering".into());
        m.instances[2].status = InstanceStatus::Checking(CheckStep::Credentials);
        let b = render_to_buffer(120, 30, |f| crate::ui::render(f, &m));
        crate::ui::testing::assert_no_dark_gray_text(&b, "startup");
    }
}
