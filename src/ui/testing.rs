use ratatui::{Frame, Terminal, backend::TestBackend, buffer::Buffer};

/// Draws one frame into an off-screen terminal and returns it.
pub fn render_to_buffer(width: u16, height: u16, draw: impl FnOnce(&mut Frame)) -> Buffer {
    let mut terminal = Terminal::new(TestBackend::new(width, height)).expect("test backend");
    terminal.draw(draw).expect("draw");
    terminal.backend().buffer().clone()
}

/// Draws one frame and returns it as text, one line per row with trailing spaces removed.
pub fn render_to_string(width: u16, height: u16, draw: impl FnOnce(&mut Frame)) -> String {
    let buffer = render_to_buffer(width, height, draw);
    (0..height)
        .map(|y| {
            let row: String = (0..width).map(|x| buffer[(x, y)].symbol()).collect();
            row.trim_end().to_string()
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// The rows inside the keys box of a rendered screen, without the borders and blank rows.
#[cfg(test)]
pub fn keys_box_rows(screen: &str) -> Vec<String> {
    let lines: Vec<&str> = screen.lines().collect();
    let Some(top) = lines.iter().position(|l| l.starts_with("┌ Keys")) else {
        return Vec::new();
    };
    lines[top + 1..lines.len() - 1]
        .iter()
        .map(|l| l.trim_matches(['│', ' ']).to_string())
        .filter(|l| !l.is_empty())
        .collect()
}

/// The rows inside the main box of a full-screen render, without the side borders.
#[cfg(test)]
pub fn main_box_lines(screen: &str) -> Vec<String> {
    let lines: Vec<&str> = screen.lines().collect();
    let start = lines
        .iter()
        .position(|l| l.starts_with('┌'))
        .and_then(|first| {
            lines[first + 1..]
                .iter()
                .position(|l| l.starts_with('┌'))
                .map(|p| first + 1 + p + 1)
        })
        .unwrap_or(0);
    let end = lines
        .iter()
        .position(|l| l.starts_with("┌ Keys"))
        .unwrap_or(lines.len())
        .max(start);
    lines[start..end]
        .iter()
        .filter(|l| !l.starts_with('└'))
        .map(|l| {
            let l = l.strip_prefix('│').unwrap_or(l);
            let l = l.trim_end().strip_suffix('│').unwrap_or(l);
            l.trim_end().to_string()
        })
        .collect()
}

/// Marks every DAG of the first instance as having loaded its details, with `timezone`.
#[cfg(test)]
pub fn know_zones(m: &mut crate::model::Model, timezone: &str) {
    let ids: Vec<String> = m.instances[0]
        .dags
        .iter()
        .map(|d| d.dag_id.clone())
        .collect();
    for id in ids {
        let details = serde_json::from_value(serde_json::json!({
            "dag_id": id, "is_paused": false, "fileloc": "/x.py", "file_token": "t",
            "timezone": timezone,
        }))
        .unwrap();
        m.instances[0].details.entry(id).or_default().details = Some(details);
    }
}

/// A task instance of run `r1` of DAG `d`.
#[cfg(test)]
pub fn ti(task: &str, map_index: i64, state: &str) -> crate::airflow::types::TaskInstance {
    serde_json::from_value(serde_json::json!({
        "dag_id": "d", "dag_run_id": "r1", "task_id": task, "map_index": map_index,
        "state": state, "try_number": 1,
    }))
    .unwrap()
}

/// DAG `d` on the details screen with tasks `plain` (failed) and `fan` (mapped,
/// three instances), one failed run `r1`, and an empty outbox.
#[cfg(test)]
pub fn details_model() -> crate::model::Model {
    details_model_for(
        "instances:\n  - name: demo\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n",
    )
}

/// `details_model` on the first instance of `yaml`.
#[cfg(test)]
pub fn details_model_for(yaml: &str) -> crate::model::Model {
    use crate::config::Config;
    use crate::handlers::responses::apply;
    use crate::model::Model;
    use crate::services::instance::{Response, ResponseBody};

    let config = Config::from_yaml(yaml, &|_| None).unwrap();
    let mut m = Model::from_config(&config, chrono_tz::Tz::UTC);
    m.now = chrono::TimeZone::with_ymd_and_hms(&chrono::Utc, 2026, 11, 28, 9, 10, 0).unwrap();
    m.instances[0].last_refreshed = Some(m.now);
    m.open_details("d".into());
    let task = |id: &str, down: &[&str], mapped: bool| {
        serde_json::from_value(serde_json::json!({
            "task_id": id, "downstream_task_ids": down, "is_mapped": mapped,
            "operator_name": "PythonOperator", "trigger_rule": "all_success",
        }))
        .unwrap()
    };
    let mut feed = |body| apply(&mut m, Response { instance: 0, body });
    feed(ResponseBody::DagDetails {
        details: Box::new(
            serde_json::from_value(serde_json::json!({
                "dag_id": "d", "is_paused": false, "fileloc": "/d.py", "file_token": "t",
                "timezone": "UTC", "timetable_description": "At 06:00",
            }))
            .unwrap(),
        ),
        tasks: vec![task("plain", &["fan"], false), task("fan", &[], true)],
    });
    feed(ResponseBody::Runs {
        dag_id: "d".into(),
        runs: vec![
            serde_json::from_value(serde_json::json!({
                "dag_id": "d", "dag_run_id": "r1", "run_type": "scheduled",
                "state": "failed", "logical_date": "2026-11-27T06:00:00Z",
                "start_date": "2026-11-27T06:00:00Z", "end_date": "2026-11-27T06:12:00Z",
            }))
            .unwrap(),
        ],
        made_last: Vec::new(),
    });
    feed(ResponseBody::GridTis {
        dag_id: "d".into(),
        tis: vec![
            ti("plain", -1, "failed"),
            ti("fan", 0, "success"),
            ti("fan", 1, "failed"),
            ti("fan", 2, "success"),
        ],
    });
    m.outbox.clear();
    m
}

/// Fails when any cell that shows a character is drawn in ANSI dark gray (`Color::DarkGray`).
#[cfg(test)]
pub fn assert_no_dark_gray_text(buffer: &Buffer, screen: &str) {
    for y in 0..buffer.area.height {
        for x in 0..buffer.area.width {
            let cell = &buffer[(x, y)];
            assert!(
                cell.symbol().trim().is_empty() || cell.fg != ratatui::style::Color::DarkGray,
                "{screen}: {:?} at ({x}, {y}) is dark gray",
                cell.symbol()
            );
        }
    }
}
