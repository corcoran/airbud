//! Where a screen lives in the Airflow web UI.

use crate::model::Screen;

/// The web UI path of a screen, with a leading slash. Help has no page of its own.
pub fn path_for(screen: &Screen) -> String {
    let grid = |dag_id: &str| format!("/dags/{}/grid", urlencoding::encode(dag_id));
    match screen {
        Screen::DagDetails { dag_id, .. } => grid(dag_id),
        Screen::TaskLog { key, .. } => {
            let mut path = format!(
                "{}?dag_run_id={}&task_id={}&tab=logs",
                grid(&key.dag_id),
                urlencoding::encode(&key.run_id),
                urlencoding::encode(&key.task_id),
            );
            if let Some(index) = key.map_index.filter(|i| *i >= 0) {
                path.push_str(&format!("&map_index={index}"));
            }
            path
        }
        Screen::Code { dag_id, .. } => format!("{}?tab=code", grid(dag_id)),
        Screen::Variables { .. } => "/variable/list/".into(),
        Screen::Connections { .. } => "/connection/list/".into(),
        Screen::DagList { .. }
        | Screen::Today { .. }
        | Screen::Week { .. }
        | Screen::Help
        | Screen::Errors => "/home".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::airflow::client::TiKey;
    use crate::model::GridCursor;

    #[test]
    fn web_paths_per_screen() {
        let list = Screen::DagList {
            selected: 0,
            hide_paused: false,
        };
        assert_eq!(path_for(&list), "/home");
        let details = Screen::DagDetails {
            dag_id: "my dag/x".into(),
            cursor: GridCursor::None,
            scroll: 0,
        };
        assert_eq!(path_for(&details), "/dags/my%20dag%2Fx/grid");
        let key = |map_index| TiKey {
            dag_id: "d".into(),
            run_id: "scheduled__2026-11-28T00:00:00+00:00".into(),
            task_id: "t 1".into(),
            map_index,
        };
        let log = |map_index| Screen::TaskLog {
            key: key(map_index),
            try_number: 2,
        };
        assert_eq!(
            path_for(&log(None)),
            "/dags/d/grid?dag_run_id=scheduled__2026-11-28T00%3A00%3A00%2B00%3A00&task_id=t%201&tab=logs"
        );
        assert!(path_for(&log(Some(3))).ends_with("&tab=logs&map_index=3"));
        assert!(!path_for(&log(Some(-1))).contains("map_index"));
        let code = Screen::Code {
            dag_id: "d".into(),
            scroll: 0,
            selected_import: None,
            focus_imports: false,
        };
        assert_eq!(path_for(&code), "/dags/d/grid?tab=code");
        assert_eq!(
            path_for(&Screen::Variables { selected: 0 }),
            "/variable/list/"
        );
        assert_eq!(
            path_for(&Screen::Connections { selected: 0 }),
            "/connection/list/"
        );
        let today = Screen::Today {
            start: chrono::DateTime::UNIX_EPOCH,
            cell_minutes: 30,
            scroll_row: 0,
        };
        assert_eq!(path_for(&today), "/home");
        assert_eq!(path_for(&Screen::Help), "/home");
    }
}
