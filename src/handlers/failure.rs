//! The error line under each failing DAG in the list. Two background loads fill
//! it, one run at a time: the first failed task, then its log.

use crate::airflow::client::TiKey;
use crate::logic::failure::{FailureLine, failed_runs};
use crate::model::{Model, WorkerCommand};
use crate::services::instance::Request;

/// DAGs that get an error line. The rest of a bad day stays out of the API.
const MAX_LINES: usize = 20;

/// Asks for the failed task of each newly failed run on the selected instance.
/// A run is asked for once. Lines of runs that are no longer the newest failed run go.
pub fn request_lines(model: &mut Model) {
    let selected = model.selected;
    let Some(instance) = model.instances.get_mut(selected) else {
        return;
    };
    let failed = failed_runs(
        &instance.dags,
        &instance.recent_runs,
        &instance.import_errors,
    );
    instance.failure_lines.retain(|key, _| failed.contains(key));
    let mut asked = Vec::new();
    for key in failed.into_iter().take(MAX_LINES) {
        if !instance.failure_lines.contains_key(&key) {
            instance
                .failure_lines
                .insert(key.clone(), FailureLine::default());
            asked.push(key);
        }
    }
    for (dag_id, run_id) in asked {
        model.send_background(Request::LoadFailedTask { dag_id, run_id });
    }
}

/// The first failed task of a run is known, or the run has none.
pub fn apply_task(
    model: &mut Model,
    instance: usize,
    dag_id: String,
    run_id: String,
    task: Option<(TiKey, u32)>,
) {
    let Some(line) = line_mut(model, instance, &dag_id, &run_id) else {
        return;
    };
    let Some((key, try_number)) = task else {
        line.settled = true;
        return;
    };
    line.task = Some(match key.map_index {
        Some(n) => format!("{}[{n}]", key.task_id),
        None => key.task_id.clone(),
    });
    model.outbox.push(WorkerCommand::Background {
        instance,
        request: Request::LoadFailureError { key, try_number },
    });
}

/// The log of the failed task was read. `error` is `None` when it holds no error line.
pub fn apply_error(model: &mut Model, instance: usize, key: &TiKey, error: Option<String>) {
    if let Some(line) = line_mut(model, instance, &key.dag_id, &key.run_id) {
        line.error = error;
        line.settled = true;
    }
}

/// A load failed. The line keeps what it has, and the run is not asked again.
pub fn apply_failed_load(model: &mut Model, instance: usize, dag_id: &str, run_id: &str) {
    if let Some(line) = line_mut(model, instance, dag_id, run_id) {
        line.settled = true;
    }
}

fn line_mut<'a>(
    model: &'a mut Model,
    instance: usize,
    dag_id: &str,
    run_id: &str,
) -> Option<&'a mut FailureLine> {
    model
        .instances
        .get_mut(instance)?
        .failure_lines
        .get_mut(&(dag_id.to_string(), run_id.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::airflow::types::{Dag, DagRun};
    use crate::config::Config;
    use chrono::{TimeZone, Utc};

    fn model() -> Model {
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a:1\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, chrono_tz::Tz::UTC);
        m.now = Utc.with_ymd_and_hms(2026, 11, 28, 10, 42, 0).unwrap();
        m
    }

    fn dag(id: &str, paused: bool) -> Dag {
        serde_json::from_value(serde_json::json!({
            "dag_id": id, "is_paused": paused, "fileloc": "/x.py", "file_token": "t",
        }))
        .unwrap()
    }

    fn run(dag_id: &str, id: &str, state: &str, end: &str) -> DagRun {
        serde_json::from_value(serde_json::json!({
            "dag_id": dag_id, "dag_run_id": id, "run_type": "scheduled", "state": state,
            "logical_date": "2026-11-28T01:00:00Z", "start_date": "2026-11-28T01:00:00Z",
            "end_date": end,
        }))
        .unwrap()
    }

    fn fail_run(m: &mut Model, dag_id: &str, run_id: &str) {
        let i = &mut m.instances[0];
        if !i.dags.iter().any(|d| d.dag_id == dag_id) {
            i.dags.push(dag(dag_id, false));
        }
        i.recent_runs.insert(
            dag_id.to_string(),
            vec![run(dag_id, run_id, "failed", "2026-11-28T02:00:00Z")],
        );
    }

    fn background(m: &mut Model) -> Vec<Request> {
        std::mem::take(&mut m.outbox)
            .into_iter()
            .filter_map(|c| match c {
                WorkerCommand::Background { request, .. } => Some(request),
                _ => None,
            })
            .collect()
    }

    fn tikey(dag: &str, run: &str) -> TiKey {
        TiKey {
            dag_id: dag.into(),
            run_id: run.into(),
            task_id: "publish".into(),
            map_index: None,
        }
    }

    #[test]
    fn failure_lines_sent_once_per_run_and_capped_at_20() {
        let mut m = model();
        for n in 0..25 {
            fail_run(&mut m, &format!("dag{n:02}"), "r1");
        }
        fail_run(&mut m, "paused", "r1");
        m.instances[0].dags.last_mut().unwrap().is_paused = true;
        request_lines(&mut m);
        let sent = background(&mut m);
        assert_eq!(sent.len(), 20);
        assert!(
            matches!(&sent[0], Request::LoadFailedTask { dag_id, run_id }
            if dag_id == "dag00" && run_id == "r1")
        );
        assert!(matches!(&sent[19], Request::LoadFailedTask { dag_id, .. } if dag_id == "dag19"));

        request_lines(&mut m);
        assert!(
            background(&mut m).is_empty(),
            "same runs are not asked again"
        );

        fail_run(&mut m, "dag00", "r2");
        request_lines(&mut m);
        let sent = background(&mut m);
        assert!(
            matches!(&sent[..], [Request::LoadFailedTask { dag_id, run_id }]
            if dag_id == "dag00" && run_id == "r2")
        );
        let lines = &m.instances[0].failure_lines;
        assert!(!lines.contains_key(&("dag00".into(), "r1".into())));
    }

    #[test]
    fn a_recovered_dag_loses_its_line() {
        let mut m = model();
        fail_run(&mut m, "a", "r1");
        request_lines(&mut m);
        m.instances[0].recent_runs.insert(
            "a".into(),
            vec![run("a", "r2", "success", "2026-11-28T03:00:00Z")],
        );
        request_lines(&mut m);
        assert!(m.instances[0].failure_lines.is_empty());
    }

    #[test]
    fn the_task_then_its_error_fill_the_line() {
        let mut m = model();
        fail_run(&mut m, "a", "r1");
        request_lines(&mut m);
        background(&mut m);
        apply_task(
            &mut m,
            0,
            "a".into(),
            "r1".into(),
            Some((tikey("a", "r1"), 2)),
        );
        let sent = background(&mut m);
        assert!(matches!(
            &sent[..],
            [Request::LoadFailureError { try_number: 2, .. }]
        ));
        let key = ("a".to_string(), "r1".to_string());
        assert_eq!(
            m.instances[0].failure_lines[&key].task.as_deref(),
            Some("publish")
        );
        assert!(!m.instances[0].failure_lines[&key].settled);

        apply_error(
            &mut m,
            0,
            &tikey("a", "r1"),
            Some("ValueError: boom".into()),
        );
        let line = &m.instances[0].failure_lines[&key];
        assert_eq!(line.error.as_deref(), Some("ValueError: boom"));
        assert!(line.settled);
    }

    #[test]
    fn a_mapped_task_is_named_with_its_index() {
        let mut m = model();
        fail_run(&mut m, "a", "r1");
        request_lines(&mut m);
        let key = TiKey {
            map_index: Some(7),
            ..tikey("a", "r1")
        };
        apply_task(&mut m, 0, "a".into(), "r1".into(), Some((key, 1)));
        let line = &m.instances[0].failure_lines[&("a".to_string(), "r1".to_string())];
        assert_eq!(line.task.as_deref(), Some("publish[7]"));
    }

    #[test]
    fn a_run_without_a_failed_task_settles_with_no_task() {
        let mut m = model();
        fail_run(&mut m, "a", "r1");
        request_lines(&mut m);
        background(&mut m);
        apply_task(&mut m, 0, "a".into(), "r1".into(), None);
        let line = &m.instances[0].failure_lines[&("a".to_string(), "r1".to_string())];
        assert!(line.task.is_none() && line.settled);
        assert!(background(&mut m).is_empty());
    }

    #[test]
    fn answers_for_runs_no_longer_tracked_are_ignored() {
        let mut m = model();
        apply_task(
            &mut m,
            0,
            "a".into(),
            "r1".into(),
            Some((tikey("a", "r1"), 1)),
        );
        apply_error(&mut m, 0, &tikey("a", "r1"), Some("x".into()));
        assert!(m.instances[0].failure_lines.is_empty());
        assert!(m.outbox.is_empty());
    }
}
