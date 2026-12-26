//! Switching instance keeps the open DAG, run and page where the new
//! instance has them, and drops them where it doesn't.

use std::cell::Cell;

use crate::airflow::client::ClientError;
use crate::handlers::log::source_map;
use crate::logic::nav::resolve_on_switch;
use crate::model::{
    CodeState, InstanceState, LogState, Model, Resume, RunCheck, Screen, Toast, WorkerCommand,
};
use crate::services::instance::Request;

/// Moves to another instance. The screens that show a DAG stay when the new
/// instance has it. They load again from the new instance, and wait for it
/// when it hasn't answered yet.
pub fn switch_instance(model: &mut Model, index: usize) {
    if index >= model.instances.len() || index == model.selected {
        return;
    }
    model.select_instance(index);
    let mut stack = model.nav.active_stack().to_vec();
    for screen in &mut stack {
        if let Screen::DagDetails { cursor, scroll, .. } = screen {
            *cursor = Default::default();
            *scroll = 0;
        }
    }
    model.nav.replace_stack(stack);
    model.ui.reset_panel();
    model.ui.pending_run = None;
    model.log = LogState::default();
    model.code = CodeState::default();
    model.resume = Some(Resume::default());
    resume(model);
    // The background lane is first come, first served: the lines on screen go before the prefetch
    if model.selected_is_live() {
        crate::handlers::failure::request_lines(model);
    }
    model.prefetch_if_live();
}

/// Checks the kept screens against the selected instance's data and sends
/// what they still need. Called after a switch, and again when the instance
/// sends its DAG list or answers about a run. Only the active tab is checked:
/// the others hold just their root, which belongs to the whole instance.
pub fn resume(model: &mut Model) {
    let Some(mut sent) = model.resume.take() else {
        return;
    };
    let Some(instance) = model.instances.get(model.selected) else {
        return;
    };
    let unknown = Cell::new(false);
    let note = |answer: Option<bool>| {
        if answer.is_none() {
            unknown.set(true);
        }
        answer
    };
    let (stack, toast) = resolve_on_switch(
        model.nav.active_stack(),
        &instance.name,
        &|dag_id| note(dag_known(instance, dag_id)),
        &|dag_id, run_id| note(run_known(instance, &sent, dag_id, run_id)),
    );
    let dropped = stack != model.nav.active_stack();
    model.nav.replace_stack(stack);
    if let Some(message) = toast {
        model.ui.toasts.push(Toast::info(message));
    }
    if dropped {
        model.reload_base_screen();
    }
    send_loads(model, &mut sent);
    if unknown.get() {
        model.resume = Some(sent);
    }
}

/// The target's answer about a run of the kept log screen. `None` is "found".
pub fn run_answered(model: &mut Model, dag_id: &str, run_id: &str, error: Option<&ClientError>) {
    let Some(sent) = &mut model.resume else {
        return;
    };
    let check = match error {
        None => RunCheck::Found,
        Some(ClientError::NotFound) => RunCheck::Missing,
        Some(_) => RunCheck::Failed,
    };
    sent.runs
        .insert((dag_id.to_string(), run_id.to_string()), check);
    if let Some(error) = error.filter(|_| check == RunCheck::Failed) {
        let log = model.nav.active_stack().iter().find_map(|s| match s {
            Screen::TaskLog { key, try_number } if key.run_id == run_id => {
                Some((key.clone(), *try_number))
            }
            _ => None,
        });
        if let Some((key, try_number)) = log {
            crate::handlers::log::apply_error(model, &key, try_number, error);
        }
    }
    resume(model);
}

fn dag_known(instance: &InstanceState, dag_id: &str) -> Option<bool> {
    if instance.dags.iter().any(|d| d.dag_id == dag_id) {
        Some(true)
    } else if instance.last_refreshed.is_some() && !instance.cached {
        Some(false)
    } else {
        None
    }
}

fn run_known(instance: &InstanceState, sent: &Resume, dag_id: &str, run_id: &str) -> Option<bool> {
    match sent.runs.get(&(dag_id.to_string(), run_id.to_string())) {
        Some(RunCheck::Found | RunCheck::Failed) => return Some(true),
        Some(RunCheck::Missing) => return Some(false),
        _ => {}
    }
    instance
        .details
        .get(dag_id)
        .is_some_and(|d| d.runs.iter().any(|r| r.dag_run_id == run_id))
        .then_some(true)
}

/// Asks the selected instance for what the kept screens show. Each kind of
/// load goes out once per switch.
fn send_loads(model: &mut Model, sent: &mut Resume) -> Option<()> {
    let dag_id = model.nav.active_stack().iter().find_map(|s| match s {
        Screen::DagDetails { dag_id, .. } | Screen::Code { dag_id, .. } => Some(dag_id.clone()),
        Screen::TaskLog { key, .. } => Some(key.dag_id.clone()),
        _ => None,
    })?;
    let dag = model
        .selected_instance()?
        .dags
        .iter()
        .find(|d| d.dag_id == dag_id)?;
    let (fileloc, file_token) = (dag.fileloc.clone(), dag.file_token.clone());
    if !sent.dag_loaded {
        sent.dag_loaded = true;
        model.request_dag_loads(dag_id.clone());
        model.request_visible_tis();
    }
    let has = |wanted: fn(&Screen) -> bool| model.nav.active_stack().iter().any(wanted);
    if !sent.code_loaded && has(|s| matches!(s, Screen::Code { .. })) {
        sent.code_loaded = true;
        model.code = CodeState::new(fileloc, source_map(model));
        model.outbox.push(WorkerCommand::Send {
            instance: model.selected,
            request: Request::LoadSource { dag_id, file_token },
        });
    }
    let log_key = model.nav.active_stack().iter().find_map(|s| match s {
        Screen::TaskLog { key, .. } => Some(key.clone()),
        _ => None,
    });
    if let Some(key) = log_key {
        let id = (key.dag_id.clone(), key.run_id.clone());
        let check = sent.runs.get(&id).copied();
        let loaded = run_known(model.selected_instance()?, sent, &key.dag_id, &key.run_id)
            == Some(true)
            && check != Some(RunCheck::Failed);
        if loaded && !sent.log_loaded {
            sent.log_loaded = true;
            let dag_file = model.dag_file(&key.dag_id);
            model.log = LogState::new(source_map(model), None, dag_file);
            model.request_log();
        } else if !loaded && check.is_none() {
            sent.runs.insert(id, RunCheck::Asked);
            model.outbox.push(WorkerCommand::Send {
                instance: model.selected,
                request: Request::LoadRun {
                    dag_id: key.dag_id,
                    run_id: key.run_id,
                },
            });
        }
    }
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::airflow::client::ClientError;
    use crate::airflow::client::TiKey;
    use crate::airflow::types::{Dag, DagRun};
    use crate::config::Config;
    use crate::handlers::responses::apply;
    use crate::model::{
        CodeState, DetailsState, GridCursor, LogState, Screen, Tab, ToastKind, WorkerCommand,
    };
    use crate::services::instance::{Request, RequestKey, Response, ResponseBody};

    const YAML: &str = "instances:\n  - name: alpha\n    kind: airflow\n    url: http://a:1\n    username: u\n    password: p\n  - name: beta\n    kind: airflow\n    url: http://b:1\n    username: u\n    password: p\n";

    fn model() -> Model {
        Model::from_config(
            &Config::from_yaml(YAML, &|_| None).unwrap(),
            crate::logic::zone::Tz::UTC,
        )
    }

    fn dag(id: &str) -> Dag {
        serde_json::from_value(serde_json::json!({
            "dag_id": id, "is_paused": false, "fileloc": format!("/dags/{id}.py"),
            "file_token": format!("tok-{id}"),
        }))
        .unwrap()
    }

    fn run(id: &str) -> DagRun {
        serde_json::from_value(serde_json::json!({
            "dag_id": "etl", "dag_run_id": id, "state": "success",
            "logical_date": "2026-11-28T00:00:00Z", "run_type": "scheduled",
        }))
        .unwrap()
    }

    fn loaded(m: &mut Model, instance: usize, dags: &[&str]) {
        m.instances[instance].dags = dags.iter().map(|d| dag(d)).collect();
        m.instances[instance].last_refreshed = Some(m.now);
    }

    fn details(dag_id: &str) -> Screen {
        Screen::DagDetails {
            dag_id: dag_id.into(),
            cursor: GridCursor::Cell { task: 1, run: 2 },
            scroll: 3,
        }
    }

    fn fresh_details(dag_id: &str) -> Screen {
        Screen::DagDetails {
            dag_id: dag_id.into(),
            cursor: GridCursor::None,
            scroll: 0,
        }
    }

    fn task_log(dag_id: &str, run_id: &str) -> Screen {
        Screen::TaskLog {
            key: TiKey {
                dag_id: dag_id.into(),
                run_id: run_id.into(),
                task_id: "t".into(),
                map_index: None,
            },
            try_number: 1,
        }
    }

    fn code(dag_id: &str) -> Screen {
        Screen::Code {
            dag_id: dag_id.into(),
            scroll: 4,
            selected_import: None,
            focus_imports: false,
        }
    }

    fn sent(m: &mut Model) -> Vec<(usize, Request)> {
        std::mem::take(&mut m.outbox)
            .into_iter()
            .filter_map(|c| match c {
                WorkerCommand::Send { instance, request } => Some((instance, request)),
                _ => None,
            })
            .collect()
    }

    fn names(requests: &[(usize, Request)]) -> Vec<String> {
        requests
            .iter()
            .map(|(i, r)| format!("{i}:{}", format!("{r:?}").split([' ', '(']).next().unwrap()))
            .collect()
    }

    fn toasts(m: &Model) -> Vec<String> {
        m.ui.toasts.iter().map(|t| t.message.clone()).collect()
    }

    fn reply(m: &mut Model, instance: usize, body: ResponseBody) {
        apply(m, Response { instance, body });
    }

    fn old_log(m: &mut Model) {
        m.log = LogState::default();
        m.log.lines = vec!["alpha's log line".into()];
        m.log.loaded = true;
    }

    #[test]
    fn the_open_dag_stays_open_on_an_instance_that_has_it() {
        let mut m = model();
        loaded(&mut m, 0, &["etl"]);
        loaded(&mut m, 1, &["etl", "other"]);
        m.nav.push(details("etl"));
        switch_instance(&mut m, 1);
        assert_eq!(m.selected, 1);
        assert_eq!(
            m.nav.active_stack()[1],
            fresh_details("etl"),
            "no cursor from alpha's runs"
        );
        assert!(toasts(&m).is_empty());
        let requests = sent(&mut m);
        assert_eq!(
            names(&requests),
            ["1:LoadDagDetails", "1:LoadDagWarnings", "1:LoadRuns"]
        );
        assert!(m.resume.is_none(), "nothing is left to wait for");
    }

    #[test]
    fn a_dag_the_new_instance_lacks_drops_back_to_the_list_with_a_toast() {
        let mut m = model();
        loaded(&mut m, 0, &["etl"]);
        loaded(&mut m, 1, &["other"]);
        m.nav.push(details("etl"));
        m.nav.push(task_log("etl", "r1"));
        old_log(&mut m);
        switch_instance(&mut m, 1);
        assert_eq!(m.nav.active_stack().len(), 1);
        assert_eq!(toasts(&m), ["etl isn't on beta"]);
        assert_eq!(m.ui.toasts[0].kind, ToastKind::Info);
        assert!(sent(&mut m).is_empty());
        assert!(m.log.lines.is_empty());
    }

    #[test]
    fn an_unloaded_target_keeps_the_screens_until_its_list_arrives() {
        let mut m = model();
        loaded(&mut m, 0, &["etl"]);
        m.nav.push(details("etl"));
        m.nav.push(task_log("etl", "r1"));
        old_log(&mut m);
        switch_instance(&mut m, 1);
        assert_eq!(m.nav.active_stack().len(), 3);
        assert!(
            sent(&mut m).is_empty(),
            "nothing to ask a DAG list that hasn't loaded"
        );
        assert!(
            m.log.lines.is_empty() && !m.log.loaded,
            "alpha's log is gone"
        );
        assert!(m.resume.is_some());

        reply(
            &mut m,
            1,
            ResponseBody::DagList {
                dags: vec![dag("etl")],
                import_errors: vec![],
            },
        );
        let requests = names(&sent(&mut m));
        assert!(
            requests.contains(&"1:LoadDagDetails".to_string()),
            "{requests:?}"
        );
        assert!(requests.contains(&"1:LoadRun".to_string()), "{requests:?}");
        assert!(
            !requests.contains(&"1:LoadLog".to_string()),
            "the run isn't confirmed yet: {requests:?}"
        );
        assert_eq!(m.nav.active_stack().len(), 3);
        assert!(m.resume.is_some());
    }

    #[test]
    fn an_unloaded_target_without_the_dag_drops_the_screens_when_its_list_arrives() {
        let mut m = model();
        loaded(&mut m, 0, &["etl"]);
        m.nav.push(details("etl"));
        switch_instance(&mut m, 1);
        reply(
            &mut m,
            1,
            ResponseBody::DagList {
                dags: vec![dag("other")],
                import_errors: vec![],
            },
        );
        assert_eq!(m.nav.active_stack().len(), 1);
        assert_eq!(toasts(&m), ["etl isn't on beta"]);
        assert!(m.resume.is_none());
    }

    #[test]
    fn a_cached_list_that_lacks_the_dag_is_not_proof() {
        let mut m = model();
        loaded(&mut m, 0, &["etl"]);
        loaded(&mut m, 1, &["other"]);
        m.instances[1].cached = true;
        m.nav.push(details("etl"));
        switch_instance(&mut m, 1);
        assert_eq!(m.nav.active_stack().len(), 2);
        reply(
            &mut m,
            1,
            ResponseBody::DagList {
                dags: vec![dag("etl")],
                import_errors: vec![],
            },
        );
        assert_eq!(m.nav.active_stack().len(), 2);
        assert!(toasts(&m).is_empty());
    }

    fn log_kept_on_beta() -> Model {
        let mut m = model();
        loaded(&mut m, 0, &["etl"]);
        loaded(&mut m, 1, &["etl"]);
        m.nav.push(details("etl"));
        m.nav.push(task_log("etl", "r1"));
        old_log(&mut m);
        m
    }

    fn lookups(requests: &[(usize, Request)]) -> Vec<(usize, String)> {
        requests
            .iter()
            .filter_map(|(i, r)| match r {
                Request::LoadRun { run_id, .. } => Some((*i, run_id.clone())),
                _ => None,
            })
            .collect()
    }

    fn log_loads(requests: &[(usize, Request)]) -> Vec<(usize, String)> {
        requests
            .iter()
            .filter_map(|(i, r)| match r {
                Request::LoadLog { key, .. } => Some((*i, key.run_id.clone())),
                _ => None,
            })
            .collect()
    }

    fn run_reply(m: &mut Model, error: Option<ClientError>) {
        let body = match error {
            None => ResponseBody::Run {
                dag_id: "etl".into(),
                run_id: "r1".into(),
            },
            Some(error) => ResponseBody::Error {
                request: RequestKey::Run {
                    dag_id: "etl".into(),
                    run_id: "r1".into(),
                },
                error,
            },
        };
        reply(m, 1, body);
    }

    #[test]
    fn the_log_reloads_once_the_target_confirms_the_run() {
        let mut m = log_kept_on_beta();
        switch_instance(&mut m, 1);
        let first = sent(&mut m);
        assert_eq!(lookups(&first), [(1, "r1".to_string())]);
        assert!(log_loads(&first).is_empty());
        assert!(m.log.lines.is_empty() && !m.log.loaded);

        run_reply(&mut m, None);
        assert_eq!(log_loads(&sent(&mut m)), [(1, "r1".to_string())]);
        assert!(m.log.pending);
        assert!(m.resume.is_none());
        assert_eq!(m.nav.active_stack().len(), 3);
        assert!(toasts(&m).is_empty());
    }

    #[test]
    fn an_old_run_that_is_not_on_the_newest_page_survives_the_switch() {
        let mut m = log_kept_on_beta();
        m.instances[1].details.insert(
            "etl".into(),
            DetailsState {
                runs: vec![run("r9"), run("r8")],
                ..Default::default()
            },
        );
        switch_instance(&mut m, 1);
        reply(
            &mut m,
            1,
            ResponseBody::Runs {
                dag_id: "etl".into(),
                runs: vec![run("r9"), run("r8")],
                made_last: Vec::new(),
            },
        );
        run_reply(&mut m, None);
        assert_eq!(m.nav.active_stack().len(), 3);
        assert!(toasts(&m).is_empty());
        assert!(m.log.pending, "its log is loading");
    }

    #[test]
    fn a_404_for_the_run_drops_the_log_with_the_toast() {
        let mut m = log_kept_on_beta();
        switch_instance(&mut m, 1);
        sent(&mut m);
        run_reply(&mut m, Some(ClientError::NotFound));
        assert_eq!(m.nav.active_stack().len(), 2);
        assert_eq!(m.nav.active_stack()[1], fresh_details("etl"));
        assert_eq!(toasts(&m), ["That run isn't on beta"]);
        assert!(log_loads(&sent(&mut m)).is_empty());
        assert!(m.resume.is_none());
    }

    #[test]
    fn a_failed_lookup_keeps_the_log_screen_with_an_error() {
        let mut m = log_kept_on_beta();
        switch_instance(&mut m, 1);
        sent(&mut m);
        run_reply(
            &mut m,
            Some(ClientError::Http {
                status: 500,
                body: "boom".into(),
            }),
        );
        assert_eq!(m.nav.active_stack().len(), 3);
        assert!(toasts(&m).is_empty());
        assert!(m.log.error.is_some(), "the screen says why it has no log");
        assert!(!m.log.pending);
        assert!(log_loads(&sent(&mut m)).is_empty());
        assert!(m.resume.is_none());
    }

    #[test]
    fn a_switch_asks_for_the_targets_grid_at_once_and_shows_none_of_the_old_data() {
        let mut m = model();
        loaded(&mut m, 0, &["etl"]);
        loaded(&mut m, 1, &["etl"]);
        m.instances[0].details.insert(
            "etl".into(),
            DetailsState {
                runs: vec![run("old1")],
                ..Default::default()
            },
        );
        m.instances[1].details.insert(
            "etl".into(),
            DetailsState {
                runs: vec![run("new1"), run("new0")],
                ..Default::default()
            },
        );
        m.nav.push(details("etl"));
        switch_instance(&mut m, 1);
        let grids: Vec<_> = sent(&mut m)
            .into_iter()
            .filter_map(|(i, r)| match r {
                Request::LoadGridTis { dag_id, run_ids } => Some((i, dag_id, run_ids)),
                _ => None,
            })
            .collect();
        assert_eq!(
            grids,
            [(
                1,
                "etl".to_string(),
                vec!["new1".to_string(), "new0".to_string()]
            )]
        );
        let shown: Vec<_> = m
            .details("etl")
            .unwrap()
            .runs
            .iter()
            .map(|r| r.dag_run_id.as_str())
            .collect();
        assert_eq!(shown, ["new1", "new0"]);
        assert_eq!(m.nav.active_stack()[1], fresh_details("etl"));
    }

    #[test]
    fn runs_arriving_under_a_kept_log_load_the_grid_below_it() {
        let mut m = log_kept_on_beta();
        switch_instance(&mut m, 1);
        sent(&mut m);
        reply(
            &mut m,
            1,
            ResponseBody::Runs {
                dag_id: "etl".into(),
                runs: vec![run("r1")],
                made_last: Vec::new(),
            },
        );
        assert!(
            sent(&mut m)
                .iter()
                .any(|(i, r)| *i == 1 && matches!(r, Request::LoadGridTis { .. }))
        );
    }

    #[test]
    fn a_run_already_loaded_on_the_target_reloads_the_log_at_once() {
        let mut m = model();
        loaded(&mut m, 0, &["etl"]);
        loaded(&mut m, 1, &["etl"]);
        m.instances[1].details.insert(
            "etl".into(),
            DetailsState {
                runs: vec![run("r1")],
                ..Default::default()
            },
        );
        m.nav.push(details("etl"));
        m.nav.push(task_log("etl", "r1"));
        switch_instance(&mut m, 1);
        assert!(
            sent(&mut m)
                .iter()
                .any(|(i, r)| *i == 1 && matches!(r, Request::LoadLog { .. }))
        );
        assert!(m.resume.is_none());
    }

    #[test]
    fn the_code_screen_reloads_the_source_from_the_target() {
        let mut m = model();
        loaded(&mut m, 0, &["etl"]);
        loaded(&mut m, 1, &["etl"]);
        m.nav.push(details("etl"));
        m.nav.push(code("etl"));
        m.code = CodeState::new("/alpha/etl.py".into(), None);
        m.code.loaded = true;
        switch_instance(&mut m, 1);
        assert!(!m.code.loaded);
        assert_eq!(m.code.fileloc, "/dags/etl.py");
        let sources: Vec<_> = sent(&mut m)
            .into_iter()
            .filter_map(|(i, r)| match r {
                Request::LoadSource { dag_id, file_token } => Some((i, dag_id, file_token)),
                _ => None,
            })
            .collect();
        assert_eq!(sources, [(1, "etl".to_string(), "tok-etl".to_string())]);
    }

    #[test]
    fn an_instance_wide_screen_under_a_dropped_dag_screen_reloads() {
        let mut m = model();
        loaded(&mut m, 0, &["etl"]);
        loaded(&mut m, 1, &["other"]);
        m.now = jiff::Timestamp::now();
        m.open_tab(Tab::Schedule);
        *m.nav.base_mut() = Screen::Today {
            start: m.now - jiff::SignedDuration::from_hours(3),
            cell_minutes: 15,
            scroll_row: 3,
        };
        m.nav.push(details("etl"));
        m.outbox.clear();
        switch_instance(&mut m, 1);
        assert_eq!(m.nav.tab(), Tab::Schedule);
        assert!(matches!(m.nav.base(), Screen::Today { scroll_row: 0, .. }));
        assert!(
            sent(&mut m)
                .iter()
                .any(|(i, r)| *i == 1 && matches!(r, Request::LoadToday { .. }))
        );
        assert_eq!(toasts(&m), ["etl isn't on beta"]);
    }

    #[test]
    fn switching_to_the_same_instance_changes_nothing() {
        let mut m = model();
        loaded(&mut m, 0, &["etl"]);
        m.nav.push(details("etl"));
        switch_instance(&mut m, 0);
        assert_eq!(m.nav.active_stack()[1], details("etl"));
        assert!(m.outbox.is_empty());
        assert!(m.resume.is_none());
    }

    #[test]
    fn a_second_switch_starts_over() {
        let mut m = model();
        loaded(&mut m, 0, &["etl"]);
        m.nav.push(details("etl"));
        switch_instance(&mut m, 1);
        switch_instance(&mut m, 0);
        assert_eq!(m.nav.active_stack().len(), 2);
        assert!(toasts(&m).is_empty());
    }

    #[test]
    fn switching_instance_keeps_the_tab_and_its_place() {
        let mut m = model();
        loaded(&mut m, 0, &["etl"]);
        loaded(&mut m, 1, &["etl"]);
        m.open_tab(Tab::Schedule);
        let Screen::Today { start, .. } = m.nav.base_mut() else {
            panic!("{:?}", m.nav.base());
        };
        *start -= jiff::SignedDuration::from_hours(5);
        let window = m.nav.base().clone();
        m.outbox.clear();
        switch_instance(&mut m, 1);
        assert_eq!(m.nav.tab(), Tab::Schedule);
        assert_eq!(*m.nav.base(), window, "Today keeps its window");
        assert!(
            sent(&mut m)
                .iter()
                .any(|(i, r)| *i == 1 && matches!(r, Request::LoadToday { .. }))
        );

        m.open_tab(Tab::Variables);
        m.outbox.clear();
        switch_instance(&mut m, 0);
        assert_eq!(m.nav.tab(), Tab::Variables);
        assert_eq!(*m.nav.base(), Screen::Variables { selected: 0 });
        assert_eq!(names(&sent(&mut m)), ["0:LoadVariables"]);

        m.open_tab(Tab::Schedule);
        m.nav.push(details("etl"));
        switch_instance(&mut m, 1);
        assert_eq!(m.nav.tab(), Tab::Schedule);
        assert_eq!(m.nav.active_stack(), [window, fresh_details("etl")]);
        for tab in [Tab::Dags, Tab::Variables, Tab::Connections] {
            assert_eq!(m.nav.stack(tab).len(), 1, "{tab:?} sits at its root");
        }
        assert!(toasts(&m).is_empty());
    }

    #[test]
    fn a_switch_asks_for_failure_lines_of_a_loaded_instance_at_once() {
        let mut m = model();
        loaded(&mut m, 1, &["etl"]);
        let failed: DagRun = serde_json::from_value(serde_json::json!({
            "dag_id": "etl", "dag_run_id": "r9", "state": "failed", "run_type": "scheduled",
            "logical_date": "2026-11-28T00:00:00Z", "end_date": "2026-11-28T01:00:00Z",
        }))
        .unwrap();
        m.instances[1]
            .recent_runs
            .insert("etl".into(), vec![failed]);
        switch_instance(&mut m, 1);
        let background: Vec<(usize, Request)> = std::mem::take(&mut m.outbox)
            .into_iter()
            .filter_map(|c| match c {
                WorkerCommand::Background { instance, request } => Some((instance, request)),
                _ => None,
            })
            .collect();
        let lines = background.iter().position(|(i, r)| *i == 1
                && matches!(r, Request::LoadFailedTask { dag_id, run_id } if dag_id == "etl" && run_id == "r9"));
        let prefetch = background.iter().position(|(_, r)| {
            matches!(
                r,
                Request::LoadToday { .. } | Request::LoadVariables | Request::LoadConnections
            )
        });
        assert!(lines.is_some() && prefetch.is_some(), "{background:?}");
        assert!(
            lines < prefetch,
            "the lines on screen go before the prefetch: {background:?}"
        );

        let mut m = model();
        m.instances[1].dags = vec![dag("etl")];
        switch_instance(&mut m, 1);
        assert!(
            !m.outbox
                .iter()
                .any(|c| matches!(c, WorkerCommand::Background { .. })),
            "an instance without a list waits for it"
        );
    }
}
