//! `Y`: copy a summary of a DAG or a broken file for an LLM. The worker gathers
//! what Airflow knows; the answer is joined here with what the local files need.

use std::collections::{HashSet, VecDeque};
use std::path::{Path, PathBuf};

use crate::airflow::types::{ImportError, RunState};
use crate::handlers::log::source_map_of;
use crate::logic::dag_list::{ListRow, import_summary};
use crate::logic::format::zone_label;
use crate::logic::imports::{Comparison, compare, local_imports_from};
use crate::logic::llm::needs::scan;
use crate::logic::llm::render::{
    DagContext, FileContext, Scanned, render_broken_file, render_dag_capped,
};
use crate::logic::paths::infer_remote_dags;
use crate::logic::web_url::{path_for, without_userinfo};
use crate::model::llm::{CopyJob, CopyOf, LlmBrokenFile, LlmBundle, LocalDags};
use crate::model::{
    GridCursor, InstanceState, Model, Screen, TerminalRequest, Toast, WorkerCommand,
};
use crate::services::instance::Request;

/// The most local files the needs scan reads, the DAG file included.
const MAX_FILES: usize = 50;

/// `Y` on the DAG list or the details page: asks the selected instance for a gather.
pub fn start(model: &mut Model) {
    let Some((request, name)) = gather_request(model) else {
        return;
    };
    model.outbox.push(WorkerCommand::Send {
        instance: model.selected,
        request,
    });
    model
        .ui
        .toasts
        .push(Toast::info(format!("Gathering {name}…")));
}

/// The request for the row or page on screen, and the name the toasts use.
fn gather_request(model: &Model) -> Option<(Request, String)> {
    let dag = |dag_id: String, focus_run, focus_task| {
        let request = Request::GatherForLlm {
            dag_id: dag_id.clone(),
            focus_run,
            focus_task,
        };
        (request, dag_id)
    };
    match model.nav.base() {
        Screen::DagDetails { dag_id, cursor, .. } => {
            let (run, task) = focus(model, dag_id, *cursor);
            Some(dag(dag_id.clone(), run, task))
        }
        Screen::DagList { .. } => match model.selected_row()? {
            ListRow::Dag(row) => Some(dag(row.dag_id, None, None)),
            ListRow::BrokenFile { file, .. } => {
                let instance = model.selected_instance()?;
                let remote = instance.remote_dags.as_deref();
                let error = instance
                    .import_errors
                    .iter()
                    .find(|e| import_summary(e, remote).file == file)?;
                let request = Request::GatherBrokenFileForLlm {
                    filename: error.filename.clone(),
                };
                Some((request, file))
            }
        },
        _ => None,
    }
}

/// The failed run under the details cursor, and the task of a cell in it.
fn focus(model: &Model, dag_id: &str, cursor: GridCursor) -> (Option<String>, Option<String>) {
    let failed = model.details(dag_id).and_then(|state| {
        let run = state.runs.get(cursor.run()?)?;
        matches!(run.state, RunState::Failed).then_some((state, run))
    });
    let Some((state, run)) = failed else {
        return (None, None);
    };
    let task = match cursor {
        GridCursor::Cell { task, .. } => state.order.get(task).cloned(),
        _ => None,
    };
    (Some(run.dag_run_id.clone()), task)
}

/// A gather's answer from `instance`, which may no longer be the selected one.
/// Its text is written off the UI thread, then `on_written` copies it.
pub fn on_bundle(model: &mut Model, instance: usize, bundle: LlmBundle) {
    let Some(state) = model.instances.get(instance) else {
        return;
    };
    let fileloc = bundle.details.dag.fileloc.clone();
    let import_error = state
        .import_errors
        .iter()
        .find(|e| e.filename == fileloc)
        .cloned();
    let of = CopyOf::Dag {
        web_url: web_url(model, instance, &bundle.dag_id),
        import_error,
        bundle: Box::new(bundle),
    };
    queue(model, instance, &fileloc, of);
}

/// A broken file's answer from `instance`, written against that instance's
/// import error for the same file. When it is gone since the ask, nothing is copied.
pub fn on_broken_file(model: &mut Model, instance: usize, answer: LlmBrokenFile) {
    let error = model.instances.get(instance).and_then(|state| {
        let error = state
            .import_errors
            .iter()
            .find(|e| e.filename == answer.filename)?;
        let name = import_summary(error, state.remote_dags.as_deref()).file;
        Some((error.clone(), name))
    });
    let Some((import_error, name)) = error else {
        model
            .ui
            .toasts
            .push(Toast::info("That import error is gone."));
        return;
    };
    let file = import_error.filename.clone();
    let of = CopyOf::BrokenFile {
        answer: Box::new(answer),
        import_error,
        name,
    };
    queue(model, instance, &file, of);
}

/// Queues `of` with what its text takes from the app now. `file` is the deployed
/// file the text is about.
fn queue(model: &mut Model, instance: usize, file: &str, of: CopyOf) {
    let Some(state) = model.instances.get(instance) else {
        return;
    };
    let job = CopyJob {
        instance,
        of,
        instance_name: state.name.clone(),
        mwaa: state.mwaa,
        tz: model.tz,
        zone: zone_label(model.tz, model.local_tz, model.now),
        now: model.now,
        remote_root: remote_root(state, file),
        local: local_dags(model, instance),
    };
    model.to_copy.push(job);
}

/// A queued copy's text, and the name its toast uses. It reads the local DAG
/// files, so the app runs it off the UI thread.
pub fn write_text(job: CopyJob) -> (String, String) {
    let checkout = job.local.as_ref().map(Checkout);
    match &job.of {
        CopyOf::Dag {
            bundle,
            web_url,
            import_error,
        } => {
            let text = dag_text(
                &job,
                checkout.as_ref(),
                bundle,
                web_url.as_deref(),
                import_error.as_ref(),
            );
            (text, bundle.dag_id.clone())
        }
        CopyOf::BrokenFile {
            answer,
            import_error,
            name,
        } => {
            let text = file_text(&job, checkout.as_ref(), answer, import_error);
            (text, name.clone())
        }
    }
}

fn dag_text(
    job: &CopyJob,
    checkout: Option<&Checkout>,
    bundle: &LlmBundle,
    web_url: Option<&str>,
    import_error: Option<&ImportError>,
) -> String {
    let fileloc = &bundle.details.dag.fileloc;
    let remote_root = job.remote_root.as_deref();
    let local = checkout.and_then(|c| Some((c, c.read(fileloc)?)));
    let (comparison, files, scanned, local_file) = match (local, &bundle.source) {
        (Some((checkout, (path, text))), deployed) => {
            let comparison = deployed
                .as_ref()
                .ok()
                .map(|deployed| compare(deployed, Some(&text)));
            let local_file = checkout.file_label(&path);
            let files = checkout.with_imports(path, text);
            let scanned = Scanned::Local(files.len());
            (comparison, files, scanned, Some(local_file))
        }
        (None, Ok(deployed)) => {
            let path = relative(fileloc, remote_root).unwrap_or_else(|| fileloc.clone());
            let files = vec![(path, deployed.clone())];
            (
                Some(Comparison::NoLocal),
                files,
                Scanned::DeployedOnly,
                None,
            )
        }
        (None, Err(_)) => (
            Some(Comparison::NoLocal),
            Vec::new(),
            Scanned::Nothing,
            None,
        ),
    };
    let imports = imports_of(&files, local_file.is_some());
    let needs = scan(&files);
    let local_root = checkout.map(Checkout::root_label);
    render_dag_capped(&DagContext {
        bundle,
        instance: &job.instance_name,
        mwaa: job.mwaa,
        tz: job.tz,
        zone: &job.zone,
        now: job.now,
        web_url,
        local_root: local_root.as_deref(),
        remote_root,
        local_file: local_file.as_deref(),
        imports: &imports,
        comparison,
        needs: &needs,
        scanned,
        import_error,
    })
    .text
}

fn file_text(
    job: &CopyJob,
    checkout: Option<&Checkout>,
    answer: &LlmBrokenFile,
    error: &ImportError,
) -> String {
    let local = checkout.and_then(|c| Some((c, c.read(&error.filename)?)));
    let (files, scanned, local_file) = match local {
        Some((checkout, (path, text))) => {
            let local_file = checkout.file_label(&path);
            let files = checkout.with_imports(path, text);
            let scanned = Scanned::Local(files.len());
            (files, scanned, Some(local_file))
        }
        None => (Vec::new(), Scanned::Nothing, None),
    };
    let imports = imports_of(&files, local_file.is_some());
    let needs = scan(&files);
    let local_root = checkout.map(Checkout::root_label);
    render_broken_file(&FileContext {
        answer,
        import_error: error,
        instance: &job.instance_name,
        mwaa: job.mwaa,
        tz: job.tz,
        zone: &job.zone,
        now: job.now,
        local_root: local_root.as_deref(),
        remote_root: job.remote_root.as_deref(),
        local_file: local_file.as_deref(),
        imports: &imports,
        local_exists: matches!(scanned, Scanned::Local(_)),
        needs: &needs,
        scanned,
    })
    .text
}

/// The labels of the local files a scan reached after the DAG file, which is
/// first. Empty when the scan was not of local files.
fn imports_of(files: &[(String, String)], local: bool) -> Vec<String> {
    if !local {
        return Vec::new();
    }
    files
        .iter()
        .skip(1)
        .map(|(label, _)| label.clone())
        .collect()
}

/// A copy's text, written off the UI thread: copies it and says so.
pub fn on_written(model: &mut Model, text: String, name: &str) {
    let kb = text.len().div_ceil(1024);
    model.ui.terminal_requests.push(TerminalRequest::Copy(text));
    model
        .ui
        .toasts
        .push(Toast::info(format!("Copied {kb} KB about {name}")));
}

/// Where the instance keeps its DAG files: its `remote_dags`, else the folder all
/// its DAG files share, else `file`'s own folder. Traceback frames outside it
/// count as library frames and are left out of the text.
fn remote_root(state: &InstanceState, file: &str) -> Option<String> {
    let filelocs = || {
        state
            .dags
            .iter()
            .map(|d| d.fileloc.clone())
            .collect::<Vec<_>>()
    };
    state
        .remote_dags
        .clone()
        .or_else(|| infer_remote_dags(&filelocs()))
        .or_else(|| {
            let folder = Path::new(file).parent()?.to_string_lossy().into_owned();
            (!folder.is_empty()).then_some(folder)
        })
}

fn relative(path: &str, root: Option<&str>) -> Option<String> {
    let rest = path.strip_prefix(root?.trim_end_matches('/'))?;
    rest.strip_prefix('/').map(str::to_string)
}

/// The DAG's grid in the web UI, with no user or password. MWAA needs a login
/// from this session for its host.
fn web_url(model: &Model, instance: usize, dag_id: &str) -> Option<String> {
    let state = model.instances.get(instance)?;
    let origin = if state.mwaa {
        model.web.origin_if_logged_in(instance, model.now)?
    } else {
        state.web_base.as_deref()?
    };
    let page = Screen::DagDetails {
        dag_id: dag_id.to_string(),
        cursor: GridCursor::None,
        scroll: 0,
    };
    Some(format!("{}{}", without_userinfo(origin), path_for(&page)))
}

fn local_dags(model: &Model, instance: usize) -> Option<LocalDags> {
    let map = source_map_of(model, instance)?;
    let dags = model.instances.get(instance)?.source.as_ref()?.dags.clone();
    Some(LocalDags {
        map,
        dags,
        home: dirs::home_dir(),
    })
}

/// Reads an instance's DAG files on this machine.
struct Checkout<'a>(&'a LocalDags);

impl Checkout<'_> {
    /// The local copy of a deployed file, and its text.
    fn read(&self, deployed: &str) -> Option<(PathBuf, String)> {
        let path = self.0.map.to_local(deployed).filter(|p| p.is_file())?;
        let text = read_lossy(&path)?;
        Some((path, text))
    }

    /// `first` and the local files it imports, all the way down, breadth-first,
    /// as (path for the text, text). Each file is read once, and at most `MAX_FILES`.
    fn with_imports(&self, first: PathBuf, text: String) -> Vec<(String, String)> {
        let dags = &self.0.dags;
        let mut seen = HashSet::from([identity(&first)]);
        let mut queue = VecDeque::from([(first, Some(text))]);
        let mut files = Vec::new();
        while files.len() < MAX_FILES
            && let Some((path, text)) = queue.pop_front()
        {
            let Some(text) = text.or_else(|| read_lossy(&path)) else {
                continue;
            };
            let dir = path.parent().unwrap_or(dags);
            for import in local_imports_from(&text, dags, dir, &|p| p.is_file()) {
                if seen.insert(identity(&import)) {
                    queue.push_back((import, None));
                }
            }
            files.push((self.label(&path), text));
        }
        files
    }

    /// Relative to the local dags folder.
    fn label(&self, path: &Path) -> String {
        match path.strip_prefix(&self.0.dags) {
            Ok(rest) => rest.to_string_lossy().into_owned(),
            Err(_) => tilde(path, self.0.home.as_deref()),
        }
    }

    /// The path with the home folder written `~`.
    fn file_label(&self, path: &Path) -> String {
        tilde(path, self.0.home.as_deref())
    }

    fn root_label(&self) -> String {
        tilde(&self.0.dags, self.0.home.as_deref())
    }
}

/// The same file reached by two paths, such as through a symlink, is one file.
fn identity(path: &Path) -> PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

fn read_lossy(path: &Path) -> Option<String> {
    let bytes = std::fs::read(path).ok()?;
    Some(String::from_utf8_lossy(&bytes).into_owned())
}

/// `path` with the home folder written `~`, so the text never names the user's home.
fn tilde(path: &Path, home: Option<&Path>) -> String {
    match home.and_then(|home| path.strip_prefix(home).ok()) {
        Some(rest) if rest.as_os_str().is_empty() => "~".to_string(),
        Some(rest) => format!("~/{}", rest.to_string_lossy()),
        None => path.to_string_lossy().into_owned(),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::path::Path;

    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
    use serde_json::json;

    use super::*;
    use crate::airflow::client::ClientError;
    use crate::airflow::types::{Dag, ImportError};
    use crate::config::{Config, SourceConfig};
    use crate::handlers::keyboard::handle_key;
    use crate::handlers::responses::apply;
    use crate::model::{GridCursor, Screen, TerminalRequest, ToastKind, WorkerCommand};
    use crate::services::instance::{Request, RequestKey, Response, ResponseBody};
    use crate::ui::testing::details_model;

    fn press_y(m: &mut Model) {
        handle_key(m, KeyEvent::new(KeyCode::Char('Y'), KeyModifiers::SHIFT));
    }

    fn toast(m: &Model) -> String {
        m.ui.toasts
            .last()
            .map(|t| t.message.clone())
            .unwrap_or_default()
    }

    fn sent(m: &Model) -> Vec<(usize, Request)> {
        m.outbox
            .iter()
            .filter_map(|c| match c {
                WorkerCommand::Send { instance, request } => Some((*instance, request.clone())),
                _ => None,
            })
            .collect()
    }

    /// The text of the only copy queued.
    fn copied(m: &Model) -> String {
        match &m.ui.terminal_requests[..] {
            [TerminalRequest::Copy(text)] => text.clone(),
            other => panic!("{other:?}"),
        }
    }

    fn dag(fileloc: &str) -> Dag {
        serde_json::from_value(json!({
            "dag_id": "d", "is_paused": false, "fileloc": fileloc, "file_token": "t",
        }))
        .unwrap()
    }

    fn import_error(filename: &str, trace: &str) -> ImportError {
        serde_json::from_value(json!({
            "filename": filename, "stack_trace": trace, "timestamp": null,
        }))
        .unwrap()
    }

    /// DAG `d` on the DAG list, the list's only DAG.
    fn list_model() -> Model {
        let mut m = details_model();
        m.nav.pop();
        m.instances[0].dags = vec![dag("/d.py")];
        m.sync_list_selection();
        m.outbox.clear();
        m
    }

    fn bundle_at(fileloc: &str, source: &str) -> LlmBundle {
        LlmBundle {
            dag_id: "d".into(),
            version: Ok("2.10.1".into()),
            details: serde_json::from_value(json!({
                "dag_id": "d", "is_paused": false, "fileloc": fileloc, "file_token": "t",
            }))
            .unwrap(),
            tasks: Ok(vec![]),
            runs: Ok(vec![]),
            tis: Ok(vec![]),
            failures: vec![],
            history_errors: HashMap::new(),
            waiting: vec![],
            warnings: Ok(vec![]),
            events: Ok(vec![]),
            variables: Ok(vec!["known".into()]),
            connections: Ok(vec![]),
            source: Ok(source.into()),
        }
    }

    fn bundle(source: &str) -> LlmBundle {
        bundle_at("/d.py", source)
    }

    fn answer(filename: &str) -> LlmBrokenFile {
        LlmBrokenFile {
            filename: filename.into(),
            version: Ok("2.10.1".into()),
            variables: Ok(vec![]),
            connections: Ok(vec![]),
        }
    }

    fn with_source(m: &mut Model, instance: usize, dags: &Path) {
        m.instances[instance].source = Some(SourceConfig {
            dags: dags.to_path_buf(),
            remote_dags: None,
            paths: vec![],
        });
        m.instances[instance].remote_dags = Some("/".into());
    }

    fn write(dir: &Path, file: &str, text: &str) {
        let path = dir.join(file);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }

    fn two_instances() -> Model {
        let yaml = "instances:\n  - name: demo\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n  - name: other\n    kind: airflow\n    url: http://b\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, chrono_tz::Tz::UTC);
        m.now = details_model().now;
        for instance in &mut m.instances {
            instance.last_refreshed = Some(m.now);
        }
        m
    }

    #[test]
    fn y_on_a_dag_row_asks_for_a_gather_and_says_so() {
        let mut m = list_model();
        press_y(&mut m);
        assert_eq!(gather(&m), (None, None));
        assert_eq!(toast(&m), "Gathering d…");
        assert_eq!(m.ui.toasts.last().unwrap().kind, ToastKind::Info);
    }

    fn set_cursor(m: &mut Model, to: GridCursor) {
        if let Screen::DagDetails { cursor, .. } = m.nav.base_mut() {
            *cursor = to;
        }
    }

    fn gather(m: &Model) -> (Option<String>, Option<String>) {
        match &sent(m)[..] {
            [
                (
                    0,
                    Request::GatherForLlm {
                        dag_id,
                        focus_run,
                        focus_task,
                    },
                ),
            ] if dag_id == "d" => (focus_run.clone(), focus_task.clone()),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn y_on_a_failed_cell_focuses_that_run_and_task() {
        let mut m = details_model();
        set_cursor(&mut m, GridCursor::Cell { task: 0, run: 0 });
        press_y(&mut m);
        assert_eq!(gather(&m), (Some("r1".into()), Some("plain".into())));
        assert_eq!(toast(&m), "Gathering d…");
    }

    #[test]
    fn y_on_a_failed_run_column_focuses_the_run_only() {
        let mut m = details_model();
        set_cursor(&mut m, GridCursor::Run(0));
        press_y(&mut m);
        assert_eq!(gather(&m), (Some("r1".into()), None));
    }

    #[test]
    fn y_on_the_details_without_a_failed_run_under_the_cursor_has_no_focus() {
        let mut m = details_model();
        press_y(&mut m);
        assert_eq!(gather(&m), (None, None));
        let mut m = details_model();
        m.instances[0].details.get_mut("d").unwrap().runs[0].state =
            crate::airflow::types::RunState::Success;
        set_cursor(&mut m, GridCursor::Cell { task: 0, run: 0 });
        press_y(&mut m);
        assert_eq!(gather(&m), (None, None));
    }

    #[test]
    fn y_on_a_broken_file_asks_for_the_lists() {
        let mut m = list_model();
        let filename = "/opt/airflow/dags/broken.py";
        m.instances[0].import_errors = vec![import_error(filename, "Traceback\nBoom\n")];
        m.sync_list_selection();
        press_y(&mut m);
        assert!(
            matches!(&sent(&m)[..], [(0, Request::GatherBrokenFileForLlm { filename: f })] if f == filename),
            "{:?}",
            sent(&m)
        );
        assert_eq!(toast(&m), "Gathering broken.py…");
    }

    #[test]
    fn y_elsewhere_does_nothing() {
        let mut m = details_model();
        m.nav.push(Screen::Variables { selected: 0 });
        press_y(&mut m);
        assert!(sent(&m).is_empty());
    }

    /// Applies `body`, then writes each queued copy as the app's dispatch does
    /// off the UI thread, and applies its answer.
    fn feed(m: &mut Model, instance: usize, body: ResponseBody) {
        apply(m, Response { instance, body });
        for job in std::mem::take(&mut m.to_copy) {
            let (text, name) = write_text(job);
            let body = ResponseBody::LlmText { text, name };
            apply(m, Response { instance, body });
        }
    }

    fn feed_bundle(m: &mut Model, instance: usize, bundle: LlmBundle) {
        feed(m, instance, ResponseBody::ForLlm(Box::new(bundle)));
    }

    fn feed_broken(m: &mut Model, instance: usize, answer: LlmBrokenFile) {
        feed(
            m,
            instance,
            ResponseBody::BrokenFileForLlm(Box::new(answer)),
        );
    }

    #[test]
    fn the_text_is_written_off_the_ui_thread_then_copied() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "broken.py", "x = Variable.get(\"missing\")\n");
        let answers = [
            (ResponseBody::ForLlm(Box::new(bundle("x = 1\n"))), "d"),
            (
                ResponseBody::BrokenFileForLlm(Box::new(answer(BROKEN))),
                "broken.py",
            ),
        ];
        for (body, name) in answers {
            let mut m = broken_model(dir.path());
            m.ui.toasts.clear();
            apply(&mut m, Response { instance: 0, body });
            assert!(m.ui.terminal_requests.is_empty());
            assert!(m.ui.toasts.is_empty(), "{:?}", m.ui.toasts);
            let job = m.to_copy.pop().expect("a copy waits to be written");
            assert!(m.to_copy.is_empty());
            let (text, written_name) = write_text(job);
            assert_eq!(written_name, name);
            let body = ResponseBody::LlmText {
                text,
                name: written_name,
            };
            apply(&mut m, Response { instance: 0, body });
            let text = copied(&m);
            assert!(text.starts_with(&format!("# {name} · demo")), "{text}");
            let kb = text.len().div_ceil(1024);
            assert_eq!(toast(&m), format!("Copied {kb} KB about {name}"));
        }
    }

    #[test]
    fn a_bundle_is_copied_with_a_toast_naming_the_dag() {
        let mut m = details_model();
        feed_bundle(&mut m, 0, bundle("x = 1\n"));
        let text = copied(&m);
        assert!(text.starts_with("# d · demo"), "{text}");
        let kb = text.len().div_ceil(1024);
        assert_eq!(toast(&m), format!("Copied {kb} KB about d"));
        assert_eq!(m.ui.toasts.last().unwrap().kind, ToastKind::Info);
    }

    #[test]
    fn a_bundle_is_copied_after_moving_to_another_screen() {
        let mut m = details_model();
        m.nav.pop();
        m.nav.push(Screen::Variables { selected: 0 });
        feed_bundle(&mut m, 0, bundle("x = 1\n"));
        assert!(copied(&m).starts_with("# d · demo"));
    }

    #[test]
    fn a_failed_gather_toasts_and_is_recorded() {
        let keys = [
            (RequestKey::ForLlm("d".into()), "the LLM summary of d"),
            (
                RequestKey::BrokenFileForLlm("/x/broken.py".into()),
                "the LLM summary of /x/broken.py",
            ),
        ];
        for (request, what) in keys {
            let mut m = details_model();
            let body = ResponseBody::Error {
                request,
                error: ClientError::Forbidden,
            };
            apply(&mut m, Response { instance: 0, body });
            let last = m.ui.toasts.last().unwrap();
            assert_eq!(last.kind, ToastKind::Error);
            assert!(last.message.contains(what), "{}", last.message);
            assert!(m.errors.entries().iter().any(|e| e.what.text == what));
            assert!(m.ui.terminal_requests.is_empty());
            assert_eq!(m.instances[0].banner, None, "{what}");
        }
    }

    #[test]
    fn a_local_copy_with_no_deployed_source_is_not_compared() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "d.py", "v = Variable.get(\"v\")\n");
        let mut m = details_model();
        with_source(&mut m, 0, dir.path());
        let mut b = bundle("unused");
        b.source = Err("Not found".into());
        feed_bundle(&mut m, 0, b);
        let text = copied(&m);
        assert!(
            text.contains(&format!(
                "file: {}/d.py (local copy, but airbud couldn't load the deployed source: Not found)\n",
                dir.path().display()
            )),
            "{text}"
        );
        assert!(!text.contains("differs"), "{text}");
        assert!(
            !text.lines().any(|l| l.starts_with("deployed source")),
            "{text}"
        );
        assert!(text.contains("airbud scanned 1 file for"), "{text}");
    }

    #[test]
    fn the_web_link_of_a_plain_instance_is_its_grid() {
        let mut m = details_model();
        feed_bundle(&mut m, 0, bundle("x = 1\n"));
        assert!(copied(&m).contains("web: http://a/dags/d/grid\n"));
    }

    #[test]
    fn the_web_link_leaves_out_a_password_in_the_url() {
        let yaml = "instances:\n  - name: demo\n    kind: airflow\n    url: https://user:pass@host/\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, chrono_tz::Tz::UTC);
        m.now = details_model().now;
        feed_bundle(&mut m, 0, bundle("x = 1\n"));
        let text = copied(&m);
        assert!(text.contains("\nweb: https://host/dags/d/grid\n"), "{text}");
        assert!(!text.contains("pass@"), "{text}");
    }

    #[test]
    fn the_scan_follows_imports_all_the_way_down() {
        let dir = tempfile::tempdir().unwrap();
        let dag = "from lib.a import x\n";
        write(dir.path(), "d.py", dag);
        write(dir.path(), "lib/a.py", "from lib.b import y\nx = y\n");
        write(dir.path(), "lib/b.py", "y = Variable.get(\"deep\")\n");
        let mut m = details_model();
        with_source(&mut m, 0, dir.path());
        feed_bundle(&mut m, 0, bundle(dag));
        let text = copied(&m);
        assert!(text.contains("var deep: not found"), "{text}");
        assert!(text.contains("airbud scanned 3 files for"), "{text}");
        assert!(text.contains("(local matches deployed)"), "{text}");
    }

    #[test]
    fn the_text_names_the_local_file_its_imports_and_where_a_variable_is_read() {
        let dir = tempfile::tempdir().unwrap();
        let dag = "from lib.a import x\n";
        write(dir.path(), "d.py", dag);
        write(dir.path(), "lib/a.py", "from lib.b import y\nx = y\n");
        write(dir.path(), "lib/b.py", "\ny = Variable.get(\"deep\")\n");
        let mut m = details_model();
        with_source(&mut m, 0, dir.path());
        feed_bundle(&mut m, 0, bundle(dag));
        let text = copied(&m);
        let file = text.lines().find(|l| l.starts_with("file: ")).unwrap();
        let want = format!(
            "file: {}/d.py (local matches deployed)",
            dir.path().display()
        );
        assert!(file.starts_with(&want), "{text}");
        assert!(text.contains("\nimports: lib/a.py, lib/b.py\n"), "{text}");
        assert!(
            text.contains("var deep: not found (lib/b.py:2)\n"),
            "{text}"
        );
    }

    #[test]
    fn a_deployed_only_scan_has_no_imports_line() {
        let mut m = details_model();
        feed_bundle(&mut m, 0, bundle("v = Variable.get(\"v\")\n"));
        let text = copied(&m);
        assert!(!text.contains("imports:"), "{text}");
        assert!(text.contains("file: /d.py (no local copy)"), "{text}");
        assert!(text.contains("var v: not found (d.py:1)"), "{text}");
    }

    #[test]
    fn needs_are_placed_by_their_path_in_the_local_dags_folder() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "d.py", "from lib.a import x\n");
        write(dir.path(), "lib/a.py", "x = Variable.get(name)\n");
        let mut m = details_model();
        with_source(&mut m, 0, dir.path());
        feed_bundle(&mut m, 0, bundle("other\n"));
        let text = copied(&m);
        assert!(
            text.contains("unreadable: Variable.get(name) (lib/a.py:1)"),
            "{text}"
        );
        assert!(text.contains("(local differs from deployed)"), "{text}");
    }

    #[test]
    fn import_loops_end() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "a.py", "import b\n");
        write(dir.path(), "b.py", "import a\n");
        let mut m = details_model();
        with_source(&mut m, 0, dir.path());
        feed_bundle(&mut m, 0, bundle_at("/a.py", "import b\n"));
        assert!(
            copied(&m).contains("airbud scanned 2 files for"),
            "{}",
            copied(&m)
        );
    }

    #[test]
    fn the_scan_stops_at_fifty_files() {
        let dir = tempfile::tempdir().unwrap();
        for i in 0..60 {
            write(
                dir.path(),
                &format!("m{i}.py"),
                &format!("import m{}\n", i + 1),
            );
        }
        write(dir.path(), "m60.py", "x = 1\n");
        let mut m = details_model();
        with_source(&mut m, 0, dir.path());
        feed_bundle(&mut m, 0, bundle_at("/m0.py", "import m1\n"));
        assert!(
            copied(&m).contains("airbud scanned 50 files for"),
            "{}",
            copied(&m)
        );
    }

    #[test]
    fn without_a_local_copy_the_deployed_source_is_scanned() {
        let mut m = details_model();
        feed_bundle(&mut m, 0, bundle("v = Variable.get(\"v\")\n"));
        let text = copied(&m);
        assert!(
            text.contains("airbud scanned only the deployed DAG file for"),
            "{text}"
        );
        assert!(text.contains("var v:"), "{text}");
        assert!(text.contains("(no local copy)"), "{text}");
    }

    #[test]
    fn a_missing_local_file_scans_the_deployed_source() {
        let dir = tempfile::tempdir().unwrap();
        let mut m = details_model();
        with_source(&mut m, 0, dir.path());
        feed_bundle(&mut m, 0, bundle("v = Variable.get(\"v\")\n"));
        let text = copied(&m);
        assert!(
            text.contains("airbud scanned only the deployed DAG file for"),
            "{text}"
        );
        assert!(text.contains("(no local copy)"), "{text}");
    }

    #[test]
    fn the_deployed_folder_is_named_even_without_a_source_setting() {
        let trace = "Traceback (most recent call last):\n  File \"/opt/airflow/dags/d.py\", line 3, in <module>\n    boom()\nNameError: name 'boom' is not defined\n";
        let fileloc = "/opt/airflow/dags/d.py";
        // Inferred from the instance's DAG files.
        let mut m = details_model();
        let other: Dag = serde_json::from_value(json!({
            "dag_id": "e", "is_paused": false, "fileloc": "/opt/airflow/dags/sub/e.py",
            "file_token": "t",
        }))
        .unwrap();
        m.instances[0].dags = vec![dag(fileloc), other];
        m.instances[0].import_errors = vec![import_error(fileloc, trace)];
        feed_bundle(&mut m, 0, bundle_at(fileloc, "x = 1\n"));
        let text = copied(&m);
        assert!(
            text.contains("Paths: deployed /opt/airflow/dags/\n"),
            "{text}"
        );
        assert!(text.contains("file: /opt/airflow/dags/d.py ("), "{text}");
        assert!(text.contains("d.py:3"), "{text}");
        // The DAG's own folder when nothing else says.
        let mut m = details_model();
        feed_bundle(&mut m, 0, bundle_at(fileloc, "x = 1\n"));
        assert!(copied(&m).contains("Paths: deployed /opt/airflow/dags/\n"));
    }

    #[test]
    fn an_answer_for_another_instance_uses_that_instances_paths() {
        let (zero, one) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        write(zero.path(), "d.py", "v = Variable.get(\"v\")\n");
        let mut m = two_instances();
        with_source(&mut m, 0, zero.path());
        with_source(&mut m, 1, one.path());
        m.selected = 1;
        feed_bundle(&mut m, 0, bundle("x\n"));
        let text = copied(&m);
        let local = tilde(zero.path(), dirs::home_dir().as_deref());
        assert!(text.starts_with("# d · demo"), "{text}");
        assert!(text.contains(&format!("Paths: local {local}/, ")), "{text}");
        assert!(text.contains("airbud scanned 1 file for"), "{text}");
        assert!(text.contains("web: http://a/dags/d/grid"), "{text}");
    }

    #[test]
    fn the_home_folder_is_written_as_a_tilde() {
        let home = Path::new("/Users/me");
        assert_eq!(tilde(Path::new("/Users/me/dags"), Some(home)), "~/dags");
        assert_eq!(tilde(Path::new("/Users/me"), Some(home)), "~");
        assert_eq!(
            tilde(Path::new("/Users/meg/dags"), Some(home)),
            "/Users/meg/dags"
        );
        assert_eq!(tilde(Path::new("/srv/dags"), None), "/srv/dags");
    }

    #[test]
    fn an_mwaa_link_needs_a_login() {
        let yaml = "instances:\n  - name: cloud\n    kind: mwaa\n    environment: env-1\n    region: eu-west-1\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, chrono_tz::Tz::UTC);
        m.now = details_model().now;
        feed_bundle(&mut m, 0, bundle("x\n"));
        assert!(!copied(&m).contains("web:"), "{}", copied(&m));
        m.ui.terminal_requests.clear();
        m.web.record_login(0, "https://h.example".into(), m.now);
        feed_bundle(&mut m, 0, bundle("x\n"));
        assert!(copied(&m).contains("web: https://h.example/dags/d/grid\n"));
    }

    const BROKEN: &str = "/opt/airflow/dags/broken.py";

    fn broken_model(dags: &Path) -> Model {
        let mut m = list_model();
        let trace = format!(
            "Traceback (most recent call last):\n  File \"{BROKEN}\", line 2, in <module>\n    x = Variable.get(\"missing\")\nKeyError: 'Variable missing does not exist'\n"
        );
        m.instances[0].import_errors = vec![import_error(BROKEN, &trace)];
        m.instances[0].source = Some(SourceConfig {
            dags: dags.to_path_buf(),
            remote_dags: None,
            paths: vec![],
        });
        m.instances[0].remote_dags = Some("/opt/airflow/dags".into());
        m
    }

    #[test]
    fn a_broken_file_is_copied_with_its_needs() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "broken.py", "from lib.a import x\n");
        write(dir.path(), "lib/a.py", "x = Variable.get(\"missing\")\n");
        let mut m = broken_model(dir.path());
        feed_broken(&mut m, 0, answer(BROKEN));
        let text = copied(&m);
        assert!(text.starts_with("# broken.py · demo"), "{text}");
        assert!(
            text.contains(&format!(
                "file: {}/broken.py (local copy)",
                dir.path().display()
            )),
            "{text}"
        );
        assert!(text.contains("broken.py:2"), "{text}");
        assert!(text.contains("airbud scanned 2 files for"), "{text}");
        assert!(text.contains("var missing: not found"), "{text}");
        let kb = text.len().div_ceil(1024);
        assert_eq!(toast(&m), format!("Copied {kb} KB about broken.py"));
    }

    #[test]
    fn a_broken_file_without_a_local_copy_has_no_needs() {
        let dir = tempfile::tempdir().unwrap();
        let mut m = broken_model(dir.path());
        feed_broken(&mut m, 0, answer(BROKEN));
        let text = copied(&m);
        assert!(text.contains("(no local copy)"), "{text}");
        assert!(!text.contains("## Needs"), "{text}");
    }

    #[test]
    fn a_gone_import_error_copies_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let mut m = broken_model(dir.path());
        m.instances[0].import_errors.clear();
        feed_broken(&mut m, 0, answer(BROKEN));
        assert!(m.ui.terminal_requests.is_empty());
        assert_eq!(toast(&m), "That import error is gone.");
    }

    #[test]
    fn a_broken_file_answer_reads_the_answering_instances_errors() {
        let mut m = two_instances();
        m.instances[0].import_errors = vec![import_error(BROKEN, "Traceback\nBoom\n")];
        m.instances[0].remote_dags = Some("/opt/airflow/dags".into());
        m.selected = 1;
        feed_broken(&mut m, 0, answer(BROKEN));
        assert!(
            copied(&m).starts_with("# broken.py · demo"),
            "{}",
            copied(&m)
        );
        assert!(toast(&m).ends_with("KB about broken.py"), "{}", toast(&m));
    }
}
