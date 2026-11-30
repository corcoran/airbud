//! Keys and responses of the code screen.

use std::path::Path;

use crossterm::event::KeyCode;

use crate::airflow::client::ClientError;
use crate::handlers::log::{open_in_editor, source_map};
use crate::logic::banner::{Target, panel_banner};
use crate::logic::highlight::LineRanges;
use crate::logic::imports::{compare, local_imports_from};
use crate::logic::traceback::sanitize;
use crate::model::{CodeState, Model, Screen, Toast, WorkerCommand};
use crate::services::instance::Request;

/// Rows a page key moves when no frame has said how many fit yet.
const PAGE: usize = 10;

/// Opens the code screen of the DAG on the details screen and asks for its source.
pub fn open(model: &mut Model) {
    let Screen::DagDetails { dag_id, .. } = model.nav.base().clone() else {
        return;
    };
    let from_details = model
        .details(&dag_id)
        .and_then(|d| d.details.as_ref())
        .map(|d| &d.dag);
    let from_list = model
        .selected_instance()
        .and_then(|i| i.dags.iter().find(|d| d.dag_id == dag_id));
    let Some(dag) = from_details.or(from_list) else {
        model.ui.toasts.push(Toast::info(
            "The DAG is still loading. Try again in a moment.",
        ));
        return;
    };
    let (fileloc, file_token) = (dag.fileloc.clone(), dag.file_token.clone());
    model.code = CodeState::new(fileloc, source_map(model));
    model.nav.push(Screen::Code {
        dag_id: dag_id.clone(),
        scroll: 0,
        selected_import: None,
        focus_imports: false,
    });
    model.outbox.push(WorkerCommand::Send {
        instance: model.selected,
        request: Request::LoadSource { dag_id, file_token },
    });
}

fn close(model: &mut Model) {
    model.nav.pop();
    model.code = CodeState::default();
}

/// The scroll offset, the import under the cursor and which list has focus.
fn view(model: &mut Model) -> Option<(&mut usize, &mut Option<usize>, &mut bool)> {
    match model.nav.base_mut() {
        Screen::Code {
            scroll,
            selected_import,
            focus_imports,
            ..
        } => Some((scroll, selected_import, focus_imports)),
        _ => None,
    }
}

/// A key on the code screen. False when it belongs to the rest of the app.
pub fn key(model: &mut Model, code: KeyCode) -> bool {
    if !matches!(model.nav.base(), Screen::Code { .. }) {
        return false;
    }
    let vim = model.ui.vim_mode;
    let page = model.ui.page(match model.code.height.get() {
        0 => PAGE,
        rows => rows.saturating_sub(1).max(1),
    });
    let movement = match code {
        KeyCode::Up => Some(Step::By(-1)),
        KeyCode::Down => Some(Step::By(1)),
        KeyCode::Char('k') if vim => Some(Step::By(-1)),
        KeyCode::Char('j') if vim => Some(Step::By(1)),
        KeyCode::PageUp => Some(Step::By(-(page as isize))),
        KeyCode::PageDown => Some(Step::By(page as isize)),
        KeyCode::Home => Some(Step::Top),
        KeyCode::End | KeyCode::Char('G') => Some(Step::Bottom),
        _ => None,
    };
    if let Some(step) = movement {
        step_view(model, step);
        return true;
    }
    match code {
        KeyCode::Char('?' | 'z' | 'i' | 'r' | 'S') => return false,
        KeyCode::Esc | KeyCode::Char('q') => close(model),
        KeyCode::Tab => switch_focus(model),
        KeyCode::Char('o') => open_dag_file(model),
        KeyCode::Enter => open_import(model),
        _ => {}
    }
    true
}

enum Step {
    By(isize),
    Top,
    Bottom,
}

fn step_view(model: &mut Model, step: Step) {
    let imports = model.code.imports.len();
    let last_line = model
        .code
        .lines
        .len()
        .saturating_sub(model.code.height.get().max(1));
    let Some((scroll, selected, focus)) = view(model) else {
        return;
    };
    let (at, last) = if *focus {
        (selected.unwrap_or(0), imports.saturating_sub(1))
    } else {
        (*scroll, last_line)
    };
    let to = match step {
        Step::By(by) => at.saturating_add_signed(by).min(last),
        Step::Top => 0,
        Step::Bottom => last,
    };
    if *focus {
        *selected = (imports > 0).then_some(to);
    } else {
        *scroll = to;
    }
}

fn switch_focus(model: &mut Model) {
    let has_imports = !model.code.imports.is_empty();
    let Some((_, selected, focus)) = view(model) else {
        return;
    };
    if *focus {
        *focus = false;
    } else if has_imports {
        *focus = true;
        selected.get_or_insert(0);
    } else {
        model
            .ui
            .toasts
            .push(Toast::info("No local imports found in this DAG."));
    }
}

fn open_dag_file(model: &mut Model) {
    let Some(path) = model.code.local_dag.clone() else {
        let message = format!("No local copy of {}", model.code.fileloc);
        model.ui.toasts.push(Toast::info(message));
        return;
    };
    let Some((scroll, ..)) = view(model) else {
        return;
    };
    let line = u32::try_from(*scroll + 1).unwrap_or(u32::MAX);
    open_in_editor(model, &path, line);
}

fn open_import(model: &mut Model) {
    let imports = model.code.imports.clone();
    let Some((_, selected, focus)) = view(model) else {
        return;
    };
    if !*focus {
        return;
    }
    if let Some(path) = selected.and_then(|i| imports.get(i)) {
        open_in_editor(model, path, 1);
    }
}

fn is_open(model: &Model, dag_id: &str) -> bool {
    matches!(model.nav.base(), Screen::Code { dag_id: d, .. } if d == dag_id)
}

/// The source arrived. Answers for another DAG are dropped.
pub fn apply_source(model: &mut Model, dag_id: &str, text: &str) {
    if !is_open(model, dag_id) {
        return;
    }
    let dags_root = model
        .selected_instance()
        .and_then(|i| i.source.as_ref())
        .map(|s| s.dags.clone());
    let code = &mut model.code;
    code.error = None;
    code.lines = text.lines().map(sanitize).collect();
    code.highlights = Vec::new();
    code.to_highlight = code.fileloc.ends_with(".py").then(|| code.lines.clone());
    let mapped = code
        .source_map
        .as_ref()
        .and_then(|map| map.to_local(&code.fileloc));
    let local_dag = mapped.clone().filter(|path| path.is_file());
    let local_text = local_dag
        .as_ref()
        .and_then(|path| std::fs::read(path).ok())
        .map(|bytes| String::from_utf8_lossy(&bytes).into_owned());
    code.comparison = compare(text, local_text.as_deref());
    code.imports = match &dags_root {
        Some(root) => {
            let dag_dir = mapped.as_deref().and_then(Path::parent).unwrap_or(root);
            let scanned = local_text.as_deref().unwrap_or(text);
            local_imports_from(scanned, root, dag_dir, &|p| p.is_file())
        }
        None => Vec::new(),
    };
    code.local_dag = local_dag;
    code.dags_root = dags_root;
    code.loaded = true;
}

/// Colors worked out for `lines`. Dropped unless those are still the lines on show.
pub fn apply_highlights(model: &mut Model, lines: &[String], highlights: &[LineRanges]) {
    if model.code.lines == lines {
        model.code.highlights = highlights.to_vec();
    }
}

pub fn apply_error(model: &mut Model, dag_id: &str, error: &ClientError) {
    if !is_open(model, dag_id) {
        return;
    }
    let Some(instance) = model.selected_instance() else {
        return;
    };
    let target = Target {
        host: &instance.host,
        env: &instance.env,
        region: &instance.region,
        has_login: instance.login.is_some(),
    };
    model.code.error = Some(panel_banner("the source", error, &target));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::SourceConfig;
    use crate::handlers::keyboard::handle_key;
    use crate::handlers::responses::apply;
    use crate::logic::imports::Comparison;
    use crate::model::{TerminalRequest, WorkerCommand};
    use crate::services::instance::{Request, RequestKey, Response, ResponseBody};
    use crate::ui::testing::details_model;
    use crossterm::event::{KeyEvent, KeyModifiers};
    use std::path::Path;

    fn press(m: &mut Model, code: KeyCode) {
        handle_key(m, KeyEvent::new(code, KeyModifiers::NONE));
    }

    fn ch(m: &mut Model, c: char) {
        press(m, KeyCode::Char(c));
    }

    fn toast(m: &Model) -> String {
        m.ui.toasts
            .last()
            .map(|t| t.message.clone())
            .unwrap_or_default()
    }

    fn source_requests(m: &Model) -> Vec<(String, String)> {
        m.outbox
            .iter()
            .filter_map(|c| match c {
                WorkerCommand::Send {
                    request: Request::LoadSource { dag_id, file_token },
                    ..
                } => Some((dag_id.clone(), file_token.clone())),
                _ => None,
            })
            .collect()
    }

    /// Local DAG `d.py` importing `lib/x.py` (inside a function), with `editor` set.
    fn checkout(dir: &Path, text: &str) {
        std::fs::create_dir_all(dir.join("lib")).unwrap();
        std::fs::write(dir.join("d.py"), text).unwrap();
        std::fs::write(dir.join("lib/x.py"), "X = 1\n").unwrap();
    }

    fn with_source(m: &mut Model, dags: &Path) {
        m.instances[0].source = Some(SourceConfig {
            dags: dags.to_path_buf(),
            remote_dags: None,
            paths: vec![],
        });
        m.instances[0].remote_dags = Some("/".into());
        m.editor = Some("nvim".into());
    }

    const DEPLOYED: &str = "import os\n\ndef f():\n    from lib.x import X\n    return X\n";

    fn feed(m: &mut Model, text: &str) {
        let body = ResponseBody::Source {
            dag_id: "d".into(),
            text: text.into(),
        };
        apply(m, Response { instance: 0, body });
    }

    fn opened(dags: &Path, local: &str, deployed: &str) -> Model {
        checkout(dags, local);
        let mut m = details_model();
        with_source(&mut m, dags);
        ch(&mut m, 'c');
        feed(&mut m, deployed);
        m.outbox.clear();
        m
    }

    fn code_screen(m: &Model) -> (usize, Option<usize>, bool) {
        match m.nav.base() {
            Screen::Code {
                scroll,
                selected_import,
                focus_imports,
                ..
            } => (*scroll, *selected_import, *focus_imports),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn c_opens_the_code_screen_and_asks_for_the_source() {
        let mut m = details_model();
        ch(&mut m, 'c');
        assert_eq!(
            *m.nav.current(),
            Screen::Code {
                dag_id: "d".into(),
                scroll: 0,
                selected_import: None,
                focus_imports: false
            }
        );
        assert_eq!(source_requests(&m), [("d".into(), "t".into())]);
    }

    #[test]
    fn c_before_the_dag_has_loaded_toasts_and_stays() {
        let mut m = details_model();
        m.instances[0].details.clear();
        m.instances[0].dags.clear();
        ch(&mut m, 'c');
        assert!(matches!(m.nav.current(), Screen::DagDetails { .. }));
        assert!(toast(&m).contains("still loading"), "{}", toast(&m));
    }

    #[test]
    fn the_source_arrives_with_a_match_and_its_imports() {
        let dir = tempfile::tempdir().unwrap();
        let m = opened(dir.path(), DEPLOYED, DEPLOYED);
        assert!(m.code.loaded);
        assert_eq!(m.code.comparison, Comparison::Matches);
        assert_eq!(m.code.lines.len(), 5);
        assert_eq!(m.code.imports, [dir.path().join("lib/x.py")]);
        assert_eq!(m.code.local_dag, Some(dir.path().join("d.py")));
    }

    #[test]
    fn a_changed_local_file_differs() {
        let dir = tempfile::tempdir().unwrap();
        let m = opened(dir.path(), "import os\n", DEPLOYED);
        assert_eq!(m.code.comparison, Comparison::Differs);
    }

    #[test]
    fn no_local_file_means_no_local_copy_and_imports_come_from_the_deployed_text() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("lib")).unwrap();
        std::fs::write(dir.path().join("lib/x.py"), "X").unwrap();
        let mut m = details_model();
        with_source(&mut m, dir.path());
        ch(&mut m, 'c');
        feed(&mut m, DEPLOYED);
        assert_eq!(m.code.comparison, Comparison::NoLocal);
        assert_eq!(m.code.local_dag, None);
        assert_eq!(m.code.imports, [dir.path().join("lib/x.py")]);
    }

    #[test]
    fn without_a_source_setting_there_is_no_local_copy() {
        let mut m = details_model();
        ch(&mut m, 'c');
        feed(&mut m, DEPLOYED);
        assert_eq!(m.code.comparison, Comparison::NoLocal);
        assert!(m.code.imports.is_empty());
    }

    #[test]
    fn escapes_in_the_source_are_removed() {
        let mut m = details_model();
        ch(&mut m, 'c');
        feed(&mut m, "a\x1b[31mb\tc\n");
        assert_eq!(m.code.lines, ["ab    c"]);
    }

    fn highlighted(m: &mut Model, lines: Vec<String>) {
        let highlights = crate::logic::highlight::python(&lines);
        let body = ResponseBody::Highlighted { lines, highlights };
        apply(m, Response { instance: 0, body });
    }

    #[test]
    fn python_shows_plain_at_once_and_takes_the_colors_when_they_come() {
        use crate::logic::highlight::Kind;
        let mut m = details_model();
        ch(&mut m, 'c');
        m.code.fileloc = "/dags/d.py".into();
        feed(&mut m, "def f(): pass\n# c\n");
        assert!(m.code.highlights.is_empty());
        let lines = m.code.to_highlight.take().expect("queued for highlighting");
        assert_eq!(lines, m.code.lines);
        highlighted(&mut m, lines);
        assert_eq!(m.code.highlights.len(), m.code.lines.len());
        assert_eq!(m.code.highlights[0][0], (0..3, Kind::Keyword));
        assert_eq!(m.code.highlights[1], [(0..3, Kind::Comment)]);
    }

    #[test]
    fn colors_for_other_lines_are_dropped() {
        let mut m = details_model();
        ch(&mut m, 'c');
        m.code.fileloc = "/dags/d.py".into();
        feed(&mut m, "def f(): pass\n");
        let old = m.code.to_highlight.take().unwrap();
        feed(&mut m, "x = 1\n");
        highlighted(&mut m, old);
        assert!(m.code.highlights.is_empty());
    }

    #[test]
    fn other_files_are_plain() {
        let mut m = details_model();
        ch(&mut m, 'c');
        m.code.fileloc = "/dags/d.yaml".into();
        feed(&mut m, "def f(): pass\n");
        assert!(m.code.highlights.is_empty());
        assert!(m.code.to_highlight.is_none());
    }

    #[test]
    fn an_answer_for_another_dag_is_dropped() {
        let mut m = details_model();
        ch(&mut m, 'c');
        let body = ResponseBody::Source {
            dag_id: "other".into(),
            text: "x".into(),
        };
        apply(&mut m, Response { instance: 0, body });
        assert!(!m.code.loaded);
    }

    #[test]
    fn a_failed_load_shows_why() {
        let mut m = details_model();
        ch(&mut m, 'c');
        let body = ResponseBody::Error {
            request: RequestKey::Source {
                dag_id: "d".into(),
                file_token: "t".into(),
            },
            error: ClientError::NotFound,
        };
        apply(&mut m, Response { instance: 0, body });
        assert!(!m.code.loaded);
        assert!(m.code.error.as_deref().unwrap().contains("source"));
    }

    #[test]
    fn ctrl_d_and_ctrl_u_move_half_a_page_and_drop_a_waiting_g() {
        let dir = tempfile::tempdir().unwrap();
        let text: String = (0..30).map(|i| format!("x{i}\n")).collect();
        let mut m = opened(dir.path(), &text, &text);
        m.code.height.set(10);
        let ctrl = |m: &mut Model, c: char| {
            handle_key(m, KeyEvent::new(KeyCode::Char(c), KeyModifiers::CONTROL));
        };
        ctrl(&mut m, 'd');
        assert_eq!(code_screen(&m).0, 5);
        press(&mut m, KeyCode::PageDown);
        assert_eq!(code_screen(&m).0, 14, "PgDn still moves a whole page");
        ch(&mut m, 'g');
        ctrl(&mut m, 'u');
        assert_eq!(code_screen(&m).0, 9);
        ch(&mut m, 'g');
        assert_eq!(code_screen(&m).0, 9, "Ctrl-u dropped the first g");
    }

    #[test]
    fn scroll_keys_move_the_source_and_stop_at_the_ends() {
        let dir = tempfile::tempdir().unwrap();
        let text: String = (0..30).map(|i| format!("x{i}\n")).collect();
        let mut m = opened(dir.path(), &text, &text);
        m.code.height.set(10);
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Down);
        assert_eq!(code_screen(&m).0, 2);
        press(&mut m, KeyCode::PageDown);
        assert_eq!(code_screen(&m).0, 11);
        ch(&mut m, 'G');
        assert_eq!(code_screen(&m).0, 20);
        press(&mut m, KeyCode::Down);
        assert_eq!(code_screen(&m).0, 20);
        ch(&mut m, 'g');
        assert_eq!(code_screen(&m).0, 20, "one g waits for the second");
        ch(&mut m, 'g');
        assert_eq!(code_screen(&m).0, 0);
        press(&mut m, KeyCode::Up);
        assert_eq!(code_screen(&m).0, 0);
    }

    #[test]
    fn tab_moves_focus_to_the_imports_and_back() {
        let dir = tempfile::tempdir().unwrap();
        let mut m = opened(dir.path(), DEPLOYED, DEPLOYED);
        press(&mut m, KeyCode::Tab);
        assert_eq!(code_screen(&m), (0, Some(0), true));
        press(&mut m, KeyCode::Down);
        assert_eq!(code_screen(&m).1, Some(0), "one import only");
        press(&mut m, KeyCode::Tab);
        assert!(!code_screen(&m).2);
    }

    #[test]
    fn tab_without_imports_toasts() {
        let mut m = details_model();
        ch(&mut m, 'c');
        feed(&mut m, "x\n");
        press(&mut m, KeyCode::Tab);
        assert!(!code_screen(&m).2);
        assert!(toast(&m).contains("No local imports"), "{}", toast(&m));
    }

    #[test]
    fn o_opens_the_local_dag_at_the_top_visible_line() {
        let dir = tempfile::tempdir().unwrap();
        let mut m = opened(dir.path(), DEPLOYED, DEPLOYED);
        m.code.height.set(2);
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Down);
        ch(&mut m, 'o');
        assert_eq!(
            m.ui.terminal_requests,
            vec![TerminalRequest::RunInTerminal {
                program: "nvim".into(),
                args: vec![
                    "+3".into(),
                    dir.path().join("d.py").to_string_lossy().into_owned()
                ],
            }]
        );
    }

    #[test]
    fn o_without_a_local_copy_toasts() {
        let mut m = details_model();
        ch(&mut m, 'c');
        feed(&mut m, "x\n");
        ch(&mut m, 'o');
        assert!(m.ui.terminal_requests.is_empty());
        assert!(toast(&m).contains("No local copy"), "{}", toast(&m));
    }

    #[test]
    fn o_rechecks_that_the_file_still_exists() {
        let dir = tempfile::tempdir().unwrap();
        let mut m = opened(dir.path(), DEPLOYED, DEPLOYED);
        std::fs::remove_file(dir.path().join("d.py")).unwrap();
        ch(&mut m, 'o');
        assert!(m.ui.terminal_requests.is_empty());
        assert!(toast(&m).contains("No local copy"));
    }

    #[test]
    fn enter_on_an_import_opens_it_at_the_top() {
        let dir = tempfile::tempdir().unwrap();
        let mut m = opened(dir.path(), DEPLOYED, DEPLOYED);
        press(&mut m, KeyCode::Enter);
        assert!(m.ui.terminal_requests.is_empty(), "focus is on the source");
        press(&mut m, KeyCode::Tab);
        press(&mut m, KeyCode::Enter);
        assert_eq!(
            m.ui.terminal_requests,
            vec![TerminalRequest::RunInTerminal {
                program: "nvim".into(),
                args: vec![
                    "+1".into(),
                    dir.path().join("lib/x.py").to_string_lossy().into_owned()
                ],
            }]
        );
    }

    #[test]
    fn enter_rechecks_the_import_exists() {
        let dir = tempfile::tempdir().unwrap();
        let mut m = opened(dir.path(), DEPLOYED, DEPLOYED);
        press(&mut m, KeyCode::Tab);
        std::fs::remove_file(dir.path().join("lib/x.py")).unwrap();
        press(&mut m, KeyCode::Enter);
        assert!(m.ui.terminal_requests.is_empty());
        assert!(toast(&m).contains("No local copy"));
    }

    #[test]
    fn esc_and_q_go_back_to_the_details() {
        for code in [KeyCode::Esc, KeyCode::Char('q')] {
            let mut m = details_model();
            ch(&mut m, 'c');
            feed(&mut m, "x\n");
            press(&mut m, code);
            assert!(matches!(m.nav.current(), Screen::DagDetails { .. }));
            assert!(!m.code.loaded);
        }
    }

    #[test]
    fn the_help_key_still_reaches_the_app() {
        let mut m = details_model();
        ch(&mut m, 'c');
        ch(&mut m, '?');
        assert_eq!(*m.nav.current(), Screen::Help);
    }
}
