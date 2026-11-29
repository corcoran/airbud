//! Keys and responses of the variables and connections screens.
//!
//! What they load lives in `Model::varconn` for as long as one of them is
//! open. Closing the screen or changing instance drops it, and an answer that
//! arrives after that is ignored. Nothing here writes a value to disk or to
//! the debug log.

use crossterm::event::KeyCode;

use crate::airflow::client::ClientError;
use crate::airflow::types::{Connection, Variable};
use crate::logic::banner::{Target, panel_banner};
use crate::logic::secrets::should_hide;
use crate::logic::varconn::one_line;
use crate::model::{
    Detail, Loaded, Model, Screen, TerminalRequest, Toast, VarConnState, WorkerCommand,
};
use crate::services::instance::{Request, RequestKey};

/// Rows a page key moves when no frame has said how many fit yet.
const PAGE: usize = 10;

pub fn open_variables(model: &mut Model) {
    model.nav.push(Screen::Variables { selected: 0 });
    model.reload_varconn();
}

pub fn open_connections(model: &mut Model) {
    model.nav.push(Screen::Connections { selected: 0 });
    model.reload_varconn();
}

fn close(model: &mut Model) {
    model.nav.pop();
    model.varconn = VarConnState::default();
}

/// Replaces the open screen with the other one, loaded afresh.
fn switch(model: &mut Model) {
    let on_variables = matches!(model.nav.base(), Screen::Variables { .. });
    model.nav.pop();
    if on_variables {
        open_connections(model);
    } else {
        open_variables(model);
    }
}

/// A key on one of the two screens. False when it belongs to the rest of the app.
pub fn key(model: &mut Model, code: KeyCode) -> bool {
    if !matches!(
        model.nav.base(),
        Screen::Variables { .. } | Screen::Connections { .. }
    ) {
        return false;
    }
    if matches!(code, KeyCode::Char('?' | 'i' | 'z' | 'S')) {
        return false;
    }
    let vim = model.ui.vim_mode;
    let page = match model.varconn.height.get() {
        0 => PAGE,
        rows => rows.saturating_sub(1).max(1),
    } as isize;
    let movement = match code {
        KeyCode::Up => Some(Step::By(-1)),
        KeyCode::Down => Some(Step::By(1)),
        KeyCode::Char('k') if vim => Some(Step::By(-1)),
        KeyCode::Char('j') if vim => Some(Step::By(1)),
        KeyCode::PageUp => Some(Step::By(-page)),
        KeyCode::PageDown => Some(Step::By(page)),
        KeyCode::Home | KeyCode::Char('g') => Some(Step::Top),
        KeyCode::End | KeyCode::Char('G') => Some(Step::Bottom),
        _ => None,
    };
    if let Some(step) = movement {
        if model.varconn.detail.is_some() {
            scroll_detail(model, step);
        } else {
            move_selection(model, step);
        }
        return true;
    }
    match code {
        KeyCode::Esc | KeyCode::Char('q') if model.varconn.detail.is_some() => {
            model.varconn.detail = None;
        }
        KeyCode::Esc | KeyCode::Char('q') => close(model),
        KeyCode::Tab if model.varconn.detail.is_none() => switch(model),
        KeyCode::Enter if model.varconn.detail.is_none() => open_detail(model),
        KeyCode::Char('r') => reveal(model),
        KeyCode::Char('y') => copy(model),
        _ => {}
    }
    true
}

enum Step {
    By(isize),
    Top,
    Bottom,
}

fn step_to(at: usize, last: usize, step: Step) -> usize {
    match step {
        Step::By(by) => at.saturating_add_signed(by).min(last),
        Step::Top => 0,
        Step::Bottom => last,
    }
}

fn row_count(model: &Model) -> usize {
    match (&model.nav.base(), &model.varconn) {
        (
            Screen::Variables { .. },
            VarConnState {
                variables: Loaded::Ready(v),
                ..
            },
        ) => v.len(),
        (
            Screen::Connections { .. },
            VarConnState {
                connections: Loaded::Ready(c),
                ..
            },
        ) => c.len(),
        _ => 0,
    }
}

fn move_selection(model: &mut Model, step: Step) {
    let last = row_count(model).saturating_sub(1);
    let (Screen::Variables { selected } | Screen::Connections { selected }) = model.nav.base_mut()
    else {
        return;
    };
    let to = step_to(*selected, last, step);
    if to != *selected {
        *selected = to;
        model.varconn.revealed = false;
    }
}

fn scroll_detail(model: &mut Model, step: Step) {
    let Some(detail) = &mut model.varconn.detail else {
        return;
    };
    let room = model.varconn.height.get().max(1);
    let last = detail.line_count().saturating_sub(room);
    let scroll = detail.scroll_mut();
    *scroll = step_to(*scroll, last, step);
}

fn selected(model: &Model) -> usize {
    match model.nav.base() {
        Screen::Variables { selected } | Screen::Connections { selected } => *selected,
        _ => 0,
    }
}

fn open_detail(model: &mut Model) {
    let at = selected(model);
    match model.nav.base() {
        Screen::Variables { .. } => {
            let Loaded::Ready(variables) = &model.varconn.variables else {
                return;
            };
            let Some(variable) = variables.get(at).cloned() else {
                return;
            };
            model.varconn.detail = Some(Detail::Variable {
                variable,
                revealed: false,
                scroll: 0,
            });
        }
        Screen::Connections { .. } => {
            let Loaded::Ready(connections) = &model.varconn.connections else {
                return;
            };
            let Some(id) = connections.get(at).map(|c| c.connection_id.clone()) else {
                return;
            };
            model.varconn.detail = Some(Detail::Connection {
                id: id.clone(),
                connection: Loaded::Loading,
                revealed: false,
                scroll: 0,
            });
            model.outbox.push(WorkerCommand::Send {
                instance: model.selected,
                request: Request::LoadConnection(id),
            });
        }
        _ => {}
    }
}

/// `r`: the detail view shows its hidden field; the variables list shows the selected value.
fn reveal(model: &mut Model) {
    if let Some(detail) = &mut model.varconn.detail {
        *detail.revealed_mut() = true;
    } else if matches!(model.nav.base(), Screen::Variables { .. }) {
        model.varconn.revealed = true;
    }
}

/// `y` copies a variable's real value, hidden or not.
fn copy(model: &mut Model) {
    let (variable, revealed) = match &model.varconn.detail {
        Some(Detail::Variable {
            variable, revealed, ..
        }) => (variable.clone(), *revealed),
        Some(Detail::Connection { .. }) => return,
        None => {
            let Loaded::Ready(variables) = &model.varconn.variables else {
                return;
            };
            let Some(variable) = variables.get(selected(model)).cloned() else {
                return;
            };
            (variable, model.varconn.revealed)
        }
    };
    let name = one_line(&variable.key);
    let Some(value) = variable.value else {
        model
            .ui
            .toasts
            .push(Toast::info(format!("{name} has no value to copy.")));
        return;
    };
    let hidden = should_hide(&variable.key) && !revealed;
    model
        .ui
        .terminal_requests
        .push(TerminalRequest::Copy(value));
    let note = if hidden { " (hidden value)" } else { "" };
    model
        .ui
        .toasts
        .push(Toast::info(format!("Copied {name}{note}")));
}

pub fn apply_variables(model: &mut Model, variables: Vec<Variable>) {
    if matches!(model.nav.base(), Screen::Variables { .. }) {
        model.varconn.variables = Loaded::Ready(variables);
    }
}

pub fn apply_connections(model: &mut Model, connections: Vec<Connection>) {
    if matches!(model.nav.base(), Screen::Connections { .. }) {
        model.varconn.connections = Loaded::Ready(connections);
    }
}

pub fn apply_connection(model: &mut Model, answer: Connection) {
    if let Some(Detail::Connection { id, connection, .. }) = &mut model.varconn.detail
        && *id == answer.connection_id
    {
        *connection = Loaded::Ready(answer);
    }
}

pub fn apply_error(model: &mut Model, request: &RequestKey, error: &ClientError) {
    let Some(instance) = model.selected_instance() else {
        return;
    };
    let target = Target {
        host: &instance.host,
        env: &instance.env,
        region: &instance.region,
    };
    fn failed<T>(what: &str, error: &ClientError, target: &Target) -> Loaded<T> {
        match error {
            ClientError::Forbidden => Loaded::Forbidden,
            _ => Loaded::Failed(panel_banner(what, error, target)),
        }
    }
    match request {
        RequestKey::Variables if matches!(model.nav.base(), Screen::Variables { .. }) => {
            model.varconn.variables = failed("variables", error, &target);
        }
        RequestKey::Connections if matches!(model.nav.base(), Screen::Connections { .. }) => {
            model.varconn.connections = failed("connections", error, &target);
        }
        RequestKey::Connection(id) => {
            let result = failed("this connection", error, &target);
            if let Some(Detail::Connection {
                id: open,
                connection,
                ..
            }) = &mut model.varconn.detail
                && open == id
            {
                *connection = result;
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::handlers::keyboard::handle_key;
    use crate::handlers::responses::apply;
    use crate::model::{Detail, Loaded, Screen, TerminalRequest, WorkerCommand};
    use crate::services::instance::{Response, ResponseBody};
    use crossterm::event::{KeyEvent, KeyModifiers};

    fn model() -> Model {
        let yaml = "instances:\n  - name: demo\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n  - name: other\n    kind: airflow\n    url: http://b\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, chrono_tz::Tz::UTC);
        for i in &mut m.instances {
            i.last_refreshed = Some(m.now);
        }
        m
    }

    fn press(m: &mut Model, code: KeyCode) {
        handle_key(m, KeyEvent::new(code, KeyModifiers::NONE));
    }

    fn ch(m: &mut Model, c: char) {
        press(m, KeyCode::Char(c));
    }

    fn variable(key: &str, value: &str) -> Variable {
        Variable {
            key: key.into(),
            value: Some(value.into()),
            description: None,
        }
    }

    fn connection(id: &str, extra: Option<&str>) -> Connection {
        Connection {
            connection_id: id.into(),
            conn_type: "postgres".into(),
            host: Some("db".into()),
            schema: None,
            login: None,
            port: Some(5432),
            description: None,
            extra: extra.map(Into::into),
        }
    }

    fn respond(m: &mut Model, instance: usize, body: ResponseBody) {
        apply(m, Response { instance, body });
    }

    fn sent(m: &mut Model) -> Vec<RequestKey> {
        std::mem::take(&mut m.outbox)
            .into_iter()
            .filter_map(|c| match c {
                WorkerCommand::Send { request, .. } => Some(request.key()),
                _ => None,
            })
            .collect()
    }

    /// The variables screen with three rows: plain, secret-looking, plain.
    fn with_variables() -> Model {
        let mut m = model();
        ch(&mut m, 'v');
        respond(
            &mut m,
            0,
            ResponseBody::Variables(vec![
                variable("alert_channel", "#data-alerts"),
                variable("demo_api_key", "s3cret"),
                variable("reports_sites", r#"{"north":1}"#),
            ]),
        );
        m.outbox.clear();
        m
    }

    fn with_connections() -> Model {
        let mut m = model();
        ch(&mut m, 'c');
        respond(
            &mut m,
            0,
            ResponseBody::Connections(vec![connection("warehouse", None), connection("aws", None)]),
        );
        m.outbox.clear();
        m
    }

    fn toast(m: &Model) -> String {
        m.ui.toasts.last().unwrap().message.clone()
    }

    #[test]
    fn v_and_c_on_the_list_open_the_screens_and_ask_for_their_data() {
        let mut m = model();
        ch(&mut m, 'v');
        assert_eq!(*m.nav.base(), Screen::Variables { selected: 0 });
        assert_eq!(sent(&mut m), [RequestKey::Variables]);
        press(&mut m, KeyCode::Esc);
        ch(&mut m, 'c');
        assert_eq!(*m.nav.base(), Screen::Connections { selected: 0 });
        assert_eq!(sent(&mut m), [RequestKey::Connections]);
    }

    #[test]
    fn reveal_resets_when_row_changes() {
        let mut m = with_variables();
        press(&mut m, KeyCode::Down);
        ch(&mut m, 'r');
        assert!(m.varconn.revealed);
        press(&mut m, KeyCode::Down);
        assert!(!m.varconn.revealed);
        press(&mut m, KeyCode::Up);
        assert!(!m.varconn.revealed, "going back does not bring it back");
        press(&mut m, KeyCode::Home);
        ch(&mut m, 'r');
        press(&mut m, KeyCode::Up);
        assert!(m.varconn.revealed, "at the first row nothing moved");
    }

    #[test]
    fn copy_hidden_value_toast_says_hidden() {
        let mut m = with_variables();
        press(&mut m, KeyCode::Down);
        ch(&mut m, 'y');
        assert_eq!(toast(&m), "Copied demo_api_key (hidden value)");
        assert_eq!(
            m.ui.terminal_requests,
            [TerminalRequest::Copy("s3cret".into())]
        );
        m.ui.terminal_requests.clear();
        ch(&mut m, 'r');
        ch(&mut m, 'y');
        assert_eq!(toast(&m), "Copied demo_api_key");
        press(&mut m, KeyCode::Up);
        ch(&mut m, 'y');
        assert_eq!(toast(&m), "Copied alert_channel");
        assert_eq!(
            m.ui.terminal_requests.last(),
            Some(&TerminalRequest::Copy("#data-alerts".into()))
        );
    }

    #[test]
    fn enter_opens_a_variable_and_a_hidden_one_stays_hidden_until_r() {
        let mut m = with_variables();
        press(&mut m, KeyCode::Down);
        ch(&mut m, 'r');
        press(&mut m, KeyCode::Enter);
        let Some(Detail::Variable { revealed, .. }) = &m.varconn.detail else {
            panic!("no detail")
        };
        assert!(!revealed);
        ch(&mut m, 'r');
        let Some(Detail::Variable { revealed, .. }) = &m.varconn.detail else {
            panic!("no detail")
        };
        assert!(revealed);
        ch(&mut m, 'y');
        assert_eq!(toast(&m), "Copied demo_api_key");
        press(&mut m, KeyCode::Esc);
        assert!(m.varconn.detail.is_none());
        assert_eq!(*m.nav.base(), Screen::Variables { selected: 1 });
    }

    #[test]
    fn esc_closes_the_screen_and_drops_what_it_loaded() {
        let mut m = with_variables();
        press(&mut m, KeyCode::Esc);
        assert!(matches!(m.nav.base(), Screen::DagList { .. }));
        assert_eq!(m.varconn.variables, Loaded::Loading);
        respond(
            &mut m,
            0,
            ResponseBody::Variables(vec![variable("late", "x")]),
        );
        assert_eq!(
            m.varconn.variables,
            Loaded::Loading,
            "a late answer is dropped"
        );
    }

    #[test]
    fn enter_on_a_connection_loads_it_and_the_extra_is_hidden_until_r() {
        let mut m = with_connections();
        press(&mut m, KeyCode::Enter);
        assert_eq!(sent(&mut m), [RequestKey::Connection("warehouse".into())]);
        respond(
            &mut m,
            0,
            ResponseBody::Connection(Box::new(connection("warehouse", Some("{\"a\":1}")))),
        );
        let Some(Detail::Connection {
            connection: Loaded::Ready(_),
            revealed: false,
            ..
        }) = &m.varconn.detail
        else {
            panic!("{:?}", m.varconn.detail)
        };
        ch(&mut m, 'r');
        let Some(Detail::Connection { revealed: true, .. }) = &m.varconn.detail else {
            panic!("not revealed")
        };
        press(&mut m, KeyCode::Esc);
        assert!(m.varconn.detail.is_none());
        assert!(matches!(m.nav.base(), Screen::Connections { .. }));
    }

    #[test]
    fn an_answer_for_another_connection_is_dropped() {
        let mut m = with_connections();
        press(&mut m, KeyCode::Enter);
        respond(
            &mut m,
            0,
            ResponseBody::Connection(Box::new(connection("aws", None))),
        );
        let Some(Detail::Connection { connection, .. }) = &m.varconn.detail else {
            panic!("no detail")
        };
        assert_eq!(*connection, Loaded::Loading);
    }

    #[test]
    fn tab_switches_screens_and_loads_the_other_one() {
        let mut m = with_variables();
        press(&mut m, KeyCode::Tab);
        assert_eq!(*m.nav.base(), Screen::Connections { selected: 0 });
        assert_eq!(m.varconn.variables, Loaded::Loading);
        assert_eq!(sent(&mut m), [RequestKey::Connections]);
        press(&mut m, KeyCode::Tab);
        assert_eq!(*m.nav.base(), Screen::Variables { selected: 0 });
        assert_eq!(sent(&mut m), [RequestKey::Variables]);
        press(&mut m, KeyCode::Esc);
        assert!(
            matches!(m.nav.base(), Screen::DagList { .. }),
            "one Esc closes"
        );
    }

    #[test]
    fn switching_instance_reloads_and_ignores_the_old_instance() {
        let mut m = with_variables();
        ch(&mut m, 'i');
        assert_eq!(m.selected, 1);
        assert_eq!(m.varconn.variables, Loaded::Loading);
        let requests: Vec<_> = m
            .outbox
            .iter()
            .filter_map(|c| match c {
                WorkerCommand::Send { instance, request } => Some((*instance, request.key())),
                _ => None,
            })
            .collect();
        assert_eq!(requests, [(1, RequestKey::Variables)]);
        respond(
            &mut m,
            0,
            ResponseBody::Variables(vec![variable("old", "x")]),
        );
        assert_eq!(m.varconn.variables, Loaded::Loading);
    }

    #[test]
    fn the_refresh_tick_does_not_reload() {
        let mut m = with_variables();
        respond(
            &mut m,
            0,
            ResponseBody::DagList {
                dags: vec![],
                import_errors: vec![],
            },
        );
        assert!(sent(&mut m).is_empty());
        assert!(matches!(m.varconn.variables, Loaded::Ready(_)));
    }

    #[test]
    fn a_403_says_who_may_not_and_other_errors_use_the_usual_words() {
        let mut m = model();
        ch(&mut m, 'v');
        respond(
            &mut m,
            0,
            ResponseBody::Error {
                request: RequestKey::Variables,
                error: ClientError::Forbidden,
            },
        );
        assert_eq!(m.varconn.variables, Loaded::Forbidden);
        press(&mut m, KeyCode::Tab);
        respond(
            &mut m,
            0,
            ResponseBody::Error {
                request: RequestKey::Connections,
                error: ClientError::Network("down".into()),
            },
        );
        let Loaded::Failed(text) = &m.varconn.connections else {
            panic!("{:?}", m.varconn.connections)
        };
        assert!(text.starts_with("Couldn't load connections:"), "{text}");
        assert!(
            m.instances[0].banner.is_none(),
            "the instance banner is for refreshes"
        );
    }

    #[test]
    fn the_list_scrolls_with_page_and_end_keys() {
        let mut m = model();
        ch(&mut m, 'v');
        let vars = (0..40).map(|i| variable(&format!("k{i}"), "v")).collect();
        respond(&mut m, 0, ResponseBody::Variables(vars));
        press(&mut m, KeyCode::PageDown);
        assert_eq!(*m.nav.base(), Screen::Variables { selected: 10 });
        press(&mut m, KeyCode::End);
        assert_eq!(*m.nav.base(), Screen::Variables { selected: 39 });
        press(&mut m, KeyCode::Down);
        assert_eq!(*m.nav.base(), Screen::Variables { selected: 39 });
        press(&mut m, KeyCode::Home);
        assert_eq!(*m.nav.base(), Screen::Variables { selected: 0 });
    }
}
