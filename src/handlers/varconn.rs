//! Keys and responses of the variables and connections screens.
//!
//! What they load lives in `Model::varconn` while the instance is selected,
//! whether or not their tabs are open. Changing instance drops it, and an
//! answer from another instance is ignored. Only the editor file, while the
//! editor is open, holds a value on disk. Nothing goes to the debug log.

use crossterm::event::KeyCode;

use crate::airflow::client::ClientError;
use crate::airflow::types::{Connection, Variable};
use crate::handlers::keyboard::list_step;
use crate::handlers::{connection_edit, variable_edit};
use crate::logic::banner::{Target, panel_banner};
use crate::logic::cursor::{self, Step};
use crate::logic::secrets::should_hide;
use crate::logic::varconn::one_line;
use crate::model::{
    Detail, Loaded, Model, Screen, Tab, TerminalRequest, Toast, VarConnState, WorkerCommand,
};
use crate::services::instance::{Request, RequestKey};

/// Rows a page key moves when no frame has said how many fit yet.
const PAGE: usize = 10;

/// A key on one of the two screens. False when it belongs to the rest of the app.
pub fn key(model: &mut Model, code: KeyCode) -> bool {
    if !matches!(
        model.nav.base(),
        Screen::Variables { .. } | Screen::Connections { .. }
    ) {
        return false;
    }
    let detail = model.varconn.detail.is_some();
    match code {
        KeyCode::Char('?' | 'i' | 'z' | 'S') => return false,
        KeyCode::Esc | KeyCode::Char('q' | '1'..='4') if !detail => return false,
        _ => {}
    }
    let page = model.ui.page(match model.varconn.height.get() {
        0 => PAGE,
        rows => rows.saturating_sub(1).max(1),
    });
    if let Some(step) = list_step(code, model.ui.vim_mode, page) {
        if detail {
            scroll_detail(model, step);
        } else {
            move_selection(model, step);
        }
        return true;
    }
    let variables = matches!(model.nav.base(), Screen::Variables { .. });
    match code {
        KeyCode::Esc | KeyCode::Char('q') => model.varconn.detail = None,
        KeyCode::Enter if !detail => open_detail(model),
        KeyCode::Char('r') => reveal(model),
        KeyCode::Char('y') => copy(model),
        KeyCode::Char('a') if variables => variable_edit::open_add(model),
        KeyCode::Char('e') if variables => variable_edit::open_edit(model),
        KeyCode::Char('d') if variables => variable_edit::open_delete(model),
        KeyCode::Char('a') => connection_edit::open_add(model),
        KeyCode::Char('e') => connection_edit::open_edit(model),
        KeyCode::Char('d') => connection_edit::open_delete(model),
        _ => {}
    }
    true
}

/// The variable the detail view shows, or the selected row of the Variables list.
pub(crate) fn shown_variable(model: &Model) -> Option<&Variable> {
    match &model.varconn.detail {
        Some(Detail::Variable { variable, .. }) => Some(variable),
        Some(Detail::Connection { .. }) => None,
        None => {
            if !matches!(model.nav.base(), Screen::Variables { .. }) {
                return None;
            }
            let Loaded::Ready(variables) = &model.varconn.variables else {
                return None;
            };
            variables.get(selected(model))
        }
    }
}

/// The id of the connection the detail view shows, or of the selected row of
/// the Connections list.
pub(crate) fn shown_connection(model: &Model) -> Option<String> {
    match &model.varconn.detail {
        Some(Detail::Connection { id, .. }) => Some(id.clone()),
        Some(Detail::Variable { .. }) => None,
        None => {
            if !matches!(model.nav.base(), Screen::Connections { .. }) {
                return None;
            }
            let Loaded::Ready(connections) = &model.varconn.connections else {
                return None;
            };
            connections
                .get(selected(model))
                .map(|c| c.connection_id.clone())
        }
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
    let rows = row_count(model);
    let (Screen::Variables { selected } | Screen::Connections { selected }) = model.nav.base_mut()
    else {
        return;
    };
    let to = cursor::land(*selected, rows, step);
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
    let tops = detail.line_count().saturating_sub(room) + 1;
    let scroll = detail.scroll_mut();
    *scroll = cursor::scroll(*scroll, tops, step);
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
    let Some(variable) = shown_variable(model).cloned() else {
        return;
    };
    let revealed = match &model.varconn.detail {
        Some(Detail::Variable { revealed, .. }) => *revealed,
        _ => model.varconn.revealed,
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

/// The cursor goes to `select_key` when a write set it. Otherwise the tab
/// keeps its row number while it reloads, so a shorter list pulls it back to
/// the last row. An open detail view takes the fresh copy of its variable, or
/// closes when the variable is gone.
pub fn apply_variables(model: &mut Model, variables: Vec<Variable>) {
    let select_key = model.varconn.select_key.take();
    let was = cursor_key(model);
    if let Some(Screen::Variables { selected }) = model.nav.root_mut(Tab::Variables) {
        let found = select_key.and_then(|key| variables.iter().position(|v| v.key == key));
        *selected = found
            .unwrap_or(*selected)
            .min(variables.len().saturating_sub(1));
    }
    if let Some(Detail::Variable { variable, .. }) = &mut model.varconn.detail {
        match variables.iter().find(|v| v.key == variable.key) {
            Some(fresh) => *variable = fresh.clone(),
            None => model.varconn.detail = None,
        }
    }
    model.varconn.variables_at = Some(model.now);
    model.varconn.variables = Loaded::Ready(variables);
    // A row number kept across a delete now holds another variable, whose
    // value must not show unasked.
    if cursor_key(model) != was {
        model.varconn.revealed = false;
    }
}

/// The key under the Variables cursor, whichever tab is open.
fn cursor_key(model: &Model) -> Option<String> {
    let Some(Screen::Variables { selected }) = model.nav.stack(Tab::Variables).first() else {
        return None;
    };
    let Loaded::Ready(variables) = &model.varconn.variables else {
        return None;
    };
    variables.get(*selected).map(|v| v.key.clone())
}

/// The cursor goes to `select_connection` when a write set it, and otherwise
/// keeps its row number, as `apply_variables` does. An open detail view
/// closes when its connection is gone.
pub fn apply_connections(model: &mut Model, connections: Vec<Connection>) {
    let select = model.varconn.select_connection.take();
    if let Some(Screen::Connections { selected }) = model.nav.root_mut(Tab::Connections) {
        let found = select.and_then(|id| connections.iter().position(|c| c.connection_id == id));
        *selected = found
            .unwrap_or(*selected)
            .min(connections.len().saturating_sub(1));
    }
    if let Some(Detail::Connection { id, .. }) = &model.varconn.detail
        && !connections.iter().any(|c| c.connection_id == *id)
    {
        model.varconn.detail = None;
    }
    model.varconn.connections_at = Some(model.now);
    model.varconn.connections = Loaded::Ready(connections);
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
        has_login: instance.login.is_some(),
    };
    fn failed<T>(what: &str, error: &ClientError, target: &Target) -> Loaded<T> {
        match error {
            ClientError::Forbidden => Loaded::Forbidden,
            _ => Loaded::Failed(panel_banner(what, error, target)),
        }
    }
    match request {
        RequestKey::Variables => {
            model.varconn.variables = failed("variables", error, &target);
        }
        RequestKey::Connections => {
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
    use crate::model::{Detail, Loaded, Screen, Tab, TerminalRequest, WorkerCommand};
    use crate::services::instance::{Response, ResponseBody};
    use crossterm::event::{KeyEvent, KeyModifiers};

    fn model() -> Model {
        let yaml = "instances:\n  - name: demo\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n  - name: other\n    kind: airflow\n    url: http://b\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, crate::logic::zone::Tz::UTC);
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
        ch(&mut m, '3');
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
        ch(&mut m, '4');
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
    fn entering_the_tabs_asks_for_their_data() {
        let mut m = model();
        ch(&mut m, '3');
        assert_eq!(*m.nav.base(), Screen::Variables { selected: 0 });
        assert_eq!(sent(&mut m), [RequestKey::Variables]);
        press(&mut m, KeyCode::Esc);
        assert_eq!(m.nav.tab(), Tab::Dags);
        ch(&mut m, '4');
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
        press(&mut m, KeyCode::Home);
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
    fn y_on_the_connections_list_copies_nothing() {
        let mut m = with_variables();
        ch(&mut m, '4');
        respond(
            &mut m,
            0,
            ResponseBody::Connections(vec![connection("warehouse", None), connection("aws", None)]),
        );
        press(&mut m, KeyCode::Down);
        assert!(matches!(m.varconn.variables, Loaded::Ready(_)));
        ch(&mut m, 'y');
        assert!(m.ui.terminal_requests.is_empty());
        assert!(
            m.ui.toasts.iter().all(|t| !t.message.starts_with("Copied")),
            "{:?}",
            m.ui.toasts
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
    fn leaving_the_tab_keeps_what_it_loaded_for_the_instance() {
        let mut m = with_variables();
        ch(&mut m, '4');
        assert!(matches!(m.varconn.variables, Loaded::Ready(_)));
        let mut m = with_variables();
        press(&mut m, KeyCode::Esc);
        assert!(matches!(m.nav.base(), Screen::DagList { .. }));
        assert!(matches!(m.varconn.variables, Loaded::Ready(_)));
        respond(
            &mut m,
            0,
            ResponseBody::Variables(vec![variable("late", "x")]),
        );
        let Loaded::Ready(variables) = &m.varconn.variables else {
            panic!("not loaded")
        };
        assert_eq!(variables[0].key, "late", "an answer on another tab lands");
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
    fn tab_does_nothing_on_variables_and_connections() {
        for mut m in [with_variables(), with_connections()] {
            let before = m.nav.base().clone();
            press(&mut m, KeyCode::Tab);
            assert_eq!(*m.nav.base(), before);
            assert!(sent(&mut m).is_empty());
            assert!(
                matches!(m.varconn.variables, Loaded::Ready(_))
                    || matches!(m.varconn.connections, Loaded::Ready(_))
            );
        }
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
        ch(&mut m, '3');
        respond(
            &mut m,
            0,
            ResponseBody::Error {
                request: RequestKey::Variables,
                error: ClientError::Forbidden,
            },
        );
        assert_eq!(m.varconn.variables, Loaded::Forbidden);
        ch(&mut m, '4');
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
        ch(&mut m, '3');
        let vars = (0..40).map(|i| variable(&format!("k{i}"), "v")).collect();
        respond(&mut m, 0, ResponseBody::Variables(vars));
        press(&mut m, KeyCode::PageDown);
        assert_eq!(*m.nav.base(), Screen::Variables { selected: 10 });
        press(&mut m, KeyCode::End);
        assert_eq!(*m.nav.base(), Screen::Variables { selected: 39 });
        press(&mut m, KeyCode::Home);
        assert_eq!(*m.nav.base(), Screen::Variables { selected: 0 });
        ch(&mut m, 'G');
        assert_eq!(*m.nav.base(), Screen::Variables { selected: 39 });
    }

    #[test]
    fn up_and_down_wrap_round_the_lists() {
        let mut m = with_variables();
        press(&mut m, KeyCode::Up);
        assert_eq!(*m.nav.base(), Screen::Variables { selected: 2 });
        press(&mut m, KeyCode::Down);
        assert_eq!(*m.nav.base(), Screen::Variables { selected: 0 });

        let mut m = with_connections();
        press(&mut m, KeyCode::Up);
        assert_eq!(*m.nav.base(), Screen::Connections { selected: 1 });
        press(&mut m, KeyCode::Down);
        assert_eq!(*m.nav.base(), Screen::Connections { selected: 0 });
    }

    #[test]
    fn the_detail_scroll_stops_at_the_ends() {
        let mut m = with_variables();
        press(&mut m, KeyCode::End);
        press(&mut m, KeyCode::Enter);
        m.varconn.height.set(1);
        let scroll = |m: &mut Model| *m.varconn.detail.as_mut().unwrap().scroll_mut();
        let last = m.varconn.detail.as_ref().unwrap().line_count() - 1;
        assert!(last > 0);
        press(&mut m, KeyCode::Up);
        assert_eq!(scroll(&mut m), 0);
        press(&mut m, KeyCode::End);
        assert_eq!(scroll(&mut m), last);
        press(&mut m, KeyCode::Down);
        assert_eq!(scroll(&mut m), last);
    }

    #[test]
    fn a_kept_cursor_past_the_end_of_a_new_list_lands_on_the_last_row() {
        let mut m = with_variables();
        press(&mut m, KeyCode::End);
        ch(&mut m, '1');
        ch(&mut m, '3');
        assert_eq!(*m.nav.base(), Screen::Variables { selected: 2 });
        respond(
            &mut m,
            0,
            ResponseBody::Variables(vec![variable("only", "x")]),
        );
        assert_eq!(*m.nav.base(), Screen::Variables { selected: 0 });

        let mut m = with_connections();
        press(&mut m, KeyCode::End);
        ch(&mut m, '1');
        ch(&mut m, '4');
        respond(&mut m, 0, ResponseBody::Connections(vec![]));
        assert_eq!(*m.nav.base(), Screen::Connections { selected: 0 });
    }
}
