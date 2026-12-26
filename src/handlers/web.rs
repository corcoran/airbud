//! `W`: open the screen in the Airflow web UI.

use crate::airflow::client::{ClientError, WebLogin};
use crate::logic::startup::{Call, classify, failure_message};
use crate::logic::web_url::path_for;
use crate::model::web::{FOLLOW_UP_AFTER, FollowUp};
use crate::model::{Model, Toast, WorkerCommand};
use crate::services::instance::Request;

/// `W`. Plain Airflow opens the page. MWAA needs a login first: it asks the
/// worker for a login link, and `on_login` opens it when it arrives. Within
/// 11 hours of an earlier login the page opens at once.
pub fn open(model: &mut Model) {
    let path = path_for(model.nav.base());
    let instance = model.selected;
    let Some(state) = model.instances.get(instance) else {
        return;
    };
    if !state.mwaa {
        if let Some(base) = state.web_base.clone() {
            launch(model, &format!("{base}{path}"));
        }
        return;
    }
    let Some(origin) = model
        .web
        .origin_if_logged_in(instance, model.now)
        .map(str::to_string)
    else {
        model.web.awaiting.insert(instance, path);
        model.outbox.push(WorkerCommand::Send {
            instance,
            request: Request::MintWebLogin,
        });
        return;
    };
    let url = format!("{origin}{path}");
    // This instance's login link is still on its way to the browser: its page waits for it
    if let Some(follow_up) = model
        .web
        .follow_ups
        .iter_mut()
        .find(|f| f.instance == instance)
    {
        follow_up.url = url;
        model.ui.toasts.push(Toast::info("Opened in your browser"));
    } else {
        launch(model, &url);
    }
}

/// The worker's login link for `instance`. Opens it, then the page a moment later.
pub fn on_login(model: &mut Model, instance: usize, login: WebLogin) {
    let Some(path) = model.web.awaiting.remove(&instance) else {
        return;
    };
    model
        .web
        .record_login(instance, login.origin.clone(), model.now);
    if launch(model, &login.login_url) {
        model.web.follow_ups.push(FollowUp {
            instance,
            url: format!("{}{path}", login.origin),
            due: model.now + FOLLOW_UP_AFTER,
        });
    }
}

/// The login link could not be made.
pub fn on_login_error(model: &mut Model, instance: usize, error: &ClientError) {
    if model.web.awaiting.remove(&instance).is_none() {
        return;
    }
    let Some(state) = model.instances.get(instance) else {
        return;
    };
    let (step, check) = classify(true, Call::Version, error);
    let message = failure_message(
        step,
        &check,
        &state.host,
        &state.env,
        &state.region,
        state.login.is_some(),
    );
    model.ui.toasts.push(Toast::error(message));
}

/// Queues the open request and says so. False when `open_command` can't be used.
fn launch(model: &mut Model, url: &str) -> bool {
    match model.open_request(url) {
        Ok(request) => {
            model.ui.terminal_requests.push(request);
            model.ui.toasts.push(Toast::info("Opened in your browser"));
            true
        }
        Err(message) => {
            model.ui.toasts.push(Toast::error(message));
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::airflow::client::LoginError;
    use crate::config::Config;
    use crate::handlers::keyboard::handle_key;
    use crate::handlers::responses::apply;
    use crate::model::{GridCursor, Screen, TerminalRequest, ToastKind};
    use crate::services::instance::{RequestKey, Response, ResponseBody};
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
    use jiff::SignedDuration;

    const YAML: &str = "open_command: opener --new-tab\ninstances:\n  - name: plain\n    kind: airflow\n    url: http://a:1/\n    username: u\n    password: p\n  - name: cloud\n    kind: mwaa\n    environment: env-1\n    region: eu-west-1\n";

    const LOGIN_URL: &str = "https://h.example/aws_mwaa/aws-console-sso?login=true#SECRETTOKEN";

    fn model() -> Model {
        let mut m = Model::from_config(
            &Config::from_yaml(YAML, &|_| None).unwrap(),
            crate::logic::zone::Tz::UTC,
        );
        m.now = "2026-11-28T10:00:00Z".parse::<jiff::Timestamp>().unwrap();
        m
    }

    fn press_w(m: &mut Model) {
        handle_key(m, KeyEvent::new(KeyCode::Char('W'), KeyModifiers::SHIFT));
    }

    fn opened(m: &mut Model) -> Vec<Vec<String>> {
        std::mem::take(&mut m.ui.terminal_requests)
            .into_iter()
            .map(|r| match r {
                TerminalRequest::OpenInBackground { program, args } => {
                    assert_eq!(program, "opener");
                    args
                }
                other => panic!("{other:?}"),
            })
            .collect()
    }

    fn login() -> WebLogin {
        WebLogin {
            origin: "https://h.example".into(),
            login_url: LOGIN_URL.into(),
        }
    }

    fn mint_requests(m: &Model) -> usize {
        m.outbox
            .iter()
            .filter(|c| {
                matches!(
                    c,
                    WorkerCommand::Send {
                        request: Request::MintWebLogin,
                        ..
                    }
                )
            })
            .count()
    }

    fn open_details_on_cloud(m: &mut Model) {
        m.selected = 1;
        m.nav.push(Screen::DagDetails {
            dag_id: "my dag".into(),
            cursor: GridCursor::None,
            scroll: 0,
        });
    }

    #[test]
    fn w_on_plain_airflow_opens_the_page_at_once() {
        let mut m = model();
        m.nav.push(Screen::DagDetails {
            dag_id: "etl".into(),
            cursor: GridCursor::None,
            scroll: 0,
        });
        press_w(&mut m);
        assert_eq!(opened(&mut m), [["--new-tab", "http://a:1/dags/etl/grid"]]);
        assert_eq!(m.ui.toasts[0].message, "Opened in your browser");
        assert_eq!(mint_requests(&m), 0);
    }

    #[test]
    fn w_on_mwaa_uses_login_url() {
        let mut m = model();
        open_details_on_cloud(&mut m);
        press_w(&mut m);
        assert_eq!(mint_requests(&m), 1, "asks the worker for a login link");
        assert!(m.ui.terminal_requests.is_empty());

        apply(
            &mut m,
            Response {
                instance: 1,
                body: ResponseBody::WebLogin(login()),
            },
        );
        assert_eq!(opened(&mut m), [["--new-tab", LOGIN_URL]]);
        assert_eq!(m.ui.toasts[0].message, "Opened in your browser");

        m.now += SignedDuration::from_millis(2900);
        m.tick_web();
        assert!(m.ui.terminal_requests.is_empty(), "not before about 3 s");
        m.now += SignedDuration::from_millis(200);
        m.tick_web();
        assert_eq!(
            opened(&mut m),
            [["--new-tab", "https://h.example/dags/my%20dag/grid"]]
        );
        m.now += SignedDuration::from_secs(10);
        m.tick_web();
        assert!(m.ui.terminal_requests.is_empty(), "the link opens once");
    }

    #[test]
    fn w_on_mwaa_within_11_hours_opens_the_page_directly() {
        let mut m = model();
        open_details_on_cloud(&mut m);
        press_w(&mut m);
        apply(
            &mut m,
            Response {
                instance: 1,
                body: ResponseBody::WebLogin(login()),
            },
        );
        m.now += SignedDuration::from_secs(5);
        m.tick_web();
        opened(&mut m);
        m.outbox.clear();

        m.now += SignedDuration::from_hours(10);
        press_w(&mut m);
        assert_eq!(
            opened(&mut m),
            [["--new-tab", "https://h.example/dags/my%20dag/grid"]]
        );
        assert_eq!(mint_requests(&m), 0);

        m.now += SignedDuration::from_hours(2);
        press_w(&mut m);
        assert!(m.ui.terminal_requests.is_empty());
        assert_eq!(
            mint_requests(&m),
            1,
            "a login older than 11 hours is renewed"
        );
    }

    #[test]
    fn a_second_w_before_the_page_link_changes_that_link() {
        let mut m = model();
        open_details_on_cloud(&mut m);
        press_w(&mut m);
        apply(
            &mut m,
            Response {
                instance: 1,
                body: ResponseBody::WebLogin(login()),
            },
        );
        opened(&mut m);
        m.nav.pop();
        press_w(&mut m);
        assert!(m.ui.terminal_requests.is_empty());
        m.now += SignedDuration::from_secs(4);
        m.tick_web();
        assert_eq!(opened(&mut m), [["--new-tab", "https://h.example/home"]]);
    }

    const YAML3: &str = "open_command: opener\ninstances:\n  - name: a\n    kind: mwaa\n    environment: env-a\n    region: eu-west-1\n  - name: b\n    kind: mwaa\n    environment: env-b\n    region: eu-west-1\n";

    fn two_mwaa() -> Model {
        let mut m = Model::from_config(
            &Config::from_yaml(YAML3, &|_| None).unwrap(),
            crate::logic::zone::Tz::UTC,
        );
        m.now = "2026-11-28T10:00:00Z".parse::<jiff::Timestamp>().unwrap();
        m
    }

    fn login_of(instance: usize) -> Response {
        let host = ["https://a.example", "https://b.example"][instance];
        Response {
            instance,
            body: ResponseBody::WebLogin(WebLogin {
                origin: host.into(),
                login_url: format!("{host}/aws_mwaa/aws-console-sso?login=true#tok{instance}"),
            }),
        }
    }

    fn page_on(m: &mut Model, instance: usize, dag: &str) {
        m.selected = instance;
        m.nav = crate::model::Nav::new();
        m.nav.push(Screen::DagDetails {
            dag_id: dag.into(),
            cursor: GridCursor::None,
            scroll: 0,
        });
    }

    fn urls(m: &mut Model) -> Vec<String> {
        opened(m).into_iter().map(|a| a[0].clone()).collect()
    }

    #[test]
    fn w_on_another_instance_leaves_a_pending_link_alone() {
        let mut m = two_mwaa();
        // B has a login from earlier
        m.web.record_login(1, "https://b.example".into(), m.now);
        page_on(&mut m, 0, "da");
        press_w(&mut m);
        apply(&mut m, login_of(0));
        assert_eq!(
            urls(&mut m),
            ["https://a.example/aws_mwaa/aws-console-sso?login=true#tok0"]
        );

        m.now += SignedDuration::from_secs(1);
        page_on(&mut m, 1, "db");
        press_w(&mut m);
        assert_eq!(
            urls(&mut m),
            ["https://b.example/dags/db/grid"],
            "B opens now"
        );

        m.now += SignedDuration::from_secs(2);
        m.tick_web();
        assert_eq!(
            urls(&mut m),
            ["https://a.example/dags/da/grid"],
            "A at its own time"
        );
        m.tick_web();
        assert!(m.ui.terminal_requests.is_empty());
    }

    #[test]
    fn two_instances_logging_in_together_both_open_their_pages() {
        let mut m = two_mwaa();
        page_on(&mut m, 0, "da");
        press_w(&mut m);
        m.now += SignedDuration::from_secs(1);
        page_on(&mut m, 1, "db");
        press_w(&mut m);
        apply(&mut m, login_of(0));
        apply(&mut m, login_of(1));
        assert_eq!(
            urls(&mut m),
            [
                "https://a.example/aws_mwaa/aws-console-sso?login=true#tok0",
                "https://b.example/aws_mwaa/aws-console-sso?login=true#tok1"
            ]
        );
        m.now += SignedDuration::from_secs(4);
        m.tick_web();
        let mut pages = urls(&mut m);
        pages.sort();
        assert_eq!(
            pages,
            [
                "https://a.example/dags/da/grid",
                "https://b.example/dags/db/grid"
            ]
        );
    }

    #[test]
    fn w_twice_on_one_instance_keeps_one_pending_link_at_the_latest_page() {
        let mut m = two_mwaa();
        page_on(&mut m, 0, "da");
        press_w(&mut m);
        apply(&mut m, login_of(0));
        opened(&mut m);
        page_on(&mut m, 0, "da2");
        press_w(&mut m);
        assert!(m.ui.terminal_requests.is_empty(), "nothing new opens");
        m.now += SignedDuration::from_secs(4);
        m.tick_web();
        assert_eq!(urls(&mut m), ["https://a.example/dags/da2/grid"]);
        m.tick_web();
        assert!(m.ui.terminal_requests.is_empty());
    }

    #[test]
    fn a_login_for_another_instance_opens_nothing() {
        let mut m = model();
        open_details_on_cloud(&mut m);
        press_w(&mut m);
        apply(
            &mut m,
            Response {
                instance: 0,
                body: ResponseBody::WebLogin(login()),
            },
        );
        assert!(m.ui.terminal_requests.is_empty());
    }

    #[test]
    fn a_failed_login_raises_the_startup_wording_and_nothing_opens() {
        let mut m = model();
        open_details_on_cloud(&mut m);
        press_w(&mut m);
        apply(
            &mut m,
            Response {
                instance: 1,
                body: ResponseBody::Error {
                    request: RequestKey::WebLogin,
                    error: ClientError::Login(LoginError::CredentialsExpired),
                },
            },
        );
        assert!(m.ui.terminal_requests.is_empty());
        assert_eq!(m.ui.toasts.len(), 1);
        assert_eq!(m.ui.toasts[0].kind, ToastKind::Error);
        assert!(
            m.ui.toasts[0]
                .message
                .starts_with("AWS credentials expired")
        );
        assert!(m.web.awaiting.is_empty());
    }

    #[test]
    fn the_login_url_is_in_no_toast_and_no_debug_text() {
        let mut m = model();
        open_details_on_cloud(&mut m);
        press_w(&mut m);
        let response = Response {
            instance: 1,
            body: ResponseBody::WebLogin(login()),
        };
        assert!(!format!("{response:?}").contains("SECRETTOKEN"));
        apply(&mut m, response);
        assert!(
            m.ui.toasts
                .iter()
                .all(|t| !t.message.contains("SECRETTOKEN"))
        );
        assert!(!format!("{:?}", m.web).contains("SECRETTOKEN"));
    }

    #[test]
    fn a_broken_open_command_raises_an_error_toast() {
        let mut m = model();
        m.open_command = Some("'unclosed".into());
        press_w(&mut m);
        assert!(m.ui.terminal_requests.is_empty());
        assert_eq!(m.ui.toasts[0].kind, ToastKind::Error);
        m.ui.toasts.clear();
        m.open_command = Some("  ".into());
        press_w(&mut m);
        assert_eq!(m.ui.toasts[0].kind, ToastKind::Error);
    }

    #[test]
    fn the_default_opener_is_the_platform_one() {
        let mut m = model();
        m.open_command = None;
        let TerminalRequest::OpenInBackground { program, args } =
            m.open_request("http://x/home").unwrap()
        else {
            panic!()
        };
        assert_eq!(
            program,
            if cfg!(target_os = "macos") {
                "open"
            } else {
                "xdg-open"
            }
        );
        assert_eq!(args, ["http://x/home"]);
    }
}
