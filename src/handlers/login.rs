//! `A`: run the selected instance's login command, then recheck the instances
//! that share it.

use std::io;
use std::process::ExitStatus;

use crate::handlers::terminal::handle_spawn_error;
use crate::model::{Model, TerminalRequest, Toast};

/// Queues the selected instance's login, or says how to set one up.
pub fn start(model: &mut Model) {
    let login = model
        .selected_instance()
        .and_then(|i| i.login.clone())
        .and_then(|name| model.logins.get(&name).map(|c| (name, c.clone())));
    match login {
        Some((name, command)) => model
            .ui
            .terminal_requests
            .push(TerminalRequest::Login { name, command }),
        None => model.ui.toasts.push(Toast::error(
            "No login command for this instance. Add login: to its config.",
        )),
    }
}

/// After the command exits: on success, recheck every instance that uses the
/// login, the selected one first. Nothing runs the command again.
pub fn finished(model: &mut Model, name: &str, result: io::Result<ExitStatus>) {
    match result {
        Ok(status) if status.success() => {
            let selected = model.selected;
            let mut uses: Vec<usize> = (0..model.instances.len())
                .filter(|&i| model.instances[i].login.as_deref() == Some(name))
                .collect();
            uses.sort_by_key(|&i| i != selected);
            for &index in &uses {
                model.begin_check(index);
            }
            let noun = if uses.len() == 1 {
                "instance"
            } else {
                "instances"
            };
            model.ui.toasts.push(Toast::info(format!(
                "Logged in with {name}. Rechecking {} {noun}.",
                uses.len()
            )));
        }
        Ok(_) => model.ui.toasts.push(Toast::error("Login command failed.")),
        Err(err) => handle_spawn_error(model, "sh", &err),
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::process::ExitStatusExt;

    use super::*;
    use crate::config::Config;
    use crate::handlers::responses::apply;
    use crate::logic::startup::{CheckReport, CheckStep};
    use crate::model::{TerminalRequest, ToastKind, WorkerCommand};
    use crate::services::instance::{Request, Response, ResponseBody};

    /// `a` and `b` share the login `work`; `c` has none.
    fn model() -> Model {
        let yaml = "logins:\n  work:\n    command: \"saml2aws login\"\ninstances:\n  - name: a\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n    login: work\n  - name: b\n    kind: airflow\n    url: http://b\n    username: u\n    password: p\n    login: work\n  - name: c\n    kind: airflow\n    url: http://c\n    username: u\n    password: p\n";
        Model::from_config(
            &Config::from_yaml(yaml, &|_| None).unwrap(),
            crate::logic::zone::Tz::UTC,
        )
    }

    fn exit(code: i32) -> io::Result<ExitStatus> {
        Ok(ExitStatus::from_raw(code << 8))
    }

    fn last_toast(m: &Model) -> (&str, ToastKind) {
        let t = m.ui.toasts.last().expect("a toast");
        (t.message.as_str(), t.kind)
    }

    fn checked(m: &Model) -> Vec<usize> {
        m.outbox
            .iter()
            .filter_map(|c| match c {
                WorkerCommand::Send {
                    instance,
                    request: Request::Check,
                } => Some(*instance),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_queues_the_login_of_the_selected_instance() {
        let mut m = model();
        m.selected = 1;
        start(&mut m);
        assert_eq!(
            m.ui.terminal_requests,
            [TerminalRequest::Login {
                name: "work".into(),
                command: "saml2aws login".into(),
            }]
        );
    }

    #[test]
    fn a_without_a_login_says_how_to_add_one() {
        let mut m = model();
        m.selected = 2;
        start(&mut m);
        assert!(m.ui.terminal_requests.is_empty());
        assert_eq!(
            last_toast(&m).0,
            "No login command for this instance. Add login: to its config."
        );
    }

    #[test]
    fn success_rechecks_instances_with_that_login_on_screen_first() {
        let mut m = model();
        m.selected = 1;
        finished(&mut m, "work", exit(0));
        assert_eq!(checked(&m), [1, 0]);
        assert_eq!(
            last_toast(&m),
            (
                "Logged in with work. Rechecking 2 instances.",
                ToastKind::Info
            )
        );
    }

    #[test]
    fn one_instance_is_singular() {
        let yaml = "logins:\n  solo:\n    command: \"true\"\ninstances:\n  - name: a\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n    login: solo\n";
        let mut m = Model::from_config(
            &Config::from_yaml(yaml, &|_| None).unwrap(),
            crate::logic::zone::Tz::UTC,
        );
        finished(&mut m, "solo", exit(0));
        assert_eq!(
            last_toast(&m).0,
            "Logged in with solo. Rechecking 1 instance."
        );
    }

    #[test]
    fn failure_rechecks_nothing() {
        let mut m = model();
        finished(&mut m, "work", exit(1));
        assert!(checked(&m).is_empty());
        assert_eq!(last_toast(&m), ("Login command failed.", ToastKind::Error));
    }

    #[test]
    fn command_not_found_is_a_failure() {
        let mut m = model();
        finished(&mut m, "work", exit(127));
        assert!(checked(&m).is_empty());
        assert_eq!(last_toast(&m), ("Login command failed.", ToastKind::Error));
    }

    #[test]
    fn spawn_error_uses_the_spawn_toast() {
        let mut m = model();
        finished(
            &mut m,
            "work",
            Err(io::Error::from(io::ErrorKind::NotFound)),
        );
        assert!(checked(&m).is_empty());
        let (text, kind) = last_toast(&m);
        assert!(text.starts_with("Could not start sh:"), "{text}");
        assert_eq!(kind, ToastKind::Error);
    }

    #[test]
    fn a_failed_recheck_never_runs_the_login() {
        let mut m = model();
        finished(&mut m, "work", exit(0));
        let report = CheckReport {
            first_dag: None,
            ok: false,
            failed_step: Some(CheckStep::Credentials),
            message: "AWS credentials expired. Press A to log in, or log in and press r".into(),
            version: None,
            version_warning: None,
            dag_count: None,
            why: String::new(),
            transient: false,
        };
        apply(
            &mut m,
            Response {
                instance: 0,
                body: ResponseBody::Checked(report),
            },
        );
        assert!(m.ui.terminal_requests.is_empty());
    }
}
