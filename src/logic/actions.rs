//! The words for every write outcome.

use crate::airflow::client::ClientError;
use crate::logic::banner::short_phrase;
use crate::services::instance::RequestKey;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    Pause,
    Unpause,
    Trigger,
    Clear,
}

/// What a 403 on a write means.
pub const ROLE: &str = "Airflow says your role can't do this. Pause, clear and trigger need the User role or higher, with access to this DAG.";

impl Action {
    pub fn noun(self) -> &'static str {
        match self {
            Action::Pause => "pause",
            Action::Unpause => "unpause",
            Action::Trigger => "trigger",
            Action::Clear => "clear",
        }
    }
}

/// The action and DAG id of a write request, or `None` for a read.
pub fn write_action(key: &RequestKey) -> Option<(Action, &str)> {
    match key {
        RequestKey::SetPaused { dag_id, paused } => {
            let action = if *paused {
                Action::Pause
            } else {
                Action::Unpause
            };
            Some((action, dag_id))
        }
        RequestKey::Trigger { dag_id, .. } => Some((Action::Trigger, dag_id)),
        RequestKey::Clear { dag_id, .. } => Some((Action::Clear, dag_id)),
        _ => None,
    }
}

pub fn success_text(action: Action, dag_id: &str) -> String {
    match action {
        Action::Pause => format!("Paused {dag_id}."),
        Action::Unpause => format!("Unpaused {dag_id}."),
        Action::Trigger => format!("Triggered {dag_id}."),
        Action::Clear => format!("Cleared {dag_id}."),
    }
}

/// What Airflow cleared, counting a task with many mapped instances once.
pub fn cleared_text(dag_id: &str, tis: &[crate::airflow::types::TiRef]) -> String {
    let mut tasks: Vec<&str> = tis.iter().map(|t| t.task_id.as_str()).collect();
    tasks.sort_unstable();
    tasks.dedup();
    match tasks.len() {
        0 => format!("Airflow cleared no task in {dag_id}. Nothing matched any more."),
        1 => format!("Cleared 1 task in {dag_id}."),
        n => format!("Cleared {n} tasks in {dag_id}."),
    }
}

pub fn triggered_text(dag_id: &str, run_id: &str) -> String {
    format!("Triggered {dag_id}. Run {run_id}.")
}

/// The write may or may not have landed: no answer, a gateway that gave up,
/// or a success answer airbud couldn't read.
fn unknown_outcome(error: &ClientError) -> bool {
    matches!(
        error,
        ClientError::Timeout
            | ClientError::Network(_)
            | ClientError::Decode(_)
            | ClientError::Http {
                status: 502..=504,
                ..
            }
    )
}

/// Airflow's own words for a refused trigger: the `detail` of a 400 or 409.
pub fn airflow_detail(error: &ClientError) -> Option<String> {
    let ClientError::Http {
        status: 400 | 409,
        body,
    } = error
    else {
        return None;
    };
    let value: serde_json::Value = serde_json::from_str(body).ok()?;
    let detail = value.get("detail")?.as_str()?.trim();
    (!detail.is_empty()).then(|| detail.to_string())
}

/// A refusal the trigger form shows in place, with the edits kept.
pub fn shown_in_form(action: Action, error: &ClientError) -> bool {
    action == Action::Trigger
        && matches!(
            error,
            ClientError::Http {
                status: 400 | 409,
                ..
            }
        )
}

pub fn failure_text(action: Action, dag_id: &str, error: &ClientError) -> String {
    match error {
        ClientError::Forbidden => ROLE.to_string(),
        ClientError::NotFound => "Airflow no longer has that DAG or run.".to_string(),
        e if unknown_outcome(e) => format!(
            "Airflow did not answer. The {} may or may not have happened. Refreshing to check.",
            action.noun()
        ),
        ClientError::Connect(_) => "Could not reach Airflow. Nothing was changed.".to_string(),
        _ => format!(
            "Couldn't {} {dag_id}: {}.",
            action.noun(),
            short_phrase(error)
        ),
    }
}

/// True when the write may or may not have landed, or its target is gone, so
/// the screen's data is worth reloading.
pub fn refresh_after(error: &ClientError) -> bool {
    matches!(error, ClientError::NotFound) || unknown_outcome(error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logic::banner::short_phrase;

    const ROLE: &str = "Airflow says your role can't do this. Pause, clear and trigger need the User role or higher, with access to this DAG.";

    #[test]
    fn each_failure_has_its_own_text() {
        let f = |a, e: ClientError| failure_text(a, "write_pause", &e);
        assert_eq!(f(Action::Pause, ClientError::Forbidden), ROLE);
        assert_eq!(
            f(Action::Pause, ClientError::NotFound),
            "Airflow no longer has that DAG or run."
        );
        assert_eq!(
            f(Action::Pause, ClientError::Timeout),
            "Airflow did not answer. The pause may or may not have happened. Refreshing to check."
        );
        assert_eq!(
            f(Action::Unpause, ClientError::Network("reset".into())),
            "Airflow did not answer. The unpause may or may not have happened. Refreshing to check."
        );
        assert_eq!(
            f(Action::Pause, ClientError::Connect("refused".into())),
            "Could not reach Airflow. Nothing was changed."
        );
    }

    #[test]
    fn a_401_or_400_write_gets_the_short_phrase() {
        for e in [
            ClientError::Unauthorized,
            ClientError::Http {
                status: 400,
                body: "bad".into(),
            },
        ] {
            let text = failure_text(Action::Pause, "write_pause", &e);
            assert_eq!(
                text,
                format!("Couldn't pause write_pause: {}.", short_phrase(&e))
            );
            assert!(!text.contains("role"));
        }
    }

    #[test]
    fn success_says_what_happened() {
        assert_eq!(success_text(Action::Pause, "a"), "Paused a.");
        assert_eq!(success_text(Action::Unpause, "a"), "Unpaused a.");
    }

    #[test]
    fn only_timeouts_network_errors_and_404s_refresh() {
        assert!(refresh_after(&ClientError::NotFound));
        assert!(refresh_after(&ClientError::Timeout));
        assert!(refresh_after(&ClientError::Network("x".into())));
        assert!(!refresh_after(&ClientError::Connect("x".into())));
        assert!(!refresh_after(&ClientError::Forbidden));
        assert!(!refresh_after(&ClientError::Unauthorized));
    }

    #[test]
    fn write_action_names_pause_keys_only() {
        let pause = RequestKey::SetPaused {
            dag_id: "d".into(),
            paused: true,
        };
        let unpause = RequestKey::SetPaused {
            dag_id: "d".into(),
            paused: false,
        };
        assert_eq!(write_action(&pause), Some((Action::Pause, "d")));
        assert_eq!(write_action(&unpause), Some((Action::Unpause, "d")));
        assert_eq!(write_action(&RequestKey::DagRuns), None);
        assert_eq!(Action::Pause.noun(), "pause");
        assert_eq!(Action::Unpause.noun(), "unpause");
    }

    fn http(status: u16, body: &str) -> ClientError {
        ClientError::Http {
            status,
            body: body.into(),
        }
    }

    #[test]
    fn trigger_texts() {
        let key = RequestKey::Trigger {
            dag_id: "d".into(),
            body: String::new(),
        };
        assert_eq!(write_action(&key), Some((Action::Trigger, "d")));
        assert_eq!(Action::Trigger.noun(), "trigger");
        assert_eq!(
            triggered_text("write_trigger", "manual__2026-12-01T06:00:00+00:00"),
            "Triggered write_trigger. Run manual__2026-12-01T06:00:00+00:00."
        );
        assert_eq!(
            failure_text(Action::Trigger, "d", &ClientError::Timeout),
            "Airflow did not answer. The trigger may or may not have happened. Refreshing to check."
        );
    }

    #[test]
    fn gateway_errors_and_bad_answers_are_unknown_outcomes() {
        for e in [
            http(502, "bad gateway"),
            http(503, ""),
            http(504, "<html>gateway timeout</html>"),
            ClientError::Decode("expected value".into()),
        ] {
            for (action, noun) in [(Action::Pause, "pause"), (Action::Trigger, "trigger")] {
                assert_eq!(
                    failure_text(action, "d", &e),
                    format!(
                        "Airflow did not answer. The {noun} may or may not have happened. Refreshing to check."
                    ),
                    "{e:?}"
                );
            }
            assert!(refresh_after(&e), "{e:?}");
        }
        assert!(!refresh_after(&http(500, "")));
        assert!(!refresh_after(&http(400, "")));
    }

    #[test]
    fn airflow_detail_reads_the_problem_detail() {
        let detail = "Invalid input for param window_days: 99 is greater than the maximum of 31";
        let body = format!(
            r#"{{"detail":"{detail}","status":400,"title":"Bad Request","type":"https://airflow.apache.org/docs/apache-airflow/2.10.1/stable-rest-api-ref.html#section/Errors/BadRequest"}}"#
        );
        assert_eq!(airflow_detail(&http(400, &body)).as_deref(), Some(detail));
        let exists = r#"{"detail":"DAGRun with DAG ID: 'd' and DAGRun logical date: '2026-12-01 06:00:00+00:00' already exists","status":409,"title":"Conflict","type":"x"}"#;
        assert!(
            airflow_detail(&http(409, exists))
                .unwrap()
                .contains("already exists")
        );
        assert_eq!(airflow_detail(&http(500, &body)), None);
        assert_eq!(airflow_detail(&http(400, "not json")), None);
        assert_eq!(airflow_detail(&http(400, r#"{"detail":""}"#)), None);
        assert_eq!(airflow_detail(&ClientError::Forbidden), None);
    }

    fn tirefs(tasks: &[&str]) -> Vec<crate::airflow::types::TiRef> {
        tasks
            .iter()
            .map(|t| crate::airflow::types::TiRef {
                dag_id: "d".into(),
                dag_run_id: "r".into(),
                task_id: (*t).into(),
            })
            .collect()
    }

    #[test]
    fn cleared_counts_tasks_not_instances() {
        assert_eq!(
            cleared_text("d", &tirefs(&["fanout", "fanout", "fanout", "load"])),
            "Cleared 2 tasks in d."
        );
        assert_eq!(
            cleared_text("d", &tirefs(&["load"])),
            "Cleared 1 task in d."
        );
        assert_eq!(
            cleared_text("d", &[]),
            "Airflow cleared no task in d. Nothing matched any more."
        );
    }

    #[test]
    fn clear_is_a_write_and_its_preview_is_not() {
        let run = crate::airflow::client::Clear {
            run_id: "r".into(),
            task_id: None,
            downstream: false,
            only_failed: true,
        };
        let clear = RequestKey::Clear {
            dag_id: "d".into(),
            clear: run.clone(),
        };
        assert_eq!(write_action(&clear), Some((Action::Clear, "d")));
        assert_eq!(
            write_action(&RequestKey::ClearPreview {
                dag_id: "d".into(),
                clear: run,
            }),
            None
        );
        assert_eq!(Action::Clear.noun(), "clear");
        assert_eq!(
            failure_text(Action::Clear, "d", &ClientError::Timeout),
            "Airflow did not answer. The clear may or may not have happened. Refreshing to check."
        );
    }

    #[test]
    fn only_trigger_400_and_409_show_in_the_form() {
        assert!(shown_in_form(Action::Trigger, &http(400, "")));
        assert!(shown_in_form(Action::Trigger, &http(409, "")));
        assert!(!shown_in_form(Action::Trigger, &http(500, "")));
        assert!(!shown_in_form(Action::Trigger, &ClientError::Forbidden));
        assert!(!shown_in_form(Action::Pause, &http(400, "")));
    }
}
