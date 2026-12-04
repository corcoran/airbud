//! The words for every write outcome.

use crate::airflow::client::ClientError;
use crate::logic::banner::short_phrase;
use crate::services::instance::{Item, ItemWrite, RequestKey, Stop};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    Pause,
    Unpause,
    Trigger,
    Clear,
    Mark,
    AddVariable,
    EditVariable,
    DeleteVariable,
    AddConnection,
    EditConnection,
    DeleteConnection,
}

/// What a 403 on a write means.
pub const ROLE: &str = "Airflow says your role can't do this. Pause, clear, trigger and mark need the User role or higher, with access to this DAG.";

/// What a production dialog says when a key other than `y` or Esc closes it.
pub const PRODUCTION_CANCELLED: &str = "Cancelled. On production, only y confirms.";

/// What a production review says when a key other than `y` or Esc sends it
/// back to its form.
pub const PRODUCTION_BACK: &str = "Back to the form. On production, only y confirms.";

/// What a 403 on a variable or connection write means.
pub const EDIT_ROLE: &str = "Airflow says your role can't do this. Changing variables and connections needs the Op role or higher.";

impl Action {
    pub fn noun(self) -> &'static str {
        match self {
            Action::Pause => "pause",
            Action::Unpause => "unpause",
            Action::Trigger => "trigger",
            Action::Clear => "clear",
            Action::Mark => "mark",
            Action::AddVariable | Action::AddConnection => "add",
            Action::EditVariable | Action::EditConnection => "save",
            Action::DeleteVariable | Action::DeleteConnection => "delete",
        }
    }

    /// What a variable or connection action changes, or `None` for a DAG action.
    pub fn item(self) -> Option<Item> {
        match self {
            Action::AddVariable | Action::EditVariable | Action::DeleteVariable => {
                Some(Item::Variable)
            }
            Action::AddConnection | Action::EditConnection | Action::DeleteConnection => {
                Some(Item::Connection)
            }
            Action::Pause | Action::Unpause | Action::Trigger | Action::Clear | Action::Mark => {
                None
            }
        }
    }
}

/// The action and target of a write request, or `None` for a read. The
/// target is a DAG id, the key of a variable write, or the id of a
/// connection write.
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
        RequestKey::MarkTask { dag_id, .. } | RequestKey::MarkRun { dag_id, .. } => {
            Some((Action::Mark, dag_id))
        }
        RequestKey::AddVariable { variable } => Some((Action::AddVariable, &variable.key)),
        RequestKey::EditVariable { opened, .. } => Some((Action::EditVariable, &opened.key)),
        RequestKey::DeleteVariable { opened } => Some((Action::DeleteVariable, &opened.key)),
        RequestKey::AddConnection { connection } => {
            Some((Action::AddConnection, &connection.connection_id))
        }
        RequestKey::EditConnection { opened, .. } => {
            Some((Action::EditConnection, &opened.connection_id))
        }
        RequestKey::DeleteConnection { opened } => {
            Some((Action::DeleteConnection, &opened.connection_id))
        }
        _ => None,
    }
}

pub fn success_text(action: Action, dag_id: &str) -> String {
    match action {
        Action::AddVariable | Action::AddConnection => format!("Added {dag_id}."),
        Action::EditVariable | Action::EditConnection => format!("Saved {dag_id}."),
        Action::DeleteVariable | Action::DeleteConnection => format!("Deleted {dag_id}."),
        Action::Pause => format!("Paused {dag_id}."),
        Action::Unpause => format!("Unpaused {dag_id}."),
        Action::Trigger => format!("Triggered {dag_id}."),
        Action::Clear => format!("Cleared {dag_id}."),
        Action::Mark => format!("Marked {dag_id}."),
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
    matches!(
        action,
        Action::Trigger
            | Action::AddVariable
            | Action::EditVariable
            | Action::AddConnection
            | Action::EditConnection
    ) && matches!(
        error,
        ClientError::Http {
            status: 400 | 409,
            ..
        }
    )
}

pub fn failure_text(action: Action, dag_id: &str, error: &ClientError) -> String {
    if action.item().is_some() {
        return item_failure_text(action, dag_id, error);
    }
    match error {
        ClientError::Forbidden => ROLE.to_string(),
        ClientError::NotFound => "Airflow no longer has that DAG or run.".to_string(),
        e if unknown_outcome(e) => format!(
            "Airflow did not answer. The {} may or may not have happened. airbud will refresh to check.",
            action.noun()
        ),
        ClientError::Connect(_) => "Could not reach Airflow. Nothing changed.".to_string(),
        _ => format!(
            "Couldn't {} {dag_id}: {}.",
            action.noun(),
            short_phrase(error)
        ),
    }
}

fn item_failure_text(action: Action, key: &str, error: &ClientError) -> String {
    match error {
        ClientError::Forbidden => EDIT_ROLE.to_string(),
        ClientError::NotFound => format!("{key} no longer exists."),
        e if unknown_outcome(e) => format!(
            "Airflow did not answer. The change to {key} may or may not have happened. airbud will reload it to check."
        ),
        ClientError::Connect(_) => "Could not reach Airflow. Nothing changed.".to_string(),
        _ => format!("Couldn't {} {key}: {}.", action.noun(), short_phrase(error)),
    }
}

/// Why a variable or connection write was not sent. `Stop::Exists` is the
/// add form's own error.
pub fn stop_text(item: Item, key: &str, write: ItemWrite, stop: &Stop) -> String {
    let (verb, done) = match write {
        ItemWrite::Deleted => ("deleting", "deleted"),
        _ => ("saving", "saved"),
    };
    match stop {
        Stop::Exists => match item {
            Item::Variable => format!("A variable named {key} already exists."),
            Item::Connection => format!("A connection named {key} already exists."),
        },
        Stop::Changed => {
            format!("Someone changed {key} since you opened it. Nothing was {done}.")
        }
        Stop::Gone => format!("{key} no longer exists. Nothing was {done}."),
        Stop::CheckFailed(error) => format!(
            "Couldn't check {key} before {verb}: {}. Nothing was {done}.",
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

    const ROLE: &str = "Airflow says your role can't do this. Pause, clear, trigger and mark need the User role or higher, with access to this DAG.";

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
            "Airflow did not answer. The pause may or may not have happened. airbud will refresh to check."
        );
        assert_eq!(
            f(Action::Unpause, ClientError::Network("reset".into())),
            "Airflow did not answer. The unpause may or may not have happened. airbud will refresh to check."
        );
        assert_eq!(
            f(Action::Pause, ClientError::Connect("refused".into())),
            "Could not reach Airflow. Nothing changed."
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
            "Airflow did not answer. The trigger may or may not have happened. airbud will refresh to check."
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
                        "Airflow did not answer. The {noun} may or may not have happened. airbud will refresh to check."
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
                execution_date: None,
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
            "Airflow did not answer. The clear may or may not have happened. airbud will refresh to check."
        );
    }

    #[test]
    fn a_mark_is_a_write_and_its_preview_is_not() {
        use crate::airflow::client::{MarkState, MarkTask};
        let task = RequestKey::MarkTask {
            dag_id: "d".into(),
            mark: MarkTask {
                run_id: "r".into(),
                task_id: "t".into(),
                map_index: None,
                state: MarkState::Success,
            },
        };
        let run = RequestKey::MarkRun {
            dag_id: "d".into(),
            run_id: "r".into(),
            state: MarkState::Failed,
        };
        assert_eq!(write_action(&task), Some((Action::Mark, "d")));
        assert_eq!(write_action(&run), Some((Action::Mark, "d")));
        assert_eq!(
            write_action(&RequestKey::MarkPreview {
                dag_id: "d".into(),
                run_id: "r".into(),
                task_id: "t".into(),
            }),
            None
        );
        assert_eq!(Action::Mark.noun(), "mark");
        assert_eq!(Action::Mark.item(), None);
        assert_eq!(success_text(Action::Mark, "d"), "Marked d.");
        assert_eq!(
            failure_text(Action::Mark, "d", &ClientError::Timeout),
            "Airflow did not answer. The mark may or may not have happened. airbud will refresh to check."
        );
        assert!(failure_text(Action::Mark, "d", &ClientError::Forbidden).contains("and mark need"));
    }

    #[test]
    fn variable_writes_have_their_own_words() {
        use crate::services::instance::{Item, ItemWrite, Stop};
        let k = crate::airflow::types::Variable {
            key: "k".into(),
            value: Some("v".into()),
            description: None,
        };
        let keys = [
            (
                RequestKey::AddVariable {
                    variable: k.clone(),
                },
                Action::AddVariable,
                "Added k.",
                "add",
            ),
            (
                RequestKey::EditVariable {
                    opened: k.clone(),
                    edit: crate::airflow::client::VariableEdit {
                        value: "new".into(),
                        value_changed: true,
                        description: None,
                    },
                },
                Action::EditVariable,
                "Saved k.",
                "save",
            ),
            (
                RequestKey::DeleteVariable { opened: k },
                Action::DeleteVariable,
                "Deleted k.",
                "delete",
            ),
        ];
        for (key, action, toast, verb) in keys {
            assert_eq!(write_action(&key), Some((action, "k")));
            assert_eq!(action.item(), Some(Item::Variable));
            assert_eq!(success_text(action, "k"), toast);
            let f = |e: ClientError| failure_text(action, "k", &e);
            assert_eq!(f(ClientError::Forbidden), EDIT_ROLE);
            assert_eq!(f(ClientError::NotFound), "k no longer exists.");
            assert_eq!(
                f(ClientError::Timeout),
                "Airflow did not answer. The change to k may or may not have happened. airbud will reload it to check."
            );
            assert_eq!(
                f(ClientError::Connect("x".into())),
                "Could not reach Airflow. Nothing changed."
            );
            assert_eq!(
                f(http(500, "")),
                format!("Couldn't {verb} k: {}.", short_phrase(&http(500, "")))
            );
        }
        assert_eq!(
            EDIT_ROLE,
            "Airflow says your role can't do this. Changing variables and connections needs the Op role or higher."
        );
        assert_eq!(Action::Pause.item(), None);
        assert!(shown_in_form(Action::AddVariable, &http(400, "")));
        assert!(shown_in_form(Action::EditVariable, &http(409, "")));
        assert!(!shown_in_form(Action::DeleteVariable, &http(400, "")));
        assert!(!shown_in_form(Action::EditVariable, &http(500, "")));

        let saved = ItemWrite::Saved;
        let deleted = ItemWrite::Deleted;
        let v = Item::Variable;
        assert_eq!(
            stop_text(v, "k", saved, &Stop::Changed),
            "Someone changed k since you opened it. Nothing was saved."
        );
        assert_eq!(
            stop_text(v, "k", deleted, &Stop::Changed),
            "Someone changed k since you opened it. Nothing was deleted."
        );
        assert_eq!(
            stop_text(v, "k", saved, &Stop::Gone),
            "k no longer exists. Nothing was saved."
        );
        assert_eq!(
            stop_text(v, "k", deleted, &Stop::Gone),
            "k no longer exists. Nothing was deleted."
        );
        let timeout = Stop::CheckFailed(ClientError::Timeout);
        assert_eq!(
            stop_text(v, "k", saved, &timeout),
            format!(
                "Couldn't check k before saving: {}. Nothing was saved.",
                short_phrase(&ClientError::Timeout)
            )
        );
        assert_eq!(
            stop_text(v, "k", deleted, &timeout),
            format!(
                "Couldn't check k before deleting: {}. Nothing was deleted.",
                short_phrase(&ClientError::Timeout)
            )
        );
        assert_eq!(
            stop_text(v, "k", ItemWrite::Added, &Stop::Exists),
            "A variable named k already exists."
        );
        assert_eq!(
            stop_text(Item::Connection, "c", ItemWrite::Added, &Stop::Exists),
            "A connection named c already exists."
        );
    }

    #[test]
    fn connection_writes_have_their_own_words() {
        use crate::airflow::types::Connection;
        use crate::services::instance::Item;
        let c = Connection {
            connection_id: "c".into(),
            conn_type: "http".into(),
            host: None,
            schema: None,
            login: None,
            port: None,
            description: None,
            extra: None,
        };
        let keys = [
            (
                RequestKey::AddConnection {
                    connection: crate::airflow::client::NewConnection {
                        connection_id: "c".into(),
                        conn_type: "http".into(),
                        host: None,
                        schema: None,
                        login: None,
                        port: None,
                        password: None,
                        description: None,
                        extra: None,
                    },
                },
                Action::AddConnection,
                "Added c.",
                "add",
            ),
            (
                RequestKey::EditConnection {
                    opened: c.clone(),
                    edit: crate::airflow::client::ConnectionEdit { changes: vec![] },
                },
                Action::EditConnection,
                "Saved c.",
                "save",
            ),
            (
                RequestKey::DeleteConnection { opened: c },
                Action::DeleteConnection,
                "Deleted c.",
                "delete",
            ),
        ];
        for (key, action, toast, verb) in keys {
            assert_eq!(write_action(&key), Some((action, "c")));
            assert_eq!(action.item(), Some(Item::Connection));
            assert_eq!(action.noun(), verb);
            assert_eq!(success_text(action, "c"), toast);
            assert_eq!(
                failure_text(action, "c", &ClientError::Forbidden),
                EDIT_ROLE
            );
            assert_eq!(
                failure_text(action, "c", &ClientError::NotFound),
                "c no longer exists."
            );
        }
        assert!(shown_in_form(Action::AddConnection, &http(409, "")));
        assert!(shown_in_form(Action::EditConnection, &http(400, "")));
        assert!(!shown_in_form(Action::DeleteConnection, &http(400, "")));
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
