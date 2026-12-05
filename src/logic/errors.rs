//! Plain-English names for a request and an error, for error toasts and the errors page.

use crate::airflow::client::{ClientError, TiKey};
use crate::logic::banner;
use crate::services::instance::{Item, ItemWrite, RequestKey};

/// `dag_id` is the exact DAG id inside `text`, so a view can draw it in bold.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct What {
    pub text: String,
    pub dag_id: Option<String>,
}

fn plain(text: &str) -> What {
    What {
        text: text.to_string(),
        dag_id: None,
    }
}

fn of_dag(dag_id: &str, text: String) -> What {
    What {
        text,
        dag_id: Some(dag_id.to_string()),
    }
}

fn task_in_dag(k: &TiKey) -> String {
    format!("{} in {}", k.task_id, k.dag_id)
}

fn of_task(k: &TiKey, noun: &str) -> What {
    of_dag(&k.dag_id, format!("{noun} of {}", task_in_dag(k)))
}

/// Names a variable or connection write, also one stopped before it was sent.
pub fn item_write(item: Item, write: ItemWrite, key: &str) -> What {
    let verb = match write {
        ItemWrite::Added => "adding",
        ItemWrite::Saved => "saving",
        ItemWrite::Deleted => "deleting",
    };
    let noun = match item {
        Item::Variable => "variable",
        Item::Connection => "connection",
    };
    plain(&format!("{verb} {noun} {key}"))
}

pub fn describe(key: &RequestKey) -> What {
    match key {
        RequestKey::Check => plain("the instance check"),
        RequestKey::RefreshDagList => plain("the DAG list"),
        RequestKey::DagDetails(d) => of_dag(d, format!("the details of {d}")),
        RequestKey::Runs { dag_id: d, .. } => of_dag(d, format!("the runs of {d}")),
        RequestKey::GridTis { dag_id: d, .. } => of_dag(d, format!("the task grid of {d}")),
        RequestKey::Ti(k) => of_task(k, "the task instance"),
        RequestKey::Mapped(k) => of_task(k, "the mapped tasks"),
        RequestKey::Tries(k) => of_task(k, "the tries"),
        RequestKey::Deps(k) => of_task(k, "the blockers"),
        RequestKey::Xcom(k) => of_task(k, "the XCom values"),
        RequestKey::XcomValue(k, key) => of_dag(
            &k.dag_id,
            format!("the XCom value {key} of {}", task_in_dag(k)),
        ),
        RequestKey::EventLog(d) => of_dag(d, format!("the event log of {d}")),
        RequestKey::DagWarnings(d) => of_dag(d, format!("the warnings of {d}")),
        RequestKey::Log(k, n) => of_dag(
            &k.dag_id,
            format!("the log of try {n} of {}", task_in_dag(k)),
        ),
        RequestKey::Source { dag_id: d, .. } => of_dag(d, format!("the source of {d}")),
        RequestKey::Today { .. } => plain("Today"),
        RequestKey::WeekRuns { .. } => plain("the daily view"),
        RequestKey::WeekChanges => plain("the daily view's latest runs"),
        RequestKey::DayCounts { dag_id: d, .. } => of_dag(d, format!("the day counts of {d}")),
        RequestKey::Variables => plain("the variables"),
        RequestKey::Variable(k) => plain(&format!("loading variable {k}")),
        RequestKey::AddVariable { variable } => {
            item_write(Item::Variable, ItemWrite::Added, &variable.key)
        }
        RequestKey::EditVariable { opened, .. } => {
            item_write(Item::Variable, ItemWrite::Saved, &opened.key)
        }
        RequestKey::DeleteVariable { opened } => {
            item_write(Item::Variable, ItemWrite::Deleted, &opened.key)
        }
        RequestKey::AddConnection { connection } => item_write(
            Item::Connection,
            ItemWrite::Added,
            &connection.connection_id,
        ),
        RequestKey::EditConnection { opened, .. } => {
            item_write(Item::Connection, ItemWrite::Saved, &opened.connection_id)
        }
        RequestKey::DeleteConnection { opened } => {
            item_write(Item::Connection, ItemWrite::Deleted, &opened.connection_id)
        }
        RequestKey::Connections => plain("the connections"),
        RequestKey::Connection(id) => plain(&format!("the connection {id}")),
        RequestKey::WebLogin => plain("the web login"),
        RequestKey::SetPaused { dag_id: d, paused } => of_dag(
            d,
            format!("{} {d}", if *paused { "pausing" } else { "unpausing" }),
        ),
        RequestKey::Trigger { dag_id: d, .. } => of_dag(d, format!("triggering {d}")),
        RequestKey::Clear { dag_id: d, clear } => match &clear.task_id {
            Some(t) => of_dag(d, format!("clearing {t} in {d}")),
            None => of_dag(d, format!("clearing a run of {d}")),
        },
        RequestKey::ClearPreview { dag_id: d, .. } => {
            of_dag(d, format!("the clear preview for {d}"))
        }
        RequestKey::MarkTask { dag_id: d, mark } => match mark.map_index {
            Some(i) => of_dag(d, format!("marking {} [{i}] in {d}", mark.task_id)),
            None => of_dag(d, format!("marking {} in {d}", mark.task_id)),
        },
        RequestKey::MarkRun {
            dag_id: d, run_id, ..
        } => of_dag(d, format!("marking the run {run_id} of {d}")),
        RequestKey::MarkPreview { dag_id: d, .. } => of_dag(d, format!("the mark preview for {d}")),
        RequestKey::Run {
            dag_id: d, run_id, ..
        } => of_dag(d, format!("the run {run_id} of {d}")),
        RequestKey::FirstRun(d) => of_dag(d, format!("the first run of {d}")),
        RequestKey::FailedTask {
            dag_id: d, run_id, ..
        } => of_dag(d, format!("the failed task of run {run_id} of {d}")),
        RequestKey::FailureError(k, n) => of_dag(
            &k.dag_id,
            format!("the error of try {n} of {}", task_in_dag(k)),
        ),
        RequestKey::TaskError(k, n) => of_dag(
            &k.dag_id,
            format!("the log of try {n} of {}", task_in_dag(k)),
        ),
        RequestKey::ForLlm(d) => of_dag(d, format!("the LLM summary of {d}")),
        RequestKey::BrokenFileForLlm(f) => plain(&format!("the LLM summary of {f}")),
        RequestKey::ImportErrors => plain("the import errors"),
        RequestKey::DagRuns => plain("the recent runs"),
        RequestKey::Failures24h => plain("the failures of the last 24 hours"),
    }
}

pub fn reason(error: &ClientError) -> String {
    banner::short_phrase(error)
}

/// The debug log's line for a failed request. Only a network error adds its
/// cause and only a login error its reason, so no response body reaches the log.
pub fn debug_line(instance: &str, what: &str, error: &ClientError) -> String {
    let why = reason(error);
    match error {
        ClientError::Network(cause) | ClientError::Connect(cause) => {
            format!("failed: {instance}: {what}: {why}: {cause}")
        }
        ClientError::Login(e) => format!("failed: {instance}: {what}: {why}: {e}"),
        _ => format!("failed: {instance}: {what}: {why}"),
    }
}

/// A timeout or a network error may pass on its own, so a retry can help.
pub fn transient(error: &ClientError) -> bool {
    matches!(
        error,
        ClientError::Timeout | ClientError::Network(_) | ClientError::Connect(_)
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{NaiveDate, TimeZone, Utc};

    fn ti() -> TiKey {
        TiKey {
            dag_id: "d".into(),
            run_id: "r".into(),
            task_id: "t".into(),
            map_index: None,
        }
    }

    fn variable(key: &str) -> crate::airflow::types::Variable {
        crate::airflow::types::Variable {
            key: key.into(),
            value: Some("v".into()),
            description: None,
        }
    }

    fn connection(id: &str) -> crate::airflow::types::Connection {
        crate::airflow::types::Connection {
            connection_id: id.into(),
            conn_type: "http".into(),
            host: None,
            schema: None,
            login: None,
            port: None,
            description: None,
            extra: None,
        }
    }

    fn mark(map_index: Option<i64>) -> crate::airflow::client::MarkTask {
        crate::airflow::client::MarkTask {
            run_id: "r".into(),
            task_id: "t".into(),
            map_index,
            state: crate::airflow::client::MarkState::Failed,
        }
    }

    fn clear(task: Option<&str>) -> crate::airflow::client::Clear {
        crate::airflow::client::Clear {
            run_id: "r".into(),
            task_id: task.map(Into::into),
            downstream: false,
            only_failed: false,
        }
    }

    #[test]
    fn every_request_is_named_in_plain_english() {
        let now = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        let d = || Some("d".to_string());
        let cases: Vec<(RequestKey, &str, Option<String>)> = vec![
            (RequestKey::Check, "the instance check", None),
            (RequestKey::RefreshDagList, "the DAG list", None),
            (RequestKey::DagDetails("d".into()), "the details of d", d()),
            (
                RequestKey::Runs {
                    dag_id: "d".into(),
                    before: None,
                },
                "the runs of d",
                d(),
            ),
            (
                RequestKey::GridTis {
                    dag_id: "d".into(),
                    run_ids: vec![],
                },
                "the task grid of d",
                d(),
            ),
            (RequestKey::Ti(ti()), "the task instance of t in d", d()),
            (RequestKey::Mapped(ti()), "the mapped tasks of t in d", d()),
            (RequestKey::Tries(ti()), "the tries of t in d", d()),
            (RequestKey::Deps(ti()), "the blockers of t in d", d()),
            (RequestKey::Xcom(ti()), "the XCom values of t in d", d()),
            (
                RequestKey::XcomValue(ti(), "k".into()),
                "the XCom value k of t in d",
                d(),
            ),
            (RequestKey::EventLog("d".into()), "the event log of d", d()),
            (
                RequestKey::DagWarnings("d".into()),
                "the warnings of d",
                d(),
            ),
            (RequestKey::Log(ti(), 2), "the log of try 2 of t in d", d()),
            (
                RequestKey::Source {
                    dag_id: "d".into(),
                    file_token: "x".into(),
                },
                "the source of d",
                d(),
            ),
            (
                RequestKey::Today {
                    from: now,
                    to: None,
                    band_dag_ids: vec![],
                    full: true,
                },
                "Today",
                None,
            ),
            (
                RequestKey::WeekRuns {
                    dag_ids: vec![],
                    from: now,
                    to: now,
                },
                "the daily view",
                None,
            ),
            (
                RequestKey::DayCounts {
                    dag_id: "d".into(),
                    day: NaiveDate::from_ymd_opt(2026, 1, 1).unwrap(),
                    zone: chrono_tz::UTC,
                },
                "the day counts of d",
                d(),
            ),
            (RequestKey::Variables, "the variables", None),
            (RequestKey::Connections, "the connections", None),
            (RequestKey::Connection("c".into()), "the connection c", None),
            (RequestKey::WebLogin, "the web login", None),
            (
                RequestKey::SetPaused {
                    dag_id: "d".into(),
                    paused: true,
                },
                "pausing d",
                d(),
            ),
            (
                RequestKey::SetPaused {
                    dag_id: "d".into(),
                    paused: false,
                },
                "unpausing d",
                d(),
            ),
            (
                RequestKey::Trigger {
                    dag_id: "d".into(),
                    body: String::new(),
                },
                "triggering d",
                d(),
            ),
            (
                RequestKey::Clear {
                    dag_id: "d".into(),
                    clear: clear(Some("t")),
                },
                "clearing t in d",
                d(),
            ),
            (
                RequestKey::Clear {
                    dag_id: "d".into(),
                    clear: clear(None),
                },
                "clearing a run of d",
                d(),
            ),
            (
                RequestKey::ClearPreview {
                    dag_id: "d".into(),
                    clear: clear(None),
                },
                "the clear preview for d",
                d(),
            ),
            (
                RequestKey::MarkTask {
                    dag_id: "d".into(),
                    mark: mark(None),
                },
                "marking t in d",
                d(),
            ),
            (
                RequestKey::MarkTask {
                    dag_id: "d".into(),
                    mark: mark(Some(3)),
                },
                "marking t [3] in d",
                d(),
            ),
            (
                RequestKey::MarkRun {
                    dag_id: "d".into(),
                    run_id: "r".into(),
                    state: crate::airflow::client::MarkState::Success,
                },
                "marking the run r of d",
                d(),
            ),
            (
                RequestKey::MarkPreview {
                    dag_id: "d".into(),
                    run_id: "r".into(),
                    task_id: "t".into(),
                },
                "the mark preview for d",
                d(),
            ),
            (
                RequestKey::Run {
                    dag_id: "d".into(),
                    run_id: "r".into(),
                },
                "the run r of d",
                d(),
            ),
            (RequestKey::FirstRun("d".into()), "the first run of d", d()),
            (
                RequestKey::FailedTask {
                    dag_id: "d".into(),
                    run_id: "r".into(),
                },
                "the failed task of run r of d",
                d(),
            ),
            (
                RequestKey::FailureError(ti(), 1),
                "the error of try 1 of t in d",
                d(),
            ),
            (
                RequestKey::TaskError(ti(), 1),
                "the log of try 1 of t in d",
                d(),
            ),
            (RequestKey::ForLlm("d".into()), "the LLM summary of d", d()),
            (
                RequestKey::BrokenFileForLlm("f.py".into()),
                "the LLM summary of f.py",
                None,
            ),
            (RequestKey::Variable("k".into()), "loading variable k", None),
            (
                RequestKey::AddVariable {
                    variable: variable("k"),
                },
                "adding variable k",
                None,
            ),
            (
                RequestKey::EditVariable {
                    opened: variable("k"),
                    edit: crate::airflow::client::VariableEdit {
                        value: "new".into(),
                        value_changed: true,
                        description: None,
                    },
                },
                "saving variable k",
                None,
            ),
            (
                RequestKey::DeleteVariable {
                    opened: variable("k"),
                },
                "deleting variable k",
                None,
            ),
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
                "adding connection c",
                None,
            ),
            (
                RequestKey::EditConnection {
                    opened: connection("c"),
                    edit: crate::airflow::client::ConnectionEdit {
                        changes: vec![crate::airflow::client::ConnChange::Host(None)],
                    },
                },
                "saving connection c",
                None,
            ),
            (
                RequestKey::DeleteConnection {
                    opened: connection("c"),
                },
                "deleting connection c",
                None,
            ),
            (RequestKey::ImportErrors, "the import errors", None),
            (RequestKey::DagRuns, "the recent runs", None),
            (
                RequestKey::Failures24h,
                "the failures of the last 24 hours",
                None,
            ),
        ];
        for (key, text, dag_id) in cases {
            let what = describe(&key);
            assert_eq!(what.text, text, "{key:?}");
            assert_eq!(what.dag_id, dag_id, "{key:?}");
            if let Some(id) = &what.dag_id {
                assert!(what.text.contains(id.as_str()), "{key:?}");
            }
        }
    }

    #[test]
    fn timeouts_and_network_errors_are_transient() {
        assert!(transient(&ClientError::Timeout));
        assert!(transient(&ClientError::Network("x".into())));
        assert!(!transient(&ClientError::NotFound));
        assert!(!transient(&ClientError::Unauthorized));
        assert!(!transient(&ClientError::Http {
            status: 500,
            body: String::new()
        }));
    }

    #[test]
    fn the_debug_line_adds_a_network_error_cause_and_never_a_body() {
        let line = |e: ClientError| debug_line("prod", "the DAG list", &e);
        assert_eq!(
            line(ClientError::Network(
                "error sending request: connection closed before message completed".into()
            )),
            "failed: prod: the DAG list: can't reach Airflow: error sending request: connection closed before message completed"
        );
        assert_eq!(
            line(ClientError::Connect(
                "Connection refused (os error 61)".into()
            )),
            "failed: prod: the DAG list: can't reach Airflow: Connection refused (os error 61)"
        );
        assert_eq!(
            line(ClientError::Http {
                status: 503,
                body: "password=hunter2".into()
            }),
            "failed: prod: the DAG list: Airflow returned an error (HTTP 503)"
        );
        assert_eq!(
            line(ClientError::Timeout),
            "failed: prod: the DAG list: timed out after 30 s"
        );
    }

    #[test]
    fn the_debug_line_adds_the_login_reason() {
        use crate::airflow::client::LoginError;
        assert_eq!(
            debug_line(
                "prod",
                "the DAG list",
                &ClientError::Login(LoginError::CredentialsExpired)
            ),
            "failed: prod: the DAG list: can't log in: Your AWS credentials have expired. Log in to AWS again."
        );
        assert_eq!(
            debug_line(
                "prod",
                "the DAG list",
                &ClientError::Login(LoginError::Unreachable("vpn down".into()))
            ),
            "failed: prod: the DAG list: can't log in: Could not reach AWS or MWAA: vpn down"
        );
    }

    #[test]
    fn reason_is_the_short_phrase() {
        assert_eq!(reason(&ClientError::Timeout), "timed out after 30 s");
    }
}
