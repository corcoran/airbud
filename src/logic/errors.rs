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

/// `dag.task`, the start of a task request's name.
fn dag_task(k: &TiKey) -> String {
    format!("{}.{}", k.dag_id, k.task_id)
}

fn of_task(k: &TiKey, noun: &str) -> What {
    of_dag(&k.dag_id, format!("{} {noun} query", dag_task(k)))
}

/// Names a variable or connection write, also one stopped before it was sent.
pub fn item_write(item: Item, write: ItemWrite, key: &str) -> What {
    let verb = match write {
        ItemWrite::Added => "Adding",
        ItemWrite::Saved => "Saving",
        ItemWrite::Deleted => "Deleting",
    };
    let noun = match item {
        Item::Variable => "variable",
        Item::Connection => "connection",
    };
    plain(&format!("{verb} {noun} {key}"))
}

pub fn describe(key: &RequestKey) -> What {
    match key {
        RequestKey::Check => plain("Instance check"),
        RequestKey::RefreshDagList => plain("DAG list query"),
        RequestKey::DagDetails(d) => of_dag(d, format!("{d} details query")),
        RequestKey::Runs { dag_id: d, .. } => of_dag(d, format!("{d} runs query")),
        RequestKey::GridTis { dag_id: d, .. } => of_dag(d, format!("{d} task grid query")),
        RequestKey::Ti(k) => of_task(k, "task instance"),
        RequestKey::Mapped(k) => of_task(k, "mapped instances"),
        RequestKey::Tries(k) => of_task(k, "tries"),
        RequestKey::Deps(k) => of_task(k, "dependencies"),
        RequestKey::Xcom(k) => of_task(k, "XCom list"),
        RequestKey::XcomValue(k, key) => of_task(k, &format!("XCom {key}")),
        RequestKey::EventLog(d) => of_dag(d, format!("{d} event log query")),
        RequestKey::DagWarnings(d) => of_dag(d, format!("{d} warnings query")),
        RequestKey::Log(k, n) => of_task(k, &format!("try {n} log")),
        RequestKey::Source { dag_id: d, .. } => of_dag(d, format!("{d} source query")),
        RequestKey::Today { .. } => plain("Today view query"),
        RequestKey::WeekRuns { .. } => plain("Daily view runs query"),
        RequestKey::WeekChanges => plain("Daily view latest runs query"),
        RequestKey::DayCounts { dag_id: d, .. } => of_dag(d, format!("{d} day counts query")),
        RequestKey::Variables => plain("Variable list query"),
        RequestKey::Variable(k) => plain(&format!("Variable {k} query")),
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
        RequestKey::Connections => plain("Connection list query"),
        RequestKey::Connection(id) => plain(&format!("Connection {id} query")),
        RequestKey::WebLogin => plain("MWAA web login"),
        RequestKey::SetPaused { dag_id: d, paused } => of_dag(
            d,
            format!("{} {d}", if *paused { "Pausing" } else { "Unpausing" }),
        ),
        RequestKey::Trigger { dag_id: d, .. } => of_dag(d, format!("Triggering {d}")),
        RequestKey::Clear { dag_id: d, clear } => match &clear.task_id {
            Some(t) => of_dag(d, format!("Clearing {t} in {d}")),
            None => of_dag(d, format!("Clearing a run of {d}")),
        },
        RequestKey::ClearPreview { dag_id: d, .. } => of_dag(d, format!("{d} clear preview")),
        RequestKey::MarkTask { dag_id: d, mark } => match mark.map_index {
            Some(i) => of_dag(d, format!("Marking {} [{i}] in {d}", mark.task_id)),
            None => of_dag(d, format!("Marking {} in {d}", mark.task_id)),
        },
        RequestKey::MarkRun {
            dag_id: d, run_id, ..
        } => of_dag(d, format!("Marking the run {run_id} of {d}")),
        RequestKey::MarkPreview { dag_id: d, .. } => of_dag(d, format!("{d} mark preview")),
        RequestKey::RoleCheck => plain("Role check"),
        RequestKey::Run {
            dag_id: d, run_id, ..
        } => of_dag(d, format!("{d} run {run_id} query")),
        RequestKey::FirstRun(d) => of_dag(d, format!("{d} first run query")),
        RequestKey::FailedTask {
            dag_id: d, run_id, ..
        } => of_dag(d, format!("{d} run {run_id} failed task query")),
        RequestKey::FailureError(k, n) => of_task(k, &format!("try {n} error")),
        RequestKey::TaskError(k, n) => of_task(k, &format!("try {n} log")),
        RequestKey::ForLlm(d) => of_dag(d, format!("{d} LLM summary")),
        RequestKey::BrokenFileForLlm(f) => plain(&format!("{f} LLM summary")),
        RequestKey::ImportErrors => plain("DAG file parse errors query"),
        RequestKey::DagRuns => plain("Recent runs query"),
        RequestKey::Failures24h => plain("24 h failures query"),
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
            (RequestKey::Check, "Instance check", None),
            (RequestKey::RefreshDagList, "DAG list query", None),
            (RequestKey::DagDetails("d".into()), "d details query", d()),
            (
                RequestKey::Runs {
                    dag_id: "d".into(),
                    before: None,
                },
                "d runs query",
                d(),
            ),
            (
                RequestKey::GridTis {
                    dag_id: "d".into(),
                    run_ids: vec![],
                },
                "d task grid query",
                d(),
            ),
            (RequestKey::Ti(ti()), "d.t task instance query", d()),
            (RequestKey::Mapped(ti()), "d.t mapped instances query", d()),
            (RequestKey::Tries(ti()), "d.t tries query", d()),
            (RequestKey::Deps(ti()), "d.t dependencies query", d()),
            (RequestKey::Xcom(ti()), "d.t XCom list query", d()),
            (
                RequestKey::XcomValue(ti(), "k".into()),
                "d.t XCom k query",
                d(),
            ),
            (RequestKey::EventLog("d".into()), "d event log query", d()),
            (RequestKey::DagWarnings("d".into()), "d warnings query", d()),
            (RequestKey::Log(ti(), 2), "d.t try 2 log query", d()),
            (
                RequestKey::Source {
                    dag_id: "d".into(),
                    file_token: "x".into(),
                },
                "d source query",
                d(),
            ),
            (
                RequestKey::Today {
                    from: now,
                    to: None,
                    band_dag_ids: vec![],
                    full: true,
                },
                "Today view query",
                None,
            ),
            (
                RequestKey::WeekRuns {
                    dag_ids: vec![],
                    from: now,
                    to: now,
                },
                "Daily view runs query",
                None,
            ),
            (
                RequestKey::DayCounts {
                    dag_id: "d".into(),
                    day: NaiveDate::from_ymd_opt(2026, 1, 1).unwrap(),
                    zone: chrono_tz::UTC,
                },
                "d day counts query",
                d(),
            ),
            (
                RequestKey::WeekChanges,
                "Daily view latest runs query",
                None,
            ),
            (RequestKey::Variables, "Variable list query", None),
            (RequestKey::Connections, "Connection list query", None),
            (
                RequestKey::Connection("c".into()),
                "Connection c query",
                None,
            ),
            (RequestKey::WebLogin, "MWAA web login", None),
            (
                RequestKey::SetPaused {
                    dag_id: "d".into(),
                    paused: true,
                },
                "Pausing d",
                d(),
            ),
            (
                RequestKey::SetPaused {
                    dag_id: "d".into(),
                    paused: false,
                },
                "Unpausing d",
                d(),
            ),
            (
                RequestKey::Trigger {
                    dag_id: "d".into(),
                    body: String::new(),
                },
                "Triggering d",
                d(),
            ),
            (
                RequestKey::Clear {
                    dag_id: "d".into(),
                    clear: clear(Some("t")),
                },
                "Clearing t in d",
                d(),
            ),
            (
                RequestKey::Clear {
                    dag_id: "d".into(),
                    clear: clear(None),
                },
                "Clearing a run of d",
                d(),
            ),
            (
                RequestKey::ClearPreview {
                    dag_id: "d".into(),
                    clear: clear(None),
                },
                "d clear preview",
                d(),
            ),
            (
                RequestKey::MarkTask {
                    dag_id: "d".into(),
                    mark: mark(None),
                },
                "Marking t in d",
                d(),
            ),
            (
                RequestKey::MarkTask {
                    dag_id: "d".into(),
                    mark: mark(Some(3)),
                },
                "Marking t [3] in d",
                d(),
            ),
            (
                RequestKey::MarkRun {
                    dag_id: "d".into(),
                    run_id: "r".into(),
                    state: crate::airflow::client::MarkState::Success,
                },
                "Marking the run r of d",
                d(),
            ),
            (
                RequestKey::MarkPreview {
                    dag_id: "d".into(),
                    run_id: "r".into(),
                    task_id: "t".into(),
                },
                "d mark preview",
                d(),
            ),
            (
                RequestKey::Run {
                    dag_id: "d".into(),
                    run_id: "r".into(),
                },
                "d run r query",
                d(),
            ),
            (RequestKey::FirstRun("d".into()), "d first run query", d()),
            (
                RequestKey::FailedTask {
                    dag_id: "d".into(),
                    run_id: "r".into(),
                },
                "d run r failed task query",
                d(),
            ),
            (
                RequestKey::FailureError(ti(), 1),
                "d.t try 1 error query",
                d(),
            ),
            (RequestKey::TaskError(ti(), 1), "d.t try 1 log query", d()),
            (RequestKey::ForLlm("d".into()), "d LLM summary", d()),
            (
                RequestKey::BrokenFileForLlm("f.py".into()),
                "f.py LLM summary",
                None,
            ),
            (RequestKey::Variable("k".into()), "Variable k query", None),
            (
                RequestKey::AddVariable {
                    variable: variable("k"),
                },
                "Adding variable k",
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
                "Saving variable k",
                None,
            ),
            (
                RequestKey::DeleteVariable {
                    opened: variable("k"),
                },
                "Deleting variable k",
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
                "Adding connection c",
                None,
            ),
            (
                RequestKey::EditConnection {
                    opened: connection("c"),
                    edit: crate::airflow::client::ConnectionEdit {
                        changes: vec![crate::airflow::client::ConnChange::Host(None)],
                    },
                },
                "Saving connection c",
                None,
            ),
            (
                RequestKey::DeleteConnection {
                    opened: connection("c"),
                },
                "Deleting connection c",
                None,
            ),
            (
                RequestKey::ImportErrors,
                "DAG file parse errors query",
                None,
            ),
            (RequestKey::DagRuns, "Recent runs query", None),
            (RequestKey::Failures24h, "24 h failures query", None),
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
