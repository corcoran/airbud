use std::fmt;

use async_trait::async_trait;
use chrono::{DateTime, Utc};

use super::types::{
    Connection, Dag, DagDetails, DagRun, DagWarning, EventLog, Health, ImportError, LogChunk, Page,
    Task, TaskInstance, TiRef, Variable, Version, XComEntry,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LoginError {
    /// Carries the AWS profile that was tried, if one was configured.
    CredentialsMissing(Option<String>),
    CredentialsExpired,
    AccessDenied,
    EnvironmentNotFound {
        environment: String,
        region: String,
    },
    Unreachable(String),
    /// The MWAA login page answered with this status and no session cookie.
    Rejected(u16),
}

impl fmt::Display for LoginError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CredentialsMissing(Some(p)) => {
                write!(
                    f,
                    "No AWS credentials found for profile \"{p}\". Log in to AWS and try again."
                )
            }
            Self::CredentialsMissing(None) => {
                write!(f, "No AWS credentials found. Log in to AWS and try again.")
            }
            Self::CredentialsExpired => {
                write!(f, "Your AWS credentials have expired. Log in to AWS again.")
            }
            Self::AccessDenied => write!(f, "AWS denied access to this MWAA environment."),
            Self::EnvironmentNotFound {
                environment,
                region,
            } => write!(
                f,
                "MWAA environment \"{environment}\" not found in {region}."
            ),
            Self::Unreachable(e) => write!(f, "Could not reach AWS or MWAA: {e}"),
            Self::Rejected(status) => {
                write!(f, "MWAA did not give a session (login answered {status}).")
            }
        }
    }
}

/// Where to open an MWAA web UI. The login URL carries a token that works for
/// about a minute, so `Debug` leaves it out.
#[derive(Clone, PartialEq, Eq)]
pub struct WebLogin {
    /// `https://host`, with no path.
    pub origin: String,
    pub login_url: String,
}

impl fmt::Debug for WebLogin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebLogin")
            .field("origin", &self.origin)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClientError {
    Unauthorized,
    Forbidden,
    NotFound,
    Http {
        status: u16,
        body: String,
    },
    /// The request ran past `REQUEST_TIMEOUT`.
    Timeout,
    Network(String),
    /// The connection could not be made, so nothing was sent.
    Connect(String),
    /// The allow-list refused to send this request.
    NotAllowed(String),
    Decode(String),
    Login(LoginError),
    /// A task-instance list call had no DAG ids or no run ids. Airflow ignores
    /// paging on that endpoint, so an unbounded call returns every row.
    Unbounded,
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unauthorized => write!(f, "Airflow rejected the login (401)."),
            Self::Forbidden => write!(f, "You are not allowed to read that (403)."),
            Self::NotFound => write!(f, "Airflow does not have that (404)."),
            Self::Http { status, body } => write!(f, "Airflow answered {status}: {body}"),
            Self::Timeout => write!(f, "Airflow did not answer in time."),
            Self::Network(e) | Self::Connect(e) => write!(f, "Could not reach Airflow: {e}"),
            Self::NotAllowed(r) => write!(f, "airbud refused to send {r}."),
            Self::Decode(e) => write!(f, "Airflow sent something unexpected: {e}"),
            Self::Login(e) => write!(f, "Login failed: {e}"),
            Self::Unbounded => write!(f, "airbud refused to list task instances without bounds."),
        }
    }
}

impl std::error::Error for ClientError {}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct TiKey {
    pub dag_id: String,
    pub run_id: String,
    pub task_id: String,
    pub map_index: Option<i64>,
}

#[derive(Clone, Debug)]
pub struct RunQuery {
    pub limit: u32,
    pub offset: u32,
    pub order_by: Option<String>,
    pub execution_date_gte: Option<DateTime<Utc>>,
    pub execution_date_lte: Option<DateTime<Utc>>,
    pub start_date_gte: Option<DateTime<Utc>>,
    pub end_date_gte: Option<DateTime<Utc>>,
    pub states: Vec<String>,
}

impl Default for RunQuery {
    fn default() -> Self {
        Self {
            limit: 100,
            offset: 0,
            order_by: None,
            execution_date_gte: None,
            execution_date_lte: None,
            start_date_gte: None,
            end_date_gte: None,
            states: Vec::new(),
        }
    }
}

/// Airflow ignores `updated_at_*` on this endpoint and has no run-type filter.
/// DAG ids the user cannot read are dropped silently.
#[derive(Clone, Debug, Default)]
pub struct BatchRunQuery {
    pub dag_ids: Vec<String>,
    pub states: Vec<String>,
    pub execution_date_gte: Option<DateTime<Utc>>,
    pub execution_date_lte: Option<DateTime<Utc>>,
    pub start_date_gte: Option<DateTime<Utc>>,
    pub start_date_lte: Option<DateTime<Utc>>,
    pub end_date_gte: Option<DateTime<Utc>>,
    pub end_date_lte: Option<DateTime<Utc>>,
    pub order_by: Option<String>,
    /// Page size. 100 when `None`.
    pub page_limit: Option<u32>,
}

/// Every call that changes Airflow. Kept apart from `AirflowClient` so code
/// holding only the read client cannot write.
#[async_trait]
pub trait AirflowWriter: Send + Sync {
    async fn set_paused(&self, dag_id: &str, paused: bool) -> Result<Dag, ClientError>;
    /// The task instances the clear covers. With `dry_run` Airflow changes nothing.
    async fn clear(
        &self,
        dag_id: &str,
        clear: &Clear,
        dry_run: bool,
    ) -> Result<Vec<TiRef>, ClientError>;
    async fn trigger(&self, dag_id: &str, trigger: &Trigger) -> Result<DagRun, ClientError>;
    /// Refused unsent when the key is empty or holds `/`.
    async fn add_variable(&self, variable: &Variable) -> Result<(), ClientError>;
    /// Refused unsent when the key is empty or holds `/`, or when the edit
    /// changes nothing.
    async fn edit_variable(&self, key: &str, edit: &VariableEdit) -> Result<(), ClientError>;
    async fn delete_variable(&self, key: &str) -> Result<(), ClientError>;
    /// Refused unsent when the id is empty, holds `/`, or is `.` or `..`.
    async fn add_connection(&self, connection: &NewConnection) -> Result<(), ClientError>;
    /// Refused unsent when the id is not plain (as for an add) or the edit
    /// changes nothing.
    async fn edit_connection(&self, id: &str, edit: &ConnectionEdit) -> Result<(), ClientError>;
    async fn delete_connection(&self, id: &str) -> Result<(), ClientError>;
    /// Sets one task instance's state. Refused unsent when the DAG id or run
    /// id is empty or `~`, the task id is empty, or the map index is negative.
    async fn mark_task(&self, dag_id: &str, mark: &MarkTask) -> Result<(), ClientError>;
    /// Sets a run's state. Refused unsent when the DAG id or run id is empty or `~`.
    async fn mark_run(
        &self,
        dag_id: &str,
        run_id: &str,
        state: MarkState,
    ) -> Result<DagRun, ClientError>;
    /// A clear dry run with a fixed body: the task and everything downstream,
    /// across DAGs through `ExternalTaskMarker` links. Changes nothing.
    async fn mark_preview(
        &self,
        dag_id: &str,
        run_id: &str,
        task_id: &str,
    ) -> Result<Vec<TiRef>, ClientError>;
    /// A clear dry run with a fixed body and a 1970 window, so it matches
    /// nothing. A 403 means the role can't change this DAG.
    async fn role_check(&self, dag_id: &str) -> Result<(), ClientError>;
}

/// The state a mark sets.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum MarkState {
    Success,
    Failed,
}

impl MarkState {
    /// Airflow's name for the state, as in the request body.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Failed => "failed",
        }
    }
}

/// One task instance to mark inside one run. `map_index` names one mapped
/// instance; `None` marks the task itself.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct MarkTask {
    pub run_id: String,
    pub task_id: String,
    pub map_index: Option<i64>,
    pub state: MarkState,
}

/// What a clear covers, always inside one run. No task means every task of
/// the run that matches `only_failed`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Clear {
    pub run_id: String,
    pub task_id: Option<String>,
    pub downstream: bool,
    pub only_failed: bool,
}

/// A new run of a DAG. `conf` holds every value to send, not only the changed ones.
#[derive(Clone, Debug, PartialEq)]
pub struct Trigger {
    pub conf: serde_json::Map<String, serde_json::Value>,
    pub logical_date: Option<DateTime<Utc>>,
    pub note: Option<String>,
}

impl Trigger {
    /// The body `POST /dags/{id}/dagRuns` sends: the whole conf, plus the
    /// logical date and the note only when given.
    pub fn body(&self) -> serde_json::Value {
        let mut body = serde_json::Map::new();
        body.insert("conf".into(), serde_json::Value::Object(self.conf.clone()));
        if let Some(at) = self.logical_date {
            body.insert(
                "logical_date".into(),
                serde_json::Value::String(at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)),
            );
        }
        if let Some(note) = self.note.as_ref().filter(|n| !n.is_empty()) {
            body.insert("note".into(), serde_json::Value::String(note.clone()));
        }
        serde_json::Value::Object(body)
    }
}

/// A change to one variable. `value` is always sent. `description` is `Some`
/// only when it changed, and `Some("")` empties it.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct VariableEdit {
    pub value: String,
    pub value_changed: bool,
    pub description: Option<String>,
}

/// One field of a connection edit. The password and the extra stay out of
/// `Debug`.
#[derive(Clone, PartialEq, Eq, Hash)]
pub enum ConnChange {
    ConnType(String),
    Description(Option<String>),
    Host(Option<String>),
    Login(Option<String>),
    Schema(Option<String>),
    Port(Option<i64>),
    Password(String),
    Extra(Option<String>),
}

impl ConnChange {
    /// Airflow's name for the field, as in the request body.
    pub fn name(&self) -> &'static str {
        match self {
            Self::ConnType(_) => "conn_type",
            Self::Description(_) => "description",
            Self::Host(_) => "host",
            Self::Login(_) => "login",
            Self::Schema(_) => "schema",
            Self::Port(_) => "port",
            Self::Password(_) => "password",
            Self::Extra(_) => "extra",
        }
    }

    /// What the body sends: a string, a number for the port, or `null`.
    pub fn value(&self) -> serde_json::Value {
        use serde_json::Value;
        let text = |o: &Option<String>| o.clone().map_or(Value::Null, Value::String);
        match self {
            Self::ConnType(s) | Self::Password(s) => Value::String(s.clone()),
            Self::Description(o) | Self::Host(o) | Self::Login(o) | Self::Schema(o) => text(o),
            Self::Extra(o) => text(o),
            Self::Port(p) => p.map_or(Value::Null, Value::from),
        }
    }
}

impl std::fmt::Debug for ConnChange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Password(_) | Self::Extra(_) => write!(f, "{}(..)", self.name()),
            _ => write!(f, "{}({})", self.name(), self.value()),
        }
    }
}

/// The changed fields of one connection, in the order of the update mask.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct ConnectionEdit {
    pub changes: Vec<ConnChange>,
}

impl std::fmt::Debug for ConnectionEdit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectionEdit")
            .field("changes", &self.changes)
            .finish()
    }
}

/// A connection to create. An empty field is `None`.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct NewConnection {
    pub connection_id: String,
    pub conn_type: String,
    pub host: Option<String>,
    pub schema: Option<String>,
    pub login: Option<String>,
    pub port: Option<i64>,
    pub password: Option<String>,
    pub description: Option<String>,
    pub extra: Option<String>,
}

impl std::fmt::Debug for NewConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NewConnection")
            .field("connection_id", &self.connection_id)
            .field("conn_type", &self.conn_type)
            .finish_non_exhaustive()
    }
}

#[async_trait]
pub trait AirflowClient: Send + Sync {
    async fn health(&self) -> Result<Health, ClientError>;
    async fn version(&self) -> Result<Version, ClientError>;
    async fn list_dags(&self) -> Result<Vec<Dag>, ClientError>;
    async fn dag_details(&self, dag_id: &str) -> Result<DagDetails, ClientError>;
    async fn list_tasks(&self, dag_id: &str) -> Result<Vec<Task>, ClientError>;
    /// One run, to tell whether it exists.
    async fn dag_run(&self, dag_id: &str, run_id: &str) -> Result<DagRun, ClientError>;
    async fn list_dag_runs(
        &self,
        dag_id: &str,
        query: &RunQuery,
    ) -> Result<Page<DagRun>, ClientError>;
    async fn list_dag_runs_batch(&self, query: &BatchRunQuery) -> Result<Vec<DagRun>, ClientError>;
    /// One request, no paging. Returns `ClientError::Unbounded` without sending
    /// anything when either slice is empty. A DAG id the user cannot read makes
    /// the whole call a 403.
    async fn list_task_instances(
        &self,
        dag_ids: &[String],
        run_ids: &[String],
    ) -> Result<Vec<TaskInstance>, ClientError>;
    async fn task_instance(&self, key: &TiKey) -> Result<TaskInstance, ClientError>;
    async fn list_mapped(&self, key: &TiKey) -> Result<Vec<TaskInstance>, ClientError>;
    async fn task_tries(&self, key: &TiKey) -> Result<Vec<TaskInstance>, ClientError>;
    /// Why a task instance has not run yet, as `(name, reason)` pairs.
    async fn ti_dependencies(&self, key: &TiKey) -> Result<Vec<(String, String)>, ClientError>;
    async fn task_log(
        &self,
        key: &TiKey,
        try_number: u32,
        token: Option<&str>,
    ) -> Result<LogChunk, ClientError>;
    /// The whole log as plain text for one try (`full_content=true`).
    async fn task_log_text(&self, key: &TiKey, try_number: u32) -> Result<String, ClientError>;
    async fn xcom_entries(&self, key: &TiKey) -> Result<Vec<XComEntry>, ClientError>;
    async fn xcom_value(&self, key: &TiKey, xcom_key: &str) -> Result<XComEntry, ClientError>;
    async fn dag_source(&self, file_token: &str) -> Result<String, ClientError>;
    async fn import_errors(&self) -> Result<Vec<ImportError>, ClientError>;
    async fn dag_warnings(&self, dag_id: &str) -> Result<Vec<DagWarning>, ClientError>;
    async fn event_logs(&self, dag_id: &str, limit: u32) -> Result<Vec<EventLog>, ClientError>;
    async fn list_variables(&self) -> Result<Vec<Variable>, ClientError>;
    async fn variable(&self, key: &str) -> Result<Variable, ClientError>;
    async fn list_connections(&self) -> Result<Vec<Connection>, ClientError>;
    async fn connection(&self, id: &str) -> Result<Connection, ClientError>;
    /// A fresh login link for the web UI. Only MWAA has one.
    async fn web_login(&self) -> Result<WebLogin, ClientError>;
}
