use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;

use super::client::{
    AirflowClient, AirflowWriter, BatchRunQuery, Clear, ClientError, ConnectionEdit, MarkState,
    MarkTask, NewConnection, RunQuery, TiKey, Trigger, VariableEdit, WebLogin,
};
use super::types::{
    Connection, Dag, DagDetails, DagRun, DagWarning, EventLog, Health, ImportError, LogChunk, Page,
    Task, TaskInstance, TiRef, Variable, Version, XComEntry,
};

type Canned<T> = Option<Result<T, ClientError>>;

#[derive(Default)]
struct State {
    calls: Vec<String>,
    batch_queries: Vec<BatchRunQuery>,
    run_queries: Vec<(String, RunQuery)>,
    runs_for_dag: std::collections::HashMap<String, Result<Page<DagRun>, ClientError>>,
    delay: Duration,
    in_flight: usize,
    max_in_flight: usize,
    health: Canned<Health>,
    version: Canned<Version>,
    list_dags: Canned<Vec<Dag>>,
    dag_details: Canned<DagDetails>,
    list_tasks: Canned<Vec<Task>>,
    dag_run: Canned<DagRun>,
    list_dag_runs: Canned<Page<DagRun>>,
    list_dag_runs_batch: Canned<Vec<DagRun>>,
    list_task_instances: Canned<Vec<TaskInstance>>,
    task_instance: Canned<TaskInstance>,
    list_mapped: Canned<Vec<TaskInstance>>,
    task_tries: Canned<Vec<TaskInstance>>,
    ti_dependencies: Canned<Vec<(String, String)>>,
    task_log: Canned<LogChunk>,
    task_log_text: Canned<String>,
    xcom_entries: Canned<Vec<XComEntry>>,
    xcom_value: Canned<XComEntry>,
    dag_source: Canned<String>,
    import_errors: Canned<Vec<ImportError>>,
    dag_warnings: Canned<Vec<DagWarning>>,
    event_logs: Canned<Vec<EventLog>>,
    list_variables: Canned<Vec<Variable>>,
    variable: Canned<Variable>,
    list_connections: Canned<Vec<Connection>>,
    connection: Canned<Connection>,
    web_login: Canned<WebLogin>,
}

/// Returns the canned result set for a method, whatever its arguments. A method
/// with no canned result fails with `ClientError::Network`.
#[derive(Default)]
pub struct FakeClient {
    state: Mutex<State>,
}

macro_rules! setters {
    ($($setter:ident => $name:ident: $ty:ty),* $(,)?) => {
        impl FakeClient {
            $(
                pub fn $setter(&self, result: Result<$ty, ClientError>) {
                    self.state.lock().unwrap().$name = Some(result);
                }
            )*
        }
    };
}

setters! {
    set_health => health: Health,
    set_version => version: Version,
    set_list_dags => list_dags: Vec<Dag>,
    set_dag_details => dag_details: DagDetails,
    set_list_tasks => list_tasks: Vec<Task>,
    set_dag_run => dag_run: DagRun,
    set_list_dag_runs => list_dag_runs: Page<DagRun>,
    set_list_dag_runs_batch => list_dag_runs_batch: Vec<DagRun>,
    set_list_task_instances => list_task_instances: Vec<TaskInstance>,
    set_task_instance => task_instance: TaskInstance,
    set_list_mapped => list_mapped: Vec<TaskInstance>,
    set_task_tries => task_tries: Vec<TaskInstance>,
    set_ti_dependencies => ti_dependencies: Vec<(String, String)>,
    set_task_log => task_log: LogChunk,
    set_task_log_text => task_log_text: String,
    set_xcom_entries => xcom_entries: Vec<XComEntry>,
    set_xcom_value => xcom_value: XComEntry,
    set_dag_source => dag_source: String,
    set_import_errors => import_errors: Vec<ImportError>,
    set_dag_warnings => dag_warnings: Vec<DagWarning>,
    set_event_logs => event_logs: Vec<EventLog>,
    set_list_variables => list_variables: Vec<Variable>,
    set_variable => variable: Variable,
    set_list_connections => list_connections: Vec<Connection>,
    set_connection => connection: Connection,
    set_web_login => web_login: WebLogin,
}

fn key_str(k: &TiKey) -> String {
    let mut s = format!(
        "dag_id={} run_id={} task_id={}",
        k.dag_id, k.run_id, k.task_id
    );
    if let Some(i) = k.map_index {
        s.push_str(&format!(" map_index={i}"));
    }
    s
}

impl FakeClient {
    pub fn new() -> FakeClient {
        FakeClient::default()
    }

    /// Makes `list_dags`, `import_errors`, `list_tasks`, `list_dag_runs`,
    /// `list_dag_runs_batch` and `event_logs` wait this long (tokio clock)
    /// before answering.
    pub fn set_delay(&self, delay: Duration) {
        self.state.lock().unwrap().delay = delay;
    }

    /// Overrides `list_dag_runs` for one DAG id.
    pub fn set_list_dag_runs_for(&self, dag_id: &str, result: Result<Page<DagRun>, ClientError>) {
        self.state
            .lock()
            .unwrap()
            .runs_for_dag
            .insert(dag_id.to_string(), result);
    }

    /// The most delayed calls that were ever waiting at the same time.
    pub fn max_in_flight(&self) -> usize {
        self.state.lock().unwrap().max_in_flight
    }

    /// Every `list_dag_runs` query so far with its DAG id, oldest first.
    pub fn run_queries(&self) -> Vec<(String, RunQuery)> {
        self.state.lock().unwrap().run_queries.clone()
    }

    /// Every `list_dag_runs_batch` query so far, oldest first.
    pub fn batch_queries(&self) -> Vec<BatchRunQuery> {
        self.state.lock().unwrap().batch_queries.clone()
    }

    async fn delayed(&self) {
        struct Guard<'a>(&'a FakeClient);
        impl Drop for Guard<'_> {
            fn drop(&mut self) {
                self.0.state.lock().unwrap().in_flight -= 1;
            }
        }
        let delay = {
            let mut s = self.state.lock().unwrap();
            s.in_flight += 1;
            s.max_in_flight = s.max_in_flight.max(s.in_flight);
            s.delay
        };
        let _guard = Guard(self);
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
    }

    /// Every call so far, oldest first, as `"method arg=value …"`.
    pub fn calls(&self) -> Vec<String> {
        self.state.lock().unwrap().calls.clone()
    }

    fn record<T: Clone>(
        &self,
        call: String,
        slot: impl FnOnce(&State) -> &Canned<T>,
    ) -> Result<T, ClientError> {
        let mut s = self.state.lock().unwrap();
        s.calls.push(call.clone());
        match slot(&s) {
            Some(r) => r.clone(),
            None => Err(ClientError::Network(format!(
                "FakeClient has no result for `{call}`"
            ))),
        }
    }
}

#[async_trait]
impl AirflowClient for FakeClient {
    async fn health(&self) -> Result<Health, ClientError> {
        self.record("health".into(), |s| &s.health)
    }

    async fn version(&self) -> Result<Version, ClientError> {
        self.record("version".into(), |s| &s.version)
    }

    async fn list_dags(&self) -> Result<Vec<Dag>, ClientError> {
        self.delayed().await;
        self.record("list_dags".into(), |s| &s.list_dags)
    }

    async fn dag_details(&self, dag_id: &str) -> Result<DagDetails, ClientError> {
        self.record(format!("dag_details dag_id={dag_id}"), |s| &s.dag_details)
    }

    async fn list_tasks(&self, dag_id: &str) -> Result<Vec<Task>, ClientError> {
        self.delayed().await;
        self.record(format!("list_tasks dag_id={dag_id}"), |s| &s.list_tasks)
    }

    async fn dag_run(&self, dag_id: &str, run_id: &str) -> Result<DagRun, ClientError> {
        self.record(format!("dag_run dag_id={dag_id} run_id={run_id}"), |s| {
            &s.dag_run
        })
    }

    async fn list_dag_runs(
        &self,
        dag_id: &str,
        query: &RunQuery,
    ) -> Result<Page<DagRun>, ClientError> {
        self.delayed().await;
        self.state
            .lock()
            .unwrap()
            .run_queries
            .push((dag_id.to_string(), query.clone()));
        let over = self.state.lock().unwrap().runs_for_dag.get(dag_id).cloned();
        let mut call = format!(
            "list_dag_runs dag_id={dag_id} limit={} offset={}",
            query.limit, query.offset
        );
        if let Some(lte) = query.execution_date_lte {
            call.push_str(&format!(" execution_date_lte={}", lte.to_rfc3339()));
        }
        if let Some(r) = over {
            self.state.lock().unwrap().calls.push(call);
            return r;
        }
        self.record(call, |s| &s.list_dag_runs)
    }

    async fn list_dag_runs_batch(&self, query: &BatchRunQuery) -> Result<Vec<DagRun>, ClientError> {
        self.delayed().await;
        self.state.lock().unwrap().batch_queries.push(query.clone());
        self.record(
            format!("list_dag_runs_batch dag_ids=[{}]", query.dag_ids.join(",")),
            |s| &s.list_dag_runs_batch,
        )
    }

    async fn list_task_instances(
        &self,
        dag_ids: &[String],
        run_ids: &[String],
    ) -> Result<Vec<TaskInstance>, ClientError> {
        let call = format!(
            "list_task_instances dag_ids=[{}] run_ids=[{}]",
            dag_ids.join(","),
            run_ids.join(",")
        );
        if dag_ids.is_empty() || run_ids.is_empty() {
            self.state.lock().unwrap().calls.push(call);
            return Err(ClientError::Unbounded);
        }
        self.record(call, |s| &s.list_task_instances)
    }

    async fn task_instance(&self, key: &TiKey) -> Result<TaskInstance, ClientError> {
        self.record(format!("task_instance {}", key_str(key)), |s| {
            &s.task_instance
        })
    }

    async fn list_mapped(&self, key: &TiKey) -> Result<Vec<TaskInstance>, ClientError> {
        self.record(format!("list_mapped {}", key_str(key)), |s| &s.list_mapped)
    }

    async fn task_tries(&self, key: &TiKey) -> Result<Vec<TaskInstance>, ClientError> {
        self.record(format!("task_tries {}", key_str(key)), |s| &s.task_tries)
    }

    async fn ti_dependencies(&self, key: &TiKey) -> Result<Vec<(String, String)>, ClientError> {
        self.record(format!("ti_dependencies {}", key_str(key)), |s| {
            &s.ti_dependencies
        })
    }

    async fn task_log(
        &self,
        key: &TiKey,
        try_number: u32,
        token: Option<&str>,
    ) -> Result<LogChunk, ClientError> {
        let mut call = format!("task_log {} try={try_number}", key_str(key));
        if let Some(t) = token {
            call.push_str(&format!(" token={t}"));
        }
        self.record(call, |s| &s.task_log)
    }

    async fn task_log_text(&self, key: &TiKey, try_number: u32) -> Result<String, ClientError> {
        self.record(
            format!("task_log_text {} try={try_number}", key_str(key)),
            |s| &s.task_log_text,
        )
    }

    async fn xcom_entries(&self, key: &TiKey) -> Result<Vec<XComEntry>, ClientError> {
        self.record(format!("xcom_entries {}", key_str(key)), |s| {
            &s.xcom_entries
        })
    }

    async fn xcom_value(&self, key: &TiKey, xcom_key: &str) -> Result<XComEntry, ClientError> {
        self.record(format!("xcom_value {} key={xcom_key}", key_str(key)), |s| {
            &s.xcom_value
        })
    }

    async fn dag_source(&self, file_token: &str) -> Result<String, ClientError> {
        self.record(format!("dag_source file_token={file_token}"), |s| {
            &s.dag_source
        })
    }

    async fn import_errors(&self) -> Result<Vec<ImportError>, ClientError> {
        self.delayed().await;
        self.record("import_errors".into(), |s| &s.import_errors)
    }

    async fn dag_warnings(&self, dag_id: &str) -> Result<Vec<DagWarning>, ClientError> {
        self.record(format!("dag_warnings dag_id={dag_id}"), |s| &s.dag_warnings)
    }

    async fn event_logs(&self, dag_id: &str, limit: u32) -> Result<Vec<EventLog>, ClientError> {
        self.delayed().await;
        self.record(format!("event_logs dag_id={dag_id} limit={limit}"), |s| {
            &s.event_logs
        })
    }

    async fn list_variables(&self) -> Result<Vec<Variable>, ClientError> {
        self.record("list_variables".into(), |s| &s.list_variables)
    }

    async fn variable(&self, key: &str) -> Result<Variable, ClientError> {
        self.record(format!("variable key={key}"), |s| &s.variable)
    }

    async fn list_connections(&self) -> Result<Vec<Connection>, ClientError> {
        self.record("list_connections".into(), |s| &s.list_connections)
    }

    async fn connection(&self, id: &str) -> Result<Connection, ClientError> {
        self.record(format!("connection id={id}"), |s| &s.connection)
    }

    async fn web_login(&self) -> Result<WebLogin, ClientError> {
        self.record("web_login".into(), |s| &s.web_login)
    }
}

/// Answers `set_paused` with the canned result and records each call.
#[derive(Default)]
pub struct FakeWriter {
    calls: Mutex<Vec<String>>,
    set_paused: Mutex<Option<Result<Dag, ClientError>>>,
    trigger: Mutex<Option<Result<DagRun, ClientError>>>,
    clear: Mutex<Option<Result<Vec<TiRef>, ClientError>>>,
    add_variable: Mutex<Option<Result<(), ClientError>>>,
    edit_variable: Mutex<Option<Result<(), ClientError>>>,
    delete_variable: Mutex<Option<Result<(), ClientError>>>,
    add_connection: Mutex<Option<Result<(), ClientError>>>,
    edit_connection: Mutex<Option<Result<(), ClientError>>>,
    delete_connection: Mutex<Option<Result<(), ClientError>>>,
    mark_task: Mutex<Option<Result<(), ClientError>>>,
    mark_run: Mutex<Option<Result<DagRun, ClientError>>>,
    mark_preview: Mutex<Option<Result<Vec<TiRef>, ClientError>>>,
    role_check: Mutex<Option<Result<(), ClientError>>>,
}

impl FakeWriter {
    pub fn answer_mark_task(&self, result: Result<(), ClientError>) {
        *self.mark_task.lock().unwrap() = Some(result);
    }

    pub fn answer_mark_run(&self, result: Result<DagRun, ClientError>) {
        *self.mark_run.lock().unwrap() = Some(result);
    }

    pub fn answer_mark_preview(&self, result: Result<Vec<TiRef>, ClientError>) {
        *self.mark_preview.lock().unwrap() = Some(result);
    }

    pub fn answer_role_check(&self, result: Result<(), ClientError>) {
        *self.role_check.lock().unwrap() = Some(result);
    }

    pub fn answer_clear(&self, result: Result<Vec<TiRef>, ClientError>) {
        *self.clear.lock().unwrap() = Some(result);
    }

    pub fn answer_set_paused(&self, result: Result<Dag, ClientError>) {
        *self.set_paused.lock().unwrap() = Some(result);
    }

    pub fn answer_trigger(&self, result: Result<DagRun, ClientError>) {
        *self.trigger.lock().unwrap() = Some(result);
    }

    pub fn answer_add_variable(&self, result: Result<(), ClientError>) {
        *self.add_variable.lock().unwrap() = Some(result);
    }

    pub fn answer_edit_variable(&self, result: Result<(), ClientError>) {
        *self.edit_variable.lock().unwrap() = Some(result);
    }

    pub fn answer_delete_variable(&self, result: Result<(), ClientError>) {
        *self.delete_variable.lock().unwrap() = Some(result);
    }

    pub fn answer_add_connection(&self, result: Result<(), ClientError>) {
        *self.add_connection.lock().unwrap() = Some(result);
    }

    pub fn answer_edit_connection(&self, result: Result<(), ClientError>) {
        *self.edit_connection.lock().unwrap() = Some(result);
    }

    pub fn answer_delete_connection(&self, result: Result<(), ClientError>) {
        *self.delete_connection.lock().unwrap() = Some(result);
    }

    /// Every call so far, oldest first, as `"method arg=value …"`.
    pub fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait]
impl AirflowWriter for FakeWriter {
    async fn set_paused(&self, dag_id: &str, paused: bool) -> Result<Dag, ClientError> {
        self.calls
            .lock()
            .unwrap()
            .push(format!("set_paused dag_id={dag_id} paused={paused}"));
        match &*self.set_paused.lock().unwrap() {
            Some(r) => r.clone(),
            None => Err(ClientError::Network(
                "FakeWriter has no result for set_paused".into(),
            )),
        }
    }

    async fn clear(
        &self,
        dag_id: &str,
        clear: &Clear,
        dry_run: bool,
    ) -> Result<Vec<TiRef>, ClientError> {
        self.calls.lock().unwrap().push(format!(
            "clear dag_id={dag_id} run_id={} task_id={} downstream={} only_failed={} dry_run={dry_run}",
            clear.run_id,
            clear.task_id.as_deref().unwrap_or("none"),
            clear.downstream,
            clear.only_failed,
        ));
        match &*self.clear.lock().unwrap() {
            Some(r) => r.clone(),
            None => Err(ClientError::Network(
                "FakeWriter has no result for clear".into(),
            )),
        }
    }

    async fn trigger(&self, dag_id: &str, trigger: &Trigger) -> Result<DagRun, ClientError> {
        let date = trigger
            .logical_date
            .map_or("none".to_string(), |d| d.to_rfc3339());
        let note = trigger.note.as_deref().unwrap_or("none");
        let conf = serde_json::Value::Object(trigger.conf.clone());
        self.calls.lock().unwrap().push(format!(
            "trigger dag_id={dag_id} conf={conf} logical_date={date} note={note}"
        ));
        match &*self.trigger.lock().unwrap() {
            Some(r) => r.clone(),
            None => Err(ClientError::Network(
                "FakeWriter has no result for trigger".into(),
            )),
        }
    }

    async fn add_variable(&self, variable: &Variable) -> Result<(), ClientError> {
        self.calls
            .lock()
            .unwrap()
            .push(format!("add_variable key={}", variable.key));
        match &*self.add_variable.lock().unwrap() {
            Some(r) => r.clone(),
            None => Err(ClientError::Network(
                "FakeWriter has no result for add_variable".into(),
            )),
        }
    }

    async fn edit_variable(&self, key: &str, edit: &VariableEdit) -> Result<(), ClientError> {
        let description = if edit.description.is_some() {
            "changed"
        } else {
            "none"
        };
        self.calls.lock().unwrap().push(format!(
            "edit_variable key={key} value_changed={} description={description}",
            edit.value_changed
        ));
        match &*self.edit_variable.lock().unwrap() {
            Some(r) => r.clone(),
            None => Err(ClientError::Network(
                "FakeWriter has no result for edit_variable".into(),
            )),
        }
    }

    async fn delete_variable(&self, key: &str) -> Result<(), ClientError> {
        self.calls
            .lock()
            .unwrap()
            .push(format!("delete_variable key={key}"));
        match &*self.delete_variable.lock().unwrap() {
            Some(r) => r.clone(),
            None => Err(ClientError::Network(
                "FakeWriter has no result for delete_variable".into(),
            )),
        }
    }

    async fn add_connection(&self, connection: &NewConnection) -> Result<(), ClientError> {
        self.calls
            .lock()
            .unwrap()
            .push(format!("add_connection id={}", connection.connection_id));
        match &*self.add_connection.lock().unwrap() {
            Some(r) => r.clone(),
            None => Err(ClientError::Network(
                "FakeWriter has no result for add_connection".into(),
            )),
        }
    }

    async fn edit_connection(&self, id: &str, edit: &ConnectionEdit) -> Result<(), ClientError> {
        let fields: Vec<&str> = edit.changes.iter().map(|c| c.name()).collect();
        self.calls.lock().unwrap().push(format!(
            "edit_connection id={id} fields={}",
            fields.join(",")
        ));
        match &*self.edit_connection.lock().unwrap() {
            Some(r) => r.clone(),
            None => Err(ClientError::Network(
                "FakeWriter has no result for edit_connection".into(),
            )),
        }
    }

    async fn delete_connection(&self, id: &str) -> Result<(), ClientError> {
        self.calls
            .lock()
            .unwrap()
            .push(format!("delete_connection id={id}"));
        match &*self.delete_connection.lock().unwrap() {
            Some(r) => r.clone(),
            None => Err(ClientError::Network(
                "FakeWriter has no result for delete_connection".into(),
            )),
        }
    }

    async fn mark_task(&self, dag_id: &str, mark: &MarkTask) -> Result<(), ClientError> {
        let index = mark.map_index.map_or("none".to_string(), |i| i.to_string());
        self.calls.lock().unwrap().push(format!(
            "mark_task dag_id={dag_id} run_id={} task_id={} map_index={index} state={}",
            mark.run_id,
            mark.task_id,
            mark.state.as_str()
        ));
        match &*self.mark_task.lock().unwrap() {
            Some(r) => r.clone(),
            None => Err(ClientError::Network(
                "FakeWriter has no result for mark_task".into(),
            )),
        }
    }

    async fn mark_run(
        &self,
        dag_id: &str,
        run_id: &str,
        state: MarkState,
    ) -> Result<DagRun, ClientError> {
        self.calls.lock().unwrap().push(format!(
            "mark_run dag_id={dag_id} run_id={run_id} state={}",
            state.as_str()
        ));
        match &*self.mark_run.lock().unwrap() {
            Some(r) => r.clone(),
            None => Err(ClientError::Network(
                "FakeWriter has no result for mark_run".into(),
            )),
        }
    }

    async fn mark_preview(
        &self,
        dag_id: &str,
        run_id: &str,
        task_id: &str,
    ) -> Result<Vec<TiRef>, ClientError> {
        self.calls.lock().unwrap().push(format!(
            "mark_preview dag_id={dag_id} run_id={run_id} task_id={task_id}"
        ));
        match &*self.mark_preview.lock().unwrap() {
            Some(r) => r.clone(),
            None => Err(ClientError::Network(
                "FakeWriter has no result for mark_preview".into(),
            )),
        }
    }

    async fn role_check(&self, dag_id: &str) -> Result<(), ClientError> {
        self.calls
            .lock()
            .unwrap()
            .push(format!("role_check dag_id={dag_id}"));
        match &*self.role_check.lock().unwrap() {
            Some(r) => r.clone(),
            None => Err(ClientError::Network(
                "FakeWriter has no result for role_check".into(),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn records_calls_and_returns_canned_results() {
        let f = FakeClient::new();
        f.set_list_task_instances(Ok(vec![]));
        let dags = vec!["a".to_string()];
        let runs = vec!["r1".to_string(), "r2".to_string()];
        f.list_task_instances(&dags, &runs).await.unwrap();
        assert_eq!(
            f.calls(),
            vec!["list_task_instances dag_ids=[a] run_ids=[r1,r2]"]
        );
    }

    #[tokio::test]
    async fn unset_method_fails_and_unbounded_is_refused() {
        let f = FakeClient::new();
        assert!(matches!(f.health().await, Err(ClientError::Network(_))));
        assert_eq!(
            f.list_task_instances(&[], &[]).await.unwrap_err(),
            ClientError::Unbounded
        );
    }
}
