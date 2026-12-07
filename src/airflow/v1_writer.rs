use async_trait::async_trait;
use reqwest::Method;
use serde_json::{Map, Value, json};

use super::client::{
    AirflowWriter, Clear, ClientError, ConnectionEdit, MarkState, MarkTask, NewConnection, Trigger,
    VariableEdit,
};
use super::types::{Dag, DagRun, TiRef, Variable};
use super::v1::{V1Client, seg};

#[derive(serde::Deserialize)]
struct TiRefs {
    task_instances: Vec<TiRef>,
}

/// The only client that sends writes. It shares the read client's MWAA login
/// but runs in the write lane of the allow-list and follows no redirect.
pub struct V1Writer {
    client: V1Client,
}

impl V1Writer {
    pub fn sharing(read: &V1Client) -> V1Writer {
        V1Writer {
            client: read.for_writes(),
        }
    }
}

#[async_trait]
impl AirflowWriter for V1Writer {
    async fn set_paused(&self, dag_id: &str, paused: bool) -> Result<Dag, ClientError> {
        let req = self
            .client
            .request(Method::PATCH, &format!("/dags/{}", seg(dag_id)))
            .await?
            .query(&[("update_mask", "is_paused")])
            .json(&json!({ "is_paused": paused }));
        self.client.json(req).await
    }

    async fn clear(
        &self,
        dag_id: &str,
        clear: &Clear,
        dry_run: bool,
    ) -> Result<Vec<TiRef>, ClientError> {
        let unbounded = |id: &str| id.is_empty() || id == "~" || dotty(id);
        if unbounded(&clear.run_id) || clear.task_id.as_deref() == Some("") {
            return Err(ClientError::NotAllowed(format!(
                "a clear of {dag_id} without one run"
            )));
        }
        let mut body = json!({
            "dag_run_id": clear.run_id,
            "dry_run": dry_run,
            "include_downstream": clear.downstream,
            "only_failed": clear.only_failed,
            "include_upstream": false,
            "include_future": false,
            "include_past": false,
            "include_subdags": false,
            "include_parentdag": false,
            "only_running": false,
            "reset_dag_runs": true,
        });
        if let Some(task) = &clear.task_id {
            body["task_ids"] = json!([task]);
        }
        let req = self
            .client
            .request(
                Method::POST,
                &format!("/dags/{}/clearTaskInstances", seg(dag_id)),
            )
            .await?
            .json(&body);
        let refs: TiRefs = self.client.json(req).await?;
        Ok(refs.task_instances)
    }

    async fn trigger(&self, dag_id: &str, trigger: &Trigger) -> Result<DagRun, ClientError> {
        let req = self
            .client
            .request(Method::POST, &format!("/dags/{}/dagRuns", seg(dag_id)))
            .await?
            .json(&trigger.body());
        self.client.json(req).await
    }

    async fn add_variable(&self, variable: &Variable) -> Result<(), ClientError> {
        plain_key(&variable.key, "an add of")?;
        let mut body = Map::new();
        body.insert("key".into(), Value::String(variable.key.clone()));
        body.insert(
            "value".into(),
            Value::String(variable.value.clone().unwrap_or_default()),
        );
        if let Some(d) = variable.description.as_ref().filter(|d| !d.is_empty()) {
            body.insert("description".into(), Value::String(d.clone()));
        }
        let req = self
            .client
            .request(Method::POST, "/variables")
            .await?
            .json(&body);
        self.client.send(req).await.map(|_| ())
    }

    async fn edit_variable(&self, key: &str, edit: &VariableEdit) -> Result<(), ClientError> {
        plain_key(key, "an edit of")?;
        let mask = match (edit.value_changed, edit.description.is_some()) {
            (true, true) => "val,description",
            (true, false) => "val",
            (false, true) => "description",
            (false, false) => {
                return Err(ClientError::NotAllowed(
                    "an edit of a variable that changes nothing".into(),
                ));
            }
        };
        let mut body = Map::new();
        body.insert("key".into(), Value::String(key.to_string()));
        body.insert("value".into(), Value::String(edit.value.clone()));
        if let Some(d) = &edit.description {
            body.insert("description".into(), Value::String(d.clone()));
        }
        let req = self
            .client
            .request(Method::PATCH, &format!("/variables/{}", seg(key)))
            .await?
            .query(&[("update_mask", mask)])
            .json(&body);
        self.client.send(req).await.map(|_| ())
    }

    async fn delete_variable(&self, key: &str) -> Result<(), ClientError> {
        plain_key(key, "a delete of")?;
        let req = self
            .client
            .request(Method::DELETE, &format!("/variables/{}", seg(key)))
            .await?;
        self.client.send(req).await.map(|_| ())
    }

    async fn add_connection(&self, c: &NewConnection) -> Result<(), ClientError> {
        plain_id(&c.connection_id, "an add of")?;
        let mut body = Map::new();
        body.insert("connection_id".into(), json!(c.connection_id));
        body.insert("conn_type".into(), json!(c.conn_type));
        let texts = [
            ("host", &c.host),
            ("schema", &c.schema),
            ("login", &c.login),
            ("password", &c.password),
            ("description", &c.description),
            ("extra", &c.extra),
        ];
        for (name, value) in texts {
            if let Some(v) = value.as_ref().filter(|v| !v.is_empty()) {
                body.insert(name.into(), json!(v));
            }
        }
        if let Some(port) = c.port {
            body.insert("port".into(), json!(port));
        }
        let req = self
            .client
            .request(Method::POST, "/connections")
            .await?
            .json(&body);
        self.client.send(req).await.map(|_| ())
    }

    async fn edit_connection(&self, id: &str, edit: &ConnectionEdit) -> Result<(), ClientError> {
        plain_id(id, "an edit of")?;
        if edit.changes.is_empty() {
            return Err(ClientError::NotAllowed(
                "an edit of a connection that changes nothing".into(),
            ));
        }
        let mut body = Map::new();
        let mut names = Vec::new();
        for change in &edit.changes {
            body.insert(change.name().into(), change.value());
            names.push(change.name());
        }
        let req = self
            .client
            .request(Method::PATCH, &format!("/connections/{}", seg(id)))
            .await?
            .query(&[("update_mask", names.join(","))])
            .json(&body);
        self.client.send(req).await.map(|_| ())
    }

    async fn delete_connection(&self, id: &str) -> Result<(), ClientError> {
        plain_id(id, "a delete of")?;
        let req = self
            .client
            .request(Method::DELETE, &format!("/connections/{}", seg(id)))
            .await?;
        self.client.send(req).await.map(|_| ())
    }

    async fn mark_task(&self, dag_id: &str, mark: &MarkTask) -> Result<(), ClientError> {
        bounded_run(dag_id, &mark.run_id)?;
        if dotty(&mark.task_id) || mark.map_index.is_some_and(|i| i < 0) {
            return Err(ClientError::NotAllowed(format!(
                "a mark in {dag_id} without one task"
            )));
        }
        let mut path = format!(
            "/dags/{}/dagRuns/{}/taskInstances/{}",
            seg(dag_id),
            seg(&mark.run_id),
            seg(&mark.task_id)
        );
        if let Some(i) = mark.map_index {
            path.push_str(&format!("/{i}"));
        }
        let req = self
            .client
            .request(Method::PATCH, &path)
            .await?
            .json(&json!({ "dry_run": false, "new_state": mark.state.as_str() }));
        self.client.send(req).await.map(|_| ())
    }

    async fn mark_run(
        &self,
        dag_id: &str,
        run_id: &str,
        state: MarkState,
    ) -> Result<DagRun, ClientError> {
        bounded_run(dag_id, run_id)?;
        let req = self
            .client
            .request(
                Method::PATCH,
                &format!("/dags/{}/dagRuns/{}", seg(dag_id), seg(run_id)),
            )
            .await?
            .json(&json!({ "state": state.as_str() }));
        self.client.json(req).await
    }

    async fn mark_preview(
        &self,
        dag_id: &str,
        run_id: &str,
        task_id: &str,
    ) -> Result<Vec<TiRef>, ClientError> {
        bounded_run(dag_id, run_id)?;
        if dotty(task_id) {
            return Err(ClientError::NotAllowed(format!(
                "a mark preview in {dag_id} without one task"
            )));
        }
        let req = self
            .client
            .request(
                Method::POST,
                &format!("/dags/{}/clearTaskInstances", seg(dag_id)),
            )
            .await?
            .json(&json!({
                "dry_run": true,
                "dag_run_id": run_id,
                "task_ids": [task_id],
                "include_downstream": true,
                "include_upstream": false,
                "include_future": false,
                "include_past": false,
                "include_subdags": true,
                "include_parentdag": true,
                "only_failed": true,
                "only_running": false,
                "reset_dag_runs": true,
            }));
        let refs: TiRefs = self.client.json(req).await?;
        Ok(refs.task_instances)
    }

    async fn role_check(&self, dag_id: &str) -> Result<(), ClientError> {
        if dotty(dag_id) {
            return Err(ClientError::NotAllowed(format!(
                "a role check on DAG {dag_id:?}"
            )));
        }
        let req = self
            .client
            .request(
                Method::POST,
                &format!("/dags/{}/clearTaskInstances", seg(dag_id)),
            )
            .await?
            .json(&json!({
                "dry_run": true,
                "start_date": "1970-01-01T00:00:00+00:00",
                "end_date": "1970-01-01T00:00:00+00:00",
                "only_failed": false,
                "only_running": false,
                "include_subdags": false,
                "include_parentdag": false,
                "include_upstream": false,
                "include_downstream": false,
                "include_future": false,
                "include_past": false,
                "reset_dag_runs": false,
            }));
        let _: TiRefs = self.client.json(req).await?;
        Ok(())
    }
}

/// Empty, `.` or `..`: ids a URL turns into a different path.
fn dotty(id: &str) -> bool {
    id.is_empty() || id == "." || id == ".."
}

/// A DAG id and a run id that each name one item, not every one.
fn bounded_run(dag_id: &str, run_id: &str) -> Result<(), ClientError> {
    let unbounded = |id: &str| id.is_empty() || id == "~" || dotty(id);
    if unbounded(dag_id) || unbounded(run_id) {
        Err(ClientError::NotAllowed(format!(
            "a mark of {dag_id} without one run"
        )))
    } else {
        Ok(())
    }
}

/// An id the allow-list will route to one item: not empty, no `/`, and not
/// `.` or `..`, which a URL turns into a different path.
fn plain(id: &str) -> bool {
    !(id.is_empty() || id.contains('/') || id == "." || id == "..")
}

fn plain_key(key: &str, what: &str) -> Result<(), ClientError> {
    if plain(key) {
        Ok(())
    } else {
        Err(ClientError::NotAllowed(format!("{what} a variable key")))
    }
}

fn plain_id(id: &str, what: &str) -> Result<(), ClientError> {
    if plain(id) {
        Ok(())
    } else {
        Err(ClientError::NotAllowed(format!("{what} a connection id")))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use serde_json::json;
    use url::Url;
    use wiremock::matchers::{body_json, header, method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use crate::airflow::auth::Auth;
    use crate::airflow::client::{
        AirflowWriter, Clear, ClientError, ConnChange, ConnectionEdit, MarkState, MarkTask,
        NewConnection, Trigger, VariableEdit,
    };
    use crate::airflow::types::{TiRef, Variable};
    use crate::airflow::v1::V1Client;
    use crate::airflow::v1_writer::V1Writer;

    const DAG: &str =
        r#"{"dag_id":"a b","fileloc":"/dags/a.py","file_token":"t","is_paused":true}"#;

    fn read(server: &MockServer) -> V1Client {
        V1Client::new(
            Url::parse(&server.uri()).unwrap(),
            Auth::Basic {
                username: "admin".into(),
                password: "admin".into(),
            },
        )
    }

    #[tokio::test]
    async fn set_paused_patches_only_is_paused() {
        let server = MockServer::start().await;
        Mock::given(method("PATCH"))
            .and(path("/api/v1/dags/a%20b"))
            .and(query_param("update_mask", "is_paused"))
            .and(header("Authorization", "Basic YWRtaW46YWRtaW4="))
            .and(body_json(json!({"is_paused": true})))
            .respond_with(ResponseTemplate::new(200).set_body_raw(DAG, "application/json"))
            .expect(1)
            .mount(&server)
            .await;
        let dag = V1Writer::sharing(&read(&server))
            .set_paused("a b", true)
            .await
            .unwrap();
        assert!(dag.is_paused);
    }

    const RUN: &str = r#"{"dag_id":"a b","dag_run_id":"manual__2026-12-01T06:00:00+00:00","state":"queued","run_type":"manual"}"#;

    fn trigger(conf: serde_json::Value) -> Trigger {
        Trigger {
            conf: conf.as_object().unwrap().clone(),
            logical_date: None,
            note: None,
        }
    }

    #[tokio::test]
    async fn trigger_posts_the_whole_conf_and_only_the_fields_given() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/dags/a%20b/dagRuns"))
            .and(body_json(
                json!({"conf": {"window_days": 7, "region": "east"}}),
            ))
            .respond_with(ResponseTemplate::new(200).set_body_raw(RUN, "application/json"))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/v1/dags/a%20b/dagRuns"))
            .and(body_json(json!({
                "conf": {},
                "logical_date": "2026-12-01T06:00:00Z",
                "note": "x"
            })))
            .respond_with(ResponseTemplate::new(200).set_body_raw(RUN, "application/json"))
            .expect(1)
            .mount(&server)
            .await;
        let w = V1Writer::sharing(&read(&server));
        let run = w
            .trigger("a b", &trigger(json!({"window_days": 7, "region": "east"})))
            .await
            .unwrap();
        assert_eq!(run.dag_run_id, "manual__2026-12-01T06:00:00+00:00");
        let with_date = Trigger {
            logical_date: Some(
                chrono::DateTime::parse_from_rfc3339("2026-12-01T06:00:00Z")
                    .unwrap()
                    .into(),
            ),
            note: Some("x".into()),
            ..trigger(json!({}))
        };
        w.trigger("a b", &with_date).await.unwrap();
    }

    #[tokio::test]
    async fn a_trigger_with_an_empty_or_tilde_dag_id_is_refused_unsent() {
        let server = MockServer::start().await;
        let w = V1Writer::sharing(&read(&server));
        for id in ["", "~"] {
            assert!(matches!(
                w.trigger(id, &trigger(json!({}))).await,
                Err(ClientError::NotAllowed(_))
            ));
        }
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    fn clear_body(
        task: Option<&str>,
        downstream: bool,
        only_failed: bool,
        dry_run: bool,
    ) -> serde_json::Value {
        let mut body = json!({
            "dag_run_id": "r",
            "dry_run": dry_run,
            "include_downstream": downstream,
            "only_failed": only_failed,
            "include_upstream": false,
            "include_future": false,
            "include_past": false,
            "include_subdags": false,
            "include_parentdag": false,
            "only_running": false,
            "reset_dag_runs": true
        });
        if let Some(task) = task {
            body["task_ids"] = json!([task]);
        }
        body
    }

    const REFS: &str = r#"{"task_instances":[{"task_id":"load","dag_id":"a b","dag_run_id":"r","execution_date":"2026-12-01T06:00:00+00:00"}]}"#;

    #[tokio::test]
    async fn a_task_clear_sends_every_option() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/dags/a%20b/clearTaskInstances"))
            .and(body_json(clear_body(Some("load"), true, false, true)))
            .respond_with(ResponseTemplate::new(200).set_body_raw(REFS, "application/json"))
            .expect(1)
            .mount(&server)
            .await;
        let clear = Clear {
            run_id: "r".into(),
            task_id: Some("load".into()),
            downstream: true,
            only_failed: false,
        };
        let refs = V1Writer::sharing(&read(&server))
            .clear("a b", &clear, true)
            .await
            .unwrap();
        assert_eq!(
            refs,
            vec![TiRef {
                dag_id: "a b".into(),
                dag_run_id: "r".into(),
                task_id: "load".into(),
                execution_date: Some("2026-12-01T06:00:00Z".parse().unwrap()),
            }]
        );
    }

    #[tokio::test]
    async fn a_run_clear_has_no_task_ids() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/dags/a%20b/clearTaskInstances"))
            .and(body_json(clear_body(None, false, true, false)))
            .respond_with(ResponseTemplate::new(200).set_body_raw(REFS, "application/json"))
            .expect(1)
            .mount(&server)
            .await;
        let clear = Clear {
            run_id: "r".into(),
            task_id: None,
            downstream: false,
            only_failed: true,
        };
        let refs = V1Writer::sharing(&read(&server))
            .clear("a b", &clear, false)
            .await
            .unwrap();
        assert_eq!(refs.len(), 1);
    }

    #[tokio::test]
    async fn a_clear_without_a_bounded_run_or_task_is_refused_unsent() {
        let server = MockServer::start().await;
        let w = V1Writer::sharing(&read(&server));
        let clear = |run: &str, task: Option<&str>| Clear {
            run_id: run.into(),
            task_id: task.map(Into::into),
            downstream: false,
            only_failed: false,
        };
        for (dag, c) in [
            ("d", clear("", None)),
            ("d", clear("~", None)),
            ("d", clear("r", Some(""))),
            ("", clear("r", None)),
            ("~", clear("r", None)),
        ] {
            assert!(
                matches!(
                    w.clear(dag, &c, true).await,
                    Err(ClientError::NotAllowed(_))
                ),
                "{dag:?} {c:?}"
            );
        }
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    fn mark(map_index: Option<i64>, state: MarkState) -> MarkTask {
        MarkTask {
            run_id: "r".into(),
            task_id: "load".into(),
            map_index,
            state,
        }
    }

    #[tokio::test]
    async fn a_task_mark_sends_dry_run_false_and_the_state() {
        let server = MockServer::start().await;
        Mock::given(method("PATCH"))
            .and(path("/api/v1/dags/a%20b/dagRuns/r/taskInstances/load"))
            .and(body_json(json!({"dry_run": false, "new_state": "success"})))
            .respond_with(ResponseTemplate::new(200).set_body_raw("{}", "application/json"))
            .up_to_n_times(1)
            .expect(1)
            .mount(&server)
            .await;
        let w = V1Writer::sharing(&read(&server));
        w.mark_task("a b", &mark(None, MarkState::Success))
            .await
            .unwrap();
        server.reset().await;
        Mock::given(method("PATCH"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;
        w.mark_task("a b", &mark(None, MarkState::Success))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_mapped_instance_mark_goes_to_its_map_index() {
        let server = MockServer::start().await;
        Mock::given(method("PATCH"))
            .and(path("/api/v1/dags/d/dagRuns/r/taskInstances/load/3"))
            .and(body_json(json!({"dry_run": false, "new_state": "failed"})))
            .respond_with(ResponseTemplate::new(200).set_body_raw("{}", "application/json"))
            .expect(1)
            .mount(&server)
            .await;
        V1Writer::sharing(&read(&server))
            .mark_task("d", &mark(Some(3), MarkState::Failed))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_run_mark_sends_only_the_state() {
        let server = MockServer::start().await;
        let run = r#"{"dag_id":"d","dag_run_id":"r","state":"failed","run_type":"manual"}"#;
        Mock::given(method("PATCH"))
            .and(path("/api/v1/dags/d/dagRuns/r"))
            .and(body_json(json!({"state": "failed"})))
            .respond_with(ResponseTemplate::new(200).set_body_raw(run, "application/json"))
            .expect(1)
            .mount(&server)
            .await;
        let got = V1Writer::sharing(&read(&server))
            .mark_run("d", "r", MarkState::Failed)
            .await
            .unwrap();
        assert_eq!(got.dag_run_id, "r");
    }

    #[tokio::test]
    async fn the_mark_preview_is_always_a_dry_run_that_follows_other_dags() {
        let server = MockServer::start().await;
        let refs = r#"{"task_instances":[{"task_id":"wait","dag_id":"other","dag_run_id":"r2","execution_date":"2026-12-01T06:00:00+00:00"}]}"#;
        Mock::given(method("POST"))
            .and(path("/api/v1/dags/d/clearTaskInstances"))
            .and(body_json(json!({
                "dry_run": true,
                "dag_run_id": "r",
                "task_ids": ["load"],
                "include_downstream": true,
                "include_upstream": false,
                "include_future": false,
                "include_past": false,
                "include_subdags": true,
                "include_parentdag": true,
                "only_failed": true,
                "only_running": false,
                "reset_dag_runs": true
            })))
            .respond_with(ResponseTemplate::new(200).set_body_raw(refs, "application/json"))
            .expect(1)
            .mount(&server)
            .await;
        let got = V1Writer::sharing(&read(&server))
            .mark_preview("d", "r", "load")
            .await
            .unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].dag_id, "other");
        assert_eq!(
            got[0].execution_date,
            Some("2026-12-01T06:00:00Z".parse().unwrap())
        );
    }

    fn role_check_body() -> serde_json::Value {
        json!({
            "dry_run": true,
            "start_date": "1970-01-01T00:00:00+00:00",
            "end_date": "1970-01-01T00:00:00+00:00",
            "only_failed": false,
            "only_running": false,
            "include_subdags": false,
            "include_parentdag": false,
            "include_upstream": false,
            "include_downstream": false,
            "include_future": false,
            "include_past": false,
            "reset_dag_runs": false
        })
    }

    async fn role_check_answering(status: u16) -> (MockServer, Result<(), ClientError>) {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/dags/a%20b/clearTaskInstances"))
            .and(body_json(role_check_body()))
            .respond_with(
                ResponseTemplate::new(status)
                    .set_body_raw(r#"{"task_instances":[]}"#, "application/json"),
            )
            .expect(1)
            .mount(&server)
            .await;
        let got = V1Writer::sharing(&read(&server)).role_check("a b").await;
        (server, got)
    }

    #[tokio::test]
    async fn the_role_check_is_a_dry_run_that_can_match_nothing() {
        let (_server, got) = role_check_answering(200).await;
        assert!(got.is_ok(), "{got:?}");
    }

    #[tokio::test]
    async fn a_role_check_403_is_forbidden() {
        let (_server, got) = role_check_answering(403).await;
        assert!(matches!(got, Err(ClientError::Forbidden)), "{got:?}");
    }

    #[tokio::test]
    async fn a_role_check_refuses_a_dotty_dag_id_unsent() {
        let server = MockServer::start().await;
        Mock::given(wiremock::matchers::any())
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&server)
            .await;
        let w = V1Writer::sharing(&read(&server));
        for id in ["", ".", ".."] {
            let got = w.role_check(id).await;
            assert!(
                matches!(got, Err(ClientError::NotAllowed(_))),
                "{id:?} {got:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_mark_without_a_bounded_target_is_refused_unsent() {
        let server = MockServer::start().await;
        let w = V1Writer::sharing(&read(&server));
        let refused = |r: Result<(), ClientError>| matches!(r, Err(ClientError::NotAllowed(_)));
        let task = |run: &str, task: &str, i: Option<i64>| MarkTask {
            run_id: run.into(),
            task_id: task.into(),
            map_index: i,
            state: MarkState::Success,
        };
        for (dag, run, t, i) in [
            ("", "r", "t", None),
            ("~", "r", "t", None),
            ("d", "", "t", None),
            ("d", "~", "t", None),
            ("d", "r", "", None),
            ("d", "r", "t", Some(-1)),
            (".", "r", "t", None),
            ("..", "r", "t", None),
            ("d", ".", "t", None),
            ("d", "..", "t", None),
            ("d", "r", ".", None),
            ("d", "r", "..", None),
        ] {
            assert!(
                refused(w.mark_task(dag, &task(run, t, i)).await),
                "{dag:?} {run:?} {t:?} {i:?}"
            );
            if t == "t" && i.is_none() {
                assert!(
                    refused(w.mark_run(dag, run, MarkState::Failed).await.map(|_| ())),
                    "run {dag:?} {run:?}"
                );
            }
            if i.is_none() {
                assert!(
                    refused(w.mark_preview(dag, run, t).await.map(|_| ())),
                    "preview {dag:?} {run:?} {t:?}"
                );
            }
        }
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_redirect_is_not_followed() {
        let server = MockServer::start().await;
        Mock::given(method("PATCH"))
            .respond_with(ResponseTemplate::new(302).insert_header("Location", "/api/v1/other"))
            .mount(&server)
            .await;
        let err = V1Writer::sharing(&read(&server))
            .set_paused("a b", true)
            .await
            .unwrap_err();
        assert!(
            matches!(err, ClientError::Http { status: 302, .. }),
            "{err:?}"
        );
        let other = server
            .received_requests()
            .await
            .unwrap()
            .into_iter()
            .filter(|r| r.url.path() == "/api/v1/other")
            .count();
        assert_eq!(other, 0);
    }

    #[tokio::test]
    async fn an_empty_or_tilde_dag_id_is_refused_unsent() {
        let server = MockServer::start().await;
        let w = V1Writer::sharing(&read(&server));
        assert!(matches!(
            w.set_paused("", true).await,
            Err(ClientError::NotAllowed(_))
        ));
        assert!(matches!(
            w.set_paused("~", false).await,
            Err(ClientError::NotAllowed(_))
        ));
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    fn variable(description: Option<&str>) -> Variable {
        Variable {
            key: "k".into(),
            value: Some("v".into()),
            description: description.map(Into::into),
        }
    }

    #[tokio::test]
    async fn add_variable_posts_key_value_and_description() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/variables"))
            .and(body_json(json!({"key":"k","value":"v","description":"d"})))
            .respond_with(ResponseTemplate::new(200).set_body_raw(
                r#"{"key":"k","value":"v","description":"d"}"#,
                "application/json",
            ))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/v1/variables"))
            .and(body_json(json!({"key":"k","value":"v"})))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_raw(r#"{"key":"k","value":"v"}"#, "application/json"),
            )
            .expect(2)
            .mount(&server)
            .await;
        let w = V1Writer::sharing(&read(&server));
        w.add_variable(&variable(Some("d"))).await.unwrap();
        w.add_variable(&variable(Some(""))).await.unwrap();
        w.add_variable(&variable(None)).await.unwrap();
    }

    #[tokio::test]
    async fn edit_variable_masks_only_what_changed() {
        let server = MockServer::start().await;
        let ok = || {
            ResponseTemplate::new(200)
                .set_body_raw(r#"{"key":"k","value":"v"}"#, "application/json")
        };
        for (mask, body) in [
            ("val", json!({"key":"k","value":"v"})),
            (
                "description",
                json!({"key":"k","value":"v","description":"d"}),
            ),
            (
                "val,description",
                json!({"key":"k","value":"v","description":"d"}),
            ),
        ] {
            Mock::given(method("PATCH"))
                .and(path("/api/v1/variables/k"))
                .and(query_param("update_mask", mask))
                .and(body_json(body))
                .respond_with(ok())
                .expect(1)
                .mount(&server)
                .await;
        }
        let w = V1Writer::sharing(&read(&server));
        let edit = |value_changed, description: Option<&str>| VariableEdit {
            value: "v".into(),
            value_changed,
            description: description.map(Into::into),
        };
        w.edit_variable("k", &edit(true, None)).await.unwrap();
        w.edit_variable("k", &edit(false, Some("d"))).await.unwrap();
        w.edit_variable("k", &edit(true, Some("d"))).await.unwrap();
    }

    #[tokio::test]
    async fn delete_variable_accepts_no_content() {
        let server = MockServer::start().await;
        Mock::given(method("DELETE"))
            .and(path("/api/v1/variables/a%20b"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;
        V1Writer::sharing(&read(&server))
            .delete_variable("a b")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_variable_write_without_a_plain_key_is_refused_unsent() {
        let server = MockServer::start().await;
        let w = V1Writer::sharing(&read(&server));
        let edit = VariableEdit {
            value: "v".into(),
            value_changed: true,
            description: None,
        };
        for key in ["", "a/b", ".", ".."] {
            let v = Variable {
                key: key.into(),
                ..variable(None)
            };
            assert!(matches!(
                w.add_variable(&v).await,
                Err(ClientError::NotAllowed(_))
            ));
            assert!(matches!(
                w.edit_variable(key, &edit).await,
                Err(ClientError::NotAllowed(_))
            ));
            assert!(matches!(
                w.delete_variable(key).await,
                Err(ClientError::NotAllowed(_))
            ));
        }
        let nothing = VariableEdit {
            value_changed: false,
            ..edit
        };
        assert!(matches!(
            w.edit_variable("k", &nothing).await,
            Err(ClientError::NotAllowed(_))
        ));
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    fn new_connection(id: &str) -> NewConnection {
        NewConnection {
            connection_id: id.into(),
            conn_type: "http".into(),
            host: Some("h".into()),
            schema: None,
            login: None,
            port: Some(80),
            password: None,
            description: None,
            extra: None,
        }
    }

    fn conn_ok() -> ResponseTemplate {
        ResponseTemplate::new(200).set_body_raw(
            r#"{"connection_id":"write_c","conn_type":"http"}"#,
            "application/json",
        )
    }

    #[tokio::test]
    async fn add_connection_posts_only_filled_fields() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/connections"))
            .and(body_json(
                json!({"connection_id":"write_c","conn_type":"http","host":"h","port":80}),
            ))
            .respond_with(conn_ok())
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/v1/connections"))
            .and(body_json(json!({
                "connection_id":"write_c","conn_type":"http","host":"h","schema":"s",
                "login":"l","port":80,"password":"pw","description":"d","extra":"{}"
            })))
            .respond_with(conn_ok())
            .expect(1)
            .mount(&server)
            .await;
        let w = V1Writer::sharing(&read(&server));
        w.add_connection(&new_connection("write_c")).await.unwrap();
        let full = NewConnection {
            schema: Some("s".into()),
            login: Some("l".into()),
            password: Some("pw".into()),
            description: Some("d".into()),
            extra: Some("{}".into()),
            ..new_connection("write_c")
        };
        w.add_connection(&full).await.unwrap();
    }

    #[tokio::test]
    async fn edit_connection_sends_only_the_changed_fields() {
        let server = MockServer::start().await;
        for (mask, body) in [
            ("host,port", json!({"host":"h2","port":null})),
            ("password", json!({"password":"pw"})),
        ] {
            Mock::given(method("PATCH"))
                .and(path("/api/v1/connections/a%20b"))
                .and(query_param("update_mask", mask))
                .and(body_json(body))
                .respond_with(conn_ok())
                .expect(1)
                .mount(&server)
                .await;
        }
        let w = V1Writer::sharing(&read(&server));
        let edit = |changes| ConnectionEdit { changes };
        w.edit_connection(
            "a b",
            &edit(vec![
                ConnChange::Host(Some("h2".into())),
                ConnChange::Port(None),
            ]),
        )
        .await
        .unwrap();
        w.edit_connection("a b", &edit(vec![ConnChange::Password("pw".into())]))
            .await
            .unwrap();
    }

    struct NoContentType;

    impl wiremock::Match for NoContentType {
        fn matches(&self, request: &wiremock::Request) -> bool {
            !request.headers.contains_key("content-type")
        }
    }

    #[tokio::test]
    async fn delete_connection_accepts_no_content() {
        let server = MockServer::start().await;
        Mock::given(method("DELETE"))
            .and(path("/api/v1/connections/a%20b"))
            .and(NoContentType)
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;
        V1Writer::sharing(&read(&server))
            .delete_connection("a b")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_connection_edit_is_not_resent_after_a_timeout() {
        let server = MockServer::start().await;
        Mock::given(method("PATCH"))
            .respond_with(conn_ok().set_delay(Duration::from_secs(1)))
            .mount(&server)
            .await;
        let read = V1Client::with_timeout(
            Url::parse(&server.uri()).unwrap(),
            Auth::Basic {
                username: "admin".into(),
                password: "admin".into(),
            },
            Duration::from_millis(200),
        );
        let err = V1Writer::sharing(&read)
            .edit_connection(
                "c",
                &ConnectionEdit {
                    changes: vec![ConnChange::Host(Some("h".into()))],
                },
            )
            .await
            .unwrap_err();
        assert_eq!(err, ClientError::Timeout);
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_connection_write_without_a_plain_id_is_refused_unsent() {
        let server = MockServer::start().await;
        let w = V1Writer::sharing(&read(&server));
        let edit = ConnectionEdit {
            changes: vec![ConnChange::Host(Some("h".into()))],
        };
        for id in ["", "a/b", ".", ".."] {
            assert!(matches!(
                w.add_connection(&new_connection(id)).await,
                Err(ClientError::NotAllowed(_))
            ));
            assert!(matches!(
                w.edit_connection(id, &edit).await,
                Err(ClientError::NotAllowed(_))
            ));
            assert!(matches!(
                w.delete_connection(id).await,
                Err(ClientError::NotAllowed(_))
            ));
        }
        assert!(matches!(
            w.edit_connection("c", &ConnectionEdit { changes: vec![] })
                .await,
            Err(ClientError::NotAllowed(_))
        ));
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_timed_out_write_is_sent_once() {
        let server = MockServer::start().await;
        Mock::given(method("PATCH"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_raw(DAG, "application/json")
                    .set_delay(Duration::from_secs(1)),
            )
            .mount(&server)
            .await;
        let read = V1Client::with_timeout(
            Url::parse(&server.uri()).unwrap(),
            Auth::Basic {
                username: "admin".into(),
                password: "admin".into(),
            },
            Duration::from_millis(200),
        );
        let err = V1Writer::sharing(&read)
            .set_paused("a b", true)
            .await
            .unwrap_err();
        assert_eq!(err, ClientError::Timeout);
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }
}
