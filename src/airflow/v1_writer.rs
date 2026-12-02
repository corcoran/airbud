use async_trait::async_trait;
use chrono::SecondsFormat;
use reqwest::Method;
use serde_json::{Map, Value, json};

use super::client::{AirflowWriter, Clear, ClientError, Trigger};
use super::types::{Dag, DagRun, TiRef};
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
        let unbounded = |id: &str| id.is_empty() || id == "~";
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
        let mut body = Map::new();
        body.insert("conf".into(), Value::Object(trigger.conf.clone()));
        if let Some(at) = trigger.logical_date {
            body.insert(
                "logical_date".into(),
                Value::String(at.to_rfc3339_opts(SecondsFormat::Secs, true)),
            );
        }
        if let Some(note) = trigger.note.as_ref().filter(|n| !n.is_empty()) {
            body.insert("note".into(), Value::String(note.clone()));
        }
        let req = self
            .client
            .request(Method::POST, &format!("/dags/{}/dagRuns", seg(dag_id)))
            .await?
            .json(&body);
        self.client.json(req).await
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
    use crate::airflow::client::{AirflowWriter, Clear, ClientError, Trigger};
    use crate::airflow::types::TiRef;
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
