use async_trait::async_trait;
use reqwest::Method;
use serde_json::json;

use super::allow::Lane;
use super::client::{AirflowWriter, ClientError};
use super::types::Dag;
use super::v1::{V1Client, seg};

/// The only client that sends writes. It shares the read client's HTTP client
/// and MWAA login but runs in the write lane of the allow-list.
pub struct V1Writer {
    client: V1Client,
}

impl V1Writer {
    pub fn sharing(read: &V1Client) -> V1Writer {
        let mut client = read.clone();
        client.lane = Lane::Write;
        V1Writer { client }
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
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use serde_json::json;
    use url::Url;
    use wiremock::matchers::{body_json, header, method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use crate::airflow::auth::Auth;
    use crate::airflow::client::{AirflowWriter, ClientError};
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
