use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use reqwest::header::{COOKIE, HeaderValue};
use reqwest::{Method, RequestBuilder, StatusCode};
use serde::de::DeserializeOwned;
use serde_json::{Map, Value, json};
use url::Url;
use urlencoding::encode;

use super::allow::{self, Lane};
use super::auth::Auth;
use super::client::{
    AirflowClient, BatchRunQuery, ClientError, LoginError, RunQuery, TiKey, WebLogin,
};
use super::mwaa::origin;
use super::types::{
    Connection, Dag, DagDetails, DagRun, DagWarning, EventLog, Health, ImportError, LogChunk, Page,
    Task, TaskInstance, Variable, Version, XComEntry,
};

const PAGE: u32 = 100;
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_ERROR_BODY: usize = 2048;

/// Keeps error text short: a gateway's HTML error page can be huge.
fn truncate_body(body: &str) -> String {
    if body.len() <= MAX_ERROR_BODY {
        return body.to_string();
    }
    let mut end = MAX_ERROR_BODY;
    while !body.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}… [truncated]", &body[..end])
}

#[derive(Clone)]
pub struct V1Client {
    http: reqwest::Client,
    base: String,
    auth: Auth,
    timeout: Duration,
    pub(super) lane: Lane,
}

fn net_error(e: reqwest::Error) -> ClientError {
    if e.is_timeout() {
        ClientError::Timeout
    } else if e.is_connect() {
        ClientError::Connect(with_causes(&e))
    } else {
        ClientError::Network(with_causes(&e))
    }
}

/// reqwest's own text names only the URL. The cause, such as a reset or
/// closed connection, is in its chain of sources.
fn with_causes(e: &reqwest::Error) -> String {
    let mut text = e.to_string();
    let mut source = std::error::Error::source(e);
    while let Some(s) = source {
        text.push_str(": ");
        text.push_str(&s.to_string());
        source = s.source();
    }
    text
}

fn login_err(e: LoginError) -> ClientError {
    ClientError::Login(e)
}

impl V1Client {
    /// `base_url` is the server root. The client appends `/api/v1`.
    /// With `Auth::Mwaa` the host comes from the session and `base_url` is unused.
    pub fn new(base_url: Url, auth: Auth) -> V1Client {
        V1Client::with_timeout(base_url, auth, REQUEST_TIMEOUT)
    }

    pub fn with_timeout(base_url: Url, auth: Auth, timeout: Duration) -> V1Client {
        let http = reqwest::Client::builder()
            .timeout(timeout)
            .build()
            .expect("reqwest client builds with default TLS settings");
        V1Client {
            http,
            base: format!("{}/api/v1", base_url.as_str().trim_end_matches('/')),
            auth,
            timeout,
            lane: Lane::Read,
        }
    }

    /// The same server and login in the write lane, over an HTTP client that
    /// follows no redirect, so every request it sends is one the allow-list saw.
    pub(super) fn for_writes(&self) -> V1Client {
        let http = reqwest::Client::builder()
            .timeout(self.timeout)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("reqwest client builds with default TLS settings");
        V1Client {
            http,
            base: self.base.clone(),
            auth: self.auth.clone(),
            timeout: self.timeout,
            lane: Lane::Write,
        }
    }

    /// `path` must already be percent-encoded.
    pub(super) async fn request(
        &self,
        method: Method,
        path: &str,
    ) -> Result<RequestBuilder, ClientError> {
        match &self.auth {
            Auth::Basic { username, password } => Ok(self
                .http
                .request(method, format!("{}{path}", self.base))
                .basic_auth(username, Some(password))),
            Auth::Mwaa(session) => {
                let (host, cookie) = session.cookie().await.map_err(login_err)?;
                let mut value = HeaderValue::from_str(&format!("session={cookie}"))
                    .map_err(|e| ClientError::Network(e.to_string()))?;
                value.set_sensitive(true);
                Ok(self
                    .http
                    .request(method, format!("{}/api/v1{path}", origin(&host)))
                    .header(COOKIE, value))
            }
        }
    }

    pub(super) async fn send(&self, req: RequestBuilder) -> Result<Vec<u8>, ClientError> {
        let net = net_error;
        let req = req.build().map_err(net)?;
        let url_path = req.url().path();
        let api_path = url_path
            .find("/api/v1")
            .map(|i| &url_path[i + "/api/v1".len()..]);
        match api_path {
            Some(p) => allow::check(self.lane, req.method(), p, req.url().query())?,
            None => {
                return Err(ClientError::NotAllowed(format!(
                    "{} {url_path}",
                    req.method()
                )));
            }
        }
        let sent_cookie = req
            .headers()
            .get(COOKIE)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("session="))
            .map(String::from);
        let retry = match (&self.auth, sent_cookie) {
            (Auth::Mwaa(s), Some(c)) => req.try_clone().map(|r| (s, r, c)),
            _ => None,
        };
        let mut resp = self.http.execute(req).await.map_err(net)?;
        if resp.status() == StatusCode::UNAUTHORIZED
            && let Some((session, mut again, old)) = retry
        {
            session.invalidate_if(&old);
            let (_, cookie) = session.cookie().await.map_err(login_err)?;
            let mut value = HeaderValue::from_str(&format!("session={cookie}"))
                .map_err(|e| ClientError::Network(e.to_string()))?;
            value.set_sensitive(true);
            again.headers_mut().insert(COOKIE, value);
            resp = self.http.execute(again).await.map_err(net)?;
        }
        let status = resp.status();
        let body = resp.bytes().await.map_err(net_error)?;
        match status {
            s if s.is_success() => Ok(body.to_vec()),
            StatusCode::UNAUTHORIZED => Err(ClientError::Unauthorized),
            StatusCode::FORBIDDEN => Err(ClientError::Forbidden),
            StatusCode::NOT_FOUND => Err(ClientError::NotFound),
            s => Err(ClientError::Http {
                status: s.as_u16(),
                body: truncate_body(&String::from_utf8_lossy(&body)),
            }),
        }
    }

    pub(super) async fn json<T: DeserializeOwned>(
        &self,
        req: RequestBuilder,
    ) -> Result<T, ClientError> {
        let body = self.send(req.header("Accept", "application/json")).await?;
        serde_json::from_slice(&body).map_err(|e| ClientError::Decode(e.to_string()))
    }

    async fn get<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, String)],
    ) -> Result<T, ClientError> {
        self.json(self.request(Method::GET, path).await?.query(query))
            .await
    }

    /// Reads a list endpoint that wraps its rows as `{items_key: [...], total_entries}`.
    async fn get_page<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, String)],
        items_key: &str,
    ) -> Result<Page<T>, ClientError> {
        let v: Value = self.get(path, query).await?;
        page_from(v, items_key)
    }

    async fn get_all<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, String)],
        items_key: &str,
    ) -> Result<Vec<T>, ClientError> {
        let mut out = Vec::new();
        let mut offset = 0u32;
        loop {
            let mut q = query.to_vec();
            q.push(("limit", PAGE.to_string()));
            q.push(("offset", offset.to_string()));
            let page: Page<T> = self.get_page(path, &q, items_key).await?;
            let empty = page.items.is_empty();
            out.extend(page.items);
            offset += PAGE;
            if empty || u64::from(offset) >= page.total_entries {
                return Ok(out);
            }
        }
    }
}

fn page_from<T: DeserializeOwned>(v: Value, items_key: &str) -> Result<Page<T>, ClientError> {
    let decode = |e: serde_json::Error| ClientError::Decode(e.to_string());
    let total_entries = v
        .get("total_entries")
        .and_then(Value::as_u64)
        .ok_or_else(|| ClientError::Decode("missing total_entries".into()))?;
    let items = v
        .get(items_key)
        .cloned()
        .ok_or_else(|| ClientError::Decode(format!("missing {items_key}")))?;
    Ok(Page {
        items: serde_json::from_value(items).map_err(decode)?,
        total_entries,
    })
}

pub(super) fn seg(s: &str) -> String {
    encode(s).into_owned()
}

fn ti_path(key: &TiKey) -> String {
    format!(
        "/dags/{}/dagRuns/{}/taskInstances/{}",
        seg(&key.dag_id),
        seg(&key.run_id),
        seg(&key.task_id)
    )
}

fn map_index_query(key: &TiKey) -> Vec<(&'static str, String)> {
    key.map_index
        .map(|i| ("map_index", i.to_string()))
        .into_iter()
        .collect()
}

fn ts(t: &Option<DateTime<Utc>>) -> Option<String> {
    t.map(|t| t.to_rfc3339())
}

fn insert_opt(m: &mut Map<String, Value>, k: &str, v: Option<String>) {
    if let Some(v) = v {
        m.insert(k.into(), Value::String(v));
    }
}

#[async_trait]
impl AirflowClient for V1Client {
    async fn health(&self) -> Result<Health, ClientError> {
        self.get("/health", &[]).await
    }

    async fn version(&self) -> Result<Version, ClientError> {
        self.get("/version", &[]).await
    }

    async fn list_dags(&self) -> Result<Vec<Dag>, ClientError> {
        self.get_all("/dags", &[], "dags").await
    }

    async fn dag_details(&self, dag_id: &str) -> Result<DagDetails, ClientError> {
        self.get(&format!("/dags/{}/details", seg(dag_id)), &[])
            .await
    }

    async fn list_tasks(&self, dag_id: &str) -> Result<Vec<Task>, ClientError> {
        let page = self
            .get_page(&format!("/dags/{}/tasks", seg(dag_id)), &[], "tasks")
            .await?;
        Ok(page.items)
    }

    async fn dag_run(&self, dag_id: &str, run_id: &str) -> Result<DagRun, ClientError> {
        self.get(
            &format!("/dags/{}/dagRuns/{}", seg(dag_id), seg(run_id)),
            &[],
        )
        .await
    }

    async fn list_dag_runs(
        &self,
        dag_id: &str,
        query: &RunQuery,
    ) -> Result<Page<DagRun>, ClientError> {
        let mut q = vec![
            ("limit", query.limit.to_string()),
            ("offset", query.offset.to_string()),
        ];
        if let Some(o) = &query.order_by {
            q.push(("order_by", o.clone()));
        }
        for (k, v) in [
            ("execution_date_gte", &query.execution_date_gte),
            ("execution_date_lte", &query.execution_date_lte),
            ("start_date_gte", &query.start_date_gte),
            ("end_date_gte", &query.end_date_gte),
        ] {
            if let Some(v) = ts(v) {
                q.push((k, v));
            }
        }
        for s in &query.states {
            q.push(("state", s.clone()));
        }
        self.get_page(&format!("/dags/{}/dagRuns", seg(dag_id)), &q, "dag_runs")
            .await
    }

    async fn list_dag_runs_batch(&self, query: &BatchRunQuery) -> Result<Vec<DagRun>, ClientError> {
        let limit = query.page_limit.unwrap_or(PAGE).max(1);
        let mut body = Map::new();
        body.insert("dag_ids".into(), json!(query.dag_ids));
        if !query.states.is_empty() {
            body.insert("states".into(), json!(query.states));
        }
        for (k, v) in [
            ("execution_date_gte", &query.execution_date_gte),
            ("execution_date_lte", &query.execution_date_lte),
            ("start_date_gte", &query.start_date_gte),
            ("start_date_lte", &query.start_date_lte),
            ("end_date_gte", &query.end_date_gte),
            ("end_date_lte", &query.end_date_lte),
        ] {
            insert_opt(&mut body, k, ts(v));
        }
        insert_opt(&mut body, "order_by", query.order_by.clone());
        body.insert("page_limit".into(), json!(limit));

        let mut out = Vec::new();
        let mut offset = 0u32;
        loop {
            body.insert("page_offset".into(), json!(offset));
            let req = self
                .request(Method::POST, "/dags/~/dagRuns/list")
                .await?
                .json(&body);
            let v: Value = self.json(req).await?;
            let page: Page<DagRun> = page_from(v, "dag_runs")?;
            let empty = page.items.is_empty();
            out.extend(page.items);
            offset += limit;
            if empty || u64::from(offset) >= page.total_entries {
                return Ok(out);
            }
        }
    }

    async fn list_task_instances(
        &self,
        dag_ids: &[String],
        run_ids: &[String],
    ) -> Result<Vec<TaskInstance>, ClientError> {
        if dag_ids.is_empty() || run_ids.is_empty() {
            return Err(ClientError::Unbounded);
        }
        let req = self
            .request(Method::POST, "/dags/~/dagRuns/~/taskInstances/list")
            .await?
            .json(&json!({"dag_ids": dag_ids, "dag_run_ids": run_ids}));
        let v: Value = self.json(req).await?;
        Ok(page_from(v, "task_instances")?.items)
    }

    async fn task_instance(&self, key: &TiKey) -> Result<TaskInstance, ClientError> {
        let mut path = ti_path(key);
        if let Some(i) = key.map_index {
            path = format!("{path}/{i}");
        }
        self.get(&path, &[]).await
    }

    async fn list_mapped(&self, key: &TiKey) -> Result<Vec<TaskInstance>, ClientError> {
        self.get_all(
            &format!("{}/listMapped", ti_path(key)),
            &[],
            "task_instances",
        )
        .await
    }

    async fn task_tries(&self, key: &TiKey) -> Result<Vec<TaskInstance>, ClientError> {
        let mut path = ti_path(key);
        if let Some(i) = key.map_index {
            path = format!("{path}/{i}");
        }
        self.get_all(&format!("{path}/tries"), &[], "task_instances")
            .await
    }

    async fn ti_dependencies(&self, key: &TiKey) -> Result<Vec<(String, String)>, ClientError> {
        #[derive(serde::Deserialize)]
        struct Dep {
            name: String,
            #[serde(default)]
            reason: String,
        }
        #[derive(serde::Deserialize)]
        struct Deps {
            #[serde(default)]
            dependencies: Vec<Dep>,
        }
        let mut path = ti_path(key);
        if let Some(i) = key.map_index {
            path = format!("{path}/{i}");
        }
        let deps: Deps = self.get(&format!("{path}/dependencies"), &[]).await?;
        Ok(deps
            .dependencies
            .into_iter()
            .map(|d| (d.name, d.reason))
            .collect())
    }

    async fn task_log(
        &self,
        key: &TiKey,
        try_number: u32,
        token: Option<&str>,
    ) -> Result<LogChunk, ClientError> {
        let mut q = map_index_query(key);
        if let Some(t) = token {
            q.push(("token", t.to_string()));
        }
        self.get(&format!("{}/logs/{try_number}", ti_path(key)), &q)
            .await
    }

    async fn task_log_text(&self, key: &TiKey, try_number: u32) -> Result<String, ClientError> {
        let mut q = map_index_query(key);
        q.push(("full_content", "true".to_string()));
        let req = self
            .request(Method::GET, &format!("{}/logs/{try_number}", ti_path(key)))
            .await?
            .query(&q)
            .header("Accept", "text/plain");
        let body = self.send(req).await?;
        Ok(String::from_utf8_lossy(&body).into_owned())
    }

    async fn xcom_entries(&self, key: &TiKey) -> Result<Vec<XComEntry>, ClientError> {
        let q = map_index_query(key);
        self.get_all(&format!("{}/xcomEntries", ti_path(key)), &q, "xcom_entries")
            .await
    }

    async fn xcom_value(&self, key: &TiKey, xcom_key: &str) -> Result<XComEntry, ClientError> {
        let q = map_index_query(key);
        self.get(
            &format!("{}/xcomEntries/{}", ti_path(key), seg(xcom_key)),
            &q,
        )
        .await
    }

    async fn dag_source(&self, file_token: &str) -> Result<String, ClientError> {
        let req = self
            .request(Method::GET, &format!("/dagSources/{}", seg(file_token)))
            .await?
            .header("Accept", "text/plain");
        let body = self.send(req).await?;
        String::from_utf8(body).map_err(|e| ClientError::Decode(e.to_string()))
    }

    async fn import_errors(&self) -> Result<Vec<ImportError>, ClientError> {
        self.get_all("/importErrors", &[], "import_errors").await
    }

    async fn dag_warnings(&self, dag_id: &str) -> Result<Vec<DagWarning>, ClientError> {
        self.get_all(
            "/dagWarnings",
            &[("dag_id", dag_id.to_string())],
            "dag_warnings",
        )
        .await
    }

    async fn event_logs(&self, dag_id: &str, limit: u32) -> Result<Vec<EventLog>, ClientError> {
        let q = [
            ("dag_id", dag_id.to_string()),
            ("limit", limit.to_string()),
            ("order_by", "-when".to_string()),
        ];
        Ok(self.get_page("/eventLogs", &q, "event_logs").await?.items)
    }

    async fn list_variables(&self) -> Result<Vec<Variable>, ClientError> {
        self.get_all("/variables", &[], "variables").await
    }

    async fn variable(&self, key: &str) -> Result<Variable, ClientError> {
        self.get(&format!("/variables/{}", seg(key)), &[]).await
    }

    async fn list_connections(&self) -> Result<Vec<Connection>, ClientError> {
        self.get_all("/connections", &[], "connections").await
    }

    async fn connection(&self, id: &str) -> Result<Connection, ClientError> {
        self.get(&format!("/connections/{}", seg(id)), &[]).await
    }

    async fn web_login(&self) -> Result<WebLogin, ClientError> {
        match &self.auth {
            Auth::Mwaa(session) => session.web_ui_login().await.map_err(login_err),
            Auth::Basic { .. } => Err(ClientError::NotFound),
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};
    use url::Url;
    use wiremock::matchers::{header, method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use crate::airflow::auth::Auth;
    use crate::airflow::client::{AirflowClient, BatchRunQuery, ClientError, RunQuery, TiKey};
    use crate::airflow::v1::V1Client;

    const DAGS: &str = include_str!("../../tests/fixtures/v1/dags.json");
    const LOG: &str = include_str!("../../tests/fixtures/v1/log_failed.json");
    const HEALTH: &str = include_str!("../../tests/fixtures/v1/health.json");

    fn client(server: &MockServer) -> V1Client {
        V1Client::new(
            Url::parse(&server.uri()).unwrap(),
            Auth::Basic {
                username: "admin".into(),
                password: "admin".into(),
            },
        )
    }

    fn json_body(s: &str) -> ResponseTemplate {
        ResponseTemplate::new(200).set_body_raw(s.to_string(), "application/json")
    }

    fn key(map_index: Option<i64>) -> TiKey {
        TiKey {
            dag_id: "reports_ingest".into(),
            run_id: "scheduled__2026-11-28T06:00:00+00:00".into(),
            task_id: "load_rows".into(),
            map_index,
        }
    }

    #[tokio::test]
    async fn a_slow_answer_is_a_timeout_not_a_network_error() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/api/v1/health"))
            .respond_with(json_body(HEALTH).set_delay(std::time::Duration::from_millis(300)))
            .mount(&server)
            .await;
        let c = V1Client::with_timeout(
            Url::parse(&server.uri()).unwrap(),
            Auth::Basic {
                username: "admin".into(),
                password: "admin".into(),
            },
            std::time::Duration::from_millis(100),
        );
        assert_eq!(c.health().await.unwrap_err(), ClientError::Timeout);
    }

    #[tokio::test]
    async fn dependencies_use_the_task_instance_path() {
        let server = MockServer::start().await;
        let base = "/api/v1/dags/reports_ingest/dagRuns/scheduled__2026-11-28T06%3A00%3A00%2B00%3A00/taskInstances/load_rows";
        Mock::given(method("GET"))
            .and(path(format!("{base}/dependencies")))
            .respond_with(json_body(
                r#"{"dependencies":[{"name":"Trigger Rule","reason":"Task's trigger rule 'all_success' requires all upstream tasks to have succeeded"}]}"#,
            ))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path(format!("{base}/3/dependencies")))
            .respond_with(json_body(r#"{"dependencies":[]}"#))
            .mount(&server)
            .await;
        let c = client(&server);
        let deps = c.ti_dependencies(&key(None)).await.unwrap();
        assert_eq!(deps.len(), 1);
        assert_eq!(deps[0].0, "Trigger Rule");
        assert!(deps[0].1.contains("all_success"));
        assert!(c.ti_dependencies(&key(Some(3))).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn sends_basic_auth_header() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/api/v1/health"))
            // base64("admin:admin")
            .and(header("authorization", "Basic YWRtaW46YWRtaW4="))
            .respond_with(json_body(HEALTH))
            .expect(1)
            .mount(&server)
            .await;
        let h = client(&server).health().await.unwrap();
        assert_eq!(h.scheduler_status.as_deref(), Some("healthy"));
    }

    #[tokio::test]
    async fn list_dags_pages_until_total() {
        let server = MockServer::start().await;
        let one: Value = serde_json::from_str(DAGS).unwrap();
        let dags = one["dags"].as_array().unwrap().clone();
        assert_eq!(dags.len(), 16);
        let first: Vec<Value> = dags.iter().cycle().take(100).cloned().collect();
        Mock::given(method("GET"))
            .and(path("/api/v1/dags"))
            .and(query_param("offset", "0"))
            .and(query_param("limit", "100"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "dags": first, "total_entries": 116
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/v1/dags"))
            .and(query_param("offset", "100"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "dags": dags, "total_entries": 116
            })))
            .expect(1)
            .mount(&server)
            .await;
        let all = client(&server).list_dags().await.unwrap();
        assert_eq!(all.len(), 116);
    }

    #[tokio::test]
    async fn encodes_run_id_in_path() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;
        let _ = client(&server).task_instance(&key(None)).await;
        let reqs = server.received_requests().await.unwrap();
        assert_eq!(
            reqs[0].url.path(),
            "/api/v1/dags/reports_ingest/dagRuns/scheduled__2026-11-28T06%3A00%3A00%2B00%3A00/taskInstances/load_rows"
        );
    }

    #[tokio::test]
    async fn dag_run_gets_one_run_with_both_ids_encoded() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(
                "/api/v1/dags/my%20dag/dagRuns/scheduled__2026-11-28T06%3A00%3A00%2B00%3A00",
            ))
            .respond_with(json_body(
                r#"{"dag_id":"my dag","dag_run_id":"scheduled__2026-11-28T06:00:00+00:00","state":"success","run_type":"scheduled"}"#,
            ))
            .mount(&server)
            .await;
        let run = client(&server)
            .dag_run("my dag", "scheduled__2026-11-28T06:00:00+00:00")
            .await
            .unwrap();
        assert_eq!(run.dag_run_id, "scheduled__2026-11-28T06:00:00+00:00");
        let reqs = server.received_requests().await.unwrap();
        assert_eq!(
            reqs[0].url.path(),
            "/api/v1/dags/my%20dag/dagRuns/scheduled__2026-11-28T06%3A00%3A00%2B00%3A00"
        );
    }

    #[tokio::test]
    async fn a_missing_run_is_not_found() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;
        assert_eq!(
            client(&server).dag_run("a", "r").await.unwrap_err(),
            ClientError::NotFound
        );
    }

    #[tokio::test]
    async fn task_log_requests_json_with_token() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(header("accept", "application/json"))
            .and(query_param("token", "abc=="))
            .and(query_param("map_index", "3"))
            .respond_with(json_body(LOG))
            .expect(1)
            .mount(&server)
            .await;
        let chunk = client(&server)
            .task_log(&key(Some(3)), 2, Some("abc=="))
            .await
            .unwrap();
        assert!(!chunk.content.is_empty());
        let reqs = server.received_requests().await.unwrap();
        assert!(
            reqs[0]
                .url
                .path()
                .ends_with("/taskInstances/load_rows/logs/2")
        );
    }

    #[tokio::test]
    async fn task_log_text_asks_for_plain_full_content() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(header("accept", "text/plain"))
            .and(query_param("full_content", "true"))
            .and(query_param("map_index", "3"))
            .respond_with(ResponseTemplate::new(200).set_body_string("a\nb\n"))
            .expect(1)
            .mount(&server)
            .await;
        let text = client(&server)
            .task_log_text(&key(Some(3)), 2)
            .await
            .unwrap();
        assert_eq!(text, "a\nb\n");
        let reqs = server.received_requests().await.unwrap();
        assert!(
            reqs[0]
                .url
                .path()
                .ends_with("/taskInstances/load_rows/logs/2")
        );
        assert_eq!(reqs[0].method.as_str(), "GET");
    }

    #[tokio::test]
    async fn task_log_text_decodes_invalid_utf8_lossily() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(b"ok \xff\xfe done".to_vec()))
            .mount(&server)
            .await;
        let text = client(&server).task_log_text(&key(None), 1).await.unwrap();
        assert_eq!(text, "ok \u{fffd}\u{fffd} done");
    }

    #[tokio::test]
    async fn task_log_omits_token_and_map_index_when_unset() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(json_body(LOG))
            .mount(&server)
            .await;
        client(&server).task_log(&key(None), 1, None).await.unwrap();
        let reqs = server.received_requests().await.unwrap();
        assert_eq!(reqs[0].url.query(), None);
    }

    #[tokio::test]
    async fn ti_batch_refuses_unbounded_call() {
        let server = MockServer::start().await;
        let c = client(&server);
        let none: Vec<String> = vec![];
        let some = vec!["a".to_string()];
        assert_eq!(
            c.list_task_instances(&some, &none).await.unwrap_err(),
            ClientError::Unbounded
        );
        assert_eq!(
            c.list_task_instances(&none, &some).await.unwrap_err(),
            ClientError::Unbounded
        );
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn ti_batch_sends_one_bounded_post_without_paging() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/dags/~/dagRuns/~/taskInstances/list"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "task_instances": [], "total_entries": 0
            })))
            .mount(&server)
            .await;
        client(&server)
            .list_task_instances(&["a".into()], &["r1".into(), "r2".into()])
            .await
            .unwrap();
        let reqs = server.received_requests().await.unwrap();
        assert_eq!(reqs.len(), 1);
        let body: Value = serde_json::from_slice(&reqs[0].body).unwrap();
        assert_eq!(body, json!({"dag_ids": ["a"], "dag_run_ids": ["r1", "r2"]}));
    }

    #[tokio::test]
    async fn run_batch_sends_states_and_dag_ids_with_no_dates() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/dags/~/dagRuns/list"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"dag_runs": [], "total_entries": 0})),
            )
            .mount(&server)
            .await;
        let q = BatchRunQuery {
            dag_ids: vec!["a".into(), "b".into()],
            states: vec!["queued".into()],
            ..Default::default()
        };
        client(&server).list_dag_runs_batch(&q).await.unwrap();
        let reqs = server.received_requests().await.unwrap();
        let body: Value = serde_json::from_slice(&reqs[0].body).unwrap();
        assert_eq!(body["states"], json!(["queued"]));
        assert_eq!(body["dag_ids"], json!(["a", "b"]));
        for k in [
            "start_date_gte",
            "start_date_lte",
            "execution_date_gte",
            "end_date_gte",
        ] {
            assert!(body.get(k).is_none(), "{k}");
        }
    }

    #[tokio::test]
    async fn run_batch_pages_with_offset_and_limit() {
        let server = MockServer::start().await;
        let runs: Value =
            serde_json::from_str(include_str!("../../tests/fixtures/v1/dag_runs_batch.json"))
                .unwrap();
        let all = runs["dag_runs"].as_array().unwrap().clone();
        let total = all.len();
        Mock::given(method("POST"))
            .and(path("/api/v1/dags/~/dagRuns/list"))
            .respond_with(move |req: &wiremock::Request| {
                let b: Value = serde_json::from_slice(&req.body).unwrap();
                let off = b["page_offset"].as_u64().unwrap() as usize;
                let lim = b["page_limit"].as_u64().unwrap() as usize;
                let page: Vec<Value> = all.iter().skip(off).take(lim).cloned().collect();
                ResponseTemplate::new(200)
                    .set_body_json(json!({"dag_runs": page, "total_entries": total}))
            })
            .mount(&server)
            .await;
        let q = BatchRunQuery {
            dag_ids: vec!["a".into()],
            page_limit: Some(total.div_ceil(2) as u32),
            ..Default::default()
        };
        let got = client(&server).list_dag_runs_batch(&q).await.unwrap();
        assert_eq!(got.len(), total);
        assert_eq!(server.received_requests().await.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn maps_status_codes() {
        let server = MockServer::start().await;
        for (code, p) in [(401, "a"), (403, "b"), (404, "c"), (500, "d")] {
            Mock::given(method("GET"))
                .and(path(format!("/api/v1/dags/{p}/details")))
                .respond_with(ResponseTemplate::new(code).set_body_string("nope"))
                .mount(&server)
                .await;
        }
        let c = client(&server);
        assert_eq!(
            c.dag_details("a").await.unwrap_err(),
            ClientError::Unauthorized
        );
        assert_eq!(
            c.dag_details("b").await.unwrap_err(),
            ClientError::Forbidden
        );
        assert_eq!(c.dag_details("c").await.unwrap_err(), ClientError::NotFound);
        assert_eq!(
            c.dag_details("d").await.unwrap_err(),
            ClientError::Http {
                status: 500,
                body: "nope".into()
            }
        );
    }

    #[tokio::test]
    async fn bad_json_is_a_decode_error() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(json_body("{\"nope\": 1}"))
            .mount(&server)
            .await;
        assert!(matches!(
            client(&server).version().await.unwrap_err(),
            ClientError::Decode(_)
        ));
    }

    #[tokio::test]
    async fn dag_source_asks_for_plain_text() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/api/v1/dagSources/tok.en"))
            .and(header("accept", "text/plain"))
            .respond_with(ResponseTemplate::new(200).set_body_string("print('hi')"))
            .expect(1)
            .mount(&server)
            .await;
        assert_eq!(
            client(&server).dag_source("tok.en").await.unwrap(),
            "print('hi')"
        );
    }

    #[tokio::test]
    async fn get_all_stops_on_empty_page() {
        let server = MockServer::start().await;
        let one: Value = serde_json::from_str(DAGS).unwrap();
        let first: Vec<Value> = one["dags"]
            .as_array()
            .unwrap()
            .iter()
            .cycle()
            .take(100)
            .cloned()
            .collect();
        Mock::given(method("GET"))
            .and(query_param("offset", "0"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "dags": first, "total_entries": 300
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(query_param("offset", "100"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "dags": [], "total_entries": 300
            })))
            .mount(&server)
            .await;
        let all = client(&server).list_dags().await.unwrap();
        assert_eq!(all.len(), 100);
        assert_eq!(server.received_requests().await.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn run_batch_stops_on_empty_page() {
        let server = MockServer::start().await;
        let runs: Value =
            serde_json::from_str(include_str!("../../tests/fixtures/v1/dag_runs_batch.json"))
                .unwrap();
        let first: Vec<Value> = runs["dag_runs"].as_array().unwrap()[..10].to_vec();
        Mock::given(method("POST"))
            .respond_with(move |req: &wiremock::Request| {
                let b: Value = serde_json::from_slice(&req.body).unwrap();
                let page = if b["page_offset"] == 0 {
                    first.clone()
                } else {
                    vec![]
                };
                ResponseTemplate::new(200)
                    .set_body_json(json!({"dag_runs": page, "total_entries": 300}))
            })
            .mount(&server)
            .await;
        let q = BatchRunQuery {
            dag_ids: vec!["a".into()],
            page_limit: Some(10),
            ..Default::default()
        };
        let got = client(&server).list_dag_runs_batch(&q).await.unwrap();
        assert_eq!(got.len(), 10);
        assert_eq!(server.received_requests().await.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn http_error_body_is_truncated() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(502).set_body_string("é".repeat(10_000)))
            .mount(&server)
            .await;
        let ClientError::Http { status, body } = client(&server).version().await.unwrap_err()
        else {
            panic!("expected Http error");
        };
        assert_eq!(status, 502);
        assert!(body.len() <= 2048 + 20, "body was {} bytes", body.len());
        assert!(body.ends_with("[truncated]"));
        assert!(body.starts_with("éé"));
    }

    #[tokio::test]
    async fn html_200_is_a_decode_error() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(
                ResponseTemplate::new(200).set_body_raw("<html>login</html>", "text/html"),
            )
            .mount(&server)
            .await;
        assert!(matches!(
            client(&server).health().await.unwrap_err(),
            ClientError::Decode(_)
        ));
    }

    #[tokio::test]
    async fn a_closed_port_is_a_connect_error() {
        let c = V1Client::new(
            Url::parse("http://127.0.0.1:1").unwrap(),
            Auth::Basic {
                username: "a".into(),
                password: "b".into(),
            },
        );
        assert!(matches!(c.health().await, Err(ClientError::Connect(_))));
    }

    #[tokio::test]
    async fn a_refused_connection_keeps_the_os_reason() {
        let c = V1Client::new(
            Url::parse("http://127.0.0.1:1").unwrap(),
            Auth::Basic {
                username: "a".into(),
                password: "b".into(),
            },
        );
        match c.health().await {
            Err(ClientError::Connect(e)) => {
                assert!(e.to_lowercase().contains("connection refused"), "{e}");
            }
            other => panic!("{other:?}"),
        }
    }

    #[tokio::test]
    async fn a_connection_closed_before_the_reply_keeps_the_cause() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 4096];
            let _ = tokio::io::AsyncReadExt::read(&mut sock, &mut buf).await;
        });
        let c = V1Client::new(
            Url::parse(&format!("http://{addr}")).unwrap(),
            Auth::Basic {
                username: "a".into(),
                password: "b".into(),
            },
        );
        match c.health().await {
            Err(ClientError::Network(e)) => {
                assert!(
                    e.contains("connection closed before message completed"),
                    "{e}"
                );
            }
            other => panic!("{other:?}"),
        }
    }

    #[tokio::test]
    async fn send_refuses_what_the_allow_list_refuses_and_sends_nothing() {
        let server = MockServer::start().await;
        let c = client(&server);
        let req = c.request(reqwest::Method::PATCH, "/dags/x").await.unwrap();
        assert!(matches!(c.send(req).await, Err(ClientError::NotAllowed(_))));
        let outside = c.http.get(format!("{}/other", server.uri()));
        assert!(matches!(
            c.send(outside).await,
            Err(ClientError::NotAllowed(_))
        ));
        assert_eq!(server.received_requests().await.unwrap().len(), 0);
    }

    #[tokio::test]
    async fn variable_reads_one_key() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/api/v1/variables/a%20b"))
            .respond_with(json_body(r#"{"key":"a b","value":"v","description":null}"#))
            .expect(1)
            .mount(&server)
            .await;
        let v = client(&server).variable("a b").await.unwrap();
        assert_eq!(v.value.as_deref(), Some("v"));
    }

    /// Calls every method of the client trait. A new method must be added here,
    /// so a write call can't slip in untested.
    #[tokio::test]
    async fn only_get_and_allowed_posts() {
        let server = MockServer::start().await;
        let c = client(&server);
        let k = key(Some(1));
        let ids = vec!["a".to_string()];
        let _ = c.health().await;
        let _ = c.version().await;
        let _ = c.list_dags().await;
        let _ = c.dag_details("a").await;
        let _ = c.list_tasks("a").await;
        let _ = c.dag_run("a", "r").await;
        let _ = c.list_dag_runs("a", &RunQuery::default()).await;
        let _ = c
            .list_dag_runs_batch(&BatchRunQuery {
                dag_ids: ids.clone(),
                ..Default::default()
            })
            .await;
        let _ = c.list_task_instances(&ids, &ids).await;
        let _ = c.task_instance(&k).await;
        let _ = c.list_mapped(&k).await;
        let _ = c.task_tries(&k).await;
        let _ = c.ti_dependencies(&k).await;
        let _ = c.task_log(&k, 1, None).await;
        let _ = c.task_log_text(&k, 1).await;
        let _ = c.xcom_entries(&k).await;
        let _ = c.xcom_value(&k, "return_value").await;
        let _ = c.dag_source("tok").await;
        let _ = c.import_errors().await;
        let _ = c.dag_warnings("a").await;
        let _ = c.event_logs("a", 50).await;
        let _ = c.list_variables().await;
        let _ = c.variable("k").await;
        let _ = c.list_connections().await;
        let _ = c.connection("x").await;
        // Plain Airflow has no web login: it answers without a request
        assert_eq!(c.web_login().await.unwrap_err(), ClientError::NotFound);

        let ti = "/api/v1/dags/reports_ingest/dagRuns/scheduled__2026-11-28T06%3A00%3A00%2B00%3A00/taskInstances/load_rows";
        let want: Vec<(&str, String)> = vec![
            ("GET", "/api/v1/health".into()),
            ("GET", "/api/v1/version".into()),
            ("GET", "/api/v1/dags".into()),
            ("GET", "/api/v1/dags/a/details".into()),
            ("GET", "/api/v1/dags/a/tasks".into()),
            ("GET", "/api/v1/dags/a/dagRuns/r".into()),
            ("GET", "/api/v1/dags/a/dagRuns".into()),
            ("POST", "/api/v1/dags/~/dagRuns/list".into()),
            ("POST", "/api/v1/dags/~/dagRuns/~/taskInstances/list".into()),
            ("GET", format!("{ti}/1")),
            ("GET", format!("{ti}/listMapped")),
            ("GET", format!("{ti}/1/tries")),
            ("GET", format!("{ti}/1/dependencies")),
            ("GET", format!("{ti}/logs/1")),
            ("GET", format!("{ti}/logs/1")),
            ("GET", format!("{ti}/xcomEntries")),
            ("GET", format!("{ti}/xcomEntries/return_value")),
            ("GET", "/api/v1/dagSources/tok".into()),
            ("GET", "/api/v1/importErrors".into()),
            ("GET", "/api/v1/dagWarnings".into()),
            ("GET", "/api/v1/eventLogs".into()),
            ("GET", "/api/v1/variables".into()),
            ("GET", "/api/v1/variables/k".into()),
            ("GET", "/api/v1/connections".into()),
            ("GET", "/api/v1/connections/x".into()),
        ];
        let reqs = server.received_requests().await.unwrap();
        let got: Vec<(&str, String)> = reqs
            .iter()
            .map(|r| (r.method.as_str(), r.url.path().to_string()))
            .collect();
        assert_eq!(got, want);
    }
}
