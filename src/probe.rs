use std::collections::BTreeMap;
use std::fmt::Write;

use anyhow::Context;
use jiff::{SignedDuration, Timestamp};

use crate::airflow::client::{AirflowClient, BatchRunQuery, ClientError, RunQuery, TiKey};
use crate::airflow::types::{ScheduleInterval, TiState};
use crate::airflow::{build_client, check_instance, mwaa_session};
use crate::config::{InstanceConfig, InstanceKind};
use crate::logic::secrets::should_hide;
use crate::logic::traceback::sanitize;

const SAMPLE_LINES: usize = 5;
const SAMPLE_WIDTH: usize = 200;
const PAGE_ASKED: u32 = 1000;
const RECENT_DAYS: i64 = 14;

/// Where the web UI link comes from. The MWAA string already holds the real token.
pub enum WebLink {
    Plain(String),
    Mwaa(Result<String, String>),
}

/// Runs the probe against one instance and returns the markdown report.
/// The `<token>` placeholder replaces the web login token unless `show_token`.
pub fn run(cfg: &InstanceConfig, show_token: bool) -> anyhow::Result<String> {
    let client = build_client(cfg)?;
    let rt = tokio::runtime::Runtime::new().context("could not start the async runtime")?;
    rt.block_on(async {
        let link = match &cfg.kind {
            InstanceKind::Airflow { url, .. } => WebLink::Plain(url.clone()),
            InstanceKind::Mwaa {
                environment,
                region,
                aws_profile,
            } => {
                let session = mwaa_session(environment, region, aws_profile)?;
                WebLink::Mwaa(session.web_ui_login_url().await.map_err(|e| e.to_string()))
            }
        };
        Ok(build_report(cfg, client.as_ref(), link, show_token).await)
    })
}

/// Only trait methods are called, so nothing here can write.
pub async fn build_report(
    cfg: &InstanceConfig,
    client: &dyn AirflowClient,
    link: WebLink,
    show_token: bool,
) -> String {
    let mut out = format!("# Probe: {}\n\n", cfg.name);
    let check = check_instance(cfg, client).await;

    out.push_str("## Login\n\n");
    let _ = writeln!(out, "- Result: {}", if check.ok { "ok" } else { "failed" });
    let _ = writeln!(out, "- {}", one_line(&check.message));
    if let Some(v) = &check.version {
        let _ = writeln!(out, "- Airflow version: {v}");
    }
    if let Some(w) = &check.version_warning {
        let _ = writeln!(out, "- Version note: {}", one_line(w));
    }
    if let Some(n) = check.dag_count {
        let _ = writeln!(out, "- DAGs: {n}");
    }

    if check.ok {
        probe_calls(&mut out, client).await;
    } else {
        for h in ["Connections", "Logs", "Page size", "Schedules", "Timezone"] {
            let _ = write!(out, "\n## {h}\n\nSkipped: login failed.\n");
        }
    }

    out.push_str("\n## Web UI link\n\n");
    match link {
        WebLink::Plain(url) => {
            let _ = writeln!(out, "{url}");
        }
        WebLink::Mwaa(Ok(url)) if show_token => {
            let _ = writeln!(out, "{url}");
        }
        WebLink::Mwaa(Ok(url)) => {
            let _ = writeln!(out, "{}", hide_token(&url));
        }
        WebLink::Mwaa(Err(e)) => {
            let _ = writeln!(out, "No link: {}", one_line(&e));
        }
    }
    out
}

async fn probe_calls(out: &mut String, client: &dyn AirflowClient) {
    let dags = client.list_dags().await.unwrap_or_default();

    out.push_str("\n## Connections\n\n");
    match client.list_connections().await {
        Ok(c) => {
            let _ = writeln!(out, "Listed {} connection(s).", c.len());
        }
        Err(e) => {
            let _ = writeln!(out, "Failed: {}", err_text(&e));
        }
    }

    let dag_ids: Vec<String> = dags.iter().map(|d| d.dag_id.clone()).collect();
    let since = Timestamp::now() - SignedDuration::from_hours(24 * RECENT_DAYS);
    let runs = if dag_ids.is_empty() {
        Ok(vec![])
    } else {
        client
            .list_dag_runs_batch(&BatchRunQuery {
                dag_ids: dag_ids.clone(),
                execution_date_gte: Some(since),
                page_limit: Some(PAGE_ASKED),
                ..Default::default()
            })
            .await
    };

    out.push_str("\n## Logs\n\n");
    match &runs {
        Ok(runs) => log_section(out, client, runs).await,
        Err(e) => {
            let _ = writeln!(out, "Could not list runs: {}", err_text(e));
        }
    }

    out.push_str("\n## Page size\n\n");
    match &runs {
        Ok(r) => {
            let _ = writeln!(
                out,
                "Batch run list asked for pages of {PAGE_ASKED}, got {} run(s) from the last {RECENT_DAYS} days.",
                r.len()
            );
        }
        Err(e) => {
            let _ = writeln!(out, "Batch run list failed: {}", err_text(e));
        }
    }
    if let Some(id) = dag_ids.first() {
        let q = RunQuery {
            limit: PAGE_ASKED,
            ..Default::default()
        };
        match client.list_dag_runs(id, &q).await {
            Ok(p) => {
                let _ = writeln!(
                    out,
                    "Single-DAG run list asked for {PAGE_ASKED}, got {} of {} run(s).",
                    p.items.len(),
                    p.total_entries
                );
            }
            Err(e) => {
                let _ = writeln!(out, "Single-DAG run list failed: {}", err_text(&e));
            }
        }
    }

    out.push_str("\n## Schedules\n\n");
    let mut shapes: BTreeMap<&str, usize> = BTreeMap::new();
    for d in &dags {
        let shape = match &d.schedule_interval {
            None => "none",
            Some(ScheduleInterval::Cron(_)) => "cron",
            Some(ScheduleInterval::Delta { .. }) => "timedelta",
            Some(ScheduleInterval::Relative(_)) => "relativedelta or other",
        };
        *shapes.entry(shape).or_default() += 1;
    }
    if shapes.is_empty() {
        out.push_str("No DAGs.\n");
    }
    for (shape, n) in shapes {
        let _ = writeln!(out, "- {shape}: {n}");
    }

    out.push_str("\n## Timezone\n\n");
    match dag_ids.first() {
        None => out.push_str("No DAGs.\n"),
        Some(id) => match client.dag_details(id).await {
            Ok(d) => {
                let _ = writeln!(
                    out,
                    "First DAG's timezone: {}",
                    d.timezone.as_deref().unwrap_or("(not set)")
                );
            }
            Err(e) => {
                let _ = writeln!(out, "Failed: {}", err_text(&e));
            }
        },
    }
}

/// Reads the log of one recent failed task instance in both forms.
async fn log_section(
    out: &mut String,
    client: &dyn AirflowClient,
    runs: &[crate::airflow::types::DagRun],
) {
    let Some(run) = runs
        .iter()
        .find(|r| r.state == crate::airflow::types::RunState::Failed)
    else {
        out.push_str("No run failed in the last 14 days, so the probe read no log.\n");
        return;
    };
    let tis = match client
        .list_task_instances(
            std::slice::from_ref(&run.dag_id),
            std::slice::from_ref(&run.dag_run_id),
        )
        .await
    {
        Ok(t) => t,
        Err(e) => {
            let _ = writeln!(out, "Could not list task instances: {}", err_text(&e));
            return;
        }
    };
    let Some(ti) = tis.iter().find(|t| t.state == TiState::Failed) else {
        out.push_str("The failed run had no failed task instance.\n");
        return;
    };
    let key = TiKey {
        dag_id: ti.dag_id.clone(),
        run_id: ti.dag_run_id.clone(),
        task_id: ti.task_id.clone(),
        map_index: (ti.map_index >= 0).then_some(ti.map_index),
    };
    let try_number = ti.try_number.max(1);
    let _ = writeln!(out, "Try {try_number}.\n");
    out.push_str("JSON form:\n\n");
    match client.task_log(&key, try_number, None).await {
        Ok(chunk) => {
            let _ = writeln!(out, "- Lines: {}", chunk.content.lines().count());
            let _ = writeln!(
                out,
                "- Continuation token: {}",
                if chunk.continuation_token.is_some() {
                    "yes"
                } else {
                    "no"
                }
            );
            let _ = writeln!(
                out,
                "- Starts like a Python tuple list: {}",
                if chunk.content.trim_start().starts_with("[(") {
                    "yes"
                } else {
                    "no"
                }
            );
            sample(out, &chunk.content);
        }
        Err(e) => {
            let _ = writeln!(out, "Failed: {}", err_text(&e));
        }
    }
    out.push_str("\nText form:\n\n");
    match client.task_log_text(&key, try_number).await {
        Ok(text) => {
            let _ = writeln!(out, "- Lines: {}", text.lines().count());
            sample(out, &text);
        }
        Err(e) => {
            let _ = writeln!(out, "Failed: {}", err_text(&e));
        }
    }
}

fn sample(out: &mut String, content: &str) {
    let _ = writeln!(out, "- First {SAMPLE_LINES} lines:\n");
    out.push_str("```\n");
    for line in content.lines().take(SAMPLE_LINES) {
        let _ = writeln!(out, "{}", sample_line(line));
    }
    out.push_str("```\n");
}

/// A line with a sensitive word or the word cookie shows only its length.
/// Terminal escapes and control characters are dropped.
fn sample_line(line: &str) -> String {
    if should_hide(line) || line.to_lowercase().contains("cookie") {
        return format!("<{} chars hidden>", line.chars().count());
    }
    sanitize(line).chars().take(SAMPLE_WIDTH).collect()
}

/// Replaces everything after the `#`, where the web login token lives.
fn hide_token(url: &str) -> String {
    match url.split_once('#') {
        Some((base, _)) => format!("{base}#<token>"),
        None => "<token>".to_string(),
    }
}

fn one_line(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Response bodies and decode details are left out: they may echo a secret.
fn err_text(err: &ClientError) -> String {
    match err {
        ClientError::Http { status, .. } => format!("Airflow answered {status}"),
        ClientError::Decode(_) => "Airflow sent something unexpected".to_string(),
        ClientError::Network(_) | ClientError::Connect(_) => "Could not reach Airflow".to_string(),
        other => one_line(&other.to_string()).chars().take(200).collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::airflow::client::{ClientError, LoginError};
    use crate::airflow::fake::FakeClient;
    use crate::airflow::types::*;
    use crate::config::InstanceKind;
    use serde_json::Value;

    const FAKE_TOKEN: &str = "FAKE-TOKEN-9f8e7d";

    #[test]
    fn a_sample_line_drops_terminal_escapes_and_control_characters() {
        let line = "a\x1b]52;c;ZXZpbA==\x07b\x1b[2Jc\x1b]0;title\x1b\\d\re";
        assert_eq!(sample_line(line), "abcde");
    }

    #[test]
    fn a_sample_line_keeps_plain_text_and_its_width_limit() {
        assert_eq!(
            sample_line("[t] {x.py:1} INFO - ok"),
            "[t] {x.py:1} INFO - ok"
        );
        let long = "x".repeat(SAMPLE_WIDTH + 10);
        assert_eq!(sample_line(&long).chars().count(), SAMPLE_WIDTH);
    }

    fn field(file: &str, key: &str) -> Value {
        let v: Value = serde_json::from_str(file).unwrap();
        v[key].clone()
    }

    fn dags() -> Vec<Dag> {
        serde_json::from_value(field(
            include_str!("../tests/fixtures/v1/dags.json"),
            "dags",
        ))
        .unwrap()
    }

    fn runs() -> Vec<DagRun> {
        serde_json::from_value(field(
            include_str!("../tests/fixtures/v1/dag_runs_batch.json"),
            "dag_runs",
        ))
        .unwrap()
    }

    fn failed_ti() -> TaskInstance {
        serde_json::from_str(include_str!(
            "../tests/fixtures/v1/task_instance_failed.json"
        ))
        .unwrap()
    }

    fn details() -> DagDetails {
        serde_json::from_str(include_str!(
            "../tests/fixtures/v1/dag_details_manual_with_params.json"
        ))
        .unwrap()
    }

    fn fake(log: &str) -> FakeClient {
        let f = FakeClient::new();
        f.set_health(Ok(Health {
            scheduler_status: Some("healthy".into()),
        }));
        f.set_version(Ok(Version {
            version: "2.10.1".into(),
        }));
        f.set_list_dags(Ok(dags()));
        f.set_dag_details(Ok(details()));
        f.set_list_connections(Ok(vec![]));
        f.set_list_dag_runs_batch(Ok(runs()));
        f.set_list_dag_runs(Ok(Page {
            items: runs(),
            total_entries: 3,
        }));
        f.set_list_task_instances(Ok(vec![failed_ti()]));
        f.set_task_log_text(Ok(log.into()));
        f.set_task_log(Ok(LogChunk {
            content: log.into(),
            continuation_token: Some("tok".into()),
        }));
        f
    }

    fn plain() -> InstanceConfig {
        InstanceConfig {
            name: "demo".into(),
            kind: InstanceKind::Airflow {
                url: "http://127.0.0.1:18080".into(),
                username: "admin".into(),
                password: "hunter2-pass".into(),
            },
            production: false,
            read_only: true,
            source: None,
            login: None,
            tail_command: None,
        }
    }

    fn mwaa() -> InstanceConfig {
        InstanceConfig {
            kind: InstanceKind::Mwaa {
                environment: "env".into(),
                region: "eu-west-1".into(),
                aws_profile: None,
            },
            ..plain()
        }
    }

    fn mwaa_link() -> WebLink {
        WebLink::Mwaa(Ok(format!(
            "https://x.airflow.eu-west-1.on.aws/aws_mwaa/aws-console-sso?login=true#{FAKE_TOKEN}"
        )))
    }

    #[tokio::test]
    async fn without_a_failed_run_the_probe_says_it_read_no_log() {
        let mut out = String::new();
        log_section(&mut out, &FakeClient::new(), &[]).await;
        assert_eq!(
            out,
            "No run failed in the last 14 days, so the probe read no log.\n"
        );
    }

    #[tokio::test]
    async fn probe_report_has_every_section() {
        let f = fake("line one\nline two");
        let r = build_report(
            &plain(),
            &f,
            WebLink::Plain("http://127.0.0.1:18080".into()),
            false,
        )
        .await;
        for h in [
            "Login",
            "Connections",
            "Logs",
            "Page size",
            "Schedules",
            "Timezone",
            "Web UI link",
        ] {
            assert!(r.contains(&format!("## {h}\n")), "missing {h}:\n{r}");
        }
        assert!(r.contains("http://127.0.0.1:18080"));
        assert!(r.contains("Continuation token: yes"), "{r}");
        assert!(r.contains("line one"));
    }

    #[tokio::test]
    async fn report_never_holds_a_token_or_secret() {
        let log = format!(
            "plain line\nAuthorization: Bearer {FAKE_TOKEN}\nSet-Cookie: session={FAKE_TOKEN}\nPASSWORD=hunter2\nok"
        );
        let f = fake(&log);
        let r = build_report(&mwaa(), &f, mwaa_link(), false).await;
        assert!(!r.contains(FAKE_TOKEN), "{r}");
        assert!(!r.contains("hunter2"), "{r}");
        assert!(r.contains("<token>"), "{r}");
        assert!(r.contains("plain line"));
        for n in [39, 37, 16] {
            assert!(r.contains(&format!("<{n} chars hidden>")), "{r}");
        }
        assert!(!r.contains("Bearer"));
        assert!(!r.contains("Set-Cookie"));
    }

    #[tokio::test]
    async fn failure_text_never_holds_a_token() {
        let f = FakeClient::new();
        f.set_version(Err(ClientError::Network(format!("dns {FAKE_TOKEN}"))));
        let r = build_report(&mwaa(), &f, WebLink::Mwaa(Err("no link".into())), false).await;
        assert!(!r.contains(FAKE_TOKEN), "{r}");

        let f = fake("x");
        f.set_task_log_text(Err(ClientError::Http {
            status: 500,
            body: format!("boom {FAKE_TOKEN}"),
        }));
        f.set_task_log(Err(ClientError::Decode(format!("bad {FAKE_TOKEN}"))));
        f.set_list_connections(Err(ClientError::Http {
            status: 403,
            body: FAKE_TOKEN.into(),
        }));
        let r = build_report(&mwaa(), &f, WebLink::Mwaa(Err("no link".into())), false).await;
        assert!(r.contains("500"), "{r}");
        assert!(!r.contains(FAKE_TOKEN), "{r}");
    }

    #[test]
    fn link_without_a_hash_is_not_printed() {
        assert_eq!(
            hide_token("https://h/x?login=true#abc"),
            "https://h/x?login=true#<token>"
        );
        assert_eq!(hide_token("https://h/x?login=true"), "<token>");
    }

    #[tokio::test]
    async fn logs_section_shows_both_forms() {
        let f = fake("one\ntwo");
        f.set_task_log(Ok(LogChunk {
            content: "[('host', 'a\\nb')]".into(),
            continuation_token: None,
        }));
        let r = build_report(&plain(), &f, WebLink::Plain("u".into()), false).await;
        assert!(r.contains("Text form"), "{r}");
        assert!(r.contains("- Lines: 2"), "{r}");
        assert!(r.contains("Starts like a Python tuple list: yes"), "{r}");
        assert!(f.calls().iter().any(|c| c.starts_with("task_log_text")));
    }

    #[tokio::test]
    async fn show_token_prints_the_real_link() {
        let f = fake("x");
        let r = build_report(&mwaa(), &f, mwaa_link(), true).await;
        assert!(r.contains(FAKE_TOKEN));
    }

    #[tokio::test]
    async fn failed_login_keeps_every_heading_and_stops_calls() {
        let f = FakeClient::new();
        f.set_version(Err(ClientError::Login(LoginError::CredentialsExpired)));
        let r = build_report(&mwaa(), &f, WebLink::Mwaa(Err("expired".into())), false).await;
        assert!(r.contains("## Login\n"));
        assert!(r.contains("## Web UI link\n"));
        assert!(r.contains("expired"));
        assert_eq!(f.calls().len(), 1, "{:?}", f.calls());
    }

    #[tokio::test]
    async fn only_reads_and_bounded_calls() {
        let f = fake("x");
        build_report(&plain(), &f, WebLink::Plain("u".into()), false).await;
        for c in f.calls() {
            assert!(
                !c.starts_with("list_task_instances dag_ids=[] ") && !c.contains("run_ids=[]"),
                "{c}"
            );
        }
    }
}
