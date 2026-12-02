#![cfg(feature = "e2e")]
//! Runs the app against a fake Airflow whose one task runs, with a log that
//! says Airflow could not reach the worker for the live log, and then ends.

use std::path::{Path, PathBuf};
use std::time::Duration;

use airbud::dev::pty::Tui;
use serde_json::{Value, json};
use wiremock::matchers::{method, path, path_regex};
use wiremock::{Mock, MockServer, ResponseTemplate};

const BIN: &str = env!("CARGO_BIN_EXE_airbud");
const HEALTH: &str = include_str!("fixtures/v1/health.json");
const VERSION: &str = include_str!("fixtures/v1/version.json");
const WAIT: Duration = Duration::from_secs(10);
const RUN_ID: &str = "manual__2026-12-01T20:30:00+00:00";
const LIVE_LOG: &str = "ip-10-0-0-1.ec2.internal\n*** Could not read served logs: HTTPConnectionPool(host='ip-10-0-0-1.ec2.internal', port=8793): Max retries exceeded\n";
const ENDED_LOG: &str = "ip-10-0-0-1.ec2.internal\n*** Reading remote log from Cloudwatch log_group: airflow-Task\n[t] {x.py:1} INFO - Rows saved\n";
const HINT: &str = "Airflow cannot reach the live log.";

fn ok(body: Value) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(body)
}

async fn answer(server: &MockServer, verb: &str, route: &str, body: Value) {
    Mock::given(method(verb))
        .and(path(format!("/api/v1{route}")))
        .respond_with(ok(body))
        .mount(server)
        .await;
}

async fn answer_ti(server: &MockServer, tail: &str, response: ResponseTemplate) {
    Mock::given(method("GET"))
        .and(path_regex(format!("/taskInstances/query_api{tail}$")))
        .respond_with(response)
        .mount(server)
        .await;
}

/// One DAG with one run and one task in `state`, whose first try has `log`.
async fn mount(server: &MockServer, started: &str, state: &str, log: &str) {
    let dag = json!({
        "dag_id": "live_dag", "is_paused": false, "fileloc": "/x.py", "file_token": "t",
    });
    let run = json!({
        "dag_id": "live_dag", "dag_run_id": RUN_ID, "logical_date": started,
        "start_date": started, "state": state, "run_type": "manual",
    });
    let ti = json!({
        "dag_id": "live_dag", "dag_run_id": RUN_ID, "task_id": "query_api",
        "map_index": -1, "state": state, "try_number": 1, "start_date": started,
        "hostname": "ip-10-0-0-1.ec2.internal",
    });
    let runs = json!({"dag_runs": [run], "total_entries": 1});
    let tis = json!({"task_instances": [ti.clone()], "total_entries": 1});
    let tasks = json!({"tasks": [{"task_id": "query_api"}], "total_entries": 1});
    let dags = json!({"dags": [dag.clone()], "total_entries": 1});
    let health: Value = serde_json::from_str(HEALTH).unwrap();
    let version: Value = serde_json::from_str(VERSION).unwrap();
    let none = |key: &str| json!({key: [], "total_entries": 0});
    answer(server, "GET", "/health", health).await;
    answer(server, "GET", "/version", version).await;
    answer(server, "GET", "/dags", dags).await;
    answer(server, "GET", "/dags/live_dag/details", dag).await;
    answer(server, "GET", "/dags/live_dag/tasks", tasks).await;
    answer(server, "GET", "/dags/live_dag/dagRuns", runs.clone()).await;
    answer(server, "POST", "/dags/~/dagRuns/list", runs).await;
    let ti_batch = "/dags/~/dagRuns/~/taskInstances/list";
    answer(server, "POST", ti_batch, tis.clone()).await;
    answer(server, "GET", "/importErrors", none("import_errors")).await;
    answer(server, "GET", "/variables", none("variables")).await;
    answer(server, "GET", "/connections", none("connections")).await;
    answer(server, "GET", "/eventLogs", none("event_logs")).await;
    answer(server, "GET", "/dagWarnings", none("dag_warnings")).await;
    answer_ti(server, "", ok(ti)).await;
    answer_ti(server, "/tries", ok(tis)).await;
    let text = ResponseTemplate::new(200).set_body_string(log);
    answer_ti(server, "/logs/1", text).await;
}

fn test_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("airbud-e2e-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// The app against `server` as the one instance `fake`, with its own cache in
/// `dir`. `extra` is more YAML for the instance.
fn spawn(server: &MockServer, dir: &Path, extra: &str) -> Tui {
    let config = dir.join("fake.yaml");
    std::fs::write(
        &config,
        format!(
            "instances:\n  - name: fake\n    kind: airflow\n    url: {}\n    username: admin\n    password: admin\n{extra}",
            server.uri()
        ),
    )
    .unwrap();
    let cache = dir.join("cache");
    Tui::spawn(
        Path::new(BIN),
        &[
            "--config",
            &config.to_string_lossy(),
            "--cache-dir",
            &cache.to_string_lossy(),
        ],
        120,
        24,
        &[],
    )
    .unwrap()
}

/// From the DAG list to the running task's log.
fn open_log(tui: &mut Tui) {
    tui.wait_for("live_dag", WAIT).unwrap();
    tui.send("Enter").unwrap();
    tui.wait_for("query_api", WAIT).unwrap();
    tui.send("Down Down").unwrap();
    tui.wait_for("Try number", WAIT).unwrap();
    tui.send("L").unwrap();
    tui.wait_for("Could not read served logs", WAIT).unwrap();
}

#[test]
fn t_runs_tail_command_with_the_task_filled_in() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let server = runtime.block_on(MockServer::start());
    let started = (chrono::Utc::now() - chrono::Duration::minutes(1)).to_rfc3339();
    runtime.block_on(mount(&server, &started, "running", LIVE_LOG));
    let dir = test_dir("tail");
    let args = dir.join("args.txt");
    let extra = format!(
        "    tail_command: \"printf '%s\\\\n' {{log_path}} {{start}} {{hostname}} > {}\"\n",
        args.display()
    );
    let mut tui = spawn(&server, &dir, &extra);
    open_log(&mut tui);
    tui.wait_for(&format!("{HINT} Press t to tail it here."), WAIT)
        .unwrap();

    tui.send("t").unwrap();
    let deadline = std::time::Instant::now() + WAIT;
    while !args.exists() && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
    }
    std::thread::sleep(Duration::from_millis(100));
    let written = std::fs::read_to_string(&args).unwrap_or_default();
    let start = chrono::DateTime::parse_from_rfc3339(&started)
        .unwrap()
        .with_timezone(&chrono::Utc)
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    assert_eq!(
        written.lines().collect::<Vec<_>>(),
        vec![
            "dag_id=live_dag/run_id=manual__2026-12-01T20:30:00+00:00/task_id=query_api/attempt=1.log",
            start.as_str(),
            "ip-10-0-0-1.ec2.internal",
        ]
    );
    tui.wait_for(&format!("{HINT} Press t to tail it here."), WAIT)
        .unwrap();
    drop(tui);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_live_log_out_of_reach_says_follow_loads_it_and_follow_does() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let server = runtime.block_on(MockServer::start());
    let started = (chrono::Utc::now() - chrono::Duration::minutes(1)).to_rfc3339();
    runtime.block_on(mount(&server, &started, "running", LIVE_LOG));
    let dir = test_dir("live-log");
    let mut tui = spawn(&server, &dir, "");
    open_log(&mut tui);
    tui.wait_for(
        &format!("{HINT} Press f and it loads when the task ends."),
        WAIT,
    )
    .unwrap();

    tui.send("f").unwrap();
    tui.wait_for(&format!("{HINT} It loads when the task ends."), WAIT)
        .unwrap();

    runtime.block_on(server.reset());
    runtime.block_on(mount(&server, &started, "success", ENDED_LOG));
    tui.wait_for("Reading remote log from Cloudwatch", WAIT)
        .unwrap();
    tui.wait_for("Stopped following.", WAIT).unwrap();
    assert!(!tui.screen().contains(HINT), "{}", tui.screen());
    drop(tui);
    let _ = std::fs::remove_dir_all(&dir);
}
