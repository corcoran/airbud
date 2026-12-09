#![cfg(feature = "e2e")]
//! Runs the app against a fake Airflow that is slow to answer one request,
//! or fails one.

use std::path::{Path, PathBuf};
use std::time::Duration;

use airbud::dev::pty::Tui;
use serde_json::{Value, json};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

const BIN: &str = env!("CARGO_BIN_EXE_airbud");
const HEALTH: &str = include_str!("fixtures/v1/health.json");
const VERSION: &str = include_str!("fixtures/v1/version.json");
const RUNS_BATCH: &str = "/api/v1/dags/~/dagRuns/list";

/// The Today load of DAGs that are not band DAGs: a start bound and nothing
/// else. Week loads also set `start_date_lte` or `states`, and the 24 h
/// failures batch sets `states`.
fn is_today_load(request: &Request) -> bool {
    request.body_json::<Value>().is_ok_and(|b| {
        b.get("start_date_gte").is_some()
            && b.get("start_date_lte").is_none()
            && b.get("states").is_none()
    })
}

fn ok(body: Value) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(body)
}

async fn get(server: &MockServer, route: &str, body: Value) {
    Mock::given(method("GET"))
        .and(path(format!("/api/v1{route}")))
        .respond_with(ok(body))
        .mount(server)
        .await;
}

/// One DAG with no schedule. Every load but the runs batch and the import
/// errors answers at once with nothing in it.
async fn one_dag_airflow() -> MockServer {
    airflow_with(json!({
        "dag_id": "slow_dag", "is_paused": false, "fileloc": "/x.py", "file_token": "t",
    }))
    .await
}

/// `dag` as the only DAG. Every load but the runs batch and the import
/// errors answers at once with nothing in it.
async fn airflow_with(dag: Value) -> MockServer {
    let server = MockServer::start().await;
    let no_runs = json!({"dag_runs": [], "total_entries": 0});
    let runs_path = format!("/dags/{}/dagRuns", dag["dag_id"].as_str().unwrap());
    get(&server, "/health", serde_json::from_str(HEALTH).unwrap()).await;
    get(&server, "/version", serde_json::from_str(VERSION).unwrap()).await;
    get(&server, "/dags", json!({"dags": [dag], "total_entries": 1})).await;
    let none = |key: &str| json!({key: [], "total_entries": 0});
    get(&server, "/variables", none("variables")).await;
    get(&server, "/connections", none("connections")).await;
    get(&server, &runs_path, no_runs).await;
    server
}

/// A DAG that runs every 5 minutes: a band at 15 minutes per cell, but not
/// at 5. A runs batch with no `states`, which asks for all of its runs,
/// takes `delay`.
async fn slow_full_runs_airflow(delay: Duration) -> MockServer {
    let server = airflow_with(json!({
        "dag_id": "every5", "is_paused": false, "fileloc": "/x.py", "file_token": "t",
        "schedule_interval": {"__type": "TimeDelta", "days": 0, "seconds": 300, "microseconds": 0},
    }))
    .await;
    let no_runs = json!({"dag_runs": [], "total_entries": 0});
    get(
        &server,
        "/importErrors",
        json!({"import_errors": [], "total_entries": 0}),
    )
    .await;
    Mock::given(method("POST"))
        .and(path(RUNS_BATCH))
        .and(|r: &Request| {
            r.body_json::<Value>()
                .is_ok_and(|b| b.get("states").is_none())
        })
        .respond_with(ok(no_runs.clone()).set_delay(delay))
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path(RUNS_BATCH))
        .respond_with(ok(no_runs))
        .mount(&server)
        .await;
    server
}

/// A Today load that takes 20 s.
async fn slow_today_airflow() -> MockServer {
    let server = one_dag_airflow().await;
    let no_runs = json!({"dag_runs": [], "total_entries": 0});
    get(
        &server,
        "/importErrors",
        json!({"import_errors": [], "total_entries": 0}),
    )
    .await;
    Mock::given(method("POST"))
        .and(path(RUNS_BATCH))
        .and(is_today_load)
        .respond_with(ok(no_runs.clone()).set_delay(Duration::from_secs(20)))
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path(RUNS_BATCH))
        .respond_with(ok(no_runs))
        .mount(&server)
        .await;
    server
}

/// An import errors load that fails with HTTP 500 on every refresh.
async fn failing_import_errors_airflow() -> MockServer {
    let server = one_dag_airflow().await;
    Mock::given(method("GET"))
        .and(path("/api/v1/importErrors"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path(RUNS_BATCH))
        .respond_with(ok(json!({"dag_runs": [], "total_entries": 0})))
        .mount(&server)
        .await;
    server
}

/// An import errors load that fails with HTTP 500 once. Everything else
/// answers.
async fn import_errors_fail_once_airflow() -> MockServer {
    let server = answering_airflow().await;
    Mock::given(method("GET"))
        .and(path("/api/v1/importErrors"))
        .respond_with(ResponseTemplate::new(500))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    server
}

/// `slow_dag` with one task and no runs. Every load of the DAG list and of
/// the DAG's details screen answers.
async fn answering_airflow() -> MockServer {
    let server = one_dag_airflow().await;
    let dag = json!({
        "dag_id": "slow_dag", "is_paused": false, "fileloc": "/x.py", "file_token": "t",
    });
    let none = |key: &str| json!({key: [], "total_entries": 0});
    get(&server, "/dags/slow_dag/details", dag).await;
    let tasks = json!({"tasks": [{"task_id": "only_task"}], "total_entries": 1});
    get(&server, "/dags/slow_dag/tasks", tasks).await;
    get(&server, "/importErrors", none("import_errors")).await;
    get(&server, "/dagWarnings", none("dag_warnings")).await;
    get(&server, "/eventLogs", none("event_logs")).await;
    Mock::given(method("POST"))
        .and(path(RUNS_BATCH))
        .respond_with(ok(none("dag_runs")))
        .mount(&server)
        .await;
    server
}

/// From now on, `slow_dag`'s own runs load fails with HTTP 500, `times`
/// times or for good.
async fn fail_runs(server: &MockServer, times: Option<u64>) {
    let mock = Mock::given(method("GET"))
        .and(path("/api/v1/dags/slow_dag/dagRuns"))
        .respond_with(ResponseTemplate::new(500))
        .with_priority(1);
    match times {
        Some(n) => mock.up_to_n_times(n).mount(server).await,
        None => mock.mount(server).await,
    }
}

fn runs_loads(runtime: &tokio::runtime::Runtime, server: &MockServer) -> usize {
    runtime
        .block_on(server.received_requests())
        .unwrap_or_default()
        .iter()
        .filter(|r| r.url.path() == "/api/v1/dags/slow_dag/dagRuns")
        .count()
}

/// A pause that takes 20 s to answer.
async fn slow_pause_airflow() -> MockServer {
    let server = one_dag_airflow().await;
    get(
        &server,
        "/importErrors",
        json!({"import_errors": [], "total_entries": 0}),
    )
    .await;
    Mock::given(method("POST"))
        .and(path(RUNS_BATCH))
        .respond_with(ok(json!({"dag_runs": [], "total_entries": 0})))
        .mount(&server)
        .await;
    let paused = json!({
        "dag_id": "slow_dag", "is_paused": true, "fileloc": "/x.py", "file_token": "t",
    });
    Mock::given(method("PATCH"))
        .and(path("/api/v1/dags/slow_dag"))
        .respond_with(ok(paused).set_delay(Duration::from_secs(20)))
        .mount(&server)
        .await;
    server
}

/// The app against `server` as the one instance `fake`, with its own cache.
fn spawn(server: &MockServer, name: &str, cols: u16, rows: u16) -> (Tui, PathBuf) {
    spawn_with(server, name, cols, rows, "")
}

/// `spawn` with `extra` appended to the config.
fn spawn_with(
    server: &MockServer,
    name: &str,
    cols: u16,
    rows: u16,
    extra: &str,
) -> (Tui, PathBuf) {
    let dir = std::env::temp_dir().join(format!("airbud-e2e-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let config = dir.join("fake.yaml");
    std::fs::write(
        &config,
        format!(
            "show_splash: never\ninstances:\n  - name: fake\n    kind: airflow\n    url: {}\n    username: admin\n    password: admin\n{extra}",
            server.uri()
        ),
    )
    .unwrap();
    let cache = dir.join("cache");
    let tui = Tui::spawn(
        Path::new(BIN),
        &[
            "--config",
            &config.to_string_lossy(),
            "--cache-dir",
            &cache.to_string_lossy(),
        ],
        cols,
        rows,
        &[],
    )
    .unwrap();
    (tui, dir)
}

/// Waits until the fake has received a Today load.
fn wait_for_today_load(runtime: &tokio::runtime::Runtime, server: &MockServer) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while std::time::Instant::now() < deadline {
        let received = runtime.block_on(server.received_requests());
        if received.unwrap_or_default().iter().any(is_today_load) {
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("no Today load reached the fake Airflow");
}

/// The first DAG list prefetches Today in the background. `2` asks for the
/// same load while that prefetch is still running, so it joins it.
#[test]
fn a_slow_today_load_says_still_waiting() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let server = runtime.block_on(slow_today_airflow());
    let (mut tui, dir) = spawn(&server, "slow", 100, 24);
    tui.wait_for("slow_dag", Duration::from_secs(5)).unwrap();
    wait_for_today_load(&runtime, &server);
    tui.send("2").unwrap();
    tui.wait_for(
        "Still waiting on Airflow for Today",
        Duration::from_secs(14),
    )
    .unwrap();
    drop(tui);
    let _ = std::fs::remove_dir_all(&dir);
}

/// After `+`, the DAG's full runs take 20 s. Until they come, the row is
/// still drawn as a band, not as a row with no runs.
#[test]
fn a_dag_zoomed_out_of_its_band_stays_a_band_until_its_runs_arrive() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let server = runtime.block_on(slow_full_runs_airflow(Duration::from_secs(20)));
    let (mut tui, dir) = spawn(&server, "band-wait", 140, 24);
    tui.wait_for("every5", Duration::from_secs(5)).unwrap();
    tui.send("2").unwrap();
    tui.wait_for("15 min per cell", Duration::from_secs(5))
        .unwrap();
    tui.send("+").unwrap();
    tui.wait_for("5 min per cell", Duration::from_secs(5))
        .unwrap();
    // An hour back, so the window holds past cells at any time of day
    tui.send("Left").unwrap();
    tui.wait_for("23:00 →", Duration::from_secs(5)).unwrap();
    let screen = tui.screen();
    let row = screen
        .lines()
        .find(|l| l.contains("every5"))
        .expect("the every5 row");
    assert!(row.contains('▒'), "{screen}");
    tui.wait_for("Loading runs…", Duration::from_secs(5))
        .unwrap();
    drop(tui);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn the_loading_toast_goes_once_the_runs_arrive() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let server = runtime.block_on(slow_full_runs_airflow(Duration::from_secs(3)));
    let (mut tui, dir) = spawn(&server, "loading-toast", 140, 24);
    tui.wait_for("every5", Duration::from_secs(5)).unwrap();
    tui.send("2").unwrap();
    tui.wait_for("15 min per cell", Duration::from_secs(5))
        .unwrap();
    tui.send("+").unwrap();
    tui.wait_for("Loading runs…", Duration::from_secs(5))
        .unwrap();
    tui.wait_gone("Loading runs…", Duration::from_secs(10))
        .unwrap();
    drop(tui);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn quitting_while_a_pause_is_going_warns_first() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let server = runtime.block_on(slow_pause_airflow());
    let (mut tui, dir) = spawn(&server, "quit-writing", 120, 24);
    tui.wait_for("slow_dag", Duration::from_secs(5)).unwrap();
    tui.send("p").unwrap();
    tui.wait_for("Pause on fake", Duration::from_secs(5))
        .unwrap();
    tui.send("y").unwrap();
    tui.wait_for("Sending…", Duration::from_secs(5)).unwrap();
    tui.send("Esc").unwrap();
    tui.wait_gone("Sending…", Duration::from_secs(5)).unwrap();
    tui.send("q").unwrap();
    tui.wait_for("A change to fake is still going.", Duration::from_secs(5))
        .unwrap();
    tui.wait_for("Press q again to quit anyway.", Duration::from_secs(5))
        .unwrap();
    assert!(tui.wait_exit(Duration::from_millis(2000)).is_err());
    assert!(
        tui.screen().contains("Press q again to quit anyway."),
        "{}",
        tui.screen()
    );
    tui.send("q").unwrap();
    assert_eq!(tui.wait_exit(Duration::from_secs(2)).unwrap(), 0);
    drop(tui);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn the_error_count_shows_at_80_columns_for_a_loaded_instance() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let server = runtime.block_on(failing_import_errors_airflow());
    let (mut tui, dir) = spawn(&server, "count-80", 80, 24);
    tui.wait_for("slow_dag", Duration::from_secs(5)).unwrap();
    tui.wait_for("1 error", Duration::from_secs(5)).unwrap();
    let screen = tui.screen();
    assert!(
        screen
            .lines()
            .nth(1)
            .unwrap()
            .contains("fake   1 error   UTC"),
        "{screen}"
    );
    drop(tui);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn an_import_errors_load_that_fails_once_raises_no_toast() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let server = runtime.block_on(import_errors_fail_once_airflow());
    let (mut tui, dir) = spawn_with(&server, "fail-once", 100, 24, "refresh_seconds: 1\n");
    tui.wait_for("slow_dag", Duration::from_secs(5)).unwrap();
    tui.wait_for("1 error", Duration::from_secs(5)).unwrap();
    tui.wait_gone("1 error", Duration::from_secs(5)).unwrap();
    let screen = tui.screen();
    assert!(
        !screen.lines().nth(1).unwrap().contains(" error"),
        "{screen}"
    );
    assert!(
        tui.wait_for("query failed", Duration::from_secs(4))
            .is_err(),
        "{}",
        tui.screen()
    );
    let asked = runtime
        .block_on(server.received_requests())
        .unwrap_or_default()
        .iter()
        .filter(|r| r.url.path() == "/api/v1/importErrors")
        .count();
    assert!(asked >= 3, "import errors asked {asked} times");
    drop(tui);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn an_import_errors_load_that_keeps_failing_toasts() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let server = runtime.block_on(failing_import_errors_airflow());
    let (mut tui, dir) = spawn_with(&server, "fail-again", 100, 24, "refresh_seconds: 1\n");
    tui.wait_for("slow_dag", Duration::from_secs(5)).unwrap();
    tui.wait_for(
        "DAG file parse errors query failed: Airflow returned an error (HTTP 500).",
        Duration::from_secs(6),
    )
    .unwrap();
    let screen = tui.screen();
    assert!(
        screen.lines().nth(1).unwrap().contains(" error"),
        "{screen}"
    );
    drop(tui);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_details_runs_reload_that_fails_once_raises_no_toast() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let server = runtime.block_on(answering_airflow());
    let (mut tui, dir) = spawn_with(&server, "runs-once", 100, 24, "refresh_seconds: 1\n");
    tui.wait_for("slow_dag", Duration::from_secs(5)).unwrap();
    tui.send("Enter").unwrap();
    tui.wait_for("only_task", Duration::from_secs(5)).unwrap();
    runtime.block_on(fail_runs(&server, Some(1)));
    let before = runs_loads(&runtime, &server);
    tui.wait_for("1 error", Duration::from_secs(5)).unwrap();
    tui.wait_gone("1 error", Duration::from_secs(5)).unwrap();
    let screen = tui.screen();
    assert!(
        !screen.lines().nth(1).unwrap().contains(" error"),
        "{screen}"
    );
    assert!(
        tui.wait_for("query failed", Duration::from_secs(4))
            .is_err(),
        "{}",
        tui.screen()
    );
    let after = runs_loads(&runtime, &server);
    assert!(
        after >= before + 3,
        "runs loaded {before} then {after} times"
    );
    drop(tui);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_details_runs_reload_that_keeps_failing_toasts() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let server = runtime.block_on(answering_airflow());
    let (mut tui, dir) = spawn_with(&server, "runs-again", 100, 24, "refresh_seconds: 1\n");
    tui.wait_for("slow_dag", Duration::from_secs(5)).unwrap();
    tui.send("Enter").unwrap();
    tui.wait_for("only_task", Duration::from_secs(5)).unwrap();
    runtime.block_on(fail_runs(&server, None));
    tui.wait_for(
        "slow_dag runs query failed: Airflow returned an error (HTTP 500).",
        Duration::from_secs(6),
    )
    .unwrap();
    let screen = tui.screen();
    assert!(
        screen.lines().nth(1).unwrap().contains("1 error"),
        "{screen}"
    );
    drop(tui);
    let _ = std::fs::remove_dir_all(&dir);
}
