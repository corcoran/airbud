#![cfg(feature = "e2e")]
//! Runs the app against a fake Airflow with one monthly DAG. Its newest run is
//! scheduled and failed. It ran after twelve manual runs, but its logical date
//! is a month earlier than theirs.

use std::path::{Path, PathBuf};
use std::time::Duration;

use airbud::dev::pty::Tui;
use serde_json::{Value, json};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const BIN: &str = env!("CARGO_BIN_EXE_airbud");
const HEALTH: &str = include_str!("fixtures/v1/health.json");
const VERSION: &str = include_str!("fixtures/v1/version.json");
const WAIT: Duration = Duration::from_secs(10);
const DAG: &str = "monthly_concat";

async fn answer(server: &MockServer, verb: &str, route: &str, body: Value) {
    Mock::given(method(verb))
        .and(path(format!("/api/v1{route}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(body))
        .mount(server)
        .await;
}

fn run(run_type: &str, state: &str, logical: &str, interval_end: &str, start: &str) -> Value {
    json!({
        "dag_id": DAG, "dag_run_id": format!("{run_type}__{logical}"), "run_type": run_type,
        "state": state, "logical_date": logical, "data_interval_end": interval_end,
        "start_date": start, "end_date": start,
    })
}

/// In Airflow's order, newest logical date first. A manual run gets the last
/// finished interval, so its interval ends before it was triggered.
fn runs() -> Vec<Value> {
    let mut runs: Vec<Value> = (18..=29)
        .rev()
        .map(|day| {
            let at = format!("2026-11-{day}T14:00:00+00:00");
            run("manual", "success", &at, "2026-11-02T10:00:00+00:00", &at)
        })
        .collect();
    runs.push(run(
        "scheduled",
        "failed",
        "2026-11-02T10:00:00+00:00",
        "2026-12-02T10:00:00+00:00",
        "2026-12-02T10:00:05+00:00",
    ));
    runs.push(run(
        "scheduled",
        "success",
        "2026-10-02T10:00:00+00:00",
        "2026-11-02T10:00:00+00:00",
        "2026-11-02T10:00:05+00:00",
    ));
    runs
}

async fn mount(server: &MockServer) {
    let dag = json!({
        "dag_id": DAG, "is_paused": false, "fileloc": "/m.py", "file_token": "t",
    });
    let runs = json!({"dag_runs": runs(), "total_entries": 14});
    let tasks = json!({"tasks": [{"task_id": "concat_month"}], "total_entries": 1});
    let none = |key: &str| json!({key: [], "total_entries": 0});
    let health: Value = serde_json::from_str(HEALTH).unwrap();
    let version: Value = serde_json::from_str(VERSION).unwrap();
    answer(server, "GET", "/health", health).await;
    answer(server, "GET", "/version", version).await;
    answer(
        server,
        "GET",
        "/dags",
        json!({"dags": [dag], "total_entries": 1}),
    )
    .await;
    answer(server, "GET", &format!("/dags/{DAG}/details"), dag).await;
    answer(server, "GET", &format!("/dags/{DAG}/tasks"), tasks).await;
    answer(server, "GET", &format!("/dags/{DAG}/dagRuns"), runs).await;
    answer(server, "POST", "/dags/~/dagRuns/list", none("dag_runs")).await;
    let ti_batch = "/dags/~/dagRuns/~/taskInstances/list";
    answer(server, "POST", ti_batch, none("task_instances")).await;
    answer(server, "GET", "/importErrors", none("import_errors")).await;
    answer(server, "GET", "/variables", none("variables")).await;
    answer(server, "GET", "/connections", none("connections")).await;
    answer(server, "GET", "/eventLogs", none("event_logs")).await;
    answer(server, "GET", "/dagWarnings", none("dag_warnings")).await;
}

fn test_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("airbud-e2e-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// The app against `server`, with a clipboard command that writes the copy
/// to `dir/paste.md`.
fn spawn(server: &MockServer, dir: &Path) -> Tui {
    let config = dir.join("fake.yaml");
    std::fs::write(
        &config,
        format!(
            "instances:\n  - name: fake\n    kind: airflow\n    url: {}\n    username: admin\n    password: admin\nclipboard_command: \"sh -c 'cat > {}'\"\n",
            server.uri(),
            dir.join("paste.md").display()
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
        30,
        &[],
    )
    .unwrap()
}

/// The right-most label of the grid's dates row, which sits above the
/// chart's `duration` row.
fn newest_column(screen: &str) -> Option<String> {
    let lines: Vec<&str> = screen.lines().collect();
    let bars = lines.iter().position(|l| l.contains("duration"))?;
    let label = lines[bars.checked_sub(1)?]
        .trim_end_matches(['│', ' '])
        .split_whitespace()
        .last()?;
    Some(label.to_string())
}

#[test]
fn a_scheduled_run_after_manual_ones_is_the_newest_run() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let server = runtime.block_on(MockServer::start());
    runtime.block_on(mount(&server));
    let dir = test_dir("run-order");
    let mut tui = spawn(&server, &dir);

    // The DAG list keeps 10 runs a DAG. The failed run must be one of them
    tui.wait_for("1 failing", WAIT).unwrap();

    tui.send("Enter").unwrap();
    tui.wait_for_grid_runs(WAIT).unwrap();
    let deadline = std::time::Instant::now() + WAIT;
    while newest_column(&tui.screen()).is_none() {
        assert!(std::time::Instant::now() < deadline, "{}", tui.screen());
        std::thread::sleep(Duration::from_millis(100));
    }
    let screen = tui.screen();
    assert_eq!(newest_column(&screen).as_deref(), Some("12-02"), "{screen}");
    drop(tui);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The copy, once the clipboard command has written it.
fn pasted(paste: &Path) -> String {
    for _ in 0..100 {
        if let Ok(text) = std::fs::read_to_string(paste)
            && !text.is_empty()
        {
            std::thread::sleep(Duration::from_millis(300));
            return std::fs::read_to_string(paste).unwrap();
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("nothing was pasted into {}", paste.display());
}

#[test]
fn the_copy_for_an_llm_lists_runs_by_when_they_ran() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let server = runtime.block_on(MockServer::start());
    runtime.block_on(mount(&server));
    let dir = test_dir("run-order-copy");
    let mut tui = spawn(&server, &dir);
    tui.wait_for("1 failing", WAIT).unwrap();
    tui.send("Y").unwrap();
    tui.wait_for("Copied", WAIT).unwrap();

    let text = pasted(&dir.join("paste.md"));
    let rows: Vec<&str> = text
        .lines()
        .skip_while(|l| !l.starts_with("|---"))
        .skip(1)
        .take_while(|l| l.starts_with('|'))
        .collect();
    assert_eq!(rows.len(), 2, "{text}");
    assert!(rows[0].starts_with("| 12-02 10:00 | failed |"), "{text}");
    assert!(
        rows[1].starts_with("| 11-29 14:00 → 11-02 10:00 | success ×13 |"),
        "{text}"
    );
    drop(tui);
    let _ = std::fs::remove_dir_all(&dir);
}
