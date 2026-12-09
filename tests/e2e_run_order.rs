#![cfg(feature = "e2e")]
//! Runs the app against a fake Airflow with one monthly DAG. Its newest run is
//! scheduled and failed. It ran after twelve manual runs, but its logical date
//! is a month earlier than theirs.

use std::cmp::Reverse;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use airbud::dev::pty::Tui;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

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

/// Answers a DAG's run list as Airflow does: below `execution_date_lte`, in
/// the `order_by` order, cut to `offset` and `limit`. `-id` is the order the
/// runs were made in, which here is their start order.
struct RunList;

impl Respond for RunList {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let query: HashMap<String, String> = request.url.query_pairs().into_owned().collect();
        let at = |run: &Value, key: &str| -> DateTime<Utc> {
            run[key].as_str().unwrap().parse().unwrap()
        };
        let mut runs = runs();
        if let Some(lte) = query.get("execution_date_lte") {
            let lte: DateTime<Utc> = lte.parse().unwrap();
            runs.retain(|r| at(r, "logical_date") <= lte);
        }
        match query.get("order_by").map(String::as_str) {
            Some("-execution_date") => runs.sort_by_key(|r| Reverse(at(r, "logical_date"))),
            Some("execution_date") => runs.sort_by_key(|r| at(r, "logical_date")),
            Some("-id") => runs.sort_by_key(|r| Reverse(at(r, "start_date"))),
            _ => return ResponseTemplate::new(400),
        }
        let number =
            |key: &str, default: usize| query.get(key).map_or(default, |v| v.parse().unwrap());
        let page: Vec<Value> = runs
            .into_iter()
            .skip(number("offset", 0))
            .take(number("limit", 100))
            .collect();
        ResponseTemplate::new(200).set_body_json(json!({"dag_runs": page, "total_entries": 14}))
    }
}

async fn mount(server: &MockServer) {
    let dag = json!({
        "dag_id": DAG, "is_paused": false, "fileloc": "/m.py", "file_token": "t",
    });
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
    Mock::given(method("GET"))
        .and(path(format!("/api/v1/dags/{DAG}/dagRuns")))
        .respond_with(RunList)
        .mount(server)
        .await;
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

/// The app against `server`, `cols` wide, with a clipboard command that
/// writes the copy to `dir/paste.md`.
fn spawn(server: &MockServer, dir: &Path, cols: u16) -> Tui {
    let config = dir.join("fake.yaml");
    std::fs::write(
        &config,
        format!(
            "show_splash: never\ninstances:\n  - name: fake\n    kind: airflow\n    url: {}\n    username: admin\n    password: admin\nclipboard_command: \"sh -c 'cat > {}'\"\n",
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
        cols,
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

/// From the DAG list to the DAG's grid, and its newest column's label.
fn open_grid(tui: &mut Tui) -> String {
    tui.send("Enter").unwrap();
    tui.wait_for_grid_runs(WAIT).unwrap();
    let deadline = std::time::Instant::now() + WAIT;
    loop {
        if let Some(label) = newest_column(&tui.screen()) {
            return label;
        }
        assert!(std::time::Instant::now() < deadline, "{}", tui.screen());
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn a_scheduled_run_after_manual_ones_is_the_newest_run() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let server = runtime.block_on(MockServer::start());
    runtime.block_on(mount(&server));
    let dir = test_dir("run-order");
    let mut tui = spawn(&server, &dir, 120);

    // The DAG list keeps 10 runs a DAG. The failed run must be one of them
    tui.wait_for("1 failing", WAIT).unwrap();

    assert_eq!(open_grid(&mut tui), "12-02", "{}", tui.screen());
    drop(tui);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_narrow_grid_has_the_scheduled_run_as_its_newest_column() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let server = runtime.block_on(MockServer::start());
    runtime.block_on(mount(&server));
    let dir = test_dir("run-order-narrow");
    // Too narrow for the grid to ask for 13 runs: the newest 11 by logical
    // date are all manual
    let mut tui = spawn(&server, &dir, 60);
    tui.wait_for("1 failing", WAIT).unwrap();

    assert_eq!(open_grid(&mut tui), "12-02", "{}", tui.screen());
    drop(tui);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn scrolling_a_narrow_grid_back_loads_every_run() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let server = runtime.block_on(MockServer::start());
    runtime.block_on(mount(&server));
    let dir = test_dir("run-order-scroll");
    let mut tui = spawn(&server, &dir, 60);
    tui.wait_for("1 failing", WAIT).unwrap();
    open_grid(&mut tui);

    // Each step left past the oldest loaded run asks for an older page
    tui.send("Down").unwrap();
    for _ in 0..30 {
        tui.send("Left").unwrap();
        std::thread::sleep(Duration::from_millis(100));
    }
    tui.send("Up").unwrap();
    let shown = |screen: &str| {
        screen
            .lines()
            .find(|l| l.contains("Runs shown"))
            .and_then(|l| l.trim_end_matches(['│', ' ']).split_whitespace().last())
            .map(str::to_string)
    };
    let deadline = std::time::Instant::now() + WAIT;
    while shown(&tui.screen()).as_deref() != Some("14") {
        assert!(std::time::Instant::now() < deadline, "{}", tui.screen());
        std::thread::sleep(Duration::from_millis(100));
    }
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
    let mut tui = spawn(&server, &dir, 120);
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
    assert_eq!(rows.len(), 3, "{text}");
    assert!(rows[0].starts_with("| 12-02 10:00 | failed |"), "{text}");
    assert!(
        rows[1].starts_with("| 11-29 14:00 → 11-18 14:00 manual | success ×12 |"),
        "{text}"
    );
    assert!(rows[2].starts_with("| 11-02 10:00 | success |"), "{text}");
    drop(tui);
    let _ = std::fs::remove_dir_all(&dir);
}
