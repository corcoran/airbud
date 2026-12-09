#![cfg(feature = "e2e")]
//! Runs the app against a fake Airflow with one DAG that has docs and list and
//! S3 path params.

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
const DAG: &str = "list_params";

async fn answer(server: &MockServer, verb: &str, route: &str, body: Value) {
    Mock::given(method(verb))
        .and(path(format!("/api/v1{route}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(body))
        .mount(server)
        .await;
}

async fn mount(server: &MockServer) {
    let dag = json!({
        "dag_id": DAG, "is_paused": false, "fileloc": "/l.py", "file_token": "t",
    });
    let param = |value: Value, items: &str, description: &str| {
        json!({
            "__class": "airflow.models.param.Param",
            "value": value,
            "description": description,
            "schema": {"type": ["null", "array"], "items": {"type": items}},
        })
    };
    let mut details = dag.clone();
    details["doc_md"] = json!(
        "# Load forecast\n\nScores **forecasts** against actual load.\n\n- gold data\n- run `score.py`\n"
    );
    details["params"] = json!({
        "horizons": param(Value::Null, "integer", "Forecast horizons to score, in hours."),
        "isos": param(json!(["PJM"]), "string", "ISO codes to score."),
        "predictions_uri": {
            "__class": "airflow.models.param.Param",
            "value": null,
            "description": "S3 URI of the forecast predictions.",
            "schema": {"type": ["null", "string"], "pattern": "^s3://.+"},
        },
    });
    let none = |key: &str| json!({key: [], "total_entries": 0});
    answer(
        server,
        "GET",
        "/health",
        serde_json::from_str(HEALTH).unwrap(),
    )
    .await;
    answer(
        server,
        "GET",
        "/version",
        serde_json::from_str(VERSION).unwrap(),
    )
    .await;
    answer(
        server,
        "GET",
        "/dags",
        json!({"dags": [dag], "total_entries": 1}),
    )
    .await;
    answer(server, "GET", &format!("/dags/{DAG}/details"), details).await;
    answer(
        server,
        "GET",
        &format!("/dags/{DAG}/tasks"),
        json!({"tasks": [{"task_id": "score"}], "total_entries": 1}),
    )
    .await;
    answer(
        server,
        "GET",
        &format!("/dags/{DAG}/dagRuns"),
        none("dag_runs"),
    )
    .await;
    answer(
        server,
        "POST",
        &format!("/dags/{DAG}/dagRuns"),
        json!({
            "dag_id": DAG, "dag_run_id": "manual__1", "run_type": "manual",
            "state": "queued", "logical_date": "2026-12-05T00:00:00+00:00",
        }),
    )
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

fn spawn(server: &MockServer, dir: &Path) -> Tui {
    spawn_rows(server, dir, 30)
}

fn spawn_rows(server: &MockServer, dir: &Path, rows: u16) -> Tui {
    let config = dir.join("fake.yaml");
    std::fs::write(
        &config,
        format!(
            "show_splash: never\ninstances:\n  - name: fake\n    kind: airflow\n    url: {}\n    username: admin\n    password: admin\n",
            server.uri(),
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
        140,
        rows,
        &[],
    )
    .unwrap()
}

#[test]
fn typed_lists_are_sent_as_arrays_of_their_item_type() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let server = runtime.block_on(MockServer::start());
    runtime.block_on(mount(&server));
    let dir = test_dir("trigger-list");
    let mut tui = spawn(&server, &dir);
    tui.wait_for(DAG, WAIT).unwrap();
    tui.send("t").unwrap();
    tui.wait_for("integer list (comma-separated)", WAIT)
        .unwrap();
    tui.wait_for("default: PJM", WAIT).unwrap();
    tui.paste("1, 24").unwrap();
    tui.send("Down").unwrap();
    tui.paste(", MISO").unwrap();
    tui.wait_for("PJM, MISO_", WAIT).unwrap();
    tui.send("Enter").unwrap();
    tui.wait_for("Triggered list_params", WAIT).unwrap();

    let sent: Vec<Value> = runtime
        .block_on(server.received_requests())
        .unwrap()
        .into_iter()
        .filter(|r| r.method.as_str() == "POST" && r.url.path().ends_with("/list_params/dagRuns"))
        .map(|r| serde_json::from_slice(&r.body).unwrap())
        .collect();
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(
        sent[0]["conf"],
        json!({"horizons": [1, 24], "isos": ["PJM", "MISO"], "predictions_uri": null})
    );
    drop(tui);
    let _ = std::fs::remove_dir_all(dir);
}

const LONG_URI: &str =
    "s3://forecast-bucket-staging/predictions/building_load/v2/run=2026-12-05/part-00000.parquet";

/// The column where `text` starts on the screen's first row that holds it.
fn column_of(tui: &Tui, text: &str) -> usize {
    let screen = tui.screen();
    let line = screen
        .lines()
        .find(|l| l.contains(text))
        .unwrap_or_else(|| panic!("{text:?} missing:\n{screen}"));
    line[..line.find(text).unwrap()].chars().count()
}

#[test]
fn a_long_s3_path_scrolls_in_its_field_and_is_sent_whole() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let server = runtime.block_on(MockServer::start());
    runtime.block_on(mount(&server));
    let dir = test_dir("trigger-long-uri");
    let mut tui = spawn(&server, &dir);
    tui.wait_for(DAG, WAIT).unwrap();
    tui.send("t").unwrap();
    tui.wait_for("default: PJM", WAIT).unwrap();
    let hint = column_of(&tui, "integer list (comma-separated)");
    let description = column_of(&tui, "S3 URI of the forecast predictions.");
    tui.send("Down Down").unwrap();
    tui.paste(LONG_URI).unwrap();
    tui.wait_for("part-00000.parquet_", WAIT).unwrap();
    assert!(tui.screen().contains("…"), "{}", tui.screen());
    assert_eq!(
        column_of(&tui, "integer list (comma-separated)"),
        hint,
        "{}",
        tui.screen()
    );
    assert_eq!(
        column_of(&tui, "S3 URI of the forecast predictions."),
        description,
        "{}",
        tui.screen()
    );
    assert_eq!(
        column_of(&tui, "string (^s3://.+)"),
        hint,
        "{}",
        tui.screen()
    );
    tui.send("Up").unwrap();
    tui.wait_for("s3://forecast-b", WAIT).unwrap();
    assert_eq!(
        column_of(&tui, "string (^s3://.+)"),
        hint,
        "{}",
        tui.screen()
    );
    tui.send("Enter").unwrap();
    tui.wait_for("Triggered list_params", WAIT).unwrap();

    let sent: Vec<Value> = runtime
        .block_on(server.received_requests())
        .unwrap()
        .into_iter()
        .filter(|r| r.method.as_str() == "POST" && r.url.path().ends_with("/list_params/dagRuns"))
        .map(|r| serde_json::from_slice(&r.body).unwrap())
        .collect();
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(sent[0]["conf"]["predictions_uri"], json!(LONG_URI));
    drop(tui);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn d_shows_the_dags_docs_as_formatted_markdown() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let server = runtime.block_on(MockServer::start());
    runtime.block_on(mount(&server));
    let dir = test_dir("docs");
    let mut tui = spawn_rows(&server, &dir, 60);
    tui.wait_for(DAG, WAIT).unwrap();
    tui.send("Enter").unwrap();
    tui.wait_for("Load forecast · D to read", WAIT).unwrap();
    tui.send("D").unwrap();
    tui.wait_for(&format!("Docs · DAG {DAG}"), WAIT).unwrap();
    let screen = tui.screen();
    for text in [
        "Scores forecasts against actual load.",
        "• gold data",
        "• run score.py",
    ] {
        assert!(screen.contains(text), "{text:?} missing:\n{screen}");
    }
    assert!(
        !screen.contains("**") && !screen.contains("# Load"),
        "{screen}"
    );
    tui.send("Esc").unwrap();
    tui.wait_gone(&format!("Docs · DAG {DAG}"), WAIT).unwrap();
    drop(tui);
    let _ = std::fs::remove_dir_all(dir);
}
