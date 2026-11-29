#![cfg(feature = "e2e")]
//! Needs the demo Airflow: run `demo/up.sh` first.

use std::path::Path;
use std::time::Duration;

use airflow_tui::dev::pty::Tui;

const BIN: &str = env!("CARGO_BIN_EXE_airflow-tui");
const CONFIG: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/demo/airflow-tui.yaml");
const WAIT: Duration = Duration::from_secs(30);

fn spawn(name: &str) -> (Tui, std::path::PathBuf) {
    let cache = std::env::temp_dir().join(format!("airflow-tui-e2e-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&cache).unwrap();
    let arg = cache.to_string_lossy().into_owned();
    let tui = Tui::spawn(
        Path::new(BIN),
        &["--config", CONFIG, "--cache-dir", &arg],
        140,
        40,
        &[("AIRFLOW_TUI_DEMO_PASSWORD", "admin")],
    )
    .unwrap();
    (tui, cache)
}

/// Walks the DAG list down to `dag_id` and opens it.
fn open(tui: &mut Tui, dag_id: &str) {
    // The list shows "everything else" alone until the runs arrive and reorder it, which
    // would move the cursor off the DAG being walked to.
    tui.wait_for("failing now", WAIT).unwrap();
    for _ in 0..60 {
        if tui.inverse_at(dag_id) == Some(true) {
            break;
        }
        tui.send("Down").unwrap();
        std::thread::sleep(Duration::from_millis(150));
    }
    assert_eq!(tui.inverse_at(dag_id), Some(true), "{}", tui.screen());
    tui.send("Enter").unwrap();
    tui.wait_for(&format!("demo ▸ {dag_id}"), Duration::from_secs(5))
        .unwrap();
}

#[test]
#[ignore]
fn reports_ingest_grid_shows_failed_load_rows() {
    let (mut tui, cache) = spawn("details-reports");
    open(&mut tui, "reports_ingest");
    tui.wait_for("load_rows", WAIT).unwrap();
    tui.wait_for("duration", WAIT).unwrap();
    // The newest run is the right-most column of the task row
    let found = (0..100).any(|_| {
        let screen = tui.screen();
        let row = screen
            .lines()
            .find(|l| l.trim_start().starts_with("load_rows"));
        let ok = row.is_some_and(|l| l.trim_end().ends_with('✗'));
        if !ok {
            std::thread::sleep(Duration::from_millis(200));
        }
        ok
    });
    assert!(found, "{}", tui.screen());
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn mapped_fanout_shows_mapped_summary() {
    let (mut tui, cache) = spawn("details-mapped");
    open(&mut tui, "mapped_fanout");
    tui.wait_for("1✗/12", WAIT).unwrap();
    let _ = std::fs::remove_dir_all(cache);
}

/// Opens `reports_ingest` and moves to the newest run's `load_rows` cell, which failed.
fn on_failed_load_rows(name: &str) -> (Tui, std::path::PathBuf) {
    let (mut tui, cache) = spawn(name);
    open(&mut tui, "reports_ingest");
    tui.wait_for("load_rows", WAIT).unwrap();
    let found = (0..100).any(|_| {
        let screen = tui.screen();
        let row = screen
            .lines()
            .find(|l| l.trim_start().starts_with("load_rows"));
        let ok = row.is_some_and(|l| l.trim_end().ends_with('✗'));
        if !ok {
            std::thread::sleep(Duration::from_millis(200));
        }
        ok
    });
    assert!(found, "{}", tui.screen());
    tui.send("Down Down Down").unwrap();
    (tui, cache)
}

#[test]
#[ignore]
fn cell_shows_task_instance_fields() {
    let (mut tui, cache) = on_failed_load_rows("details-cell");
    tui.wait_for("Try number", WAIT).unwrap();
    tui.wait_for("Hostname", WAIT).unwrap();
    // The full task instance has arrived once the panel stops saying it is loading
    tui.wait_gone("loading the rest", WAIT).unwrap();
    let screen = tui.screen();
    assert!(screen.contains("load_rows · run"), "{screen}");
    assert!(screen.contains("failed"), "{screen}");
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn rendered_templates_open() {
    let (mut tui, cache) = on_failed_load_rows("details-rendered");
    tui.wait_gone("loading the rest", WAIT).unwrap();
    tui.send("R").unwrap();
    tui.wait_for("Rendered templates", WAIT).unwrap();
    tui.wait_for("op_kwargs", WAIT).unwrap();
    tui.send("Esc").unwrap();
    tui.wait_gone("Rendered templates", WAIT).unwrap();
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn code_view_lists_lib_import() {
    let (mut tui, cache) = spawn("details-code");
    open(&mut tui, "reports_ingest");
    tui.send("c").unwrap();
    tui.wait_for("matches your local copy", WAIT).unwrap();
    tui.wait_for("lib/db_helpers.py", Duration::from_secs(5))
        .unwrap();
    tui.send("Esc").unwrap();
    tui.wait_gone("Deployed source", Duration::from_secs(5))
        .unwrap();
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn switching_instance_keeps_the_open_dag() {
    let cache = std::env::temp_dir().join(format!("airflow-tui-e2e-switch-{}", std::process::id()));
    std::fs::create_dir_all(&cache).unwrap();
    let config = cache.join("two.yaml");
    let instance = |name: &str| {
        format!(
            "  - name: {name}\n    kind: airflow\n    url: http://127.0.0.1:18080\n    username: admin\n    password_env: AIRFLOW_TUI_DEMO_PASSWORD\n"
        )
    };
    std::fs::write(
        &config,
        format!("instances:\n{}{}", instance("demo"), instance("demo2")),
    )
    .unwrap();
    let arg = cache.to_string_lossy().into_owned();
    let mut tui = Tui::spawn(
        Path::new(BIN),
        &["--config", &config.to_string_lossy(), "--cache-dir", &arg],
        140,
        40,
        &[("AIRFLOW_TUI_DEMO_PASSWORD", "admin")],
    )
    .unwrap();
    open(&mut tui, "reports_ingest");
    tui.wait_for("load_rows", WAIT).unwrap();
    tui.send("i").unwrap();
    tui.wait_for("demo2 ▸ reports_ingest", WAIT).unwrap();
    tui.wait_for("load_rows", WAIT).unwrap();
    assert!(!tui.screen().contains("isn't on"), "{}", tui.screen());
    let _ = std::fs::remove_dir_all(cache);
}
