#![cfg(feature = "e2e")]
//! Needs the demo Airflow: run `demo/up.sh` first.

use std::path::Path;
use std::time::Duration;

use airflow_tui::dev::pty::Tui;

const BIN: &str = env!("CARGO_BIN_EXE_airflow-tui");
const CONFIG: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/demo/airflow-tui.yaml");

fn spawn(config: &str, cache: &Path) -> Tui {
    Tui::spawn(
        Path::new(BIN),
        &["--config", config, "--cache-dir", &cache.to_string_lossy()],
        120,
        30,
        &[("AIRFLOW_TUI_DEMO_PASSWORD", "admin")],
    )
    .unwrap()
}

#[test]
#[ignore]
fn second_start_shows_cached_list_immediately() {
    let dir = tempfile::tempdir().unwrap();
    let cache = dir.path().join("cache");

    let mut first = spawn(CONFIG, &cache);
    first
        .wait_for("reports_ingest", Duration::from_secs(30))
        .unwrap();
    // The runs strips are saved a refresh step after the list
    std::thread::sleep(Duration::from_secs(3));
    first.send("q").unwrap();
    first.wait_exit(Duration::from_secs(5)).unwrap();

    let dead = std::fs::read_to_string(CONFIG)
        .unwrap()
        .replace("127.0.0.1:18080", "127.0.0.1:1")
        .replace(
            "demo/dags",
            concat!(env!("CARGO_MANIFEST_DIR"), "/demo/dags"),
        );
    let config = dir.path().join("dead.yaml");
    std::fs::write(&config, dead).unwrap();

    let mut second = spawn(&config.to_string_lossy(), &cache);
    let wait = Duration::from_secs(2);
    second.wait_for("reports_ingest", wait).unwrap();
    second.wait_for("cached", wait).unwrap();
}
