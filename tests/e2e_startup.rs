#![cfg(feature = "e2e")]
//! Needs the demo Airflow: run `demo/up.sh` first.

use std::path::Path;
use std::time::Duration;

use airflow_tui::dev::pty::Tui;

const BIN: &str = env!("CARGO_BIN_EXE_airflow-tui");
const CONFIG: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/demo/airflow-tui.yaml");

#[test]
#[ignore]
fn demo_checks_ok() {
    let cache =
        std::env::temp_dir().join(format!("airflow-tui-e2e-startup-{}", std::process::id()));
    std::fs::create_dir_all(&cache).unwrap();
    let arg = cache.to_string_lossy().into_owned();
    let mut tui = Tui::spawn(
        Path::new(BIN),
        &["--config", CONFIG, "--cache-dir", &arg],
        100,
        24,
        &[("AIRFLOW_TUI_DEMO_PASSWORD", "admin")],
    )
    .unwrap();
    let wait = Duration::from_secs(20);
    tui.wait_for("✓ demo", wait).unwrap();
    tui.wait_for("16 DAGs", wait).unwrap();
    drop(tui);
    let _ = std::fs::remove_dir_all(&cache);
}
