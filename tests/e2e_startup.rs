#![cfg(feature = "e2e")]
//! Needs the demo Airflow: run `demo/up.sh` first.

use std::path::Path;
use std::time::Duration;

use airbud::dev::pty::Tui;

const BIN: &str = env!("CARGO_BIN_EXE_airbud");
const CONFIG: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/demo/airbud.yaml");

#[test]
#[ignore]
fn demo_checks_ok() {
    let cache = std::env::temp_dir().join(format!("airbud-e2e-startup-{}", std::process::id()));
    std::fs::create_dir_all(&cache).unwrap();
    let arg = cache.to_string_lossy().into_owned();
    let mut tui = Tui::spawn(
        Path::new(BIN),
        &["--config", CONFIG, "--cache-dir", &arg],
        100,
        24,
        &[("AIRBUD_DEMO_PASSWORD", "admin")],
    )
    .unwrap();
    let wait = Duration::from_secs(20);
    tui.wait_for("✓ demo", wait).unwrap();
    let screen = tui.screen();
    let line = screen.lines().find(|l| l.contains("✓ demo")).unwrap();
    let count = line
        .split(" DAGs")
        .next()
        .and_then(|before| before.rsplit(' ').next())
        .and_then(|n| n.parse::<usize>().ok());
    assert!(count.is_some_and(|n| n > 0), "{line}");
    drop(tui);
    let _ = std::fs::remove_dir_all(&cache);
}

#[test]
#[ignore]
fn a_failed_instance_is_marked_in_the_bar() {
    let dir = std::env::temp_dir().join(format!("airbud-e2e-mixed-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let config = dir.join("mixed.yaml");
    std::fs::write(
        &config,
        "show_splash: never\ninstances:\n  - name: demo\n    kind: airflow\n    url: http://127.0.0.1:18080\n    username: admin\n    password_env: AIRBUD_DEMO_PASSWORD\n  - name: staging\n    kind: airflow\n    url: http://127.0.0.1:18999\n    username: x\n    password: x\n",
    )
    .unwrap();
    let cache = dir.join("cache");
    let mut tui = Tui::spawn(
        Path::new(BIN),
        &[
            "--config",
            &config.to_string_lossy(),
            "--cache-dir",
            &cache.to_string_lossy(),
        ],
        100,
        24,
        &[("AIRBUD_DEMO_PASSWORD", "admin")],
    )
    .unwrap();
    let wait = Duration::from_secs(20);
    tui.wait_for("failing now", wait).unwrap();
    tui.wait_for("⚠ staging", wait).unwrap();
    let bar = tui.screen().lines().nth(1).unwrap().to_string();
    assert!(bar.contains("demo") && bar.contains("⚠ staging"), "{bar}");
    assert_eq!(tui.fg_at("⚠"), Some(vt100::Color::Idx(3)));
    drop(tui);
    let _ = std::fs::remove_dir_all(&dir);
}
