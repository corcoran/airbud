#![cfg(feature = "e2e")]
//! The splash art at start. Needs no demo: the one instance never answers.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use airbud::dev::pty::Tui;

const BIN: &str = env!("CARGO_BIN_EXE_airbud");
const WAIT: Duration = Duration::from_secs(10);
const ROWS: u16 = 40;
/// The splash sheet's black. The app itself never draws it.
const BLACK: Option<vt100::Color> = Some(vt100::Color::Idx(16));

/// Waits for the splash: the black sheet covers the top-left cell.
fn wait_for_splash(tui: &mut Tui) {
    tui.wait_until_bg(0, 0, WAIT, |bg| bg == BLACK).unwrap();
}

/// Waits until the sheet has left the bottom row, the last row it covers.
fn wait_splash_gone(tui: &mut Tui, timeout: Duration) {
    tui.wait_until_bg(ROWS - 1, 0, timeout, |bg| bg != BLACK)
        .unwrap();
}

struct Dir(PathBuf);

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn dir(mode: &str) -> Dir {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "airbud-e2e-splash-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("config.yaml"),
        format!(
            "show_splash: {mode}\ninstances:\n  - name: local\n    kind: airflow\n    url: http://127.0.0.1:1\n    username: x\n    password: x\n"
        ),
    )
    .unwrap();
    Dir(dir)
}

fn spawn(dir: &Dir) -> Tui {
    let config = dir.0.join("config.yaml").to_string_lossy().into_owned();
    let cache = dir.0.join("cache").to_string_lossy().into_owned();
    Tui::spawn(
        Path::new(BIN),
        &["--config", &config, "--cache-dir", &cache],
        100,
        ROWS,
        &[],
    )
    .unwrap()
}

#[test]
fn the_splash_shows_then_scrolls_away() {
    let dir = dir("always");
    let mut tui = spawn(&dir);
    wait_for_splash(&mut tui);
    assert!(!tui.screen().contains("local"), "{}", tui.screen());
    wait_splash_gone(&mut tui, Duration::from_secs(8));
    tui.wait_for("local", WAIT).unwrap();
}

#[test]
fn a_key_skips_the_splash() {
    let dir = dir("always");
    let mut tui = spawn(&dir);
    wait_for_splash(&mut tui);
    tui.send("q").unwrap();
    wait_splash_gone(&mut tui, Duration::from_millis(500));
    tui.wait_for("local", WAIT).unwrap();
    assert!(tui.wait_exit(Duration::from_millis(500)).is_err());
}

#[test]
fn first_of_day_shows_once_a_day() {
    let dir = dir("first_of_day");
    let mut tui = spawn(&dir);
    wait_for_splash(&mut tui);
    tui.send("x").unwrap();
    wait_splash_gone(&mut tui, WAIT);
    tui.send("q").unwrap();
    tui.wait_exit(WAIT).unwrap();

    let mut tui = spawn(&dir);
    tui.wait_for("local", WAIT).unwrap();
    std::thread::sleep(Duration::from_millis(300));
    assert_ne!(tui.bg_at("local"), BLACK);
    tui.wait_until_bg(0, 0, Duration::ZERO, |bg| bg != BLACK)
        .unwrap();
}
