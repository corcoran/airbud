#![cfg(feature = "e2e")]
//! Needs the demo Airflow: run `demo/up.sh` first.

use std::path::Path;
use std::time::Duration;

use airflow_tui::dev::pty::Tui;

const BIN: &str = env!("CARGO_BIN_EXE_airflow-tui");
const CONFIG: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/demo/airflow-tui.yaml");
const WAIT: Duration = Duration::from_secs(30);

struct Session {
    tui: Tui,
    cache: std::path::PathBuf,
}

impl std::ops::Deref for Session {
    type Target = Tui;
    fn deref(&self) -> &Tui {
        &self.tui
    }
}

impl std::ops::DerefMut for Session {
    fn deref_mut(&mut self) -> &mut Tui {
        &mut self.tui
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.cache);
    }
}

fn spawn(name: &str, cols: u16, rows: u16) -> Session {
    let cache = std::env::temp_dir().join(format!("airflow-tui-e2e-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&cache).unwrap();
    let arg = cache.to_string_lossy().into_owned();
    let tui = Tui::spawn(
        Path::new(BIN),
        &["--config", CONFIG, "--cache-dir", &arg],
        cols,
        rows,
        &[("AIRFLOW_TUI_DEMO_PASSWORD", "admin")],
    )
    .unwrap();
    Session { tui, cache }
}

fn row_of(screen: &str, needle: &str) -> usize {
    screen
        .lines()
        .position(|l| l.contains(needle))
        .unwrap_or_else(|| panic!("{needle:?} not on screen:\n{screen}"))
}

#[test]
#[ignore]
fn demo_lists_failing_first() {
    let mut tui = spawn("failing-first", 120, 40);
    tui.wait_for("failing now", WAIT).unwrap();
    tui.wait_for("broken_dag.py", WAIT).unwrap();
    let screen = tui.screen();
    assert!(
        row_of(&screen, "failing now") < row_of(&screen, "reports_ingest"),
        "{screen}"
    );
    assert!(
        row_of(&screen, "reports_ingest") < row_of(&screen, "everything else"),
        "{screen}"
    );
    assert!(screen.contains("Import error"), "{screen}");
    // A 12-character next-run label such as `Tue 10 22:00` must fit its column.
    assert!(
        !screen.contains(":0…") && !screen.contains(":3…"),
        "{screen}"
    );
    // The cursor row is drawn as one reversed bar, so move off it first.
    tui.send("G").unwrap();
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(tui.fg_at("reports_ingest"), Some(vt100::Color::Idx(1)));
}

#[test]
#[ignore]
fn the_footers_name_the_schedule_and_the_web_ui() {
    for cols in [80, 120] {
        let mut tui = spawn(&format!("footer-{cols}"), cols, 24);
        tui.wait_for("failing now", WAIT).unwrap();
        let footer = tui.screen().lines().last().unwrap().to_string();
        for key in ["s schedule", "W web UI", "? help", "q quit"] {
            assert!(footer.contains(key), "{cols}: {footer}");
        }
        tui.send("Enter").unwrap();
        tui.wait_for("Esc back", Duration::from_secs(5)).unwrap();
        let footer = tui.screen().lines().last().unwrap().to_string();
        for key in ["s schedule", "W web UI"] {
            assert!(footer.contains(key), "{cols}: {footer}");
        }
    }
}

#[test]
#[ignore]
fn enter_opens_details() {
    let mut tui = spawn("details", 120, 40);
    tui.wait_for("failing now", WAIT).unwrap();
    // Which DAGs fail now varies with the demo's history, so walk down to it.
    for _ in 0..10 {
        if tui.inverse_at("reports_ingest") == Some(true) {
            break;
        }
        tui.send("Down").unwrap();
        std::thread::sleep(Duration::from_millis(300));
    }
    assert_eq!(
        tui.inverse_at("reports_ingest"),
        Some(true),
        "{}",
        tui.screen()
    );
    tui.send("Enter").unwrap();
    tui.wait_for("demo ▸ reports_ingest", Duration::from_secs(5))
        .unwrap();
    tui.wait_gone("failing now", Duration::from_secs(5))
        .unwrap();
    tui.send("Esc").unwrap();
    tui.wait_for("failing now", Duration::from_secs(5)).unwrap();
}

#[test]
#[ignore]
fn enter_on_the_import_banner_shows_the_trace() {
    let mut tui = spawn("banner", 120, 40);
    tui.wait_for("broken_dag.py", WAIT).unwrap();
    tui.send("Up Enter").unwrap();
    tui.wait_for("Traceback", Duration::from_secs(5)).unwrap();
    tui.send("Esc").unwrap();
    tui.wait_gone("Traceback", Duration::from_secs(5)).unwrap();
}

#[test]
#[ignore]
fn narrow_terminal_drops_tags_and_next_run_first() {
    let mut tui = spawn("narrow", 80, 24);
    tui.wait_for("failing now", WAIT).unwrap();
    let screen = tui.screen();
    let header = screen.lines().find(|l| l.contains("last 10")).unwrap();
    assert!(
        !header.contains("tags") && !header.contains("next run"),
        "{header}"
    );
    assert!(header.contains("sched"), "{header}");
}
