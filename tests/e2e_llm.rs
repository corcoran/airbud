#![cfg(feature = "e2e")]
//! Needs the demo Airflow: run `demo/up.sh` first.

use std::path::{Path, PathBuf};
use std::time::Duration;

use airbud::dev::pty::Tui;

const BIN: &str = env!("CARGO_BIN_EXE_airbud");
const CONFIG: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/demo/airbud.yaml");
const WAIT: Duration = Duration::from_secs(30);

/// Starts the app with a `clipboard_command` that writes the copy to a file.
fn spawn(name: &str) -> (Tui, PathBuf) {
    let dir = std::env::temp_dir().join(format!("airbud-e2e-llm-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let paste = dir.join("paste.md");
    let config = std::fs::read_to_string(CONFIG).unwrap().replace(
        "demo/dags",
        concat!(env!("CARGO_MANIFEST_DIR"), "/demo/dags"),
    ) + &format!("clipboard_command: \"sh -c 'cat > {}'\"\n", paste.display());
    let config_path = dir.join("config.yaml");
    std::fs::write(&config_path, config).unwrap();
    let cache = dir.join("cache");
    std::fs::create_dir_all(&cache).unwrap();
    let tui = Tui::spawn(
        Path::new(BIN),
        &[
            "--config",
            &config_path.to_string_lossy(),
            "--cache-dir",
            &cache.to_string_lossy(),
        ],
        140,
        40,
        &[("AIRBUD_DEMO_PASSWORD", "admin")],
    )
    .unwrap();
    (tui, paste)
}

fn select(tui: &mut Tui, needle: &str) {
    for _ in 0..60 {
        if tui.inverse_at(needle) == Some(true) {
            break;
        }
        tui.send("Down").unwrap();
        std::thread::sleep(Duration::from_millis(150));
    }
    assert_eq!(tui.inverse_at(needle), Some(true), "{}", tui.screen());
}

/// The toast appears before the clipboard command has finished writing.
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
#[ignore]
fn y_copies_a_summary_of_a_failing_dag() {
    let (mut tui, paste) = spawn("failing");
    tui.wait_for_runs(WAIT).unwrap();
    select(&mut tui, "reports_ingest");
    assert!(tui.screen().contains("copy for LLM"), "{}", tui.screen());
    tui.send("Y").unwrap();
    tui.wait_for("Copied", WAIT).unwrap();

    let text = pasted(&paste);
    assert!(
        text.starts_with("# reports_ingest · demo · Airflow"),
        "{text}"
    );
    for needle in [
        "\n## Runs (",
        "## Failure:",
        "lib/db_helpers.py:2 in insert_rows",
        "ValueError: duplicate key value violates unique constraint",
        "var reports_table: not found, default \"reports\"",
    ] {
        assert!(text.contains(needle), "missing {needle:?} in:\n{text}");
    }
    for needle in ["Pre task execution logs", "site-packages"] {
        assert!(!text.contains(needle), "found {needle:?} in:\n{text}");
    }
}

#[test]
#[ignore]
fn the_copy_points_at_the_dag_file_its_imports_and_each_variable_read() {
    let (mut tui, paste) = spawn("pointers");
    tui.wait_for_runs(WAIT).unwrap();
    select(&mut tui, "reports_ingest");
    tui.send("Y").unwrap();
    tui.wait_for("Copied", WAIT).unwrap();

    let text = pasted(&paste);
    let file = text.lines().find(|l| l.starts_with("file: ")).unwrap();
    let (path, _) = file.split_once(" ·").unwrap();
    assert!(
        path.ends_with("demo/dags/reports_ingest.py (local matches deployed)"),
        "{file}"
    );
    assert!(
        text.contains("\nimports: lib/common.py, lib/db_helpers.py\n"),
        "{text}"
    );
    let common = concat!(env!("CARGO_MANIFEST_DIR"), "/demo/dags/lib/common.py");
    let line = std::fs::read_to_string(common)
        .unwrap()
        .lines()
        .position(|l| l.contains("Variable.get(\"reports_table\""))
        .unwrap()
        + 1;
    let need = text
        .lines()
        .find(|l| l.starts_with("var reports_table"))
        .unwrap();
    assert!(need.ends_with(&format!("(lib/common.py:{line})")), "{need}");
}

#[test]
#[ignore]
fn the_schedule_line_names_the_dags_time_zone() {
    let (mut tui, paste) = spawn("zone");
    tui.wait_for_runs(WAIT).unwrap();
    select(&mut tui, "reports_ingest");
    tui.send("Y").unwrap();
    tui.wait_for("Copied", WAIT).unwrap();

    let text = pasted(&paste);
    let line = text.lines().find(|l| l.starts_with("schedule: ")).unwrap();
    assert!(line.starts_with("schedule: 0 6 * * * UTC "), "{line}");
}

#[test]
#[ignore]
fn the_schedule_line_names_the_zone_a_dag_zoned_by_its_start_date_fires_in() {
    let (mut tui, paste) = spawn("fires-in");
    tui.wait_for_runs(WAIT).unwrap();
    select(&mut tui, "pacific_prices");
    tui.send("Y").unwrap();
    tui.wait_for("Copied", WAIT).unwrap();

    let text = pasted(&paste);
    let line = text.lines().find(|l| l.starts_with("schedule: ")).unwrap();
    assert!(
        line.starts_with("schedule: 30 13 * * * America/Los_Angeles (Airflow reports UTC) "),
        "{line}"
    );
}

#[test]
#[ignore]
fn a_streak_of_successes_is_one_row_in_the_runs_table() {
    let (mut tui, paste) = spawn("fold");
    tui.wait_for_runs(WAIT).unwrap();
    select(&mut tui, "reports_ingest");
    tui.send("Y").unwrap();
    tui.wait_for("Copied", WAIT).unwrap();

    let text = pasted(&paste);
    assert!(text.contains("| success ×"), "{text}");
}

#[test]
#[ignore]
fn y_on_the_broken_file_copies_the_import_error() {
    let (mut tui, paste) = spawn("broken");
    tui.wait_for("broken_dag.py", WAIT).unwrap();
    tui.wait_for_runs(WAIT).unwrap();
    select(&mut tui, "broken_dag.py");
    tui.send("Y").unwrap();
    tui.wait_for("Copied", WAIT).unwrap();

    let text = pasted(&paste);
    for needle in [
        "broken_dag.py:2 in <module>",
        "ModuleNotFoundError: No module named 'module_that_does_not_exist'",
    ] {
        assert!(text.contains(needle), "missing {needle:?} in:\n{text}");
    }
}
