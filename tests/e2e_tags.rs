#![cfg(feature = "e2e")]
//! Needs the demo Airflow: run `demo/up.sh` first. Local tags go to a throwaway file.

use std::path::{Path, PathBuf};
use std::time::Duration;

use airflow_tui::dev::pty::Tui;

const BIN: &str = env!("CARGO_BIN_EXE_airflow-tui");
const CONFIG: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/demo/airflow-tui.yaml");
const WAIT: Duration = Duration::from_secs(30);
const SHORT: Duration = Duration::from_secs(5);

fn tag_row(tui: &Tui) -> String {
    tui.screen()
        .lines()
        .find(|l| l.contains("0 all"))
        .unwrap_or_default()
        .to_string()
}

/// The number key of `tag` in the tag row.
fn key_for(row: &str, tag: &str) -> char {
    let at = row
        .find(&format!(" {tag} "))
        .unwrap_or_else(|| panic!("{tag} not in {row:?}"));
    row[..at].chars().next_back().unwrap()
}

#[test]
#[ignore]
fn tag_filter_and_local_tag() {
    let dir: PathBuf =
        std::env::temp_dir().join(format!("airflow-tui-e2e-tags-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let tags = dir.join("tags.yaml");
    let cache = dir.join("cache");
    let (tags_arg, cache_arg) = (
        tags.to_string_lossy().into_owned(),
        cache.to_string_lossy().into_owned(),
    );
    let mut tui = Tui::spawn(
        Path::new(BIN),
        &[
            "--config",
            CONFIG,
            "--tags",
            &tags_arg,
            "--cache-dir",
            &cache_arg,
        ],
        160,
        40,
        &[("AIRFLOW_TUI_DEMO_PASSWORD", "admin")],
    )
    .unwrap();

    tui.wait_for("0 all", WAIT).unwrap();
    tui.wait_for("reports_ingest", WAIT).unwrap();
    let row = tag_row(&tui);
    // `Prices`/`prices` merge into one tag and `DEMO-101` is hidden by the config.
    assert_eq!(row.matches("prices").count(), 1, "{row}");
    assert_eq!(row.to_lowercase().matches("reports").count(), 1, "{row}");
    assert!(!row.contains("DEMO"), "{row}");
    assert_eq!(tui.inverse_at("0 all"), Some(true));

    let key = key_for(&row, "reports");
    tui.send(&key.to_string()).unwrap();
    tui.wait_gone("weather_hourly", SHORT).unwrap();
    let screen = tui.screen();
    assert!(screen.contains("reports_ingest"), "{screen}");
    assert!(screen.contains("reports_publish"), "{screen}");
    assert!(!screen.contains("prices_every_5m"), "{screen}");
    // The row keeps its order while the filter is on, so the same key still means the same tag.
    let during = tag_row(&tui);
    assert_eq!(key_for(&during, "reports"), key, "{during}");
    assert_eq!(tui.inverse_at(&format!("{key} reports")), Some(true));
    tui.send(&key.to_string()).unwrap();
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(tui.inverse_at(&format!("{key} reports")), Some(true));

    // Clearing the filter puts the tag used last first.
    tui.send("0").unwrap();
    tui.wait_for("weather_hourly", SHORT).unwrap();
    tui.wait_for("1 reports", SHORT).unwrap();

    tui.send("#").unwrap();
    tui.wait_for("Esc closes", SHORT).unwrap();
    assert!(tui.screen().contains("weather"), "{}", tui.screen());
    tui.send("Esc").unwrap();
    tui.wait_gone("Esc closes", SHORT).unwrap();

    tui.send("T").unwrap();
    tui.wait_for("Local tags:", SHORT).unwrap();
    tui.send("a").unwrap();
    tui.wait_for("New tag:", SHORT).unwrap();
    tui.send("mine").unwrap();
    tui.send("Enter").unwrap();
    tui.send("Esc").unwrap();
    tui.wait_for("Saved local tags for", SHORT).unwrap();
    tui.wait_for("mine 1", SHORT).unwrap();
    let saved = std::fs::read_to_string(&tags).unwrap();
    assert!(saved.starts_with("# Written by airflow-tui."), "{saved}");
    assert!(saved.contains("[mine]"), "{saved}");

    // A second run reads the file back.
    drop(tui);
    let mut again = Tui::spawn(
        Path::new(BIN),
        &[
            "--config",
            CONFIG,
            "--tags",
            &tags_arg,
            "--cache-dir",
            &cache_arg,
        ],
        160,
        40,
        &[("AIRFLOW_TUI_DEMO_PASSWORD", "admin")],
    )
    .unwrap();
    again.wait_for("mine 1", WAIT).unwrap();
    drop(again);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
#[ignore]
fn a_broken_tags_file_does_not_stop_the_app_and_is_never_overwritten() {
    let dir: PathBuf =
        std::env::temp_dir().join(format!("airflow-tui-e2e-badtags-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let tags = dir.join("tags.yaml");
    let broken = "- not\n- a mapping\n";
    std::fs::write(&tags, broken).unwrap();
    let (tags_arg, cache_arg) = (
        tags.to_string_lossy().into_owned(),
        dir.join("cache").to_string_lossy().into_owned(),
    );
    let mut tui = Tui::spawn(
        Path::new(BIN),
        &[
            "--config",
            CONFIG,
            "--tags",
            &tags_arg,
            "--cache-dir",
            &cache_arg,
        ],
        160,
        40,
        &[("AIRFLOW_TUI_DEMO_PASSWORD", "admin")],
    )
    .unwrap();
    tui.wait_for("Couldn't use", WAIT).unwrap();
    assert!(tui.screen().contains("tags.yaml"), "{}", tui.screen());
    tui.wait_for("reports_ingest", WAIT).unwrap();
    tui.send("T").unwrap();
    tui.wait_for("first:", SHORT).unwrap();
    assert!(!tui.screen().contains("Local tags:"), "{}", tui.screen());
    assert_eq!(std::fs::read_to_string(&tags).unwrap(), broken);
    drop(tui);
    let _ = std::fs::remove_dir_all(&dir);
}
