#![cfg(feature = "e2e")]
//! Needs the demo Airflow: run `demo/up.sh` first. Local tags go to a throwaway file.

use std::path::{Path, PathBuf};
use std::time::Duration;

use airbud::dev::pty::Tui;

const BIN: &str = env!("CARGO_BIN_EXE_airbud");
const CONFIG: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/demo/airbud.yaml");
const WAIT: Duration = Duration::from_secs(30);
const SHORT: Duration = Duration::from_secs(5);

fn tag_row(tui: &Tui) -> String {
    tui.screen()
        .lines()
        .find(|l| l.contains("tags  all"))
        .unwrap_or_default()
        .to_string()
}

/// Filters the list to `tag` through the `#` list.
fn pick_tag(tui: &mut Tui, tag: &str) {
    tui.send("#").unwrap();
    tui.wait_for("Esc closes", SHORT).unwrap();
    // Only the list pads a name with two spaces; the tag row puts its count after one.
    let row = format!("{tag}  ");
    for _ in 0..30 {
        if tui.inverse_at(&row) == Some(true) {
            tui.send("Enter").unwrap();
            tui.wait_gone("Esc closes", SHORT).unwrap();
            return;
        }
        tui.send("Down").unwrap();
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("{tag} never got the cursor:\n{}", tui.screen());
}

#[test]
#[ignore]
fn tag_filter_and_local_tag() {
    let dir: PathBuf = std::env::temp_dir().join(format!("airbud-e2e-tags-{}", std::process::id()));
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
        &[("AIRBUD_DEMO_PASSWORD", "admin")],
    )
    .unwrap();

    tui.wait_for("tags  all", WAIT).unwrap();
    tui.wait_for("reports_ingest", WAIT).unwrap();
    let row = tag_row(&tui);
    // `Prices`/`prices` merge into one tag and `DEMO-101` is hidden by the config.
    assert_eq!(row.matches("prices").count(), 1, "{row}");
    assert_eq!(row.to_lowercase().matches("reports").count(), 1, "{row}");
    assert!(!row.contains("DEMO"), "{row}");
    assert_eq!(tui.inverse_at("all"), Some(true));

    pick_tag(&mut tui, "reports");
    tui.wait_gone("weather_hourly", SHORT).unwrap();
    let screen = tui.screen();
    assert!(screen.contains("reports_ingest"), "{screen}");
    assert!(screen.contains("reports_publish"), "{screen}");
    assert!(!screen.contains("prices_every_5m"), "{screen}");
    // The row keeps its order while the filter is on.
    let during = tag_row(&tui);
    assert_eq!(during, row, "{during}");
    assert_eq!(tui.inverse_at("reports"), Some(true));

    // Esc clears the filter, and the tag used last comes first.
    tui.send("Esc").unwrap();
    tui.wait_for("weather_hourly", SHORT).unwrap();
    tui.wait_for("tags  all  reports", SHORT).unwrap();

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
    assert!(
        saved.starts_with("# Written by airbud. airbud does not keep comments in this file.\n"),
        "{saved}"
    );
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
        &[("AIRBUD_DEMO_PASSWORD", "admin")],
    )
    .unwrap();
    again.wait_for("mine 1", WAIT).unwrap();
    drop(again);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
#[ignore]
fn tab_cycles_tags_on_the_dag_list() {
    let dir: PathBuf =
        std::env::temp_dir().join(format!("airbud-e2e-tabtags-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let (tags_arg, cache_arg) = (
        dir.join("tags.yaml").to_string_lossy().into_owned(),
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
        &[("AIRBUD_DEMO_PASSWORD", "admin")],
    )
    .unwrap();
    tui.wait_for("tags  all", WAIT).unwrap();
    tui.wait_for_runs(WAIT).unwrap();
    let row = tag_row(&tui);
    let labels: Vec<&str> = row
        .split("  ")
        .skip(2)
        .map(|item| item.rsplit_once(' ').map_or(item, |(label, _)| label))
        .collect();
    let second = labels[1].to_string();

    tui.send("Tab").unwrap();
    tui.send("Tab").unwrap();
    for _ in 0..50 {
        if tui.inverse_at(&second) == Some(true) {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(tui.inverse_at(&second), Some(true), "{}", tui.screen());
    assert_eq!(tui.inverse_at("all  "), Some(false), "{}", tui.screen());
    let tagged = tui
        .screen()
        .lines()
        .filter(|l| l.contains(&format!(" {second}")))
        .count();
    assert!(tagged > 1, "no DAG row shows {second}:\n{}", tui.screen());

    tui.send("BackTab").unwrap();
    tui.send("BackTab").unwrap();
    tui.wait_for_runs(SHORT).unwrap();
    assert_eq!(tui.inverse_at("all  "), Some(true), "{}", tui.screen());

    tui.send("Tab").unwrap();
    for _ in 0..50 {
        std::thread::sleep(Duration::from_millis(150));
        if tui.inverse_at("all  ") == Some(true) {
            break;
        }
        tui.send("Tab").unwrap();
    }
    assert_eq!(tui.inverse_at("all  "), Some(true), "{}", tui.screen());
    assert_eq!(tag_row(&tui), row, "a full lap keeps the row in order");
    drop(tui);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
#[ignore]
fn a_broken_tags_file_does_not_stop_the_app_and_is_never_overwritten() {
    let dir: PathBuf =
        std::env::temp_dir().join(format!("airbud-e2e-badtags-{}", std::process::id()));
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
        &[("AIRBUD_DEMO_PASSWORD", "admin")],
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

#[test]
#[ignore]
fn local_tags_stand_apart_from_airflow_tags() {
    let dir: PathBuf =
        std::env::temp_dir().join(format!("airbud-e2e-localtags-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let tags = dir.join("tags.yaml");
    // `reports` is also an Airflow tag of reports_ingest; `mine` is only local
    std::fs::write(&tags, "all:\n  reports_ingest: [mine, reports]\n").unwrap();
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
        &[("AIRBUD_DEMO_PASSWORD", "admin")],
    )
    .unwrap();

    tui.wait_for("mine 1", WAIT).unwrap();
    tui.wait_for("reports_ingest", WAIT).unwrap();
    assert_eq!(tui.fg_at("mine 1"), Some(vt100::Color::Idx(5)));
    assert_eq!(tui.fg_at("reports 3"), Some(vt100::Color::Default));
    assert!(tui.screen().contains("T local tags"), "{}", tui.screen());

    // The list reorders once the runs arrive
    tui.wait_for_runs(WAIT).unwrap();
    // The tags column, checked before the cursor bar covers the row
    assert_eq!(tui.fg_at("mine reports"), Some(vt100::Color::Idx(5)));
    assert_eq!(tui.fg_at("reports_publish"), Some(vt100::Color::Default));

    tui.send("?").unwrap();
    tui.wait_for("add or remove this DAG's local tags", SHORT)
        .unwrap();
    tui.send("Esc").unwrap();
    tui.wait_gone("add or remove this DAG's local tags", SHORT)
        .unwrap();

    tui.send("#").unwrap();
    tui.wait_for("Esc closes", SHORT).unwrap();
    // Only the list pads a name with two spaces; the tag row puts its count after one
    assert_eq!(tui.fg_at("mine  "), Some(vt100::Color::Idx(5)));
    // The faded DAG list behind the list pads its tags column too, so take the list's own row
    let screen = tui.screen();
    let row = screen
        .lines()
        .find(|l| l.contains("│ reports "))
        .unwrap_or_else(|| panic!("{screen}"));
    let name = &row[row.find("│ reports ").unwrap() + "│ ".len()..];
    let name = &name[..=name.find(|c: char| c.is_ascii_digit()).unwrap()];
    assert_eq!(tui.fg_at(name), Some(vt100::Color::Default));
    tui.send("Esc").unwrap();
    tui.wait_gone("Esc closes", SHORT).unwrap();

    for _ in 0..60 {
        if tui.inverse_at("reports_ingest") == Some(true) {
            break;
        }
        tui.send("Down").unwrap();
        std::thread::sleep(Duration::from_millis(150));
    }
    assert_eq!(
        tui.inverse_at("reports_ingest"),
        Some(true),
        "{}",
        tui.screen()
    );
    tui.send("T").unwrap();
    tui.wait_for("From the DAG file:", SHORT).unwrap();
    let screen = tui.screen();
    let line = screen
        .lines()
        .find(|l| l.contains("From the DAG file:"))
        .unwrap();
    assert!(line.contains("reports") && !line.contains("mine"), "{line}");
    assert!(!line.contains("DEMO"), "{line}");
    tui.send("Esc").unwrap();
    tui.wait_gone("From the DAG file:", SHORT).unwrap();

    tui.send("Enter").unwrap();
    tui.wait_for("DAGs ▸ reports_ingest", WAIT).unwrap();
    tui.wait_for("tags mine", WAIT).unwrap();
    assert_eq!(tui.fg_at("mine re"), Some(vt100::Color::Idx(5)));
    assert_eq!(tui.fg_at("tags mine"), Some(vt100::Color::Idx(244)));
    drop(tui);
    let _ = std::fs::remove_dir_all(&dir);
}
