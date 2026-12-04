#![cfg(feature = "e2e")]
//! Needs the demo Airflow: run `demo/up.sh` first.

use std::path::Path;
use std::time::Duration;

use airbud::dev::pty::Tui;

const BIN: &str = env!("CARGO_BIN_EXE_airbud");
const CONFIG: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/demo/airbud.yaml");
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
    let cache = std::env::temp_dir().join(format!("airbud-e2e-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&cache).unwrap();
    let arg = cache.to_string_lossy().into_owned();
    let tui = Tui::spawn(
        Path::new(BIN),
        &["--config", CONFIG, "--cache-dir", &arg],
        cols,
        rows,
        &[("AIRBUD_DEMO_PASSWORD", "admin")],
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

/// The character column where `needle` starts on the first line that holds it.
fn col_of(screen: &str, line: &str, needle: &str) -> usize {
    let line = screen
        .lines()
        .find(|l| l.contains(line))
        .unwrap_or_else(|| panic!("{line:?} not on screen:\n{screen}"));
    let at = line
        .find(needle)
        .unwrap_or_else(|| panic!("{needle:?} not in {line:?}"));
    line[..at].chars().count()
}

#[test]
#[ignore]
fn demo_lists_failing_first() {
    let mut tui = spawn("failing-first", 120, 40);
    tui.wait_for("failing now", WAIT).unwrap();
    tui.wait_for("broken_dag.py", WAIT).unwrap();
    tui.wait_for_runs(WAIT).unwrap();
    let screen = tui.screen();
    assert!(
        row_of(&screen, "failing now") < row_of(&screen, "reports_ingest"),
        "{screen}"
    );
    assert!(
        row_of(&screen, "reports_ingest") < row_of(&screen, "everything else"),
        "{screen}"
    );
    assert!(screen.contains("import error"), "{screen}");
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
fn retry_demo_shows_its_error() {
    let mut tui = spawn("retry-error", 140, 40);
    tui.wait_for_runs(WAIT).unwrap();
    tui.wait_for(
        "↳ publish: ValueError: publish target rejected the batch",
        WAIT,
    )
    .unwrap();
    let screen = tui.screen();
    let at = row_of(&screen, "retry_demo");
    assert!(
        screen
            .lines()
            .nth(at + 1)
            .unwrap()
            .contains("↳ publish: ValueError"),
        "the error sits right under its DAG:\n{screen}"
    );
    tui.wait_for("↳ load_rows: ValueError: duplicate key", WAIT)
        .unwrap();
}

#[test]
#[ignore]
fn paused_legacy_sits_in_everything_else() {
    let mut tui = spawn("paused-legacy", 120, 40);
    tui.wait_for("everything else", WAIT).unwrap();
    tui.wait_for("paused_legacy", WAIT).unwrap();
    let screen = tui.screen();
    assert!(
        row_of(&screen, "everything else") < row_of(&screen, "paused_legacy"),
        "{screen}"
    );
    assert_eq!(tui.dim_at("paused_legacy"), Some(true), "{screen}");
    assert_eq!(tui.fg_at("paused_legacy"), Some(vt100::Color::Default));
    assert_eq!(tui.dim_at("backup_nightly"), Some(false), "{screen}");
}

#[test]
#[ignore]
fn the_footers_name_the_tabs_and_the_web_ui() {
    for cols in [80, 120] {
        let mut tui = spawn(&format!("footer-{cols}"), cols, 24);
        tui.wait_for("failing now", WAIT).unwrap();
        let footer = tui.screen().lines().nth_back(1).unwrap().to_string();
        // At 80 columns `p pause` takes the room of `W web UI` on the DAG list.
        let web = if cols == 80 { "p pause" } else { "W web UI" };
        for key in ["1-4 tabs", web, "? help", "q quit"] {
            assert!(footer.contains(key), "{cols}: {footer}");
        }
        // The first row is the broken file. The second is a DAG.
        tui.send("Down Enter").unwrap();
        tui.wait_for("Esc back", WAIT).unwrap();
        let footer = tui.screen().lines().nth_back(1).unwrap().to_string();
        for key in ["Esc back", "W web UI", "? help"] {
            assert!(footer.contains(key), "{cols}: {footer}");
        }
        assert!(!footer.contains("1-4"), "{cols}: {footer}");
    }
}

#[test]
#[ignore]
fn enter_opens_details() {
    let mut tui = spawn("details", 120, 40);
    tui.wait_for("failing now", WAIT).unwrap();
    tui.wait_for_runs(WAIT).unwrap();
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
    tui.wait_for("DAGs ▸ reports_ingest", WAIT).unwrap();
    tui.wait_gone("failing now", WAIT).unwrap();
    tui.send("Esc").unwrap();
    tui.wait_for("failing now", WAIT).unwrap();
}

#[test]
#[ignore]
fn the_main_box_title_counts_the_dags() {
    let mut tui = spawn("title", 120, 40);
    tui.wait_for("failing now", WAIT).unwrap();
    tui.wait_for_runs(WAIT).unwrap();
    let screen = tui.screen();
    let title = screen.lines().nth(3).unwrap();
    let count = title
        .strip_prefix("┌ DAGs · ")
        .and_then(|rest| rest.split(" · ").next())
        .and_then(|n| n.parse::<usize>().ok());
    assert!(count.is_some_and(|n| n > 0), "{title}");
    assert!(title.contains(" failing"), "{title}");
    assert!(title.contains("1 broken file"), "{title}");
    // The focused box has a cyan border, the others gray
    assert_eq!(tui.fg_at("┌ DAGs"), Some(vt100::Color::Idx(6)));
    assert_eq!(tui.fg_at("┌ airbud"), Some(vt100::Color::Idx(244)));
}

#[test]
#[ignore]
fn broken_dag_is_a_row_at_the_top() {
    let mut tui = spawn("broken", 120, 40);
    tui.wait_for("broken_dag.py", WAIT).unwrap();
    let screen = tui.screen();
    let title = row_of(&screen, "failing now");
    let lines: Vec<&str> = screen.lines().collect();
    assert!(lines[title + 1].contains("broken_dag.py"), "{screen}");
    assert!(lines[title + 1].contains("import error"), "{screen}");
    assert!(lines[title + 2].contains("ModuleNotFoundError"), "{screen}");
    assert!(!screen.contains("⚠ Import error"), "{screen}");
    tui.send("Enter").unwrap();
    tui.wait_for("Traceback", WAIT).unwrap();
    tui.send("Esc").unwrap();
    tui.wait_gone("Traceback", WAIT).unwrap();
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

#[test]
#[ignore]
fn help_wraps_a_long_hint_under_its_description_at_80_columns() {
    let mut tui = spawn("help-wrap", 80, 40);
    tui.wait_for("failing now", WAIT).unwrap();
    tui.send("?").unwrap();
    tui.wait_for("On this screen", WAIT).unwrap();
    let screen = tui.screen();
    let first = row_of(&screen, "copy a summary");
    let next = screen.lines().nth(first + 1).unwrap();
    assert!(
        next.contains("runs, failures, logs and links, no source files"),
        "{screen}"
    );
    assert_eq!(
        col_of(&screen, "no source files", "runs,"),
        col_of(&screen, "copy a summary", "copy a summary"),
        "{screen}"
    );
}

#[test]
#[ignore]
fn a_paste_goes_into_the_filter_without_its_line_break() {
    let mut tui = spawn("filter-paste", 120, 30);
    tui.wait_for("failing now", WAIT).unwrap();
    tui.send("/").unwrap();
    tui.wait_for("⏎ keep  Esc cancel", WAIT).unwrap();
    // The line break inside the paste would keep the filter if it counted
    tui.paste("back\rup").unwrap();
    tui.wait_for("/ backup█", WAIT).unwrap();
    tui.wait_for("match \"backup\"", WAIT).unwrap();
}

#[test]
#[ignore]
fn slash_filters_and_ranks_dags() {
    // `wait_for_runs` needs `weather_hourly` on screen, and 30 rows don't reach it
    let mut tui = spawn("filter", 120, 30);
    tui.wait_for("failing now", WAIT).unwrap();
    tui.send("/ backup").unwrap();
    tui.wait_for("match \"backup\"", WAIT).unwrap();
    tui.wait_for("/ backup█", WAIT).unwrap();
    tui.wait_for("⏎ keep  Esc cancel  ↑↓ move  ^U clear", WAIT)
        .unwrap();
    assert_eq!(
        tui.fg_at("backup_nightly"),
        Some(vt100::Color::Idx(0)),
        "the matched letters are highlighted:\n{}",
        tui.screen()
    );
    assert_ne!(
        tui.fg_at("_nightly"),
        Some(vt100::Color::Idx(0)),
        "{}",
        tui.screen()
    );
    let screen = tui.screen();
    assert!(screen.contains("backup_nightly"), "{screen}");
    assert!(!screen.contains("reports_ingest"), "{screen}");
    assert!(!screen.contains("failing now"), "{screen}");
    tui.send("C-u zzz").unwrap();
    tui.wait_for("No DAG matches \"zzz\".", WAIT).unwrap();
    tui.send("C-u backup").unwrap();
    tui.wait_for("/ backup█", WAIT).unwrap();
    tui.wait_for("backup_nightly", WAIT).unwrap();
    tui.send("Enter").unwrap();
    tui.wait_gone("/ backup█", WAIT).unwrap();
    assert!(
        tui.screen().contains("match \"backup\""),
        "{}",
        tui.screen()
    );
    tui.send("Esc").unwrap();
    tui.wait_for("reports_ingest", WAIT).unwrap();
    tui.wait_gone("match \"backup\"", WAIT).unwrap();

    // The first tag is `ops`, which holds no backup DAG
    tui.send("Tab").unwrap();
    tui.wait_gone("reports_ingest", WAIT).unwrap();
    tui.send("/ backup").unwrap();
    tui.wait_for("No DAG matches \"backup\".", WAIT).unwrap();
    tui.wait_for(
        "1 hidden DAG matches. Press Tab to go to \"all\", or press P.",
        WAIT,
    )
    .unwrap();
}

/// Needs the demo Airflow to read `demo/dags` from this checkout.
#[test]
#[ignore]
fn display_names_show_in_their_own_column() {
    let mut tui = spawn("names", 180, 40);
    tui.wait_for("Ingest vendor reports", WAIT).unwrap();
    let screen = tui.screen();
    let name = col_of(&screen, "last 10", "name");
    assert!(name < col_of(&screen, "last 10", "tags"), "{screen}");
    assert_eq!(
        col_of(&screen, "reports_ingest", "Ingest vendor reports"),
        name,
        "{screen}"
    );

    tui.send("/ vendor").unwrap();
    tui.wait_for("match \"vendor\"", WAIT).unwrap();
    let screen = tui.screen();
    assert!(!screen.contains("↳ Ingest vendor reports"), "{screen}");
    assert_eq!(
        tui.fg_at("vendor reports"),
        Some(vt100::Color::Idx(0)),
        "the matched letters are highlighted:\n{screen}"
    );
    assert_ne!(tui.fg_at("Ingest vendor"), Some(vt100::Color::Idx(0)));
}

/// Needs the demo Airflow to read `demo/dags` from this checkout.
#[test]
#[ignore]
fn slash_matches_a_dag_description() {
    let mut tui = spawn("filter-description", 120, 30);
    tui.wait_for("failing now", WAIT).unwrap();
    tui.send("/ backup").unwrap();
    tui.wait_for("match \"backup\"", WAIT).unwrap();
    tui.send("C-u warehouse").unwrap();
    tui.wait_for("↳ Snapshots the warehouse every night", WAIT)
        .unwrap();
    let screen = tui.screen();
    let at = row_of(&screen, "backup_nightly");
    assert!(
        screen
            .lines()
            .nth(at + 1)
            .unwrap()
            .contains("↳ Snapshots the warehouse every night"),
        "{screen}"
    );
}

#[test]
#[ignore]
fn capital_r_shows_only_running_dags() {
    let mut tui = spawn("running", 120, 40);
    tui.wait_for("everything else", WAIT).unwrap();
    tui.wait_for_runs(WAIT).unwrap();
    tui.wait_for("paused_legacy", WAIT).unwrap();
    tui.send("R").unwrap();
    tui.wait_for(" · running only", WAIT).unwrap();
    tui.wait_gone("paused_legacy", WAIT).unwrap();
    tui.send("R").unwrap();
    tui.wait_for("paused_legacy", WAIT).unwrap();
    tui.wait_gone(" · running only", WAIT).unwrap();
}
