#![cfg(feature = "e2e")]
//! Needs the demo Airflow: run `demo/up.sh` first.

use std::path::Path;
use std::time::{Duration, Instant};

use airbud::dev::pty::Tui;

const BIN: &str = env!("CARGO_BIN_EXE_airbud");
const CONFIG: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/demo/airbud.yaml");
const WAIT: Duration = Duration::from_secs(30);

fn spawn(name: &str) -> (Tui, std::path::PathBuf) {
    spawn_wide(name, 140)
}

fn spawn_wide(name: &str, cols: u16) -> (Tui, std::path::PathBuf) {
    spawn_sized(name, cols, 40)
}

fn spawn_sized(name: &str, cols: u16, rows: u16) -> (Tui, std::path::PathBuf) {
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
    (tui, cache)
}

/// Walks the DAG list down to `dag_id`.
fn select(tui: &mut Tui, dag_id: &str) {
    tui.wait_for_runs(WAIT).unwrap();
    for _ in 0..60 {
        if tui.inverse_at(dag_id) == Some(true) {
            break;
        }
        tui.send("Down").unwrap();
        std::thread::sleep(Duration::from_millis(150));
    }
    assert_eq!(tui.inverse_at(dag_id), Some(true), "{}", tui.screen());
}

/// Walks the DAG list down to `dag_id` and opens it.
fn open(tui: &mut Tui, dag_id: &str) {
    select(tui, dag_id);
    tui.send("Enter").unwrap();
    tui.wait_for(&format!("DAGs ▸ {dag_id}"), WAIT).unwrap();
    tui.wait_for_grid_runs(WAIT).unwrap();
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
            .find(|l| l.trim_start_matches(['│', ' ']).starts_with("load_rows"));
        let ok = row.is_some_and(|l| l.trim_end_matches(['│', ' ']).ends_with('✗'));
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
fn a_dag_zoned_by_its_start_date_shows_the_zone_it_runs_in() {
    let (mut tui, cache) = spawn("details-zone");
    open(&mut tui, "pacific_prices");
    tui.wait_for("UTC (runs as America/Los_Angeles)", WAIT)
        .unwrap();
    let _ = std::fs::remove_dir_all(cache);
}

/// The first `HH:MM` on the line, after the DAG name.
fn first_clock(line: &str) -> Option<String> {
    line.split_whitespace()
        .find(|t| {
            t.len() == 5 && t.as_bytes()[2] == b':' && t.replace(':', "").parse::<u32>().is_ok()
        })
        .map(str::to_string)
}

#[test]
#[ignore]
fn dag_view_has_grid_and_panel_boxes() {
    let (mut tui, cache) = spawn_wide("details-boxes", 160);
    open(&mut tui, "reports_ingest");
    tui.wait_for("load_rows", WAIT).unwrap();
    // 160 columns: the grid box and the panel box sit side by side
    let screen = tui.screen();
    let top = screen
        .lines()
        .find(|l| l.starts_with("┌ DAGs ▸ reports_ingest"))
        .unwrap_or_else(|| panic!("{screen}"));
    assert_eq!(top.matches('┌').count(), 2, "{screen}");
    assert!(top.contains("┌ DAG reports_ingest"), "{screen}");
    // The grid box is the one with the focus
    assert_eq!(
        tui.fg_at("┌ DAGs ▸"),
        Some(vt100::Color::Idx(6)),
        "{screen}"
    );
    assert_eq!(
        tui.fg_at("┌ DAG reports_ingest"),
        Some(vt100::Color::Idx(244)),
        "{screen}"
    );
    tui.send("Down").unwrap();
    tui.wait_for("┌ Run 20", WAIT).unwrap();
    tui.send("q").unwrap();
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn the_newest_grid_column_has_the_lists_last_run_time() {
    let (mut tui, cache) = spawn("details-run-time");
    tui.wait_for("failing now", WAIT).unwrap();
    tui.wait_for("weather_hourly", WAIT).unwrap();
    tui.wait_for_runs(WAIT).unwrap();
    let screen = tui.screen();
    let row = screen
        .lines()
        .find(|l| l.contains("weather_hourly"))
        .unwrap()
        .to_string();
    let last_run = first_clock(&row).unwrap_or_else(|| panic!("no last run time: {row}"));
    open(&mut tui, "weather_hourly");
    // The dates row sits above the chart, whose first row says "duration"
    let newest = |screen: &str| {
        let lines: Vec<&str> = screen.lines().collect();
        let bars = lines.iter().position(|l| l.contains("duration"))?;
        let label = lines[bars.checked_sub(1)?]
            .trim_end_matches(['│', ' '])
            .split_whitespace()
            .last()?;
        Some(label.to_string())
    };
    let deadline = std::time::Instant::now() + WAIT;
    while newest(&tui.screen()).is_none() {
        assert!(std::time::Instant::now() < deadline, "{}", tui.screen());
        std::thread::sleep(Duration::from_millis(100));
    }
    let screen = tui.screen();
    assert_eq!(newest(&screen).unwrap(), last_run, "{screen}");
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn the_details_header_shows_the_tags_without_hidden_ones() {
    let (mut tui, cache) = spawn("details-tags");
    open(&mut tui, "reports_ingest");
    tui.wait_for("tags reports", WAIT).unwrap();
    let screen = tui.screen();
    let header = screen
        .lines()
        .find(|l| l.contains("DAGs ▸ reports_ingest"))
        .unwrap();
    assert!(header.contains("tags reports "), "{header}");
    assert!(!header.contains("DEMO-"), "{header}");
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn mapped_fanout_lists_instances_in_the_panel() {
    let (mut tui, cache) = spawn_wide("details-mapped", 170);
    open(&mut tui, "mapped_fanout");
    tui.wait_for("1✗/12", WAIT).unwrap();
    tui.wait_for("process [ ]", WAIT).unwrap();
    tui.send("Down Down").unwrap();
    tui.wait_for("Instances · Tab to pick", WAIT).unwrap();
    tui.wait_for("item=1", WAIT).unwrap();
    tui.send("Tab").unwrap();
    // The list cursor starts on the first failed instance, 6
    tui.wait_for("Tab error  Esc back", WAIT).unwrap();
    tui.send("Down Enter").unwrap();
    tui.wait_for("· instance 7 · item=8", WAIT).unwrap();
    tui.wait_gone("Instances · Tab to pick", WAIT).unwrap();
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn bars_show_mapped_instances_under_the_task() {
    let (mut tui, cache) = spawn_wide("details-bars", 170);
    open(&mut tui, "mapped_fanout");
    tui.wait_for("process [ ]", WAIT).unwrap();
    tui.send("b").unwrap();
    tui.wait_for("0 item=1", WAIT).unwrap();
    tui.send("Down Down Down").unwrap();
    tui.wait_for("· instance 0 · item=1", WAIT).unwrap();
    tui.wait_for("Label", WAIT).unwrap();
    tui.send("b").unwrap();
    tui.wait_gone("0 item=1", WAIT).unwrap();
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn bars_replace_squares_for_a_retried_task() {
    let (mut tui, cache) = spawn_wide("details-bars-retry", 170);
    open(&mut tui, "retry_demo");
    tui.wait_for("│ fetch ", WAIT).unwrap();
    tui.send("b").unwrap();
    let start = Instant::now();
    loop {
        let screen = tui.screen();
        let row = screen
            .lines()
            .find(|l| l.contains("│ fetch "))
            .unwrap_or_default();
        if !row.contains('■') && row.chars().any(|c| "█▏▎▍▌▋▊▉".contains(c)) {
            break;
        }
        assert!(
            start.elapsed() < WAIT,
            "no bars in the fetch row:\n{screen}"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn mapped_list_takes_the_grids_place_in_a_short_terminal() {
    let cache =
        std::env::temp_dir().join(format!("airbud-e2e-mapped-short-{}", std::process::id()));
    std::fs::create_dir_all(&cache).unwrap();
    let arg = cache.to_string_lossy().into_owned();
    let mut tui = Tui::spawn(
        Path::new(BIN),
        &["--config", CONFIG, "--cache-dir", &arg],
        100,
        20,
        &[("AIRBUD_DEMO_PASSWORD", "admin")],
    )
    .unwrap();
    // The DAG list's runs marker is below the fold at 20 rows, so filter to the DAG
    tui.wait_for("mapped_fanout", WAIT).unwrap();
    tui.send("/ m a p p e d _ f a n o u t Enter Enter").unwrap();
    tui.wait_for("DAGs ▸ mapped_fanout", WAIT).unwrap();
    tui.wait_for_grid_runs(WAIT).unwrap();
    tui.wait_for("process [ ]", WAIT).unwrap();
    tui.send("Down Down").unwrap();
    std::thread::sleep(Duration::from_millis(500));
    assert!(!tui.screen().contains("Instances"), "{}", tui.screen());
    tui.send("Tab").unwrap();
    tui.wait_for("Instances · Tab to pick", WAIT).unwrap();
    tui.wait_for("item=1", WAIT).unwrap();
    let screen = tui.screen();
    assert!(!screen.contains("Tab to scroll"), "{screen}");
    assert!(screen.contains("PgUp/PgDn page"), "{screen}");
    // Twelve rows do not fit: End scrolls the heading away, Home brings it back
    tui.send("End").unwrap();
    tui.wait_for("item=12", WAIT).unwrap();
    tui.wait_gone("Instances · Tab to pick", WAIT).unwrap();
    tui.send("Home").unwrap();
    tui.wait_for("Instances · Tab to pick", WAIT).unwrap();
    tui.send("Esc").unwrap();
    tui.wait_gone("Instances · Tab to pick", WAIT).unwrap();
    let _ = std::fs::remove_dir_all(cache);
}

/// Opens `reports_ingest` and moves to the newest run's `load_rows` cell, which failed.
fn on_failed_load_rows(name: &str) -> (Tui, std::path::PathBuf) {
    let (mut tui, cache) = spawn(name);
    to_failed_load_rows(&mut tui);
    (tui, cache)
}

fn to_failed_load_rows(tui: &mut Tui) {
    open(tui, "reports_ingest");
    tui.wait_for("load_rows", WAIT).unwrap();
    let found = (0..100).any(|_| {
        let screen = tui.screen();
        let row = screen
            .lines()
            .find(|l| l.trim_start_matches(['│', ' ']).starts_with("load_rows"));
        let ok = row.is_some_and(|l| l.trim_end_matches(['│', ' ']).ends_with('✗'));
        if !ok {
            std::thread::sleep(Duration::from_millis(200));
        }
        ok
    });
    assert!(found, "{}", tui.screen());
    tui.send("Down Down Down").unwrap();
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
    assert!(
        screen.contains("┌ Run 20") && screen.contains(" · load_rows"),
        "{screen}"
    );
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
    tui.wait_for("lib/db_helpers.py", WAIT).unwrap();
    tui.send("Esc").unwrap();
    tui.wait_gone("▸ code", WAIT).unwrap();
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn code_view_has_source_and_imports_boxes() {
    let (mut tui, cache) = spawn_wide("details-code-boxes", 120);
    open(&mut tui, "reports_ingest");
    tui.send("c").unwrap();
    tui.wait_for("matches your local copy", WAIT).unwrap();
    tui.wait_for("lib/db_helpers.py", WAIT).unwrap();
    let screen = tui.screen();
    let top = screen
        .lines()
        .find(|l| l.starts_with("┌ DAGs ▸ reports_ingest ▸ code"))
        .unwrap_or_else(|| panic!("{screen}"));
    assert_eq!(top.matches('┌').count(), 2, "{screen}");
    assert!(top.contains("┌ Local imports"), "{screen}");
    let cyan = Some(vt100::Color::Idx(6));
    let gray = Some(vt100::Color::Idx(244));
    assert_eq!(tui.fg_at("┌ DAGs ▸"), cyan, "{screen}");
    assert_eq!(tui.fg_at("┌ Local imports"), gray, "{screen}");
    tui.send("Tab").unwrap();
    for _ in 0..50 {
        if tui.fg_at("┌ Local imports") == cyan {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(tui.fg_at("┌ Local imports"), cyan, "{}", tui.screen());
    assert_eq!(tui.fg_at("┌ DAGs ▸"), gray, "{}", tui.screen());
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn code_view_highlights_python() {
    let (mut tui, cache) = spawn_wide("details-code-highlight", 120);
    open(&mut tui, "reports_ingest");
    tui.send("c").unwrap();
    tui.wait_for("matches your local copy", WAIT).unwrap();
    let magenta = Some(vt100::Color::Idx(5));
    let blue = Some(vt100::Color::Idx(4));
    // The source shows plain at once; the colors follow
    let colored = (0..150).any(|_| {
        let done = tui.fg_at("def extract") == magenta;
        if !done {
            std::thread::sleep(Duration::from_millis(200));
        }
        done
    });
    let screen = tui.screen();
    assert!(colored, "{screen}");
    assert_eq!(tui.fg_at("extract():"), blue, "{screen}");
    let _ = std::fs::remove_dir_all(cache);
}

/// The app on a scratch config with two instances, `demo` and `demo2`, both on the demo Airflow.
fn spawn_two(name: &str) -> (Tui, std::path::PathBuf) {
    let cache = std::env::temp_dir().join(format!("airbud-e2e-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&cache).unwrap();
    let config = cache.join("two.yaml");
    let instance = |name: &str| {
        format!(
            "  - name: {name}\n    kind: airflow\n    url: http://127.0.0.1:18080\n    username: admin\n    password_env: AIRBUD_DEMO_PASSWORD\n"
        )
    };
    std::fs::write(
        &config,
        format!("instances:\n{}{}", instance("demo"), instance("demo2")),
    )
    .unwrap();
    let arg = cache.to_string_lossy().into_owned();
    let tui = Tui::spawn(
        Path::new(BIN),
        &["--config", &config.to_string_lossy(), "--cache-dir", &arg],
        140,
        40,
        &[("AIRBUD_DEMO_PASSWORD", "admin")],
    )
    .unwrap();
    (tui, cache)
}

#[test]
#[ignore]
fn i_on_the_code_screen_switches_instance_and_keeps_the_code() {
    let (mut tui, cache) = spawn_two("switch-code");
    open(&mut tui, "reports_ingest");
    tui.send("c").unwrap();
    tui.wait_for("DAGs ▸ reports_ingest ▸ code", WAIT).unwrap();
    assert!(!tui.screen().contains("demo2"), "{}", tui.screen());
    tui.send("i").unwrap();
    tui.wait_for("demo2", WAIT).unwrap();
    tui.wait_for("DAGs ▸ reports_ingest ▸ code", WAIT).unwrap();
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn i_on_the_log_screen_switches_instance_and_keeps_the_log() {
    let (mut tui, cache) = spawn_two("switch-log");
    to_failed_load_rows(&mut tui);
    tui.wait_for("Try number", WAIT).unwrap();
    tui.send("L").unwrap();
    tui.wait_for("DAGs ▸ reports_ingest ▸", WAIT).unwrap();
    tui.wait_for("▸ load_rows ▸ try", WAIT).unwrap();
    assert!(!tui.screen().contains("demo2"), "{}", tui.screen());
    tui.send("i").unwrap();
    tui.wait_for("demo2", WAIT).unwrap();
    tui.wait_for("▸ load_rows ▸ try", WAIT).unwrap();
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn switching_instance_keeps_the_open_dag() {
    let (mut tui, cache) = spawn_two("switch");
    open(&mut tui, "reports_ingest");
    tui.wait_for("load_rows", WAIT).unwrap();
    tui.send("i").unwrap();
    tui.wait_for("demo2", WAIT).unwrap();
    tui.wait_for("DAGs ▸ reports_ingest", WAIT).unwrap();
    tui.wait_for("load_rows", WAIT).unwrap();
    assert!(!tui.screen().contains("isn't on"), "{}", tui.screen());
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn the_panel_keeps_its_scroll_hint_when_the_title_is_long() {
    let cache = std::env::temp_dir().join(format!("airbud-e2e-panel-hint-{}", std::process::id()));
    std::fs::create_dir_all(&cache).unwrap();
    let arg = cache.to_string_lossy().into_owned();
    let mut tui = Tui::spawn(
        Path::new(BIN),
        &["--config", CONFIG, "--cache-dir", &arg],
        50,
        24,
        &[("AIRBUD_DEMO_PASSWORD", "admin")],
    )
    .unwrap();
    tui.wait_for("↳ load_rows", WAIT).unwrap();
    for _ in 0..60 {
        if tui.inverse_at("reports_ingest") == Some(true) {
            break;
        }
        tui.send("Down").unwrap();
        std::thread::sleep(Duration::from_millis(150));
    }
    tui.send("Enter").unwrap();
    tui.wait_for("│ extract", WAIT).unwrap();
    tui.wait_for_grid_runs(WAIT).unwrap();
    tui.send("Down Down Down").unwrap();
    // 50 columns cut the title to `· load_r…`, loaded or not, once the scroll hint shows
    tui.wait_for("· load_r", WAIT).unwrap();
    tui.wait_for("Try number", WAIT).unwrap();
    let screen = tui.screen();
    let top = screen
        .lines()
        .find(|l| l.starts_with("┌ Run "))
        .unwrap_or_else(|| panic!("{screen}"));
    assert!(top.contains('…'), "{screen}");
    assert!(top.ends_with(" Tab to scroll ┐"), "{screen}");
    let _ = std::fs::remove_dir_all(cache);
}

/// The failing count on `name`'s row of the startup panel.
fn failing_on(screen: &str, name: &str) -> Option<usize> {
    let row = screen.lines().find(|l| l.contains(&format!("✓ {name} ")))?;
    row.split(", ")
        .nth(1)?
        .split_whitespace()
        .next()?
        .parse()
        .ok()
}

#[test]
#[ignore]
fn a_switch_shows_the_failure_lines_of_the_other_instance_soon() {
    let (mut tui, cache) = spawn_two("switch-lines");
    tui.wait_for("↳ load_rows", WAIT).unwrap();
    tui.send("S").unwrap();
    // Until its runs come in, demo2 counts only the demo's broken file
    let deadline = Instant::now() + WAIT;
    while failing_on(&tui.screen(), "demo2").is_none_or(|n| n < 2) {
        assert!(Instant::now() < deadline, "{}", tui.screen());
        std::thread::sleep(Duration::from_millis(100));
    }
    tui.send("Esc").unwrap();
    tui.wait_gone("demo2", WAIT).unwrap();
    let pressed = Instant::now();
    tui.send("i").unwrap();
    tui.wait_for("demo2", WAIT).unwrap();
    tui.wait_gone("↳ load_rows", WAIT).unwrap();
    // demo2's first refresh starts 15 s after the switch, so lines by 12 s
    // were asked for by the switch
    let left = Duration::from_secs(12).saturating_sub(pressed.elapsed());
    tui.wait_for("↳ load_rows", left).unwrap();
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn moves_typed_while_the_grid_loads_land_once_it_has() {
    let (mut tui, cache) = spawn("details-typeahead");
    select(&mut tui, "reports_ingest");
    tui.send("Enter Down Down Down").unwrap();
    tui.wait_for("· load_rows", WAIT).unwrap();
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn a_failed_task_shows_its_error_in_a_box_of_its_own() {
    let (mut tui, cache) = spawn_wide("details-error-box", 170);
    open(&mut tui, "retry_demo");
    // The newest run can still be running, so use the one before it
    tui.send("Down Left Down Down").unwrap();
    tui.wait_for("┌ Error · try 2", WAIT).unwrap();
    // The box is narrower than the line, so it wraps
    tui.wait_for("ValueError: publish target rejected the batch", WAIT)
        .unwrap();
    tui.wait_for("retry_demo.py:16 in publish", WAIT).unwrap();
    // The details come first, then the error box
    tui.send("Tab Tab").unwrap();
    tui.wait_for("L log  Tab/Esc back", WAIT).unwrap();
    tui.send("Esc").unwrap();
    tui.wait_gone("L log  Tab/Esc back", WAIT).unwrap();
    tui.wait_for("DAGs ▸ retry_demo", WAIT).unwrap();
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn an_earlier_failed_try_of_a_green_task_shows_its_error() {
    let (mut tui, cache) = spawn_wide("details-error-try", 170);
    open(&mut tui, "retry_demo");
    tui.send("Down Left Down").unwrap();
    tui.wait_for("· fetch", WAIT).unwrap();
    tui.wait_gone("┌ Error", WAIT).unwrap();
    tui.send("[").unwrap();
    tui.wait_for("ConnectionError: price API timed out (try 2 of 3)", WAIT)
        .unwrap();
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn the_run_row_shows_the_first_failed_tasks_error() {
    let (mut tui, cache) = spawn_wide("details-error-run", 170);
    open(&mut tui, "retry_demo");
    tui.send("Down Left").unwrap();
    tui.wait_for("┌ Error · publish · try 2", WAIT).unwrap();
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn the_error_box_follows_the_instance_list_cursor() {
    let (mut tui, cache) = spawn_wide("details-error-mapped", 170);
    open(&mut tui, "mapped_fanout");
    tui.wait_for("process [ ]", WAIT).unwrap();
    tui.send("Down Down").unwrap();
    tui.wait_for("┌ Error · instance 6 · try 1", WAIT).unwrap();
    tui.send("Tab").unwrap();
    tui.wait_for("Tab error  Esc back", WAIT).unwrap();
    tui.wait_for("ValueError: item 7 could not be processed", WAIT)
        .unwrap();
    tui.send("Down").unwrap();
    tui.wait_for("This instance has no error.", WAIT).unwrap();
    tui.send("Up Tab").unwrap();
    tui.wait_for("L log  Tab/Esc back", WAIT).unwrap();
    tui.wait_for("┌ Error · instance 6 · try 1", WAIT).unwrap();
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn a_short_terminal_shows_the_error_row_and_tab_opens_the_box() {
    let cache = std::env::temp_dir().join(format!("airbud-e2e-error-short-{}", std::process::id()));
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
    tui.wait_for("retry_demo", WAIT).unwrap();
    tui.send("/ r e t r y _ d e m o Enter Enter").unwrap();
    tui.wait_for("DAGs ▸ retry_demo", WAIT).unwrap();
    tui.wait_for_grid_runs(WAIT).unwrap();
    tui.send("Down Left Down Down").unwrap();
    tui.wait_for("ValueError: publish target", WAIT).unwrap();
    assert!(!tui.screen().contains("┌ Error"), "{}", tui.screen());
    tui.send("Tab Tab").unwrap();
    tui.wait_for("┌ Error · try 2", WAIT).unwrap();
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn tab_steps_through_the_boxes() {
    let (mut tui, cache) = spawn_wide("details-box-focus", 170);
    open(&mut tui, "retry_demo");
    // The newest run can still be running, so use the one before it
    tui.send("Down Left Down Down").unwrap();
    tui.wait_for("┌ Error · try 2", WAIT).unwrap();
    tui.send("Tab").unwrap();
    tui.wait_for(
        "↑↓ scroll  PgUp/PgDn page  D docs  Tab error  Esc back",
        WAIT,
    )
    .unwrap();
    tui.send("Tab").unwrap();
    tui.wait_for("L log  Tab/Esc back", WAIT).unwrap();
    tui.send("Tab").unwrap();
    tui.wait_for("Tab boxes", WAIT).unwrap();
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn arrows_scroll_the_focused_details_to_the_end() {
    let cache =
        std::env::temp_dir().join(format!("airbud-e2e-details-scroll-{}", std::process::id()));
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
    tui.wait_for("retry_demo", WAIT).unwrap();
    tui.send("/ r e t r y _ d e m o Enter Enter").unwrap();
    tui.wait_for("DAGs ▸ retry_demo", WAIT).unwrap();
    tui.wait_for_grid_runs(WAIT).unwrap();
    tui.wait_for("Runs shown", WAIT).unwrap();
    tui.send("Tab End").unwrap();
    tui.wait_for("DAG docs", WAIT).unwrap();
    tui.wait_gone("Runs shown", WAIT).unwrap();
    tui.send("Home").unwrap();
    tui.wait_for("Runs shown", WAIT).unwrap();
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn a_picked_instance_keeps_the_details_focus_until_the_grid() {
    let (mut tui, cache) = spawn_wide("details-pick-focus", 170);
    open(&mut tui, "mapped_fanout");
    tui.wait_for("process [ ]", WAIT).unwrap();
    tui.send("Down Down").unwrap();
    tui.wait_for("┌ Error · instance 6 · try 1", WAIT).unwrap();
    tui.send("Tab").unwrap();
    tui.wait_for("Tab error  Esc back", WAIT).unwrap();
    tui.send("Enter").unwrap();
    // The details show instance 6 and keep the focus
    tui.wait_for("· instance 6 · item=7", WAIT).unwrap();
    tui.wait_gone("Instances · Tab to pick", WAIT).unwrap();
    tui.wait_for(
        "↑↓ scroll  PgUp/PgDn page  D docs  Tab error  Esc back",
        WAIT,
    )
    .unwrap();
    tui.send("Tab").unwrap();
    tui.wait_for("L log  Tab/Esc back", WAIT).unwrap();
    tui.send("BackTab").unwrap();
    tui.wait_for(
        "↑↓ scroll  PgUp/PgDn page  D docs  Tab error  Esc back",
        WAIT,
    )
    .unwrap();
    assert!(
        !tui.screen().contains("Instances · Tab to pick"),
        "{}",
        tui.screen()
    );
    // Back to the grid, then Tab brings the list back
    tui.send("Esc").unwrap();
    tui.wait_for("Tab boxes", WAIT).unwrap();
    tui.send("Tab").unwrap();
    tui.wait_for("⏎ pick", WAIT).unwrap();
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn dag_params_show_one_name_and_default_per_line() {
    let (mut tui, cache) = spawn_sized("details-params", 140, 80);
    open(&mut tui, "manual_with_params");
    tui.wait_for("Params", WAIT).unwrap();
    let screen = tui.screen();
    for line in [
        "Params                          batch_size: 100",
        "customer: acme",
        "mode: fast",
    ] {
        assert!(screen.contains(line), "{line:?} missing:\n{screen}");
    }
    assert!(!screen.contains("__class"), "{screen}");
    let _ = std::fs::remove_dir_all(cache);
}
