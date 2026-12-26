#![cfg(feature = "e2e")]
//! Needs the demo Airflow: run `demo/up.sh` first.

use std::path::Path;
use std::time::{Duration, Instant};

use airbud::dev::pty::{DEMO_RUNS_WAIT, Tui};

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

/// Moves the DAG list cursor onto `dag_id` once the runs have ordered the list.
fn select(tui: &mut Tui, dag_id: &str) {
    tui.wait_for_runs(DEMO_RUNS_WAIT).unwrap();
    tui.select_dag(dag_id, WAIT).unwrap();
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
fn a_dag_zoned_by_its_start_date_shows_the_zone_it_runs_in() {
    let (mut tui, cache) = spawn("details-zone");
    open(&mut tui, "pacific_prices");
    tui.wait_for("UTC (runs as America/Los_Angeles)", WAIT)
        .unwrap();
    let _ = std::fs::remove_dir_all(cache);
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
        format!(
            "show_splash: never\ninstances:\n{}{}",
            instance("demo"),
            instance("demo2")
        ),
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
fn moves_typed_while_the_grid_loads_land_once_it_has() {
    let (mut tui, cache) = spawn("details-typeahead");
    select(&mut tui, "reports_ingest");
    tui.send("Enter Down Down Down").unwrap();
    tui.wait_for("· load_rows", WAIT).unwrap();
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
    tui.wait_for_runs(DEMO_RUNS_WAIT).unwrap();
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
