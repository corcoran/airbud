#![cfg(feature = "e2e")]
//! Runs the app against a fake Airflow whose state never changes, for checks
//! that need a DAG to be failing, or need a run that is not running.

#[path = "support/fixed_airflow.rs"]
mod fixed_airflow;

use std::path::{Path, PathBuf};
use std::time::Duration;

use airbud::dev::pty::Tui;
use wiremock::MockServer;

const BIN: &str = env!("CARGO_BIN_EXE_airbud");
const WAIT: Duration = Duration::from_secs(10);

struct App {
    tui: Tui,
    dir: PathBuf,
    _server: MockServer,
    _runtime: tokio::runtime::Runtime,
}

impl Drop for App {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// The app against a new fake, with one instance per name.
fn app(name: &str, names: &[&str], cols: u16, rows: u16, env: &[(&str, &str)]) -> App {
    app_with(name, names, cols, rows, env, "")
}

/// Like `app`, with `extra` lines at the end of the config.
fn app_with(
    name: &str,
    names: &[&str],
    cols: u16,
    rows: u16,
    env: &[(&str, &str)],
    extra: &str,
) -> App {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let server = fixed_airflow::start(&runtime);
    let dir = std::env::temp_dir().join(format!("airbud-e2e-fixed-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let config = fixed_airflow::config(&dir, &server.uri(), names, extra);
    launch(dir, config, server, runtime, cols, rows, env)
}

/// One instance named `fixed`, logged in as `username`, with `instance_lines`
/// added to its block.
fn app_as(name: &str, username: &str, instance_lines: &str) -> App {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let server = fixed_airflow::start(&runtime);
    let dir = std::env::temp_dir().join(format!("airbud-e2e-fixed-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let config = fixed_airflow::config_as(
        &dir,
        &server.uri(),
        &["fixed"],
        username,
        instance_lines,
        "",
    );
    launch(dir, config, server, runtime, 120, 30, &[])
}

fn launch(
    dir: PathBuf,
    config: PathBuf,
    server: MockServer,
    runtime: tokio::runtime::Runtime,
    cols: u16,
    rows: u16,
    env: &[(&str, &str)],
) -> App {
    let cache = dir.join("cache");
    std::fs::create_dir_all(&cache).unwrap();
    let tui = Tui::spawn(
        Path::new(BIN),
        &[
            "--config",
            &config.to_string_lossy(),
            "--cache-dir",
            &cache.to_string_lossy(),
        ],
        cols,
        rows,
        env,
    )
    .unwrap();
    App {
        tui,
        dir,
        _server: server,
        _runtime: runtime,
    }
}

fn spawn(name: &str, cols: u16, rows: u16) -> App {
    app(name, &["fixed"], cols, rows, &[])
}

fn row_of(screen: &str, needle: &str) -> usize {
    screen
        .lines()
        .position(|l| l.contains(needle))
        .unwrap_or_else(|| panic!("{needle:?} missing:\n{screen}"))
}

#[test]
fn failing_dags_come_first() {
    let mut app = spawn("failing-first", 120, 40);
    let tui = &mut app.tui;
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
fn a_failing_dags_error_sits_under_it() {
    let mut app = spawn("retry-error", 140, 40);
    let tui = &mut app.tui;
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

/// Selects `dag_id` and opens it.
fn open(tui: &mut Tui, dag_id: &str) {
    tui.select_dag(dag_id, WAIT).unwrap();
    tui.send("Enter").unwrap();
    tui.wait_for(&format!("DAGs ▸ {dag_id}"), WAIT).unwrap();
    tui.wait_for_grid_runs(WAIT).unwrap();
}

fn first_clock(line: &str) -> Option<String> {
    line.split_whitespace()
        .find(|t| {
            t.len() == 5 && t.as_bytes()[2] == b':' && t.replace(':', "").parse::<u32>().is_ok()
        })
        .map(str::to_string)
}

#[test]
fn the_newest_grid_column_has_the_lists_last_run_time() {
    let mut app = spawn("run-time", 140, 40);
    let tui = &mut app.tui;
    tui.wait_for("failing now", WAIT).unwrap();
    tui.wait_for_runs(WAIT).unwrap();
    let screen = tui.screen();
    let row = screen
        .lines()
        .find(|l| l.contains("weather_hourly"))
        .unwrap()
        .to_string();
    let last_run = first_clock(&row).unwrap_or_else(|| panic!("no last run time: {row}"));
    open(tui, "weather_hourly");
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
}

#[test]
fn the_panel_keeps_its_scroll_hint_when_the_title_is_long() {
    let mut app = spawn("panel-hint", 50, 24);
    let tui = &mut app.tui;
    tui.wait_for("↳ load_rows", WAIT).unwrap();
    open(tui, "reports_ingest");
    tui.wait_for("│ extract", WAIT).unwrap();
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
fn a_switch_shows_the_failure_lines_of_the_other_instance_soon() {
    let mut app = app("switch-lines", &["fixed", "fixed2"], 140, 40, &[]);
    let tui = &mut app.tui;
    tui.wait_for("↳ load_rows", WAIT).unwrap();
    tui.send("S").unwrap();
    // Until its runs come in, fixed2 counts only the broken file
    let deadline = std::time::Instant::now() + WAIT;
    while failing_on(&tui.screen(), "fixed2").is_none_or(|n| n < 2) {
        assert!(std::time::Instant::now() < deadline, "{}", tui.screen());
        std::thread::sleep(Duration::from_millis(100));
    }
    tui.send("Esc").unwrap();
    tui.wait_gone("fixed2", WAIT).unwrap();
    let pressed = std::time::Instant::now();
    tui.send("i").unwrap();
    tui.wait_for("fixed2", WAIT).unwrap();
    tui.wait_gone("↳ load_rows", WAIT).unwrap();
    // fixed2's first refresh starts 15 s after the switch, so lines by 12 s
    // were asked for by the switch
    let left = Duration::from_secs(12).saturating_sub(pressed.elapsed());
    tui.wait_for("↳ load_rows", left).unwrap();
}

/// From the DAG list to the log of `reports_ingest`'s failed `load_rows`.
fn open_failed_log(tui: &mut Tui) {
    tui.wait_for("↳ load_rows", WAIT).unwrap();
    open(tui, "reports_ingest");
    tui.wait_for("│ extract", WAIT).unwrap();
    tui.send("Down Down Down").unwrap();
    tui.wait_for("· load_rows", WAIT).unwrap();
    tui.wait_for("Try number", WAIT).unwrap();
    tui.send("L").unwrap();
    tui.wait_for("line 1 of", WAIT).unwrap();
}

#[test]
fn n_jumps_to_error_and_enter_opens_editor() {
    let dir = std::env::temp_dir().join(format!("airbud-e2e-fixed-editor-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let args_file = dir.join("args.txt");
    let editor = dir.join("editor.sh");
    std::fs::write(
        &editor,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\n",
            args_file.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&editor, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    let editor_path = editor.to_string_lossy().into_owned();
    let mut app = app(
        "editor-app",
        &["fixed"],
        140,
        40,
        &[("VISUAL", &editor_path), ("EDITOR", &editor_path)],
    );
    let tui = &mut app.tui;
    open_failed_log(tui);
    tui.wait_for("▸ try 1", WAIT).unwrap();
    tui.wait_for("Starting attempt 1 of 1", WAIT).unwrap();
    assert!(!tui.screen().contains("ValueError"), "{}", tui.screen());

    tui.send("n").unwrap();
    tui.wait_for("ValueError", WAIT).unwrap();
    assert!(
        tui.screen().contains("Task failed with exception"),
        "{}",
        tui.screen()
    );

    // ERROR line, Traceback, then the ValueError line; the db_helpers.py frame is two lines above it
    tui.send("n n Up Up").unwrap();
    tui.wait_for("line 2, in insert_rows", WAIT).unwrap();
    tui.send("Enter").unwrap();
    let args = (0..100)
        .find_map(|_| match std::fs::read_to_string(&args_file) {
            Ok(text) if !text.is_empty() => Some(text),
            _ => {
                std::thread::sleep(Duration::from_millis(100));
                None
            }
        })
        .unwrap_or_else(|| panic!("the editor did not run. Screen:\n{}", tui.screen()));
    let lines: Vec<&str> = args.lines().collect();
    assert_eq!(lines[0], "+2", "{args}");
    assert!(lines[1].ends_with("demo/dags/lib/db_helpers.py"), "{args}");
    tui.wait_for("▸ try 1", WAIT).unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn ctrl_c_in_the_pager_keeps_the_app_and_removes_the_temp_file() {
    let mut app = app("pager", &["fixed"], 140, 40, &[("PAGER", "less -R")]);
    let cache = app.dir.join("cache");
    let tui = &mut app.tui;
    open_failed_log(tui);
    tui.wait_for("Starting attempt 1 of 1", WAIT).unwrap();

    let temp_files = || {
        std::fs::read_dir(&cache)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().starts_with("log-"))
            .count()
    };
    tui.send("o").unwrap();
    tui.wait_gone("n/N next/prev", WAIT).unwrap();
    assert_eq!(temp_files(), 1, "the pager reads a temp file");
    // The app's screen goes before the pager starts. A key sent before the
    // pager draws the log can kill it or reach the app instead.
    tui.wait_for("Starting attempt 1 of 1", WAIT).unwrap();

    tui.send("C-c").unwrap();
    std::thread::sleep(Duration::from_millis(500));
    assert!(
        !tui.screen().contains("n/N next/prev"),
        "less should still be showing:\n{}",
        tui.screen()
    );
    tui.send("q").unwrap();
    tui.wait_for("n/N next/prev", WAIT).unwrap();
    assert_eq!(temp_files(), 0);

    // Still alive and responding
    tui.send("Esc").unwrap();
    tui.wait_for("DAGs ▸ reports_ingest", WAIT).unwrap();
}

#[test]
fn the_log_at_80_by_24_keeps_its_state_and_line_count() {
    let mut app = spawn("log-80", 80, 24);
    let tui = &mut app.tui;
    open_failed_log(tui);
    tui.wait_for("failed after", WAIT).unwrap();

    let screen = tui.screen();
    let title = screen
        .lines()
        .find(|l| l.starts_with("┌ DAGs ▸ reports_ingest"))
        .unwrap();
    assert!(title.contains(" failed after "), "{screen}");
    // The first line holds no file, so the hint row has only the count
    let hint = screen
        .lines()
        .find(|l| l.contains(" line 1 of ") && l.starts_with('│'))
        .unwrap();
    assert!(
        hint.trim_start_matches(['│', ' '])
            .starts_with("line 1 of "),
        "{screen}"
    );
    assert!(hint.ends_with(" │"), "{screen}");

    // A finished task stops following after one poll, so either can be on screen.
    tui.send("f").unwrap();
    let following = |screen: &str| {
        screen.lines().any(|l| {
            l.starts_with("┌ DAGs ▸ reports_ingest")
                && l.contains(" failed after ")
                && l.ends_with(" · following ┐")
        })
    };
    let seen = (0..100).any(|_| {
        let screen = tui.screen();
        let ok = following(&screen) || screen.contains("Follow is off.");
        if !ok {
            std::thread::sleep(Duration::from_millis(20));
        }
        ok
    });
    assert!(seen, "{}", tui.screen());
}

#[test]
fn the_hint_says_where_a_name_only_line_points() {
    let mut app = spawn("log-named", 200, 40);
    let tui = &mut app.tui;
    open_failed_log(tui);

    // `{taskinstance.py:N}` takes its path from the traceback; other lines leave the hint blank
    let mut saw_named = false;
    for _ in 0..40 {
        let screen = tui.screen();
        assert!(!screen.contains("underlined paths map to"), "{screen}");
        assert!(!screen.contains("neither this log"), "{screen}");
        let hint = screen
            .lines()
            .find(|l| l.contains("taskinstance.py has no local copy"));
        if let Some(hint) = hint {
            assert!(!hint.contains("its path"), "{hint}");
            saw_named = true;
            break;
        }
        tui.send("Down").unwrap();
        std::thread::sleep(Duration::from_millis(150));
    }
    assert!(saw_named, "{}", tui.screen());
}

/// The rows of log text on screen: between the title and the rule under the text.
fn log_body(screen: &str) -> Vec<&str> {
    let lines: Vec<&str> = screen.lines().collect();
    let title = lines
        .iter()
        .position(|l| l.starts_with("┌ DAGs ▸ reports_ingest ▸"))
        .unwrap();
    let rule = (title + 1..lines.len())
        .find(|&i| lines[i].starts_with("│ ─"))
        .unwrap();
    lines[title + 1..rule].to_vec()
}

#[test]
fn ctrl_d_and_ctrl_u_move_half_as_far_as_the_page_keys() {
    let mut app = spawn("log-half", 100, 40);
    let tui = &mut app.tui;
    open_failed_log(tui);
    // Cut mode shows one line per row
    tui.send("w").unwrap();
    tui.wait_for("…", WAIT).unwrap();

    // The page keys move one line less than the lines on screen
    let half = (log_body(&tui.screen()).len() - 1).div_ceil(2);
    assert!(half > 2, "{}", tui.screen());
    tui.send("C-d").unwrap();
    tui.wait_for(&format!("line {} of", 1 + half), WAIT)
        .unwrap();
    tui.send("C-u").unwrap();
    tui.wait_for("line 1 of", WAIT).unwrap();
    tui.send("?").unwrap();
    tui.wait_for("^U/^D half", WAIT).unwrap();
}

#[test]
fn long_lines_wrap_and_w_cuts_them() {
    let mut app = spawn("log-wrap", 80, 30);
    let tui = &mut app.tui;
    open_failed_log(tui);
    tui.wait_for("▸ try 1", WAIT).unwrap();

    tui.wait_for("attempt 1 of 1", WAIT).unwrap();
    tui.send("w").unwrap();
    tui.wait_gone("attempt 1 of 1", WAIT).unwrap();
    assert!(tui.screen().contains('…'), "{}", tui.screen());

    // Cut, the cursor line slides left to show its match
    tui.send("/ attempt").unwrap();
    tui.wait_for("/ attempt█", WAIT).unwrap();
    let screen = tui.screen();
    let cursor = screen
        .lines()
        .find(|l| l.contains("attempt") && !l.contains("/ attempt"))
        .unwrap_or_else(|| panic!("{screen}"));
    assert!(
        cursor.trim_start_matches(['│', ' ']).starts_with('…'),
        "{screen}"
    );
    tui.send("Esc").unwrap();
    tui.wait_gone("/ attempt", WAIT).unwrap();
    tui.send("w").unwrap();
    tui.wait_for("attempt 1 of 1", WAIT).unwrap();
}

#[test]
fn slash_finds_text_and_n_steps_with_a_count() {
    let mut app = spawn("log-search", 80, 24);
    let tui = &mut app.tui;
    open_failed_log(tui);

    // `/` then Esc leaves the window where it was
    tui.send("Down Down Down Down Down Down").unwrap();
    tui.wait_for("line 7 of", WAIT).unwrap();
    let before = tui.screen();
    tui.send("/").unwrap();
    tui.wait_for("⏎ keep  Esc cancel  ^U clear", WAIT).unwrap();
    tui.send("Esc").unwrap();
    tui.wait_gone("⏎ keep  Esc cancel", WAIT).unwrap();
    let after = tui.screen();
    assert_eq!(log_body(&after), log_body(&before), "{after}");
    tui.send("Home").unwrap();
    tui.wait_for("line 1 of", WAIT).unwrap();

    tui.send("/ attempt").unwrap();
    tui.wait_for("/ attempt█", WAIT).unwrap();
    tui.wait_for("⏎ keep  Esc cancel  ^U clear", WAIT).unwrap();
    assert_eq!(
        tui.fg_at("attempt"),
        Some(vt100::Color::Idx(0)),
        "the match is highlighted:\n{}",
        tui.screen()
    );
    assert_eq!(
        tui.inverse_at("attempt"),
        Some(false),
        "the match on the cursor line is not reversed:\n{}",
        tui.screen()
    );
    assert_eq!(
        tui.bg_at("attempt"),
        Some(vt100::Color::Idx(6)),
        "the match on the cursor line is on cyan:\n{}",
        tui.screen()
    );
    tui.send("Enter").unwrap();
    tui.wait_gone("█", WAIT).unwrap();
    tui.wait_for("match 1 of 2", WAIT).unwrap();
    tui.send("n").unwrap();
    tui.wait_for("match 2 of 2", WAIT).unwrap();
    assert!(tui.screen().contains("/ attempt"), "{}", tui.screen());
    tui.send("n").unwrap();
    tui.wait_for("match 1 of 2", WAIT).unwrap();
    assert!(!tui.screen().contains("Back to the"), "{}", tui.screen());

    // `/` over a kept search starts a blank one; Esc puts the kept one back
    tui.send("/").unwrap();
    tui.wait_for("/ █", WAIT).unwrap();
    assert!(!tui.screen().contains("/ attempt"), "{}", tui.screen());
    tui.send("Esc").unwrap();
    tui.wait_for("/ attempt", WAIT).unwrap();
    tui.wait_for("match 1 of 2", WAIT).unwrap();

    tui.send("Esc").unwrap();
    tui.wait_gone("/ attempt", WAIT).unwrap();
    tui.wait_for("line 3 of", WAIT).unwrap();
    assert!(!tui.screen().contains("match"), "{}", tui.screen());

    // Without a search, n steps through errors and wraps after the last one
    tui.send("G").unwrap();
    tui.send("n").unwrap();
    tui.wait_for("ERROR - Task failed", WAIT).unwrap();
    let on_error = (0..50).any(|_| {
        let ok = tui.inverse_at("ERROR - Task failed") == Some(true);
        if !ok {
            std::thread::sleep(Duration::from_millis(100));
        }
        ok
    });
    assert!(
        on_error,
        "the cursor wrapped to the first error:\n{}",
        tui.screen()
    );
    assert!(!tui.screen().contains("Back to the"), "{}", tui.screen());
}

#[test]
fn reports_ingest_grid_shows_failed_load_rows() {
    let mut app = spawn("grid-failed", 140, 40);
    let tui = &mut app.tui;
    tui.wait_for_runs(WAIT).unwrap();
    open(tui, "reports_ingest");
    tui.wait_for("duration", WAIT).unwrap();
    // The newest run is the right-most column of the task row
    tui.wait_until_text(WAIT, |screen| {
        screen
            .lines()
            .find(|l| l.trim_start_matches(['│', ' ']).starts_with("load_rows"))
            .is_some_and(|l| l.trim_end_matches(['│', ' ']).ends_with('✗'))
    })
    .unwrap();
}

/// Opens `reports_ingest` and picks the newest `load_rows`, which failed.
fn to_failed_load_rows(tui: &mut Tui) {
    tui.wait_for_runs(WAIT).unwrap();
    open(tui, "reports_ingest");
    tui.wait_for("│ extract", WAIT).unwrap();
    tui.send("Down Down Down").unwrap();
    tui.wait_for("· load_rows", WAIT).unwrap();
}

#[test]
fn cell_shows_task_instance_fields() {
    let mut app = spawn("cell", 140, 40);
    let tui = &mut app.tui;
    to_failed_load_rows(tui);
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
}

#[test]
fn rendered_templates_open() {
    let mut app = spawn("rendered", 140, 40);
    let tui = &mut app.tui;
    to_failed_load_rows(tui);
    tui.wait_gone("loading the rest", WAIT).unwrap();
    tui.send("R").unwrap();
    tui.wait_for("Rendered templates", WAIT).unwrap();
    tui.wait_for("op_kwargs", WAIT).unwrap();
    tui.send("Esc").unwrap();
    tui.wait_gone("Rendered templates", WAIT).unwrap();
}

#[test]
fn i_on_the_log_screen_switches_instance_and_keeps_the_log() {
    let mut app = app("switch-log", &["fixed", "fixed2"], 140, 40, &[]);
    let tui = &mut app.tui;
    to_failed_load_rows(tui);
    tui.wait_for("Try number", WAIT).unwrap();
    tui.send("L").unwrap();
    tui.wait_for("DAGs ▸ reports_ingest ▸", WAIT).unwrap();
    tui.wait_for("▸ load_rows ▸ try", WAIT).unwrap();
    assert!(!tui.screen().contains("fixed2"), "{}", tui.screen());
    tui.send("i").unwrap();
    tui.wait_for("fixed2", WAIT).unwrap();
    tui.wait_for("▸ load_rows ▸ try", WAIT).unwrap();
}

/// Opens `retry_demo`, whose runs all fail at `publish` on try 2 after
/// `fetch` passed on try 3.
fn open_retry_demo(tui: &mut Tui) {
    tui.wait_for_runs(WAIT).unwrap();
    open(tui, "retry_demo");
}

#[test]
fn a_failed_task_shows_its_error_in_a_box_of_its_own() {
    let mut app = spawn("error-box", 170, 40);
    let tui = &mut app.tui;
    open_retry_demo(tui);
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
}

#[test]
fn an_earlier_failed_try_of_a_green_task_shows_its_error() {
    let mut app = spawn("error-try", 170, 40);
    let tui = &mut app.tui;
    open_retry_demo(tui);
    tui.send("Down Left Down").unwrap();
    tui.wait_for("· fetch", WAIT).unwrap();
    tui.wait_gone("┌ Error", WAIT).unwrap();
    tui.send("[").unwrap();
    tui.wait_for("ConnectionError: price API timed out (try 2 of 3)", WAIT)
        .unwrap();
}

#[test]
fn the_run_row_shows_the_first_failed_tasks_error() {
    let mut app = spawn("error-run", 170, 40);
    let tui = &mut app.tui;
    open_retry_demo(tui);
    tui.send("Down Left").unwrap();
    tui.wait_for("┌ Error · publish · try 2", WAIT).unwrap();
}

#[test]
fn a_short_terminal_shows_the_error_row_and_tab_opens_the_box() {
    let mut app = spawn("error-short", 100, 24);
    let tui = &mut app.tui;
    tui.wait_for("retry_demo", WAIT).unwrap();
    tui.send("/ r e t r y _ d e m o Enter Enter").unwrap();
    tui.wait_for("DAGs ▸ retry_demo", WAIT).unwrap();
    tui.wait_for_grid_runs(WAIT).unwrap();
    tui.send("Down Left Down Down").unwrap();
    tui.wait_for("ValueError: publish target", WAIT).unwrap();
    assert!(!tui.screen().contains("┌ Error"), "{}", tui.screen());
    tui.send("Tab Tab").unwrap();
    tui.wait_for("┌ Error · try 2", WAIT).unwrap();
}

#[test]
fn tab_steps_through_the_boxes() {
    let mut app = spawn("box-focus", 170, 40);
    let tui = &mut app.tui;
    open_retry_demo(tui);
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
}

fn open_mapped(tui: &mut Tui) {
    tui.wait_for_runs(WAIT).unwrap();
    open(tui, "mapped_fanout");
    tui.wait_for("process [ ]", WAIT).unwrap();
}

#[test]
fn mapped_fanout_lists_instances_in_the_panel() {
    let mut app = spawn("mapped", 170, 40);
    let tui = &mut app.tui;
    open_mapped(tui);
    tui.wait_for("1✗/12", WAIT).unwrap();
    tui.send("Down Down").unwrap();
    tui.wait_for("Instances · Tab to pick", WAIT).unwrap();
    tui.wait_for("item=1", WAIT).unwrap();
    tui.send("Tab").unwrap();
    // The list cursor starts on the first failed instance, 6
    tui.wait_for("Tab error  Esc back", WAIT).unwrap();
    tui.send("Down Enter").unwrap();
    tui.wait_for("· instance 7 · item=8", WAIT).unwrap();
    tui.wait_gone("Instances · Tab to pick", WAIT).unwrap();
}

#[test]
fn bars_show_mapped_instances_under_the_task() {
    let mut app = spawn("bars", 170, 40);
    let tui = &mut app.tui;
    open_mapped(tui);
    tui.send("b").unwrap();
    tui.wait_for("0 item=1", WAIT).unwrap();
    tui.send("Down Down Down").unwrap();
    tui.wait_for("· instance 0 · item=1", WAIT).unwrap();
    tui.wait_for("Label", WAIT).unwrap();
    tui.send("b").unwrap();
    tui.wait_gone("0 item=1", WAIT).unwrap();
}

#[test]
fn mapped_list_takes_the_grids_place_in_a_short_terminal() {
    let mut app = spawn("mapped-short", 100, 20);
    let tui = &mut app.tui;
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
}

#[test]
fn the_error_box_follows_the_instance_list_cursor() {
    let mut app = spawn("error-mapped", 170, 40);
    let tui = &mut app.tui;
    open_mapped(tui);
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
}

#[test]
fn a_picked_instance_keeps_the_details_focus_until_the_grid() {
    let mut app = spawn("pick-focus", 170, 40);
    let tui = &mut app.tui;
    open_mapped(tui);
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
}

/// Opens the Schedule tab's Daily view and waits for its loads.
fn open_daily(tui: &mut Tui) {
    tui.wait_for("failing now", WAIT).unwrap();
    tui.send("2").unwrap();
    tui.wait_for("Schedule · Today", WAIT).unwrap();
    tui.send("Tab").unwrap();
    tui.wait_for("Schedule · Daily", WAIT).unwrap();
    tui.wait_gone("loading…", WAIT).unwrap();
}

/// Waits until the Daily row of `dag_id` passes `done`. A row shows `missed`
/// before its DAG's first run and time zone arrive, so the checks wait.
fn wait_for_daily_row(tui: &mut Tui, dag_id: &str, done: impl Fn(&str) -> bool) {
    let needle = format!("│ {dag_id} ");
    tui.wait_until_text(WAIT, |screen| {
        screen
            .lines()
            .find(|l| l.contains(&needle))
            .is_some_and(|r| !r.contains('…') && done(r))
    })
    .unwrap();
}

#[test]
fn week_shows_planted_cases() {
    let mut app = spawn("week", 140, 40);
    let tui = &mut app.tui;
    open_daily(tui);
    // Three hours of weather_hourly are missing on one day
    tui.wait_for("21 ○3", WAIT).unwrap();
    // reports_ingest's newest run failed; its zone has to load first
    tui.wait_for("06:00 ✗", WAIT).unwrap();
    let screen = tui.screen();
    assert!(screen.contains("✓ ran on time"), "{screen}");
    assert!(screen.contains("Tab timeline"), "{screen}");
    tui.send("Tab").unwrap();
    tui.wait_for("Schedule · Today", WAIT).unwrap();
}

#[test]
fn week_expects_nothing_before_a_dags_first_run() {
    let mut app = spawn("week-first-run", 140, 40);
    let tui = &mut app.tui;
    open_daily(tui);
    // reports_ingest's first run was 6 days back, and the view shows 8 days
    wait_for_daily_row(tui, "reports_ingest", |row| {
        row.contains("06:00 ✓")
            && row.contains('·')
            && !row.contains('○')
            && !row.contains("missed")
    });
}

#[test]
fn week_expects_a_dag_zoned_by_its_start_date_at_its_real_time() {
    use chrono::TimeZone;
    let mut app = spawn("week-zone", 140, 40);
    let tui = &mut app.tui;
    open_daily(tui);
    // pacific_prices fires at 13:30 in Los Angeles, and Airflow reports its zone as UTC
    let fire = |now: chrono::DateTime<chrono::Utc>| {
        let la = chrono_tz::America::Los_Angeles;
        la.from_local_datetime(
            &now.with_timezone(&la)
                .date_naive()
                .and_hms_opt(13, 30, 0)
                .unwrap(),
        )
        .earliest()
        .unwrap()
        .with_timezone(&chrono::Utc)
        .format("%H:%M")
        .to_string()
    };
    wait_for_daily_row(tui, "pacific_prices", |row| {
        row.contains(&fire(chrono::Utc::now()))
            && !row.contains("missed")
            && !row.contains('~')
            && !row.contains('?')
    });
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
    panic!("nothing was pasted to {}", paste.display());
}

#[test]
fn a_streak_of_successes_is_one_row_in_the_runs_table() {
    let paste = std::env::temp_dir().join(format!(
        "airbud-e2e-fixed-fold-paste-{}.md",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&paste);
    let clipboard = format!("clipboard_command: \"sh -c 'cat > {}'\"\n", paste.display());
    let mut app = app_with("fold", &["fixed"], 140, 40, &[], &clipboard);
    let tui = &mut app.tui;
    tui.wait_for_runs(WAIT).unwrap();
    tui.select_dag("reports_ingest", WAIT).unwrap();
    tui.send("Y").unwrap();
    tui.wait_for("Copied", WAIT).unwrap();
    let text = pasted(&paste);
    let _ = std::fs::remove_file(&paste);
    // Five passing runs before the failed one fold into one row
    assert!(text.contains("| success ×5"), "{text}");
}

#[test]
fn a_viewer_sees_no_write_keys() {
    let mut app = app_as("viewer", "viewer", "");
    let tui = &mut app.tui;
    tui.wait_for_runs(WAIT).unwrap();
    tui.wait_for("view only", WAIT).unwrap();
    let screen = tui.screen();
    assert!(!screen.contains("p pause"), "{screen}");
    assert!(!screen.contains("t trigger"), "{screen}");
    tui.send("?").unwrap();
    tui.wait_for("Your Airflow role can only view this instance.", WAIT)
        .unwrap();
    let screen = tui.screen();
    assert!(!screen.contains("pause or unpause"), "{screen}");
    for text in ["Airflow says", "role check"] {
        assert!(!screen.contains(text), "{text}:\n{screen}");
    }
}

#[test]
fn a_viewer_refused_the_variable_list_sees_no_error_count() {
    let mut app = app_as("viewer-vars", "viewer", "");
    let tui = &mut app.tui;
    tui.wait_for_runs(WAIT).unwrap();
    tui.send("3").unwrap();
    tui.wait_for("You don't have permission to see variables", WAIT)
        .unwrap();
    std::thread::sleep(Duration::from_secs(2));
    let screen = tui.screen();
    let top: String = screen.lines().take(3).collect();
    assert!(!top.contains("error"), "{screen}");
}

#[test]
fn an_admin_keeps_the_write_keys() {
    let mut app = app_as("admin-keys", "admin", "");
    let tui = &mut app.tui;
    tui.wait_for_runs(WAIT).unwrap();
    std::thread::sleep(Duration::from_secs(2));
    let screen = tui.screen();
    assert!(screen.contains("p pause"), "{screen}");
    assert!(!screen.contains("view only"), "{screen}");
}

#[test]
fn read_only_in_the_config_says_so() {
    let mut app = app_as("read-only", "admin", "    read_only: true\n");
    let tui = &mut app.tui;
    tui.wait_for_runs(WAIT).unwrap();
    tui.wait_for("read-only", WAIT).unwrap();
    let screen = tui.screen();
    assert!(!screen.contains("p pause"), "{screen}");
    assert!(!screen.contains("view only"), "{screen}");
}
