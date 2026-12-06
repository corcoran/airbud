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
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let server = fixed_airflow::start(&runtime);
    let dir = std::env::temp_dir().join(format!("airbud-e2e-fixed-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let config = fixed_airflow::config(&dir, &server.uri(), names);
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

/// Walks the DAG list down to `dag_id` and opens it.
fn open(tui: &mut Tui, dag_id: &str) {
    for _ in 0..60 {
        if tui.inverse_at(dag_id) == Some(true) {
            break;
        }
        tui.send("Down").unwrap();
        std::thread::sleep(Duration::from_millis(150));
    }
    assert_eq!(tui.inverse_at(dag_id), Some(true), "{}", tui.screen());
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
