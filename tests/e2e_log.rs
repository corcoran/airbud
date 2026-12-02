#![cfg(feature = "e2e")]
//! Needs the demo Airflow: run `demo/up.sh` first.

use std::path::Path;
use std::time::Duration;

use airbud::dev::pty::Tui;

const BIN: &str = env!("CARGO_BIN_EXE_airbud");
const CONFIG: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/demo/airbud.yaml");
const WAIT: Duration = Duration::from_secs(30);

#[test]
#[ignore]
fn n_jumps_to_error_and_enter_opens_editor() {
    let dir = std::env::temp_dir().join(format!("airbud-e2e-log-{}", std::process::id()));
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
    let cache = dir.join("cache");
    std::fs::create_dir_all(&cache).unwrap();
    let editor_path = editor.to_string_lossy().into_owned();
    let cache_arg = cache.to_string_lossy().into_owned();
    let mut tui = Tui::spawn(
        Path::new(BIN),
        &["--config", CONFIG, "--cache-dir", &cache_arg],
        140,
        40,
        &[
            ("AIRBUD_DEMO_PASSWORD", "admin"),
            ("VISUAL", &editor_path),
            ("EDITOR", &editor_path),
        ],
    )
    .unwrap();

    tui.wait_for_runs(WAIT).unwrap();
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
    tui.send("Enter").unwrap();
    tui.wait_for("DAGs ▸ reports_ingest", WAIT).unwrap();
    tui.wait_for("load_rows", WAIT).unwrap();
    let on_failed = (0..100).any(|_| {
        let screen = tui.screen();
        let ok = screen
            .lines()
            .find(|l| l.trim_start_matches(['│', ' ']).starts_with("load_rows"))
            .is_some_and(|l| l.trim_end_matches(['│', ' ']).ends_with('✗'));
        if !ok {
            std::thread::sleep(Duration::from_millis(200));
        }
        ok
    });
    assert!(on_failed, "{}", tui.screen());
    tui.send("Down Down Down").unwrap();
    tui.wait_for("Try number", WAIT).unwrap();

    tui.send("L").unwrap();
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
#[ignore]
fn ctrl_c_in_the_pager_keeps_the_app_and_removes_the_temp_file() {
    let dir = std::env::temp_dir().join(format!("airbud-e2e-pager-{}", std::process::id()));
    let cache = dir.join("cache");
    std::fs::create_dir_all(&cache).unwrap();
    let cache_arg = cache.to_string_lossy().into_owned();
    let mut tui = Tui::spawn(
        Path::new(BIN),
        &["--config", CONFIG, "--cache-dir", &cache_arg],
        140,
        40,
        &[("AIRBUD_DEMO_PASSWORD", "admin"), ("PAGER", "less -R")],
    )
    .unwrap();

    tui.wait_for_runs(WAIT).unwrap();
    for _ in 0..60 {
        if tui.inverse_at("reports_ingest") == Some(true) {
            break;
        }
        tui.send("Down").unwrap();
        std::thread::sleep(Duration::from_millis(150));
    }
    tui.send("Enter").unwrap();
    tui.wait_for("DAGs ▸ reports_ingest", WAIT).unwrap();
    let on_failed = (0..100).any(|_| {
        let ok = tui
            .screen()
            .lines()
            .find(|l| l.trim_start_matches(['│', ' ']).starts_with("load_rows"))
            .is_some_and(|l| l.trim_end_matches(['│', ' ']).ends_with('✗'));
        if !ok {
            std::thread::sleep(Duration::from_millis(200));
        }
        ok
    });
    assert!(on_failed, "{}", tui.screen());
    tui.send("Down Down Down").unwrap();
    tui.wait_for("Try number", WAIT).unwrap();
    tui.send("L").unwrap();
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
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
#[ignore]
fn the_log_at_80_by_24_keeps_its_state_and_line_count() {
    let cache = std::env::temp_dir().join(format!("airbud-e2e-log-80-{}", std::process::id()));
    std::fs::create_dir_all(&cache).unwrap();
    let cache_arg = cache.to_string_lossy().into_owned();
    let mut tui = Tui::spawn(
        Path::new(BIN),
        &["--config", CONFIG, "--cache-dir", &cache_arg],
        80,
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
    tui.wait_for("DAGs ▸ reports_ingest", WAIT).unwrap();
    tui.wait_for("│ extract", WAIT).unwrap();
    tui.wait_for_grid_runs(WAIT).unwrap();
    tui.send("Down Down Down").unwrap();
    tui.wait_for("· load_rows", WAIT).unwrap();
    tui.wait_for("Try number", WAIT).unwrap();
    tui.send("L").unwrap();
    tui.wait_for("line 1 of", WAIT).unwrap();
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
        let ok = following(&screen) || screen.contains("Stopped following.");
        if !ok {
            std::thread::sleep(Duration::from_millis(20));
        }
        ok
    });
    assert!(seen, "{}", tui.screen());
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn the_hint_says_where_a_name_only_line_points() {
    let cache = std::env::temp_dir().join(format!("airbud-e2e-log-named-{}", std::process::id()));
    std::fs::create_dir_all(&cache).unwrap();
    let cache_arg = cache.to_string_lossy().into_owned();
    let mut tui = Tui::spawn(
        Path::new(BIN),
        &["--config", CONFIG, "--cache-dir", &cache_arg],
        200,
        40,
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
    tui.wait_for("DAGs ▸ reports_ingest", WAIT).unwrap();
    tui.wait_for("│ extract", WAIT).unwrap();
    tui.wait_for_grid_runs(WAIT).unwrap();
    tui.send("Down Down Down").unwrap();
    tui.wait_for("· load_rows", WAIT).unwrap();
    tui.wait_for("Try number", WAIT).unwrap();
    tui.send("L").unwrap();
    tui.wait_for("line 1 of", WAIT).unwrap();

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
    let _ = std::fs::remove_dir_all(cache);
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

fn log_body_rows(screen: &str) -> usize {
    log_body(screen).len()
}

#[test]
#[ignore]
fn ctrl_d_and_ctrl_u_move_half_as_far_as_the_page_keys() {
    let cache = std::env::temp_dir().join(format!("airbud-e2e-log-half-{}", std::process::id()));
    std::fs::create_dir_all(&cache).unwrap();
    let cache_arg = cache.to_string_lossy().into_owned();
    let mut tui = Tui::spawn(
        Path::new(BIN),
        &["--config", CONFIG, "--cache-dir", &cache_arg],
        100,
        40,
        &[("AIRBUD_DEMO_PASSWORD", "admin")],
    )
    .unwrap();
    tui.wait_for("↳ load_rows", WAIT).unwrap();
    tui.wait_for_runs(WAIT).unwrap();
    for _ in 0..60 {
        if tui.inverse_at("reports_ingest") == Some(true) {
            break;
        }
        tui.send("Down").unwrap();
        std::thread::sleep(Duration::from_millis(150));
    }
    tui.send("Enter").unwrap();
    tui.wait_for("DAGs ▸ reports_ingest", WAIT).unwrap();
    tui.wait_for("│ extract", WAIT).unwrap();
    tui.wait_for_grid_runs(WAIT).unwrap();
    tui.send("Down Down Down").unwrap();
    tui.wait_for("· load_rows", WAIT).unwrap();
    tui.wait_for("Try number", WAIT).unwrap();
    tui.send("L").unwrap();
    tui.wait_for("line 1 of", WAIT).unwrap();
    // Cut mode shows one line per row
    tui.send("w").unwrap();
    tui.wait_for("…", WAIT).unwrap();

    // The page keys move one line less than the lines on screen
    let half = (log_body_rows(&tui.screen()) - 1).div_ceil(2);
    assert!(half > 2, "{}", tui.screen());
    tui.send("C-d").unwrap();
    tui.wait_for(&format!("line {} of", 1 + half), WAIT)
        .unwrap();
    tui.send("C-u").unwrap();
    tui.wait_for("line 1 of", WAIT).unwrap();
    tui.send("?").unwrap();
    tui.wait_for("^U/^D half", WAIT).unwrap();
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn long_lines_wrap_and_w_cuts_them() {
    let cache = std::env::temp_dir().join(format!("airbud-e2e-log-wrap-{}", std::process::id()));
    std::fs::create_dir_all(&cache).unwrap();
    let cache_arg = cache.to_string_lossy().into_owned();
    let mut tui = Tui::spawn(
        Path::new(BIN),
        &["--config", CONFIG, "--cache-dir", &cache_arg],
        80,
        30,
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
    tui.wait_for("DAGs ▸ reports_ingest", WAIT).unwrap();
    tui.wait_for("load_rows", WAIT).unwrap();
    let on_failed = (0..100).any(|_| {
        let ok = tui
            .screen()
            .lines()
            .find(|l| l.trim_start_matches(['│', ' ']).starts_with("load_rows"))
            .is_some_and(|l| l.trim_end_matches(['│', ' ']).ends_with('✗'));
        if !ok {
            std::thread::sleep(Duration::from_millis(200));
        }
        ok
    });
    assert!(on_failed, "{}", tui.screen());
    tui.send("Down Down Down").unwrap();
    tui.wait_for("Try number", WAIT).unwrap();
    tui.send("L").unwrap();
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
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn slash_finds_text_and_n_steps_with_a_count() {
    let cache = std::env::temp_dir().join(format!("airbud-e2e-log-search-{}", std::process::id()));
    std::fs::create_dir_all(&cache).unwrap();
    let cache_arg = cache.to_string_lossy().into_owned();
    let mut tui = Tui::spawn(
        Path::new(BIN),
        &["--config", CONFIG, "--cache-dir", &cache_arg],
        80,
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
    tui.wait_for("DAGs ▸ reports_ingest", WAIT).unwrap();
    tui.wait_for("│ extract", WAIT).unwrap();
    tui.wait_for_grid_runs(WAIT).unwrap();
    tui.send("Down Down Down").unwrap();
    tui.wait_for("· load_rows", WAIT).unwrap();
    tui.wait_for("Try number", WAIT).unwrap();
    tui.send("L").unwrap();
    tui.wait_for("line 1 of", WAIT).unwrap();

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
    let _ = std::fs::remove_dir_all(cache);
}
