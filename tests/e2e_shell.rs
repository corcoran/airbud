#![cfg(feature = "e2e")]

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use airbud::dev::pty::{DEMO_RUNS_WAIT, Tui};

const BIN: &str = env!("CARGO_BIN_EXE_airbud");
const CONFIG: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/demo/e2e.yaml");
const DEMO: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/demo/airbud.yaml");
const WAIT: Duration = Duration::from_secs(5);

static NEXT: AtomicUsize = AtomicUsize::new(0);

/// Owns a per-test cache directory and removes it when dropped.
struct CacheDir(PathBuf);

impl Drop for CacheDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// `tui` is declared first so the child is killed before `cache` is removed.
struct Session {
    tui: Tui,
    cache: CacheDir,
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

fn spawn(cols: u16, rows: u16) -> Session {
    spawn_with(CONFIG, cols, rows)
}

fn spawn_with(config: &str, cols: u16, rows: u16) -> Session {
    let dir = std::env::temp_dir().join(format!(
        "airbud-e2e-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let cache = CacheDir(dir);
    let arg = cache.0.to_string_lossy().into_owned();
    let tui = Tui::spawn(
        Path::new(BIN),
        &["--config", config, "--cache-dir", &arg],
        cols,
        rows,
        &[("AIRBUD_DEMO_PASSWORD", "admin")],
    )
    .unwrap();
    Session { tui, cache }
}

#[test]
fn cache_dir_is_unique_and_removed() {
    let path = {
        let a = spawn(100, 24);
        let b = spawn(100, 24);
        assert_ne!(a.cache.0, b.cache.0);
        assert!(a.cache.0.is_dir() && b.cache.0.is_dir());
        a.cache.0.clone()
    };
    assert!(!path.exists());
}

#[test]
fn esc_then_key_is_two_keys() {
    let mut tui = spawn(100, 24);
    tui.wait_for("alpha", WAIT).unwrap();
    tui.send("? Esc q").unwrap();
    assert_eq!(tui.wait_exit(Duration::from_secs(2)).unwrap(), 0);
}

#[test]
fn shows_configured_instances() {
    let mut tui = spawn(100, 24);
    tui.wait_for("alpha", WAIT).unwrap();
    tui.wait_for("beta", WAIT).unwrap();
}

#[test]
fn a_toast_shows_over_the_keys_box_and_keeps_the_main_title() {
    let mut tui = spawn(100, 24);
    tui.wait_for("alpha", WAIT).unwrap();
    tui.send("z").unwrap();
    tui.wait_for("Showing", WAIT).unwrap();
    let screen = tui.screen();
    let rows: Vec<&str> = screen.lines().collect();
    let at = rows.iter().position(|r| r.contains("Showing"));
    assert_eq!(at, Some(22), "{screen}");
    assert!(rows[3].starts_with("┌ "), "{screen}");
}

#[test]
fn z_shows_the_local_zones_short_name() {
    let local: chrono_tz::Tz = iana_time_zone::get_timezone().unwrap().parse().unwrap();
    let short = chrono::Utc::now()
        .with_timezone(&local)
        .format("%Z")
        .to_string();
    let mut tui = spawn(100, 24);
    tui.wait_for("alpha", WAIT).unwrap();
    let top = |tui: &Tui| tui.screen().lines().nth(1).unwrap_or_default().to_string();
    assert!(top(&tui).trim_end_matches(['│', ' ']).ends_with("UTC"));
    tui.send("z").unwrap();
    tui.wait_for("Showing", WAIT).unwrap();
    let line = top(&tui);
    assert!(
        line.trim_end_matches(['│', ' '])
            .ends_with(&format!(" {short}")),
        "{short}: {line}"
    );
}

#[test]
fn production_instance_is_red() {
    let mut tui = spawn(100, 24);
    tui.wait_for("beta", WAIT).unwrap();
    assert_eq!(tui.fg_at("beta"), Some(vt100::Color::Idx(1)));
    assert_ne!(tui.fg_at("alpha"), Some(vt100::Color::Idx(1)));
}

#[test]
fn the_tab_line_shows_before_any_instance_answers() {
    let mut tui = spawn(100, 24);
    tui.wait_for("4 Connections", WAIT).unwrap();
    let top = tui.screen().lines().nth(1).unwrap_or_default().to_string();
    assert!(
        top.starts_with("│ 1 DAGs   2 Schedule   3 Variables   4 Connections"),
        "{top}"
    );
    assert_eq!(tui.inverse_at("1 DAGs"), Some(true));
    assert_eq!(tui.inverse_at("2 Schedule"), Some(false));
}

#[test]
fn the_screen_is_a_top_box_a_main_box_and_a_keys_box() {
    let mut tui = spawn(80, 24);
    tui.wait_for("4 Connections", WAIT).unwrap();
    tui.wait_for("? help", WAIT).unwrap();
    let screen = tui.screen();
    let lines: Vec<&str> = screen.lines().collect();
    assert_eq!(lines.len(), 24, "{screen}");
    assert!(lines[0].starts_with("┌ airbud "), "{screen}");
    assert!(lines[2].starts_with('└'), "{screen}");
    assert!(lines[3].starts_with("┌ "), "{screen}");
    assert!(lines[20].starts_with('└'), "{screen}");
    assert!(lines[21].starts_with("┌ Keys "), "{screen}");
    assert!(lines[22].contains("? help"), "{screen}");
    assert!(lines[23].starts_with('└'), "{screen}");
}

/// Needs the demo Airflow: run `demo/up.sh` first.
#[test]
#[ignore]
fn tab_line_shows_four_tabs() {
    let mut tui = spawn_with(DEMO, 120, 40);
    let slow = Duration::from_secs(30);
    tui.wait_for_runs(slow).unwrap();
    let top = tui.screen().lines().nth(1).unwrap_or_default().to_string();
    for tab in ["1 DAGs", "2 Schedule", "3 Variables", "4 Connections"] {
        assert!(top.contains(tab), "{top}");
    }
    assert_eq!(tui.inverse_at("1 DAGs"), Some(true));
    tui.send("2").unwrap();
    tui.wait_for("Schedule · Today", slow).unwrap();
    tui.wait_for("now ", slow).unwrap();
    tui.wait_for("reports_ingest", slow).unwrap();
    assert_eq!(tui.inverse_at("2 Schedule"), Some(true));
    assert_eq!(tui.inverse_at("1 DAGs"), Some(false));
    tui.send("Esc").unwrap();
    tui.wait_gone("Schedule · Today", WAIT).unwrap();
    assert_eq!(tui.inverse_at("1 DAGs"), Some(true));
}

#[test]
fn help_opens_and_closes() {
    let mut tui = spawn(100, 24);
    tui.wait_for("alpha", WAIT).unwrap();
    tui.send("?").unwrap();
    tui.wait_for("On this screen", WAIT).unwrap();
    assert!(tui.screen().contains("┌ Help "), "{}", tui.screen());
    tui.send("Esc").unwrap();
    tui.wait_gone("On this screen", WAIT).unwrap();
}

#[test]
fn bang_shows_the_errors_and_clears_the_count() {
    let mut tui = spawn(100, 24);
    tui.wait_for("not answering", WAIT).unwrap();
    tui.wait_for("2 errors", WAIT).unwrap();
    let screen = tui.screen();
    assert!(
        screen.lines().nth(1).unwrap().contains("2 errors"),
        "{screen}"
    );
    tui.send("!").unwrap();
    tui.wait_for("Errors", WAIT).unwrap();
    let screen = tui.screen();
    assert!(
        screen.contains("alpha") && screen.contains("beta"),
        "{screen}"
    );
    assert!(screen.contains("Can't reach Airflow"), "{screen}");
    assert_eq!(
        tui.fg_at("Can't reach Airflow"),
        Some(vt100::Color::Idx(3)),
        "{screen}"
    );
    tui.send("Esc").unwrap();
    tui.wait_gone("Errors", WAIT).unwrap();
    let screen = tui.screen();
    assert!(
        !screen.lines().nth(1).unwrap().contains("errors"),
        "{screen}"
    );
}

#[test]
fn q_quits_cleanly() {
    let mut tui = spawn(100, 24);
    tui.wait_for("alpha", WAIT).unwrap();
    tui.send("q").unwrap();
    assert_eq!(tui.wait_exit(Duration::from_secs(2)).unwrap(), 0);
}

#[test]
fn a_pasted_q_does_not_quit_and_quitting_turns_paste_mode_off() {
    let mut tui = spawn(100, 24);
    tui.wait_for("alpha", WAIT).unwrap();
    assert!(tui.bracketed_paste());
    tui.paste("q\r").unwrap();
    assert!(
        tui.wait_exit(Duration::from_millis(500)).is_err(),
        "a paste quit the app"
    );
    tui.send("q").unwrap();
    assert_eq!(tui.wait_exit(Duration::from_secs(2)).unwrap(), 0);
    assert!(!tui.bracketed_paste());
}

#[test]
fn sigterm_restores_the_terminal_and_exits_cleanly() {
    let mut tui = spawn(100, 24);
    tui.wait_for("alpha", WAIT).unwrap();
    assert!(tui.alternate_screen());
    let pid = tui.pid().unwrap().to_string();
    let sent = std::process::Command::new("kill")
        .args(["-TERM", &pid])
        .status()
        .unwrap();
    assert!(sent.success());
    assert_eq!(tui.wait_exit(Duration::from_secs(2)).unwrap(), 0);
    assert!(!tui.alternate_screen(), "{}", tui.screen());
}

#[test]
fn a_long_instance_name_at_62_columns_gets_the_number_tabs() {
    let dir = std::env::temp_dir().join(format!(
        "airbud-e2e-longname-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let config = dir.join("config.yaml");
    std::fs::write(
        &config,
        "show_splash: never\ninstances:\n  - name: production-eu\n    kind: airflow\n    url: http://127.0.0.1:18999\n    username: x\n    password: x\n",
    )
    .unwrap();
    let mut tui = spawn_with(&config.to_string_lossy(), 62, 20);
    tui.wait_for("production-eu", WAIT).unwrap();
    let top = tui.screen().lines().nth(1).unwrap_or_default().to_string();
    assert!(top.starts_with("│ 1 2 3 4  "), "{top}");
    assert!(top.contains("  production-eu"), "{top}");
    drop(tui);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_long_instance_name_is_cut_to_a_quarter_of_the_errors_page() {
    let dir = std::env::temp_dir().join(format!(
        "airbud-e2e-errors-longname-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let config = dir.join("config.yaml");
    std::fs::write(
        &config,
        "show_splash: never\ninstances:\n  - name: analytics_platform_eu_west_1_stage\n    kind: airflow\n    url: http://127.0.0.1:18999\n    username: x\n    password: x\n",
    )
    .unwrap();
    let mut tui = spawn_with(&config.to_string_lossy(), 80, 24);
    tui.wait_for("1 error", WAIT).unwrap();
    tui.send("!").unwrap();
    tui.wait_for("┌ Errors ", WAIT).unwrap();
    let screen = tui.screen();
    let line = screen
        .lines()
        .find(|l| l.contains("analytics_platform…"))
        .unwrap_or_else(|| panic!("{screen}"));
    assert!(line.contains("Instance check"), "{screen}");
    assert!(line.contains("Can't reach Airflow"), "{screen}");
    assert!(screen.contains("instance             request"), "{screen}");
    drop(tui);
    let mut tui = spawn_with(&config.to_string_lossy(), 140, 24);
    tui.wait_for("1 error", WAIT).unwrap();
    tui.send("!").unwrap();
    tui.wait_for("┌ Errors ", WAIT).unwrap();
    tui.wait_for("analytics_platform_eu_west_1_st…  Instance check", WAIT)
        .unwrap();
    drop(tui);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn the_debug_log_names_the_instance_of_a_failed_check() {
    let dir = std::env::temp_dir().join(format!(
        "airbud-e2e-debug-log-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let log = dir.join("debug.log");
    let cache = dir.join("cache");
    let mut tui = Tui::spawn(
        Path::new(BIN),
        &[
            "--config",
            CONFIG,
            "--cache-dir",
            &cache.to_string_lossy(),
            "--debug",
            "--debug-log",
            &log.to_string_lossy(),
        ],
        100,
        24,
        &[],
    )
    .unwrap();
    tui.wait_for("127.0.0.1:18999 not answering", WAIT).unwrap();
    drop(tui);
    let text = std::fs::read_to_string(&log).unwrap_or_default();
    assert!(
        text.lines()
            .any(|l| l.split_once(' ').is_some_and(|(at, rest)| {
                chrono::DateTime::parse_from_rfc3339(at).is_ok()
                    && rest == "failed: alpha: Instance check: can't reach Airflow"
            })),
        "{text}"
    );
    assert!(text.to_lowercase().contains("connection refused"), "{text}");
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn small_terminal_does_not_crash() {
    let mut tui = spawn(40, 10);
    std::thread::sleep(Duration::from_secs(1));
    tui.send("q").unwrap();
    assert_eq!(tui.wait_exit(Duration::from_secs(2)).unwrap(), 0);
}

#[test]
fn unreachable_instance_says_so() {
    let mut tui = spawn(100, 24);
    tui.wait_for("127.0.0.1:18999 not answering", WAIT).unwrap();
    tui.wait_for("127.0.0.1:18998 not answering", WAIT).unwrap();
    assert_eq!(tui.fg_at("beta"), Some(vt100::Color::Idx(1)));
}

#[test]
fn i_moves_the_highlight_and_a_failed_instance_gets_no_refresh_banner() {
    let mut tui = spawn(100, 24);
    tui.wait_for("127.0.0.1:18999 not answering", WAIT).unwrap();
    // The top line names the selected instance first and marks the other one.
    tui.wait_for("alpha ⚠ beta", WAIT).unwrap();
    let top = tui.screen().lines().nth(1).unwrap_or_default().to_string();
    assert!(top.contains("alpha ⚠ beta"), "{}", tui.screen());
    tui.send("i").unwrap();
    tui.wait_for("beta ⚠ alpha", WAIT).unwrap();
    assert_eq!(tui.inverse_at("beta ⚠"), Some(false));
    tui.send("r").unwrap();
    tui.wait_for("127.0.0.1:18998 not answering", WAIT).unwrap();
    assert!(!tui.screen().contains("Couldn't refresh"));
}

#[test]
fn instance_list_shows_every_instance() {
    let mut tui = spawn(100, 24);
    tui.wait_for("127.0.0.1:18999 not answering", WAIT).unwrap();
    tui.send("I").unwrap();
    tui.wait_for("⏎ switch", WAIT).unwrap();
    let screen = tui.screen();
    let alpha = screen
        .lines()
        .find(|l| l.contains("● alpha"))
        .unwrap_or_default();
    assert!(alpha.contains("failed"), "{screen}");
    assert!(
        screen.contains("beta") && screen.contains("Esc closes"),
        "{screen}"
    );
    assert_eq!(tui.fg_at("beta   failed"), Some(vt100::Color::Idx(1)));
    tui.send("Down Enter").unwrap();
    tui.wait_gone("⏎ switch", WAIT).unwrap();
    tui.wait_for("beta ⚠ alpha", WAIT).unwrap();
}

#[test]
fn up_and_down_wrap_round_the_instance_list() {
    let mut tui = spawn(100, 24);
    tui.wait_for("127.0.0.1:18999 not answering", WAIT).unwrap();
    tui.send("I").unwrap();
    tui.wait_for("⏎ switch", WAIT).unwrap();
    tui.send("Up Enter").unwrap();
    tui.wait_for("beta ⚠ alpha", WAIT).unwrap();
    tui.send("I").unwrap();
    tui.wait_for("⏎ switch", WAIT).unwrap();
    tui.send("Down Enter").unwrap();
    tui.wait_for("alpha ⚠ beta", WAIT).unwrap();
}

#[test]
fn g_and_gg_jump_in_the_instance_list() {
    let mut tui = spawn(100, 24);
    tui.wait_for("127.0.0.1:18999 not answering", WAIT).unwrap();
    tui.send("I").unwrap();
    tui.wait_for("⏎ switch", WAIT).unwrap();
    tui.send("G Enter").unwrap();
    tui.wait_for("beta ⚠ alpha", WAIT).unwrap();
    tui.send("I").unwrap();
    tui.wait_for("⏎ switch", WAIT).unwrap();
    tui.send("g g Enter").unwrap();
    tui.wait_for("alpha ⚠ beta", WAIT).unwrap();
}

#[test]
fn a_modal_dims_the_screen_behind_it_and_keeps_its_colors() {
    let mut tui = spawn(100, 30);
    tui.wait_for("127.0.0.1:18998 not answering", WAIT).unwrap();
    assert_eq!(tui.fg_at("beta   127"), Some(vt100::Color::Idx(1)));
    assert_eq!(tui.dim_at("beta   127"), Some(false));
    assert_eq!(tui.inverse_at("1 DAGs"), Some(true));
    tui.send("?").unwrap();
    tui.wait_for("On this screen", WAIT).unwrap();
    assert_eq!(tui.fg_at("beta   127"), Some(vt100::Color::Idx(1)));
    assert_eq!(tui.dim_at("beta   127"), Some(true));
    assert_eq!(tui.inverse_at("1 DAGs"), Some(false));
    assert_eq!(tui.dim_at("1 DAGs"), Some(true));
    assert_eq!(tui.fg_at("On this screen"), Some(vt100::Color::Idx(6)));
    assert_eq!(tui.dim_at("On this screen"), Some(false));
    tui.send("Esc").unwrap();
    tui.wait_gone("On this screen", WAIT).unwrap();
    assert_eq!(tui.fg_at("beta   127"), Some(vt100::Color::Idx(1)));
    assert_eq!(tui.dim_at("beta   127"), Some(false));
    assert_eq!(tui.inverse_at("1 DAGs"), Some(true));
}

#[test]
fn w_opens_url_with_open_command() {
    let dir = std::env::temp_dir().join(format!(
        "airbud-e2e-open-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let _cleanup = CacheDir(dir.clone());
    let out = dir.join("args.txt");
    let script = dir.join("opener.sh");
    std::fs::write(
        &script,
        format!("#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\n", out.display()),
    )
    .unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    let config = dir.join("config.yaml");
    std::fs::write(
        &config,
        format!(
            "open_command: {}\n{}",
            script.display(),
            std::fs::read_to_string(CONFIG).unwrap()
        ),
    )
    .unwrap();

    let cache = dir.join("cache");
    let mut tui = Tui::spawn(
        Path::new(BIN),
        &[
            "--config",
            &config.to_string_lossy(),
            "--cache-dir",
            &cache.to_string_lossy(),
        ],
        100,
        24,
        &[],
    )
    .unwrap();
    tui.wait_for("alpha", WAIT).unwrap();
    tui.send("W").unwrap();
    tui.wait_for("Opened in your browser", WAIT).unwrap();
    let deadline = std::time::Instant::now() + WAIT;
    let text = loop {
        match std::fs::read_to_string(&out) {
            Ok(t) if !t.is_empty() => break t,
            _ if std::time::Instant::now() > deadline => panic!("the opener never ran"),
            _ => std::thread::sleep(Duration::from_millis(50)),
        }
    };
    assert_eq!(text, "http://127.0.0.1:18999/home\n");
}

/// The text of the keys box: its rows without the borders.
fn keys_box(screen: &str) -> String {
    let lines: Vec<&str> = screen.lines().collect();
    let top = lines.iter().position(|l| l.starts_with("┌ Keys")).unwrap();
    lines[top + 1..lines.len() - 1].join("\n")
}

/// Needs the demo Airflow: run `demo/up.sh` first.
#[test]
#[ignore]
fn keys_box_is_contextual() {
    let mut tui = spawn_with(DEMO, 140, 40);
    tui.wait_for_runs(DEMO_RUNS_WAIT).unwrap();
    let keys = keys_box(&tui.screen());
    assert!(
        keys.contains("Tab next tag") && keys.contains("1-4 tabs"),
        "{keys}"
    );
    // The first row is a broken file or a DAG with an import error. The second is a DAG.
    tui.send("Down Enter").unwrap();
    tui.wait_for("L log", Duration::from_secs(10)).unwrap();
    let keys = keys_box(&tui.screen());
    assert!(
        !keys.contains("Tab next tag") && !keys.contains("1-4"),
        "{keys}"
    );
    assert!(
        keys.contains("Tab boxes") && keys.contains("Esc back") && keys.contains("? help"),
        "{keys}"
    );
    tui.send("?").unwrap();
    tui.wait_for("On this screen", WAIT).unwrap();
    let screen = tui.screen();
    assert!(screen.contains("open the log of the task"), "{screen}");
    assert!(
        !screen.contains("add or remove this DAG's local tags"),
        "{screen}"
    );
}
