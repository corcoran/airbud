#![cfg(feature = "e2e")]
//! Needs the demo Airflow: run `demo/up.sh` first.

use std::path::Path;
use std::time::Duration;

use airbud::dev::pty::{DEMO_RUNS_WAIT, Tui};

const BIN: &str = env!("CARGO_BIN_EXE_airbud");
const CONFIG: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/demo/airbud.yaml");
const WAIT: Duration = Duration::from_secs(30);

fn spawn(name: &str) -> (Tui, std::path::PathBuf) {
    let cache = std::env::temp_dir().join(format!("airbud-e2e-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&cache).unwrap();
    let arg = cache.to_string_lossy().into_owned();
    let tui = Tui::spawn(
        Path::new(BIN),
        &["--config", CONFIG, "--cache-dir", &arg],
        140,
        40,
        &[("AIRBUD_DEMO_PASSWORD", "admin")],
    )
    .unwrap();
    (tui, cache)
}

/// Moves the cursor down until the row containing `needle` is the highlighted one.
fn select(tui: &mut Tui, needle: &str) {
    for _ in 0..30 {
        if tui.inverse_at(needle) == Some(true) {
            return;
        }
        tui.send("Down").unwrap();
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("{needle} never got the cursor:\n{}", tui.screen());
}

#[test]
#[ignore]
fn demo_api_key_is_hidden_until_r() {
    let (mut tui, cache) = spawn("variables");
    tui.wait_for_runs(DEMO_RUNS_WAIT).unwrap();
    tui.send("3").unwrap();
    tui.wait_for("demo_api_key", WAIT).unwrap();
    tui.wait_gone("loading…", WAIT).unwrap();
    let screen = tui.screen();
    let row = screen.lines().find(|l| l.contains("demo_api_key")).unwrap();
    assert!(row.contains("*** hidden"), "{screen}");
    assert!(!screen.contains("demo-not-a-real-key"), "{screen}");
    assert!(screen.contains("#data-alerts"), "{screen}");
    assert!(
        screen.contains("Airflow sends the values as plain text. Variables in a secrets backend"),
        "{screen}"
    );
    select(&mut tui, "demo_api_key");
    tui.send("r").unwrap();
    tui.wait_for("demo-not-a-real-key", WAIT).unwrap();
    tui.send("Up").unwrap();
    tui.wait_gone("demo-not-a-real-key", WAIT).unwrap();
    tui.send("Esc").unwrap();
    tui.wait_for("failing now", WAIT).unwrap();
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn a_json_variable_opens_pretty_printed() {
    let (mut tui, cache) = spawn("variable-detail");
    tui.wait_for_runs(DEMO_RUNS_WAIT).unwrap();
    tui.send("3").unwrap();
    tui.wait_for("reports_sites", WAIT).unwrap();
    select(&mut tui, "reports_sites");
    tui.send("Enter").unwrap();
    tui.wait_for("Variables ▸ reports_sites", WAIT).unwrap();
    let screen = tui.screen();
    assert!(
        screen
            .lines()
            .any(|l| l.trim_matches(['│', ' ']) == "\"north\","),
        "{screen}"
    );
    tui.send("Esc").unwrap();
    tui.wait_gone("Variables ▸ reports_sites", WAIT).unwrap();
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn connections_show_their_fields_and_hide_extra_until_r() {
    let (mut tui, cache) = spawn("connections");
    tui.wait_for_runs(DEMO_RUNS_WAIT).unwrap();
    tui.send("4").unwrap();
    tui.wait_for("warehouse", WAIT).unwrap();
    tui.wait_gone("loading…", WAIT).unwrap();
    let screen = tui.screen();
    assert!(screen.contains("warehouse.demo.example:5432"), "{screen}");
    assert!(!screen.contains("can't be read"), "{screen}");
    assert!(!screen.contains("demo-password"), "{screen}");
    assert!(
        screen.contains(
            "Connections kept in a secrets backend (e.g. AWS Secrets Manager) don't appear here."
        ),
        "{screen}"
    );
    select(&mut tui, "warehouse");
    tui.send("Enter").unwrap();
    tui.wait_for("Connections ▸ warehouse", WAIT).unwrap();
    tui.wait_for("etl_user", WAIT).unwrap();
    let screen = tui.screen();
    assert!(screen.contains("can't be read"), "{screen}");
    assert!(screen.contains("*** hidden"), "{screen}");
    assert!(!screen.contains("sslmode"), "{screen}");
    tui.send("r").unwrap();
    tui.wait_for("sslmode", WAIT).unwrap();
    tui.send("Esc").unwrap();
    tui.wait_gone("Connections ▸ warehouse", WAIT).unwrap();
    tui.send("Tab").unwrap();
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        tui.screen().contains("warehouse"),
        "Tab stays on Connections"
    );
    tui.send("3").unwrap();
    tui.wait_for("demo_api_key", Duration::from_secs(10))
        .unwrap();
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn y_on_the_connections_list_copies_no_variable() {
    let (mut tui, cache) = spawn("connections-y");
    tui.wait_for_runs(DEMO_RUNS_WAIT).unwrap();
    tui.send("3").unwrap();
    tui.wait_for("demo_api_key", WAIT).unwrap();
    tui.send("4").unwrap();
    tui.wait_for("warehouse", WAIT).unwrap();
    tui.wait_gone("loading…", WAIT).unwrap();
    for _ in 0..3 {
        tui.send("Down").unwrap();
        std::thread::sleep(Duration::from_millis(100));
        tui.send("y").unwrap();
    }
    std::thread::sleep(Duration::from_millis(700));
    let screen = tui.screen();
    assert!(!screen.contains("Copied"), "{screen}");
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn the_notes_wrap_inside_the_box_at_80_by_24() {
    let cache = std::env::temp_dir().join(format!("airbud-e2e-notes-80-{}", std::process::id()));
    std::fs::create_dir_all(&cache).unwrap();
    let arg = cache.to_string_lossy().into_owned();
    let mut tui = Tui::spawn(
        Path::new(BIN),
        &["--config", CONFIG, "--cache-dir", &arg],
        80,
        24,
        &[("AIRBUD_DEMO_PASSWORD", "admin")],
    )
    .unwrap();
    tui.wait_for_runs(DEMO_RUNS_WAIT).unwrap();
    for (key, first, last) in [
        ("3", "Airflow sends the values", "here."),
        ("4", "Connections kept", "here."),
    ] {
        tui.send(key).unwrap();
        tui.wait_for(first, WAIT).unwrap();
        tui.wait_gone("loading…", WAIT).unwrap();
        let screen = tui.screen();
        let lines: Vec<&str> = screen.lines().collect();
        let start = lines.iter().position(|l| l.contains(first)).unwrap();
        let end = start
            + lines[start..]
                .iter()
                .position(|l| l.starts_with('└'))
                .unwrap();
        assert!(end > start + 1, "the note wraps at 80 columns:\n{screen}");
        for line in &lines[start..end] {
            assert!(line.starts_with("│ "), "{screen}");
            assert!(line.ends_with(" │"), "{screen}");
        }
        assert!(lines[end - 1].contains(last), "{screen}");
    }
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn help_says_r_reveals_and_today_enter_opens_the_latest_run() {
    let (mut tui, cache) = spawn("help-wording");
    tui.wait_for_runs(DEMO_RUNS_WAIT).unwrap();
    tui.send("3").unwrap();
    tui.wait_for("demo_api_key", WAIT).unwrap();
    tui.send("?").unwrap();
    tui.wait_for("reveal the selected value", WAIT).unwrap();
    tui.send("Esc").unwrap();
    tui.wait_gone("reveal the selected value", WAIT).unwrap();
    tui.send("2").unwrap();
    tui.wait_for("Schedule · Today", WAIT).unwrap();
    tui.send("?").unwrap();
    tui.wait_for("open the latest or running run of that DAG", WAIT)
        .unwrap();
    let _ = std::fs::remove_dir_all(cache);
}

#[test]
#[ignore]
fn bang_opens_the_errors_page_from_variables() {
    let (mut tui, cache) = spawn("variables-errors");
    tui.wait_for_runs(DEMO_RUNS_WAIT).unwrap();
    tui.send("3").unwrap();
    tui.wait_for("demo_api_key", WAIT).unwrap();
    tui.send("!").unwrap();
    tui.wait_for("┌ Errors ", Duration::from_secs(5)).unwrap();
    tui.send("Esc").unwrap();
    tui.wait_gone("┌ Errors ", WAIT).unwrap();
    assert!(tui.screen().contains("demo_api_key"), "{}", tui.screen());
    let _ = std::fs::remove_dir_all(cache);
}

/// Waits until the row containing `needle` is the highlighted one.
fn wait_selected(tui: &mut Tui, needle: &str) {
    for _ in 0..100 {
        if tui.inverse_at(needle) == Some(true) {
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("{needle} never got the cursor:\n{}", tui.screen());
}

/// The variable keys in the order the tab shows them: the rows between the
/// `key` header and the first blank row. Leftovers from other tests count too.
fn variables_on_screen(tui: &mut Tui) -> Vec<String> {
    tui.send("3").unwrap();
    tui.wait_for("demo_api_key", WAIT).unwrap();
    tui.wait_gone("loading…", WAIT).unwrap();
    let screen = tui.screen();
    screen
        .lines()
        .skip_while(|l| !l.starts_with("│ key "))
        .skip(1)
        .map(|l| l.trim_matches(['│', ' ']))
        .take_while(|l| !l.is_empty())
        .map(|l| l.split_whitespace().next().unwrap().to_string())
        .collect()
}

#[test]
#[ignore]
fn gg_goes_to_the_first_variable_and_one_g_waits() {
    let (mut tui, cache) = spawn("variables-gg");
    tui.wait_for_runs(DEMO_RUNS_WAIT).unwrap();
    let keys = variables_on_screen(&mut tui);
    assert!(keys.len() > 1, "{keys:?}");
    let (first, last) = (keys[0].as_str(), keys[keys.len() - 1].as_str());
    wait_selected(&mut tui, first);
    tui.send("G").unwrap();
    wait_selected(&mut tui, last);
    tui.send("g").unwrap();
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(tui.inverse_at(last), Some(true), "{}", tui.screen());
    tui.send("g").unwrap();
    wait_selected(&mut tui, first);
    let _ = std::fs::remove_dir_all(cache);
}
