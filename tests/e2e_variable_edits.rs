#![cfg(feature = "e2e")]
//! Needs the demo Airflow: run `demo/up.sh` first. Touches only variables whose
//! key starts with `write_`, and removes each one it makes.

use std::path::Path;
use std::time::Duration;

use airbud::dev::pty::{DEMO_RUNS_WAIT, Tui};

const BIN: &str = env!("CARGO_BIN_EXE_airbud");
const CONFIG: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/demo/actions.yaml");
const WAIT: Duration = Duration::from_secs(30);

static ONE_AT_A_TIME: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn spawn(name: &str) -> Tui {
    let cache = std::env::temp_dir().join(format!("airbud-e2e-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&cache).unwrap();
    let arg = cache.to_string_lossy().into_owned();
    Tui::spawn(
        Path::new(BIN),
        &["--config", CONFIG, "--cache-dir", &arg],
        160,
        40,
        &[("AIRBUD_DEMO_PASSWORD", "admin")],
    )
    .unwrap()
}

/// Deletes the variable `key` straight from Airflow. A missing key is fine.
fn remove(key: &str) {
    assert!(key.starts_with("write_"), "{key}");
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let _ = reqwest::Client::new()
            .delete(format!("http://127.0.0.1:18080/api/v1/variables/{key}"))
            .basic_auth("admin", Some("admin"))
            .send()
            .await;
    });
}

/// Removes a variable when created and again when dropped, also on failure.
struct Variable(&'static str);

impl Variable {
    fn new(key: &'static str) -> Variable {
        remove(key);
        Variable(key)
    }
}

impl Drop for Variable {
    fn drop(&mut self) {
        remove(self.0);
    }
}

/// Opens the Variables screen and waits for the list.
fn open_variables(tui: &mut Tui) {
    tui.wait_for_runs(DEMO_RUNS_WAIT).unwrap();
    tui.send("3").unwrap();
    tui.wait_for("demo_api_key", WAIT).unwrap();
    tui.wait_gone("loading…", WAIT).unwrap();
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

/// Waits for the list to reload: a row with both `key` and `text`. A delete
/// opened from the old row is stopped as "changed".
fn wait_for_row(tui: &mut Tui, key: &str, text: &str) {
    for _ in 0..300 {
        if tui
            .screen()
            .lines()
            .any(|l| l.contains(key) && l.contains(text))
        {
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("no row with {key} and {text}:\n{}", tui.screen());
}

#[test]
#[ignore]
fn add_edit_and_delete_a_variable_on_demo() {
    let _lock = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let _var = Variable::new("write_e2e_var");
    let mut tui = spawn("variable-edits-demo");
    open_variables(&mut tui);

    tui.send("a").unwrap();
    tui.wait_for("Add variable on demo", WAIT).unwrap();
    tui.send("write_e2e_var Tab one").unwrap();
    tui.send("C-s").unwrap();
    tui.wait_for("y or ⏎ save", WAIT).unwrap();
    assert!(tui.screen().contains("write_e2e_var"), "{}", tui.screen());
    assert!(tui.screen().contains("+ one"), "{}", tui.screen());
    tui.send("y").unwrap();
    tui.wait_for("Added write_e2e_var.", WAIT).unwrap();
    tui.wait_for("write_e2e_var", WAIT).unwrap();
    select(&mut tui, "write_e2e_var");

    tui.send("e").unwrap();
    tui.wait_for("Edit variable on demo", WAIT).unwrap();
    tui.wait_gone("Asking Airflow…", WAIT).unwrap();
    tui.send("C-u two").unwrap();
    tui.send("C-s").unwrap();
    tui.wait_for("y or ⏎ save", WAIT).unwrap();
    assert!(tui.screen().contains("- one"), "{}", tui.screen());
    assert!(tui.screen().contains("+ two"), "{}", tui.screen());
    tui.send("Enter").unwrap();
    tui.wait_for("Saved write_e2e_var.", WAIT).unwrap();
    wait_for_row(&mut tui, "write_e2e_var", "two");

    select(&mut tui, "write_e2e_var");
    tui.send("e").unwrap();
    tui.wait_for("Edit variable on demo", WAIT).unwrap();
    tui.wait_gone("Asking Airflow…", WAIT).unwrap();
    tui.send("Enter C-s").unwrap();
    tui.wait_for("Adds a line break at the end.", WAIT).unwrap();
    tui.send("Esc").unwrap();
    tui.wait_for("⇥ next field  ^E editor  ^S review  Esc cancel", WAIT)
        .unwrap();
    tui.send("Esc").unwrap();
    tui.wait_gone("Edit variable on demo", WAIT).unwrap();

    select(&mut tui, "write_e2e_var");
    tui.send("d").unwrap();
    tui.wait_for("Delete the variable write_e2e_var?", WAIT)
        .unwrap();
    assert!(
        tui.screen().contains("You can't undo this."),
        "{}",
        tui.screen()
    );
    tui.send("Enter").unwrap();
    tui.wait_for("Deleted write_e2e_var.", WAIT).unwrap();
    tui.wait_gone("Delete the variable", WAIT).unwrap();
    tui.wait_gone("│ write_e2e_var", WAIT).unwrap();
}

#[test]
#[ignore]
fn production_saves_only_on_y() {
    let _lock = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let _var = Variable::new("write_e2e_prod");
    let mut tui = spawn("variable-edits-prod");
    tui.send("i").unwrap();
    open_variables(&mut tui);

    tui.send("a").unwrap();
    tui.wait_for("Add variable on DEMO-PROD", WAIT).unwrap();
    assert_eq!(
        tui.fg_at("Add variable on DEMO-PROD"),
        Some(vt100::Color::Idx(1)),
        "{}",
        tui.screen()
    );
    tui.send("write_e2e_prod Tab one").unwrap();
    tui.send("C-s").unwrap();
    tui.wait_for("y save", WAIT).unwrap();
    tui.send("Enter").unwrap();
    tui.wait_gone("y save", WAIT).unwrap();
    tui.wait_for("Add variable on DEMO-PROD", WAIT).unwrap();
    assert!(tui.screen().contains("⇥ next field"), "{}", tui.screen());
    tui.send("C-s").unwrap();
    tui.wait_for("y save", WAIT).unwrap();
    tui.send("y").unwrap();
    tui.wait_for("Added write_e2e_prod.", WAIT).unwrap();
    select(&mut tui, "write_e2e_prod");

    tui.send("d").unwrap();
    tui.wait_for("Delete on DEMO-PROD", WAIT).unwrap();
    tui.send("y").unwrap();
    tui.wait_for("Deleted write_e2e_prod.", WAIT).unwrap();
}

#[test]
#[ignore]
fn read_only_has_no_variable_keys() {
    let mut tui = spawn("variable-edits-ro");
    tui.send("i i").unwrap();
    open_variables(&mut tui);
    assert!(!tui.screen().contains("a add"), "{}", tui.screen());
    tui.send("a").unwrap();
    tui.wait_for("This instance is read-only.", WAIT).unwrap();
    assert!(!tui.screen().contains("Add variable on"));
}

#[test]
#[ignore]
fn a_value_with_line_breaks_round_trips() {
    let _lock = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let _var = Variable::new("write_e2e_lines");
    let mut tui = spawn("variable-edits-lines");
    open_variables(&mut tui);

    tui.send("a").unwrap();
    tui.wait_for("Add variable on demo", WAIT).unwrap();
    tui.send("write_e2e_lines Tab a Enter b").unwrap();
    tui.send("C-s").unwrap();
    tui.wait_for("y or ⏎ save", WAIT).unwrap();
    tui.send("y").unwrap();
    tui.wait_for("Added write_e2e_lines.", WAIT).unwrap();
    select(&mut tui, "write_e2e_lines");
    tui.send("Enter").unwrap();
    tui.wait_for("Variables ▸ write_e2e_lines", WAIT).unwrap();
    let screen = tui.screen();
    let has = |c: &str| screen.lines().any(|l| l.trim_matches(['│', ' ']) == c);
    assert!(has("a") && has("b"), "{screen}");
    tui.send("Esc").unwrap();
    tui.wait_gone("Variables ▸ write_e2e_lines", WAIT).unwrap();
    select(&mut tui, "write_e2e_lines");
    tui.send("d").unwrap();
    tui.wait_for("Delete the variable write_e2e_lines?", WAIT)
        .unwrap();
    tui.send("Enter").unwrap();
    tui.wait_for("Deleted write_e2e_lines.", WAIT).unwrap();
}

#[test]
#[ignore]
fn a_pasted_value_keeps_its_line_breaks() {
    let _lock = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let _var = Variable::new("write_e2e_paste");
    let mut tui = spawn("variable-edits-paste");
    open_variables(&mut tui);

    tui.send("a").unwrap();
    tui.wait_for("Add variable on demo", WAIT).unwrap();
    tui.send("write_e2e_paste Tab").unwrap();
    tui.paste("a\nb").unwrap();
    tui.send("C-s").unwrap();
    tui.wait_for("y or ⏎ save", WAIT).unwrap();
    let screen = tui.screen();
    assert!(screen.contains("+ a"), "{screen}");
    assert!(screen.contains("+ b"), "{screen}");
    tui.send("y").unwrap();
    tui.wait_for("Added write_e2e_paste.", WAIT).unwrap();
    select(&mut tui, "write_e2e_paste");
    tui.send("d").unwrap();
    tui.wait_for("Delete the variable write_e2e_paste?", WAIT)
        .unwrap();
    tui.send("Enter").unwrap();
    tui.wait_for("Deleted write_e2e_paste.", WAIT).unwrap();
}
