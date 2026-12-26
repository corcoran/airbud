#![cfg(feature = "e2e")]
//! Needs the demo Airflow: run `demo/up.sh` first. Touches only connections
//! whose id starts with `write_`, and removes each one it makes.

use std::path::Path;
use std::time::Duration;

use airbud::dev::pty::{DEMO_RUNS_WAIT, Tui};

const BIN: &str = env!("CARGO_BIN_EXE_airbud");
const CONFIG: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/demo/actions.yaml");
const WAIT: Duration = Duration::from_secs(30);

static ONE_AT_A_TIME: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn spawn(name: &str) -> Tui {
    spawn_wide(name, 160)
}

fn spawn_wide(name: &str, columns: u16) -> Tui {
    let cache = std::env::temp_dir().join(format!("airbud-e2e-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&cache).unwrap();
    let arg = cache.to_string_lossy().into_owned();
    Tui::spawn(
        Path::new(BIN),
        &["--config", CONFIG, "--cache-dir", &arg],
        columns,
        40,
        &[("AIRBUD_DEMO_PASSWORD", "admin")],
    )
    .unwrap()
}

/// Deletes the connection `id` straight from Airflow. A missing id is fine.
fn remove(id: &str) {
    assert!(id.starts_with("write_"), "{id}");
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let _ = reqwest::Client::new()
            .delete(format!("http://127.0.0.1:18080/api/v1/connections/{id}"))
            .basic_auth("admin", Some("admin"))
            .send()
            .await;
    });
}

/// Removes a connection when created and again when dropped, also on failure.
struct Connection(&'static str);

impl Connection {
    fn new(id: &'static str) -> Connection {
        remove(id);
        Connection(id)
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        remove(self.0);
    }
}

/// Opens the Connections screen and waits for the list.
fn open_connections(tui: &mut Tui) {
    tui.wait_for_runs(DEMO_RUNS_WAIT).unwrap();
    tui.send("4").unwrap();
    tui.wait_for("warehouse", WAIT).unwrap();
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

/// With the cursor on the type field: opens the type list, moves down to the
/// row named `name` and picks it.
fn pick_type(tui: &mut Tui, name: &str) {
    tui.send("Enter").unwrap();
    tui.wait_for("Connection type", WAIT).unwrap();
    tui.wait_for(" ⏎ pick  Esc back ", WAIT).unwrap();
    for _ in 0..60 {
        if tui.screen().contains(&format!("▸ {name}  ")) {
            tui.send("Enter").unwrap();
            tui.wait_gone("Esc back", WAIT).unwrap();
            return;
        }
        tui.send("Down").unwrap();
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("{name} never got the cursor:\n{}", tui.screen());
}

#[test]
#[ignore]
fn the_list_has_no_password_column_but_the_detail_hides_it() {
    let mut tui = spawn("connection-edits-columns");
    open_connections(&mut tui);
    assert!(!tui.screen().contains("can't be read"), "{}", tui.screen());
    select(&mut tui, "warehouse");
    tui.send("Enter").unwrap();
    tui.wait_for("can't be read", WAIT).unwrap();
}

#[test]
#[ignore]
fn the_picker_pages_and_the_panel_holds_the_whole_sample_at_120_columns() {
    let mut tui = spawn_wide("connection-edits-panel", 120);
    open_connections(&mut tui);
    tui.send("a").unwrap();
    tui.wait_for("Add connection on demo", WAIT).unwrap();
    tui.send("Tab Enter").unwrap();
    tui.wait_for("▸ Amazon Athena", WAIT).unwrap();
    tui.send("C-d").unwrap();
    tui.wait_gone("▸ Amazon Athena", WAIT).unwrap();
    tui.send("g g").unwrap();
    tui.wait_for("▸ Amazon Athena", WAIT).unwrap();
    tui.send("Esc").unwrap();
    tui.wait_gone("Esc back", WAIT).unwrap();
    pick_type(&mut tui, "Amazon Web Services");
    tui.wait_for("\"endpoint_url\"", WAIT).unwrap();

    let screen = tui.screen();
    assert!(
        screen.contains("┐ ┌ Sample extra for Amazon Web Services ─"),
        "{screen}"
    );
    assert!(screen.contains("^T inserts a sample extra"), "{screen}");
    let lines: Vec<&str> = screen.lines().collect();
    let top = lines.iter().position(|l| l.contains("┐ ┌ Sample")).unwrap();
    let bottom = lines.iter().position(|l| l.contains("┘ └")).unwrap();
    // The column between the boxes is blank on every row, and the panel ends
    // with the sample's closing brace rather than a cut
    for line in &lines[top + 1..bottom] {
        assert!(line.contains("│ │"), "{screen}");
        assert!(!line.contains("│ │ …"), "{screen}");
    }
    assert!(lines[bottom - 1].contains("│ │ }"), "{screen}");
    tui.send("Esc").unwrap();
    tui.wait_gone("Add connection on demo", WAIT).unwrap();
}

#[test]
#[ignore]
fn an_aws_connection_from_the_sample() {
    let _lock = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let _conn = Connection::new("write_e2e_aws");
    let mut tui = spawn("connection-edits-aws");
    open_connections(&mut tui);

    tui.send("a").unwrap();
    tui.wait_for("Add connection on demo", WAIT).unwrap();
    tui.send("write_e2e_aws Tab").unwrap();
    tui.wait_for("⏎ picks a type", WAIT).unwrap();
    tui.send("C-s").unwrap();
    tui.wait_for("Pick a connection type.", WAIT).unwrap();
    pick_type(&mut tui, "Amazon Web Services");
    tui.wait_for("aws  Amazon Web Services", WAIT).unwrap();
    tui.wait_for("Sample extra for Amazon Web Services  ^T inserts", WAIT)
        .unwrap();

    // From type: host, schema, login, password, port, description, extra
    tui.send("Tab Tab Tab Tab Tab Tab Tab").unwrap();
    tui.send("C-t").unwrap();
    // The panel already shows the sample, so the insert has landed only when
    // the extra box shows it too: two copies on screen.
    let start = std::time::Instant::now();
    while tui.screen().matches("\"region_name\"").count() < 2 {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "^T did not fill the extra:\n{}",
            tui.screen()
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    let screen = tui.screen();
    assert!(
        screen
            .lines()
            .any(|l| l.contains("▸ extra") && l.contains('{')),
        "{screen}"
    );
    tui.send("C-t").unwrap();
    tui.wait_for("^T needs an empty extra. Empty it with ^U first.", WAIT)
        .unwrap();
    // The cursor is on the sample's first line: go down to the region line and
    // replace `us-east-` before the final `1",`.
    tui.send("Down End Left Left Left").unwrap();
    for _ in 0..8 {
        tui.send("Backspace").unwrap();
    }
    tui.send("eu-west-").unwrap();
    tui.wait_for(r#""region_name": "eu-west-1","#, WAIT)
        .unwrap();
    tui.send("C-s").unwrap();
    tui.wait_for("y or ⏎ save", WAIT).unwrap();
    assert!(tui.screen().contains("region_name"), "{}", tui.screen());
    assert!(tui.screen().contains("eu-west-1"), "{}", tui.screen());
    tui.send("y").unwrap();
    tui.wait_for("Added write_e2e_aws.", WAIT).unwrap();
    select(&mut tui, "write_e2e_aws");

    tui.send("e").unwrap();
    tui.wait_for("Edit connection on demo", WAIT).unwrap();
    tui.wait_gone("Asking Airflow…", WAIT).unwrap();
    tui.send("C-t").unwrap();
    tui.wait_for(
        "^T needs an empty extra. Show it with ^R, then empty it with ^U.",
        WAIT,
    )
    .unwrap();
    tui.send("Esc").unwrap();
    tui.wait_gone("Edit connection on demo", WAIT).unwrap();

    select(&mut tui, "write_e2e_aws");
    tui.send("d").unwrap();
    tui.wait_for("Delete the connection write_e2e_aws?", WAIT)
        .unwrap();
    tui.send("Enter").unwrap();
    tui.wait_for("Deleted write_e2e_aws.", WAIT).unwrap();
}

#[test]
#[ignore]
fn add_edit_and_delete_a_connection_on_demo() {
    let _lock = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let _conn = Connection::new("write_e2e_conn");
    let mut tui = spawn("connection-edits-demo");
    open_connections(&mut tui);

    tui.send("a").unwrap();
    tui.wait_for("Add connection on demo", WAIT).unwrap();
    tui.send("write_e2e_conn Tab").unwrap();
    pick_type(&mut tui, "HTTP");
    tui.send("Tab one.example").unwrap();
    tui.send("C-s").unwrap();
    tui.wait_for("y or ⏎ save", WAIT).unwrap();
    tui.send("y").unwrap();
    tui.wait_for("Added write_e2e_conn.", WAIT).unwrap();
    tui.wait_for("write_e2e_conn", WAIT).unwrap();
    select(&mut tui, "write_e2e_conn");

    tui.send("e").unwrap();
    tui.wait_for("Edit connection on demo", WAIT).unwrap();
    tui.wait_gone("Asking Airflow…", WAIT).unwrap();
    tui.send("Tab C-u two.example").unwrap();
    tui.send("C-s").unwrap();
    tui.wait_for("y or ⏎ save", WAIT).unwrap();
    assert!(
        tui.screen().contains("host  one.example → two.example"),
        "{}",
        tui.screen()
    );
    assert!(
        tui.screen()
            .contains("A connection kept in a secrets backend wins over this one."),
        "{}",
        tui.screen()
    );
    tui.send("Enter").unwrap();
    tui.wait_for("Saved write_e2e_conn.", WAIT).unwrap();

    select(&mut tui, "write_e2e_conn");
    tui.send("Enter").unwrap();
    let detail_host = format!("{:<12}two.example", "host");
    tui.wait_for(&detail_host, WAIT).unwrap();
    assert!(!tui.screen().contains("one.example"), "{}", tui.screen());
    tui.send("Esc").unwrap();
    tui.wait_gone(&detail_host, WAIT).unwrap();

    select(&mut tui, "write_e2e_conn");
    tui.send("d").unwrap();
    tui.wait_for("Delete the connection write_e2e_conn?", WAIT)
        .unwrap();
    tui.wait_for("type  http", WAIT).unwrap();
    assert!(
        tui.screen().contains("You can't undo this."),
        "{}",
        tui.screen()
    );
    tui.send("Enter").unwrap();
    tui.wait_for("Deleted write_e2e_conn.", WAIT).unwrap();
    tui.wait_gone("Delete the connection", WAIT).unwrap();
    tui.wait_gone("│ write_e2e_conn", WAIT).unwrap();
}

#[test]
#[ignore]
fn hidden_extra_values_are_refused() {
    let _lock = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let _conn = Connection::new("write_e2e_extra");
    let mut tui = spawn("connection-edits-extra");
    open_connections(&mut tui);

    tui.send("a").unwrap();
    tui.wait_for("Add connection on demo", WAIT).unwrap();
    tui.send("write_e2e_extra Tab").unwrap();
    pick_type(&mut tui, "HTTP");
    // From type: host, schema, login, password, port, description, extra
    tui.send("Tab Tab Tab Tab Tab Tab Tab").unwrap();
    tui.paste(r#"{"password": "s3cret", "x": 1}"#).unwrap();
    tui.send("C-s").unwrap();
    tui.wait_for("y or ⏎ save", WAIT).unwrap();
    tui.send("y").unwrap();
    tui.wait_for("Added write_e2e_extra.", WAIT).unwrap();
    select(&mut tui, "write_e2e_extra");

    tui.send("e").unwrap();
    tui.wait_for("Edit connection on demo", WAIT).unwrap();
    tui.wait_gone("Asking Airflow…", WAIT).unwrap();
    assert!(!tui.screen().contains("s3cret"), "{}", tui.screen());
    tui.send("C-r").unwrap();
    tui.wait_for(r#"{"password": "***", "x": 1}"#, WAIT)
        .unwrap();
    // Type, host, schema, login, password, port, description, extra
    tui.send("Tab Tab Tab Tab Tab Tab Tab End Left Backspace 2")
        .unwrap();
    tui.wait_for(r#""x": 2}"#, WAIT).unwrap();
    tui.send("C-s").unwrap();
    tui.wait_for("The extra still has hidden values (***).", WAIT)
        .unwrap();
    assert!(
        tui.screen().contains("or leave the extra unchanged."),
        "{}",
        tui.screen()
    );
    assert!(!tui.screen().contains("y or ⏎ save"), "{}", tui.screen());
    tui.send("Esc").unwrap();
    tui.wait_gone("Edit connection on demo", WAIT).unwrap();

    select(&mut tui, "write_e2e_extra");
    tui.send("e").unwrap();
    tui.wait_for("Edit connection on demo", WAIT).unwrap();
    tui.wait_gone("Asking Airflow…", WAIT).unwrap();
    tui.send("C-r").unwrap();
    tui.wait_for(r#"{"password": "***", "x": 1}"#, WAIT)
        .unwrap();
    tui.send("Esc").unwrap();
    tui.wait_gone("Edit connection on demo", WAIT).unwrap();

    select(&mut tui, "write_e2e_extra");
    tui.send("d").unwrap();
    tui.wait_for("type  http", WAIT).unwrap();
    tui.send("Enter").unwrap();
    tui.wait_for("Deleted write_e2e_extra.", WAIT).unwrap();
}

#[test]
#[ignore]
fn production_saves_only_on_y() {
    let _lock = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let _conn = Connection::new("write_e2e_prod");
    let mut tui = spawn("connection-edits-prod");
    tui.send("i").unwrap();
    open_connections(&mut tui);

    tui.send("a").unwrap();
    tui.wait_for("Add connection on DEMO-PROD", WAIT).unwrap();
    assert_eq!(
        tui.fg_at("Add connection on DEMO-PROD"),
        Some(vt100::Color::Idx(1)),
        "{}",
        tui.screen()
    );
    tui.send("write_e2e_prod Tab").unwrap();
    pick_type(&mut tui, "HTTP");
    tui.send("C-s").unwrap();
    tui.wait_for("y save", WAIT).unwrap();
    tui.send("Enter").unwrap();
    tui.wait_gone("y save", WAIT).unwrap();
    tui.wait_for("Add connection on DEMO-PROD", WAIT).unwrap();
    assert!(tui.screen().contains("⇥ next field"), "{}", tui.screen());
    tui.send("C-s").unwrap();
    tui.wait_for("y save", WAIT).unwrap();
    tui.send("y").unwrap();
    tui.wait_for("Added write_e2e_prod.", WAIT).unwrap();
    select(&mut tui, "write_e2e_prod");

    tui.send("d").unwrap();
    tui.wait_for("Delete on DEMO-PROD", WAIT).unwrap();
    tui.wait_for("type  http", WAIT).unwrap();
    tui.send("y").unwrap();
    tui.wait_for("Deleted write_e2e_prod.", WAIT).unwrap();
}

#[test]
#[ignore]
fn read_only_has_no_connection_keys() {
    let mut tui = spawn("connection-edits-ro");
    tui.send("i i").unwrap();
    open_connections(&mut tui);
    assert!(!tui.screen().contains("a add"), "{}", tui.screen());
    tui.send("a").unwrap();
    tui.wait_for("This instance is read-only.", WAIT).unwrap();
    assert!(!tui.screen().contains("Add connection on"));
}
