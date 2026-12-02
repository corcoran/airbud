#![cfg(feature = "e2e")]
//! Needs the demo Airflow: run `demo/up.sh` first. Writes only to `write_pause`.

use std::path::Path;
use std::time::Duration;

use airbud::airflow::auth::Auth;
use airbud::airflow::client::{AirflowClient, AirflowWriter};
use airbud::airflow::v1::V1Client;
use airbud::airflow::v1_writer::V1Writer;
use airbud::dev::pty::Tui;

const BIN: &str = env!("CARGO_BIN_EXE_airbud");
const CONFIG: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/demo/actions.yaml");
const WAIT: Duration = Duration::from_secs(30);
const DAG: &str = "write_pause";

fn client() -> V1Client {
    V1Client::new(
        "http://127.0.0.1:18080".parse().unwrap(),
        Auth::Basic {
            username: "admin".into(),
            password: "admin".into(),
        },
    )
}

fn is_paused() -> bool {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async { client().dag_details(DAG).await.unwrap().dag.is_paused })
}

fn set_paused(paused: bool) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let c = client();
        V1Writer::sharing(&c).set_paused(DAG, paused).await.unwrap();
    });
}

static ONE_AT_A_TIME: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Unpauses `write_pause` when created and again when dropped, also on failure.
struct Restore;

impl Restore {
    fn new() -> Restore {
        set_paused(false);
        Restore
    }
}

impl Drop for Restore {
    fn drop(&mut self) {
        set_paused(false);
    }
}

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

fn select(tui: &mut Tui) {
    tui.wait_for_runs(WAIT).unwrap();
    for _ in 0..60 {
        if tui.inverse_at(DAG) == Some(true) {
            break;
        }
        tui.send("Down").unwrap();
        std::thread::sleep(Duration::from_millis(150));
    }
    assert_eq!(tui.inverse_at(DAG), Some(true), "{}", tui.screen());
}

#[test]
#[ignore]
fn pause_and_unpause_on_a_plain_instance() {
    let _lock = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let _restore = Restore::new();
    let mut tui = spawn("actions-plain");
    select(&mut tui);
    tui.send("p").unwrap();
    tui.wait_for("Pause write_pause?", WAIT).unwrap();
    tui.send("Enter").unwrap();
    tui.wait_for("Paused write_pause.", WAIT).unwrap();
    assert!(is_paused());
    tui.send("p").unwrap();
    tui.wait_for("Unpause write_pause?", WAIT).unwrap();
    tui.send("y").unwrap();
    tui.wait_for("Unpaused write_pause.", WAIT).unwrap();
    assert!(!is_paused());
}

#[test]
#[ignore]
fn production_takes_only_y() {
    let _lock = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let _restore = Restore::new();
    let mut tui = spawn("actions-prod");
    tui.wait_for_runs(WAIT).unwrap();
    tui.send("i").unwrap();
    select(&mut tui);
    tui.send("p").unwrap();
    tui.wait_for("Pause on DEMO-PROD", WAIT).unwrap();
    assert_eq!(
        tui.fg_at("Pause on DEMO-PROD"),
        Some(vt100::Color::Idx(1)),
        "{}",
        tui.screen()
    );
    tui.send("Enter").unwrap();
    tui.wait_gone("Pause on DEMO-PROD", WAIT).unwrap();
    assert!(!is_paused());
    tui.send("p").unwrap();
    tui.wait_for("Pause on DEMO-PROD", WAIT).unwrap();
    tui.send("y").unwrap();
    tui.wait_for("Paused write_pause.", WAIT).unwrap();
    assert!(is_paused());
    tui.send("p").unwrap();
    tui.wait_for("Unpause on DEMO-PROD", WAIT).unwrap();
    tui.send("y").unwrap();
    tui.wait_for("Unpaused write_pause.", WAIT).unwrap();
    assert!(!is_paused());
}

#[test]
#[ignore]
fn keys_typed_or_pasted_ahead_never_confirm() {
    let _lock = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let _restore = Restore::new();
    let mut tui = spawn("actions-ahead");
    select(&mut tui);
    tui.paste("py\r").unwrap();
    std::thread::sleep(Duration::from_secs(1));
    assert!(!tui.screen().contains("Pause on"), "{}", tui.screen());
    // One write, so `p` and `y` arrive together
    tui.send("py").unwrap();
    tui.wait_for("Pause on demo", WAIT).unwrap();
    std::thread::sleep(Duration::from_secs(1));
    assert!(!tui.screen().contains("Sending…"), "{}", tui.screen());
    assert!(!is_paused());
    tui.send("Esc").unwrap();
    tui.wait_gone("Pause on demo", WAIT).unwrap();
    assert!(!is_paused());
}

#[test]
#[ignore]
fn read_only_hides_p_and_says_so() {
    let _lock = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let _restore = Restore::new();
    let mut tui = spawn("actions-ro");
    tui.wait_for_runs(WAIT).unwrap();
    tui.send("i i").unwrap();
    select(&mut tui);
    assert!(!tui.screen().contains("p pause"), "{}", tui.screen());
    tui.send("p").unwrap();
    tui.wait_for("This instance is read-only.", WAIT).unwrap();
    assert!(!tui.screen().contains("Pause write_pause?"));
    assert!(!is_paused());
}
