#![cfg(feature = "e2e")]
//! Needs the demo Airflow: run `demo/up.sh` first. Writes only to `write_pause`,
//! `write_trigger`, `write_clear`, `write_clear_wide`, `write_mark` and
//! `write_mark_linked`, and deletes the runs it makes.

use std::path::Path;
use std::time::Duration;

use airbud::airflow::auth::Auth;
use airbud::airflow::client::{
    AirflowClient, AirflowWriter, MarkState, MarkTask, RunQuery, TiKey, Trigger,
};
use airbud::airflow::types::DagRun;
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
    spawn_sized(name, 160, 40)
}

fn spawn_sized(name: &str, cols: u16, rows: u16) -> Tui {
    let cache = std::env::temp_dir().join(format!("airbud-e2e-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&cache).unwrap();
    let arg = cache.to_string_lossy().into_owned();
    Tui::spawn(
        Path::new(BIN),
        &["--config", CONFIG, "--cache-dir", &arg],
        cols,
        rows,
        &[("AIRBUD_DEMO_PASSWORD", "admin")],
    )
    .unwrap()
}

fn select(tui: &mut Tui) {
    select_dag(tui, DAG);
}

fn select_dag(tui: &mut Tui, dag_id: &str) {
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

const TRIGGER_DAG: &str = "write_trigger";

fn runs_of(dag_id: &str) -> Vec<DagRun> {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let query = RunQuery {
            order_by: Some("-execution_date".into()),
            ..RunQuery::default()
        };
        client().list_dag_runs(dag_id, &query).await.unwrap().items
    })
}

/// Deletes the runs of `dag_id` a test made, also on failure.
struct DeleteNewRuns {
    dag_id: &'static str,
    before: std::collections::HashSet<String>,
}

impl DeleteNewRuns {
    fn new(dag_id: &'static str) -> DeleteNewRuns {
        let before = runs_of(dag_id).into_iter().map(|r| r.dag_run_id).collect();
        DeleteNewRuns { dag_id, before }
    }

    fn made(&self) -> Vec<DagRun> {
        runs_of(self.dag_id)
            .into_iter()
            .filter(|r| !self.before.contains(&r.dag_run_id))
            .collect()
    }
}

impl Drop for DeleteNewRuns {
    /// A run the scheduler is just picking up can refuse a delete, or still be
    /// listed after one, so this deletes and lists again until none is left.
    fn drop(&mut self) {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let http = reqwest::Client::new();
        for _ in 0..15 {
            let made = self.made();
            if made.is_empty() {
                return;
            }
            rt.block_on(async {
                for run in made {
                    let url = format!(
                        "http://127.0.0.1:18080/api/v1/dags/{}/dagRuns/{}",
                        self.dag_id,
                        urlencoding::encode(&run.dag_run_id)
                    );
                    let _ = http
                        .delete(&url)
                        .basic_auth("admin", Some("admin"))
                        .send()
                        .await;
                }
            });
            std::thread::sleep(Duration::from_secs(1));
        }
    }
}

#[test]
#[ignore]
fn trigger_with_params_and_an_extra_key_on_a_plain_instance() {
    let _lock = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let runs = DeleteNewRuns::new(TRIGGER_DAG);
    let mut tui = spawn("actions-trigger");
    select_dag(&mut tui, TRIGGER_DAG);
    tui.send("t").unwrap();
    tui.wait_for("Trigger write_trigger on demo", WAIT).unwrap();
    tui.wait_for("window_days", WAIT).unwrap();
    tui.wait_for("^E edit as JSON", WAIT).unwrap();
    // region, window_days, then the other-conf line
    tui.send("Down Down Backspace Backspace").unwrap();
    tui.paste(r#"{"extra_key": "e2e"}"#).unwrap();
    tui.send("Enter").unwrap();
    tui.wait_for("Triggered write_trigger. Run ", WAIT).unwrap();
    let made = runs.made();
    assert_eq!(made.len(), 1, "{made:?}");
    assert_eq!(
        made[0].conf,
        Some(serde_json::json!({"window_days": 7, "region": "east", "extra_key": "e2e"}))
    );
}

#[test]
#[ignore]
fn trigger_on_production_needs_y_on_the_summary() {
    let _lock = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let runs = DeleteNewRuns::new(TRIGGER_DAG);
    let mut tui = spawn("actions-trigger-prod");
    tui.send("i").unwrap();
    select_dag(&mut tui, TRIGGER_DAG);
    tui.send("t").unwrap();
    tui.wait_for("Trigger write_trigger on DEMO-PROD", WAIT)
        .unwrap();
    tui.wait_for("window_days", WAIT).unwrap();
    tui.send("Enter").unwrap();
    tui.wait_for("Trigger on DEMO-PROD", WAIT).unwrap();
    assert_eq!(
        tui.fg_at("Trigger on DEMO-PROD"),
        Some(vt100::Color::Idx(1))
    );
    tui.send("Enter").unwrap();
    tui.wait_gone("Trigger on DEMO-PROD", WAIT).unwrap();
    tui.wait_for("Trigger write_trigger on DEMO-PROD", WAIT)
        .unwrap();
    std::thread::sleep(Duration::from_secs(1));
    assert!(runs.made().is_empty(), "⏎ on the summary sent nothing");
    tui.send("Enter").unwrap();
    tui.wait_for("Trigger on DEMO-PROD", WAIT).unwrap();
    tui.send("y").unwrap();
    tui.wait_for("Triggered write_trigger. Run ", WAIT).unwrap();
    assert_eq!(runs.made().len(), 1);
}

#[test]
#[ignore]
fn a_bad_param_shows_airflows_message_in_the_form() {
    let _lock = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let runs = DeleteNewRuns::new(TRIGGER_DAG);
    let mut tui = spawn("actions-trigger-bad");
    select_dag(&mut tui, TRIGGER_DAG);
    tui.send("t").unwrap();
    tui.wait_for("window_days", WAIT).unwrap();
    tui.send("Down Backspace 9 9 Enter").unwrap();
    tui.wait_for("greater than the maximum", WAIT).unwrap();
    assert!(
        tui.screen().contains("Trigger write_trigger on demo"),
        "the form stays open:\n{}",
        tui.screen()
    );
    assert!(runs.made().is_empty());
}

#[test]
#[ignore]
fn read_only_hides_t_and_says_so() {
    let mut tui = spawn("actions-trigger-ro");
    tui.send("i i").unwrap();
    select_dag(&mut tui, TRIGGER_DAG);
    assert!(!tui.screen().contains("t trigger"), "{}", tui.screen());
    tui.send("t").unwrap();
    tui.wait_for("This instance is read-only.", WAIT).unwrap();
    assert!(!tui.screen().contains("Trigger write_trigger on"));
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
    tui.wait_for("y or ⏎ pause  Esc cancel", WAIT).unwrap();
    assert!(
        tui.screen()
            .contains("Runs that already started will finish."),
        "{}",
        tui.screen()
    );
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
    tui.wait_for("Cancelled. On production, only y confirms.", WAIT)
        .unwrap();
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

const CLEAR_DAG: &str = "write_clear";

/// Starts a `write_clear` run and waits for it to fail: `load` always does.
fn failed_clear_run() -> String {
    failed_run(CLEAR_DAG)
}

/// Starts a run of `dag_id` and waits for it to fail.
fn failed_run(dag_id: &str) -> String {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let run = rt.block_on(async {
        let c = client();
        let empty = Trigger {
            conf: serde_json::Map::new(),
            logical_date: None,
            note: None,
        };
        V1Writer::sharing(&c)
            .trigger(dag_id, &empty)
            .await
            .unwrap()
            .dag_run_id
    });
    wait_run_failed(dag_id, &run);
    run
}

/// Waits up to 90 s for a run to fail.
fn wait_run_failed(dag_id: &str, run: &str) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let c = client();
        for _ in 0..90 {
            let state = c.dag_run(dag_id, run).await.unwrap().state;
            if format!("{state:?}") == "Failed" {
                return;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        panic!("run {run} did not fail within 90 s");
    })
}

/// Starts a run of `dag_id` with this logical date, without waiting.
fn run_at(dag_id: &str, logical_date: chrono::DateTime<chrono::Utc>) -> String {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let c = client();
        let at = Trigger {
            conf: serde_json::Map::new(),
            logical_date: Some(logical_date),
            note: None,
        };
        V1Writer::sharing(&c)
            .trigger(dag_id, &at)
            .await
            .unwrap()
            .dag_run_id
    })
}

fn load_try(run_id: &str) -> u32 {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let key = TiKey {
            dag_id: CLEAR_DAG.into(),
            run_id: run_id.into(),
            task_id: "load".into(),
            map_index: None,
        };
        client().task_instance(&key).await.unwrap().try_number
    })
}

/// Waits up to 90 s for `load` to start its second try.
fn wait_for_second_try(run_id: &str) {
    for _ in 0..90 {
        if load_try(run_id) >= 2 {
            return;
        }
        std::thread::sleep(Duration::from_secs(1));
    }
    panic!("load in {run_id} never started a second try");
}

/// Opens `write_clear`'s view and waits for its runs.
fn open_clear_dag(tui: &mut Tui) {
    open_dag_view(tui, CLEAR_DAG);
}

/// Opens the view of `dag_id` and waits for its runs.
fn open_dag_view(tui: &mut Tui, dag_id: &str) {
    select_dag(tui, dag_id);
    tui.send("Enter").unwrap();
    tui.wait_for_grid_runs(WAIT).unwrap();
}

/// Sends grid moves and waits for the side panel's title to show `title`.
/// Moves made before the DAG's details arrive land only once they do.
fn move_to(tui: &mut Tui, keys: &str, title: &str) {
    tui.send(keys).unwrap();
    tui.wait_for(title, WAIT).unwrap();
}

#[test]
#[ignore]
fn clear_the_failed_tasks_of_a_run_on_a_plain_instance() {
    let _lock = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let _runs = DeleteNewRuns::new(CLEAR_DAG);
    let run = failed_clear_run();
    let mut tui = spawn("actions-clear");
    open_clear_dag(&mut tui);
    move_to(&mut tui, "Right", "┌ Run ");
    tui.send("x").unwrap();
    tui.wait_for("Clear on demo", WAIT).unwrap();
    tui.wait_for("▸ 1  only the failed tasks", WAIT).unwrap();
    tui.wait_for("These 2 tasks will run again:", WAIT).unwrap();
    tui.send("y").unwrap();
    tui.wait_for("Cleared 2 tasks in write_clear.", WAIT)
        .unwrap();
    wait_for_second_try(&run);
}

#[test]
#[ignore]
fn clear_on_production_takes_only_y() {
    let _lock = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let _runs = DeleteNewRuns::new(CLEAR_DAG);
    let run = failed_clear_run();
    let mut tui = spawn("actions-clear-prod");
    tui.send("i").unwrap();
    open_clear_dag(&mut tui);
    move_to(&mut tui, "Right Down Down", " · load ─");
    tui.send("x").unwrap();
    tui.wait_for("Clear on DEMO-PROD", WAIT).unwrap();
    assert_eq!(tui.fg_at("Clear on DEMO-PROD"), Some(vt100::Color::Idx(1)));
    tui.wait_for("▸ 2  this task + downstream", WAIT).unwrap();
    tui.wait_for("These 2 tasks will run again:", WAIT).unwrap();
    tui.send("Enter").unwrap();
    tui.wait_gone("Clear on DEMO-PROD", WAIT).unwrap();
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(load_try(&run), 1, "Enter on production sent nothing");
    tui.send("x").unwrap();
    tui.wait_for("These 2 tasks will run again:", WAIT).unwrap();
    tui.send("y").unwrap();
    tui.wait_for("Cleared 2 tasks in write_clear.", WAIT)
        .unwrap();
    wait_for_second_try(&run);
}

#[test]
#[ignore]
fn read_only_hides_x_and_says_so() {
    let mut tui = spawn("actions-clear-ro");
    tui.send("i i").unwrap();
    select_dag(&mut tui, CLEAR_DAG);
    tui.send("Enter").unwrap();
    tui.wait_for("E events", WAIT).unwrap();
    assert!(!tui.screen().contains("x clear"), "{}", tui.screen());
    tui.send("Right x").unwrap();
    tui.wait_for("This instance is read-only.", WAIT).unwrap();
    assert!(!tui.screen().contains("Clear on"));
}

const WIDE_DAG: &str = "write_clear_wide";

#[test]
#[ignore]
fn clearing_every_task_of_a_wide_run_warns_about_the_ones_that_succeeded() {
    let _lock = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let _runs = DeleteNewRuns::new(WIDE_DAG);
    failed_run(WIDE_DAG);
    let mut tui = spawn("actions-clear-wide");
    open_dag_view(&mut tui, WIDE_DAG);
    move_to(&mut tui, "Right", "┌ Run ");
    tui.send("x").unwrap();
    tui.wait_for("These 2 tasks will run again:", WAIT).unwrap();
    let screen = tui.screen();
    assert!(
        screen.contains("load_customers") && screen.contains("report"),
        "{screen}"
    );
    assert!(!screen.contains("already succeeded"), "{screen}");
    tui.send("2").unwrap();
    tui.wait_for("These 8 tasks will run again:", WAIT).unwrap();
    tui.wait_for("notify ×3", WAIT).unwrap();
    tui.wait_for("already succeeded", WAIT).unwrap();
    tui.send("y").unwrap();
    tui.wait_for("Cleared 8 tasks in write_clear_wide.", WAIT)
        .unwrap();
}

#[test]
#[ignore]
fn a_short_clear_dialog_scrolls_to_every_task() {
    let _lock = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let _runs = DeleteNewRuns::new(WIDE_DAG);
    failed_run(WIDE_DAG);
    let mut tui = spawn_sized("actions-clear-short", 60, 16);
    // The list shows too few rows at this size to move down to the DAG, so search for it.
    tui.wait_for("failing now", WAIT).unwrap();
    tui.send("/").unwrap();
    std::thread::sleep(Duration::from_secs(1));
    tui.send(WIDE_DAG).unwrap();
    tui.wait_for("1 of ", WAIT).unwrap();
    tui.send("Enter Enter").unwrap();
    tui.wait_for_grid_runs(WAIT).unwrap();
    tui.send("Right").unwrap();
    std::thread::sleep(Duration::from_secs(1));
    tui.send("x").unwrap();
    tui.wait_for("Clear on demo", WAIT).unwrap();
    tui.send("2").unwrap();
    tui.wait_for("These 8 tasks will run again:", WAIT).unwrap();
    tui.wait_for("more lines", WAIT).unwrap();
    let mut seen = tui.screen();
    for _ in 0..20 {
        tui.send("Down").unwrap();
        std::thread::sleep(Duration::from_millis(200));
        let screen = tui.screen();
        assert!(
            screen.contains("write_clear_wide · run"),
            "header pinned:\n{screen}"
        );
        seen.push_str(&screen);
    }
    for text in [
        "extract",
        "load_orders",
        "load_products",
        "load_customers",
        "transform",
        "publish",
        "notify ×3",
        "report",
        "already succeeded",
    ] {
        assert!(seen.contains(text), "{text:?} never shown:\n{seen}");
    }
    tui.send("Esc").unwrap();
    tui.wait_gone("Clear on demo", WAIT).unwrap();
}

const MARK_DAG: &str = "write_mark";
const MARK_LINKED_DAG: &str = "write_mark_linked";

fn ti_state(dag_id: &str, run: &str, task: &str) -> String {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let key = TiKey {
            dag_id: dag_id.into(),
            run_id: run.into(),
            task_id: task.into(),
            map_index: None,
        };
        let state = client().task_instance(&key).await.unwrap().state;
        format!("{state:?}")
    })
}

/// Polls up to `secs` seconds until the task instance is in `state` (as `{:?}` prints it,
/// or `not:State` for any other state).
fn wait_ti(dag_id: &str, run: &str, task: &str, state: &str, secs: u64) {
    let mut last = String::new();
    for _ in 0..secs {
        last = ti_state(dag_id, run, task);
        let ok = match state.strip_prefix("not:") {
            Some(other) => last != other,
            None => last == state,
        };
        if ok {
            return;
        }
        std::thread::sleep(Duration::from_secs(1));
    }
    panic!("{dag_id}/{task} in {run} is {last}, not {state}, after {secs} s");
}

/// Waits up to 90 s for the tasks Airflow runs again to finish. Until then it
/// can refuse to delete the run.
fn wait_run_success(dag_id: &str, run: &str) {
    for _ in 0..90 {
        if run_state(dag_id, run) == "Success" {
            return;
        }
        std::thread::sleep(Duration::from_secs(1));
    }
    panic!("run {run} did not succeed within 90 s");
}

fn run_state(dag_id: &str, run: &str) -> String {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async { format!("{:?}", client().dag_run(dag_id, run).await.unwrap().state) })
}

/// Sends Down until the side panel's title shows `title`.
fn down_to(tui: &mut Tui, title: &str) {
    for _ in 0..12 {
        if tui.screen().contains(title) {
            return;
        }
        tui.send("Down").unwrap();
        std::thread::sleep(Duration::from_millis(300));
    }
    assert!(tui.screen().contains(title), "{}", tui.screen());
}

/// Presses `m` until the dialog titled `title` is up. While the run's tasks
/// are loading, `m` says so in a toast and opens nothing.
fn press_m_until(tui: &mut Tui, title: &str) {
    for _ in 0..10 {
        tui.send("m").unwrap();
        if tui.wait_for(title, Duration::from_secs(3)).is_ok() {
            return;
        }
    }
    tui.wait_for(title, WAIT).unwrap();
}

#[test]
#[ignore]
fn mark_a_failed_task_success_reruns_what_follows() {
    let _lock = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let _runs = DeleteNewRuns::new(MARK_DAG);
    let _linked = DeleteNewRuns::new(MARK_LINKED_DAG);
    let run = failed_run(MARK_DAG);
    let mut tui = spawn("actions-mark");
    open_dag_view(&mut tui, MARK_DAG);
    move_to(&mut tui, "Right Down Down", " · load ─");
    press_m_until(&mut tui, "Mark on demo");
    tui.wait_for("Airflow will run these again:", WAIT).unwrap();
    tui.wait_for("publish", WAIT).unwrap();
    tui.wait_for("notify", WAIT).unwrap();
    tui.send("y").unwrap();
    tui.wait_for("Marked load success in write_mark.", WAIT)
        .unwrap();
    wait_ti(MARK_DAG, &run, "publish", "not:UpstreamFailed", 90);
    wait_run_success(MARK_DAG, &run);
}

#[test]
#[ignore]
fn mark_a_running_run_failed_stops_the_sensor() {
    let _lock = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let _runs = DeleteNewRuns::new(MARK_DAG);
    let _linked = DeleteNewRuns::new(MARK_LINKED_DAG);
    let run = run_at(MARK_LINKED_DAG, chrono::Utc::now());
    wait_ti(MARK_LINKED_DAG, &run, "wait", "Running", 90);
    let mut tui = spawn("actions-mark-run");
    open_dag_view(&mut tui, MARK_LINKED_DAG);
    move_to(&mut tui, "Right", "┌ Run ");
    press_m_until(&mut tui, "Mark on demo");
    tui.wait_for("▸ 2  failed", WAIT).unwrap();
    tui.wait_for("running → failed (stopped)", WAIT).unwrap();
    tui.wait_for("report has no state and never runs.", WAIT)
        .unwrap();
    tui.send("y").unwrap();
    tui.wait_for("Marked run ", WAIT).unwrap();
    for _ in 0..30 {
        if run_state(MARK_LINKED_DAG, &run) == "Failed" {
            return;
        }
        std::thread::sleep(Duration::from_secs(1));
    }
    panic!("the run did not fail within 30 s");
}

#[test]
#[ignore]
fn the_mark_preview_lists_failed_tasks_in_the_linked_dag() {
    let _lock = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let _runs = DeleteNewRuns::new(MARK_DAG);
    let _linked = DeleteNewRuns::new(MARK_LINKED_DAG);
    let date = chrono::Utc::now();
    let run = run_at(MARK_DAG, date);
    wait_run_failed(MARK_DAG, &run);
    let linked = run_at(MARK_LINKED_DAG, date);
    wait_ti(MARK_LINKED_DAG, &linked, "wait", "Running", 90);
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let c = client();
        let mark = MarkTask {
            run_id: linked.clone(),
            task_id: "wait".into(),
            map_index: None,
            state: MarkState::Failed,
        };
        V1Writer::sharing(&c)
            .mark_task(MARK_LINKED_DAG, &mark)
            .await
            .unwrap();
    });
    wait_ti(MARK_LINKED_DAG, &linked, "report", "UpstreamFailed", 90);
    let mut tui = spawn("actions-mark-linked");
    open_dag_view(&mut tui, MARK_DAG);
    move_to(&mut tui, "Right Down Down", " · load ─");
    press_m_until(&mut tui, "Mark on demo");
    tui.wait_for("And these failed tasks in other DAGs:", WAIT)
        .unwrap();
    tui.wait_for("write_mark_linked · wait", WAIT).unwrap();
    tui.send("Esc").unwrap();
    tui.wait_gone("Mark on demo", WAIT).unwrap();
}

/// Sends Down until `text` is on screen.
fn scroll_to(tui: &mut Tui, text: &str) {
    for _ in 0..40 {
        if tui.screen().contains(text) {
            return;
        }
        tui.send("Down").unwrap();
        std::thread::sleep(Duration::from_millis(200));
    }
    assert!(
        tui.screen().contains(text),
        "{text:?} never shown:\n{}",
        tui.screen()
    );
}

#[test]
#[ignore]
fn a_short_mark_dialog_scrolls_to_the_other_dag_rows_and_the_last_note() {
    let _lock = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let _runs = DeleteNewRuns::new(MARK_DAG);
    let _linked = DeleteNewRuns::new(MARK_LINKED_DAG);
    let date = chrono::Utc::now();
    let run = run_at(MARK_DAG, date);
    wait_run_failed(MARK_DAG, &run);
    let linked = run_at(MARK_LINKED_DAG, date);
    wait_ti(MARK_LINKED_DAG, &linked, "wait", "Running", 90);
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let c = client();
        let mark = MarkTask {
            run_id: linked.clone(),
            task_id: "wait".into(),
            map_index: None,
            state: MarkState::Failed,
        };
        V1Writer::sharing(&c)
            .mark_task(MARK_LINKED_DAG, &mark)
            .await
            .unwrap();
    });
    wait_ti(MARK_LINKED_DAG, &linked, "report", "UpstreamFailed", 90);
    let mut tui = spawn_sized("actions-mark-short", 60, 20);
    // The list shows too few rows at this size to move down to the DAG, so search for it.
    tui.wait_for("failing now", WAIT).unwrap();
    tui.send("/").unwrap();
    std::thread::sleep(Duration::from_secs(1));
    tui.send("write_mark").unwrap();
    tui.wait_for("2 of ", WAIT).unwrap();
    tui.send("Enter Enter").unwrap();
    tui.wait_for_grid_runs(WAIT).unwrap();
    // The side panel is hidden at this width, so there is no title to wait for.
    tui.send("Right Down Down").unwrap();
    std::thread::sleep(Duration::from_secs(1));
    press_m_until(&mut tui, "Mark on demo");
    tui.wait_for("more lines", WAIT).unwrap();
    tui.wait_for("· load", WAIT).unwrap();
    assert!(!tui.screen().contains("write_mark_linked · wait"));
    scroll_to(&mut tui, "write_mark_linked · wait");
    scroll_to(&mut tui, "Finished runs among these go back to queued.");
    tui.send("Esc").unwrap();
    tui.wait_gone("Mark on demo", WAIT).unwrap();
}

#[test]
#[ignore]
fn m_on_the_link_task_opens_nothing() {
    let _lock = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let _runs = DeleteNewRuns::new(MARK_DAG);
    let _linked = DeleteNewRuns::new(MARK_LINKED_DAG);
    failed_run(MARK_DAG);
    let mut tui = spawn("actions-mark-link");
    open_dag_view(&mut tui, MARK_DAG);
    move_to(&mut tui, "Right Down", "┌ ");
    down_to(&mut tui, " · link ─");
    tui.send("m").unwrap();
    tui.wait_for("This task links to another DAG.", WAIT)
        .unwrap();
    assert!(!tui.screen().contains("Mark on demo"), "{}", tui.screen());
}

#[test]
#[ignore]
fn mark_on_production_takes_only_y() {
    let _lock = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let _runs = DeleteNewRuns::new(MARK_DAG);
    let _linked = DeleteNewRuns::new(MARK_LINKED_DAG);
    let run = failed_run(MARK_DAG);
    let mut tui = spawn("actions-mark-prod");
    tui.send("i").unwrap();
    open_dag_view(&mut tui, MARK_DAG);
    move_to(&mut tui, "Right Down Down", " · load ─");
    press_m_until(&mut tui, "Mark on DEMO-PROD");
    assert_eq!(tui.fg_at("Mark on DEMO-PROD"), Some(vt100::Color::Idx(1)));
    tui.wait_for("Airflow will run these again:", WAIT).unwrap();
    tui.send("Enter").unwrap();
    tui.wait_gone("Mark on DEMO-PROD", WAIT).unwrap();
    tui.wait_for("Cancelled. On production, only y confirms.", WAIT)
        .unwrap();
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(ti_state(MARK_DAG, &run, "load"), "Failed");
    tui.send("m").unwrap();
    tui.wait_for("Airflow will run these again:", WAIT).unwrap();
    tui.send("y").unwrap();
    tui.wait_for("Marked load success in write_mark.", WAIT)
        .unwrap();
    wait_ti(MARK_DAG, &run, "load", "Success", 30);
    wait_run_success(MARK_DAG, &run);
}

#[test]
#[ignore]
fn read_only_hides_m_and_says_so() {
    let mut tui = spawn("actions-mark-ro");
    tui.send("i i").unwrap();
    select_dag(&mut tui, MARK_DAG);
    tui.send("Enter").unwrap();
    tui.wait_for("E events", WAIT).unwrap();
    assert!(!tui.screen().contains("m mark"), "{}", tui.screen());
    tui.send("Right m").unwrap();
    tui.wait_for("This instance is read-only.", WAIT).unwrap();
    assert!(!tui.screen().contains("Mark on"));
}

#[test]
#[ignore]
fn the_trigger_form_is_115_columns_wide_shows_each_default_and_marks_the_focus() {
    let mut tui = spawn("actions-trigger-width");
    select_dag(&mut tui, TRIGGER_DAG);
    tui.send("t").unwrap();
    tui.wait_for("Trigger write_trigger on demo", WAIT).unwrap();
    tui.wait_for("default: 7", WAIT).unwrap();
    let screen = tui.screen();
    let top = screen
        .lines()
        .find(|l| l.contains("Trigger write_trigger on demo"))
        .unwrap();
    let from = top.chars().position(|c| c == '┌').unwrap();
    let to = top.chars().position(|c| c == '┐').unwrap();
    assert_eq!(to - from + 1, 115, "{screen}");
    assert!(screen.contains("default: 7"), "{screen}");
    assert!(screen.contains("default: east"), "{screen}");
    assert_eq!(tui.inverse_at("▸"), Some(true), "{screen}");
    tui.send("Esc").unwrap();
    tui.wait_gone("Trigger write_trigger on demo", WAIT)
        .unwrap();
}
