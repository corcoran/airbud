#![cfg(feature = "e2e")]
//! `discover` and the first-run question, through a pseudo-terminal. The
//! environments come from a fake JSON file, and the AWS variables point
//! nowhere, so nothing can reach real AWS.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use airbud::dev::pty::Tui;

const BIN: &str = env!("CARGO_BIN_EXE_airbud");
const WAIT: Duration = Duration::from_secs(10);

static NEXT: AtomicUsize = AtomicUsize::new(0);

const TWO: &str = r#"{"profiles":["default"],"regions":{"default":"us-east-1"},"results":{"default/us-east-1":[
{"arn":"arn:aws:airflow:us-east-1:111111111111:environment/prod","name":"prod","airflow_version":"2.10.3","status":"AVAILABLE"},
{"arn":"arn:aws:airflow:us-east-1:111111111111:environment/staging","name":"staging","airflow_version":"2.10.3","status":"AVAILABLE"}]}}"#;

const ONE: &str = r#"{"profiles":["default"],"regions":{"default":"us-east-1"},"results":{"default/us-east-1":[
{"arn":"arn:aws:airflow:us-east-1:111111111111:environment/prod","name":"prod","airflow_version":"2.10.3","status":"AVAILABLE"}]}}"#;

const ONE_UNREADABLE: &str = r#"{"profiles":["default"],"regions":{"default":"us-east-1"},"results":{"default/us-east-1":[
{"arn":"arn:aws:airflow:us-east-1:111111111111:environment/prod","name":"prod","airflow_version":"2.10.3","status":"AVAILABLE"},
{"arn":"arn:aws:airflow:us-east-1:111111111111:environment/secret","name":"secret","airflow_version":"2.10.3","status":"AVAILABLE","get":"denied"}]}}"#;

const EXPIRED: &str = r#"{"profiles":["default"],"regions":{"default":"us-east-1"},"results":{"default/us-east-1":"expired"}}"#;

/// A temp dir, removed when dropped.
struct Dir(PathBuf);

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// `tui` is declared first so the child is killed before the dir is removed.
struct Session {
    tui: Tui,
    dir: Dir,
}

impl Session {
    fn config(&self) -> PathBuf {
        self.dir.0.join("config.yaml")
    }
}

/// Spawns the app with `args`, then `--config <dir>/config.yaml`. `config` is
/// written there first when given.
fn spawn(fake: &str, config: Option<&str>, args: &[&str]) -> Session {
    let dir = Dir(std::env::temp_dir().join(format!(
        "airbud-e2e-discover-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )));
    std::fs::create_dir_all(&dir.0).unwrap();
    let config_path = dir.0.join("config.yaml");
    if let Some(text) = config {
        std::fs::write(&config_path, text).unwrap();
    }
    let fake_path = dir.0.join("fake.json");
    std::fs::write(&fake_path, fake).unwrap();
    let (fake_s, none_s, config_s, cache_s) = (
        fake_path.to_string_lossy().into_owned(),
        dir.0.join("none").to_string_lossy().into_owned(),
        config_path.to_string_lossy().into_owned(),
        dir.0.join("cache").to_string_lossy().into_owned(),
    );
    let mut all: Vec<&str> = args.to_vec();
    all.extend(["--config", &config_s]);
    if args.is_empty() {
        all.extend(["--cache-dir", &cache_s]);
    }
    let tui = Tui::spawn(
        Path::new(BIN),
        &all,
        100,
        24,
        &[
            ("AIRBUD_FAKE_DISCOVERY", &fake_s),
            ("AWS_CONFIG_FILE", &none_s),
            ("AWS_SHARED_CREDENTIALS_FILE", &none_s),
            ("AWS_EC2_METADATA_DISABLED", "true"),
            ("AWS_PROFILE", "default"),
            ("AWS_ACCESS_KEY_ID", ""),
            ("AWS_SECRET_ACCESS_KEY", ""),
            ("AWS_SESSION_TOKEN", ""),
        ],
    )
    .unwrap();
    Session { tui, dir }
}

const QUESTION: &str = "No config yet. Look for your MWAA environments now? [Y/n]";

#[test]
fn first_run_asks_adds_and_starts() {
    let mut s = spawn(TWO, None, &[]);
    s.tui.wait_for(QUESTION, WAIT).unwrap();
    s.tui.send("Enter").unwrap();
    s.tui.wait_for("Enter for all", WAIT).unwrap();
    s.tui.send("Enter").unwrap();
    s.tui.wait_for("Edit it any time", WAIT).unwrap();
    // The path may wrap onto the next row, so compare with the rows joined.
    let joined = s.tui.screen().replace('\n', "");
    let note = format!("Your config is {}", s.config().display());
    assert!(joined.contains(&note), "{joined}");
    assert!(
        joined.contains("config.yaml.example lists every setting."),
        "{joined}"
    );
    s.tui
        .wait_for("Press Enter to start airbud.", WAIT)
        .unwrap();
    // The whole file is longer than the screen; its last setting sits just above the note.
    let screen = s.tui.screen();
    assert!(screen.contains("# hide_tags_matching:"), "{screen}");
    s.tui.send("Enter").unwrap();
    s.tui.wait_gone("Press Enter to start", WAIT).unwrap();
    // A new cache means the first start of the day, so the splash's black sheet shows.
    let black = Some(vt100::Color::Idx(16));
    s.tui.wait_until_bg(0, 0, WAIT, |bg| bg == black).unwrap();
    s.tui.send("x").unwrap();
    s.tui.wait_until_bg(23, 0, WAIT, |bg| bg != black).unwrap();
    s.tui.wait_for("prod", WAIT).unwrap();
    s.tui.wait_for("1 DAGs", WAIT).unwrap();
    let text = std::fs::read_to_string(s.config()).unwrap();
    assert!(text.contains("name: prod"), "{text}");
    assert!(text.contains("name: staging"), "{text}");
    s.tui.send("q").unwrap();
    s.tui.wait_exit(WAIT).unwrap();
}

#[test]
fn first_run_no_keeps_todays_message() {
    let mut s = spawn(TWO, None, &[]);
    s.tui.wait_for(QUESTION, WAIT).unwrap();
    s.tui.send("n Enter").unwrap();
    s.tui
        .wait_for_wrapped("Copy config.yaml.example there and edit it.", WAIT)
        .unwrap();
    assert_eq!(s.tui.wait_exit(WAIT).unwrap(), 1);
    assert!(!s.config().exists());
}

#[test]
fn first_run_ctrl_d_means_no() {
    let mut s = spawn(TWO, None, &[]);
    s.tui.wait_for(QUESTION, WAIT).unwrap();
    s.tui.send("C-d").unwrap();
    // No newline follows the question, so the message wraps; wait for its start.
    s.tui.wait_for("Can't read the config file", WAIT).unwrap();
    assert_eq!(s.tui.wait_exit(WAIT).unwrap(), 1);
    assert!(
        !s.tui.screen().contains("Looking for"),
        "{}",
        s.tui.screen()
    );
    assert!(!s.config().exists());
}

#[test]
fn first_run_with_nothing_found_exits() {
    let mut s = spawn(EXPIRED, None, &[]);
    s.tui.wait_for(QUESTION, WAIT).unwrap();
    s.tui.send("Enter").unwrap();
    s.tui.wait_for("No new environments found.", WAIT).unwrap();
    s.tui
        .wait_for_wrapped("Copy config.yaml.example there and edit it.", WAIT)
        .unwrap();
    assert_eq!(s.tui.wait_exit(WAIT).unwrap(), 1);
    assert!(!s.config().exists());
}

#[test]
fn discover_counts_profiles_and_environments_it_could_not_read() {
    let mut s = spawn(ONE_UNREADABLE, None, &["discover", "--print"]);
    s.tui
        .wait_for("Looking for MWAA environments in 1 profile…", WAIT)
        .unwrap();
    s.tui
        .wait_for("1 found, 1 couldn't be read (airflow:GetEnvironment)", WAIT)
        .unwrap();
    s.tui.wait_exit(WAIT).unwrap();
    assert!(!s.tui.screen().contains("secret"), "{}", s.tui.screen());
}

#[test]
fn discover_keeps_comments_byte_for_byte() {
    let old = "# My notes\ninstances:\n  # the local one\n  - name: alpha\n    kind: airflow\n    url: http://127.0.0.1:18999\n    username: x\n    password: x\n\n# trailing note\n";
    let mut s = spawn(ONE, Some(old), &["discover"]);
    s.tui.wait_for("Enter for all", WAIT).unwrap();
    s.tui.send("1 Enter").unwrap();
    s.tui.wait_for("Added 1 environment", WAIT).unwrap();
    s.tui.wait_for("Start airbud to see them.", WAIT).unwrap();
    s.tui.wait_exit(WAIT).unwrap();
    let new = std::fs::read_to_string(s.config()).unwrap();
    let start = new.find("  - name: prod").expect("new entry present");
    // Cutting the inserted entry out gives back the old file, byte for byte.
    let entry_len = new[start..]
        .find("\n\n")
        .map(|i| i + 1)
        .unwrap_or(new.len() - start);
    let mut rest = new.clone();
    rest.replace_range(start..start + entry_len, "");
    assert_eq!(rest, old, "new file:\n{new}");
}
