#![cfg(feature = "e2e")]
//! `A` runs the login command. No Airflow is needed: the instances point at
//! ports nothing listens on.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use airbud::dev::pty::Tui;

const BIN: &str = env!("CARGO_BIN_EXE_airbud");
const WAIT: Duration = Duration::from_secs(10);

static NEXT: AtomicUsize = AtomicUsize::new(0);

/// A temp dir with a config in it, removed when dropped.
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

fn spawn(logins: &str, login: &str) -> Session {
    let dir = Dir(std::env::temp_dir().join(format!(
        "airbud-e2e-login-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )));
    std::fs::create_dir_all(&dir.0).unwrap();
    let logins = logins.replace("{dir}", &dir.0.to_string_lossy());
    let config = dir.0.join("config.yaml");
    std::fs::write(
        &config,
        format!(
            "show_splash: never\n{logins}instances:\n  - name: alpha\n    kind: airflow\n    url: http://127.0.0.1:18999\n    username: x\n    password: x\n{login}  - name: beta\n    kind: airflow\n    url: http://127.0.0.1:18998\n    username: x\n    password: x\n"
        ),
    )
    .unwrap();
    let cache = dir.0.join("cache");
    let tui = Tui::spawn(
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
    Session { tui, dir }
}

#[test]
fn a_runs_the_login_and_comes_back() {
    let mut s = spawn(
        "logins:\n  work:\n    command: \"touch {dir}/ran\"\n",
        "    login: work\n",
    );
    s.tui.wait_for("alpha", WAIT).unwrap();
    s.tui.send("A").unwrap();
    s.tui.wait_for("Logged in with work", WAIT).unwrap();
    assert!(s.dir.0.join("ran").exists());
}

#[test]
fn a_failed_login_waits_for_enter() {
    let mut s = spawn(
        "logins:\n  work:\n    command: \"false\"\n",
        "    login: work\n",
    );
    s.tui.wait_for("alpha", WAIT).unwrap();
    s.tui.send("A").unwrap();
    s.tui
        .wait_for(
            "Login command failed (exit 1). Press Enter to go back.",
            WAIT,
        )
        .unwrap();
    s.tui.send("Enter").unwrap();
    s.tui.wait_for("Login command failed.", WAIT).unwrap();
    s.tui.wait_gone("Press Enter to go back", WAIT).unwrap();
}

#[test]
fn keys_typed_during_the_login_are_dropped() {
    let mut s = spawn(
        "logins:\n  work:\n    command: \"printf 'Type now:'; until [ -e {dir}/go ]; do sleep 0.05; done\"\n",
        "    login: work\n",
    );
    s.tui.wait_for("alpha", WAIT).unwrap();
    s.tui.send("A").unwrap();
    s.tui.wait_for("Type now:", WAIT).unwrap();
    s.tui.send("q").unwrap();
    // The echo shows the terminal holds the q before the login ends.
    s.tui.wait_for("Type now:q", WAIT).unwrap();
    std::fs::write(s.dir.0.join("go"), "").unwrap();
    s.tui.wait_for("Logged in with work", WAIT).unwrap();
    // Keys arrive in order, so a q that reached the app quits it before `?`.
    s.tui.send("?").unwrap();
    s.tui.wait_for("show or hide this help", WAIT).unwrap();
}

#[test]
fn a_without_a_login_explains() {
    let mut s = spawn("", "");
    s.tui.wait_for("alpha", WAIT).unwrap();
    s.tui.send("A").unwrap();
    s.tui.wait_for("Add login: to its config", WAIT).unwrap();
}
