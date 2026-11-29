#![cfg(feature = "e2e")]

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use airflow_tui::dev::pty::Tui;

const BIN: &str = env!("CARGO_BIN_EXE_airflow-tui");
const CONFIG: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/demo/e2e.yaml");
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
    let dir = std::env::temp_dir().join(format!(
        "airflow-tui-e2e-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let cache = CacheDir(dir);
    let arg = cache.0.to_string_lossy().into_owned();
    let tui = Tui::spawn(
        Path::new(BIN),
        &["--config", CONFIG, "--cache-dir", &arg],
        cols,
        rows,
        &[],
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
fn production_instance_is_red() {
    let mut tui = spawn(100, 24);
    tui.wait_for("beta", WAIT).unwrap();
    assert_eq!(tui.fg_at("beta"), Some(vt100::Color::Idx(1)));
    assert_ne!(tui.fg_at("alpha"), Some(vt100::Color::Idx(1)));
}

#[test]
fn help_opens_and_closes() {
    let mut tui = spawn(100, 24);
    tui.wait_for("alpha", WAIT).unwrap();
    tui.send("?").unwrap();
    tui.wait_for("Keys", WAIT).unwrap();
    tui.send("Esc").unwrap();
    tui.wait_gone("Keys", WAIT).unwrap();
}

#[test]
fn q_quits_cleanly() {
    let mut tui = spawn(100, 24);
    tui.wait_for("alpha", WAIT).unwrap();
    tui.send("q").unwrap();
    assert_eq!(tui.wait_exit(Duration::from_secs(2)).unwrap(), 0);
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
    // The bar row also holds the names; the first match is the bar tab.
    assert_eq!(tui.inverse_at(" alpha "), Some(true));
    assert_eq!(tui.inverse_at(" beta "), Some(false));
    tui.send("i").unwrap();
    let deadline = std::time::Instant::now() + WAIT;
    while tui.inverse_at(" beta ") != Some(true) {
        assert!(std::time::Instant::now() < deadline, "{}", tui.screen());
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(tui.inverse_at(" alpha "), Some(false));
    tui.send("r").unwrap();
    tui.wait_for("127.0.0.1:18998 not answering", WAIT).unwrap();
    assert!(!tui.screen().contains("Couldn't refresh"));
}

#[test]
fn w_opens_url_with_open_command() {
    let dir = std::env::temp_dir().join(format!(
        "airflow-tui-e2e-open-{}-{}",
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
