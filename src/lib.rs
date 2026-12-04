use std::io::Write;
use std::path::PathBuf;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};

pub mod airflow;
pub mod app;
pub mod cache;
pub mod config;
pub mod discover;
pub mod files;
pub mod handlers;
pub mod logic;
pub mod model;
pub mod probe;
pub mod services;
pub mod tags_file;
pub mod ui;

pub static DEBUG: AtomicBool = AtomicBool::new(false);
static DEBUG_LOG_PATH: OnceLock<PathBuf> = OnceLock::new();

pub fn default_debug_log_path() -> PathBuf {
    std::env::temp_dir().join("airbud-debug.log")
}

/// Sets where `debug_log` writes. Only the first call counts.
pub fn set_debug_log_path(path: PathBuf) {
    let _ = DEBUG_LOG_PATH.set(path);
}

fn stamped(at: chrono::DateTime<chrono::Utc>, msg: &str) -> String {
    format!("{} {msg}", at.format("%Y-%m-%dT%H:%M:%S%.3fZ"))
}

/// Appends a line to the debug log. Does nothing unless `DEBUG` is set.
pub fn debug_log(msg: &str) {
    if !DEBUG.load(Ordering::Relaxed) {
        return;
    }
    let path = DEBUG_LOG_PATH
        .get()
        .cloned()
        .unwrap_or_else(default_debug_log_path);
    append(&path, &stamped(chrono::Utc::now(), msg));
}

/// One write call per line. In append mode that keeps lines from different
/// threads whole; `writeln!` makes several calls, and they interleave.
fn append(path: &std::path::Path, line: &str) {
    if let Ok(mut file) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
    {
        let _ = file.write_all(format!("{line}\n").as_bytes());
    }
}

#[cfg(feature = "e2e")]
pub mod dev;

#[cfg(test)]
mod tests {
    #[test]
    fn the_debug_log_is_named_after_airbud() {
        assert!(super::default_debug_log_path().ends_with("airbud-debug.log"));
    }

    #[test]
    fn lines_appended_from_many_threads_at_once_stay_whole() {
        let path =
            std::env::temp_dir().join(format!("airbud-append-test-{}.log", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let writers: Vec<_> = (0..8)
            .map(|t| {
                let path = path.clone();
                std::thread::spawn(move || {
                    for i in 0..200 {
                        super::append(&path, &format!("writer {t} line {i}"));
                    }
                })
            })
            .collect();
        for w in writers {
            w.join().unwrap();
        }
        let text = std::fs::read_to_string(&path).unwrap();
        let _ = std::fs::remove_file(&path);
        let broken: Vec<&str> = text
            .lines()
            .filter(|l| !l.starts_with("writer ") || l.matches("writer").count() != 1)
            .collect();
        assert!(
            broken.is_empty(),
            "{} broken lines: {broken:?}",
            broken.len()
        );
        assert_eq!(text.lines().count(), 1600);
    }

    #[test]
    fn a_debug_line_starts_with_its_utc_time_to_the_millisecond() {
        use chrono::{TimeZone, Utc};
        let at = Utc.with_ymd_and_hms(2026, 12, 4, 9, 44, 12).unwrap()
            + chrono::Duration::milliseconds(345);
        assert_eq!(
            super::stamped(at, "failed: prod: the DAG list"),
            "2026-12-04T09:44:12.345Z failed: prod: the DAG list"
        );
    }
}
