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

/// Appends a line to the debug log. Does nothing unless `DEBUG` is set.
pub fn debug_log(msg: &str) {
    if !DEBUG.load(Ordering::Relaxed) {
        return;
    }
    let path = DEBUG_LOG_PATH
        .get()
        .cloned()
        .unwrap_or_else(default_debug_log_path);
    if let Ok(mut file) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
    {
        let _ = writeln!(file, "{msg}");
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
}
