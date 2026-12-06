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
/// The default path is in a temp folder that other users may share, so the
/// log is never a symlink, must be the user's own, and only they can read it.
fn append(path: &std::path::Path, line: &str) {
    if let Ok(mut file) = open_private_log(path) {
        let _ = file.write_all(format!("{line}\n").as_bytes());
    }
}

fn open_private_log(path: &std::path::Path) -> std::io::Result<std::fs::File> {
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
    let file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
        .open(path)?;
    let meta = file.metadata()?;
    if meta.uid() != rustix::process::geteuid().as_raw() {
        return Err(std::io::Error::other(
            "the debug log belongs to another user",
        ));
    }
    if meta.permissions().mode() & 0o077 != 0 {
        file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    }
    Ok(file)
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

    fn mode(path: &std::path::Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    #[test]
    fn a_new_debug_log_only_its_owner_can_read() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("debug.log");
        super::append(&path, "one");
        assert_eq!(mode(&path), 0o600);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "one\n");
    }

    #[test]
    fn an_old_debug_log_that_others_can_read_is_made_private() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("debug.log");
        std::fs::write(&path, "old\n").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        super::append(&path, "new");
        assert_eq!(mode(&path), 0o600);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "old\nnew\n");
    }

    #[test]
    fn a_debug_log_path_that_is_a_symlink_is_not_written() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("target.txt");
        std::fs::write(&target, "keep\n").unwrap();
        let link = dir.path().join("debug.log");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        super::append(&link, "leak");
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "keep\n");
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
