use std::cell::Cell;
use std::collections::HashMap;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};

use chrono::{DateTime, Utc};

use crate::airflow::types::{TaskInstance, TiState};
use crate::logic::log_search::matching_lines;
use crate::logic::paths::SourceMap;
use crate::logic::tail::served_log_path;
use crate::logic::traceback::{
    CloudWatchError, FileRef, LogScan, cloudwatch_error, hide_missing_stream_noise,
    live_log_unreachable, sanitize, scan_with,
};
use crate::model::search::SearchBox;

/// The log the task log screen shows. Only meaningful while `Screen::TaskLog` is open.
#[derive(Debug, Clone, Default)]
pub struct LogState {
    pub lines: Vec<String>,
    pub scan: LogScan,
    /// Parallel to `scan.file_refs`: the local file, when it maps and exists.
    pub local: Vec<Option<PathBuf>>,
    /// How remote paths map to the user's checkout. `None` when the instance has no `source`.
    pub source_map: Option<SourceMap>,
    /// The file of the log's DAG on Airflow's machine. It places `{name.py:N}`
    /// lines of that name (see `scan_with`).
    pub dag_file: Option<String>,
    /// The text has arrived at least once for the open try.
    pub loaded: bool,
    pub cursor: usize,
    /// First line on screen. Drawing keeps the cursor inside the window.
    pub top: Cell<usize>,
    /// Rows the last frame showed, for the page keys.
    pub height: Cell<usize>,
    /// Text width in columns the last frame drew. 0 before the first frame.
    pub width: Cell<usize>,
    /// Log lines the last frame showed, whole or cut off at the bottom.
    pub shown: Cell<usize>,
    /// Why the last load failed. Cleared by the next one that works.
    pub error: Option<String>,
    pub follow: bool,
    pub last_poll: Option<DateTime<Utc>>,
    /// A load is on its way; follow does not send another.
    pub pending: bool,
    /// The state of the task instance, to know when follow can stop.
    pub ti_state: Option<TiState>,
    /// The task instance as last loaded alone while the log is open. Follow loads it,
    /// so it is newer than the grid's copy, which may be from before the task started.
    pub ti: Option<TaskInstance>,
    /// Why Airflow could not read the log from CloudWatch, read before
    /// `hide_missing_stream_noise` drops the lines that say it.
    pub cloudwatch: Option<CloudWatchError>,
    /// Airflow could not reach the worker for the live log, read before hiding too.
    pub live_log_unreachable: bool,
    /// The log path in Airflow's `Could not read served logs` line, read before hiding too.
    pub served_log_path: Option<String>,
    pub search: SearchBox,
    /// The lines that hold `search.text`, first to last.
    pub matches: Vec<usize>,
    /// The cursor when `/` opened the box. Esc and a text with no match go back to it.
    pub search_from: usize,
    /// `top` when `/` opened the box, put back with `search_from`.
    pub search_top: usize,
    /// Length and hash of the text last scanned.
    fingerprint: Option<(usize, u64)>,
}

/// The task is writing its log, or is about to.
pub fn writes_log(state: &TiState) -> bool {
    matches!(
        state,
        TiState::Running | TiState::Queued | TiState::UpForRetry | TiState::Deferred
    )
}

/// The task is done and writes no more to its log. Follow keeps going until
/// then, also while a task waits to start (scheduled, no status yet).
pub fn has_ended(state: &TiState) -> bool {
    matches!(
        state,
        TiState::Success
            | TiState::Failed
            | TiState::UpstreamFailed
            | TiState::Skipped
            | TiState::Removed
    )
}

impl LogState {
    pub fn new(
        source_map: Option<SourceMap>,
        ti_state: Option<TiState>,
        dag_file: Option<String>,
    ) -> Self {
        LogState {
            source_map,
            ti_state,
            dag_file,
            ..LogState::default()
        }
    }

    /// Takes a new copy of the whole text. Returns false when it is the text already shown.
    /// The cursor keeps its line, or stays on the last line when it was there.
    /// The first text starts on the last line when following, else on the first.
    /// `exists` tells whether a mapped local file is there.
    pub fn set_text(&mut self, text: &str, exists: &dyn Fn(&Path) -> bool) -> bool {
        self.error = None;
        let print = fingerprint(text);
        if self.loaded && self.fingerprint == Some(print) {
            return false;
        }
        let at_bottom = self.cursor + 1 >= self.lines.len();
        let mut lines: Vec<String> = text.lines().map(sanitize).collect();
        self.cloudwatch = cloudwatch_error(&lines);
        self.live_log_unreachable = live_log_unreachable(&lines);
        self.served_log_path = served_log_path(&lines);
        hide_missing_stream_noise(&mut lines);
        while lines.last().is_some_and(|l| l.trim().is_empty()) {
            lines.pop();
        }
        self.lines = lines;
        self.scan = scan_with(&self.lines, self.dag_file.as_deref());
        let mut seen: HashMap<&str, Option<PathBuf>> = HashMap::new();
        let map = self.source_map.as_ref();
        self.local = self
            .scan
            .file_refs
            .iter()
            .map(|r| {
                seen.entry(&r.path)
                    .or_insert_with(|| map.and_then(|m| m.to_local(&r.path)).filter(|p| exists(p)))
                    .clone()
            })
            .collect();
        self.cursor = if self.loaded && !at_bottom {
            self.cursor.min(self.last())
        } else if self.loaded || self.follow {
            self.last()
        } else {
            0
        };
        self.loaded = true;
        self.fingerprint = Some(print);
        self.refresh_matches();
        true
    }

    /// Finds `search.text` again in the lines.
    pub fn refresh_matches(&mut self) {
        self.matches = matching_lines(&self.lines, &self.search.text);
    }

    pub fn last(&self) -> usize {
        self.lines.len().saturating_sub(1)
    }

    /// The file references on one line with their local files, first to last.
    pub fn refs_on(&self, line: usize) -> impl Iterator<Item = (&FileRef, Option<&PathBuf>)> {
        let refs = &self.scan.file_refs;
        let from = refs.partition_point(|r| r.line < line);
        refs[from..]
            .iter()
            .zip(&self.local[from..])
            .take_while(move |(r, _)| r.line == line)
            .map(|(r, local)| (r, local.as_ref()))
    }

    /// Forgets the text, for another try. Follow, the search, the source map and the DAG file stay.
    pub fn clear_text(&mut self) {
        self.lines.clear();
        self.matches.clear();
        self.scan = LogScan::default();
        self.cloudwatch = None;
        self.live_log_unreachable = false;
        self.served_log_path = None;
        self.local.clear();
        self.loaded = false;
        self.cursor = 0;
        self.top.set(0);
        self.error = None;
        self.fingerprint = None;
        self.pending = false;
    }
}

fn fingerprint(text: &str) -> (usize, u64) {
    let mut hasher = DefaultHasher::new();
    text.hash(&mut hasher);
    (text.len(), hasher.finish())
}

/// How often follow asks again.
pub const FOLLOW_EVERY: chrono::Duration = chrono::Duration::seconds(2);

impl crate::model::Model {
    /// Asks for the log of the open try and marks the load as on its way.
    pub fn request_log(&mut self) {
        let crate::model::Screen::TaskLog { key, try_number } = self.nav.base().clone() else {
            return;
        };
        self.log.last_poll = Some(self.now);
        self.log.pending = true;
        self.outbox.push(crate::model::WorkerCommand::Send {
            instance: self.selected,
            request: crate::services::instance::Request::LoadLog { key, try_number },
        });
    }

    /// Follow mode: asks again every `FOLLOW_EVERY`, and for the task instance, so the
    /// log knows when the task has finished. Also opens a page link whose time has come.
    pub fn tick(&mut self) {
        self.tick_splash();
        self.tick_web();
        self.tick_rest();
        self.tick_error_rest();
        self.tick_schedule();
        if !matches!(self.nav.base(), crate::model::Screen::TaskLog { .. }) {
            return;
        }
        let due = self
            .log
            .last_poll
            .is_none_or(|at| self.now - at >= FOLLOW_EVERY);
        if !self.log.follow || self.log.pending || !due {
            return;
        }
        self.request_log_and_ti();
    }

    /// Asks for the log of the open try and for its task instance, as one follow step does.
    pub fn request_log_and_ti(&mut self) {
        let crate::model::Screen::TaskLog { key, .. } = self.nav.base().clone() else {
            return;
        };
        self.outbox.push(crate::model::WorkerCommand::Send {
            instance: self.selected,
            request: crate::services::instance::Request::LoadTi(key),
        });
        self.request_log();
    }
}

impl crate::model::Model {
    /// The tries that have a log: the loaded tries and every try up to the
    /// newest one the task instance has started. Try 0 is Airflow's number for
    /// a task that has not started, so it has no log.
    pub fn log_tries(&self, key: &crate::airflow::client::TiKey) -> Vec<u32> {
        let id = crate::model::TiId::of(key);
        let Some(state) = self.details(&key.dag_id) else {
            return Vec::new();
        };
        let newest = state.newest_try(&id).unwrap_or(1).max(1);
        let mut numbers: Vec<u32> = state
            .tries
            .get(&id)
            .into_iter()
            .flatten()
            .map(|t| t.try_number)
            .filter(|n| *n > 0)
            .chain(1..=newest)
            .collect();
        numbers.sort_unstable();
        numbers.dedup();
        numbers
    }

    pub fn log_try_count(&self, key: &crate::airflow::client::TiKey) -> Option<usize> {
        Some(self.log_tries(key).len()).filter(|n| *n > 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::SourceConfig;

    #[test]
    fn each_mapped_path_is_checked_once() {
        let source = SourceConfig {
            dags: PathBuf::from("/home/me/dags"),
            remote_dags: Some("/opt/airflow/dags".into()),
            paths: vec![],
        };
        let mut log = LogState::new(
            Some(SourceMap::new(&source, "/opt/airflow/dags")),
            None,
            Some("/opt/airflow/dags/d.py".into()),
        );
        let mut text = String::from("host\nreading\n");
        for i in 0..500 {
            text.push_str(&format!("[t] {{d.py:{i}}} INFO - step {i}\n"));
        }
        text.push_str("  File \"/opt/airflow/dags/d.py\", line 9, in f\n");
        let checks = std::cell::Cell::new(0);
        log.set_text(&text, &|_| {
            checks.set(checks.get() + 1);
            true
        });
        assert_eq!(log.local.iter().filter(|l| l.is_some()).count(), 501);
        assert_eq!(checks.get(), 1);
    }
}
