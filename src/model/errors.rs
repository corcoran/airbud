use std::collections::HashMap;

use chrono::{DateTime, Utc};

use crate::logic::errors::What;

/// The log holds at most this many entries; the oldest are dropped.
pub const KEPT: usize = 100;

pub struct ErrorEntry {
    pub at: DateTime<Utc>,
    pub instance: usize,
    pub what: What,
    pub why: String,
    pub transient: bool,
    pub count: u32,
    pub seen: bool,
    pub toasted_at: Option<DateTime<Utc>>,
}

#[derive(Default)]
pub struct ErrorLog {
    /// Newest first.
    entries: Vec<ErrorEntry>,
    pub last_background_toast: Option<DateTime<Utc>>,
    /// When a slow request last toasted, by instance and what.
    pub slow_toasts: HashMap<(usize, String), DateTime<Utc>>,
}

impl ErrorLog {
    pub fn entries(&self) -> &[ErrorEntry] {
        &self.entries
    }

    pub fn record(
        &mut self,
        at: DateTime<Utc>,
        instance: usize,
        what: What,
        why: String,
        transient: bool,
    ) -> &mut ErrorEntry {
        let mut entry = match self
            .entries
            .iter()
            .position(|e| e.instance == instance && e.what == what && e.why == why)
        {
            Some(i) => {
                let mut e = self.entries.remove(i);
                e.count += 1;
                e
            }
            None => ErrorEntry {
                at,
                instance,
                what,
                why,
                transient,
                count: 1,
                seen: false,
                toasted_at: None,
            },
        };
        entry.at = at;
        entry.transient = transient;
        entry.seen = false;
        self.entries.insert(0, entry);
        self.entries.truncate(KEPT);
        &mut self.entries[0]
    }

    pub fn unseen(&self) -> usize {
        self.entries.iter().filter(|e| !e.seen).count()
    }

    pub fn mark_seen(&mut self) {
        for e in &mut self.entries {
            e.seen = true;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn t(secs: i64) -> DateTime<Utc> {
        Utc.timestamp_opt(1_800_000_000 + secs, 0).unwrap()
    }

    fn what(text: &str) -> What {
        What {
            text: text.to_string(),
            dag_id: None,
        }
    }

    #[test]
    fn a_repeat_bumps_the_count_and_moves_to_the_top() {
        let mut log = ErrorLog::default();
        log.record(t(0), 0, what("the DAG list"), "timed out".into(), true);
        log.record(t(1), 0, what("Today"), "timed out".into(), true);
        log.mark_seen();
        log.record(t(2), 0, what("the DAG list"), "timed out".into(), true);
        assert_eq!(log.entries().len(), 2);
        let top = &log.entries()[0];
        assert_eq!(top.what.text, "the DAG list");
        assert_eq!(top.count, 2);
        assert_eq!(top.at, t(2));
        assert!(!top.seen);
        assert_eq!(log.unseen(), 1);
    }

    #[test]
    fn only_the_newest_hundred_are_kept() {
        let mut log = ErrorLog::default();
        for i in 0..(KEPT + 5) {
            log.record(t(i as i64), 0, what(&format!("req {i}")), "x".into(), false);
        }
        assert_eq!(log.entries().len(), KEPT);
        assert_eq!(log.entries()[0].what.text, format!("req {}", KEPT + 4));
        assert_eq!(log.entries()[KEPT - 1].what.text, "req 5");
    }

    #[test]
    fn mark_seen_clears_unseen() {
        let mut log = ErrorLog::default();
        log.record(t(0), 0, what("a"), "x".into(), false);
        log.record(t(1), 1, what("a"), "x".into(), false);
        assert_eq!(log.unseen(), 2);
        log.mark_seen();
        assert_eq!(log.unseen(), 0);
    }
}
