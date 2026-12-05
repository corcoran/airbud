use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Duration, Utc};

use crate::logic::errors::What;
use crate::services::instance::RequestKey;

/// The log holds at most this many entries; the oldest are dropped.
pub const KEPT: usize = 100;

/// The same toast is not raised again within this time. A repeat after a
/// longer quiet gap starts a new episode.
pub const TOAST_AGAIN_AFTER: Duration = Duration::minutes(5);

pub struct ErrorEntry {
    pub at: DateTime<Utc>,
    pub instance: usize,
    pub what: What,
    pub why: String,
    pub transient: bool,
    pub count: u32,
    pub seen: bool,
    pub toasted_at: Option<DateTime<Utc>>,
    /// Whether the latest record was the first, or came `TOAST_AGAIN_AFTER`
    /// or more after the one before it.
    pub new_episode: bool,
    /// The load has worked since its latest failure.
    pub healed: bool,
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
                e.new_episode = at - e.at >= TOAST_AGAIN_AFTER;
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
                new_episode: true,
                healed: false,
            },
        };
        entry.at = at;
        entry.healed = false;
        entry.transient = transient;
        if entry.new_episode {
            entry.seen = false;
        }
        self.entries.insert(0, entry);
        self.entries.truncate(KEPT);
        &mut self.entries[0]
    }

    /// Marks every entry of `what` on `instance` healed: that load has
    /// worked since it last failed.
    pub fn heal(&mut self, instance: usize, what: &What) {
        for e in &mut self.entries {
            if e.instance == instance && e.what == *what {
                e.healed = true;
            }
        }
    }

    /// The entries the header counts: not seen on the errors page, and not healed.
    pub fn unseen(&self) -> usize {
        self.entries.iter().filter(|e| !e.seen && !e.healed).count()
    }

    pub fn mark_seen(&mut self) {
        for e in &mut self.entries {
            e.seen = true;
        }
    }
}

/// How many DAG list refreshes in a row each step of a refresh failed in: the
/// DAG list itself, the import errors, the runs and the 24 h failures. A
/// refresh begins when its DAG list, or the DAG list's error, arrives.
#[derive(Debug, Default)]
pub struct RefreshStreaks {
    before: HashMap<RequestKey, u32>,
    open: HashSet<RequestKey>,
}

impl RefreshStreaks {
    /// Closes the open refresh and opens the next. A step that ran and did not
    /// fail ends its streak. After a failed DAG list no other step ran, so
    /// their streaks carry on. Returns the steps whose streak ended.
    pub fn begin(&mut self) -> Vec<RequestKey> {
        let open = std::mem::take(&mut self.open);
        let ended = if open.contains(&RequestKey::RefreshDagList) {
            Vec::new()
        } else {
            self.before
                .extract_if(|step, _| !open.contains(step))
                .map(|(step, _)| step)
                .collect()
        };
        for step in open {
            *self.before.entry(step).or_default() += 1;
        }
        ended
    }

    /// Records a failed step of the open refresh. Returns its streak, this
    /// refresh included.
    pub fn failed(&mut self, step: &RequestKey) -> u32 {
        self.open.insert(step.clone());
        self.before.get(step).copied().unwrap_or(0) + 1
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
        assert!(top.seen, "a repeat soon after keeps what you saw");
        assert_eq!(log.unseen(), 0);
    }

    #[test]
    fn a_repeat_in_a_new_episode_is_unseen_again() {
        let mut log = ErrorLog::default();
        let gap = TOAST_AGAIN_AFTER.num_seconds();
        log.record(t(0), 0, what("the DAG list"), "timed out".into(), true);
        log.mark_seen();
        log.record(t(gap), 0, what("the DAG list"), "timed out".into(), true);
        assert!(!log.entries()[0].seen);
        assert_eq!(log.unseen(), 1);
        log.record(
            t(gap + 1),
            0,
            what("the DAG list"),
            "timed out".into(),
            true,
        );
        assert!(
            !log.entries()[0].seen,
            "a repeat keeps an unseen entry unseen"
        );
    }

    #[test]
    fn a_repeat_after_a_quiet_gap_starts_a_new_episode() {
        let mut log = ErrorLog::default();
        let gap = TOAST_AGAIN_AFTER.num_seconds();
        let mut record = |secs| {
            log.record(t(secs), 0, what("a"), "x".into(), false)
                .new_episode
        };
        assert!(record(0), "the first time");
        assert!(!record(15));
        assert!(!record(15 + gap - 1));
        assert!(record(15 + 2 * gap - 1), "a gap of five minutes");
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
    fn a_step_failing_in_refreshes_in_a_row_counts_each_one() {
        let mut s = RefreshStreaks::default();
        for n in 1..=3 {
            s.begin();
            assert_eq!(s.failed(&RequestKey::DagRuns), n);
        }
    }

    #[test]
    fn a_refresh_where_a_step_did_not_fail_ends_its_streak() {
        let mut s = RefreshStreaks::default();
        s.begin();
        s.failed(&RequestKey::DagRuns);
        s.begin();
        s.begin();
        assert_eq!(s.failed(&RequestKey::DagRuns), 1);
    }

    #[test]
    fn a_failed_dag_list_keeps_the_streaks_of_the_steps_that_did_not_run() {
        let mut s = RefreshStreaks::default();
        s.begin();
        s.failed(&RequestKey::ImportErrors);
        s.begin();
        assert_eq!(s.failed(&RequestKey::RefreshDagList), 1);
        s.begin();
        assert_eq!(s.failed(&RequestKey::ImportErrors), 2);
    }

    #[test]
    fn a_dag_list_that_arrives_ends_the_dag_list_streak() {
        let mut s = RefreshStreaks::default();
        s.begin();
        s.failed(&RequestKey::RefreshDagList);
        s.begin();
        assert_eq!(s.failed(&RequestKey::RefreshDagList), 2);
        s.begin();
        s.begin();
        assert_eq!(s.failed(&RequestKey::RefreshDagList), 1);
    }

    #[test]
    fn a_healed_entry_stays_listed_but_is_not_counted_as_unseen() {
        let mut log = ErrorLog::default();
        log.record(t(0), 0, what("the DAG list"), "timed out".into(), true);
        log.heal(0, &what("the DAG list"));
        assert_eq!(log.unseen(), 0);
        assert_eq!(log.entries().len(), 1);
        assert!(!log.entries()[0].seen, "the errors page still marks it new");
    }

    #[test]
    fn a_failure_after_healing_counts_again() {
        let mut log = ErrorLog::default();
        log.record(t(0), 0, what("the DAG list"), "timed out".into(), true);
        log.heal(0, &what("the DAG list"));
        log.record(t(15), 0, what("the DAG list"), "timed out".into(), true);
        assert_eq!(log.unseen(), 1);
    }

    #[test]
    fn healing_names_one_instance_and_one_load() {
        let mut log = ErrorLog::default();
        log.record(t(0), 0, what("the DAG list"), "timed out".into(), true);
        log.record(t(0), 1, what("the DAG list"), "timed out".into(), true);
        log.record(t(0), 0, what("the import errors"), "timed out".into(), true);
        log.heal(0, &what("the DAG list"));
        assert_eq!(log.unseen(), 2);
    }

    #[test]
    fn healing_covers_every_reason_the_load_failed_for() {
        let mut log = ErrorLog::default();
        log.record(t(0), 0, what("the DAG list"), "timed out".into(), true);
        log.record(t(15), 0, what("the DAG list"), "HTTP 500".into(), false);
        log.heal(0, &what("the DAG list"));
        assert_eq!(log.unseen(), 0);
    }

    #[test]
    fn begin_names_a_step_once_a_refresh_ran_it_without_failing() {
        let mut s = RefreshStreaks::default();
        s.begin();
        s.failed(&RequestKey::DagRuns);
        assert!(s.begin().is_empty(), "it failed in the refresh just closed");
        assert_eq!(s.begin(), vec![RequestKey::DagRuns]);
        assert!(s.begin().is_empty(), "only once");
    }

    #[test]
    fn begin_names_no_step_of_a_refresh_whose_dag_list_failed() {
        let mut s = RefreshStreaks::default();
        s.begin();
        s.failed(&RequestKey::ImportErrors);
        s.begin();
        s.failed(&RequestKey::RefreshDagList);
        assert!(s.begin().is_empty());
        let mut healed = s.begin();
        healed.sort_by_key(|k| format!("{k:?}"));
        assert_eq!(
            healed,
            vec![RequestKey::ImportErrors, RequestKey::RefreshDagList]
        );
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
