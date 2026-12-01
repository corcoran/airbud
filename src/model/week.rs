use std::cell::RefCell;
use std::collections::HashMap;

use chrono::{DateTime, DurationRound, NaiveDate, Utc};
use chrono_tz::Tz;

use crate::airflow::types::DagRun;
use crate::cache::DayCounts;
use crate::logic::runs::merge_runs;
use crate::logic::schedule::{Schedule, interval_minutes};
use crate::logic::today::{Zone, schedule_of};
use crate::logic::week::{
    self, Inputs, WeekRow, Window, add_covered, day_bounds, gaps, is_finished, week_days,
};
use crate::model::today::zone_of;
use crate::model::{Model, Screen};
use crate::services::instance::Request;

/// How far before the last sync a changes request starts, for clock skew
/// between this machine and Airflow. Overlapping runs merge by id.
pub const SYNC_OVERLAP: chrono::Duration = chrono::Duration::minutes(5);

/// What the Week tab has loaded, per instance.
#[derive(Debug, Clone, Default)]
pub struct WeekState {
    /// The runs of the DAGs that are not shown by counts, newest first.
    pub runs: HashMap<String, Vec<DagRun>>,
    /// The time `runs` covers, merged by `add_covered`. Empty until the first answer.
    pub covered: Vec<Window>,
    /// When `runs` last arrived.
    pub loaded_at: Option<DateTime<Utc>>,
    /// The fetch time from which changes must be asked for to keep every loaded
    /// run current. A window answer moves it back to its own fetch time; a
    /// changes answer moves it forward only when its `since` reaches back to it.
    /// `None` until the first answer.
    pub synced_at: Option<DateTime<Utc>>,
    /// A DAG's counts for a day, in the zone the day was cut in.
    pub counts: HashMap<(String, Tz, NaiveDate), DayEntry>,
    /// What is known of each DAG's first run. A DAG is asked about once,
    /// and again only after it had never run and now has.
    pub first_runs: HashMap<String, FirstRun>,
    /// Expected run counts of cron schedules, by schedule and span. See
    /// `remembered_count`.
    pub expected: ExpectedMemo,
}

/// Expected run counts by schedule and start: the end they were counted to,
/// and the count. One start keeps one end, so today's entry is replaced as the
/// day goes on.
pub type ExpectedMemo = RefCell<HashMap<(Schedule, DateTime<Utc>), (DateTime<Utc>, u64)>>;

/// The most expected counts kept. Past it they are all forgotten.
const EXPECTED_KEPT: usize = 16384;

/// `week::expected_count`, remembered for cron schedules. A cron fires on
/// whole minutes, so the count up to `to` is the count up to `to` rounded up
/// to a minute, and the count of today changes once a minute.
fn remembered_count(
    memo: &ExpectedMemo,
    s: &Schedule,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
) -> u64 {
    if !matches!(s, Schedule::Cron { .. }) {
        return week::expected_count(s, from, to);
    }
    let floor = to
        .duration_trunc(chrono::Duration::minutes(1))
        .unwrap_or(to);
    let to = if floor == to {
        to
    } else {
        floor + chrono::Duration::minutes(1)
    };
    let key = (s.clone(), from);
    if let Some(&(end, n)) = memo.borrow().get(&key)
        && end == to
    {
        return n;
    }
    let n = week::expected_count(s, from, to);
    let mut memo = memo.borrow_mut();
    if memo.len() >= EXPECTED_KEPT {
        memo.clear();
    }
    memo.insert(key, (to, n));
    n
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FirstRun {
    /// Asked, with no answer yet. A failed ask stays here.
    Asked,
    Never,
    /// The end of the first run's interval.
    Since(DateTime<Utc>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DayEntry {
    pub counts: DayCounts,
    /// The day has ended and settled, so the counts will not change.
    pub finished: bool,
}

fn runs_by_dag(runs: Vec<DagRun>) -> HashMap<String, Vec<DagRun>> {
    let mut by_dag: HashMap<String, Vec<DagRun>> = HashMap::new();
    for run in runs {
        by_dag.entry(run.dag_id.clone()).or_default().push(run);
    }
    by_dag
}

impl WeekState {
    /// Adds the runs of `from..to` fetched at `at`, replacing other copies by `dag_run_id`.
    pub fn apply_runs(
        &mut self,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        at: DateTime<Utc>,
        runs: Vec<DagRun>,
    ) {
        self.merge(runs_by_dag(runs));
        add_covered(&mut self.covered, (from, to));
        self.loaded_at = self.loaded_at.max(Some(at));
        self.synced_at = Some(self.synced_at.map_or(at, |s| s.min(at)));
    }

    /// Adds runs that changed since `since`, fetched at `at`, wherever their days fall.
    pub fn apply_changes(&mut self, since: DateTime<Utc>, at: DateTime<Utc>, runs: Vec<DagRun>) {
        self.merge(runs_by_dag(runs));
        self.loaded_at = self.loaded_at.max(Some(at));
        if self.synced_at.is_none_or(|s| since <= s) {
            self.synced_at = Some(at);
        }
    }

    fn merge(&mut self, by_dag: HashMap<String, Vec<DagRun>>) {
        for (dag_id, incoming) in by_dag {
            merge_runs(self.runs.entry(dag_id).or_default(), incoming);
        }
    }

    pub fn covers(&self, from: DateTime<Utc>, to: DateTime<Utc>) -> bool {
        week::covers(&self.covered, from, to)
    }

    pub fn apply_counts(
        &mut self,
        dag_id: String,
        zone: Tz,
        day: NaiveDate,
        counts: DayCounts,
        finished: bool,
    ) {
        self.counts
            .insert((dag_id, zone, day), DayEntry { counts, finished });
    }

    /// Forgets the runs, for a change of zone.
    pub fn reset_runs(&mut self) {
        self.runs.clear();
        self.covered.clear();
        self.synced_at = None;
    }
}

impl Model {
    /// Today's date in the display zone.
    pub fn today_date(&self) -> NaiveDate {
        self.now.with_timezone(&self.tz).date_naive()
    }

    /// Asks for what the open Week tab shows. A key press (`only_if_uncovered`)
    /// asks only for what the data does not cover yet, so moving the cursor
    /// does not send a request per key.
    pub fn request_week(&mut self, only_if_uncovered: bool) {
        self.request_week_with(only_if_uncovered, false);
    }

    /// The refresh tick's ask: everything that can still change, and failed zone lookups again.
    pub fn refresh_week(&mut self) {
        self.request_week_with(false, true);
    }

    fn request_week_with(&mut self, only_if_uncovered: bool, retry_zones: bool) {
        let Screen::Week { end_day, .. } = self.nav.base().clone() else {
            return;
        };
        if self.selected_instance().is_none_or(|i| i.dags.is_empty()) {
            return;
        }
        if !only_if_uncovered {
            self.send_zone_lookups(retry_zones);
        }
        let days = week_days(end_day, self.week_day_count());
        let window = (
            day_bounds(days[0], self.tz).0,
            day_bounds(end_day, self.tz).1,
        );
        let (tz, now) = (self.tz, self.now);
        let instance = &self.instances[self.selected];
        let (counted, listed): (Vec<_>, Vec<_>) =
            instance.dags.iter().partition(|d| week::is_frequent(d));
        let mut requests = Vec::new();
        // Once synced, a refresh asks only for what changed, plus any gap
        let since = (!only_if_uncovered)
            .then_some(instance.week.synced_at)
            .flatten()
            .map(|t| t - SYNC_OVERLAP);
        let windows = if only_if_uncovered || since.is_some() {
            gaps(&instance.week.covered, window)
        } else {
            vec![window]
        };
        if !listed.is_empty() {
            let dag_ids: Vec<String> = listed.iter().map(|d| d.dag_id.clone()).collect();
            for (from, to) in windows {
                requests.push(Request::LoadWeekRuns {
                    dag_ids: dag_ids.clone(),
                    from,
                    to,
                });
            }
            if let Some(since) = since {
                requests.push(Request::LoadWeekChanges { dag_ids, since });
            }
        }
        // Newest day first, for every DAG; past the newest week in the background
        let mut later = Vec::new();
        for (age, &day) in days.iter().rev().enumerate() {
            for dag in &counted {
                let known = instance.week.counts.get(&(dag.dag_id.clone(), tz, day));
                let ask = match known {
                    Some(e) if e.finished => false,
                    Some(_) => !only_if_uncovered,
                    None => true,
                };
                if !ask {
                    continue;
                }
                let request = Request::LoadDayCounts {
                    dag_id: dag.dag_id.clone(),
                    day,
                    zone: tz,
                    interval_minutes: interval_minutes(&schedule_of(dag, None))
                        .unwrap_or(1)
                        .max(1),
                    finished: is_finished(day_bounds(day, tz).1, now),
                };
                if age < week::MIN_DAYS {
                    requests.push(request);
                } else {
                    later.push(request);
                }
            }
        }
        for request in requests {
            self.outbox.push(crate::model::WorkerCommand::Send {
                instance: self.selected,
                request,
            });
        }
        for request in later {
            self.send_background(request);
        }
    }

    /// Asks in the background for the first run of each DAG whose first day
    /// on the open Week tab shows that nothing ran.
    pub fn request_first_runs(&mut self) {
        if !matches!(self.nav.base(), Screen::Week { .. }) {
            return;
        }
        let rows = self.week_rows();
        let Some(instance) = self.instances.get_mut(self.selected) else {
            return;
        };
        let mut asks = Vec::new();
        for row in rows.iter().filter(|r| week::wants_first_run(r)) {
            let ask = match instance.week.first_runs.get(&row.dag_id) {
                None => true,
                Some(FirstRun::Never) => week::ran(row),
                Some(FirstRun::Asked | FirstRun::Since(_)) => false,
            };
            if ask {
                let dag_id = row.dag_id.clone();
                instance
                    .week
                    .first_runs
                    .insert(dag_id.clone(), FirstRun::Asked);
                asks.push(dag_id);
            }
        }
        for dag_id in asks {
            self.send_background(Request::LoadFirstRun { dag_id });
        }
    }

    /// The rows as drawn: every DAG of the selected instance, in display order.
    pub fn week_rows(&self) -> Vec<WeekRow> {
        let Screen::Week { end_day, .. } = self.nav.base() else {
            return Vec::new();
        };
        let Some(instance) = self.selected_instance() else {
            return Vec::new();
        };
        let mut runs = instance.week.runs.clone();
        for (dag_id, recent) in &instance.recent_runs {
            if let Some(own) = runs.get_mut(dag_id) {
                merge_runs(own, recent.clone());
            } else {
                runs.insert(dag_id.clone(), recent.clone());
            }
        }
        let tz = self.tz;
        let counts = |dag: &str, day| {
            instance
                .week
                .counts
                .get(&(dag.to_string(), tz, day))
                .map(|e| e.counts)
        };
        let zone = |id: &str| -> Zone { zone_of(instance, id, self.tz) };
        let first_run = |id: &str| match instance.week.first_runs.get(id) {
            Some(FirstRun::Since(t)) => Some(*t),
            _ => None,
        };
        let expected_count = |s: &Schedule, from: DateTime<Utc>, to: DateTime<Utc>| {
            remembered_count(&instance.week.expected, s, from, to)
        };
        week::build_week_rows(
            &Inputs {
                days: &week_days(*end_day, self.week_day_count()),
                tz,
                now: self.now,
                late_after_minutes: self.late_after_minutes,
                covered: &instance.week.covered,
                zone: &zone,
                runs: &runs,
                counts: &counts,
                first_run: &first_run,
                expected_count: &expected_count,
            },
            &instance.dags,
        )
    }

    /// How many days the Week shows at the current width.
    pub fn week_day_count(&self) -> usize {
        week::layout(self.ui.box_width).days
    }

    /// Sets `ui.box_width`. A change to the Week's day count while it is on
    /// screen loads the new days once the width settles.
    pub fn set_box_width(&mut self, width: u16) {
        let before = self.week_day_count();
        self.ui.box_width = width;
        if self.week_day_count() != before && matches!(self.nav.base(), Screen::Week { .. }) {
            self.note_schedule_move();
        }
    }

    /// The column of the day under the cursor, from the left.
    pub fn week_col(&self) -> usize {
        let days = self.week_day_count();
        let back = match self.nav.base() {
            Screen::Week { back, .. } => *back,
            _ => 0,
        };
        days - 1 - back.min(days - 1)
    }

    /// The rows the last frame drew, while they are for this instance, week
    /// and zone. A response drops them.
    pub fn shown_week_rows(&self) -> Option<Vec<WeekRow>> {
        let Screen::Week { end_day, .. } = self.nav.base() else {
            return None;
        };
        let shown = self.ui.week_shown.borrow();
        shown
            .as_ref()
            .filter(|s| s.instance == self.selected && s.end_day == *end_day && s.tz == self.tz)
            .map(|s| s.rows.clone())
    }

    /// The row under the cursor: the selected DAG's, or the remembered
    /// position when that DAG is not in the rows.
    pub fn week_cursor(&self, rows: &[WeekRow]) -> usize {
        let Screen::Week { scroll_row, .. } = self.nav.base() else {
            return 0;
        };
        self.ui
            .week_selected
            .as_ref()
            .and_then(|id| rows.iter().position(|r| &r.dag_id == id))
            .unwrap_or((*scroll_row).min(rows.len().saturating_sub(1)))
    }
}
