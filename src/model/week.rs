use std::collections::HashMap;

use chrono::{DateTime, NaiveDate, Utc};
use chrono_tz::Tz;

use crate::airflow::types::DagRun;
use crate::cache::DayCounts;
use crate::logic::runs::merge_runs;
use crate::logic::schedule::interval_minutes;
use crate::logic::today::{Zone, schedule_of};
use crate::logic::week::{self, Inputs, WeekRow, day_bounds, is_finished, week_days};
use crate::model::today::zone_of;
use crate::model::{Model, Screen};
use crate::services::instance::Request;

type Window = (DateTime<Utc>, DateTime<Utc>);

/// What the Week tab has loaded, per instance.
#[derive(Debug, Clone, Default)]
pub struct WeekState {
    /// The runs of the DAGs that are not shown by counts, for the loaded window.
    pub runs: HashMap<String, Vec<DagRun>>,
    /// The window `runs` covers. `None` until the first answer.
    pub loaded: Option<Window>,
    /// The window of the newest runs request. Only its answer is taken.
    pub wanted: Option<Window>,
    /// A DAG's counts for a day, in the zone the day was cut in.
    pub counts: HashMap<(String, Tz, NaiveDate), DayEntry>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DayEntry {
    pub counts: DayCounts,
    /// The day has ended and settled, so the counts will not change.
    pub finished: bool,
}

impl WeekState {
    /// Takes the runs of the window last asked for and drops any other answer.
    pub fn apply_runs(&mut self, from: DateTime<Utc>, to: DateTime<Utc>, runs: Vec<DagRun>) {
        if self.wanted != Some((from, to)) {
            return;
        }
        self.runs.clear();
        for run in runs {
            self.runs.entry(run.dag_id.clone()).or_default().push(run);
        }
        self.loaded = Some((from, to));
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

    /// Forgets the runs and what was asked, for a change of zone.
    pub fn reset_runs(&mut self) {
        self.runs.clear();
        self.loaded = None;
        self.wanted = None;
    }
}

impl Model {
    /// Replaces the Today screen with the Week tab on today's date.
    pub fn open_week(&mut self) {
        if matches!(self.nav.base(), Screen::Today { .. }) {
            self.nav.pop();
        }
        self.ui.week_offset.set(0);
        self.ui.week_selected = None;
        self.nav.push(Screen::Week {
            end_day: self.today_date(),
            col: week::DAYS - 1,
            scroll_row: 0,
        });
        self.request_week(false);
    }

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
        let days = week_days(end_day);
        let window = (
            day_bounds(days[0], self.tz).0,
            day_bounds(end_day, self.tz).1,
        );
        let (tz, now) = (self.tz, self.now);
        let instance = &self.instances[self.selected];
        let (counted, listed): (Vec<_>, Vec<_>) =
            instance.dags.iter().partition(|d| week::is_frequent(d));
        let mut requests = Vec::new();
        let covered = instance
            .week
            .loaded
            .is_some_and(|(from, to)| from <= window.0 && window.1 <= to);
        let skip = only_if_uncovered && covered;
        if !listed.is_empty() && !skip {
            requests.push(Request::LoadWeekRuns {
                dag_ids: listed.iter().map(|d| d.dag_id.clone()).collect(),
                from: window.0,
                to: window.1,
            });
        }
        for dag in counted {
            let interval = interval_minutes(&schedule_of(dag, None))
                .unwrap_or(1)
                .max(1);
            for day in days {
                let known = instance.week.counts.get(&(dag.dag_id.clone(), tz, day));
                let ask = match known {
                    Some(e) if e.finished => false,
                    Some(_) => !only_if_uncovered,
                    None => true,
                };
                if ask {
                    requests.push(Request::LoadDayCounts {
                        dag_id: dag.dag_id.clone(),
                        day,
                        zone: tz,
                        interval_minutes: interval,
                        finished: is_finished(day_bounds(day, tz).1, now),
                    });
                }
            }
        }
        if requests
            .iter()
            .any(|r| matches!(r, Request::LoadWeekRuns { .. }))
        {
            self.instances[self.selected].week.wanted = Some(window);
        }
        for request in requests {
            self.outbox.push(crate::model::WorkerCommand::Send {
                instance: self.selected,
                request,
            });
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
        let zone = |id: &str| -> Zone { zone_of(instance, id) };
        week::build_week_rows(
            &Inputs {
                days: week_days(*end_day),
                tz,
                now: self.now,
                late_after_minutes: self.late_after_minutes,
                loaded: instance.week.loaded,
                zone: &zone,
                runs: &runs,
                counts: &counts,
            },
            &instance.dags,
        )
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
