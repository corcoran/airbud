use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};

use chrono_tz::Tz;

use crate::airflow::types::{DagDetails, DagRun, ScheduleInterval};
use crate::logic::runs::merge_runs;
use crate::logic::schedule::dag_zone;
use crate::logic::today::{self, Frame, Row, Zone};
use crate::model::{Model, Screen};
use crate::services::instance::{Request, RequestKey};

/// How long the Today or Week window must stay put before it loads.
pub const SETTLE: chrono::Duration = chrono::Duration::milliseconds(300);

/// The runs of the Today window, per DAG.
#[derive(Debug, Clone, Default)]
pub struct TodayState {
    pub runs: HashMap<String, Vec<DagRun>>,
    /// What the runs cover. `None` until the first answer.
    pub loaded: Option<TodayLoad>,
    /// How many times each DAG's details were asked for, to learn its time zone.
    pub zone_asked: HashMap<String, u8>,
    /// Zone requests sent and not answered yet.
    pub zone_pending: HashSet<String>,
    /// The full load asked for while runs were already on screen, until it
    /// answers or fails, or the window no longer needs it.
    pub reloading: Option<RequestKey>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TodayLoad {
    /// Runs that started before this may be missing.
    pub from: DateTime<Utc>,
    /// Runs that started after this may be missing. `None`: none are, as
    /// refreshes add the new ones.
    pub to: Option<DateTime<Utc>>,
    /// When the worker started the last fetch.
    pub at: DateTime<Utc>,
    /// The DAGs whose runs are only the failed and running ones, sorted.
    pub band_dag_ids: Vec<String>,
}

impl TodayLoad {
    /// The runs hold every run that started in the window from `start` to `end`.
    pub fn covers(&self, start: DateTime<Utc>, end: DateTime<Utc>) -> bool {
        self.from <= start && self.to.is_none_or(|to| end <= to)
    }
}

/// Zone requests per DAG per session.
pub const ZONE_ATTEMPTS: u8 = 3;

impl TodayState {
    /// The answer to a zone request has come, good or bad.
    pub fn zone_settled(&mut self, dag_id: &str) {
        self.zone_pending.remove(dag_id);
    }

    /// The load of `request` failed.
    pub fn load_failed(&mut self, request: &RequestKey) {
        if self.reloading.as_ref() == Some(request) {
            self.reloading = None;
        }
    }

    /// An answer whose fetch started before the loaded one's is dropped: the
    /// loaded one was asked for later, for the window on screen then.
    pub fn apply(
        &mut self,
        from: DateTime<Utc>,
        to: Option<DateTime<Utc>>,
        at: DateTime<Utc>,
        full: bool,
        band_dag_ids: Vec<String>,
        runs: Vec<DagRun>,
    ) {
        let mut band_dag_ids = band_dag_ids;
        band_dag_ids.sort();
        let key = RequestKey::Today {
            from,
            to,
            band_dag_ids: band_dag_ids.clone(),
            full,
        };
        if self.reloading.as_ref() == Some(&key) {
            self.reloading = None;
        }
        if self.loaded.as_ref().is_some_and(|l| at < l.at) {
            return;
        }
        if full {
            self.runs.clear();
        } else {
            for id in &band_dag_ids {
                self.runs.remove(id);
            }
        }
        let mut by_dag: HashMap<String, Vec<DagRun>> = HashMap::new();
        for run in runs {
            by_dag.entry(run.dag_id.clone()).or_default().push(run);
        }
        for (dag_id, runs) in by_dag {
            merge_runs(self.runs.entry(dag_id).or_default(), runs);
        }
        let from = match (&self.loaded, full) {
            (Some(l), false) => l.from.min(from),
            _ => from,
        };
        self.loaded = Some(TodayLoad {
            from,
            to,
            at,
            band_dag_ids,
        });
    }
}

impl Model {
    /// Puts Today and Week on the current day in the display zone, wherever
    /// they are. The first time, Today also gets the zoom that fits the terminal.
    pub fn place_schedule(&mut self) {
        let first = !self.nav.schedule_placed();
        let start = today::midnight(self.now, self.tz);
        let cells = today::default_cell_minutes(self.ui.width);
        let today = self.today_date();
        self.nav.place_schedule(|view| match view {
            Screen::Today {
                start: s,
                cell_minutes,
                ..
            } => {
                *s = start;
                if first {
                    *cell_minutes = cells;
                }
            }
            Screen::Week { end_day, back, .. } => {
                *end_day = today;
                *back = 0;
            }
            _ => {}
        });
    }

    /// Asks for the runs of the open Today screen. A fetch that only adds what
    /// is new goes out when the data already covers the window; with
    /// `only_if_uncovered` it is skipped, so moving the window does not send
    /// a request for every key press.
    /// Marks the Today or Week window as moved. `tick_schedule` loads it once it settles.
    pub fn note_schedule_move(&mut self) {
        self.ui.schedule_moved_at = Some(self.now);
    }

    /// Loads the Today or Week window once it has stayed put for `SETTLE`.
    pub fn tick_schedule(&mut self) {
        let Some(at) = self.ui.schedule_moved_at else {
            return;
        };
        if self.now - at < SETTLE {
            return;
        }
        self.ui.schedule_moved_at = None;
        self.request_today(true);
        self.request_week(true);
    }

    pub fn request_today(&mut self, only_if_uncovered: bool) {
        self.request_today_with(only_if_uncovered, false);
    }

    /// The refresh tick's ask. Unlike key presses, it also retries failed zone lookups.
    pub fn refresh_today(&mut self) {
        self.request_today_with(false, true);
    }

    fn request_today_with(&mut self, only_if_uncovered: bool, retry_zones: bool) {
        let Screen::Today {
            start,
            cell_minutes,
            ..
        } = self.nav.base().clone()
        else {
            return;
        };
        let Some(request) = self.today_load(start, cell_minutes) else {
            return;
        };
        if !only_if_uncovered {
            self.send_zone_lookups(retry_zones);
        }
        let full = matches!(request, Request::LoadToday { since: None, .. });
        let today = &mut self.instances[self.selected].today;
        today.reloading = (full && today.loaded.is_some()).then(|| request.key());
        if !full && only_if_uncovered {
            return;
        }
        self.outbox.push(crate::model::WorkerCommand::Send {
            instance: self.selected,
            request,
        });
    }

    /// The load of Today's window. `None` while the instance has no DAGs.
    pub(crate) fn today_load(&self, start: DateTime<Utc>, cell_minutes: i64) -> Option<Request> {
        let instance = self.selected_instance()?;
        if instance.dags.is_empty() {
            return None;
        }
        let zone = |id: &str| match zone_of(instance, id, self.tz) {
            Zone::Known(name) => Some(name),
            _ => None,
        };
        let (band, other): (Vec<_>, Vec<_>) = instance
            .dags
            .iter()
            .partition(|d| today::is_band_dag(d, zone(&d.dag_id).as_deref(), cell_minutes));
        let mut band: Vec<String> = band.into_iter().map(|d| d.dag_id.clone()).collect();
        band.sort();
        let other: Vec<String> = other.into_iter().map(|d| d.dag_id.clone()).collect();
        let end = self
            .today_frame_at(start, cell_minutes, self.ui.width)
            .end();
        let (from, to, since) = match &instance.today.loaded {
            Some(l) if l.covers(start, end) && l.band_dag_ids == band => (l.from, l.to, Some(l.at)),
            _ => (start, (end < self.now).then_some(end), None),
        };
        Some(Request::LoadToday {
            from,
            to,
            band_dag_ids: band,
            other_dag_ids: other,
            since,
        })
    }

    /// Asks for the details of each cron DAG whose time zone is not known, to
    /// learn it. A DAG's first lookup goes out at once; a failed one is asked
    /// again only with `retry`, which the refresh tick sets, up to `ZONE_ATTEMPTS`.
    pub(crate) fn send_zone_lookups(&mut self, retry: bool) {
        let Some(instance) = self.selected_instance() else {
            return;
        };
        let ask: Vec<String> = instance
            .dags
            .iter()
            .filter(|d| {
                let today = &instance.today;
                !d.is_paused
                    && matches!(d.schedule_interval, Some(ScheduleInterval::Cron(_)))
                    && loaded_details(instance, &d.dag_id).is_none()
                    && !today.zone_pending.contains(&d.dag_id)
                    && match today.zone_asked.get(&d.dag_id).copied().unwrap_or(0) {
                        0 => true,
                        tries => retry && tries < ZONE_ATTEMPTS,
                    }
            })
            .map(|d| d.dag_id.clone())
            .collect();
        for dag_id in ask {
            let today = &mut self.instances[self.selected].today;
            *today.zone_asked.entry(dag_id.clone()).or_default() += 1;
            today.zone_pending.insert(dag_id.clone());
            self.outbox.push(crate::model::WorkerCommand::Background {
                instance: self.selected,
                request: Request::LoadDagDetails { dag_id },
            });
        }
    }

    /// The frame the Today screen draws at terminal `width`. The renderer and the
    /// keys both use it, so a row means the same DAG to both.
    pub fn today_frame(&self, width: u16) -> Option<Frame> {
        let Screen::Today {
            start,
            cell_minutes,
            ..
        } = self.nav.base()
        else {
            return None;
        };
        Some(self.today_frame_at(*start, *cell_minutes, width))
    }

    fn today_frame_at(&self, start: DateTime<Utc>, cell_minutes: i64, width: u16) -> Frame {
        Frame {
            start,
            cell_minutes,
            cols: today::timeline_cols(today::layout(width).1, cell_minutes),
            now: self.now,
        }
    }

    /// The rows as drawn at the terminal's width.
    pub fn today_rows_now(&self) -> Vec<Row> {
        self.today_frame(self.ui.width)
            .map(|f| self.today_rows(&f))
            .unwrap_or_default()
    }

    /// The row under the cursor: the selected DAG's, or the remembered position
    /// when that DAG is not in the rows.
    pub fn today_cursor(&self, rows: &[Row]) -> usize {
        let Screen::Today { scroll_row, .. } = self.nav.base() else {
            return 0;
        };
        self.ui
            .today_selected
            .as_ref()
            .and_then(|id| rows.iter().position(|r| &r.dag_id == id))
            .unwrap_or((*scroll_row).min(rows.len().saturating_sub(1)))
    }

    /// Every DAG of the selected instance as a row, in display order.
    pub fn today_rows(&self, frame: &Frame) -> Vec<Row> {
        let Some(instance) = self.selected_instance() else {
            return Vec::new();
        };
        today::build_rows(
            frame,
            &instance.dags,
            &|id| zone_of(instance, id, self.tz),
            &instance.today.runs,
            &instance.recent_runs,
            instance
                .today
                .loaded
                .as_ref()
                .map_or(&[][..], |l| &l.band_dag_ids),
            self.tz,
        )
    }

    /// The runs the Today screen has for one DAG: the window's and the latest ones.
    pub fn today_runs_of(&self, dag_id: &str) -> Vec<DagRun> {
        let Some(instance) = self.selected_instance() else {
            return Vec::new();
        };
        let mut runs = instance.today.runs.get(dag_id).cloned().unwrap_or_default();
        runs.extend(
            instance
                .recent_runs
                .get(dag_id)
                .cloned()
                .unwrap_or_default(),
        );
        runs
    }
}

fn loaded_details<'a>(
    instance: &'a crate::model::InstanceState,
    dag_id: &str,
) -> Option<&'a DagDetails> {
    instance.details.get(dag_id)?.details.as_ref()
}

/// How many runs of each list `zone_of` weighs: an even spread, so a long list
/// costs no more than a short one and still reaches back past a clock change.
const ZONE_RUNS_PER_LIST: usize = 16;

/// An even spread of up to `ZONE_RUNS_PER_LIST` of `runs`.
fn spread(runs: Option<&Vec<DagRun>>) -> impl Iterator<Item = &DagRun> {
    let runs = runs.map_or(&[][..], Vec::as_slice);
    runs.iter()
        .step_by(runs.len().div_ceil(ZONE_RUNS_PER_LIST).max(1))
}

/// The zone the DAG fires in, known once its details have loaded. Its latest
/// runs, the runs loaded for Today and Week, and `display` break ties between
/// zones that fit (see `dag_zone`).
pub(crate) fn zone_of(instance: &crate::model::InstanceState, dag_id: &str, display: Tz) -> Zone {
    let today = &instance.today;
    match loaded_details(instance, dag_id) {
        Some(details) => {
            let runs: Vec<&DagRun> = spread(instance.recent_runs.get(dag_id))
                .chain(spread(instance.today.runs.get(dag_id)))
                .chain(spread(instance.week.runs.get(dag_id)))
                .collect();
            dag_zone(details, display, &runs).map_or(Zone::Unmatched, Zone::Known)
        }
        None if !today.zone_pending.contains(dag_id)
            && today.zone_asked.get(dag_id).copied().unwrap_or(0) >= ZONE_ATTEMPTS =>
        {
            Zone::Failed
        }
        None => Zone::Loading,
    }
}
