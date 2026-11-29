use std::collections::HashMap;

use chrono::{DateTime, Duration, NaiveDate, TimeZone, Utc};
use chrono_tz::Tz;

use crate::airflow::types::{Dag, DagRun, RunState};
use crate::logic::format::schedule_short;
use crate::logic::schedule::{
    Schedule, expected_intervals, is_band, median_duration, parse_schedule,
};

/// Cell sizes the `+` and `-` keys step through.
pub const CELL_OPTIONS: [i64; 4] = [5, 15, 30, 60];
/// What the default window has to show.
const DEFAULT_WINDOW_MINUTES: i64 = 18 * 60;
/// Columns around the timeline: a margin, the name, the schedule and two gaps.
const FIXED_COLUMNS: usize = 1 + SCHEDULE_WIDTH + 2;
pub const NAME_WIDTH: usize = 32;
pub const MIN_NAME_WIDTH: usize = 16;
pub const SCHEDULE_WIDTH: usize = 7;

/// One screenful of the timeline. Cell `i` covers `start + i * cell` up to the next cell.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Frame {
    pub start: DateTime<Utc>,
    pub cell_minutes: i64,
    pub cols: usize,
    pub now: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Cell {
    Empty,
    Ran(RunState),
    Running,
    Expected,
    /// A DAG that runs more often than once per cell: a stretch of normal runs.
    Band,
    BandFailed,
    BandRunning,
    Now,
}

impl Frame {
    pub fn end(&self) -> DateTime<Utc> {
        self.start + Duration::minutes(self.cell_minutes * self.cols as i64)
    }

    pub fn cell_start(&self, i: usize) -> DateTime<Utc> {
        self.start + Duration::minutes(self.cell_minutes * i as i64)
    }

    /// The cell `t` falls in, which may lie outside `0..cols`.
    fn index(&self, t: DateTime<Utc>) -> i64 {
        (t - self.start)
            .num_milliseconds()
            .div_euclid(self.cell_minutes.max(1) * 60_000)
    }

    /// The cell `t` falls in, if it is on screen.
    pub fn col_of(&self, t: DateTime<Utc>) -> Option<usize> {
        usize::try_from(self.index(t))
            .ok()
            .filter(|i| *i < self.cols)
    }

    /// Cells `first..=last`, clipped to the screen. Empty when they are all off it.
    fn span(&self, first: i64, last: i64) -> std::ops::Range<usize> {
        let lo = first.max(0);
        let hi = last.min(self.cols as i64 - 1);
        if lo > hi {
            0..0
        } else {
            lo as usize..hi as usize + 1
        }
    }
}

pub fn row_cells(
    frame: &Frame,
    schedule: &Schedule,
    runs: &[DagRun],
    expected_secs: Option<f64>,
    band: bool,
) -> Vec<Cell> {
    if band {
        return band_cells(frame, schedule, runs);
    }
    let mut cells = vec![Cell::Empty; frame.cols];
    for run in runs {
        let Some(start) = run.start_date else {
            continue;
        };
        let (cell, end) = match run.state {
            RunState::Running | RunState::Queued => (Cell::Running, frame.now.max(start)),
            _ => (
                Cell::Ran(run.state.clone()),
                run.end_date.unwrap_or(start).max(start),
            ),
        };
        let first = frame.index(start);
        // An end on a cell edge belongs to the cell before it
        let last = frame.index(end - Duration::nanoseconds(1)).max(first);
        for i in frame.span(first, last) {
            if rank(&cell) > rank(&cells[i]) {
                cells[i] = cell.clone();
            }
        }
    }
    let anchor = runs.iter().filter_map(|r| r.data_interval_end).max();
    let cell_secs = (frame.cell_minutes * 60) as f64;
    let length = expected_secs.map_or(1, |s| (s / cell_secs).ceil().max(1.0) as i64);
    for interval in expected_intervals(schedule, frame.now, frame.end(), anchor) {
        let first = frame.index(interval.end);
        for i in frame.span(first, first + length - 1) {
            if cells[i] == Cell::Empty {
                cells[i] = Cell::Expected;
            }
        }
    }
    if let Some(i) = frame.col_of(frame.now)
        && cells[i] == Cell::Empty
    {
        cells[i] = Cell::Now;
    }
    cells
}

/// Which run state wins a cell two runs share. A failure must stay visible.
fn rank(cell: &Cell) -> u8 {
    match cell {
        Cell::Ran(RunState::Failed) => 4,
        Cell::Running => 3,
        Cell::Ran(RunState::Success) => 2,
        Cell::Ran(_) => 1,
        _ => 0,
    }
}

/// A band row has no per-run bars: every past cell is `Band`, a cell where a
/// failed run started is `BandFailed`, and the cell holding now is
/// `BandRunning` when a run is running and `Now` otherwise. Cells after now
/// are `Expected` for a scheduled DAG.
fn band_cells(frame: &Frame, schedule: &Schedule, runs: &[DagRun]) -> Vec<Cell> {
    let scheduled = matches!(schedule, Schedule::Cron { .. } | Schedule::Every(_));
    let cell_len = Duration::minutes(frame.cell_minutes);
    let now_col = frame.col_of(frame.now);
    let mut cells: Vec<Cell> = (0..frame.cols)
        .map(|i| {
            let start = frame.cell_start(i);
            if Some(i) == now_col {
                Cell::Now
            } else if start + cell_len <= frame.now {
                Cell::Band
            } else if scheduled {
                Cell::Expected
            } else {
                Cell::Empty
            }
        })
        .collect();
    for run in runs {
        let Some(start) = run.start_date else {
            continue;
        };
        match (&run.state, frame.col_of(start)) {
            (RunState::Failed, Some(i)) => cells[i] = Cell::BandFailed,
            (RunState::Running, _) => {
                if let Some(i) = now_col {
                    cells[i] = Cell::BandRunning;
                }
            }
            _ => {}
        }
    }
    cells
}

/// Indexes of `rows` (name, time of the first thing on the row) from the
/// earliest first thing to the latest. Rows with nothing come last.
pub fn row_order(rows: &[(String, Option<DateTime<Utc>>)]) -> Vec<usize> {
    let mut order: Vec<usize> = (0..rows.len()).collect();
    order.sort_by(|&a, &b| {
        let by_name = || rows[a].0.cmp(&rows[b].0);
        match (rows[a].1, rows[b].1) {
            (Some(x), Some(y)) => x.cmp(&y).then_with(by_name),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => by_name(),
        }
    });
    order
}

/// Name column width and timeline columns for a terminal `width`.
/// The name column shrinks before the timeline does.
pub fn layout(width: u16) -> (usize, usize) {
    let room = usize::from(width).saturating_sub(FIXED_COLUMNS);
    let default_cols = (DEFAULT_WINDOW_MINUTES / CELL_OPTIONS[1]) as usize;
    let name = NAME_WIDTH.min(room.saturating_sub(default_cols).max(MIN_NAME_WIDTH));
    (name, room.saturating_sub(name).max(1))
}

/// How many cells of `cell_minutes` the timeline gets: whole hours only, so
/// hour ticks land on cell edges.
pub fn timeline_cols(avail: usize, cell_minutes: i64) -> usize {
    let per_hour = (60 / cell_minutes.max(1)).max(1) as usize;
    match avail / per_hour {
        0 => avail,
        hours => hours * per_hour,
    }
}

/// The smallest cell size that shows 18 hours in `width` columns.
pub fn default_cell_minutes(width: u16) -> i64 {
    let (_, avail) = layout(width);
    CELL_OPTIONS
        .into_iter()
        .find(|c| timeline_cols(avail, *c) as i64 * c >= DEFAULT_WINDOW_MINUTES)
        .unwrap_or(CELL_OPTIONS[CELL_OPTIONS.len() - 1])
}

/// `+` is `-1` (smaller cells), `-` is `+1`. Stops at either end of the list.
pub fn step_zoom(cell_minutes: i64, direction: i32) -> i64 {
    let last = CELL_OPTIONS.len() - 1;
    let at = CELL_OPTIONS
        .iter()
        .position(|c| *c >= cell_minutes)
        .unwrap_or(last);
    let at = if direction < 0 {
        at.saturating_sub(1)
    } else if CELL_OPTIONS[at] > cell_minutes {
        at
    } else {
        (at + 1).min(last)
    };
    CELL_OPTIONS[at]
}

/// Midnight of the day `now` falls on in `tz`, as an instant.
pub fn midnight(now: DateTime<Utc>, tz: Tz) -> DateTime<Utc> {
    day_start(now.with_timezone(&tz).date_naive(), tz)
}

/// When `day` starts in `tz`. A zone that skips midnight starts its day at
/// the first time after the gap.
pub fn day_start(day: NaiveDate, tz: Tz) -> DateTime<Utc> {
    let start = day.and_hms_opt(0, 0, 0).expect("midnight exists");
    tz.from_local_datetime(&start)
        .earliest()
        .or_else(|| {
            tz.from_local_datetime(&(start + Duration::hours(1)))
                .earliest()
        })
        .map_or_else(|| Utc.from_utc_datetime(&start), |t| t.with_timezone(&Utc))
}

/// The run Enter opens: the one that covers `now`, else the latest started.
pub fn run_to_open(runs: &[DagRun], now: DateTime<Utc>) -> Option<&DagRun> {
    let covers = |r: &&DagRun| {
        r.start_date.is_some_and(|s| s <= now)
            && match r.state {
                RunState::Running | RunState::Queued => true,
                _ => r.end_date.is_some_and(|e| e >= now),
            }
    };
    runs.iter().find(covers).or_else(|| {
        runs.iter()
            .filter(|r| r.start_date.is_some())
            .max_by_key(|r| r.start_date)
    })
}

/// What is known of a DAG's time zone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Zone {
    Known(String),
    /// Not loaded yet.
    Loading,
    /// Loading it failed every time it was tried.
    Failed,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Row {
    pub dag_id: String,
    pub schedule: String,
    pub paused: bool,
    /// A run in the window failed.
    pub failed: bool,
    pub band: bool,
    pub cells: Vec<Cell>,
}

/// Which DAGs are bands at this cell size. Paused DAGs never are.
pub fn is_band_dag(dag: &Dag, tz: Option<&str>, cell_minutes: i64) -> bool {
    !dag.is_paused && is_band(&schedule_of(dag, tz), cell_minutes)
}

pub fn schedule_of(dag: &Dag, tz: Option<&str>) -> Schedule {
    parse_schedule(
        dag.schedule_interval.as_ref(),
        dag.timetable_description.as_deref(),
        tz,
    )
}

/// Every DAG's row, in display order. `window` holds the fetched runs of the
/// window, `recent` the last runs of each DAG (for run lengths and the anchor of
/// fixed-interval schedules). `zone` gives a DAG's own time zone, `None` until
/// it is known; a cron DAG with no zone gets `~` (loading) or `?` (failed)
/// and no expected bars.
pub fn build_rows(
    frame: &Frame,
    dags: &[Dag],
    zone: &dyn Fn(&str) -> Zone,
    window: &HashMap<String, Vec<DagRun>>,
    recent: &HashMap<String, Vec<DagRun>>,
) -> Vec<Row> {
    let none: Vec<DagRun> = Vec::new();
    let rows: Vec<(Row, Option<DateTime<Utc>>)> = dags
        .iter()
        .map(|dag| {
            let zone = zone(&dag.dag_id);
            let tz = match &zone {
                Zone::Known(name) => Some(name.as_str()),
                _ => None,
            };
            let schedule = schedule_of(dag, tz);
            let band = !dag.is_paused && is_band(&schedule, frame.cell_minutes);
            // A cron time means nothing until the DAG's zone is known
            let zone_unknown = tz.is_none() && matches!(schedule, Schedule::Cron { .. }) && !band;
            // A paused DAG expects nothing
            let expects = if dag.is_paused || zone_unknown {
                Schedule::Manual
            } else {
                schedule
            };
            let recent = recent.get(&dag.dag_id).unwrap_or(&none);
            let mut runs = window.get(&dag.dag_id).unwrap_or(&none).clone();
            runs.extend(recent.iter().cloned());
            let failed = runs.iter().any(|r| {
                r.state == RunState::Failed
                    && r.start_date
                        .is_some_and(|s| s >= frame.start && s <= frame.now)
            });
            let cells = row_cells(frame, &expects, &runs, median_duration(recent), band);
            let first = cells
                .iter()
                .position(|c| !matches!(c, Cell::Empty | Cell::Now))
                .map(|i| frame.cell_start(i));
            let row = Row {
                dag_id: dag.dag_id.clone(),
                schedule: format!(
                    "{}{}",
                    schedule_short(
                        dag.schedule_interval.as_ref(),
                        dag.timetable_description.as_deref(),
                    ),
                    match &zone {
                        _ if !zone_unknown || dag.is_paused => "",
                        Zone::Failed => "?",
                        _ => "~",
                    }
                ),
                paused: dag.is_paused,
                failed,
                band,
                cells,
            };
            (row, first)
        })
        .collect();
    let keys: Vec<_> = rows
        .iter()
        .map(|(row, first)| (row.dag_id.clone(), *first))
        .collect();
    let mut slots: Vec<Option<Row>> = rows.into_iter().map(|(row, _)| Some(row)).collect();
    row_order(&keys)
        .into_iter()
        .filter_map(|i| slots[i].take())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::airflow::types::ScheduleInterval;

    fn utc(h: u32, m: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 11, 28, h, m, 0).unwrap()
    }

    fn frame(now: DateTime<Utc>) -> Frame {
        Frame {
            start: utc(0, 0),
            cell_minutes: 15,
            cols: 72,
            now,
        }
    }

    fn run(id: &str, state: &str, start: Option<&str>, end: Option<&str>) -> DagRun {
        serde_json::from_value(serde_json::json!({
            "dag_id": "d", "dag_run_id": id, "run_type": "scheduled", "state": state,
            "start_date": start, "end_date": end,
            "data_interval_end": start,
        }))
        .unwrap()
    }

    fn cron(expr: &str) -> Schedule {
        parse_schedule(Some(&ScheduleInterval::Cron(expr.into())), None, None)
    }

    fn at(cells: &[Cell], i: usize) -> &Cell {
        &cells[i]
    }

    fn count(cells: &[Cell], want: &Cell) -> usize {
        cells.iter().filter(|c| *c == want).count()
    }

    #[test]
    fn past_run_fills_start_to_end() {
        let runs = [run(
            "a",
            "success",
            Some("2026-11-28T06:00:00Z"),
            Some("2026-11-28T06:41:00Z"),
        )];
        let cells = row_cells(&frame(utc(9, 10)), &Schedule::Manual, &runs, None, false);
        let ran = Cell::Ran(RunState::Success);
        assert_eq!(count(&cells, &ran), 3);
        assert_eq!(
            [
                at(&cells, 23),
                at(&cells, 24),
                at(&cells, 26),
                at(&cells, 27)
            ],
            [&Cell::Empty, &ran, &ran, &Cell::Empty]
        );
    }

    #[test]
    fn run_ending_on_a_cell_edge_does_not_take_the_next_cell() {
        let runs = [run(
            "a",
            "success",
            Some("2026-11-28T06:00:00Z"),
            Some("2026-11-28T06:45:00Z"),
        )];
        let cells = row_cells(&frame(utc(9, 10)), &Schedule::Manual, &runs, None, false);
        assert_eq!(count(&cells, &Cell::Ran(RunState::Success)), 3);
    }

    #[test]
    fn short_run_fills_one_cell() {
        let runs = [run(
            "a",
            "failed",
            Some("2026-11-28T06:02:00Z"),
            Some("2026-11-28T06:03:00Z"),
        )];
        let cells = row_cells(&frame(utc(9, 10)), &Schedule::Manual, &runs, None, false);
        assert_eq!(count(&cells, &Cell::Ran(RunState::Failed)), 1);
        assert_eq!(*at(&cells, 24), Cell::Ran(RunState::Failed));
    }

    #[test]
    fn running_run_fills_to_now() {
        let runs = [run("a", "running", Some("2026-11-28T08:20:00Z"), None)];
        let cells = row_cells(&frame(utc(9, 10)), &Schedule::Manual, &runs, None, false);
        // 08:15 is cell 33 and 09:00, which holds now, is cell 36
        assert_eq!(count(&cells, &Cell::Running), 4);
        assert_eq!(*at(&cells, 33), Cell::Running);
        assert_eq!(*at(&cells, 36), Cell::Running);
        assert_eq!(*at(&cells, 37), Cell::Empty);
    }

    #[test]
    fn a_failed_run_wins_a_shared_cell() {
        let runs = [
            run(
                "a",
                "failed",
                Some("2026-11-28T06:01:00Z"),
                Some("2026-11-28T06:02:00Z"),
            ),
            run(
                "b",
                "success",
                Some("2026-11-28T06:05:00Z"),
                Some("2026-11-28T06:06:00Z"),
            ),
        ];
        let cells = row_cells(&frame(utc(9, 10)), &Schedule::Manual, &runs, None, false);
        assert_eq!(*at(&cells, 24), Cell::Ran(RunState::Failed));
    }

    #[test]
    fn runs_outside_the_window_are_clipped() {
        let runs = [
            run(
                "a",
                "success",
                Some("2026-11-27T23:50:00Z"),
                Some("2026-11-28T00:20:00Z"),
            ),
            run(
                "b",
                "success",
                Some("2026-11-28T17:50:00Z"),
                Some("2026-11-28T18:40:00Z"),
            ),
        ];
        let cells = row_cells(&frame(utc(19, 0)), &Schedule::Manual, &runs, None, false);
        assert_eq!(cells.len(), 72);
        assert_eq!(count(&cells, &Cell::Ran(RunState::Success)), 2 + 1);
    }

    #[test]
    fn expected_runs_after_now_use_median() {
        let cells = row_cells(
            &frame(utc(9, 10)),
            &cron("0 13 * * *"),
            &[],
            Some(25.0 * 60.0),
            false,
        );
        assert_eq!(count(&cells, &Cell::Expected), 2);
        assert_eq!(*at(&cells, 52), Cell::Expected);
        assert_eq!(*at(&cells, 53), Cell::Expected);
    }

    #[test]
    fn an_expected_run_without_a_median_is_one_cell() {
        let cells = row_cells(&frame(utc(9, 10)), &cron("0 13 * * *"), &[], None, false);
        assert_eq!(count(&cells, &Cell::Expected), 1);
    }

    #[test]
    fn nothing_is_expected_before_now_or_for_manual_dags() {
        let cells = row_cells(&frame(utc(9, 10)), &cron("0 6 * * *"), &[], None, false);
        assert_eq!(count(&cells, &Cell::Expected), 0);
        let cells = row_cells(&frame(utc(9, 10)), &Schedule::Manual, &[], None, false);
        assert_eq!(count(&cells, &Cell::Expected), 0);
    }

    #[test]
    fn fixed_interval_expectations_follow_the_latest_run() {
        let every = Schedule::Every(Duration::hours(6));
        let runs = [run(
            "a",
            "success",
            Some("2026-11-28T08:00:00Z"),
            Some("2026-11-28T08:10:00Z"),
        )];
        let cells = row_cells(&frame(utc(9, 10)), &every, &runs, None, false);
        // The runs ended at 08:00 and run again at 14:00 and 20:00
        assert_eq!(*at(&cells, 56), Cell::Expected);
        assert_eq!(count(&cells, &Cell::Expected), 1);
    }

    #[test]
    fn now_column_marked_when_empty() {
        let cells = row_cells(&frame(utc(9, 10)), &Schedule::Manual, &[], None, false);
        assert_eq!(count(&cells, &Cell::Now), 1);
        assert_eq!(*at(&cells, 36), Cell::Now);
    }

    #[test]
    fn the_now_column_keeps_a_run_in_it() {
        let runs = [run(
            "a",
            "success",
            Some("2026-11-28T09:01:00Z"),
            Some("2026-11-28T09:05:00Z"),
        )];
        let cells = row_cells(&frame(utc(9, 10)), &Schedule::Manual, &runs, None, false);
        assert_eq!(*at(&cells, 36), Cell::Ran(RunState::Success));
        assert_eq!(count(&cells, &Cell::Now), 0);
    }

    #[test]
    fn no_now_mark_when_now_is_off_screen() {
        let cells = row_cells(
            &frame(utc(23, 0) + Duration::days(1)),
            &Schedule::Manual,
            &[],
            None,
            false,
        );
        assert_eq!(count(&cells, &Cell::Now), 0);
    }

    #[test]
    fn band_dag_marks_failures_and_now() {
        let runs = [
            run(
                "a",
                "failed",
                Some("2026-11-28T06:02:00Z"),
                Some("2026-11-28T06:03:00Z"),
            ),
            run("b", "running", Some("2026-11-28T09:09:00Z"), None),
        ];
        let cells = row_cells(&frame(utc(9, 10)), &cron("*/2 * * * *"), &runs, None, true);
        assert_eq!(*at(&cells, 0), Cell::Band);
        assert_eq!(*at(&cells, 24), Cell::BandFailed);
        assert_eq!(*at(&cells, 35), Cell::Band);
        assert_eq!(*at(&cells, 36), Cell::BandRunning);
        assert_eq!(*at(&cells, 37), Cell::Expected);
        assert_eq!(*at(&cells, 71), Cell::Expected);
        assert_eq!(count(&cells, &Cell::BandFailed), 1);
    }

    #[test]
    fn a_band_with_nothing_running_shows_the_now_mark() {
        let cells = row_cells(&frame(utc(9, 10)), &cron("*/2 * * * *"), &[], None, true);
        assert_eq!(*at(&cells, 36), Cell::Now);
    }

    #[test]
    fn rows_are_ordered_by_first_run_with_empty_rows_last() {
        let rows = vec![
            ("late".to_string(), Some(utc(8, 0))),
            ("none".to_string(), None),
            ("early".to_string(), Some(utc(2, 5))),
            ("also_early".to_string(), Some(utc(2, 5))),
        ];
        assert_eq!(row_order(&rows), vec![3, 2, 0, 1]);
    }

    #[test]
    fn narrow_terminals_shrink_the_name_before_the_timeline() {
        assert_eq!(layout(140).0, NAME_WIDTH);
        let (name, cols) = layout(100);
        assert!((MIN_NAME_WIDTH..NAME_WIDTH).contains(&name));
        assert_eq!(name + cols + FIXED_COLUMNS, 100);
        assert_eq!(layout(60).0, MIN_NAME_WIDTH);
    }

    #[test]
    fn timeline_columns_are_whole_hours() {
        assert_eq!(timeline_cols(97, 15), 96);
        assert_eq!(timeline_cols(97, 60), 97);
        assert_eq!(timeline_cols(97, 5), 96);
        assert_eq!(timeline_cols(3, 15), 3);
    }

    #[test]
    fn default_cell_is_the_smallest_that_shows_18_hours() {
        assert_eq!(default_cell_minutes(100), 15);
        assert_eq!(default_cell_minutes(140), 15);
        assert_eq!(default_cell_minutes(80), 30);
        assert_eq!(default_cell_minutes(30), 60);
    }

    #[test]
    fn zoom_steps_through_the_list_and_stops_at_the_ends() {
        assert_eq!(step_zoom(15, -1), 5);
        assert_eq!(step_zoom(5, -1), 5);
        assert_eq!(step_zoom(15, 1), 30);
        assert_eq!(step_zoom(60, 1), 60);
        assert_eq!(step_zoom(20, 1), 30);
    }

    #[test]
    fn midnight_is_in_the_display_zone() {
        let now = utc(9, 10);
        assert_eq!(midnight(now, Tz::UTC), utc(0, 0));
        let toronto = midnight(now, "America/Toronto".parse().unwrap());
        assert_eq!(
            toronto,
            Utc.with_ymd_and_hms(2026, 11, 28, 5, 0, 0).unwrap()
        );
        // 02:00 UTC is still the evening before in Toronto
        assert_eq!(
            midnight(utc(2, 0), "America/Toronto".parse().unwrap()),
            Utc.with_ymd_and_hms(2026, 11, 27, 5, 0, 0).unwrap()
        );
    }

    #[test]
    fn enter_opens_the_run_under_now_else_the_latest() {
        let runs = [
            run(
                "old",
                "success",
                Some("2026-11-28T06:00:00Z"),
                Some("2026-11-28T06:10:00Z"),
            ),
            run(
                "new",
                "failed",
                Some("2026-11-28T08:00:00Z"),
                Some("2026-11-28T08:10:00Z"),
            ),
            run("live", "running", Some("2026-11-28T09:05:00Z"), None),
        ];
        assert_eq!(run_to_open(&runs, utc(9, 10)).unwrap().dag_run_id, "live");
        assert_eq!(
            run_to_open(&runs[..2], utc(9, 10)).unwrap().dag_run_id,
            "new"
        );
        assert_eq!(
            run_to_open(&runs[..2], utc(6, 5)).unwrap().dag_run_id,
            "old"
        );
        assert!(run_to_open(&[], utc(9, 10)).is_none());
    }

    fn dag(id: &str, schedule: serde_json::Value, paused: bool) -> Dag {
        serde_json::from_value(serde_json::json!({
            "dag_id": id, "is_paused": paused, "fileloc": "/x.py", "file_token": "t",
            "schedule_interval": schedule,
        }))
        .unwrap()
    }

    fn cron_json(expr: &str) -> serde_json::Value {
        serde_json::json!({"__type": "CronExpression", "value": expr})
    }

    #[test]
    fn rows_flag_bands_paused_and_failing_dags_and_order_them() {
        let dags = [
            dag("daily", cron_json("0 13 * * *"), false),
            dag("busy", cron_json("*/2 * * * *"), false),
            dag("paused", cron_json("0 13 * * *"), true),
            dag("manual", serde_json::Value::Null, false),
            dag("broken", cron_json("0 6 * * *"), false),
        ];
        let mut window = HashMap::new();
        window.insert(
            "broken".to_string(),
            vec![DagRun {
                dag_id: "broken".into(),
                ..run(
                    "x",
                    "failed",
                    Some("2026-11-28T06:00:00Z"),
                    Some("2026-11-28T06:10:00Z"),
                )
            }],
        );
        let rows = build_rows(
            &frame(utc(9, 10)),
            &dags,
            &|_| Zone::Known("UTC".to_string()),
            &window,
            &HashMap::new(),
        );
        let names: Vec<_> = rows.iter().map(|r| r.dag_id.as_str()).collect();
        // busy fills from the start of the window, broken ran at 06:00, daily is expected
        // at 13:00, and the DAGs with nothing in the window come last, by name
        assert_eq!(names, ["busy", "broken", "daily", "manual", "paused"]);
        let row = |id: &str| rows.iter().find(|r| r.dag_id == id).unwrap();
        assert!(row("busy").band && !row("daily").band);
        assert!(row("broken").failed && !row("daily").failed);
        assert!(row("paused").paused);
        assert!(!row("paused").cells.contains(&Cell::Expected));
        assert_eq!(row("busy").schedule, "2m");
    }

    #[test]
    fn a_cron_dag_with_an_unknown_zone_has_no_expected_bars_and_a_tilde() {
        let dags = [dag("daily", cron_json("0 13 * * *"), false)];
        let none = HashMap::new();
        let unknown = build_rows(&frame(utc(9, 10)), &dags, &|_| Zone::Loading, &none, &none);
        assert_eq!(unknown[0].schedule, "13:00~");
        assert!(!unknown[0].cells.contains(&Cell::Expected));
        let failed = build_rows(&frame(utc(9, 10)), &dags, &|_| Zone::Failed, &none, &none);
        assert_eq!(failed[0].schedule, "13:00?");
        assert!(!failed[0].cells.contains(&Cell::Expected));
        let known = build_rows(
            &frame(utc(9, 10)),
            &dags,
            &|_| Zone::Known("UTC".into()),
            &none,
            &none,
        );
        assert_eq!(known[0].schedule, "13:00");
        assert!(known[0].cells.contains(&Cell::Expected));
        // A fixed interval does not depend on the zone
        let every = [dag(
            "e",
            serde_json::json!({"__type": "TimeDelta", "days": 0, "seconds": 3600, "microseconds": 0}),
            false,
        )];
        let rows = build_rows(&frame(utc(9, 10)), &every, &|_| Zone::Loading, &none, &none);
        assert_eq!(rows[0].schedule, "1h");
    }

    #[test]
    fn a_paused_dag_is_never_a_band() {
        let d = dag("p", cron_json("*/2 * * * *"), true);
        assert!(!is_band_dag(&d, None, 15));
        let d = dag("p", cron_json("*/2 * * * *"), false);
        assert!(is_band_dag(&d, None, 15));
        assert!(is_band_dag(&d, None, 5), "2 minutes is under 5");
        assert!(!is_band_dag(&d, None, 2), "equal to the cell is not a band");
    }
}
