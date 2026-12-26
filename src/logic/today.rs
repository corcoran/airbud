use std::collections::HashMap;

use crate::logic::zone::Tz;
use jiff::civil::Date;
use jiff::{SignedDuration, Timestamp};

use crate::airflow::types::{Dag, DagRun, RunState};
use crate::logic::format::schedule_short;
use crate::logic::schedule::{
    OrderKey, Schedule, expected_intervals, is_band, median_duration, order_key, order_minute,
    parse_schedule,
};

/// Cell sizes the `+` and `-` keys step through.
pub const CELL_OPTIONS: [i64; 4] = [5, 15, 30, 60];
/// What the default window has to show.
const DEFAULT_WINDOW_MINUTES: i64 = 18 * 60;
/// Columns around the name and the timeline: a margin on each side, the schedule and two gaps.
const FIXED_COLUMNS: usize = 1 + SCHEDULE_WIDTH + 2 + 1;
pub const NAME_WIDTH: usize = 32;
/// The name gives up to this many columns when that fits a whole day of 15-minute cells.
const DAY_SHORTFALL: usize = 4;
pub const MIN_NAME_WIDTH: usize = 16;
pub const SCHEDULE_WIDTH: usize = 7;

/// One screenful of the timeline. Cell `i` covers `start + i * cell` up to the next cell.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Frame {
    pub start: Timestamp,
    pub cell_minutes: i64,
    pub cols: usize,
    pub now: Timestamp,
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
    pub fn end(&self) -> Timestamp {
        self.start + SignedDuration::from_mins(self.cell_minutes * self.cols as i64)
    }

    pub fn cell_start(&self, i: usize) -> Timestamp {
        self.start + SignedDuration::from_mins(self.cell_minutes * i as i64)
    }

    /// The cell `t` falls in, which may lie outside `0..cols`.
    fn index(&self, t: Timestamp) -> i64 {
        let cell = i128::from(self.cell_minutes.max(1)) * 60_000;
        (t - self.start).as_millis().div_euclid(cell) as i64
    }

    /// The cell `t` falls in, if it is on screen.
    pub fn col_of(&self, t: Timestamp) -> Option<usize> {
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
        let last = frame.index(end - SignedDuration::from_nanos(1)).max(first);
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
    let cell_len = SignedDuration::from_mins(frame.cell_minutes);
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

/// Name column width and timeline columns for a terminal `width`.
/// The name column shrinks before the timeline does.
pub fn layout(width: u16) -> (usize, usize) {
    let room = usize::from(width).saturating_sub(FIXED_COLUMNS);
    let default_cols = (DEFAULT_WINDOW_MINUTES / CELL_OPTIONS[1]) as usize;
    let mut name = NAME_WIDTH.min(room.saturating_sub(default_cols).max(MIN_NAME_WIDTH));
    let day_cols = (24 * 60 / CELL_OPTIONS[1]) as usize;
    let short = day_cols.saturating_sub(room.saturating_sub(name));
    if (1..=DAY_SHORTFALL).contains(&short) && name - short >= MIN_NAME_WIDTH {
        name -= short;
    }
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
pub fn midnight(now: Timestamp, tz: Tz) -> Timestamp {
    day_start(tz.day(now), tz)
}

/// When `day` starts in `tz`. A zone that skips midnight starts its day at
/// the first time after the gap.
pub fn day_start(day: Date, tz: Tz) -> Timestamp {
    let start = day.at(0, 0, 0, 0);
    tz.earliest(start)
        .or_else(|| tz.earliest(start + SignedDuration::from_hours(1)))
        .or_else(|| Tz::UTC.earliest(start))
        .unwrap_or_default()
}

/// The run Enter opens: the one that covers `now`, else the latest started.
pub fn run_to_open(runs: &[DagRun], now: Timestamp) -> Option<&DagRun> {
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
    /// Loaded, but no zone fits when the DAG fires.
    Unmatched,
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
/// and no expected bars. A DAG in `band_only` has only its failed and running
/// runs in `window`, so it is a band at any cell size.
pub fn build_rows(
    frame: &Frame,
    dags: &[Dag],
    zone: &dyn Fn(&str) -> Zone,
    window: &HashMap<String, Vec<DagRun>>,
    recent: &HashMap<String, Vec<DagRun>>,
    band_only: &[String],
    tz: Tz,
) -> Vec<Row> {
    let none: Vec<DagRun> = Vec::new();
    let rows: Vec<(Row, OrderKey)> = dags
        .iter()
        .map(|dag| {
            let zone = zone(&dag.dag_id);
            let zone_name = match &zone {
                Zone::Known(name) => Some(name.as_str()),
                _ => None,
            };
            let schedule = schedule_of(dag, zone_name);
            let band = !dag.is_paused
                && (is_band(&schedule, frame.cell_minutes) || band_only.contains(&dag.dag_id));
            // A cron time means nothing until the DAG's zone is known
            let zone_unknown =
                zone_name.is_none() && matches!(schedule, Schedule::Cron { .. }) && !band;
            // A schedule with no known zone is parsed as UTC, so the row sits
            // where it will unless its real zone differs.
            let anchor = [&window, &recent]
                .into_iter()
                .filter_map(|m| m.get(&dag.dag_id))
                .flatten()
                .filter_map(|r| r.data_interval_end)
                .max();
            let key = order_key(dag, &schedule, || {
                order_minute(&schedule, frame.now, tz, anchor)
            });
            // A paused DAG, or a cron DAG whose zone is not known, expects nothing
            let expects = if dag.is_paused || zone_unknown {
                Schedule::Manual
            } else {
                schedule
            };
            let recent = recent.get(&dag.dag_id).unwrap_or(&none);
            let mut runs = window.get(&dag.dag_id).unwrap_or(&none).clone();
            runs.extend(recent.iter().cloned());
            let failed = !dag.is_paused
                && runs.iter().any(|r| {
                    r.state == RunState::Failed
                        && r.start_date
                            .is_some_and(|s| s >= frame.start && s <= frame.now)
                });
            let cells = row_cells(frame, &expects, &runs, median_duration(recent), band);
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
                        Zone::Failed | Zone::Unmatched => "?",
                        _ => "~",
                    }
                ),
                paused: dag.is_paused,
                failed,
                band,
                cells,
            };
            (row, key)
        })
        .collect();
    let mut rows = rows;
    rows.sort_by(|a, b| a.1.cmp(&b.1));
    rows.into_iter().map(|(row, _)| row).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::airflow::types::ScheduleInterval;
    use crate::logic::zone::{date, instant};

    fn utc(h: u32, m: u32) -> Timestamp {
        instant(2026, 11, 28, h, m, 0)
    }

    fn frame(now: Timestamp) -> Frame {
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
        let every = Schedule::Every(SignedDuration::from_hours(6));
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
            &frame(utc(23, 0) + SignedDuration::from_hours(24)),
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
    fn narrow_terminals_shrink_the_name_before_the_timeline() {
        assert_eq!(layout(140).0, NAME_WIDTH);
        let (name, cols) = layout(100);
        assert!((MIN_NAME_WIDTH..NAME_WIDTH).contains(&name));
        assert_eq!(name + cols + FIXED_COLUMNS, 100);
        assert_eq!(layout(60).0, MIN_NAME_WIDTH);
    }

    #[test]
    fn the_name_gives_a_few_columns_so_a_whole_day_fits() {
        // A 140-column terminal leaves 138 inside the box
        let (name, cols) = layout(138);
        assert_eq!(timeline_cols(cols, 15), 24 * 4);
        assert_eq!(name, NAME_WIDTH - 1);
        assert_eq!(name + cols + FIXED_COLUMNS, 138);
        // Too far from a whole day: the name keeps its width
        assert_eq!(layout(120).0, NAME_WIDTH);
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
        assert_eq!(toronto, instant(2026, 11, 28, 5, 0, 0));
        // 02:00 UTC is still the evening before in Toronto
        assert_eq!(
            midnight(utc(2, 0), "America/Toronto".parse().unwrap()),
            instant(2026, 11, 27, 5, 0, 0)
        );
    }

    #[test]
    fn a_day_starts_after_a_skipped_midnight_and_at_the_first_of_two() {
        let start = |y, m, d, tz: &str| {
            let day = date(y, m, d);
            day_start(day, tz.parse().unwrap())
        };
        let utc = |y, m, d, h| instant(y, m, d, h, 0, 0);
        // The clock went from 23:59 to 01:00, then on another day from 00:59 back to 00:00
        assert_eq!(start(2018, 11, 4, "America/Sao_Paulo"), utc(2018, 11, 4, 3));
        assert_eq!(start(2018, 11, 4, "America/Havana"), utc(2018, 11, 4, 4));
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
    fn paused_dag_name_is_never_red_in_today() {
        let dags = [dag("p", cron_json("0 6 * * *"), true)];
        let mut window = HashMap::new();
        window.insert(
            "p".to_string(),
            vec![DagRun {
                dag_id: "p".into(),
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
            &[],
            Tz::UTC,
        );
        assert!(rows[0].paused && !rows[0].failed);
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
            &[],
            Tz::UTC,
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
        let unknown = build_rows(
            &frame(utc(9, 10)),
            &dags,
            &|_| Zone::Loading,
            &none,
            &none,
            &[],
            Tz::UTC,
        );
        assert_eq!(unknown[0].schedule, "13:00~");
        assert!(!unknown[0].cells.contains(&Cell::Expected));
        let failed = build_rows(
            &frame(utc(9, 10)),
            &dags,
            &|_| Zone::Failed,
            &none,
            &none,
            &[],
            Tz::UTC,
        );
        assert_eq!(failed[0].schedule, "13:00?");
        assert!(!failed[0].cells.contains(&Cell::Expected));
        let unmatched = build_rows(
            &frame(utc(9, 10)),
            &dags,
            &|_| Zone::Unmatched,
            &none,
            &none,
            &[],
            Tz::UTC,
        );
        assert_eq!(unmatched[0].schedule, "13:00?");
        assert!(!unmatched[0].cells.contains(&Cell::Expected));
        let known = build_rows(
            &frame(utc(9, 10)),
            &dags,
            &|_| Zone::Known("UTC".into()),
            &none,
            &none,
            &[],
            Tz::UTC,
        );
        assert_eq!(known[0].schedule, "13:00");
        assert!(known[0].cells.contains(&Cell::Expected));
        // A fixed interval does not depend on the zone
        let every = [dag(
            "e",
            serde_json::json!({"__type": "TimeDelta", "days": 0, "seconds": 3600, "microseconds": 0}),
            false,
        )];
        let rows = build_rows(
            &frame(utc(9, 10)),
            &every,
            &|_| Zone::Loading,
            &none,
            &none,
            &[],
            Tz::UTC,
        );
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

    fn dags_of(specs: &[(&str, Option<&str>, bool)]) -> Vec<Dag> {
        specs
            .iter()
            .map(|(id, expr, paused)| {
                dag(id, expr.map_or(serde_json::Value::Null, cron_json), *paused)
            })
            .collect()
    }

    fn order_at(
        frame: &Frame,
        dags: &[Dag],
        tz: Tz,
        window: &HashMap<String, Vec<DagRun>>,
    ) -> Vec<String> {
        build_rows(
            frame,
            dags,
            &|_| Zone::Known("UTC".to_string()),
            window,
            &HashMap::new(),
            &[],
            tz,
        )
        .into_iter()
        .map(|r| r.dag_id)
        .collect()
    }

    fn mixed() -> Vec<Dag> {
        dags_of(&[
            ("paused_legacy", Some("0 7 * * *"), true),
            ("manual_with_params", None, false),
            ("backup_nightly", Some("15 6 * * *"), false),
            ("weather_hourly", Some("0 * * * *"), false),
            ("reports_transform", Some("0 6 * * *"), false),
            ("prices_every_5m", Some("*/5 * * * *"), false),
        ])
    }

    const MIXED_ORDER: [&str; 6] = [
        "prices_every_5m",
        "weather_hourly",
        "reports_transform",
        "backup_nightly",
        "manual_with_params",
        "paused_legacy",
    ];

    #[test]
    fn today_order_groups_frequent_then_scheduled_then_rest() {
        let order = order_at(&frame(utc(9, 10)), &mixed(), Tz::UTC, &HashMap::new());
        assert_eq!(order, MIXED_ORDER);
    }

    #[test]
    fn today_order_does_not_change_when_the_window_moves() {
        let dags = mixed();
        let mut moved = frame(utc(9, 10));
        let before = order_at(&moved, &dags, Tz::UTC, &HashMap::new());
        moved.start = utc(12, 0);
        assert_eq!(order_at(&moved, &dags, Tz::UTC, &HashMap::new()), before);
        assert_eq!(before, MIXED_ORDER);
    }

    #[test]
    fn today_order_does_not_change_when_a_run_arrives() {
        let dags = mixed();
        let before = order_at(&frame(utc(9, 10)), &dags, Tz::UTC, &HashMap::new());
        let mut window = HashMap::new();
        window.insert(
            "backup_nightly".to_string(),
            vec![DagRun {
                dag_id: "backup_nightly".into(),
                ..run(
                    "x",
                    "success",
                    Some("2026-11-28T06:15:00Z"),
                    Some("2026-11-28T06:20:00Z"),
                )
            }],
        );
        assert_eq!(
            order_at(&frame(utc(9, 10)), &dags, Tz::UTC, &window),
            before
        );
    }

    #[test]
    fn week_and_today_share_one_order() {
        use crate::logic::week::{Inputs, build_week_rows};
        let dags = mixed();
        let days: Vec<jiff::civil::Date> = (0..7).map(|i| date(2026, 11, 22 + i)).collect();
        let runs = HashMap::new();
        let zone = |_: &str| Zone::Known("UTC".to_string());
        let counts = |_: &str, _: jiff::civil::Date| None;
        let inp = Inputs {
            days: &days,
            tz: Tz::UTC,
            now: utc(9, 10),
            late_after_minutes: 10,
            covered: &[(instant(2026, 11, 22, 0, 0, 0), utc(9, 10))],
            zone: &zone,
            runs: &runs,
            counts: &counts,
            first_run: &|_| None,
            expected_count: &crate::logic::week::expected_count,
        };
        let week: Vec<_> = build_week_rows(&inp, &dags)
            .into_iter()
            .map(|r| r.dag_id)
            .collect();
        assert_eq!(
            week,
            order_at(&frame(utc(9, 10)), &dags, Tz::UTC, &HashMap::new())
        );
    }

    #[test]
    fn week_and_today_agree_for_weekday_weekly_and_monthly_dags() {
        use crate::logic::week::{Inputs, build_week_rows};
        // 2026-11-28 is a Saturday: the weekday DAG has no run today, and the
        // monthly one has none in the week shown
        let dags = dags_of(&[
            ("weekdays", Some("0 6 * * 1-5"), false),
            ("weekly", Some("0 17 * * 0"), false),
            ("monthly", Some("0 4 1 * *"), false),
            ("twice", Some("0 7,19 * * *"), false),
            ("daily", Some("30 6 * * *"), false),
        ]);
        let days: Vec<jiff::civil::Date> = (0..7).map(|i| date(2026, 11, 22 + i)).collect();
        let runs = HashMap::new();
        let zone = |_: &str| Zone::Known("UTC".to_string());
        let counts = |_: &str, _: jiff::civil::Date| None;
        let week_at = |now| {
            let inp = Inputs {
                days: &days,
                tz: Tz::UTC,
                now,
                late_after_minutes: 10,
                covered: &[(instant(2026, 11, 22, 0, 0, 0), now)],
                zone: &zone,
                runs: &runs,
                counts: &counts,
                first_run: &|_| None,
                expected_count: &crate::logic::week::expected_count,
            };
            build_week_rows(&inp, &dags)
                .into_iter()
                .map(|r| r.dag_id)
                .collect::<Vec<_>>()
        };
        let expected = ["monthly", "weekdays", "daily", "twice", "weekly"];
        for now in [utc(9, 10), utc(20, 0)] {
            assert_eq!(
                order_at(&frame(now), &dags, Tz::UTC, &HashMap::new()),
                expected
            );
            assert_eq!(week_at(now), expected);
        }
    }

    #[test]
    fn z_changes_order_only_by_time_of_day() {
        let dags = dags_of(&[
            ("late", Some("0 23 * * *"), false),
            ("early", Some("0 3 * * *"), false),
            ("often", Some("*/5 * * * *"), false),
            ("manual", None, false),
        ]);
        let none = HashMap::new();
        let toronto: Tz = "America/Toronto".parse().unwrap();
        let f = frame(utc(9, 10));
        assert_eq!(
            order_at(&f, &dags, Tz::UTC, &none),
            ["often", "early", "late", "manual"]
        );
        assert_eq!(
            order_at(&f, &dags, toronto, &none),
            ["often", "late", "early", "manual"]
        );
    }

    fn order_with_zone(dags: &[Dag], zone: Zone) -> Vec<String> {
        build_rows(
            &frame(utc(9, 10)),
            dags,
            &|_| zone.clone(),
            &HashMap::new(),
            &HashMap::new(),
            &[],
            Tz::UTC,
        )
        .into_iter()
        .map(|r| r.dag_id)
        .collect()
    }

    #[test]
    fn unknown_zone_orders_as_utc() {
        let dags = dags_of(&[
            ("seven", Some("0 7 * * *"), false),
            ("six", Some("0 6 * * *"), false),
            ("five", Some("0 5 * * *"), false),
        ]);
        for zone in [Zone::Loading, Zone::Failed] {
            assert_eq!(order_with_zone(&dags, zone), ["five", "six", "seven"]);
        }
    }

    #[test]
    fn known_utc_zone_does_not_move_the_row() {
        let dags = mixed();
        let loading = order_with_zone(&dags, Zone::Loading);
        assert_eq!(loading, order_with_zone(&dags, Zone::Known("UTC".into())));
        assert_eq!(loading, MIXED_ORDER);
    }

    #[test]
    fn week_orders_an_unknown_zone_as_utc_too() {
        use crate::logic::week::{Inputs, build_week_rows};
        let dags = dags_of(&[
            ("seven", Some("0 7 * * *"), false),
            ("six", Some("0 6 * * *"), false),
            ("five", Some("0 5 * * *"), false),
        ]);
        let days: Vec<jiff::civil::Date> = (0..7).map(|i| date(2026, 11, 22 + i)).collect();
        let runs = HashMap::new();
        let zone = |_: &str| Zone::Loading;
        let counts = |_: &str, _: jiff::civil::Date| None;
        let inp = Inputs {
            days: &days,
            tz: Tz::UTC,
            now: utc(9, 10),
            late_after_minutes: 10,
            covered: &[],
            zone: &zone,
            runs: &runs,
            counts: &counts,
            first_run: &|_| None,
            expected_count: &crate::logic::week::expected_count,
        };
        let week: Vec<_> = build_week_rows(&inp, &dags)
            .into_iter()
            .map(|r| r.dag_id)
            .collect();
        assert_eq!(week, ["five", "six", "seven"]);
    }
}
