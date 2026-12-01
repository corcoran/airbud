use std::collections::HashMap;

use chrono::{DateTime, Duration, NaiveDate, Utc};
use chrono_tz::Tz;

use crate::airflow::types::{Dag, DagRun, RunState};
use crate::cache::DayCounts;
use crate::logic::format::{clock, schedule_short};
use crate::logic::schedule::{
    Interval, OrderKey, Schedule, expected_intervals, is_frequent_for_week, is_late, order_key,
    order_minute,
};
use crate::logic::today::{Zone, day_start, schedule_of};

/// The fewest and most day columns. `layout` picks between them by width.
pub const MIN_DAYS: usize = 7;
pub const MAX_DAYS: usize = 28;
/// A day's counts stop changing this long after it ends.
const SETTLE: Duration = Duration::hours(2);

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Cell {
    /// The start time of a run on time.
    OnTime(String),
    Late(String),
    Failed(String),
    Running(String),
    Missed,
    /// Not due yet, or due a moment ago; the time is the interval's end.
    LaterToday(String),
    /// Nothing expected that day.
    NotScheduled,
    /// A frequent DAG's runs of the day.
    Counts {
        total: u64,
        failed: u64,
        missing: u64,
        so_far: bool,
    },
    /// The date of the next expected run, for a DAG with none in the days shown.
    Next(String),
    /// The answer has not come yet.
    NotLoaded,
    /// The DAG's time zone is not known yet.
    ZoneLoading,
    /// The DAG's time zone could not be loaded.
    ZoneUnknown,
}

pub fn cell_text(cell: &Cell) -> String {
    match cell {
        Cell::OnTime(t) => format!("{t} ✓"),
        Cell::Late(t) => format!("{t} ◷"),
        Cell::Failed(t) => format!("{t} ✗"),
        Cell::Running(t) => format!("{t} ●"),
        Cell::Missed => "missed".into(),
        Cell::LaterToday(t) => format!("{t} ░"),
        Cell::NotScheduled => "·".into(),
        Cell::Counts {
            total,
            failed,
            missing,
            so_far,
        } => match (failed, so_far, missing) {
            (1.., _, _) => format!("{total} ✗{failed}"),
            (_, true, _) => format!("{total} so far"),
            (_, _, 1..) => format!("{total} ○{missing}"),
            _ => format!("{total} ✓"),
        },
        Cell::Next(date) => format!("next {date}"),
        Cell::NotLoaded => "…".into(),
        Cell::ZoneLoading => "~".into(),
        Cell::ZoneUnknown => "?".into(),
    }
}

/// The `days` days ending at `end_day`, oldest first.
pub fn week_days(end_day: NaiveDate, days: usize) -> Vec<NaiveDate> {
    (0..days)
        .map(|i| end_day - Duration::days((days - 1 - i) as i64))
        .collect()
}

/// `[start, end)` of `day` in `tz`.
pub fn day_bounds(day: NaiveDate, tz: Tz) -> (DateTime<Utc>, DateTime<Utc>) {
    let next = day.succ_opt().unwrap_or(day);
    (day_start(day, tz), day_start(next, tz))
}

/// Counts of a day that ended long enough ago do not change and may be kept.
pub fn is_finished(day_end: DateTime<Utc>, now: DateTime<Utc>) -> bool {
    now >= day_end + SETTLE
}

/// A DAG that runs at least hourly shows counts, not runs.
pub fn is_frequent(dag: &Dag) -> bool {
    is_frequent_for_week(&schedule_of(dag, None))
}

/// The scheduled run that answers each interval end: a run answers the
/// interval it ends, and of two the one that started first, or has not.
fn answering_runs(runs: &[DagRun]) -> HashMap<DateTime<Utc>, &DagRun> {
    let mut by_end: HashMap<DateTime<Utc>, &DagRun> = HashMap::new();
    for run in runs.iter().filter(|r| r.run_type == "scheduled") {
        let Some(end) = run.data_interval_end else {
            continue;
        };
        match by_end.get(&end) {
            Some(kept) if kept.start_date <= run.start_date => {}
            _ => {
                by_end.insert(end, run);
            }
        }
    }
    by_end
}

/// Each expected interval ending in the day with the scheduled run that
/// answers it.
fn answers<'a>(
    s: &Schedule,
    day_start: DateTime<Utc>,
    day_end: DateTime<Utc>,
    runs: &'a [DagRun],
) -> Vec<(Interval, Option<&'a DagRun>)> {
    let anchor = runs.iter().filter_map(|r| r.data_interval_end).max();
    let by_end = answering_runs(runs);
    pair(&expected_intervals(s, day_start, day_end, anchor), &by_end)
}

fn pair<'a>(
    intervals: &[Interval],
    by_end: &HashMap<DateTime<Utc>, &'a DagRun>,
) -> Vec<(Interval, Option<&'a DagRun>)> {
    intervals
        .iter()
        .map(|i| (*i, by_end.get(&i.end).copied()))
        .collect()
}

/// The intervals of `intervals`, sorted by end, that end in `[from, to)`.
fn ending_in(intervals: &[Interval], from: DateTime<Utc>, to: DateTime<Utc>) -> &[Interval] {
    let a = intervals.partition_point(|i| i.end < from);
    let b = intervals.partition_point(|i| i.end < to);
    &intervals[a..b.max(a)]
}

fn run_time(run: &DagRun, fallback: DateTime<Utc>, tz: Tz) -> String {
    clock(run.start_date.unwrap_or(fallback), tz)
}

/// How bad a cell is, for choosing the one that shows when a day has several.
fn severity(cell: &Cell) -> u8 {
    match cell {
        Cell::Failed(_) => 5,
        Cell::Missed => 4,
        Cell::Running(_) => 3,
        Cell::Late(_) => 2,
        Cell::OnTime(_) => 1,
        _ => 0,
    }
}

/// One day of a DAG that runs less often than hourly. A day with several
/// expected intervals shows the worst of them (failed, missed, running, late,
/// on time) with the start time of its first run. An interval that has ended
/// less than `late_after_minutes` ago may still be about to start. Intervals
/// that end before `day_start` are not expected, which matters on the day of a
/// DAG's first run.
#[allow(clippy::too_many_arguments)]
pub fn classify_day(
    s: &Schedule,
    tz: Tz,
    day_start: DateTime<Utc>,
    day_end: DateTime<Utc>,
    runs: &[DagRun],
    now: DateTime<Utc>,
    late_after_minutes: i64,
    paused: bool,
) -> Cell {
    let pairs = answers(s, day_start, day_end, runs);
    classify_pairs(&pairs, tz, now, late_after_minutes, paused)
}

/// `classify_day` for intervals already paired with their runs.
fn classify_pairs(
    pairs: &[(Interval, Option<&DagRun>)],
    tz: Tz,
    now: DateTime<Utc>,
    late_after_minutes: i64,
    paused: bool,
) -> Cell {
    if pairs.is_empty() {
        return Cell::NotScheduled;
    }
    let grace = Duration::minutes(late_after_minutes);
    let cells: Vec<Cell> = pairs
        .iter()
        .map(|(interval, run)| match run {
            Some(run) if run.state == RunState::Queued && run.start_date.is_none() => {
                let time = clock(interval.end, tz);
                if now > interval.end + grace {
                    Cell::Late(time)
                } else {
                    Cell::LaterToday(time)
                }
            }
            Some(run) => {
                let time = run_time(run, interval.end, tz);
                match run.state {
                    RunState::Failed => Cell::Failed(time),
                    RunState::Running | RunState::Queued => Cell::Running(time),
                    _ if is_late(run, late_after_minutes) => Cell::Late(time),
                    _ => Cell::OnTime(time),
                }
            }
            None if paused => Cell::NotScheduled,
            None if now < interval.end + grace => Cell::LaterToday(clock(interval.end, tz)),
            None => Cell::Missed,
        })
        .collect();
    let first_time = pairs
        .iter()
        .filter_map(|(i, run)| run.map(|r| run_time(r, i.end, tz)))
        .next();
    let worst = cells
        .into_iter()
        .reduce(|a, b| if severity(&b) > severity(&a) { b } else { a })
        .unwrap_or(Cell::NotScheduled);
    match (worst, first_time) {
        (Cell::Failed(_), Some(t)) => Cell::Failed(t),
        (Cell::Running(_), Some(t)) => Cell::Running(t),
        (Cell::Late(_), Some(t)) => Cell::Late(t),
        (Cell::OnTime(_), Some(t)) => Cell::OnTime(t),
        (other, _) => other,
    }
}

/// The run Enter opens on a judged cell: the first failed run, else the first.
fn pick_run<'a>(pairs: &[(Interval, Option<&'a DagRun>)]) -> Option<&'a DagRun> {
    let found: Vec<&DagRun> = pairs.iter().filter_map(|(_, run)| *run).collect();
    found
        .iter()
        .find(|r| r.state == RunState::Failed)
        .or(found.first())
        .copied()
}

/// How many runs a schedule expects in `[from, to)`.
pub fn expected_count(s: &Schedule, from: DateTime<Utc>, to: DateTime<Utc>) -> u64 {
    match s {
        Schedule::Every(step) => {
            let step = step.num_seconds().max(1);
            ((to - from).num_seconds().max(0) / step) as u64
        }
        _ => expected_intervals(s, from, to, None).len() as u64,
    }
}

/// One day of a DAG that runs at least hourly. Only the intervals that have
/// ended can be missing, so today counts up to now. `day_start` is later than
/// midnight on the day of a DAG's first run: nothing is expected before it.
/// `expected` is `expected_count` from `day_start` to the end of the day or
/// now, whichever is first.
pub fn counts_cell(
    expected: u64,
    day_start: DateTime<Utc>,
    day_end: DateTime<Utc>,
    counts: DayCounts,
    now: DateTime<Utc>,
    paused: bool,
) -> Cell {
    if paused && counts.total == 0 {
        return Cell::NotScheduled;
    }
    Cell::Counts {
        total: counts.total,
        failed: counts.failed,
        missing: if paused {
            0
        } else {
            expected.saturating_sub(counts.total)
        },
        so_far: day_start <= now && now < day_end,
    }
}

/// A DAG with no schedule, or a paused one whose zone is not known, shows the
/// runs that happened: one run by its start time, several by their counts.
pub fn runs_cell(
    tz: Tz,
    day_start: DateTime<Utc>,
    day_end: DateTime<Utc>,
    runs: &[DagRun],
) -> Cell {
    let day = day_runs(day_start, day_end, runs);
    let failed = day.iter().filter(|r| r.state == RunState::Failed).count() as u64;
    match day[..] {
        [] => Cell::NotScheduled,
        [run] => {
            let time = clock(run.start_date.unwrap_or(day_start), tz);
            match run.state {
                RunState::Failed => Cell::Failed(time),
                RunState::Running | RunState::Queued => Cell::Running(time),
                _ => Cell::OnTime(time),
            }
        }
        _ => Cell::Counts {
            total: day.len() as u64,
            failed,
            missing: 0,
            so_far: false,
        },
    }
}

fn day_runs(day_start: DateTime<Utc>, day_end: DateTime<Utc>, runs: &[DagRun]) -> Vec<&DagRun> {
    runs.iter()
        .filter(|r| r.start_date.is_some_and(|t| t >= day_start && t < day_end))
        .collect()
}

/// The run Enter opens on a cell of `runs_cell`: the first failed run, else the newest.
pub fn run_in_day(
    day_start: DateTime<Utc>,
    day_end: DateTime<Utc>,
    runs: &[DagRun],
) -> Option<&DagRun> {
    let day = day_runs(day_start, day_end, runs);
    day.iter()
        .filter(|r| r.state == RunState::Failed)
        .min_by_key(|r| r.start_date)
        .or_else(|| day.iter().max_by_key(|r| r.start_date))
        .copied()
}

/// The first day of `row` shows that nothing ran though something was
/// expected. That is a missed day, or the DAG did not exist yet.
pub fn wants_first_run(row: &WeekRow) -> bool {
    !row.paused
        && matches!(
            row.cells.first(),
            Some(
                Cell::Missed
                    | Cell::Counts {
                        total: 0,
                        missing: 1..,
                        ..
                    }
            )
        )
}

/// Some day of `row` shows a run.
pub fn ran(row: &WeekRow) -> bool {
    row.cells.iter().any(|c| {
        matches!(
            c,
            Cell::OnTime(_)
                | Cell::Late(_)
                | Cell::Failed(_)
                | Cell::Running(_)
                | Cell::Counts { total: 1.., .. }
        )
    })
}

/// A span of time, from inclusive to exclusive.
pub type Window = (DateTime<Utc>, DateTime<Utc>);

/// Adds `window` to `covered`, kept sorted, with windows that overlap or touch merged.
pub fn add_covered(covered: &mut Vec<Window>, window: Window) {
    if window.0 >= window.1 {
        return;
    }
    covered.push(window);
    covered.sort_by_key(|w| w.0);
    let mut merged: Vec<Window> = Vec::with_capacity(covered.len());
    for w in covered.drain(..) {
        match merged.last_mut() {
            Some(last) if w.0 <= last.1 => last.1 = last.1.max(w.1),
            _ => merged.push(w),
        }
    }
    *covered = merged;
}

/// Whether `covered`, merged by `add_covered`, holds all of `from..to`.
pub fn covers(covered: &[Window], from: DateTime<Utc>, to: DateTime<Utc>) -> bool {
    covered.iter().any(|&(f, t)| f <= from && to <= t)
}

/// The parts of `window` that `covered`, merged by `add_covered`, does not hold, in order.
pub fn gaps(covered: &[Window], window: Window) -> Vec<Window> {
    let mut out = Vec::new();
    let mut at = window.0;
    for &(f, t) in covered {
        if t <= at {
            continue;
        }
        if f >= window.1 {
            break;
        }
        if f > at {
            out.push((at, f));
        }
        at = at.max(t);
        if at >= window.1 {
            break;
        }
    }
    if at < window.1 {
        out.push((at, window.1));
    }
    out
}

/// How many runs a schedule expects in a span; see `expected_count`.
pub type ExpectedCount<'a> = dyn Fn(&Schedule, DateTime<Utc>, DateTime<Utc>) -> u64 + 'a;

/// What `build_week_rows` reads.
pub struct Inputs<'a> {
    /// Oldest first.
    pub days: &'a [NaiveDate],
    /// The zone the days are cut in and times are shown in.
    pub tz: Tz,
    pub now: DateTime<Utc>,
    pub late_after_minutes: i64,
    /// What the fetched runs cover, merged by `add_covered`. Empty until the first answer.
    pub covered: &'a [Window],
    pub zone: &'a dyn Fn(&str) -> Zone,
    /// The runs of the window per DAG.
    pub runs: &'a HashMap<String, Vec<DagRun>>,
    pub counts: &'a dyn Fn(&str, NaiveDate) -> Option<DayCounts>,
    /// The end of the interval of a DAG's first run, when known. Nothing is
    /// expected before it.
    pub first_run: &'a dyn Fn(&str) -> Option<DateTime<Utc>>,
    /// `expected_count`, or a remembered copy of it.
    pub expected_count: &'a ExpectedCount<'a>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct WeekRow {
    pub dag_id: String,
    pub schedule: String,
    pub paused: bool,
    /// Some day failed or was missed.
    pub red: bool,
    pub frequent: bool,
    pub cells: Vec<Cell>,
    /// The run Enter opens on each cell. Frequent DAGs have none.
    pub run_ids: Vec<Option<String>>,
}

/// Every DAG's row, frequent DAGs first, then by time of day, then the ones
/// with nothing expected. A cron DAG whose zone is not known gets `~`
/// (loading) or `?` (failed) after its schedule and in every cell, unless it
/// runs often (its counts need no zone) or is paused.
pub fn build_week_rows(inp: &Inputs, dags: &[Dag]) -> Vec<WeekRow> {
    let none: Vec<DagRun> = Vec::new();
    let mut keyed: Vec<(OrderKey, WeekRow)> = dags
        .iter()
        .map(|dag| {
            let zone = (inp.zone)(&dag.dag_id);
            let tz = match &zone {
                Zone::Known(name) => Some(name.as_str()),
                _ => None,
            };
            let schedule = schedule_of(dag, tz);
            let frequent = is_frequent_for_week(&schedule);
            let is_cron = matches!(schedule, Schedule::Cron { .. });
            let zone_unknown = tz.is_none() && is_cron && !frequent;
            let runs = inp.runs.get(&dag.dag_id).unwrap_or(&none);
            let first_run = (inp.first_run)(&dag.dag_id);
            let anchor = runs.iter().filter_map(|r| r.data_interval_end).max();
            let judged = !frequent
                && !zone_unknown
                && matches!(schedule, Schedule::Cron { .. } | Schedule::Every(_));
            let (intervals, by_end) = match (judged, inp.days.first(), inp.days.last()) {
                (true, Some(first), Some(last)) => (
                    expected_intervals(
                        &schedule,
                        day_bounds(*first, inp.tz).0,
                        day_bounds(*last, inp.tz).1,
                        anchor,
                    ),
                    answering_runs(runs),
                ),
                _ => (Vec::new(), HashMap::new()),
            };
            let mut cells = Vec::with_capacity(inp.days.len());
            let mut run_ids = Vec::with_capacity(inp.days.len());
            let mut any_expected = false;
            for &day in inp.days {
                let (start, end) = day_bounds(day, inp.tz);
                let covered = covers(inp.covered, start, end);
                let expect_from = first_run.map_or(start, |t| start.max(t));
                let (cell, run) = if first_run.is_some_and(|t| end <= t) {
                    (Cell::NotScheduled, None)
                } else if frequent {
                    let cell = match (inp.counts)(&dag.dag_id, day) {
                        Some(c) => counts_cell(
                            (inp.expected_count)(&schedule, expect_from, end.min(inp.now)),
                            expect_from,
                            end,
                            c,
                            inp.now,
                            dag.is_paused,
                        ),
                        None => Cell::NotLoaded,
                    };
                    (cell, None)
                } else if zone_unknown && !dag.is_paused && zone != Zone::Unmatched {
                    let cell = if zone == Zone::Failed {
                        Cell::ZoneUnknown
                    } else {
                        Cell::ZoneLoading
                    };
                    (cell, None)
                } else if !covered {
                    (Cell::NotLoaded, None)
                } else if zone_unknown
                    || !matches!(schedule, Schedule::Cron { .. } | Schedule::Every(_))
                {
                    (
                        runs_cell(inp.tz, start, end, runs),
                        run_in_day(start, end, runs).map(|r| r.dag_run_id.clone()),
                    )
                } else {
                    let day = pair(ending_in(&intervals, start, end), &by_end);
                    any_expected |= !day.is_empty();
                    let expected = pair(ending_in(&intervals, expect_from, end), &by_end);
                    (
                        classify_pairs(
                            &expected,
                            inp.tz,
                            inp.now,
                            inp.late_after_minutes,
                            dag.is_paused,
                        ),
                        pick_run(&day).map(|r| r.dag_run_id.clone()),
                    )
                };
                cells.push(cell);
                run_ids.push(run);
            }
            if !frequent
                && !any_expected
                && !zone_unknown
                && !dag.is_paused
                && !inp.covered.is_empty()
                && matches!(schedule, Schedule::Cron { .. } | Schedule::Every(_))
                && inp.days.last() == Some(&inp.now.with_timezone(&inp.tz).date_naive())
                && let Some(label) = next_label(&schedule, runs, inp.now, inp.tz)
                && let Some(last) = cells.last_mut()
            {
                *last = Cell::Next(label);
            }
            let red = !dag.is_paused
                && cells.iter().any(|c| {
                    matches!(c, Cell::Failed(_) | Cell::Missed)
                        || matches!(c, Cell::Counts { failed: 1.., .. })
                });
            let key = order_key(dag, &schedule, || {
                order_minute(&schedule, inp.now, inp.tz, anchor)
            });
            let row = WeekRow {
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
                red,
                frequent,
                cells,
                run_ids,
            };
            (key, row)
        })
        .collect();
    keyed.sort_by(|a, b| a.0.cmp(&b.0));
    keyed.into_iter().map(|(_, row)| row).collect()
}

/// The date of the next expected run, like `Dec 1`.
fn next_label(s: &Schedule, runs: &[DagRun], now: DateTime<Utc>, tz: Tz) -> Option<String> {
    let anchor = runs.iter().filter_map(|r| r.data_interval_end).max();
    let next = expected_intervals(s, now, now + Duration::days(400), anchor)
        .into_iter()
        .next()?;
    Some(next.end.with_timezone(&tz).format("%b %-d").to_string())
}

pub const SCHEDULE_WIDTH: usize = 7;
pub const NAME_WIDTH: usize = 32;
const MIN_NAME_WIDTH: usize = 16;
/// Day column widths including the gap, widest first. `276 so far` needs 10 and a gap.
const PITCHES: [usize; 4] = [11, 10, 9, 8];

/// Where the columns go: the name width, the day pitch (the cell and one gap)
/// and the number of days.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Layout {
    pub name: usize,
    pub pitch: usize,
    pub days: usize,
}

/// The layout for a `width`: as many days as fit at the widest pitch beside a
/// full name, from `MIN_DAYS` to `MAX_DAYS`. When `MIN_DAYS` do not fit, see
/// `layout_for`.
pub fn layout(width: u16) -> Layout {
    let room = usize::from(width).saturating_sub(1 + 1 + SCHEDULE_WIDTH + 1);
    let widest = PITCHES[0];
    if room >= NAME_WIDTH + widest * MIN_DAYS {
        let days = ((room - NAME_WIDTH) / widest).clamp(MIN_DAYS, MAX_DAYS);
        return Layout {
            name: NAME_WIDTH,
            pitch: widest,
            days,
        };
    }
    let (name, pitch) = layout_for(width, MIN_DAYS);
    Layout {
        name,
        pitch,
        days: MIN_DAYS,
    }
}

/// Name width and pitch for `days` columns in a `width`. The day columns
/// narrow before the name drops below its minimum.
pub fn layout_for(width: u16, days: usize) -> (usize, usize) {
    let room = usize::from(width).saturating_sub(1 + 1 + SCHEDULE_WIDTH + 1);
    let name_for = |pitch: usize| room.saturating_sub(pitch * days);
    let pitch = PITCHES
        .into_iter()
        .find(|p| name_for(*p) >= MIN_NAME_WIDTH)
        .unwrap_or(PITCHES[PITCHES.len() - 1]);
    (name_for(pitch).clamp(4, NAME_WIDTH), pitch)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::airflow::types::ScheduleInterval;
    use chrono::TimeZone;

    #[test]
    fn covered_windows_merge_and_leave_gaps() {
        let w = |a: u32, b: u32| (utc(a, 0, 0), utc(b, 0, 0));
        let mut covered = Vec::new();
        add_covered(&mut covered, w(24, 26));
        add_covered(&mut covered, w(22, 23));
        assert_eq!(covered, [w(22, 23), w(24, 26)]);
        add_covered(&mut covered, w(23, 24));
        assert_eq!(covered, [w(22, 26)], "touching windows join");
        add_covered(&mut covered, w(25, 28));
        assert_eq!(covered, [w(22, 28)], "overlapping windows join");
        assert!(covers(&covered, utc(23, 0, 0), utc(27, 0, 0)));
        assert!(!covers(&covered, utc(21, 0, 0), utc(23, 0, 0)));
        assert!(!covers(&[], utc(23, 0, 0), utc(24, 0, 0)));
        assert_eq!(gaps(&covered, w(20, 30)), [w(20, 22), w(28, 30)]);
        assert!(gaps(&covered, w(23, 27)).is_empty());
        assert_eq!(gaps(&[w(22, 23), w(24, 26)], w(22, 26)), [w(23, 24)]);
    }

    fn utc(d: u32, h: u32, m: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 11, d, h, m, 0).unwrap()
    }

    fn cron(expr: &str) -> Schedule {
        parse(Some(&ScheduleInterval::Cron(expr.into())))
    }

    fn parse(s: Option<&ScheduleInterval>) -> Schedule {
        crate::logic::schedule::parse_schedule(s, None, None)
    }

    /// A scheduled run for the interval ending at `end` that started at `start`.
    fn run(end: DateTime<Utc>, start: DateTime<Utc>, state: &str) -> DagRun {
        serde_json::from_value(serde_json::json!({
            "dag_id": "d", "dag_run_id": format!("r-{end}"), "run_type": "scheduled",
            "state": state, "start_date": start, "data_interval_end": end,
        }))
        .unwrap()
    }

    /// Wednesday the 25th, judged at `now`.
    fn day25(s: &Schedule, runs: &[DagRun], now: DateTime<Utc>, paused: bool) -> Cell {
        classify_day(
            s,
            Tz::UTC,
            utc(25, 0, 0),
            utc(26, 0, 0),
            runs,
            now,
            10,
            paused,
        )
    }

    #[test]
    fn on_time_late_failed_missed() {
        let s = cron("0 6 * * *");
        let now = utc(28, 9, 0);
        let on = |state, start| day25(&s, &[run(utc(25, 6, 0), start, state)], now, false);
        assert_eq!(on("success", utc(25, 6, 0)), Cell::OnTime("06:00".into()));
        assert_eq!(on("success", utc(25, 6, 10)), Cell::OnTime("06:10".into()));
        assert_eq!(on("success", utc(25, 6, 11)), Cell::Late("06:11".into()));
        assert_eq!(on("failed", utc(25, 6, 0)), Cell::Failed("06:00".into()));
        assert_eq!(on("running", utc(25, 6, 1)), Cell::Running("06:01".into()));
        assert_eq!(day25(&s, &[], now, false), Cell::Missed);
    }

    #[test]
    fn times_are_shown_in_the_display_zone() {
        let s = cron("0 6 * * *");
        let tz: Tz = "Europe/Paris".parse().unwrap();
        let r = run(utc(25, 6, 0), utc(25, 6, 0), "success");
        let cell = classify_day(
            &s,
            tz,
            utc(24, 23, 0),
            utc(25, 23, 0),
            &[r],
            utc(28, 9, 0),
            10,
            false,
        );
        assert_eq!(cell, Cell::OnTime("07:00".into()));
    }

    #[test]
    fn later_today_and_not_scheduled() {
        let s = cron("0 6 * * *");
        // 05:00 on the day: the 06:00 run has not come due yet
        let later = |t: &str| Cell::LaterToday(t.into());
        assert_eq!(day25(&s, &[], utc(25, 5, 0), false), later("06:00"));
        // Just after 06:00 the run may still be starting
        assert_eq!(day25(&s, &[], utc(25, 6, 5), false), later("06:00"));
        assert_eq!(day25(&s, &[], utc(25, 6, 11), false), Cell::Missed);
        let weekly = cron("0 6 * * 1");
        assert_eq!(
            day25(&weekly, &[], utc(28, 9, 0), false),
            Cell::NotScheduled
        );
        assert_eq!(
            day25(&Schedule::Manual, &[], utc(28, 9, 0), false),
            Cell::NotScheduled
        );
    }

    #[test]
    fn paused_dag_is_never_missed() {
        let s = cron("0 6 * * *");
        assert_eq!(day25(&s, &[], utc(28, 9, 0), true), Cell::NotScheduled);
        assert_eq!(day25(&s, &[], utc(25, 5, 0), true), Cell::NotScheduled);
        let r = run(utc(25, 6, 0), utc(25, 6, 0), "success");
        assert_eq!(
            day25(&s, &[r], utc(28, 9, 0), true),
            Cell::OnTime("06:00".into())
        );
    }

    #[test]
    fn paused_dag_name_is_never_red_in_week() {
        let dag = |paused: bool| -> Dag {
            serde_json::from_value(serde_json::json!({
                "dag_id": "d", "is_paused": paused, "fileloc": "/x.py", "file_token": "t",
                "schedule_interval": {"__type": "CronExpression", "value": "0 6 * * *"},
            }))
            .unwrap()
        };
        let days: Vec<NaiveDate> = (0..7)
            .map(|i| NaiveDate::from_ymd_opt(2026, 11, 22 + i).unwrap())
            .collect();
        let runs = HashMap::from([(
            "d".to_string(),
            vec![run(utc(25, 6, 0), utc(25, 6, 0), "failed")],
        )]);
        let zone = |_: &str| Zone::Known("UTC".to_string());
        let counts = |_: &str, _: NaiveDate| None;
        let inp = Inputs {
            days: &days,
            tz: Tz::UTC,
            now: utc(28, 9, 0),
            late_after_minutes: 10,
            covered: &[(utc(22, 0, 0), utc(28, 9, 0))],
            zone: &zone,
            runs: &runs,
            counts: &counts,
            first_run: &|_| None,
            expected_count: &expected_count,
        };
        assert!(build_week_rows(&inp, &[dag(false)])[0].red);
        let rows = build_week_rows(&inp, &[dag(true)]);
        assert!(rows[0].paused && !rows[0].red);
    }

    #[test]
    fn a_dag_no_zone_fits_shows_its_runs_and_expects_nothing() {
        let dag: Dag = serde_json::from_value(serde_json::json!({
            "dag_id": "d", "is_paused": false, "fileloc": "/x.py", "file_token": "t",
            "schedule_interval": {"__type": "CronExpression", "value": "0 6 * * *"},
        }))
        .unwrap();
        let days: Vec<NaiveDate> = (0..7)
            .map(|i| NaiveDate::from_ymd_opt(2026, 11, 22 + i).unwrap())
            .collect();
        let runs = HashMap::from([(
            "d".to_string(),
            vec![run(utc(25, 6, 0), utc(25, 6, 0), "failed")],
        )]);
        let zone = |_: &str| Zone::Unmatched;
        let counts = |_: &str, _: NaiveDate| None;
        let inp = Inputs {
            days: &days,
            tz: Tz::UTC,
            now: utc(28, 9, 0),
            late_after_minutes: 10,
            covered: &[(utc(22, 0, 0), utc(28, 9, 0))],
            zone: &zone,
            runs: &runs,
            counts: &counts,
            first_run: &|_| None,
            expected_count: &expected_count,
        };
        let row = &build_week_rows(&inp, &[dag])[0];
        assert_eq!(row.schedule, "06:00?");
        assert_eq!(row.cells[3], Cell::Failed("06:00".into()));
        assert!(row.red);
        assert!(
            row.cells
                .iter()
                .all(|c| !matches!(c, Cell::Missed | Cell::ZoneUnknown)),
            "{:?}",
            row.cells
        );
    }

    #[test]
    fn worst_state_wins_for_several_intervals() {
        let s = cron("0 6,18 * * *");
        let now = utc(28, 9, 0);
        let a = |state, start| run(utc(25, 6, 0), start, state);
        let b = |state, start| run(utc(25, 18, 0), start, state);
        let day = |runs: &[DagRun]| day25(&s, runs, now, false);
        // The time is the first run's
        assert_eq!(
            day(&[a("success", utc(25, 6, 0)), b("failed", utc(25, 18, 30))]),
            Cell::Failed("06:00".into())
        );
        assert_eq!(
            day(&[a("failed", utc(25, 6, 0)), b("success", utc(25, 18, 0))]),
            Cell::Failed("06:00".into())
        );
        assert_eq!(
            day(&[a("success", utc(25, 6, 30)), b("success", utc(25, 18, 0))]),
            Cell::Late("06:30".into())
        );
        // A missed interval beats a late one
        assert_eq!(day(&[a("success", utc(25, 6, 30))]), Cell::Missed);
        assert_eq!(
            day(&[a("success", utc(25, 6, 0)), b("success", utc(25, 18, 0))]),
            Cell::OnTime("06:00".into())
        );
    }

    fn queued(end: DateTime<Utc>) -> DagRun {
        let mut r = run(end, end, "queued");
        r.start_date = None;
        r
    }

    #[test]
    fn a_queued_run_with_no_start_is_a_run_and_never_missed() {
        let s = cron("0 6 * * *");
        let q = [queued(utc(25, 6, 0))];
        assert_eq!(
            day25(&s, &q, utc(25, 6, 20), false),
            Cell::Late("06:00".into())
        );
        assert_eq!(
            day25(&s, &q, utc(25, 6, 10), false),
            Cell::LaterToday("06:00".into())
        );
        assert_eq!(
            day25(&s, &q, utc(28, 9, 0), false),
            Cell::Late("06:00".into())
        );
    }

    #[test]
    fn a_manual_run_does_not_stand_in_for_a_scheduled_one() {
        let s = cron("0 6 * * *");
        let mut r = run(utc(25, 6, 0), utc(25, 6, 0), "success");
        r.run_type = "manual".into();
        assert_eq!(day25(&s, &[r], utc(28, 9, 0), false), Cell::Missed);
    }

    fn hourly() -> Schedule {
        cron("0 * * * *")
    }

    fn counts(total: u64, failed: u64) -> DayCounts {
        DayCounts { total, failed }
    }

    fn counts_on(day: u32, c: DayCounts, now: DateTime<Utc>, paused: bool) -> Cell {
        let (from, to) = (utc(day, 0, 0), utc(day + 1, 0, 0));
        counts_cell(
            expected_count(&hourly(), from, to.min(now)),
            from,
            to,
            c,
            now,
            paused,
        )
    }

    #[test]
    fn frequent_counts_and_missing() {
        let now = utc(28, 9, 0);
        let cell = counts_on(25, counts(21, 0), now, false);
        assert_eq!(
            cell,
            Cell::Counts {
                total: 21,
                failed: 0,
                missing: 3,
                so_far: false
            }
        );
        assert_eq!(cell_text(&cell), "21 ○3");
        let full = counts_on(25, counts(24, 0), now, false);
        assert_eq!(cell_text(&full), "24 ✓");
        // More runs than expected is not "missing"
        let extra = counts_on(25, counts(26, 0), now, false);
        assert_eq!(cell_text(&extra), "26 ✓");
        let failed = counts_on(25, counts(24, 2), now, false);
        assert_eq!(cell_text(&failed), "24 ✗2");
        // Failures show before missing runs
        let both = counts_on(25, counts(21, 2), now, false);
        assert_eq!(cell_text(&both), "21 ✗2");
    }

    #[test]
    fn paused_frequent_dag_misses_nothing_and_shows_nothing_when_empty() {
        let now = utc(28, 9, 0);
        assert_eq!(counts_on(25, counts(0, 0), now, true), Cell::NotScheduled);
        let some = counts_on(25, counts(10, 0), now, true);
        assert_eq!(cell_text(&some), "10 ✓");
    }

    #[test]
    fn frequent_today_is_so_far() {
        let now = utc(28, 9, 10);
        let cell = counts_on(28, counts(9, 0), now, false);
        assert_eq!(cell_text(&cell), "9 so far");
        assert!(matches!(cell, Cell::Counts { so_far: true, .. }));
        // A failure today still shows
        assert_eq!(cell_text(&counts_on(28, counts(9, 1), now, false)), "9 ✗1");
        // Only intervals that have ended can be missing
        let Cell::Counts { missing, .. } = counts_on(28, counts(7, 0), now, false) else {
            panic!()
        };
        assert_eq!(missing, 3);
    }

    #[test]
    fn a_fixed_step_schedule_expects_one_run_per_step() {
        let every = Schedule::Every(Duration::minutes(30));
        let cell = counts_cell(
            expected_count(&every, utc(25, 0, 0), utc(26, 0, 0)),
            utc(25, 0, 0),
            utc(26, 0, 0),
            counts(40, 0),
            utc(28, 9, 0),
            false,
        );
        assert_eq!(cell_text(&cell), "40 ○8");
    }

    #[test]
    fn layout_narrows_the_days_before_the_name() {
        let pair = |w: u16| {
            let l = layout(w);
            (l.name, l.pitch)
        };
        assert_eq!(pair(140), (32, 11));
        assert_eq!(pair(120), (32, 11));
        assert_eq!(pair(100), (20, 10));
        assert_eq!(pair(80), (14, 8));
        assert_eq!(pair(30), (4, 8));
        for w in [30u16, 80, 90, 100, 110, 120] {
            assert_eq!(layout(w).days, MIN_DAYS, "{w}");
        }
    }

    #[test]
    fn a_wide_screen_fits_more_days_up_to_four_weeks() {
        assert_eq!(
            layout(120),
            Layout {
                name: 32,
                pitch: 11,
                days: 7
            }
        );
        assert_eq!(layout(140).days, 8);
        assert_eq!(layout(300).days, 23);
        assert_eq!(
            layout(400),
            Layout {
                name: 32,
                pitch: 11,
                days: 28
            }
        );
    }

    #[test]
    fn the_columns_always_fit_the_width() {
        for w in [80u16, 90, 100, 110, 120, 130, 140, 200, 300, 330, 400] {
            let l = layout(w);
            assert!(
                1 + l.name + 1 + SCHEDULE_WIDTH + 1 + l.pitch * l.days <= usize::from(w) + 1,
                "{w}: {l:?}"
            );
        }
    }

    #[test]
    fn cell_texts_match_mockup() {
        let text = |c: Cell| cell_text(&c);
        assert_eq!(text(Cell::OnTime("06:00".into())), "06:00 ✓");
        assert_eq!(text(Cell::Late("04:52".into())), "04:52 ◷");
        assert_eq!(text(Cell::Failed("06:00".into())), "06:00 ✗");
        assert_eq!(text(Cell::Running("06:00".into())), "06:00 ●");
        assert_eq!(text(Cell::Missed), "missed");
        assert_eq!(text(Cell::LaterToday("10:00".into())), "10:00 ░");
        assert_eq!(text(Cell::NotScheduled), "·");
        assert_eq!(text(Cell::Next("Dec 1".into())), "next Dec 1");
        assert_eq!(text(Cell::NotLoaded), "…");
        assert_eq!(text(Cell::ZoneLoading), "~");
        assert_eq!(text(Cell::ZoneUnknown), "?");
        let counts = |total, failed, missing, so_far| Cell::Counts {
            total,
            failed,
            missing,
            so_far,
        };
        assert_eq!(text(counts(720, 0, 0, false)), "720 ✓");
        assert_eq!(text(counts(718, 2, 0, false)), "718 ✗2");
        assert_eq!(text(counts(21, 0, 3, false)), "21 ○3");
        assert_eq!(text(counts(276, 0, 0, true)), "276 so far");
    }

    fn scheduled(id: &str, expr: &str) -> Dag {
        serde_json::from_value(serde_json::json!({
            "dag_id": id, "is_paused": false, "fileloc": "/x.py", "file_token": "t",
            "schedule_interval": {"__type": "CronExpression", "value": expr},
        }))
        .unwrap()
    }

    /// The week of the 22nd to the 28th at 09:00 on the 28th. `daily` (06:00)
    /// first ran on the 26th, `often` (every 20 minutes) at 10:00 that day.
    fn new_dags_week(first_run: &dyn Fn(&str) -> Option<DateTime<Utc>>) -> Vec<WeekRow> {
        let days: Vec<NaiveDate> = (0..7)
            .map(|i| NaiveDate::from_ymd_opt(2026, 11, 22 + i).unwrap())
            .collect();
        let runs = HashMap::from([(
            "daily".to_string(),
            (26..=28)
                .map(|d| run(utc(d, 6, 0), utc(d, 6, 0), "success"))
                .collect(),
        )]);
        let counts = |id: &str, day: NaiveDate| -> Option<DayCounts> {
            use chrono::Datelike;
            let total = match day.day() {
                22..=25 => 0,
                26 => 42,
                27 => 72,
                _ => 27,
            };
            (id == "often").then_some(DayCounts { total, failed: 0 })
        };
        let zone = |_: &str| Zone::Known("UTC".to_string());
        let inp = Inputs {
            days: &days,
            tz: Tz::UTC,
            now: utc(28, 9, 0),
            late_after_minutes: 10,
            covered: &[(utc(22, 0, 0), utc(28, 9, 0))],
            zone: &zone,
            runs: &runs,
            counts: &counts,
            first_run,
            expected_count: &expected_count,
        };
        build_week_rows(
            &inp,
            &[
                scheduled("daily", "0 6 * * *"),
                scheduled("often", "*/20 * * * *"),
            ],
        )
    }

    #[test]
    fn days_before_the_first_run_expect_nothing() {
        let first_run = |id: &str| match id {
            "daily" => Some(utc(26, 6, 0)),
            "often" => Some(utc(26, 10, 0)),
            _ => None,
        };
        let rows = new_dags_week(&first_run);
        for row in &rows {
            assert_eq!(row.cells[..4], vec![Cell::NotScheduled; 4], "{row:?}");
            assert!(!row.red, "{row:?}");
        }
        // The first day expects only what came after the first run
        assert_eq!(rows[0].dag_id, "often");
        assert_eq!(
            rows[0].cells[4],
            Cell::Counts {
                total: 42,
                failed: 0,
                missing: 0,
                so_far: false
            }
        );
        assert_eq!(rows[1].cells[4], Cell::OnTime("06:00".into()));
    }

    #[test]
    fn without_a_first_run_the_days_before_count_as_missing() {
        let rows = new_dags_week(&|_| None);
        assert_eq!(
            rows[0].cells[0],
            Cell::Counts {
                total: 0,
                failed: 0,
                missing: 72,
                so_far: false
            }
        );
        assert_eq!(rows[1].cells[0], Cell::Missed);
        assert!(rows[1].red);
        assert!(rows.iter().all(wants_first_run));
    }

    #[test]
    fn only_a_first_day_with_nothing_run_wants_the_first_run() {
        let row = |first: Cell, paused: bool| WeekRow {
            dag_id: "d".into(),
            schedule: String::new(),
            paused,
            red: false,
            frequent: false,
            cells: vec![first],
            run_ids: vec![None],
        };
        let counts = |total, missing| Cell::Counts {
            total,
            failed: 0,
            missing,
            so_far: false,
        };
        assert!(wants_first_run(&row(Cell::Missed, false)));
        assert!(wants_first_run(&row(counts(0, 72), false)));
        assert!(!wants_first_run(&row(counts(70, 2), false)));
        assert!(!wants_first_run(&row(Cell::OnTime("06:00".into()), false)));
        assert!(!wants_first_run(&row(Cell::NotScheduled, false)));
        assert!(!wants_first_run(&row(Cell::NotLoaded, false)));
        assert!(!wants_first_run(&row(Cell::Missed, true)));
    }
}
