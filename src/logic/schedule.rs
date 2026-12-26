use crate::logic::zone::Tz;
use croner::parser::{CronParser, Seconds};
use croner::{Cron, Direction};
use jiff::{SignedDuration, Timestamp};

use crate::airflow::types::{Dag, DagDetails, DagRun, RunState, ScheduleInterval};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Schedule {
    Cron {
        expr: String,
        tz: Tz,
    },
    Every(SignedDuration),
    /// No schedule, an unsupported one, or a cron string that doesn't parse.
    Manual,
    Data,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Interval {
    pub start: Timestamp,
    pub end: Timestamp,
}

/// `tz` is the DAG's IANA timezone name; an unknown or missing one means UTC.
pub fn parse_schedule(
    s: Option<&ScheduleInterval>,
    timetable: Option<&str>,
    tz: Option<&str>,
) -> Schedule {
    if timetable.is_some_and(|t| t.contains("Dataset")) {
        return Schedule::Data;
    }
    match s {
        Some(ScheduleInterval::Cron(expr)) => {
            if parse_cron(expr).is_none() {
                return Schedule::Manual;
            }
            let tz = tz.and_then(parse_zone).unwrap_or(Tz::UTC);
            Schedule::Cron {
                expr: expr.clone(),
                tz,
            }
        }
        Some(ScheduleInterval::Delta {
            days,
            seconds,
            microseconds,
        }) => {
            let total = days
                .checked_mul(86_400)
                .and_then(|d| d.checked_add(*seconds))
                .map(SignedDuration::from_secs)
                .and_then(|d| d.checked_add(SignedDuration::from_micros(*microseconds)));
            match total {
                Some(d) if d > SignedDuration::ZERO => Schedule::Every(d),
                _ => Schedule::Manual,
            }
        }
        Some(ScheduleInterval::Relative(_)) | None => Schedule::Manual,
    }
}

/// Five fields only. Day-of-month and day-of-week are OR-ed, as in Airflow.
fn parse_cron(expr: &str) -> Option<Cron> {
    CronParser::builder()
        .seconds(Seconds::Disallowed)
        .build()
        .parse(expr)
        .ok()
}

/// Intervals whose end is in `[from, to)`, oldest first.
///
/// Croner searches move in real time, so fire times never repeat or go
/// backwards across a DST change: a fixed-time job in a spring-forward gap
/// fires at the first valid time after the gap, and one in a fall-back
/// overlap fires once. A wildcard or step job fires on every matching time,
/// including both passes of the repeated hour.
pub fn expected_intervals(
    s: &Schedule,
    from: Timestamp,
    to: Timestamp,
    anchor: Option<Timestamp>,
) -> Vec<Interval> {
    first_intervals(s, from, to, anchor, usize::MAX)
}

/// The first `limit` of `expected_intervals`, without working out the rest.
fn first_intervals(
    s: &Schedule,
    from: Timestamp,
    to: Timestamp,
    anchor: Option<Timestamp>,
    limit: usize,
) -> Vec<Interval> {
    match s {
        Schedule::Cron { expr, tz } => cron_intervals(expr, *tz, from, to, limit),
        Schedule::Every(step) => every_intervals(*step, from, to, anchor, limit),
        Schedule::Manual | Schedule::Data => Vec::new(),
    }
}

fn cron_intervals(
    expr: &str,
    tz: Tz,
    from: Timestamp,
    to: Timestamp,
    limit: usize,
) -> Vec<Interval> {
    let Some(cron) = parse_cron(expr) else {
        return Vec::new();
    };
    let local_from = tz.at(from);
    let mut prev = cron
        .iter_before(local_from.clone())
        .next()
        .map(|t| t.timestamp());
    let mut out = Vec::new();
    for fire in cron.iter_from(local_from, Direction::Forward) {
        let end = fire.timestamp();
        if end >= to || out.len() >= limit {
            break;
        }
        if end < from || prev.is_some_and(|p| end <= p) {
            continue;
        }
        out.push(Interval {
            start: prev.unwrap_or(end),
            end,
        });
        prev = Some(end);
    }
    out
}

/// Tried after the reported and display zones and before every other zone, so a
/// fit gets the name people use rather than an alias that sorts first. Of two
/// zones that fit the same times, the one listed first wins.
const COMMON_ZONES: &[&str] = &[
    "UTC",
    "America/New_York",
    "America/Chicago",
    "America/Denver",
    "America/Los_Angeles",
    "America/Phoenix",
    "America/Anchorage",
    "Pacific/Honolulu",
    "America/Halifax",
    "America/Mexico_City",
    "America/Sao_Paulo",
    "Europe/London",
    "Europe/Paris",
    "Europe/Helsinki",
    "Europe/Moscow",
    "Africa/Johannesburg",
    "Asia/Dubai",
    "Asia/Kolkata",
    "Asia/Shanghai",
    "Asia/Tokyo",
    "Australia/Sydney",
    "Pacific/Auckland",
];

/// The full search covers these. It skips aliases such as `Etc/GMT+5` or `Cuba`,
/// and Antarctic stations, which sort before the cities that share their clock.
const REGIONS: &[&str] = &[
    "Africa/",
    "America/",
    "Asia/",
    "Atlantic/",
    "Australia/",
    "Europe/",
    "Indian/",
    "Pacific/",
];

/// An IANA name, also in pendulum's `Timezone('…')` form.
pub fn parse_zone(name: &str) -> Option<Tz> {
    name.strip_prefix("Timezone('")
        .and_then(|n| n.strip_suffix("')"))
        .unwrap_or(name)
        .parse()
        .ok()
}

/// The zone `expr` fires in, by Airflow's clock rules. `end`, the end of the
/// DAG's next data interval, must be a fire time there. Of the zones that fit,
/// the one that also fits the most of `extra` wins, then the earliest
/// candidate: `reported`, `display`, `COMMON_ZONES`, then every zone in
/// `REGIONS`. A reported zone other than UTC, or a UTC alias, that fits `end` wins outright:
/// Airflow 2.10 reports a zone set only through `start_date` as its default,
/// UTC. With no `end`, `reported`, or UTC. `None` when no zone fits.
pub fn running_zone(
    expr: &str,
    reported: Option<&str>,
    display: Tz,
    end: Option<Timestamp>,
    extra: &[Timestamp],
) -> Option<Tz> {
    let reported = reported.and_then(parse_zone);
    let Some(end) = end else {
        return Some(reported.unwrap_or(Tz::UTC));
    };
    let cron = parse_cron(expr)?;
    if let Some(tz) = reported.filter(|tz| !is_utc(*tz, end) && airflow_fires_at(&cron, *tz, end)) {
        return Some(tz);
    }
    let everywhere = Tz::all().filter(|tz| REGIONS.iter().any(|r| tz.name().starts_with(r)));
    let candidates = reported
        .into_iter()
        .chain([display])
        .chain(COMMON_ZONES.iter().filter_map(|name| name.parse().ok()))
        .chain(everywhere)
        .filter(|tz| airflow_fires_at(&cron, *tz, end));
    let mut best: Option<(Tz, usize)> = None;
    for tz in candidates {
        let score = extra
            .iter()
            .filter(|at| airflow_fires_at(&cron, tz, **at))
            .count();
        if score == extra.len() {
            return Some(tz);
        }
        if best.is_none_or(|(_, top)| score > top) {
            best = Some((tz, score));
        }
    }
    best.map(|(tz, _)| tz)
}

/// No offset at `at` or half a year before: UTC under any name.
fn is_utc(tz: Tz, at: Timestamp) -> bool {
    [at, at - SignedDuration::from_hours(24 * 182)]
        .iter()
        .all(|t| tz.offset(*t) == 0)
}

/// The zone `d` fires in (see `running_zone`), with its next interval's start
/// and its scheduled `runs` to break ties. A DAG that isn't cron keeps its
/// reported zone, or UTC. `None` when no zone fits.
pub fn dag_zone(d: &DagDetails, display: Tz, runs: &[&DagRun]) -> Option<String> {
    let reported = d.timezone.as_deref();
    let dag = &d.dag;
    match parse_schedule(
        dag.schedule_interval.as_ref(),
        dag.timetable_description.as_deref(),
        reported,
    ) {
        Schedule::Cron { expr, .. } => {
            let scheduled = runs
                .iter()
                .filter(|r| r.run_type == "scheduled")
                .flat_map(|r| [r.data_interval_start, r.data_interval_end]);
            let extra: Vec<Timestamp> = [dag.next_dagrun_data_interval_start]
                .into_iter()
                .chain(scheduled)
                .flatten()
                .collect();
            running_zone(
                &expr,
                reported,
                display,
                dag.next_dagrun_data_interval_end,
                &extra,
            )
            .map(|tz| tz.name().to_string())
        }
        _ => Some(reported.unwrap_or("UTC").to_string()),
    }
}

/// `at` is a fire time of `cron` in `tz` as Airflow places it: the wall clock
/// matches, on either pass of a repeated hour, or a wall-clock time in a
/// spring-forward gap matches and Airflow moved it forward by the gap.
fn airflow_fires_at(cron: &Cron, tz: Tz, at: Timestamp) -> bool {
    let local = tz.at(at).datetime();
    if cron.is_time_matching(&local).unwrap_or(false) {
        return true;
    }
    let gap = tz.offset(at) - tz.offset(at - SignedDuration::from_hours(24));
    if gap <= 0 {
        return false;
    }
    let moved_from = local - SignedDuration::from_secs(i64::from(gap));
    tz.earliest(moved_from).is_none() && cron.is_time_matching(&moved_from).unwrap_or(false)
}

fn every_intervals(
    step: SignedDuration,
    from: Timestamp,
    to: Timestamp,
    anchor: Option<Timestamp>,
    limit: usize,
) -> Vec<Interval> {
    let (Some(anchor), Some(step_ms)) = (anchor, step.as_millis().checked_abs()) else {
        return Vec::new();
    };
    if step_ms == 0 {
        return Vec::new();
    }
    let offset_ms = (from - anchor).as_millis();
    let mut k = offset_ms.div_euclid(step_ms);
    if offset_ms.rem_euclid(step_ms) != 0 {
        k += 1;
    }
    let mut out = Vec::new();
    while let Some(end) = step
        .checked_mul(i32::try_from(k).unwrap_or(i32::MAX))
        .and_then(|d| anchor.checked_add(d).ok())
    {
        if end >= to || out.len() >= limit {
            break;
        }
        out.push(Interval {
            start: end.checked_sub(step).unwrap_or(Timestamp::MIN),
            end,
        });
        k += 1;
    }
    out
}

/// 2026-01-05 00:00 UTC, a Monday.
const PROBE: Timestamp = Timestamp::constant(1_767_571_200, 0);

/// Cron: the smallest gap among the first three fire times after a fixed
/// date, so the answer doesn't depend on when the app runs.
pub fn interval_minutes(s: &Schedule) -> Option<i64> {
    match s {
        Schedule::Every(d) => Some(d.as_mins()),
        Schedule::Cron { expr, tz } => {
            let cron = parse_cron(expr)?;
            let probe = tz.at(PROBE);
            let fires: Vec<_> = cron
                .iter_after(probe)
                .take(3)
                .map(|t| t.timestamp())
                .collect();
            fires.windows(2).map(|w| (w[1] - w[0]).as_mins()).min()
        }
        Schedule::Manual | Schedule::Data => None,
    }
}

/// True when runs are closer together than one grid cell.
pub fn is_band(s: &Schedule, cell_minutes: i64) -> bool {
    interval_minutes(s).is_some_and(|m| m < cell_minutes)
}

pub fn is_frequent_for_week(s: &Schedule) -> bool {
    interval_minutes(s).is_some_and(|m| m <= 60)
}

/// The time of day, in `tz`, a DAG sorts by on Today and Week: the earliest
/// at which one of its intervals ends in the week from `now`, or that of its
/// next interval when none ends that soon. It doesn't depend on the window on
/// screen, so both views sort alike. `anchor` is the end of the latest known
/// interval; a fixed-interval schedule has no times without one.
pub fn order_minute(
    schedule: &Schedule,
    now: Timestamp,
    tz: Tz,
    anchor: Option<Timestamp>,
) -> Option<i64> {
    let minute = |i: &Interval| {
        let end = tz.at(i.end);
        i64::from(end.hour()) * 60 + i64::from(end.minute())
    };
    // A schedule with more fires than this in a week is frequent and never asked
    const WEEK_LIMIT: usize = 7 * 24 * 4;
    first_intervals(
        schedule,
        now,
        now + SignedDuration::from_hours(24 * 7),
        anchor,
        WEEK_LIMIT,
    )
    .iter()
    .map(minute)
    .min()
    .or_else(|| {
        first_intervals(
            schedule,
            now,
            now + SignedDuration::from_hours(24 * 400),
            anchor,
            1,
        )
        .first()
        .map(minute)
    })
}

/// Group, sort value, then DAG id.
pub type OrderKey = (u8, i64, String);

/// Where a DAG sits on the Today and Week screens: frequent DAGs first (by
/// interval), then unpaused scheduled DAGs by `order_minute`, then the rest by
/// name. `first_minute` is called only for an unpaused DAG that is not
/// frequent, since it can cost a search through a week of fire times.
pub fn order_key(
    dag: &Dag,
    schedule: &Schedule,
    first_minute: impl FnOnce() -> Option<i64>,
) -> OrderKey {
    let (group, value) = if is_frequent_for_week(schedule) {
        (0, interval_minutes(schedule).unwrap_or(0))
    } else if !dag.is_paused
        && let Some(minute) = first_minute()
    {
        (1, minute)
    } else {
        (2, 0)
    };
    (group, value, dag.dag_id.clone())
}

/// Median run time in seconds over the 10 most recent successful runs that
/// have both a start and an end.
pub fn median_duration(runs: &[DagRun]) -> Option<f64> {
    let mut done: Vec<(Timestamp, f64)> = runs
        .iter()
        .filter(|r| r.state == RunState::Success)
        .filter_map(|r| {
            let (start, end) = (r.start_date?, r.end_date?);
            Some((start, (end - start).as_millis() as f64 / 1000.0))
        })
        .collect();
    done.sort_by_key(|a| std::cmp::Reverse(a.0));
    done.truncate(10);
    let mut secs: Vec<f64> = done.into_iter().map(|(_, d)| d).collect();
    if secs.is_empty() {
        return None;
    }
    secs.sort_by(f64::total_cmp);
    let mid = secs.len() / 2;
    Some(if secs.len() % 2 == 1 {
        secs[mid]
    } else {
        (secs[mid - 1] + secs[mid]) / 2.0
    })
}

/// Scheduled runs only: manual and other runs have no expected start.
pub fn is_late(run: &DagRun, late_after_minutes: i64) -> bool {
    if run.run_type != "scheduled" {
        return false;
    }
    match (run.start_date, run.data_interval_end) {
        (Some(start), Some(end)) => start - end > SignedDuration::from_mins(late_after_minutes),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logic::zone::instant;

    fn utc(y: i32, mo: u32, d: u32, h: u32, mi: u32) -> Timestamp {
        instant(y, mo, d, h, mi, 0)
    }

    fn cron(expr: &str, tz: &str) -> Schedule {
        parse_schedule(Some(&ScheduleInterval::Cron(expr.into())), None, Some(tz))
    }

    fn ends(v: &[Interval]) -> Vec<Timestamp> {
        v.iter().map(|i| i.end).collect()
    }

    #[test]
    fn daily_cron_interval_ends_at_fire_time() {
        let s = cron("0 6 * * *", "UTC");
        let v = expected_intervals(&s, utc(2026, 1, 5, 0, 0), utc(2026, 1, 6, 0, 0), None);
        assert_eq!(
            v,
            vec![Interval {
                start: utc(2026, 1, 4, 6, 0),
                end: utc(2026, 1, 5, 6, 0)
            }]
        );
    }

    #[test]
    fn range_is_half_open_on_the_end() {
        let s = cron("0 6 * * *", "UTC");
        let from = utc(2026, 1, 5, 6, 0);
        assert_eq!(
            expected_intervals(&s, from, utc(2026, 1, 5, 7, 0), None).len(),
            1
        );
        assert!(
            expected_intervals(&s, utc(2026, 1, 5, 6, 1), utc(2026, 1, 6, 6, 0), None).is_empty()
        );
    }

    #[test]
    fn every_2_minutes_yields_720_per_day() {
        let s = cron("*/2 * * * *", "UTC");
        let v = expected_intervals(&s, utc(2026, 1, 5, 0, 0), utc(2026, 1, 6, 0, 0), None);
        assert_eq!(v.len(), 720);
        assert!(
            v.iter()
                .all(|i| i.end - i.start == SignedDuration::from_mins(2))
        );
    }

    #[test]
    fn a_week_of_every_2_minutes_is_fast() {
        let s = cron("*/2 * * * *", "UTC");
        let t = std::time::Instant::now();
        let v = expected_intervals(&s, utc(2026, 1, 5, 0, 0), utc(2026, 1, 12, 0, 0), None);
        assert_eq!(v.len(), 5040);
        assert!(t.elapsed() < std::time::Duration::from_secs(2));
    }

    #[test]
    fn hourly_at_5_past() {
        let s = cron("5 */1 * * *", "UTC");
        let v = expected_intervals(&s, utc(2026, 1, 5, 0, 0), utc(2026, 1, 6, 0, 0), None);
        assert_eq!(v.len(), 24);
        assert!(
            ends(&v)
                .iter()
                .all(|e| e.strftime("%M").to_string() == "05")
        );
    }

    #[test]
    fn weekly_only_on_sunday() {
        let s = cron("0 17 * * SUN", "UTC");
        // 2026-01-04 is a Sunday.
        let v = expected_intervals(&s, utc(2026, 1, 5, 0, 0), utc(2026, 1, 12, 0, 0), None);
        assert_eq!(v.len(), 1);
        assert_eq!(v[0].end, utc(2026, 1, 11, 17, 0));
        assert_eq!(v[0].end - v[0].start, SignedDuration::from_hours(24 * 7));
    }

    #[test]
    fn monthly_on_the_1st() {
        let s = cron("0 22 1 * *", "UTC");
        let v = expected_intervals(&s, utc(2026, 1, 1, 0, 0), utc(2026, 4, 1, 0, 0), None);
        assert_eq!(
            ends(&v),
            vec![
                utc(2026, 1, 1, 22, 0),
                utc(2026, 2, 1, 22, 0),
                utc(2026, 3, 1, 22, 0)
            ]
        );
        assert_eq!(v[1].start, utc(2026, 1, 1, 22, 0));
    }

    #[test]
    fn cron_runs_in_the_dag_timezone() {
        let s = cron("0 6 * * *", "America/Toronto");
        let v = expected_intervals(&s, utc(2026, 1, 5, 0, 0), utc(2026, 1, 6, 0, 0), None);
        assert_eq!(ends(&v), vec![utc(2026, 1, 5, 11, 0)]);
    }

    #[test]
    fn timedelta_needs_anchor() {
        let s = parse_schedule(
            Some(&ScheduleInterval::Delta {
                days: 0,
                seconds: 3600,
                microseconds: 0,
            }),
            None,
            Some("UTC"),
        );
        assert_eq!(s, Schedule::Every(SignedDuration::from_hours(1)));
        let from = utc(2026, 1, 5, 0, 0);
        let to = utc(2026, 1, 5, 3, 0);
        assert!(expected_intervals(&s, from, to, None).is_empty());
        let v = expected_intervals(&s, from, to, Some(utc(2026, 1, 4, 22, 30)));
        assert_eq!(
            ends(&v),
            vec![
                utc(2026, 1, 5, 0, 30),
                utc(2026, 1, 5, 1, 30),
                utc(2026, 1, 5, 2, 30)
            ]
        );
        assert_eq!(v[0].start, utc(2026, 1, 4, 23, 30));
        // An anchor after the range steps backwards too.
        let v = expected_intervals(&s, from, to, Some(utc(2026, 1, 5, 10, 30)));
        assert_eq!(v.len(), 3);
        assert_eq!(v[0].end, utc(2026, 1, 5, 0, 30));
    }

    #[test]
    fn manual_and_data_have_no_expectations() {
        let from = utc(2026, 1, 5, 0, 0);
        let to = utc(2026, 1, 12, 0, 0);
        let anchor = Some(from);
        assert!(expected_intervals(&Schedule::Manual, from, to, anchor).is_empty());
        assert!(expected_intervals(&Schedule::Data, from, to, anchor).is_empty());
        assert_eq!(parse_schedule(None, None, None), Schedule::Manual);
        assert_eq!(
            parse_schedule(None, Some("Triggered by Dataset(s)"), None),
            Schedule::Data
        );
    }

    #[test]
    fn unsupported_and_bad_schedules_are_manual() {
        let rel = ScheduleInterval::Relative(serde_json::json!({"__type": "RelativeDelta"}));
        assert_eq!(parse_schedule(Some(&rel), None, None), Schedule::Manual);
        for bad in ["", "not a cron", "* * *", "0 0 6 * * *", "99 * * * *"] {
            let c = ScheduleInterval::Cron(bad.into());
            assert_eq!(
                parse_schedule(Some(&c), None, None),
                Schedule::Manual,
                "{bad}"
            );
        }
        let zero = ScheduleInterval::Delta {
            days: 0,
            seconds: 0,
            microseconds: 0,
        };
        assert_eq!(parse_schedule(Some(&zero), None, None), Schedule::Manual);
    }

    #[test]
    fn unknown_timezone_is_utc() {
        let c = ScheduleInterval::Cron("0 6 * * *".into());
        assert_eq!(
            parse_schedule(Some(&c), None, Some("Mars/Base")),
            Schedule::Cron {
                expr: "0 6 * * *".into(),
                tz: Tz::UTC
            }
        );
        assert!(matches!(
            parse_schedule(Some(&c), None, None),
            Schedule::Cron { tz: Tz::UTC, .. }
        ));
    }

    // Croner, fixed-time job (specific minute and hour) whose local time falls
    // in the spring-forward gap: it runs once at the first valid time after the
    // gap (03:00 local on the transition day).
    #[test]
    fn dst_spring_forward_skips_missing_local_time() {
        let s = cron("30 2 * * *", "America/Toronto");
        // Local 2026-03-08 02:00 EST jumps to 03:00 EDT (07:00Z).
        let v = expected_intervals(&s, utc(2026, 3, 8, 0, 0), utc(2026, 3, 9, 4, 0), None);
        assert_eq!(ends(&v), vec![utc(2026, 3, 8, 7, 0)]);
        let v = expected_intervals(&s, utc(2026, 3, 7, 0, 0), utc(2026, 3, 11, 0, 0), None);
        let e = ends(&v);
        assert_eq!(e.len(), 4);
        assert!(e.windows(2).all(|w| w[0] < w[1]));
        assert!(v.windows(2).all(|w| w[0].end == w[1].start));
        // The next day is back to 02:30 local (06:30Z).
        let next = expected_intervals(&s, utc(2026, 3, 9, 4, 0), utc(2026, 3, 10, 4, 0), None);
        assert_eq!(ends(&next), vec![utc(2026, 3, 9, 6, 30)]);
    }

    // Croner, fixed-time job whose local time occurs twice: it runs once, at
    // the first occurrence (01:30 EDT = 05:30Z).
    #[test]
    fn dst_fall_back_runs_once() {
        let s = cron("30 1 * * *", "America/Toronto");
        let v = expected_intervals(&s, utc(2026, 11, 1, 4, 0), utc(2026, 11, 2, 5, 0), None);
        assert_eq!(ends(&v), vec![utc(2026, 11, 1, 5, 30)]);
        assert_eq!(v[0].end - v[0].start, SignedDuration::from_hours(24));
    }

    // Croner, wildcard job in the fall-back overlap: every matching instant
    // fires, so the 25-hour local day has 25 hourly runs, none duplicated.
    #[test]
    fn dst_fall_back_wildcard_fires_in_both_passes() {
        let s = cron("0 * * * *", "America/Toronto");
        let v = expected_intervals(&s, utc(2026, 11, 1, 4, 0), utc(2026, 11, 2, 5, 0), None);
        assert_eq!(v.len(), 25);
        assert!(v.windows(2).all(|w| w[0].end == w[1].start));
    }

    #[test]
    fn the_order_minute_is_in_the_display_zone() {
        let now = instant(2026, 11, 28, 9, 0, 0);
        let daily = cron("15 6 * * *", "UTC");
        assert_eq!(order_minute(&daily, now, Tz::UTC, None), Some(375));
        let toronto: Tz = "America/Toronto".parse().unwrap();
        assert_eq!(order_minute(&daily, now, toronto, None), Some(75));
        assert_eq!(order_minute(&Schedule::Manual, now, Tz::UTC, None), None);
        let every = Schedule::Every(SignedDuration::from_hours(24));
        assert_eq!(order_minute(&every, now, Tz::UTC, None), None);
        assert_eq!(
            order_minute(
                &every,
                now,
                Tz::UTC,
                Some(now - SignedDuration::from_hours(2))
            ),
            Some(7 * 60)
        );
    }

    #[test]
    fn the_order_minute_does_not_move_with_the_day_or_the_hour() {
        let at = |d, h| instant(2026, 11, d, h, 0, 0);
        let weekdays = cron("0 6 * * 1-5", "UTC");
        let twice = cron("0 7,19 * * *", "UTC");
        let monthly = cron("30 4 1 * *", "UTC");
        // The 28th is a Saturday, the 30th a Monday
        for now in [at(28, 9), at(28, 20), at(30, 9), at(30, 20)] {
            assert_eq!(order_minute(&weekdays, now, Tz::UTC, None), Some(360));
            assert_eq!(order_minute(&twice, now, Tz::UTC, None), Some(420));
        }
        for now in [at(10, 9), at(28, 9)] {
            assert_eq!(order_minute(&monthly, now, Tz::UTC, None), Some(270));
        }
    }

    #[test]
    fn the_order_works_out_the_first_minute_only_when_it_counts() {
        let dag = |paused: bool| -> Dag {
            serde_json::from_value(serde_json::json!({
                "dag_id": "d", "is_paused": paused, "fileloc": "/d.py", "file_token": "t",
            }))
            .unwrap()
        };
        let asked = std::cell::Cell::new(0);
        let first = || {
            asked.set(asked.get() + 1);
            Some(375)
        };
        assert_eq!(
            order_key(&dag(false), &cron("*/2 * * * *", "UTC"), first),
            (0, 2, "d".to_string())
        );
        assert_eq!(
            order_key(&dag(true), &cron("15 6 * * *", "UTC"), first),
            (2, 0, "d".to_string())
        );
        assert_eq!(asked.get(), 0);
        assert_eq!(
            order_key(&dag(false), &cron("15 6 * * *", "UTC"), first),
            (1, 375, "d".to_string())
        );
        assert_eq!(asked.get(), 1);
    }

    #[test]
    fn interval_minutes_cases() {
        assert_eq!(interval_minutes(&cron("*/2 * * * *", "UTC")), Some(2));
        assert_eq!(interval_minutes(&cron("0 * * * *", "UTC")), Some(60));
        assert_eq!(interval_minutes(&cron("0 6 * * *", "UTC")), Some(1440));
        assert_eq!(interval_minutes(&cron("0 17 * * SUN", "UTC")), Some(10080));
        assert_eq!(
            interval_minutes(&Schedule::Every(SignedDuration::from_mins(90))),
            Some(90)
        );
        assert_eq!(interval_minutes(&Schedule::Manual), None);
        assert_eq!(interval_minutes(&Schedule::Data), None);
    }

    #[test]
    fn band_and_week_frequency() {
        let two = cron("*/2 * * * *", "UTC");
        let hourly = cron("0 * * * *", "UTC");
        let daily = cron("0 6 * * *", "UTC");
        assert!(is_band(&two, 15));
        assert!(!is_band(&hourly, 15));
        assert!(!is_band(&two, 2));
        assert!(!is_band(&Schedule::Manual, 15));
        assert!(is_frequent_for_week(&two));
        assert!(is_frequent_for_week(&hourly));
        assert!(!is_frequent_for_week(&daily));
        assert!(!is_frequent_for_week(&Schedule::Data));
    }

    fn run(state: RunState, start: Option<Timestamp>, secs: i64) -> DagRun {
        DagRun {
            dag_id: "d".into(),
            dag_run_id: "r".into(),
            logical_date: None,
            data_interval_start: None,
            data_interval_end: None,
            start_date: start,
            end_date: start.map(|s| s + SignedDuration::from_secs(secs)),
            state,
            run_type: "scheduled".into(),
            external_trigger: None,
            conf: None,
            note: None,
            last_scheduling_decision: None,
        }
    }

    #[test]
    fn late_rule() {
        let mut r = run(RunState::Success, Some(utc(2026, 1, 5, 6, 11)), 60);
        r.data_interval_end = Some(utc(2026, 1, 5, 6, 0));
        assert!(is_late(&r, 10));
        r.start_date = Some(utc(2026, 1, 5, 6, 9));
        assert!(!is_late(&r, 10));
        r.start_date = Some(utc(2026, 1, 5, 6, 10));
        assert!(!is_late(&r, 10));
        r.start_date = Some(utc(2026, 1, 5, 6, 11));
        r.run_type = "manual".into();
        assert!(!is_late(&r, 10));
        r.run_type = "scheduled".into();
        r.start_date = None;
        assert!(!is_late(&r, 10));
        r.start_date = Some(utc(2026, 1, 5, 6, 11));
        r.data_interval_end = None;
        assert!(!is_late(&r, 10));
    }

    #[test]
    fn median_of_last_10_successes() {
        assert_eq!(median_duration(&[]), None);
        let mut runs = Vec::new();
        // 12 successes, durations 1..=12 s, older ones have the small values.
        for i in 0..12 {
            runs.push(run(
                RunState::Success,
                Some(utc(2026, 1, 1, 0, 0) + SignedDuration::from_hours(24 * i)),
                i + 1,
            ));
        }
        // Failures and unfinished runs are ignored, even when newest.
        runs.push(run(RunState::Failed, Some(utc(2026, 2, 1, 0, 0)), 9999));
        runs.push(run(RunState::Running, Some(utc(2026, 2, 2, 0, 0)), 9999));
        let mut unfinished = run(RunState::Success, Some(utc(2026, 2, 3, 0, 0)), 0);
        unfinished.end_date = None;
        runs.push(unfinished);
        // Last 10 successes are durations 3..=12: median (7 + 8) / 2.
        assert_eq!(median_duration(&runs), Some(7.5));
        runs.reverse();
        assert_eq!(median_duration(&runs), Some(7.5));
        assert_eq!(median_duration(&runs[..1]), None);
    }

    mod zone_fit {
        use super::*;
        use crate::logic::zone::named;

        fn toronto() -> Tz {
            named("America/Toronto")
        }

        fn zone(
            expr: &str,
            reported: Option<&str>,
            display: Tz,
            end: Timestamp,
            extra: &[Timestamp],
        ) -> Option<Tz> {
            running_zone(expr, reported, display, Some(end), extra)
        }

        #[test]
        fn the_reported_zone_wins_when_it_fits() {
            let end = utc(2026, 11, 30, 6, 0);
            assert_eq!(
                zone("0 6 * * *", Some("UTC"), toronto(), end, &[]),
                Some(Tz::UTC)
            );
        }

        #[test]
        fn a_pacific_dag_reported_as_utc_runs_in_pacific() {
            let (start, end) = (utc(2026, 11, 29, 21, 30), utc(2026, 11, 30, 21, 30));
            assert_eq!(
                zone("30 13 * * *", Some("UTC"), toronto(), end, &[start]),
                Some(named("America/Los_Angeles"))
            );
        }

        #[test]
        fn a_pacific_dag_is_pacific_in_summer_too() {
            let (start, end) = (utc(2026, 7, 14, 20, 30), utc(2026, 7, 15, 20, 30));
            assert_eq!(
                zone("30 13 * * *", Some("UTC"), Tz::UTC, end, &[start]),
                Some(named("America/Los_Angeles"))
            );
        }

        #[test]
        fn recent_runs_pick_between_zones_that_fit_the_next_run() {
            // London after the October change fits UTC, but last week's runs were at 05:00 UTC
            let end = utc(2026, 10, 27, 6, 0);
            let before: Vec<Timestamp> = (20..=24).map(|d| utc(2026, 10, d, 5, 0)).collect();
            assert_eq!(
                zone("0 6 * * *", Some("UTC"), Tz::UTC, end, &before),
                Some(named("Europe/London"))
            );
        }

        #[test]
        fn a_utc_alias_is_weighed_like_utc() {
            let end = utc(2026, 10, 27, 6, 0);
            let before: Vec<Timestamp> = (20..=24).map(|d| utc(2026, 10, d, 5, 0)).collect();
            assert_eq!(
                zone("0 6 * * *", Some("Etc/UTC"), Tz::UTC, end, &before),
                Some(named("Europe/London"))
            );
        }

        #[test]
        fn the_full_list_skips_antarctic_stations() {
            let end = utc(2026, 11, 30, 2, 0);
            assert_eq!(
                zone("0 9 * * *", Some("UTC"), toronto(), end, &[]),
                Some(named("Asia/Bangkok"))
            );
        }

        #[test]
        fn the_display_zone_comes_before_other_zones_that_fit() {
            let end = utc(2026, 11, 30, 11, 0);
            let extra = [utc(2026, 11, 30, 5, 0)];
            assert_eq!(
                zone("0 */6 * * *", Some("UTC"), toronto(), end, &extra),
                Some(toronto())
            );
        }

        #[test]
        fn a_common_zone_comes_before_the_rest() {
            let end = utc(2026, 11, 30, 11, 0);
            let extra = [utc(2026, 11, 30, 5, 0)];
            assert_eq!(
                zone("0 */6 * * *", Some("UTC"), Tz::UTC, end, &extra),
                Some(named("America/New_York"))
            );
        }

        #[test]
        fn an_uncommon_zone_is_found_in_the_full_list() {
            let end = utc(2026, 11, 30, 3, 15);
            assert_eq!(
                zone("0 9 * * *", Some("UTC"), toronto(), end, &[]),
                Some(named("Asia/Kathmandu"))
            );
        }

        // Intervals below are what Airflow 2.10.1 computes for America/Toronto.

        #[test]
        fn a_time_in_the_spring_gap_fires_after_it() {
            // 02:00 and 02:30 do not exist on March 8; Airflow moves them forward an hour
            let cases = [
                ("0 2 * * *", utc(2026, 3, 7, 7, 0), utc(2026, 3, 8, 7, 0)),
                ("0 2 * * *", utc(2026, 3, 8, 7, 0), utc(2026, 3, 9, 6, 0)),
                ("30 2 * * *", utc(2026, 3, 8, 7, 30), utc(2026, 3, 9, 6, 30)),
            ];
            for (expr, start, end) in cases {
                assert_eq!(
                    zone(expr, Some("America/Toronto"), Tz::UTC, end, &[start]),
                    Some(toronto()),
                    "{expr} {start} → {end}"
                );
                assert_eq!(
                    zone(expr, Some("UTC"), toronto(), end, &[start]),
                    Some(toronto()),
                    "{expr} {start} → {end}, reported UTC"
                );
            }
        }

        #[test]
        fn a_repeated_time_in_the_fall_fires_on_either_pass() {
            let cases = [
                (utc(2026, 10, 31, 5, 30), utc(2026, 11, 1, 6, 30)),
                (utc(2026, 11, 1, 6, 30), utc(2026, 11, 2, 6, 30)),
            ];
            for (start, end) in cases {
                assert_eq!(
                    zone(
                        "30 1 * * *",
                        Some("America/Toronto"),
                        Tz::UTC,
                        end,
                        &[start]
                    ),
                    Some(toronto()),
                    "{start} → {end}"
                );
            }
        }

        #[test]
        fn a_cron_trigger_interval_start_is_not_required_to_fit() {
            // CronTriggerTimetable("0 6 * * *", interval=1h): the start is an hour before the fire
            let (start, end) = (utc(2026, 11, 30, 10, 0), utc(2026, 11, 30, 11, 0));
            assert_eq!(
                zone("0 6 * * *", Some("America/Toronto"), Tz::UTC, end, &[start]),
                Some(toronto())
            );
            assert_eq!(
                zone("0 6 * * *", Some("UTC"), Tz::UTC, end, &[start]),
                Some(named("America/New_York"))
            );
        }

        #[test]
        fn a_reported_zone_that_does_not_fit_is_not_kept() {
            let end = utc(2026, 11, 30, 21, 30);
            assert_eq!(
                zone("30 13 * * *", Some("Asia/Tokyo"), Tz::UTC, end, &[]),
                Some(named("America/Los_Angeles"))
            );
        }

        #[test]
        fn a_reported_zone_in_pendulum_form_is_read() {
            let end = utc(2026, 11, 30, 11, 0);
            assert_eq!(
                zone(
                    "0 6 * * *",
                    Some("Timezone('America/Toronto')"),
                    Tz::UTC,
                    end,
                    &[]
                ),
                Some(toronto())
            );
        }

        #[test]
        fn nothing_seen_keeps_the_reported_zone_or_utc() {
            let none = |r| running_zone("0 6 * * *", r, toronto(), None, &[]);
            assert_eq!(none(Some("Asia/Tokyo")), Some(named("Asia/Tokyo")));
            assert_eq!(none(None), Some(Tz::UTC));
            assert_eq!(none(Some("nowhere")), Some(Tz::UTC));
        }

        #[test]
        fn no_zone_fits_a_time_off_the_schedule() {
            let end = utc(2026, 11, 30, 6, 7);
            assert_eq!(zone("0 6 * * *", Some("UTC"), toronto(), end, &[]), None);
        }

        #[test]
        fn a_cron_that_does_not_parse_fits_no_zone() {
            let end = utc(2026, 11, 30, 6, 0);
            assert_eq!(zone("not cron", Some("UTC"), toronto(), end, &[]), None);
        }

        fn details(v: serde_json::Value) -> crate::airflow::types::DagDetails {
            let mut base = serde_json::json!({
                "dag_id": "d", "is_paused": false, "fileloc": "/x.py", "file_token": "t",
            });
            base.as_object_mut()
                .unwrap()
                .extend(v.as_object().unwrap().clone());
            serde_json::from_value(base).unwrap()
        }

        fn scheduled(start: &str, end: &str) -> DagRun {
            serde_json::from_value(serde_json::json!({
                "dag_id": "d", "dag_run_id": format!("scheduled__{end}"),
                "run_type": "scheduled", "state": "success",
                "data_interval_start": start, "data_interval_end": end,
            }))
            .unwrap()
        }

        #[test]
        fn a_dag_reported_as_utc_gets_the_zone_its_next_interval_fits() {
            let d = details(serde_json::json!({
                "timezone": "UTC",
                "schedule_interval": {"__type": "CronExpression", "value": "30 13 * * *"},
                "next_dagrun_data_interval_start": "2026-11-29T21:30:00+00:00",
                "next_dagrun_data_interval_end": "2026-11-30T21:30:00+00:00",
            }));
            assert_eq!(
                dag_zone(&d, toronto(), &[]).as_deref(),
                Some("America/Los_Angeles")
            );
        }

        #[test]
        fn a_dag_uses_its_scheduled_runs_to_break_a_tie() {
            // Phoenix, the display zone here, fits the interval after the March change, but the
            // runs before it were at 13:30 PST
            let d = details(serde_json::json!({
                "timezone": "UTC",
                "schedule_interval": {"__type": "CronExpression", "value": "30 13 * * *"},
                "next_dagrun_data_interval_start": "2026-03-09T20:30:00+00:00",
                "next_dagrun_data_interval_end": "2026-03-10T20:30:00+00:00",
            }));
            let runs = [scheduled(
                "2026-03-06T21:30:00+00:00",
                "2026-03-07T21:30:00+00:00",
            )];
            assert_eq!(
                dag_zone(
                    &d,
                    named("America/Phoenix"),
                    &runs.iter().collect::<Vec<_>>()
                )
                .as_deref(),
                Some("America/Los_Angeles")
            );
        }

        #[test]
        fn a_dag_whose_next_interval_fits_no_zone_has_none() {
            let d = details(serde_json::json!({
                "timezone": "UTC",
                "schedule_interval": {"__type": "CronExpression", "value": "0 6 * * *"},
                "next_dagrun_data_interval_start": "2026-11-29T06:00:00+00:00",
                "next_dagrun_data_interval_end": "2026-11-30T06:07:00+00:00",
            }));
            assert_eq!(dag_zone(&d, toronto(), &[]), None);
        }

        #[test]
        fn a_dag_that_is_not_cron_keeps_its_reported_zone() {
            let every = serde_json::json!(
                {"__type": "TimeDelta", "days": 1, "seconds": 0, "microseconds": 0}
            );
            let d = details(serde_json::json!({
                "timezone": "Asia/Tokyo", "schedule_interval": every.clone(),
                "next_dagrun_data_interval_end": "2026-11-30T06:07:00+00:00",
            }));
            assert_eq!(dag_zone(&d, toronto(), &[]).as_deref(), Some("Asia/Tokyo"));
            let d = details(serde_json::json!({"schedule_interval": every}));
            assert_eq!(dag_zone(&d, toronto(), &[]).as_deref(), Some("UTC"));
        }
    }
}
