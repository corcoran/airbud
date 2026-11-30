use chrono::{DateTime, Duration, TimeZone, Utc};
use chrono_tz::Tz;
use croner::parser::{CronParser, Seconds};
use croner::{Cron, Direction};

use crate::airflow::types::{Dag, DagRun, RunState, ScheduleInterval};

#[derive(Clone, Debug, PartialEq)]
pub enum Schedule {
    Cron {
        expr: String,
        tz: Tz,
    },
    Every(Duration),
    /// No schedule, an unsupported one, or a cron string that doesn't parse.
    Manual,
    Data,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Interval {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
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
            let tz = tz.and_then(|n| n.parse::<Tz>().ok()).unwrap_or(Tz::UTC);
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
                .and_then(Duration::try_seconds)
                .and_then(|d| d.checked_add(&Duration::microseconds(*microseconds)));
            match total {
                Some(d) if d > Duration::zero() => Schedule::Every(d),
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
    from: DateTime<Utc>,
    to: DateTime<Utc>,
    anchor: Option<DateTime<Utc>>,
) -> Vec<Interval> {
    first_intervals(s, from, to, anchor, usize::MAX)
}

/// The first `limit` of `expected_intervals`, without working out the rest.
fn first_intervals(
    s: &Schedule,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
    anchor: Option<DateTime<Utc>>,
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
    from: DateTime<Utc>,
    to: DateTime<Utc>,
    limit: usize,
) -> Vec<Interval> {
    let Some(cron) = parse_cron(expr) else {
        return Vec::new();
    };
    let local_from = from.with_timezone(&tz);
    let mut prev = cron
        .iter_before(local_from)
        .next()
        .map(|t| t.with_timezone(&Utc));
    let mut out = Vec::new();
    for fire in cron.iter_from(local_from, Direction::Forward) {
        let end = fire.with_timezone(&Utc);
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

fn every_intervals(
    step: Duration,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
    anchor: Option<DateTime<Utc>>,
    limit: usize,
) -> Vec<Interval> {
    let (Some(anchor), Some(step_ms)) = (anchor, step.num_milliseconds().checked_abs()) else {
        return Vec::new();
    };
    if step_ms == 0 {
        return Vec::new();
    }
    let offset_ms = (from - anchor).num_milliseconds();
    let mut k = offset_ms.div_euclid(step_ms);
    if offset_ms.rem_euclid(step_ms) != 0 {
        k += 1;
    }
    let mut out = Vec::new();
    loop {
        let Some(end) = step
            .checked_mul(i32::try_from(k).unwrap_or(i32::MAX))
            .and_then(|d| anchor.checked_add_signed(d))
        else {
            break;
        };
        if end >= to || out.len() >= limit {
            break;
        }
        out.push(Interval {
            start: end - step,
            end,
        });
        k += 1;
    }
    out
}

/// Cron: the smallest gap among the first three fire times after a fixed
/// date, so the answer doesn't depend on when the app runs.
pub fn interval_minutes(s: &Schedule) -> Option<i64> {
    match s {
        Schedule::Every(d) => Some(d.num_minutes()),
        Schedule::Cron { expr, tz } => {
            let cron = parse_cron(expr)?;
            let probe = Utc
                .with_ymd_and_hms(2026, 1, 5, 0, 0, 0)
                .single()?
                .with_timezone(tz);
            let fires: Vec<_> = cron.iter_after(probe).take(3).collect();
            fires.windows(2).map(|w| (w[1] - w[0]).num_minutes()).min()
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
    now: DateTime<Utc>,
    tz: Tz,
    anchor: Option<DateTime<Utc>>,
) -> Option<i64> {
    use chrono::Timelike;
    let minute = |i: &Interval| {
        let end = i.end.with_timezone(&tz);
        i64::from(end.hour() * 60 + end.minute())
    };
    // A schedule with more fires than this in a week is frequent and never asked
    const WEEK_LIMIT: usize = 7 * 24 * 4;
    first_intervals(schedule, now, now + Duration::days(7), anchor, WEEK_LIMIT)
        .iter()
        .map(minute)
        .min()
        .or_else(|| {
            first_intervals(schedule, now, now + Duration::days(400), anchor, 1)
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
    let mut done: Vec<(DateTime<Utc>, f64)> = runs
        .iter()
        .filter(|r| r.state == RunState::Success)
        .filter_map(|r| {
            let (start, end) = (r.start_date?, r.end_date?);
            Some((start, (end - start).num_milliseconds() as f64 / 1000.0))
        })
        .collect();
    done.sort_by(|a, b| b.0.cmp(&a.0));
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
        (Some(start), Some(end)) => start - end > Duration::minutes(late_after_minutes),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn utc(y: i32, mo: u32, d: u32, h: u32, mi: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(y, mo, d, h, mi, 0).unwrap()
    }

    fn cron(expr: &str, tz: &str) -> Schedule {
        parse_schedule(Some(&ScheduleInterval::Cron(expr.into())), None, Some(tz))
    }

    fn ends(v: &[Interval]) -> Vec<DateTime<Utc>> {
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
        assert!(v.iter().all(|i| i.end - i.start == Duration::minutes(2)));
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
        assert!(ends(&v).iter().all(|e| e.format("%M").to_string() == "05"));
    }

    #[test]
    fn weekly_only_on_sunday() {
        let s = cron("0 17 * * SUN", "UTC");
        // 2026-01-04 is a Sunday.
        let v = expected_intervals(&s, utc(2026, 1, 5, 0, 0), utc(2026, 1, 12, 0, 0), None);
        assert_eq!(v.len(), 1);
        assert_eq!(v[0].end, utc(2026, 1, 11, 17, 0));
        assert_eq!(v[0].end - v[0].start, Duration::days(7));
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
        assert_eq!(s, Schedule::Every(Duration::hours(1)));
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
                tz: chrono_tz::UTC
            }
        );
        assert!(matches!(
            parse_schedule(Some(&c), None, None),
            Schedule::Cron {
                tz: chrono_tz::UTC,
                ..
            }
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
        assert_eq!(v[0].end - v[0].start, Duration::hours(24));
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
        let now = Utc.with_ymd_and_hms(2026, 11, 28, 9, 0, 0).unwrap();
        let daily = cron("15 6 * * *", "UTC");
        assert_eq!(order_minute(&daily, now, Tz::UTC, None), Some(375));
        let toronto: Tz = "America/Toronto".parse().unwrap();
        assert_eq!(order_minute(&daily, now, toronto, None), Some(75));
        assert_eq!(order_minute(&Schedule::Manual, now, Tz::UTC, None), None);
        let every = Schedule::Every(Duration::hours(24));
        assert_eq!(order_minute(&every, now, Tz::UTC, None), None);
        assert_eq!(
            order_minute(&every, now, Tz::UTC, Some(now - Duration::hours(2))),
            Some(7 * 60)
        );
    }

    #[test]
    fn the_order_minute_does_not_move_with_the_day_or_the_hour() {
        let at = |d, h| Utc.with_ymd_and_hms(2026, 11, d, h, 0, 0).unwrap();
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
            interval_minutes(&Schedule::Every(Duration::minutes(90))),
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

    fn run(state: RunState, start: Option<DateTime<Utc>>, secs: i64) -> DagRun {
        DagRun {
            dag_id: "d".into(),
            dag_run_id: "r".into(),
            logical_date: None,
            data_interval_start: None,
            data_interval_end: None,
            start_date: start,
            end_date: start.map(|s| s + Duration::seconds(secs)),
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
                Some(utc(2026, 1, 1, 0, 0) + Duration::days(i)),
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
}
