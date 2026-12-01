use chrono::{DateTime, NaiveDate, Utc};
use chrono_tz::Tz;

use crate::airflow::types::ScheduleInterval;

/// Compact duration: `8s`, `3m04s`, `41m`, `1h12m`.
/// Seconds show only below ten minutes and only when non-zero.
pub fn short_duration(secs: f64) -> String {
    let total = secs.max(0.0).round() as u64;
    let (hours, minutes, seconds) = (total / 3600, total % 3600 / 60, total % 60);
    if hours > 0 {
        format!("{hours}h{minutes:02}m")
    } else if minutes == 0 {
        format!("{seconds}s")
    } else if minutes < 10 && seconds > 0 {
        format!("{minutes}m{seconds:02}s")
    } else {
        format!("{minutes}m")
    }
}

/// Wall-clock time in `tz`, like `06:00`.
pub fn clock(dt: DateTime<Utc>, tz: Tz) -> String {
    dt.with_timezone(&tz).format("%H:%M").to_string()
}

/// The name of the zone times are shown in: `UTC`, the abbreviation of `local_tz`
/// at `now` (like `CET`), or the zone's IANA name.
pub fn zone_label(tz: Tz, local_tz: Tz, now: DateTime<Utc>) -> String {
    if tz == Tz::UTC {
        "UTC".to_string()
    } else if tz == local_tz {
        now.with_timezone(&tz).format("%Z").to_string()
    } else {
        tz.name().to_string()
    }
}

/// Weekday and day of month, like `Sat 28`.
pub fn day_label(date: NaiveDate) -> String {
    date.format("%a %-d").to_string()
}

/// A schedule in a few characters: `2m`, `1h :05`, `06:00`, `Sun 17:00`, `monthly`.
/// `timetable` is Airflow's description of a non-cron schedule.
pub fn schedule_short(s: Option<&ScheduleInterval>, timetable: Option<&str>) -> String {
    match s {
        None if timetable.is_some_and(|t| t.contains("Dataset")) => "data".into(),
        None => "manual".into(),
        Some(ScheduleInterval::Cron(cron)) => cron_short(cron),
        Some(ScheduleInterval::Delta {
            days,
            seconds,
            microseconds,
        }) => delta_short(days * 86_400 + seconds + microseconds / 1_000_000),
        Some(ScheduleInterval::Relative(_)) => "custom".into(),
    }
}

fn delta_short(total: i64) -> String {
    if total > 0 && total % 86_400 == 0 {
        format!("{}d", total / 86_400)
    } else if total > 0 && total % 3600 == 0 {
        format!("{}h", total / 3600)
    } else if total > 0 && total % 60 == 0 {
        format!("{}m", total / 60)
    } else {
        format!("{total}s")
    }
}

fn cron_short(cron: &str) -> String {
    let fields: Vec<&str> = cron.split_whitespace().collect();
    let number = |f: &str| f.parse::<u32>().ok();
    if let [minute, hour, dom, month, dow] = fields[..] {
        let minute_n = number(minute);
        match (minute_n, hour, dom, month, dow) {
            _ if minute.starts_with("*/")
                && [hour, dom, month, dow] == ["*"; 4]
                && number(&minute[2..]).is_some() =>
            {
                return format!("{}m", &minute[2..]);
            }
            (Some(m), "*", "*", "*", "*") => return hourly(1, m),
            (Some(m), h, "*", "*", "*") if h.starts_with("*/") => {
                if let Some(n) = number(&h[2..]) {
                    return hourly(n, m);
                }
            }
            (Some(m), h, "*", "*", "*") => {
                if let Some(h) = number(h) {
                    return format!("{h:02}:{m:02}");
                }
            }
            (Some(m), h, "*", "*", d) => {
                if let (Some(h), Some(day)) = (number(h), weekday(d)) {
                    return format!("{day} {h:02}:{m:02}");
                }
            }
            (Some(_), _, d, "*", "*") if number(d).is_some() => return "monthly".into(),
            _ => {}
        }
    }
    if cron.chars().count() > 8 {
        let head: String = cron.chars().take(7).collect();
        format!("{head}…")
    } else {
        cron.to_string()
    }
}

fn hourly(every: u32, minute: u32) -> String {
    if minute == 0 {
        format!("{every}h")
    } else {
        format!("{every}h :{minute:02}")
    }
}

fn weekday(field: &str) -> Option<&'static str> {
    const DAYS: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
    if let Ok(n) = field.parse::<usize>() {
        return DAYS.get(n % 7).copied().filter(|_| n <= 7);
    }
    DAYS.into_iter()
        .find(|d| d.eq_ignore_ascii_case(field.get(..3).unwrap_or("")) && field.len() == 3)
}

/// When the next run starts: `06:00` today, `tmrw 06:00`, `Mon 30 06:00` after that.
pub fn next_run_label(at: DateTime<Utc>, now: DateTime<Utc>, tz: Tz) -> String {
    let (at_local, today) = (at.with_timezone(&tz), now.with_timezone(&tz).date_naive());
    let day = at_local.date_naive();
    let time = at_local.format("%H:%M");
    if day == today {
        time.to_string()
    } else if day == today.succ_opt().unwrap_or(today) {
        format!("tmrw {time}")
    } else {
        format!("{} {time}", day_label(day))
    }
}

/// When a run started: the time today, `MM-DD` on an earlier day.
pub fn run_time_label(at: DateTime<Utc>, now: DateTime<Utc>, tz: Tz) -> String {
    let at_local = at.with_timezone(&tz);
    if at_local.date_naive() == now.with_timezone(&tz).date_naive() {
        at_local.format("%H:%M").to_string()
    } else {
        at_local.format("%m-%d").to_string()
    }
}

/// `text` cut to `width` characters, ending in `…` when it was cut.
pub fn cut(text: &str, width: usize) -> String {
    if text.chars().count() <= width {
        return text.to_string();
    }
    let keep = width.saturating_sub(1);
    let mut out: String = text.chars().take(keep).collect();
    if width > 0 {
        out.push('…');
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cut_ends_in_an_ellipsis_only_when_it_cuts() {
        assert_eq!(cut("abc", 3), "abc");
        assert_eq!(cut("abcd", 3), "ab…");
        assert_eq!(cut("äöüß", 2), "ä…");
        assert_eq!(cut("abc", 1), "…");
        assert_eq!(cut("abc", 0), "");
    }
    use chrono::TimeZone;

    fn cron(s: &str) -> String {
        schedule_short(Some(&ScheduleInterval::Cron(s.into())), None)
    }

    #[test]
    fn schedule_short_cases() {
        for (input, want) in [
            ("*/2 * * * *", "2m"),
            ("*/10 * * * *", "10m"),
            ("0 * * * *", "1h"),
            ("5 * * * *", "1h :05"),
            ("5 */1 * * *", "1h :05"),
            ("0 */6 * * *", "6h"),
            ("0 6 * * *", "06:00"),
            ("45 14 * * *", "14:45"),
            ("0 17 * * SUN", "Sun 17:00"),
            ("0 17 * * 1", "Mon 17:00"),
            ("0 22 1 * *", "monthly"),
            ("0 0 1 1 * 2027", "0 0 1 1…"),
            ("*/5 9-17 * * 1-5", "*/5 9-1…"),
        ] {
            assert_eq!(cron(input), want, "{input}");
        }
        assert_eq!(cron("@weekly"), "@weekly");
    }

    #[test]
    fn schedule_short_non_cron() {
        let delta = |days, seconds| ScheduleInterval::Delta {
            days,
            seconds,
            microseconds: 0,
        };
        assert_eq!(schedule_short(Some(&delta(1, 0)), None), "1d");
        assert_eq!(schedule_short(Some(&delta(0, 7200)), None), "2h");
        assert_eq!(schedule_short(Some(&delta(0, 900)), None), "15m");
        assert_eq!(schedule_short(Some(&delta(0, 45)), None), "45s");
        assert_eq!(schedule_short(None, None), "manual");
        assert_eq!(
            schedule_short(None, Some("Triggered by Dataset(s)")),
            "data"
        );
        assert_eq!(
            schedule_short(
                Some(&ScheduleInterval::Relative(serde_json::json!({}))),
                None
            ),
            "custom"
        );
    }

    #[test]
    fn next_run_label_by_day() {
        let now = Utc.with_ymd_and_hms(2026, 11, 28, 9, 10, 0).unwrap();
        let at = |d, h, m| Utc.with_ymd_and_hms(2026, 11, d, h, m, 0).unwrap();
        assert_eq!(next_run_label(at(28, 10, 5), now, Tz::UTC), "10:05");
        assert_eq!(next_run_label(at(29, 6, 0), now, Tz::UTC), "tmrw 06:00");
        assert_eq!(next_run_label(at(30, 6, 0), now, Tz::UTC), "Mon 30 06:00");
        // 23:30 UTC on the 28th is already the 29th in Berlin
        assert_eq!(
            next_run_label(at(28, 23, 30), now, Tz::Europe__Berlin),
            "tmrw 00:30"
        );
    }

    #[test]
    fn run_time_label_today_or_date() {
        let now = Utc.with_ymd_and_hms(2026, 11, 28, 9, 10, 0).unwrap();
        let at = |d, h| Utc.with_ymd_and_hms(2026, 11, d, h, 5, 0).unwrap();
        assert_eq!(run_time_label(at(28, 4), now, Tz::UTC), "04:05");
        assert_eq!(run_time_label(at(20, 4), now, Tz::UTC), "11-20");
    }

    #[test]
    fn short_duration_formats() {
        assert_eq!(short_duration(2460.0), "41m");
        assert_eq!(short_duration(4320.0), "1h12m");
        assert_eq!(short_duration(184.0), "3m04s");
        assert_eq!(short_duration(8.0), "8s");
    }

    #[test]
    fn short_duration_edges() {
        assert_eq!(short_duration(0.0), "0s");
        assert_eq!(short_duration(60.0), "1m");
        assert_eq!(short_duration(3600.0), "1h00m");
        assert_eq!(short_duration(-5.0), "0s");
    }

    #[test]
    fn clock_uses_the_zone() {
        let dt = Utc.with_ymd_and_hms(2026, 11, 28, 6, 0, 0).unwrap();
        assert_eq!(clock(dt, Tz::UTC), "06:00");
        assert_eq!(clock(dt, Tz::Europe__Berlin), "07:00");
    }

    #[test]
    fn zone_label_names_utc_the_local_abbreviation_or_the_zone() {
        let winter = Utc.with_ymd_and_hms(2026, 11, 28, 6, 0, 0).unwrap();
        let berlin = Tz::Europe__Berlin;
        assert_eq!(zone_label(Tz::UTC, berlin, winter), "UTC");
        assert_eq!(zone_label(berlin, berlin, winter), "CET");
        assert_eq!(
            zone_label(berlin, Tz::America__New_York, winter),
            "Europe/Berlin"
        );
    }

    #[test]
    fn day_label_formats() {
        let date = NaiveDate::from_ymd_opt(2026, 11, 28).unwrap();
        assert_eq!(day_label(date), "Sat 28");
    }
}
