use chrono::{DateTime, NaiveDate, Utc};
use chrono_tz::Tz;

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

/// Weekday and day of month, like `Sat 28`.
pub fn day_label(date: NaiveDate) -> String {
    date.format("%a %-d").to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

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
    fn day_label_formats() {
        let date = NaiveDate::from_ymd_opt(2026, 11, 28).unwrap();
        assert_eq!(day_label(date), "Sat 28");
    }
}
