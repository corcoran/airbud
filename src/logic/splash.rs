//! When the splash shows, and how far it has moved.

use chrono::{NaiveDate, TimeDelta};

use crate::config::ShowSplash;

/// How long the art stays still.
pub const HOLD: TimeDelta = TimeDelta::milliseconds(1500);
/// How long the art takes to slide off the screen.
pub const SCROLL: TimeDelta = TimeDelta::milliseconds(500);

/// Whether the splash shows today, given the day it last showed.
pub fn should_show(mode: ShowSplash, last: Option<NaiveDate>, today: NaiveDate) -> bool {
    match mode {
        ShowSplash::Always => true,
        ShowSplash::FirstOfDay => last != Some(today),
        ShowSplash::Never => false,
    }
}

/// 0.0 while the art holds still (and for a negative time), 0.0 to 1.0 while it
/// slides, and `None` once it has gone.
pub fn progress(elapsed: TimeDelta) -> Option<f64> {
    if elapsed >= HOLD + SCROLL {
        return None;
    }
    let sliding = (elapsed - HOLD).max(TimeDelta::zero());
    Some(sliding.num_milliseconds() as f64 / SCROLL.num_milliseconds() as f64)
}

/// Rows the sheet has moved down, at most `height`.
pub fn drop_rows(progress: f64, height: u16) -> u16 {
    (progress.clamp(0.0, 1.0) * f64::from(height)).round() as u16
}

#[cfg(test)]
mod tests {
    use super::*;

    fn day(d: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(2026, 12, d).unwrap()
    }

    #[test]
    fn should_show_follows_the_mode() {
        assert!(should_show(ShowSplash::Always, None, day(9)));
        assert!(should_show(ShowSplash::Always, Some(day(9)), day(9)));
        assert!(!should_show(ShowSplash::Never, None, day(9)));
        assert!(!should_show(ShowSplash::FirstOfDay, Some(day(9)), day(9)));
        assert!(should_show(ShowSplash::FirstOfDay, Some(day(8)), day(9)));
        assert!(should_show(ShowSplash::FirstOfDay, None, day(9)));
    }

    #[test]
    fn progress_holds_then_scrolls() {
        let ms = TimeDelta::milliseconds;
        assert_eq!(progress(ms(0)), Some(0.0));
        assert_eq!(progress(ms(1400)), Some(0.0));
        assert_eq!(progress(ms(1500)), Some(0.0));
        assert_eq!(progress(ms(1750)), Some(0.5));
        assert!(progress(ms(1999)).is_some_and(|p| p < 1.0));
        assert_eq!(progress(ms(2000)), None);
        assert_eq!(progress(ms(-1000)), Some(0.0));
    }

    #[test]
    fn drop_rows_rounds_and_caps() {
        assert_eq!(drop_rows(0.0, 30), 0);
        assert_eq!(drop_rows(0.5, 30), 15);
        assert_eq!(drop_rows(1.0, 30), 30);
        assert_eq!(drop_rows(1.5, 30), 30);
    }
}
