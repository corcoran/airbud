//! When the splash shows, and how far it has moved.

use jiff::SignedDuration;
use jiff::civil::Date;

use crate::config::ShowSplash;

/// How long the art stays still.
pub const HOLD: SignedDuration = SignedDuration::from_millis(1500);
/// How long the art takes to slide off the screen.
pub const SCROLL: SignedDuration = SignedDuration::from_millis(500);

/// Whether the splash shows today, given the day it last showed.
pub fn should_show(mode: ShowSplash, last: Option<Date>, today: Date) -> bool {
    match mode {
        ShowSplash::Always => true,
        ShowSplash::FirstOfDay => last != Some(today),
        ShowSplash::Never => false,
    }
}

/// 0.0 while the art holds still (and for a negative time), 0.0 to 1.0 while it
/// slides, and `None` once it has gone.
pub fn progress(elapsed: SignedDuration) -> Option<f64> {
    if elapsed >= HOLD + SCROLL {
        return None;
    }
    let sliding = (elapsed - HOLD).max(SignedDuration::ZERO);
    Some(sliding.as_millis() as f64 / SCROLL.as_millis() as f64)
}

/// Rows the sheet has moved down, at most `height`.
pub fn drop_rows(progress: f64, height: u16) -> u16 {
    (progress.clamp(0.0, 1.0) * f64::from(height)).round() as u16
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logic::zone::date;

    fn day(d: u32) -> Date {
        date(2026, 12, d)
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
        let ms = SignedDuration::from_millis;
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
