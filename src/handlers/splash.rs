use jiff::civil::Date;

use crate::cache::Cache;
use crate::config::ShowSplash;
use crate::debug_log;
use crate::model::Model;

/// Puts the splash on the screen when `mode` says it shows today, and saves
/// today as the day it last showed.
pub fn start(model: &mut Model, mode: ShowSplash, cache: Option<&Cache>, today: Date) {
    let last = cache.and_then(Cache::splash_day);
    // A toast from the start would run out under the splash before anyone saw it.
    if !model.ui.toasts.is_empty() || !crate::logic::splash::should_show(mode, last, today) {
        return;
    }
    model.ui.splash = Some(model.now);
    if let Some(cache) = cache
        && let Err(err) = cache.set_splash_day(today)
    {
        debug_log(&format!("could not save the splash day: {err:#}"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::logic::zone::Tz;
    use crate::logic::zone::date;

    fn model() -> Model {
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n";
        Model::from_config(&Config::from_yaml(yaml, &|_| None).unwrap(), Tz::UTC)
    }

    fn day(d: u32) -> Date {
        date(2026, 12, d)
    }

    #[test]
    fn never_shows_no_splash() {
        let mut m = model();
        start(&mut m, ShowSplash::Never, None, day(9));
        assert_eq!(m.ui.splash, None);
    }

    #[test]
    fn first_of_day_skips_when_shown_today() {
        let dir = tempfile::tempdir().unwrap();
        let cache = Cache::open(dir.path()).unwrap();
        cache.set_splash_day(day(9)).unwrap();
        let mut m = model();
        start(&mut m, ShowSplash::FirstOfDay, Some(&cache), day(9));
        assert_eq!(m.ui.splash, None);
    }

    #[test]
    fn first_of_day_shows_and_saves_today() {
        let dir = tempfile::tempdir().unwrap();
        let cache = Cache::open(dir.path()).unwrap();
        cache.set_splash_day(day(8)).unwrap();
        let mut m = model();
        start(&mut m, ShowSplash::FirstOfDay, Some(&cache), day(9));
        assert_eq!(m.ui.splash, Some(m.now));
        assert_eq!(cache.splash_day(), Some(day(9)));
    }

    #[test]
    fn a_toast_at_start_keeps_the_splash_away() {
        let mut m = model();
        m.ui.toasts.push(crate::model::Toast::error(
            "Cache unavailable: x".to_string(),
        ));
        start(&mut m, ShowSplash::Always, None, day(9));
        assert_eq!(m.ui.splash, None);
    }

    #[test]
    fn no_cache_still_shows() {
        let mut m = model();
        start(&mut m, ShowSplash::FirstOfDay, None, day(9));
        assert_eq!(m.ui.splash, Some(m.now));
        assert!(m.ui.toasts.is_empty());
    }
}
