use std::path::Path;

use crate::cache::Cache;
use crate::debug_log;
use crate::handlers::responses::apply_snapshot;
use crate::model::{Model, Toast};
use crate::services::instance::ResponseBody;

/// How far back stored day counts are read at startup.
const DAY_COUNTS_KEPT_DAYS: i64 = 60;

/// Opens the cache and fills each instance from its snapshot. A cache that
/// can't be opened is reported once and the app runs without one.
pub fn open_and_load(model: &mut Model, dir: &Path) -> Option<Cache> {
    let cache = match Cache::open(dir) {
        Ok(cache) => cache,
        Err(err) => {
            debug_log(&format!("cache unavailable in {}: {err:#}", dir.display()));
            model.ui.toasts.push(Toast::error(format!(
                "Cache unavailable: {}",
                short_reason(&err)
            )));
            return None;
        }
    };
    for index in 0..model.instances.len() {
        if let Some(snapshot) = cache.load_snapshot(&model.instances[index].name) {
            apply_snapshot(model, index, snapshot);
        }
        let since = model.now.date_naive() - chrono::Duration::days(DAY_COUNTS_KEPT_DAYS);
        for (dag_id, zone, day, counts) in
            cache.recent_day_counts(&model.instances[index].name, since)
        {
            model.instances[index]
                .week
                .apply_counts(dag_id, zone, day, counts, true);
        }
    }
    Some(cache)
}

/// Writes the day counts of an answer for a day that has settled. An open day
/// is not written: its counts still change.
pub fn save_day_counts(cache: &Cache, model: &Model, index: usize, body: &ResponseBody) {
    let ResponseBody::DayCounts {
        dag_id,
        day,
        zone,
        counts,
        finished: true,
    } = body
    else {
        return;
    };
    let Some(instance) = model.instances.get(index) else {
        return;
    };
    if let Err(err) = cache.put_day_counts(&instance.name, dag_id, *zone, *day, *counts) {
        debug_log(&format!(
            "could not save day counts for {}: {err:#}",
            instance.name
        ));
    }
}

/// Writes the instance's current data. Failures only go to the debug log:
/// the cache is a convenience and the next refresh tries again.
pub fn save(cache: &Cache, model: &Model, index: usize) {
    let Some(instance) = model.instances.get(index) else {
        return;
    };
    let Some(at) = instance.last_refreshed else {
        return;
    };
    if let Err(err) = cache.save_snapshot(
        &instance.name,
        &instance.dags,
        &instance.recent_runs,
        &instance.import_errors,
        at,
    ) {
        debug_log(&format!(
            "could not save cache for {}: {err:#}",
            instance.name
        ));
    }
}

fn short_reason(err: &anyhow::Error) -> String {
    let reason = err.root_cause().to_string();
    let first_line = reason.lines().next().unwrap_or_default();
    let mut short: String = first_line.chars().take(60).collect();
    if first_line.chars().count() > 60 {
        short.push('…');
    }
    short
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use chrono::{TimeZone, Utc};
    use std::collections::HashMap;

    fn model() -> Model {
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a:1\n    username: u\n    password: p\n  - name: b\n    kind: airflow\n    url: http://b:1\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        Model::from_config(&config, chrono_tz::Tz::UTC)
    }

    fn dag(id: &str) -> crate::airflow::types::Dag {
        serde_json::from_value(serde_json::json!({
            "dag_id": id, "is_paused": false, "fileloc": "/x.py", "file_token": "t",
        }))
        .unwrap()
    }

    #[test]
    fn saved_data_fills_the_matching_instance_at_startup() {
        let dir = tempfile::tempdir().unwrap();
        let at = Utc.with_ymd_and_hms(2026, 11, 28, 7, 0, 0).unwrap();
        Cache::open(dir.path())
            .unwrap()
            .save_snapshot("b", &[dag("x")], &HashMap::new(), &[], at)
            .unwrap();
        let mut m = model();
        assert!(open_and_load(&mut m, dir.path()).is_some());
        assert!(m.instances[0].dags.is_empty() && !m.instances[0].cached);
        assert_eq!(m.instances[1].dags.len(), 1);
        assert!(m.instances[1].cached && m.instances[1].stale);
        assert!(m.ui.toasts.is_empty());
    }

    #[test]
    fn a_finished_day_is_written_and_read_back_at_startup_but_an_open_day_is_not() {
        let dir = tempfile::tempdir().unwrap();
        let cache = Cache::open(dir.path()).unwrap();
        let day = |d| chrono::NaiveDate::from_ymd_opt(2026, 11, d).unwrap();
        let answer = |d, finished| ResponseBody::DayCounts {
            dag_id: "busy".into(),
            day: day(d),
            zone: chrono_tz::Tz::UTC,
            counts: crate::cache::DayCounts {
                total: 720,
                failed: 2,
            },
            finished,
        };
        let mut m = model();
        m.now = Utc.with_ymd_and_hms(2026, 11, 28, 9, 0, 0).unwrap();
        save_day_counts(&cache, &m, 1, &answer(26, true));
        save_day_counts(&cache, &m, 1, &answer(27, false));
        drop(cache);
        assert!(open_and_load(&mut m, dir.path()).is_some());
        assert!(m.instances[0].week.counts.is_empty(), "stored for b only");
        let counts = &m.instances[1].week.counts;
        let key = |d| ("busy".to_string(), chrono_tz::Tz::UTC, day(d));
        assert!(counts[&key(26)].finished);
        assert_eq!(counts[&key(26)].counts.failed, 2);
        assert!(!counts.contains_key(&key(27)));
    }

    #[test]
    fn unusable_cache_gives_one_toast_and_no_cache() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("cache.db"), b"this is not sqlite at all").unwrap();
        let mut m = model();
        assert!(open_and_load(&mut m, dir.path()).is_none());
        assert_eq!(m.ui.toasts.len(), 1);
        assert!(
            m.ui.toasts[0].message.starts_with("Cache unavailable: "),
            "{}",
            m.ui.toasts[0].message
        );
    }

    #[test]
    fn save_then_load_round_trips_the_instance() {
        let dir = tempfile::tempdir().unwrap();
        let cache = Cache::open(dir.path()).unwrap();
        let mut m = model();
        m.instances[0].dags = vec![dag("x")];
        save(&cache, &m, 0);
        assert!(cache.load_snapshot("a").is_none(), "nothing loaded yet");
        m.instances[0].last_refreshed = Some(Utc.with_ymd_and_hms(2026, 11, 28, 7, 0, 0).unwrap());
        save(&cache, &m, 0);
        assert_eq!(cache.load_snapshot("a").unwrap().dags.len(), 1);
    }

    #[test]
    fn variable_and_connection_values_never_reach_the_cache() {
        use crate::airflow::types::{Connection, Variable};
        let dir = tempfile::tempdir().unwrap();
        let cache = Cache::open(dir.path()).unwrap();
        let mut m = model();
        m.instances[0].dags = vec![dag("x")];
        m.instances[0].last_refreshed = Some(Utc.with_ymd_and_hms(2026, 11, 28, 7, 0, 0).unwrap());
        let variables = ResponseBody::Variables(vec![Variable {
            key: "api_key".into(),
            value: Some("needle-variable-value".into()),
            description: None,
        }]);
        let connection = Connection {
            connection_id: "warehouse".into(),
            conn_type: "postgres".into(),
            host: None,
            schema: None,
            login: Some("needle-login".into()),
            port: None,
            description: None,
            extra: Some("needle-extra".into()),
        };
        crate::handlers::keyboard::handle_key(
            &mut m,
            crossterm::event::KeyEvent::new(
                crossterm::event::KeyCode::Char('v'),
                crossterm::event::KeyModifiers::NONE,
            ),
        );
        crate::handlers::responses::apply(
            &mut m,
            crate::services::instance::Response {
                instance: 0,
                body: variables.clone(),
            },
        );
        save_day_counts(&cache, &m, 0, &variables);
        save_day_counts(
            &cache,
            &m,
            0,
            &ResponseBody::Connection(Box::new(connection)),
        );
        save(&cache, &m, 0);
        drop(cache);
        let mut stored = Vec::new();
        for entry in std::fs::read_dir(dir.path()).unwrap() {
            stored.extend(std::fs::read(entry.unwrap().path()).unwrap());
        }
        assert!(!stored.is_empty());
        assert!(!stored.windows(6).any(|w| w == b"needle"));
    }
}
