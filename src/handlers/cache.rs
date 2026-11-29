use std::path::Path;

use crate::cache::Cache;
use crate::debug_log;
use crate::handlers::responses::apply_snapshot;
use crate::model::{Model, Toast};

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
    }
    Some(cache)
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
}
