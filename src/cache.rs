use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::time::{Duration, Instant};

use crate::logic::zone::Tz;
use anyhow::Result;
use jiff::Timestamp;
use jiff::civil::Date;
use rusqlite::{Connection, OptionalExtension, params};

use crate::airflow::types::{Dag, DagRun, ImportError};

const SCHEMA_VERSION: i64 = 2;

pub struct Cache {
    conn: Connection,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Snapshot {
    pub dags: Vec<Dag>,
    pub recent: HashMap<String, Vec<DagRun>>,
    pub import_errors: Vec<ImportError>,
    pub at: Timestamp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DayCounts {
    pub total: u64,
    pub failed: u64,
}

/// Creates `dir` owner-only if it is missing, but leaves an existing folder as it is, since
/// `--cache-dir` can name any folder. `cache.db` is always owner-only, and SQLite gives its
/// journal files the mode of the database file.
fn make_private(dir: &Path) -> std::io::Result<std::path::PathBuf> {
    use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)?;
    let path = dir.join("cache.db");
    let file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .open(&path)?;
    file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    Ok(path)
}

impl Cache {
    /// Opens `dir/cache.db`, creating it. A file written by another schema
    /// version is emptied. A file that isn't a database is an error.
    /// The folder and the file are private to the user: a snapshot holds run confs.
    pub fn open(dir: &Path) -> Result<Cache> {
        let path = make_private(dir)?;
        let conn = Connection::open(path)?;
        conn.execute(
            "CREATE TABLE IF NOT EXISTS meta (version INTEGER NOT NULL)",
            [],
        )?;
        let version: Option<i64> = conn
            .query_row("SELECT version FROM meta LIMIT 1", [], |r| r.get(0))
            .optional()?;
        if version != Some(SCHEMA_VERSION) {
            conn.execute_batch(
                "DROP TABLE IF EXISTS snapshots;
                 DROP TABLE IF EXISTS day_counts;
                 DELETE FROM meta;
                 CREATE TABLE snapshots (
                     instance TEXT PRIMARY KEY,
                     at TEXT NOT NULL,
                     dags TEXT NOT NULL,
                     recent TEXT NOT NULL,
                     import_errors TEXT NOT NULL
                 );
                 CREATE TABLE day_counts (
                     instance TEXT NOT NULL,
                     dag_id TEXT NOT NULL,
                     zone TEXT NOT NULL,
                     day TEXT NOT NULL,
                     total INTEGER NOT NULL,
                     failed INTEGER NOT NULL,
                     PRIMARY KEY (instance, dag_id, zone, day)
                 );",
            )?;
            conn.execute("INSERT INTO meta (version) VALUES (?1)", [SCHEMA_VERSION])?;
        }
        conn.execute("CREATE TABLE IF NOT EXISTS splash (day TEXT NOT NULL)", [])?;
        Ok(Cache { conn })
    }

    /// The local day the splash last showed.
    pub fn splash_day(&self) -> Option<Date> {
        let day: String = self
            .conn
            .query_row("SELECT day FROM splash LIMIT 1", [], |r| r.get(0))
            .ok()?;
        day.parse().ok()
    }

    /// Saves `day` as the day the splash last showed.
    pub fn set_splash_day(&self, day: Date) -> Result<()> {
        self.conn.execute("DELETE FROM splash", [])?;
        self.conn.execute(
            "INSERT INTO splash (day) VALUES (?1)",
            [day.strftime("%Y-%m-%d").to_string()],
        )?;
        Ok(())
    }

    pub fn save_snapshot(
        &self,
        instance: &str,
        dags: &[Dag],
        recent: &HashMap<String, Vec<DagRun>>,
        import_errors: &[ImportError],
        at: Timestamp,
    ) -> Result<()> {
        self.conn.execute(
            "INSERT OR REPLACE INTO snapshots (instance, at, dags, recent, import_errors)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                instance,
                at.to_string(),
                serde_json::to_string(dags)?,
                serde_json::to_string(recent)?,
                serde_json::to_string(import_errors)?,
            ],
        )?;
        Ok(())
    }

    /// `None` when there is no snapshot or it can't be read back.
    pub fn load_snapshot(&self, instance: &str) -> Option<Snapshot> {
        let (at, dags, recent, import_errors): (String, String, String, String) = self
            .conn
            .query_row(
                "SELECT at, dags, recent, import_errors FROM snapshots WHERE instance = ?1",
                [instance],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .ok()?;
        Some(Snapshot {
            at: at.parse().ok()?,
            dags: serde_json::from_str(&dags).ok()?,
            recent: serde_json::from_str(&recent).ok()?,
            import_errors: serde_json::from_str(&import_errors).ok()?,
        })
    }

    /// `zone` is the zone the day's edges were cut in; the same date has other counts in another zone.
    pub fn put_day_counts(
        &self,
        instance: &str,
        dag_id: &str,
        zone: Tz,
        day: Date,
        c: DayCounts,
    ) -> Result<()> {
        self.conn.execute(
            "INSERT OR REPLACE INTO day_counts (instance, dag_id, zone, day, total, failed)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                instance,
                dag_id,
                zone.name(),
                day.to_string(),
                c.total as i64,
                c.failed as i64
            ],
        )?;
        Ok(())
    }

    pub fn day_counts(
        &self,
        instance: &str,
        dag_id: &str,
        zone: Tz,
        day: Date,
    ) -> Option<DayCounts> {
        self.conn
            .query_row(
                "SELECT total, failed FROM day_counts
                 WHERE instance = ?1 AND dag_id = ?2 AND zone = ?3 AND day = ?4",
                params![instance, dag_id, zone.name(), day.to_string()],
                |r| {
                    Ok(DayCounts {
                        total: r.get::<_, i64>(0)? as u64,
                        failed: r.get::<_, i64>(1)? as u64,
                    })
                },
            )
            .ok()
    }

    /// Every stored day of the instance from `since` on, as `(dag id, zone, day, counts)`.
    pub fn recent_day_counts(
        &self,
        instance: &str,
        since: Date,
    ) -> Vec<(String, Tz, Date, DayCounts)> {
        let Ok(mut stmt) = self.conn.prepare(
            "SELECT dag_id, zone, day, total, failed FROM day_counts
             WHERE instance = ?1 AND day >= ?2",
        ) else {
            return Vec::new();
        };
        let rows = stmt.query_map(params![instance, since.to_string()], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, i64>(4)?,
            ))
        });
        let Ok(rows) = rows else {
            return Vec::new();
        };
        rows.flatten()
            .filter_map(|(dag, zone, day, total, failed)| {
                Some((
                    dag,
                    zone.parse::<Tz>().ok()?,
                    day.parse::<Date>().ok()?,
                    DayCounts {
                        total: total as u64,
                        failed: failed as u64,
                    },
                ))
            })
            .collect()
    }
}

const MIN_GAP: Duration = Duration::from_secs(1);

/// Decides when each instance's snapshot is written: at most once per second
/// per instance. A change made inside that second is saved once it has passed.
#[derive(Default)]
pub struct SaveQueue {
    dirty: HashSet<usize>,
    last: HashMap<usize, Instant>,
}

impl SaveQueue {
    pub fn new() -> SaveQueue {
        SaveQueue::default()
    }

    pub fn mark(&mut self, instance: usize) {
        self.dirty.insert(instance);
    }

    /// Every marked instance, gap or not. For the last save before quitting.
    pub fn take_all(&mut self) -> Vec<usize> {
        let mut all: Vec<usize> = self.dirty.drain().collect();
        all.sort_unstable();
        all
    }

    /// The instances to save now. Each is returned once per mark.
    pub fn due(&mut self, now: Instant) -> Vec<usize> {
        let mut due: Vec<usize> = self
            .dirty
            .iter()
            .copied()
            .filter(|i| {
                self.last
                    .get(i)
                    .is_none_or(|t| now.saturating_duration_since(*t) >= MIN_GAP)
            })
            .collect();
        due.sort_unstable();
        for i in &due {
            self.dirty.remove(i);
            self.last.insert(*i, now);
        }
        due
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logic::zone::{date, instant};

    fn dag(id: &str) -> Dag {
        serde_json::from_value(serde_json::json!({
            "dag_id": id, "is_paused": false, "fileloc": "/x.py", "file_token": "t",
            "tags": [{"name": "etl"}],
        }))
        .unwrap()
    }

    fn run(dag_id: &str, id: &str) -> DagRun {
        serde_json::from_value(serde_json::json!({
            "dag_id": dag_id, "dag_run_id": id, "run_type": "scheduled", "state": "failed",
            "logical_date": "2026-11-28T01:00:00Z",
        }))
        .unwrap()
    }

    fn mode(path: &Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    fn day(d: u32) -> Date {
        date(2026, 12, d)
    }

    #[test]
    fn splash_day_is_none_in_a_new_cache() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(Cache::open(dir.path()).unwrap().splash_day(), None);
    }

    #[test]
    fn splash_day_survives_a_reopen() {
        let dir = tempfile::tempdir().unwrap();
        Cache::open(dir.path())
            .unwrap()
            .set_splash_day(day(9))
            .unwrap();
        assert_eq!(Cache::open(dir.path()).unwrap().splash_day(), Some(day(9)));
    }

    #[test]
    fn set_splash_day_replaces_the_day() {
        let dir = tempfile::tempdir().unwrap();
        let cache = Cache::open(dir.path()).unwrap();
        cache.set_splash_day(day(8)).unwrap();
        cache.set_splash_day(day(9)).unwrap();
        assert_eq!(cache.splash_day(), Some(day(9)));
    }

    #[test]
    fn a_new_cache_only_its_owner_can_read() {
        let dir = tempfile::tempdir().unwrap();
        let cache_dir = dir.path().join("airbud");
        Cache::open(&cache_dir).unwrap();
        assert_eq!(mode(&cache_dir), 0o700);
        assert_eq!(mode(&cache_dir.join("cache.db")), 0o600);
    }

    #[test]
    fn an_old_cache_file_that_others_can_read_is_made_private_and_its_folder_kept() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let cache_dir = dir.path().join("airbud");
        Cache::open(&cache_dir).unwrap();
        let db = cache_dir.join("cache.db");
        std::fs::set_permissions(&db, std::fs::Permissions::from_mode(0o644)).unwrap();
        std::fs::set_permissions(&cache_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        Cache::open(&cache_dir).unwrap();
        assert_eq!(mode(&cache_dir), 0o755);
        assert_eq!(mode(&db), 0o600);
    }

    fn at() -> Timestamp {
        instant(2026, 11, 28, 7, 0, 0)
    }

    #[test]
    fn a_snapshot_time_reads_with_an_offset_or_a_z() {
        let dir = tempfile::tempdir().unwrap();
        let cache = Cache::open(dir.path()).unwrap();
        cache
            .save_snapshot("prod", &[], &HashMap::new(), &[], at())
            .unwrap();
        for text in ["2026-11-28T07:00:00+00:00", "2026-11-28T07:00:00Z"] {
            cache
                .conn
                .execute("UPDATE snapshots SET at = ?1", [text])
                .unwrap();
            assert_eq!(cache.load_snapshot("prod").unwrap().at, at(), "{text}");
        }
    }

    #[test]
    fn snapshot_round_trips() {
        let dir = tempfile::tempdir().unwrap();
        let cache = Cache::open(dir.path()).unwrap();
        let dags = vec![dag("a"), dag("b")];
        let recent = HashMap::from([("a".to_string(), vec![run("a", "r1")])]);
        let errors: Vec<ImportError> = serde_json::from_value(serde_json::json!([
            {"import_error_id": 1, "filename": "/x.py", "stack_trace": "boom",
             "timestamp": "2026-11-28T00:00:00Z"}
        ]))
        .unwrap();
        cache
            .save_snapshot("prod", &dags, &recent, &errors, at())
            .unwrap();
        let snap = Cache::open(dir.path())
            .unwrap()
            .load_snapshot("prod")
            .unwrap();
        assert_eq!(snap.dags, dags);
        assert_eq!(snap.recent, recent);
        assert_eq!(snap.import_errors, errors);
        assert_eq!(snap.at, at());
    }

    #[test]
    fn saving_again_replaces_the_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let cache = Cache::open(dir.path()).unwrap();
        let none = HashMap::new();
        cache
            .save_snapshot("prod", &[dag("a")], &none, &[], at())
            .unwrap();
        cache
            .save_snapshot("prod", &[dag("b")], &none, &[], at())
            .unwrap();
        let snap = cache.load_snapshot("prod").unwrap();
        assert_eq!(snap.dags, vec![dag("b")]);
    }

    #[test]
    fn missing_instance_returns_none() {
        let dir = tempfile::tempdir().unwrap();
        let cache = Cache::open(dir.path()).unwrap();
        cache
            .save_snapshot("prod", &[dag("a")], &HashMap::new(), &[], at())
            .unwrap();
        assert!(cache.load_snapshot("staging").is_none());
    }

    #[test]
    fn schema_change_resets_tables() {
        let dir = tempfile::tempdir().unwrap();
        let cache = Cache::open(dir.path()).unwrap();
        cache
            .save_snapshot("prod", &[dag("a")], &HashMap::new(), &[], at())
            .unwrap();
        cache
            .conn
            .execute("UPDATE meta SET version = 999", [])
            .unwrap();
        drop(cache);
        let cache = Cache::open(dir.path()).unwrap();
        assert!(cache.load_snapshot("prod").is_none());
        cache
            .save_snapshot("prod", &[dag("a")], &HashMap::new(), &[], at())
            .unwrap();
        assert!(cache.load_snapshot("prod").is_some());
    }

    #[test]
    fn unreadable_snapshot_is_none() {
        let dir = tempfile::tempdir().unwrap();
        let cache = Cache::open(dir.path()).unwrap();
        cache
            .save_snapshot("prod", &[dag("a")], &HashMap::new(), &[], at())
            .unwrap();
        cache
            .conn
            .execute("UPDATE snapshots SET dags = 'not json'", [])
            .unwrap();
        assert!(cache.load_snapshot("prod").is_none());
    }

    #[test]
    fn a_file_that_is_not_a_database_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("cache.db"), b"this is not sqlite at all").unwrap();
        assert!(Cache::open(dir.path()).is_err());
    }

    #[test]
    fn day_counts_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let cache = Cache::open(dir.path()).unwrap();
        let day = date(2026, 11, 27);
        let utc = Tz::UTC;
        assert_eq!(cache.day_counts("prod", "a", utc, day), None);
        let c = DayCounts {
            total: 24,
            failed: 3,
        };
        cache.put_day_counts("prod", "a", utc, day, c).unwrap();
        assert_eq!(cache.day_counts("prod", "a", utc, day), Some(c));
        assert_eq!(cache.day_counts("staging", "a", utc, day), None);
    }

    #[test]
    fn day_counts_are_kept_per_zone() {
        let dir = tempfile::tempdir().unwrap();
        let cache = Cache::open(dir.path()).unwrap();
        let day = date(2026, 11, 27);
        let paris: Tz = "Europe/Paris".parse().unwrap();
        let a = DayCounts {
            total: 24,
            failed: 0,
        };
        let b = DayCounts {
            total: 23,
            failed: 1,
        };
        cache.put_day_counts("prod", "a", Tz::UTC, day, a).unwrap();
        cache.put_day_counts("prod", "a", paris, day, b).unwrap();
        assert_eq!(cache.day_counts("prod", "a", Tz::UTC, day), Some(a));
        assert_eq!(cache.day_counts("prod", "a", paris, day), Some(b));
    }

    #[test]
    fn recent_day_counts_are_listed_for_one_instance() {
        let dir = tempfile::tempdir().unwrap();
        let cache = Cache::open(dir.path()).unwrap();
        let day = |d| date(2026, 11, d);
        let c = DayCounts {
            total: 5,
            failed: 0,
        };
        for (instance, d) in [("prod", 10), ("prod", 20), ("other", 21)] {
            cache
                .put_day_counts(instance, "a", Tz::UTC, day(d), c)
                .unwrap();
        }
        assert_eq!(
            cache.recent_day_counts("prod", day(15)),
            vec![("a".to_string(), Tz::UTC, day(20), c)]
        );
    }

    #[test]
    fn a_cache_from_before_zones_is_emptied() {
        let dir = tempfile::tempdir().unwrap();
        let day = date(2026, 11, 27);
        let cache = Cache::open(dir.path()).unwrap();
        cache
            .conn
            .execute("UPDATE meta SET version = 1", [])
            .unwrap();
        cache.conn.execute("DROP TABLE day_counts", []).unwrap();
        cache
            .conn
            .execute(
                "CREATE TABLE day_counts (instance TEXT NOT NULL, dag_id TEXT NOT NULL, day TEXT NOT NULL,
                 total INTEGER NOT NULL, failed INTEGER NOT NULL, PRIMARY KEY (instance, dag_id, day))",
                [],
            )
            .unwrap();
        drop(cache);
        let cache = Cache::open(dir.path()).unwrap();
        let c = DayCounts {
            total: 1,
            failed: 0,
        };
        cache.put_day_counts("prod", "a", Tz::UTC, day, c).unwrap();
        assert_eq!(cache.day_counts("prod", "a", Tz::UTC, day), Some(c));
    }

    #[test]
    fn saves_are_at_most_once_per_second_per_instance() {
        let t0 = Instant::now();
        let mut q = SaveQueue::new();
        q.mark(0);
        assert_eq!(q.due(t0), vec![0]);
        q.mark(0);
        q.mark(1);
        assert_eq!(q.due(t0 + Duration::from_millis(300)), vec![1]);
        assert_eq!(q.due(t0 + Duration::from_millis(1100)), vec![0]);
        assert!(q.due(t0 + Duration::from_secs(5)).is_empty());
    }
}
