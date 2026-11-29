use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::Result;
use chrono::{DateTime, NaiveDate, Utc};
use rusqlite::{Connection, OptionalExtension, params};

use crate::airflow::types::{Dag, DagRun, ImportError};

const SCHEMA_VERSION: i64 = 1;

pub struct Cache {
    conn: Connection,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Snapshot {
    pub dags: Vec<Dag>,
    pub recent: HashMap<String, Vec<DagRun>>,
    pub import_errors: Vec<ImportError>,
    pub at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DayCounts {
    pub total: u64,
    pub failed: u64,
}

impl Cache {
    /// Opens `dir/cache.db`, creating it. A file written by another schema
    /// version is emptied. A file that isn't a database is an error.
    pub fn open(dir: &Path) -> Result<Cache> {
        std::fs::create_dir_all(dir)?;
        let conn = Connection::open(dir.join("cache.db"))?;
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
                     day TEXT NOT NULL,
                     total INTEGER NOT NULL,
                     failed INTEGER NOT NULL,
                     PRIMARY KEY (instance, dag_id, day)
                 );",
            )?;
            conn.execute("INSERT INTO meta (version) VALUES (?1)", [SCHEMA_VERSION])?;
        }
        Ok(Cache { conn })
    }

    pub fn save_snapshot(
        &self,
        instance: &str,
        dags: &[Dag],
        recent: &HashMap<String, Vec<DagRun>>,
        import_errors: &[ImportError],
        at: DateTime<Utc>,
    ) -> Result<()> {
        self.conn.execute(
            "INSERT OR REPLACE INTO snapshots (instance, at, dags, recent, import_errors)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                instance,
                at.to_rfc3339(),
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
            at: DateTime::parse_from_rfc3339(&at).ok()?.with_timezone(&Utc),
            dags: serde_json::from_str(&dags).ok()?,
            recent: serde_json::from_str(&recent).ok()?,
            import_errors: serde_json::from_str(&import_errors).ok()?,
        })
    }

    pub fn put_day_counts(
        &self,
        instance: &str,
        dag_id: &str,
        day: NaiveDate,
        c: DayCounts,
    ) -> Result<()> {
        self.conn.execute(
            "INSERT OR REPLACE INTO day_counts (instance, dag_id, day, total, failed)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                instance,
                dag_id,
                day.to_string(),
                c.total as i64,
                c.failed as i64
            ],
        )?;
        Ok(())
    }

    pub fn day_counts(&self, instance: &str, dag_id: &str, day: NaiveDate) -> Option<DayCounts> {
        self.conn
            .query_row(
                "SELECT total, failed FROM day_counts
                 WHERE instance = ?1 AND dag_id = ?2 AND day = ?3",
                params![instance, dag_id, day.to_string()],
                |r| {
                    Ok(DayCounts {
                        total: r.get::<_, i64>(0)? as u64,
                        failed: r.get::<_, i64>(1)? as u64,
                    })
                },
            )
            .ok()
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
    use chrono::TimeZone;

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

    fn at() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 11, 28, 7, 0, 0).unwrap()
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
        let day = NaiveDate::from_ymd_opt(2026, 11, 27).unwrap();
        assert_eq!(cache.day_counts("prod", "a", day), None);
        let c = DayCounts {
            total: 24,
            failed: 3,
        };
        cache.put_day_counts("prod", "a", day, c).unwrap();
        assert_eq!(cache.day_counts("prod", "a", day), Some(c));
        assert_eq!(cache.day_counts("staging", "a", day), None);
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
