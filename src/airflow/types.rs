use jiff::Timestamp;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Value};

pub type MaybeTime = Option<Timestamp>;

#[derive(Clone, Debug)]
pub struct Page<T> {
    pub items: Vec<T>,
    pub total_entries: u64,
}

/// The last two days of the year 9999 read as the last time `Timestamp` holds.
/// People give a DAG with no end the end date 9999-12-31, and without this its
/// details do not load.
fn time_or_the_last<'de, D: Deserializer<'de>>(d: D) -> Result<MaybeTime, D::Error> {
    let Some(text) = Option::<String>::deserialize(d)? else {
        return Ok(None);
    };
    match text.parse() {
        Ok(time) => Ok(Some(time)),
        Err(_) if text.starts_with("9999-12-3") => Ok(Some(Timestamp::MAX)),
        Err(err) => Err(serde::de::Error::custom(err)),
    }
}

/// A missing or null flag reads as false, so one odd DAG can't fail the whole list.
fn null_is_false<'de, D: Deserializer<'de>>(d: D) -> Result<bool, D::Error> {
    Ok(Option::<bool>::deserialize(d)?.unwrap_or(false))
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Tag {
    pub name: String,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ScheduleInterval {
    Cron(String),
    Delta {
        days: i64,
        seconds: i64,
        microseconds: i64,
    },
    /// The whole object, `__type` included. Airflow's relativedelta fields vary.
    Relative(Value),
}

impl<'de> Deserialize<'de> for ScheduleInterval {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let value = Value::deserialize(d)?;
        let kind = value.get("__type").and_then(Value::as_str).unwrap_or("");
        let cron = value.get("value").and_then(Value::as_str);
        match (kind, cron) {
            ("CronExpression", Some(cron)) => Ok(Self::Cron(cron.to_string())),
            ("TimeDelta", _) => {
                let field = |name: &str| value.get(name).and_then(Value::as_i64).unwrap_or(0);
                Ok(Self::Delta {
                    days: field("days"),
                    seconds: field("seconds"),
                    microseconds: field("microseconds"),
                })
            }
            _ => Ok(Self::Relative(value)),
        }
    }
}

impl Serialize for ScheduleInterval {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let value = match self {
            Self::Cron(c) => serde_json::json!({"__type": "CronExpression", "value": c}),
            Self::Delta {
                days,
                seconds,
                microseconds,
            } => serde_json::json!({
                "__type": "TimeDelta",
                "days": days,
                "seconds": seconds,
                "microseconds": microseconds,
            }),
            Self::Relative(v) => v.clone(),
        };
        value.serialize(s)
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct Dag {
    pub dag_id: String,
    pub dag_display_name: Option<String>,
    #[serde(default, deserialize_with = "null_is_false")]
    pub is_paused: bool,
    pub is_active: Option<bool>,
    pub description: Option<String>,
    pub fileloc: String,
    pub file_token: String,
    #[serde(default)]
    pub owners: Vec<String>,
    #[serde(default)]
    pub tags: Vec<Tag>,
    pub schedule_interval: Option<ScheduleInterval>,
    pub timetable_description: Option<String>,
    pub next_dagrun: MaybeTime,
    pub next_dagrun_data_interval_start: MaybeTime,
    pub next_dagrun_data_interval_end: MaybeTime,
    pub next_dagrun_create_after: MaybeTime,
    pub has_import_errors: Option<bool>,
    pub max_active_runs: Option<i64>,
    pub max_active_tasks: Option<i64>,
    pub max_consecutive_failed_dag_runs: Option<i64>,
    pub last_parsed_time: MaybeTime,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct DagDetails {
    #[serde(flatten)]
    pub dag: Dag,
    pub timezone: Option<String>,
    pub catchup: Option<bool>,
    #[serde(default, deserialize_with = "time_or_the_last")]
    pub start_date: MaybeTime,
    #[serde(default, deserialize_with = "time_or_the_last")]
    pub end_date: MaybeTime,
    pub doc_md: Option<String>,
    #[serde(default)]
    pub params: Map<String, Value>,
    pub dag_run_timeout: Option<Value>,
    pub template_searchpath: Option<Vec<String>>,
    pub dataset_expression: Option<Value>,
    pub render_template_as_native_obj: Option<bool>,
    pub is_paused_upon_creation: Option<bool>,
    pub last_expired: MaybeTime,
    pub has_task_concurrency_limits: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct Task {
    pub task_id: String,
    pub task_display_name: Option<String>,
    pub operator_name: Option<String>,
    #[serde(default)]
    pub downstream_task_ids: Vec<String>,
    pub is_mapped: Option<bool>,
    pub trigger_rule: Option<String>,
    pub doc_md: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RunState {
    Queued,
    Running,
    Success,
    Failed,
    Unknown(String),
}

impl RunState {
    /// What a missing or null `state` becomes.
    pub fn none() -> Self {
        Self::Unknown("none".into())
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Success => "success",
            Self::Failed => "failed",
            Self::Unknown(s) => s,
        }
    }
}

impl<'de> Deserialize<'de> for RunState {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let Some(s) = Option::<String>::deserialize(d)? else {
            return Ok(Self::none());
        };
        Ok(match s.as_str() {
            "queued" => Self::Queued,
            "running" => Self::Running,
            "success" => Self::Success,
            "failed" => Self::Failed,
            _ => Self::Unknown(s),
        })
    }
}

impl Serialize for RunState {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(self.as_str())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TiState {
    Success,
    Failed,
    UpstreamFailed,
    Skipped,
    Running,
    Queued,
    Scheduled,
    UpForRetry,
    UpForReschedule,
    Deferred,
    Removed,
    Restarting,
    /// JSON `null`.
    NoStatus,
    Unknown(String),
}

impl TiState {
    pub fn as_str(&self) -> Option<&str> {
        Some(match self {
            Self::Success => "success",
            Self::Failed => "failed",
            Self::UpstreamFailed => "upstream_failed",
            Self::Skipped => "skipped",
            Self::Running => "running",
            Self::Queued => "queued",
            Self::Scheduled => "scheduled",
            Self::UpForRetry => "up_for_retry",
            Self::UpForReschedule => "up_for_reschedule",
            Self::Deferred => "deferred",
            Self::Removed => "removed",
            Self::Restarting => "restarting",
            Self::NoStatus => return None,
            Self::Unknown(s) => s,
        })
    }
}

impl<'de> Deserialize<'de> for TiState {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let Some(s) = Option::<String>::deserialize(d)? else {
            return Ok(Self::NoStatus);
        };
        Ok(match s.as_str() {
            "success" => Self::Success,
            "failed" => Self::Failed,
            "upstream_failed" => Self::UpstreamFailed,
            "skipped" => Self::Skipped,
            "running" => Self::Running,
            "queued" => Self::Queued,
            "scheduled" => Self::Scheduled,
            "up_for_retry" => Self::UpForRetry,
            "up_for_reschedule" => Self::UpForReschedule,
            "deferred" => Self::Deferred,
            "removed" => Self::Removed,
            "restarting" => Self::Restarting,
            _ => Self::Unknown(s),
        })
    }
}

impl Serialize for TiState {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self.as_str() {
            Some(v) => s.serialize_str(v),
            None => s.serialize_none(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct DagRun {
    pub dag_id: String,
    pub dag_run_id: String,
    pub logical_date: MaybeTime,
    pub data_interval_start: MaybeTime,
    pub data_interval_end: MaybeTime,
    pub start_date: MaybeTime,
    pub end_date: MaybeTime,
    #[serde(default = "RunState::none")]
    pub state: RunState,
    pub run_type: String,
    pub external_trigger: Option<bool>,
    pub conf: Option<Value>,
    pub note: Option<String>,
    pub last_scheduling_decision: MaybeTime,
}

/// One task instance a clear covers. A mapped task appears once per instance,
/// with no map index.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct TiRef {
    pub dag_id: String,
    pub dag_run_id: String,
    pub task_id: String,
    #[serde(default)]
    pub execution_date: Option<Timestamp>,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct TaskInstance {
    pub dag_id: String,
    pub dag_run_id: String,
    pub task_id: String,
    pub map_index: i64,
    pub rendered_map_index: Option<String>,
    pub state: TiState,
    pub try_number: u32,
    pub max_tries: Option<u32>,
    #[serde(default)]
    pub queued_when: MaybeTime,
    pub start_date: MaybeTime,
    pub end_date: MaybeTime,
    pub duration: Option<f64>,
    pub operator: Option<String>,
    pub hostname: Option<String>,
    pub unixname: Option<String>,
    pub pid: Option<i64>,
    pub pool: Option<String>,
    pub pool_slots: Option<i64>,
    pub queue: Option<String>,
    pub priority_weight: Option<i64>,
    pub executor: Option<String>,
    pub executor_config: Option<String>,
    pub note: Option<String>,
    pub rendered_fields: Option<Value>,
    pub trigger: Option<Value>,
    pub triggerer_job: Option<Value>,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct ImportError {
    pub filename: String,
    pub stack_trace: String,
    pub timestamp: MaybeTime,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct DagWarning {
    pub warning_type: String,
    pub message: String,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct EventLog {
    pub when: MaybeTime,
    pub task_id: Option<String>,
    pub run_id: Option<String>,
    pub map_index: Option<i64>,
    pub try_number: Option<i64>,
    pub event: String,
    pub owner: Option<String>,
    pub extra: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Deserialize, Serialize)]
pub struct Variable {
    pub key: String,
    pub value: Option<String>,
    pub description: Option<String>,
}

#[derive(Clone, PartialEq, Eq, Hash, Deserialize, Serialize)]
pub struct Connection {
    pub connection_id: String,
    pub conn_type: String,
    pub host: Option<String>,
    pub schema: Option<String>,
    pub login: Option<String>,
    pub port: Option<i64>,
    pub description: Option<String>,
    pub extra: Option<String>,
}

/// Leaves out `extra`, which can hold secrets that Airflow did not hide.
impl std::fmt::Debug for Connection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Connection")
            .field("connection_id", &self.connection_id)
            .field("conn_type", &self.conn_type)
            .field("host", &self.host)
            .field("schema", &self.schema)
            .field("login", &self.login)
            .field("port", &self.port)
            .field("description", &self.description)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct XComEntry {
    pub key: String,
    pub value: Option<Value>,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct LogChunk {
    pub content: String,
    pub continuation_token: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Version {
    pub version: String,
}

#[derive(Deserialize)]
struct RawHealth {
    scheduler: Option<RawComponent>,
}

#[derive(Deserialize)]
struct RawComponent {
    status: Option<String>,
}

/// Reads and writes the nested `{"scheduler": {"status": …}}` shape.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(from = "RawHealth")]
pub struct Health {
    pub scheduler_status: Option<String>,
}

impl Serialize for Health {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        serde_json::json!({"scheduler": {"status": self.scheduler_status}}).serialize(s)
    }
}

impl From<RawHealth> for Health {
    fn from(raw: RawHealth) -> Self {
        Self {
            scheduler_status: raw.scheduler.and_then(|s| s.status),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DAGS: &str = include_str!("../../tests/fixtures/v1/dags.json");
    const DETAILS: &str =
        include_str!("../../tests/fixtures/v1/dag_details_manual_with_params.json");
    const TI: &str = include_str!("../../tests/fixtures/v1/task_instance_failed.json");
    const LOG: &str = include_str!("../../tests/fixtures/v1/log_failed.json");
    const RUNS: &str = include_str!("../../tests/fixtures/v1/dag_runs_batch.json");
    const TIS: &str = include_str!("../../tests/fixtures/v1/task_instances_batch.json");
    const TASKS: &str = include_str!("../../tests/fixtures/v1/tasks_mapped_fanout.json");
    const EVENTS: &str = include_str!("../../tests/fixtures/v1/event_logs.json");
    const IMPORT_ERRORS: &str = include_str!("../../tests/fixtures/v1/import_errors.json");
    const VARIABLES: &str = include_str!("../../tests/fixtures/v1/variables.json");
    const CONNECTIONS: &str = include_str!("../../tests/fixtures/v1/connections.json");
    const XCOMS: &str = include_str!("../../tests/fixtures/v1/xcom_entries.json");
    const VERSION: &str = include_str!("../../tests/fixtures/v1/version.json");
    const HEALTH: &str = include_str!("../../tests/fixtures/v1/health.json");

    #[derive(Deserialize)]
    struct DagsResponse {
        dags: Vec<Dag>,
        total_entries: u64,
    }

    fn dags() -> Vec<Dag> {
        serde_json::from_str::<DagsResponse>(DAGS).unwrap().dags
    }

    fn dag(id: &str) -> Dag {
        dags().into_iter().find(|d| d.dag_id == id).unwrap()
    }

    #[test]
    fn parses_dags_fixture() {
        let r: DagsResponse = serde_json::from_str(DAGS).unwrap();
        assert_eq!(r.dags.len(), 16);
        assert_eq!(r.total_entries, 16);
        assert_eq!(
            dag("prices_every_2m").schedule_interval,
            Some(ScheduleInterval::Cron("*/2 * * * *".into()))
        );
        assert_eq!(dag("backup_nightly").tags[0].name, "backup");
        assert!(dag("backup_nightly").next_dagrun.is_some());
    }

    #[test]
    fn parses_timedelta_schedule() {
        assert_eq!(
            dag("cleanup_daily").schedule_interval,
            Some(ScheduleInterval::Delta {
                days: 1,
                seconds: 0,
                microseconds: 0
            })
        );
    }

    #[test]
    fn parses_null_schedule() {
        assert_eq!(dag("manual_with_params").schedule_interval, None);
    }

    #[test]
    fn relative_delta_schedule_keeps_raw_value() {
        let s: ScheduleInterval =
            serde_json::from_str(r#"{"__type":"RelativeDelta","months":1}"#).unwrap();
        assert!(matches!(s, ScheduleInterval::Relative(_)));
    }

    #[test]
    fn parses_dag_details_params() {
        let d: DagDetails = serde_json::from_str(DETAILS).unwrap();
        assert_eq!(d.dag.dag_id, "manual_with_params");
        assert_eq!(d.dag.schedule_interval, None);
        assert_eq!(d.dag.max_active_runs, Some(16));
        assert_eq!(d.params.len(), 5);
        for (key, p) in &d.params {
            assert!(p.get("schema").is_some(), "{key}");
        }
    }

    #[test]
    fn parses_task_instance_fixture() {
        let ti: TaskInstance = serde_json::from_str(TI).unwrap();
        assert_eq!(ti.state, TiState::Failed);
        assert!(ti.try_number >= 1);
        assert!(ti.rendered_fields.is_some());
        assert_eq!(ti.map_index, -1);
        assert_eq!(ti.task_id, "load_rows");
    }

    #[test]
    fn null_state_is_no_status() {
        let s: TiState = serde_json::from_str("null").unwrap();
        assert_eq!(s, TiState::NoStatus);
    }

    #[test]
    fn unknown_state_parses_to_unknown() {
        let s: TiState = serde_json::from_str("\"zombie\"").unwrap();
        assert_eq!(s, TiState::Unknown("zombie".into()));
        let r: RunState = serde_json::from_str("\"zombie\"").unwrap();
        assert_eq!(r, RunState::Unknown("zombie".into()));
    }

    #[test]
    fn known_states_round_trip() {
        for name in [
            "success",
            "failed",
            "upstream_failed",
            "skipped",
            "running",
            "queued",
            "scheduled",
            "up_for_retry",
            "up_for_reschedule",
            "deferred",
            "removed",
            "restarting",
        ] {
            let json = format!("\"{name}\"");
            let s: TiState = serde_json::from_str(&json).unwrap();
            assert!(!matches!(s, TiState::Unknown(_)), "{name}");
            assert_eq!(serde_json::to_string(&s).unwrap(), json);
        }
        assert_eq!(serde_json::to_string(&TiState::NoStatus).unwrap(), "null");
    }

    #[test]
    fn missing_post_2_8_fields_default() {
        let json = r#"{"dag_id":"d","dag_run_id":"r","task_id":"t","map_index":-1,
            "state":"running","try_number":1}"#;
        let ti: TaskInstance = serde_json::from_str(json).unwrap();
        assert_eq!(ti.rendered_map_index, None);
        assert_eq!(ti.executor, None);
        assert_eq!(ti.state, TiState::Running);
    }

    #[test]
    fn a_missing_or_null_is_paused_reads_as_not_paused() {
        let base = r#""dag_id":"d","fileloc":"/d.py","file_token":"t""#;
        for json in [
            format!("{{{base}}}"),
            format!(r#"{{{base},"is_paused":null}}"#),
        ] {
            let dag: Dag = serde_json::from_str(&json).unwrap_or_else(|e| panic!("{json}: {e}"));
            assert!(!dag.is_paused);
        }
        let list: Vec<Dag> = serde_json::from_str(&format!(
            r#"[{{{base},"is_paused":null}},{{{base},"is_paused":true}}]"#
        ))
        .unwrap();
        assert!(list[1].is_paused);
    }

    #[test]
    fn parses_log_chunk_json() {
        let c: LogChunk = serde_json::from_str(LOG).unwrap();
        assert!(!c.content.is_empty());
        assert!(c.continuation_token.is_some());
    }

    #[test]
    fn parses_dag_runs_batch() {
        #[derive(Deserialize)]
        struct R {
            dag_runs: Vec<DagRun>,
        }
        let r: R = serde_json::from_str(RUNS).unwrap();
        assert!(!r.dag_runs.is_empty());
        assert!(r.dag_runs.iter().any(|r| r.state == RunState::Success));
        assert!(r.dag_runs.iter().any(|r| r.state == RunState::Failed));
        assert_eq!(r.dag_runs[0].run_type, "scheduled");
    }

    #[test]
    fn parses_task_instances_batch() {
        #[derive(Deserialize)]
        struct R {
            task_instances: Vec<TaskInstance>,
        }
        let r: R = serde_json::from_str(TIS).unwrap();
        assert!(!r.task_instances.is_empty());
    }

    #[test]
    fn task_instance_reads_queued_when() {
        #[derive(Deserialize)]
        struct R {
            task_instances: Vec<TaskInstance>,
        }
        let tis = serde_json::from_str::<R>(TIS).unwrap().task_instances;
        assert_eq!(
            tis[0].queued_when,
            Some("2026-11-29T04:22:58.513927Z".parse().unwrap())
        );
    }

    #[test]
    fn parses_tasks() {
        #[derive(Deserialize)]
        struct R {
            tasks: Vec<Task>,
        }
        let r: R = serde_json::from_str(TASKS).unwrap();
        assert_eq!(r.tasks[0].task_id, "process");
        assert_eq!(r.tasks[0].is_mapped, Some(true));
    }

    #[test]
    fn parses_small_resources() {
        #[derive(Deserialize)]
        struct E {
            event_logs: Vec<EventLog>,
        }
        #[derive(Deserialize)]
        struct I {
            import_errors: Vec<ImportError>,
        }
        #[derive(Deserialize)]
        struct V {
            variables: Vec<Variable>,
        }
        #[derive(Deserialize)]
        struct C {
            connections: Vec<Connection>,
        }
        #[derive(Deserialize)]
        struct X {
            xcom_entries: Vec<XComEntry>,
        }
        let e: E = serde_json::from_str(EVENTS).unwrap();
        assert!(!e.event_logs.is_empty());
        let i: I = serde_json::from_str(IMPORT_ERRORS).unwrap();
        assert!(i.import_errors[0].filename.ends_with("broken_dag.py"));
        let keys: Vec<String> = serde_json::from_str::<V>(VARIABLES)
            .unwrap()
            .variables
            .into_iter()
            .map(|v| v.key)
            .collect();
        assert_eq!(
            keys,
            [
                "reports_sites",
                "season_end",
                "demo_api_key",
                "alert_channel"
            ]
        );
        let conns = serde_json::from_str::<C>(CONNECTIONS).unwrap().connections;
        assert_eq!(conns.len(), 3);
        let x: X = serde_json::from_str(XCOMS).unwrap();
        assert_eq!(x.xcom_entries[0].key, "return_value");
        let v: Version = serde_json::from_str(VERSION).unwrap();
        assert_eq!(v.version, "2.10.1");
        let h: Health = serde_json::from_str(HEALTH).unwrap();
        assert_eq!(h.scheduler_status.as_deref(), Some("healthy"));
    }

    fn round_trip<T>(value: &T)
    where
        T: Serialize + serde::de::DeserializeOwned + PartialEq + std::fmt::Debug,
    {
        let json = serde_json::to_string(value).unwrap();
        let back: T = serde_json::from_str(&json).unwrap();
        assert_eq!(&back, value);
    }

    #[test]
    fn schedule_interval_variants_round_trip() {
        round_trip(&ScheduleInterval::Cron("*/2 * * * *".into()));
        round_trip(&ScheduleInterval::Delta {
            days: 1,
            seconds: 30,
            microseconds: 5,
        });
        round_trip(&ScheduleInterval::Relative(
            serde_json::json!({"__type":"RelativeDelta","months":1}),
        ));
    }

    #[test]
    fn dags_round_trip() {
        for d in dags() {
            round_trip(&d);
        }
    }

    #[test]
    fn dag_details_round_trip() {
        for src in [
            DETAILS,
            include_str!("../../tests/fixtures/v1/dag_details_reports_ingest.json"),
        ] {
            let d: DagDetails = serde_json::from_str(src).unwrap();
            round_trip(&d);
        }
    }

    #[test]
    fn dag_runs_round_trip() {
        #[derive(Deserialize)]
        struct R {
            dag_runs: Vec<DagRun>,
        }
        for r in serde_json::from_str::<R>(RUNS).unwrap().dag_runs {
            round_trip(&r);
        }
    }

    #[test]
    fn task_instances_round_trip() {
        #[derive(Deserialize)]
        struct R {
            task_instances: Vec<TaskInstance>,
        }
        for ti in serde_json::from_str::<R>(TIS).unwrap().task_instances {
            round_trip(&ti);
        }
        round_trip(&serde_json::from_str::<TaskInstance>(TI).unwrap());
    }

    #[test]
    fn import_errors_round_trip() {
        #[derive(Deserialize)]
        struct I {
            import_errors: Vec<ImportError>,
        }
        for e in serde_json::from_str::<I>(IMPORT_ERRORS)
            .unwrap()
            .import_errors
        {
            round_trip(&e);
        }
    }

    #[test]
    fn health_reads_back_what_it_writes() {
        let h: Health = serde_json::from_str(HEALTH).unwrap();
        round_trip(&h);
        round_trip(&Health {
            scheduler_status: None,
        });
        let json = serde_json::to_value(&h).unwrap();
        assert_eq!(json["scheduler"]["status"], "healthy");
    }

    #[test]
    fn cron_without_string_value_falls_back_to_relative() {
        let s: ScheduleInterval = serde_json::from_str(r#"{"__type":"CronExpression"}"#).unwrap();
        assert!(matches!(s, ScheduleInterval::Relative(_)));
        let s: ScheduleInterval =
            serde_json::from_str(r#"{"__type":"CronExpression","value":5}"#).unwrap();
        assert!(matches!(s, ScheduleInterval::Relative(_)));
    }

    #[test]
    fn missing_or_null_run_state_is_unknown_none() {
        let base = r#""dag_id":"d","dag_run_id":"r","run_type":"manual""#;
        for extra in ["", r#","state":null"#] {
            let run: DagRun = serde_json::from_str(&format!("{{{base}{extra}}}")).unwrap();
            assert_eq!(run.state, RunState::Unknown("none".into()));
        }
    }

    #[test]
    fn a_dag_that_ends_in_the_last_year_there_is_still_reads() {
        for end in [
            "9999-12-31T00:00:00+00:00",
            "9999-12-31T23:59:59.999999+00:00",
        ] {
            let details: DagDetails = serde_json::from_value(serde_json::json!({
                "dag_id": "d", "is_paused": false, "fileloc": "/d.py", "file_token": "t",
                "start_date": "2026-01-01T00:00:00+00:00", "end_date": end,
            }))
            .unwrap();
            assert_eq!(details.end_date, Some(jiff::Timestamp::MAX), "{end}");
            assert_eq!(details.start_date, "2026-01-01T00:00:00Z".parse().ok());
        }
    }

    #[test]
    fn a_dag_date_that_is_not_a_time_is_an_error() {
        let details = |end: serde_json::Value| {
            serde_json::from_value::<DagDetails>(serde_json::json!({
                "dag_id": "d", "is_paused": false, "fileloc": "/d.py", "file_token": "t",
                "end_date": end,
            }))
        };
        assert!(details("soon".into()).is_err());
        assert_eq!(details(serde_json::Value::Null).unwrap().end_date, None);
    }
}
