//! What the LLM summary is written from: one gather's answer for a DAG or a broken file.

use std::collections::HashMap;
use std::path::PathBuf;

use chrono::{DateTime, Utc};
use chrono_tz::Tz;

use crate::airflow::types::{
    DagDetails, DagRun, DagWarning, EventLog, ImportError, Task, TaskInstance, TiState,
};
use crate::logic::paths::SourceMap;

/// One part of a gather. The `Err` is a short reason, written into the text as
/// `couldn't load (REASON)`.
pub type Part<T> = Result<T, String>;

#[derive(Debug, Clone, PartialEq)]
pub struct LlmBundle {
    pub dag_id: String,
    pub version: Part<String>,
    pub details: DagDetails,
    pub tasks: Part<Vec<Task>>,
    /// Newest first.
    pub runs: Part<Vec<DagRun>>,
    pub tis: Part<Vec<TaskInstance>>,
    /// The newest failed run's failures first.
    pub failures: Vec<FailureDetail>,
    /// One error line per failed run that isn't a focus, keyed by run id.
    pub history_errors: HashMap<String, String>,
    pub waiting: Vec<WaitReason>,
    pub warnings: Part<Vec<DagWarning>>,
    pub events: Part<Vec<EventLog>>,
    /// Keys only.
    pub variables: Part<Vec<String>>,
    /// Ids only.
    pub connections: Part<Vec<String>>,
    pub source: Part<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct FailureDetail {
    pub run_id: String,
    pub ti: TaskInstance,
    pub tries: Part<Vec<TryLine>>,
    /// The last try's log.
    pub log: Part<String>,
    pub other_failed_map_indexes: Vec<i64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TryLine {
    pub try_number: u32,
    pub state: TiState,
    pub duration: Option<f64>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct WaitReason {
    pub task_id: String,
    /// `(name, reason)` pairs, as Airflow gives them.
    pub reasons: Part<Vec<(String, String)>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LlmBrokenFile {
    pub filename: String,
    pub version: Part<String>,
    pub variables: Part<Vec<String>>,
    pub connections: Part<Vec<String>>,
}

/// A copy for an LLM waiting to be written off the UI thread: a gather's answer,
/// and what the text takes from the app at the moment it arrived.
#[derive(Debug)]
pub struct CopyJob {
    /// The instance that answered.
    pub instance: usize,
    pub of: CopyOf,
    pub instance_name: String,
    pub mwaa: bool,
    pub tz: Tz,
    /// The display zone's name.
    pub zone: String,
    pub now: DateTime<Utc>,
    /// Where the instance keeps its DAG files.
    pub remote_root: Option<String>,
    /// The instance's DAG files on this machine.
    pub local: Option<LocalDags>,
}

#[derive(Debug)]
pub enum CopyOf {
    Dag {
        bundle: Box<LlmBundle>,
        web_url: Option<String>,
        /// The DAG file's import error, when it has one.
        import_error: Option<ImportError>,
    },
    BrokenFile {
        answer: Box<LlmBrokenFile>,
        import_error: ImportError,
        /// The file's name as the DAG list shows it.
        name: String,
    },
}

/// Where an instance's DAG files are on this machine.
#[derive(Debug, Clone)]
pub struct LocalDags {
    pub map: SourceMap,
    pub dags: PathBuf,
    pub home: Option<PathBuf>,
}
