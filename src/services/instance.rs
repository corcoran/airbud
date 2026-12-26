//! One background worker per Airflow instance.
//!
//! The app sends `Request`s and gets `Response`s back; the worker holds no UI
//! data. Rules:
//! - A request whose `RequestKey` is already queued or running, in either
//!   lane, is dropped, except as the next two bullets say.
//! - A background request (`send_background`) starts only when no call is
//!   waiting for a permit. At most `MAX_BACKGROUND` run at once. A foreground
//!   request with the same key as a queued background one takes its place and
//!   starts at once. One with the same key as a started background one joins
//!   it instead of being dropped: from then on that request counts as
//!   foreground, with a `Slow` timer from this ask and `Error`, not
//!   `BackgroundError`, if it fails. An ask that comes after the request has
//!   fixed its answer is dropped.
//! - A `send_fresh` ask that finds its request started is never dropped: the
//!   request runs once more right after it answers, so the last answer the
//!   app gets was read after the ask. Any number of fresh asks during one run
//!   add one more run. A plain foreground ask only joins, and a timer tick
//!   while a request of its kind is started does nothing.
//! - At most `MAX_IN_FLIGHT` client calls run at once. Every client call takes
//!   a permit, including the per-DAG run calls inside one refresh. Those run
//!   calls line up apart from the others (`history_calls`), so any other
//!   foreground call waits for one of them to end, not for all of them.
//! - The worker starts paused. A successful `Check` unpauses it and starts a
//!   refresh at once; a failed one pauses it again.
//! - A timer sends `RefreshDagList` every `refresh` while active, every 60 s
//!   while inactive. While paused it sends `Check` every 60 s instead. The
//!   timer starts over whenever the worker is paused, unpaused, made active
//!   or made inactive. It does not fire at spawn.
//! - A DAG id whose history no refresh has fetched yet gets the last 10 runs
//!   (one call per DAG, one combined `RecentRuns`). Known DAGs get two
//!   batches: runs that ended since the last refresh (minus a 60 s overlap)
//!   and runs that are queued or running. A DAG whose history call failed
//!   stays unknown and is asked again at most once a minute, and at most 10
//!   such DAGs are asked again per refresh, so a failing call can't flood
//!   Airflow.
//! - Partial failures send their data first, then an `Error` keyed by the
//!   step: `ImportErrors` (the `DagList` carries an empty list), `DagRuns`
//!   (some per-DAG or batch calls failed) or `Failures24h`. Only a failed DAG
//!   list ends a refresh with `Error { RefreshDagList }`.
//! - `LoadDagDetails`, `LoadRuns`, `LoadGridTis` and the task instance loads
//!   (`LoadTi`, `LoadMapped`, `LoadTries`, `LoadXcom`, `LoadXcomValue`,
//!   `LoadEventLog`, `LoadDagWarnings`, `LoadLog`, `LoadSource`, `LoadFailedTask`,
//!   `LoadFailureError`, `LoadTaskError`, `LoadFirstRun`) answer one request each and never
//!   refresh by themselves. Their keys carry the DAG id (and the page, run
//!   ids or task instance), so loads for different DAGs are not duplicates. A
//!   failed load sends `Error` keyed by that request.
//! - `LoadRuns` makes one call for a page of older runs. Without `before` it
//!   makes two: the newest page in logical date order, and the runs Airflow
//!   made last. Both must succeed.
//! - `LoadToday` answers with one `Today`: one batch call for the band DAGs
//!   (failed and running runs that started since `from`, and by `to` when it
//!   is set), and for the others one call over the same window, or two when
//!   it has `since` (ended since, plus queued or running).
//! - `LoadWeekRuns` answers with one `WeekRuns`: one batch call bounded by the
//!   given DAG ids and the runs' start window, plus one for their queued runs.
//!   `LoadWeekChanges` answers with one `WeekChanges`: three batch calls bounded
//!   by the DAG ids, for runs started since, runs ended since, and queued runs.
//!   `LoadDayCounts` answers with one `DayCounts`: two `limit=1` run calls whose
//!   `total_entries` are the counts. None refreshes by itself.
//! - `LoadVariables`, `LoadConnections` and `LoadConnection` answer one
//!   request each, like the other loads. They never refresh by themselves.
//! - `MintWebLogin` answers one `WebLogin` and never refreshes by itself.
//! - `GatherForLlm` answers one `ForLlm` with every part of the LLM summary.
//!   Only a failed DAG details call sends `Error`; any other failed call
//!   becomes that part's reason. `GatherBrokenFileForLlm` answers one
//!   `BrokenFileForLlm` and never fails. Neither refreshes by itself.
//! - `SetPaused` answers one `PausedSet`, `Trigger` one `Triggered`, and
//!   `Clear` one `ClearPreview` or `Cleared`. `AddVariable`, `EditVariable`,
//!   `DeleteVariable`, `AddConnection`, `EditConnection` and
//!   `DeleteConnection` read the item first and answer one `ItemWritten` or
//!   `ItemStopped`. `MarkTask` answers one `MarkedTask`, `MarkRun` one
//!   `MarkedRun`, and `MarkPreview` one `MarkPreview`. None is ever retried or run
//!   again. A write sent in the background lane runs in the foreground. A
//!   write's key holds everything it sends, so the same change asked twice is
//!   sent once and two different changes never share a request. A worker with
//!   no writer answers `Error` with `NotAllowed` and calls nothing.
//! - `RoleCheck` answers one `RoleChecked` and never fails or retries. It is
//!   not a write, so it stays in the lane it was sent in.
//! - A foreground request other than `Check` and `RefreshDagList` that has
//!   not answered `SLOW_AFTER` after the foreground ask sends one `Slow`,
//!   always before its answer. A background request no foreground ask joined
//!   never does.
//! - Failures in the last 24 h come from one batch call and are sent as
//!   per-DAG counts. A refresh's last response is sent after its request key
//!   is freed, so the app may re-send the request at once.

use std::collections::VecDeque;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, NaiveDate, Utc};
use chrono_tz::Tz;
use tokio::sync::{Semaphore, mpsc, watch};

use crate::airflow::client::{
    AirflowClient, AirflowWriter, BatchRunQuery, ClientError, ConnectionEdit, MarkState, MarkTask,
    NewConnection, RunQuery, TiKey, WebLogin,
};
use crate::airflow::types::{
    Connection, Dag, DagDetails, DagRun, DagWarning, EventLog, ImportError, Task, TaskInstance,
    Variable, XComEntry,
};
use crate::cache::DayCounts;
use crate::config::InstanceConfig;
use crate::logic::failure::{error_summary, first_failed_task};
use crate::logic::highlight::LineRanges;
use crate::logic::startup::CheckReport;
use crate::logic::task_error::{ErrorText, read_log};
use crate::logic::week::day_bounds;
use crate::model::llm::{LlmBrokenFile, LlmBundle};

use super::gather;

pub const MAX_IN_FLIGHT: usize = 4;
/// A foreground request still unanswered this long after the ask sends `Slow`.
pub const SLOW_AFTER: Duration = Duration::from_secs(10);
const MAX_BACKGROUND: usize = 2;
const INACTIVE_REFRESH: Duration = Duration::from_secs(60);
const EVENT_LOG_LIMIT: u32 = 100;
const OVERLAP: chrono::Duration = chrono::Duration::seconds(60);
const HISTORY_RETRY_AFTER: chrono::Duration = chrono::Duration::seconds(60);
const HISTORY_RETRIES_PER_REFRESH: usize = 10;
/// Runs in the order Airflow made them, newest first. A scheduled run is made
/// when its interval ends, so this finds it even when more manual runs than
/// the limit came later in logical date. Sort the page with
/// [`crate::logic::runs::sort_newest_first`] before showing it.
pub(super) const NEWEST_MADE: &str = "-id";

#[derive(Clone, Debug)]
pub enum Request {
    Check,
    RefreshDagList,
    /// The DAG's details and its task list, for the details screen.
    LoadDagDetails {
        dag_id: String,
    },
    /// Runs of one DAG, newest first. With `before`, only runs whose logical
    /// date is earlier than it. At most 100 come back whatever `limit` says.
    LoadRuns {
        dag_id: String,
        before: Option<DateTime<Utc>>,
        limit: u32,
    },
    /// Every task instance of the given runs in one bounded call.
    LoadGridTis {
        dag_id: String,
        run_ids: Vec<String>,
    },
    /// One task instance with its rendered fields. `map_index` is `None` for an unmapped task.
    LoadTi(TiKey),
    /// Every mapped instance of a task. The key's `map_index` is not used.
    LoadMapped(TiKey),
    LoadTries(TiKey),
    /// Why the task instance has not run yet.
    LoadDeps(TiKey),
    /// The XCom keys of one task instance.
    LoadXcom(TiKey),
    LoadXcomValue(TiKey, String),
    /// The latest 100 events of the DAG.
    LoadEventLog {
        dag_id: String,
    },
    LoadDagWarnings {
        dag_id: String,
    },
    /// The whole log text of one try.
    LoadLog {
        key: TiKey,
        try_number: u32,
    },
    /// The source the DAG file had when Airflow last parsed it.
    LoadSource {
        dag_id: String,
        file_token: String,
    },
    /// The runs the Today view draws, from `from` on, and up to `to` when it
    /// is set. A band DAG (one that runs more often than a cell) gets only its
    /// failed and running runs. With `since`, the other DAGs get only what
    /// ended since then and what is still active; band DAGs are always
    /// fetched whole.
    LoadToday {
        from: DateTime<Utc>,
        to: Option<DateTime<Utc>>,
        band_dag_ids: Vec<String>,
        other_dag_ids: Vec<String>,
        since: Option<DateTime<Utc>>,
    },
    /// Every run of the given DAGs that started in `[from, to]`, for the Week
    /// tab. The DAG ids are always given: never a frequent DAG's.
    LoadWeekRuns {
        dag_ids: Vec<String>,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    },
    /// The runs of the given DAGs that started or ended since `since`, and the
    /// queued ones, for the Week tab's refresh.
    LoadWeekChanges {
        dag_ids: Vec<String>,
        since: DateTime<Utc>,
    },
    LoadVariables,
    /// One variable by key, with its value.
    LoadVariable(String),
    /// Adds a variable. Reads the key first and stops if it exists. Needs the
    /// instance's writer.
    AddVariable {
        variable: Variable,
    },
    /// Changes a variable. `opened` is what the dialog opened with; the write
    /// stops if Airflow's copy differs. Needs the instance's writer.
    EditVariable {
        opened: Variable,
        edit: crate::airflow::client::VariableEdit,
    },
    /// Deletes a variable, stopping if it differs from `opened`. Needs the
    /// instance's writer.
    DeleteVariable {
        opened: Variable,
    },
    LoadConnections,
    /// One connection by id. The list leaves out `extra`; this has it.
    LoadConnection(String),
    /// Adds a connection. Reads the id first and stops if it exists. Needs
    /// the instance's writer.
    AddConnection {
        connection: NewConnection,
    },
    /// Changes a connection. `opened` is what the dialog opened with; the
    /// write stops if Airflow's copy differs. Needs the instance's writer.
    EditConnection {
        opened: Connection,
        edit: ConnectionEdit,
    },
    /// Deletes a connection, stopping if it differs from `opened`. Needs the
    /// instance's writer.
    DeleteConnection {
        opened: Connection,
    },
    /// One run by id, to tell whether it exists.
    LoadRun {
        dag_id: String,
        run_id: String,
    },
    /// The DAG's oldest run by logical date, to tell days before it from missed days.
    LoadFirstRun {
        dag_id: String,
    },
    /// The first task that failed in one run, from one bounded batch.
    LoadFailedTask {
        dag_id: String,
        run_id: String,
    },
    /// The error line of one try of a failed task, from its log.
    LoadFailureError {
        key: TiKey,
        try_number: u32,
    },
    /// What the DAG view's error box shows for one try, from its log. Timestamps
    /// are shortened to `tz`, and frames outside `dags_root` fold into a count.
    LoadTaskError {
        key: TiKey,
        try_number: u32,
        tz: Tz,
        dags_root: Option<String>,
    },
    /// A fresh web UI login link. MWAA only.
    MintWebLogin,
    /// Pauses or unpauses one DAG. Needs the instance's writer.
    SetPaused {
        dag_id: String,
        paused: bool,
    },
    /// Starts a run of one DAG. Needs the instance's writer.
    Trigger {
        dag_id: String,
        trigger: crate::airflow::client::Trigger,
    },
    /// Clears tasks in one run, or with `dry_run` only asks which. Needs the
    /// instance's writer, because the dry run uses the write endpoint too.
    Clear {
        dag_id: String,
        clear: crate::airflow::client::Clear,
        dry_run: bool,
    },
    /// Sets one task instance's state. Needs the instance's writer.
    MarkTask {
        dag_id: String,
        mark: MarkTask,
    },
    /// Sets a run's state. Needs the instance's writer.
    MarkRun {
        dag_id: String,
        run_id: String,
        state: MarkState,
    },
    /// Asks Airflow whether the role may change `dag_id`, with a clear dry run
    /// that matches nothing. Needs the writer. Never fails and never retries.
    RoleCheck {
        dag_id: String,
    },
    /// Asks which task instances a mark of one task would touch. Changes
    /// nothing, but needs the writer, because it uses the write endpoint.
    MarkPreview {
        dag_id: String,
        run_id: String,
        task_id: String,
    },
    /// How many runs of one DAG have an interval ending on `day` in `zone`,
    /// and how many of those failed. `finished` says the day will not change
    /// any more; the answer carries it back.
    LoadDayCounts {
        dag_id: String,
        day: NaiveDate,
        zone: Tz,
        interval_minutes: i64,
        finished: bool,
    },
    /// Everything the LLM summary of one DAG needs. `focus_run` is a run the
    /// user selected; `focus_task` is the task shown first in it.
    GatherForLlm {
        dag_id: String,
        focus_run: Option<String>,
        focus_task: Option<String>,
    },
    /// The variable and connection lists for the LLM summary of a file that has
    /// an import error and no DAG.
    GatherBrokenFileForLlm {
        filename: String,
    },
}

/// What a write changes: a variable, or a connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Item {
    Variable,
    Connection,
}

/// Which write an answer is about.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ItemWrite {
    Added,
    Saved,
    Deleted,
}

/// Why a variable or connection write was not sent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Stop {
    /// An add found the key already there.
    Exists,
    /// An edit or delete found Airflow's copy different from the one opened.
    Changed,
    /// An edit or delete found the key gone.
    Gone,
    /// The read before the write failed, so nothing was sent.
    CheckFailed(ClientError),
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum RequestKey {
    Check,
    RefreshDagList,
    /// The three loads carry what tells two of them apart, so another DAG's
    /// load, or another page of runs, is not dropped as a duplicate.
    DagDetails(String),
    Runs {
        dag_id: String,
        before: Option<DateTime<Utc>>,
    },
    GridTis {
        dag_id: String,
        run_ids: Vec<String>,
    },
    Ti(TiKey),
    Mapped(TiKey),
    Tries(TiKey),
    Deps(TiKey),
    Xcom(TiKey),
    XcomValue(TiKey, String),
    EventLog(String),
    DagWarnings(String),
    Log(TiKey, u32),
    Source {
        dag_id: String,
        file_token: String,
    },
    /// What tells two Today loads apart: a changed window or band set must
    /// not be dropped as a duplicate of one still running.
    Today {
        from: DateTime<Utc>,
        to: Option<DateTime<Utc>>,
        band_dag_ids: Vec<String>,
        full: bool,
    },
    WeekChanges,
    WeekRuns {
        dag_ids: Vec<String>,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    },
    DayCounts {
        dag_id: String,
        day: NaiveDate,
        zone: Tz,
    },
    Variables,
    Variable(String),
    AddVariable {
        variable: Variable,
    },
    /// An edit and a delete hold the variable as it was opened, so the same
    /// change checked against another value is another request.
    EditVariable {
        opened: Variable,
        edit: crate::airflow::client::VariableEdit,
    },
    DeleteVariable {
        opened: Variable,
    },
    Connections,
    Connection(String),
    AddConnection {
        connection: NewConnection,
    },
    /// An edit and a delete hold the connection as it was opened, so the same
    /// change checked against another copy is another request.
    EditConnection {
        opened: Connection,
        edit: ConnectionEdit,
    },
    DeleteConnection {
        opened: Connection,
    },
    WebLogin,
    SetPaused {
        dag_id: String,
        paused: bool,
    },
    /// `body` is the request body as sent, so two different triggers never
    /// share a key.
    Trigger {
        dag_id: String,
        body: String,
    },
    Clear {
        dag_id: String,
        clear: crate::airflow::client::Clear,
    },
    ClearPreview {
        dag_id: String,
        clear: crate::airflow::client::Clear,
    },
    MarkTask {
        dag_id: String,
        mark: MarkTask,
    },
    MarkRun {
        dag_id: String,
        run_id: String,
        state: MarkState,
    },
    MarkPreview {
        dag_id: String,
        run_id: String,
        task_id: String,
    },
    Run {
        dag_id: String,
        run_id: String,
    },
    FirstRun(String),
    FailedTask {
        dag_id: String,
        run_id: String,
    },
    FailureError(TiKey, u32),
    TaskError(TiKey, u32),
    /// The DAG id only, whatever the focus, so a second ask while one runs is a duplicate.
    ForLlm(String),
    BrokenFileForLlm(String),
    /// One per instance, whatever the DAG.
    RoleCheck,
    /// The next three only label `Error` responses for one step of a refresh.
    /// No `Request` maps to them, so they are never deduped.
    ImportErrors,
    DagRuns,
    Failures24h,
}

impl Request {
    /// A request that changes Airflow, or asks the write endpoint for a dry run.
    pub fn is_write(&self) -> bool {
        matches!(
            self,
            Request::SetPaused { .. }
                | Request::Trigger { .. }
                | Request::Clear { .. }
                | Request::MarkTask { .. }
                | Request::MarkRun { .. }
                | Request::MarkPreview { .. }
                | Request::AddVariable { .. }
                | Request::EditVariable { .. }
                | Request::DeleteVariable { .. }
                | Request::AddConnection { .. }
                | Request::EditConnection { .. }
                | Request::DeleteConnection { .. }
        )
    }

    pub fn key(&self) -> RequestKey {
        match self {
            Request::Check => RequestKey::Check,
            Request::RefreshDagList => RequestKey::RefreshDagList,
            Request::LoadDagDetails { dag_id } => RequestKey::DagDetails(dag_id.clone()),
            Request::LoadRuns { dag_id, before, .. } => RequestKey::Runs {
                dag_id: dag_id.clone(),
                before: *before,
            },
            Request::LoadGridTis { dag_id, run_ids } => RequestKey::GridTis {
                dag_id: dag_id.clone(),
                run_ids: run_ids.clone(),
            },
            Request::LoadTi(k) => RequestKey::Ti(k.clone()),
            Request::LoadMapped(k) => RequestKey::Mapped(k.clone()),
            Request::LoadTries(k) => RequestKey::Tries(k.clone()),
            Request::LoadDeps(k) => RequestKey::Deps(k.clone()),
            Request::LoadXcom(k) => RequestKey::Xcom(k.clone()),
            Request::LoadXcomValue(k, name) => RequestKey::XcomValue(k.clone(), name.clone()),
            Request::LoadEventLog { dag_id } => RequestKey::EventLog(dag_id.clone()),
            Request::LoadDagWarnings { dag_id } => RequestKey::DagWarnings(dag_id.clone()),
            Request::LoadLog { key, try_number } => RequestKey::Log(key.clone(), *try_number),
            Request::LoadSource { dag_id, file_token } => RequestKey::Source {
                dag_id: dag_id.clone(),
                file_token: file_token.clone(),
            },
            Request::LoadToday {
                from,
                to,
                band_dag_ids,
                since,
                ..
            } => RequestKey::Today {
                from: *from,
                to: *to,
                band_dag_ids: band_dag_ids.clone(),
                full: since.is_none(),
            },
            Request::LoadWeekChanges { .. } => RequestKey::WeekChanges,
            Request::LoadWeekRuns {
                dag_ids, from, to, ..
            } => RequestKey::WeekRuns {
                dag_ids: dag_ids.clone(),
                from: *from,
                to: *to,
            },
            Request::LoadDayCounts {
                dag_id, day, zone, ..
            } => RequestKey::DayCounts {
                dag_id: dag_id.clone(),
                day: *day,
                zone: *zone,
            },
            Request::LoadVariables => RequestKey::Variables,
            Request::LoadVariable(key) => RequestKey::Variable(key.clone()),
            Request::AddVariable { variable } => RequestKey::AddVariable {
                variable: variable.clone(),
            },
            Request::EditVariable { opened, edit } => RequestKey::EditVariable {
                opened: opened.clone(),
                edit: edit.clone(),
            },
            Request::DeleteVariable { opened } => RequestKey::DeleteVariable {
                opened: opened.clone(),
            },
            Request::LoadConnections => RequestKey::Connections,
            Request::LoadConnection(id) => RequestKey::Connection(id.clone()),
            Request::AddConnection { connection } => RequestKey::AddConnection {
                connection: connection.clone(),
            },
            Request::EditConnection { opened, edit } => RequestKey::EditConnection {
                opened: opened.clone(),
                edit: edit.clone(),
            },
            Request::DeleteConnection { opened } => RequestKey::DeleteConnection {
                opened: opened.clone(),
            },
            Request::MintWebLogin => RequestKey::WebLogin,
            Request::SetPaused { dag_id, paused } => RequestKey::SetPaused {
                dag_id: dag_id.clone(),
                paused: *paused,
            },
            Request::Trigger { dag_id, trigger } => RequestKey::Trigger {
                dag_id: dag_id.clone(),
                body: trigger.body().to_string(),
            },
            Request::Clear {
                dag_id,
                clear,
                dry_run: true,
            } => RequestKey::ClearPreview {
                dag_id: dag_id.clone(),
                clear: clear.clone(),
            },
            Request::Clear { dag_id, clear, .. } => RequestKey::Clear {
                dag_id: dag_id.clone(),
                clear: clear.clone(),
            },
            Request::MarkTask { dag_id, mark } => RequestKey::MarkTask {
                dag_id: dag_id.clone(),
                mark: mark.clone(),
            },
            Request::MarkRun {
                dag_id,
                run_id,
                state,
            } => RequestKey::MarkRun {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                state: *state,
            },
            Request::MarkPreview {
                dag_id,
                run_id,
                task_id,
            } => RequestKey::MarkPreview {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
            },
            Request::RoleCheck { .. } => RequestKey::RoleCheck,
            Request::LoadFailedTask { dag_id, run_id } => RequestKey::FailedTask {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
            },
            Request::LoadFailureError { key, try_number } => {
                RequestKey::FailureError(key.clone(), *try_number)
            }
            Request::LoadTaskError {
                key, try_number, ..
            } => RequestKey::TaskError(key.clone(), *try_number),
            Request::LoadRun { dag_id, run_id } => RequestKey::Run {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
            },
            Request::LoadFirstRun { dag_id } => RequestKey::FirstRun(dag_id.clone()),
            Request::GatherForLlm { dag_id, .. } => RequestKey::ForLlm(dag_id.clone()),
            Request::GatherBrokenFileForLlm { filename } => {
                RequestKey::BrokenFileForLlm(filename.clone())
            }
        }
    }
}

#[derive(Clone, Debug)]
pub struct Response {
    pub instance: usize,
    pub body: ResponseBody,
}

#[derive(Clone, Debug)]
pub enum ResponseBody {
    Checked(CheckReport),
    DagList {
        dags: Vec<Dag>,
        import_errors: Vec<ImportError>,
    },
    RecentRuns(Vec<DagRun>),
    Failures24h(HashMap<String, u32>),
    DagDetails {
        details: Box<DagDetails>,
        tasks: Vec<Task>,
    },
    /// `runs` is one page in logical date order, newest first. `made_last` is
    /// beside a refresh: the runs Airflow made last, which can be older in
    /// logical date than the page, so older pages don't start from them.
    Runs {
        dag_id: String,
        runs: Vec<DagRun>,
        made_last: Vec<DagRun>,
    },
    GridTis {
        dag_id: String,
        tis: Vec<TaskInstance>,
    },
    Ti(Box<TaskInstance>),
    Mapped {
        key: TiKey,
        tis: Vec<TaskInstance>,
    },
    Tries {
        key: TiKey,
        tries: Vec<TaskInstance>,
    },
    Deps {
        key: TiKey,
        deps: Vec<(String, String)>,
    },
    Xcom {
        key: TiKey,
        entries: Vec<XComEntry>,
    },
    XcomValue {
        key: TiKey,
        entry: XComEntry,
    },
    EventLog {
        dag_id: String,
        events: Vec<EventLog>,
    },
    DagWarnings {
        dag_id: String,
        warnings: Vec<DagWarning>,
    },
    Log {
        key: TiKey,
        try_number: u32,
        text: String,
    },
    Source {
        dag_id: String,
        text: String,
    },
    /// `at` is when the worker started the fetch. Without `full`, the runs
    /// replace the band DAGs' and merge into the others'.
    Today {
        from: DateTime<Utc>,
        to: Option<DateTime<Utc>>,
        at: DateTime<Utc>,
        full: bool,
        band_dag_ids: Vec<String>,
        runs: Vec<DagRun>,
    },
    /// The runs asked for by `LoadWeekRuns`, with the window they cover and
    /// the time the worker started fetching them.
    WeekRuns {
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        at: DateTime<Utc>,
        runs: Vec<DagRun>,
    },
    /// The runs asked for by `LoadWeekChanges`, with its `since` and the time
    /// the worker started fetching them. They add to no window.
    WeekChanges {
        since: DateTime<Utc>,
        at: DateTime<Utc>,
        runs: Vec<DagRun>,
    },
    DayCounts {
        dag_id: String,
        day: NaiveDate,
        zone: Tz,
        counts: DayCounts,
        finished: bool,
    },
    /// Values are in plain text. They go to the open screen only: never to the
    /// cache or the debug log.
    Variables(Vec<Variable>),
    Variable(Variable),
    /// A variable or connection write Airflow accepted. `key` is the
    /// variable's key or the connection's id.
    ItemWritten {
        item: Item,
        key: String,
        write: ItemWrite,
    },
    /// A write that was not sent, because the read before it found the item
    /// existing, gone or changed, or failed.
    ItemStopped {
        item: Item,
        key: String,
        write: ItemWrite,
        stop: Stop,
    },
    Connections(Vec<Connection>),
    Connection(Box<Connection>),
    /// The link carries a token: `Debug` leaves it out, and it goes nowhere but the browser.
    WebLogin(WebLogin),
    /// Airflow's answer to a pause or unpause: the DAG as it now is.
    PausedSet {
        dag: Box<Dag>,
    },
    /// Airflow's answer to a trigger: the new run.
    Triggered {
        dag_id: String,
        run: Box<DagRun>,
    },
    /// The task instances a clear would cover. Nothing changed.
    ClearPreview {
        dag_id: String,
        clear: crate::airflow::client::Clear,
        tis: Vec<crate::airflow::types::TiRef>,
    },
    /// The task instances Airflow cleared.
    Cleared {
        dag_id: String,
        clear: crate::airflow::client::Clear,
        tis: Vec<crate::airflow::types::TiRef>,
    },
    /// Airflow set the task instance's state.
    MarkedTask {
        dag_id: String,
        mark: MarkTask,
    },
    /// Airflow set the run's state. `run` is the run as Airflow now has it.
    MarkedRun {
        dag_id: String,
        run: Box<DagRun>,
        state: MarkState,
    },
    /// The role check's answer: `view_only` only on a 403.
    RoleChecked {
        view_only: bool,
    },
    /// The task instances a mark of one task would touch. Nothing changed.
    MarkPreview {
        dag_id: String,
        run_id: String,
        task_id: String,
        tis: Vec<crate::airflow::types::TiRef>,
    },
    /// The run exists.
    Run {
        dag_id: String,
        run_id: String,
    },
    /// Colors for the code view's `lines`, worked out off the UI thread. The
    /// app sends this itself; the worker never does.
    Highlighted {
        lines: Vec<String>,
        highlights: Vec<LineRanges>,
    },
    /// The end of the interval of the DAG's first run. `None` when it has never run.
    FirstRun {
        dag_id: String,
        since: Option<DateTime<Utc>>,
    },
    /// The first failed task of the run and the try to read the log of, if any task failed.
    FailedTask {
        dag_id: String,
        run_id: String,
        task: Option<(TiKey, u32)>,
    },
    FailureError {
        key: TiKey,
        error: Option<String>,
    },
    /// `text`'s times are in `tz`, the zone the request named.
    TaskError {
        key: TiKey,
        try_number: u32,
        tz: Tz,
        text: ErrorText,
    },
    ForLlm(Box<LlmBundle>),
    BrokenFileForLlm(Box<LlmBrokenFile>),
    /// A copy for an LLM, written off the UI thread, and the name its toast
    /// uses. The app sends this itself; the worker never does.
    LlmText {
        text: String,
        name: String,
    },
    Error {
        request: RequestKey,
        error: ClientError,
    },
    /// An `Error` for a request sent with `send_background` that no
    /// foreground ask joined.
    BackgroundError {
        request: RequestKey,
        error: ClientError,
    },
    /// The request is still waiting on Airflow. Its answer comes later.
    Slow {
        request: RequestKey,
    },
}

pub struct WorkerHandle {
    tx: mpsc::UnboundedSender<Sent>,
    active: watch::Sender<bool>,
}

/// A request and the lane it was sent in.
struct Sent {
    request: Request,
    background: bool,
    /// The answer must be read after this ask: one that joins a started
    /// request makes it run once more.
    fresh: bool,
}

impl WorkerHandle {
    pub fn send(&self, request: Request) {
        let _ = self.tx.send(Sent {
            request,
            background: false,
            fresh: false,
        });
    }

    /// Like `send`, but an answer already being read when this arrives is not
    /// enough: the request runs once more after it. For reloads after a write.
    pub fn send_fresh(&self, request: Request) {
        let _ = self.tx.send(Sent {
            request,
            background: false,
            fresh: true,
        });
    }

    /// Like `send`, but the request waits behind foreground ones.
    pub fn send_background(&self, request: Request) {
        let _ = self.tx.send(Sent {
            request,
            background: true,
            fresh: false,
        });
    }

    pub fn set_active(&self, active: bool) {
        self.active.send_if_modified(|v| {
            let changed = *v != active;
            *v = active;
            changed
        });
    }
}

pub type Clock = Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>;

pub fn spawn_instance_worker(
    index: usize,
    cfg: InstanceConfig,
    client: Arc<dyn AirflowClient>,
    writer: Option<Arc<dyn AirflowWriter>>,
    responses: mpsc::UnboundedSender<Response>,
    refresh: Duration,
) -> WorkerHandle {
    spawn_with_clock(
        index,
        cfg,
        client,
        writer,
        responses,
        refresh,
        Arc::new(Utc::now),
    )
}

pub fn spawn_with_clock(
    index: usize,
    cfg: InstanceConfig,
    client: Arc<dyn AirflowClient>,
    writer: Option<Arc<dyn AirflowWriter>>,
    responses: mpsc::UnboundedSender<Response>,
    refresh: Duration,
    now: Clock,
) -> WorkerHandle {
    let (tx, rx) = mpsc::unbounded_channel();
    let (active_tx, active_rx) = watch::channel(false);
    let (paused, paused_rx) = watch::channel(true);
    let ctx = Arc::new(Ctx {
        index,
        cfg,
        client,
        writer,
        responses,
        permits: Semaphore::new(MAX_IN_FLIGHT),
        background_calls: Semaphore::new(MAX_BACKGROUND),
        history_calls: Semaphore::new(MAX_IN_FLIGHT),
        waiting: AtomicUsize::new(0),
        now,
        refresh: Mutex::new(RefreshState::default()),
        paused,
        requeue: tx.downgrade(),
    });
    tokio::spawn(run(ctx, rx, active_rx, paused_rx, refresh));
    WorkerHandle {
        tx,
        active: active_tx,
    }
}

pub(super) struct Ctx {
    index: usize,
    cfg: InstanceConfig,
    pub(super) client: Arc<dyn AirflowClient>,
    pub(super) writer: Option<Arc<dyn AirflowWriter>>,
    responses: mpsc::UnboundedSender<Response>,
    permits: Semaphore,
    /// Limits background client calls to `MAX_BACKGROUND` at once.
    background_calls: Semaphore,
    /// Limits how many per-DAG history calls can hold or wait for a permit.
    history_calls: Semaphore,
    /// Calls blocked on `permits` or `history_calls`.
    waiting: AtomicUsize,
    now: Clock,
    refresh: Mutex<RefreshState>,
    /// True until a `Check` succeeds, and again after one fails. The timer
    /// sends `Check` instead of a refresh while it is set.
    paused: watch::Sender<bool>,
    /// Lets a successful check start the first refresh. Weak so the worker
    /// still stops when the handle is dropped.
    requeue: mpsc::WeakUnboundedSender<Sent>,
}

#[derive(Default)]
struct RefreshState {
    /// DAG ids whose history was fetched. Ids not in here get the per-DAG
    /// fetch; the rest are refreshed in batches.
    known: HashSet<String>,
    /// DAG ids whose history fetch failed, with when they may be asked again.
    retry_at: HashMap<String, DateTime<Utc>>,
    /// Start of the last refresh whose incremental window was fetched.
    last_refresh: Option<DateTime<Utc>>,
}

impl Ctx {
    fn send(&self, body: ResponseBody) {
        let _ = self.responses.send(Response {
            instance: self.index,
            body,
        });
    }

    fn error(&self, request: RequestKey, error: ClientError) {
        self.send(ResponseBody::Error { request, error });
    }

    /// Runs one client call once a permit is free. Waiters are served in order.
    pub(super) async fn gated<T>(&self, call: impl std::future::Future<Output = T>) -> T {
        // A background call also holds one of `MAX_BACKGROUND` slots, so
        // background work never fills the main permits.
        let _slot = if BACKGROUND.try_with(|b| *b).unwrap_or(false) {
            Some(
                self.background_calls
                    .acquire()
                    .await
                    .expect("semaphore is never closed"),
            )
        } else {
            None
        };
        let permit = {
            let _waiting = Waiting::new(&self.waiting);
            self.permits
                .acquire()
                .await
                .expect("semaphore is never closed")
        };
        let _permit = permit;
        call.await
    }

    /// `gated` for a refresh's per-DAG history calls. A call gives back its permit
    /// before its history slot, so a call already waiting in `permits` goes before
    /// the next history call.
    async fn gated_history<T>(&self, call: impl std::future::Future<Output = T>) -> T {
        let slot = {
            // Counted as waiting, so no background request takes the permit between two
            // history calls.
            let _waiting = Waiting::new(&self.waiting);
            self.history_calls
                .acquire()
                .await
                .expect("semaphore is never closed")
        };
        let _slot = slot;
        self.gated(call).await
    }
}

tokio::task_local! {
    /// True inside a task that runs a background request.
    static BACKGROUND: bool;
}

struct Waiting<'a>(&'a AtomicUsize);

impl<'a> Waiting<'a> {
    fn new(count: &'a AtomicUsize) -> Self {
        count.fetch_add(1, Ordering::SeqCst);
        Waiting(count)
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Reports the key as finished even if the task panics, so the key cannot
/// stay in the in-flight set and block every later request of that kind.
struct Done {
    key: RequestKey,
    background: bool,
    tx: mpsc::UnboundedSender<Finished>,
}

struct Finished {
    key: RequestKey,
    background: bool,
}

/// What a started request's task, its `Slow` timer and later foreground
/// asks for its key share, under one lock. The timer checks `answered` and
/// sends `Slow` while it holds the lock; the task sets `answered` and reads
/// `foreground` under it just before it sends the answer. So a `Slow` reaches
/// the channel before the answer or not at all, and an ask either joins in
/// time to make the answer foreground or comes after the answer is fixed.
/// Likewise the task sets `closed` and reads `again` under the lock just after
/// it sends the answer, so `again` is either seen or refused.
#[derive(Clone, Default)]
struct Watch(Arc<Mutex<Watched>>);

#[derive(Default)]
struct Watched {
    answered: bool,
    /// Asked for in the foreground, when sent or by joining later.
    foreground: bool,
    slow_timer: Option<tokio::task::JoinHandle<()>>,
    /// The task sends the request again once it has answered.
    again: bool,
    /// The task has answered and read `again`.
    closed: bool,
}

impl Watch {
    /// Marks the request as asked for in the foreground and, unless it is a
    /// `Check` or `RefreshDagList`, starts its `Slow` timer from now. Does
    /// nothing once it is foreground or answered.
    fn ask(&self, ctx: &Arc<Ctx>, request: RequestKey) {
        let mut watched = self.0.lock().unwrap();
        if watched.foreground || watched.answered {
            return;
        }
        watched.foreground = true;
        if matches!(request, RequestKey::Check | RequestKey::RefreshDagList) {
            return;
        }
        let (ctx, watch) = (ctx.clone(), self.clone());
        watched.slow_timer = Some(tokio::spawn(async move {
            tokio::time::sleep(SLOW_AFTER).await;
            let watched = watch.0.lock().unwrap();
            if !watched.answered {
                ctx.send(ResponseBody::Slow { request });
            }
        }));
    }

    /// Call just before sending the answer: no `Slow` can follow it. Returns
    /// whether the request was asked for in the foreground.
    fn answer(&self) -> bool {
        let mut watched = self.0.lock().unwrap();
        watched.answered = true;
        if let Some(timer) = watched.slow_timer.take() {
            timer.abort();
        }
        watched.foreground
    }

    /// Makes the task send the request again once it has answered. False when
    /// the task has already answered and will not.
    fn again(&self) -> bool {
        let mut watched = self.0.lock().unwrap();
        if watched.closed {
            return false;
        }
        watched.again = true;
        true
    }

    /// Call just after sending the answer. Returns whether to send the request again.
    fn close(&self) -> bool {
        let mut watched = self.0.lock().unwrap();
        watched.closed = true;
        watched.again
    }
}

impl Drop for Done {
    fn drop(&mut self) {
        let _ = self.tx.send(Finished {
            key: self.key.clone(),
            background: self.background,
        });
    }
}

/// What the loop knows about requests: which keys are started, and the
/// background ones still waiting to start.
#[derive(Default)]
struct Lanes {
    /// Started: running, or waiting for a permit.
    in_flight: HashMap<RequestKey, Watch>,
    background_running: usize,
    queued: VecDeque<Request>,
    /// Started again in the foreground once their key is free. An ask joined
    /// these after their task had answered, too late for `Watch::again`.
    restart: HashMap<RequestKey, Request>,
}

enum Admit {
    Start(Request, Watch),
    /// A foreground ask for a started key.
    Join(Request, Watch),
    Queued,
    Dropped,
}

impl Lanes {
    /// A duplicate is dropped, but a foreground one joins the started
    /// request. A foreground request whose key is queued in the background
    /// takes that place and starts now. A write is always foreground.
    fn admit(&mut self, request: Request, background: bool) -> Admit {
        let background = background && !request.is_write();
        let key = request.key();
        if let Some(watch) = self.in_flight.get(&key) {
            if background {
                return Admit::Dropped;
            }
            return Admit::Join(request, watch.clone());
        }
        let queued_at = self.queued.iter().position(|q| q.key() == key);
        if background {
            if queued_at.is_some() {
                return Admit::Dropped;
            }
            self.queued.push_back(request);
            return Admit::Queued;
        }
        if let Some(i) = queued_at {
            self.queued.remove(i);
        }
        let watch = Watch::default();
        self.in_flight.insert(key, watch.clone());
        Admit::Start(request, watch)
    }

    fn next_background(&mut self) -> Option<(Request, Watch)> {
        let request = self.queued.pop_front()?;
        let watch = Watch::default();
        self.in_flight.insert(request.key(), watch.clone());
        self.background_running += 1;
        Some((request, watch))
    }

    /// Frees the key. Returns the request to start again, if any.
    fn finish(&mut self, finished: &Finished) -> Option<Request> {
        self.in_flight.remove(&finished.key);
        if finished.background {
            self.background_running -= 1;
        }
        self.restart.remove(&finished.key)
    }

    /// A foreground ask joined the started request. A fresh one makes a read
    /// run once more after it answers. A write is never sent twice.
    fn run_again(&mut self, request: Request, fresh: bool, watch: &Watch) {
        if fresh && !request.is_write() && !watch.again() {
            self.restart.insert(request.key(), request);
        }
    }
}

/// Frees a finished key, and starts its request again when an ask joined it too late.
fn finish(
    ctx: &Arc<Ctx>,
    lanes: &mut Lanes,
    finished: &Finished,
    done_tx: &mpsc::UnboundedSender<Finished>,
) {
    if let Some(request) = lanes.finish(finished)
        && let Admit::Start(request, watch) = lanes.admit(request, false)
    {
        spawn_request(ctx, request, false, watch, done_tx);
    }
}

fn period(active: bool, paused: bool, refresh: Duration) -> Duration {
    if active && !paused {
        refresh
    } else {
        INACTIVE_REFRESH
    }
}

fn ticker(period: Duration) -> tokio::time::Interval {
    let mut t = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
    t.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    t
}

async fn run(
    ctx: Arc<Ctx>,
    mut rx: mpsc::UnboundedReceiver<Sent>,
    mut active_rx: watch::Receiver<bool>,
    mut paused_rx: watch::Receiver<bool>,
    refresh: Duration,
) {
    let (done_tx, mut done_rx) = mpsc::unbounded_channel::<Finished>();
    let mut lanes = Lanes::default();
    let timer_for = |active: &watch::Receiver<bool>, paused: &watch::Receiver<bool>| {
        ticker(period(*active.borrow(), *paused.borrow(), refresh))
    };
    let mut timer = timer_for(&active_rx, &paused_rx);

    loop {
        // Finished keys are handled first. A task drops its `Done` before it
        // sends its last response, so a request sent after that response
        // always finds its key already free.
        let first = tokio::select! {
            biased;
            Some(finished) = done_rx.recv() => {
                finish(&ctx, &mut lanes, &finished, &done_tx);
                start_background(&ctx, &mut lanes, &done_tx).await;
                continue;
            }
            r = rx.recv() => match r {
                Some(r) => r,
                None => break,
            },
            changed = active_rx.changed() => {
                if changed.is_err() {
                    break;
                }
                if !*active_rx.borrow() {
                    lanes.queued.clear();
                }
                timer = timer_for(&active_rx, &paused_rx);
                continue;
            }
            changed = paused_rx.changed() => {
                if changed.is_err() {
                    break;
                }
                timer = timer_for(&active_rx, &paused_rx);
                continue;
            }
            _ = timer.tick() => {
                let request = if *paused_rx.borrow() {
                    Request::Check
                } else {
                    Request::RefreshDagList
                };
                // A tick that joined would run a slow refresh again, back to back
                if lanes.in_flight.contains_key(&request.key()) {
                    continue;
                }
                Sent {
                    request,
                    background: false,
                    fresh: false,
                }
            }
        };
        // Everything already sent is sorted into its lane before anything
        // background starts, so a foreground request sent just after a
        // background one still goes first.
        let mut batch = vec![first];
        while let Ok(more) = rx.try_recv() {
            batch.push(more);
        }
        // A re-send in the batch may follow the response of the same key.
        while let Ok(finished) = done_rx.try_recv() {
            finish(&ctx, &mut lanes, &finished, &done_tx);
        }
        for Sent {
            request,
            background,
            fresh,
        } in batch
        {
            match lanes.admit(request, background) {
                Admit::Start(request, watch) => {
                    spawn_request(&ctx, request, false, watch, &done_tx)
                }
                Admit::Join(request, watch) => {
                    watch.ask(&ctx, request.key());
                    lanes.run_again(request, fresh, &watch);
                }
                Admit::Queued | Admit::Dropped => {}
            }
        }
        start_background(&ctx, &mut lanes, &done_tx).await;
    }
}

/// Starts queued background requests while no call is waiting for a permit,
/// fewer than `MAX_BACKGROUND` run, and a permit is free. The waiting check
/// is best effort on a multi-thread runtime: a call that was just spawned
/// may not have reached its permit wait yet.
async fn start_background(
    ctx: &Arc<Ctx>,
    lanes: &mut Lanes,
    done_tx: &mpsc::UnboundedSender<Finished>,
) {
    // Gives requests that were just spawned the chance to reach their first permit wait.
    tokio::task::yield_now().await;
    let mut free = ctx.permits.available_permits();
    while free > 0
        && ctx.waiting.load(Ordering::SeqCst) == 0
        && lanes.background_running < MAX_BACKGROUND
    {
        let Some((request, watch)) = lanes.next_background() else {
            break;
        };
        free -= 1;
        spawn_request(ctx, request, true, watch, done_tx);
    }
}

fn spawn_request(
    ctx: &Arc<Ctx>,
    request: Request,
    background: bool,
    watch: Watch,
    done_tx: &mpsc::UnboundedSender<Finished>,
) {
    let key = request.key();
    let guard = Done {
        key: key.clone(),
        background,
        tx: done_tx.clone(),
    };
    if !background {
        watch.ask(ctx, key.clone());
    }
    let again = request.clone();
    let ctx = ctx.clone();
    tokio::spawn(BACKGROUND.scope(background, async move {
        let last = match request {
            Request::Check => check(&ctx).await,
            Request::RefreshDagList => refresh_dag_list(&ctx).await,
            Request::LoadDagDetails { dag_id } => or_error(key, load_details(&ctx, &dag_id).await),
            Request::LoadRuns {
                dag_id,
                before,
                limit,
            } => or_error(key, load_runs(&ctx, dag_id, before, limit).await),
            Request::LoadGridTis { dag_id, run_ids } => {
                or_error(key, load_grid_tis(&ctx, dag_id, &run_ids).await)
            }
            Request::LoadTi(k) => or_error(
                key,
                ctx.gated(ctx.client.task_instance(&k))
                    .await
                    .map(|ti| ResponseBody::Ti(Box::new(ti))),
            ),
            Request::LoadMapped(k) => or_error(
                key,
                ctx.gated(ctx.client.list_mapped(&k))
                    .await
                    .map(|tis| ResponseBody::Mapped { key: k, tis }),
            ),
            Request::LoadTries(k) => or_error(
                key,
                ctx.gated(ctx.client.task_tries(&k))
                    .await
                    .map(|tries| ResponseBody::Tries { key: k, tries }),
            ),
            Request::LoadDeps(k) => or_error(
                key,
                ctx.gated(ctx.client.ti_dependencies(&k))
                    .await
                    .map(|deps| ResponseBody::Deps { key: k, deps }),
            ),
            Request::LoadXcom(k) => or_error(
                key,
                ctx.gated(ctx.client.xcom_entries(&k))
                    .await
                    .map(|entries| ResponseBody::Xcom { key: k, entries }),
            ),
            Request::LoadXcomValue(k, name) => or_error(
                key,
                ctx.gated(ctx.client.xcom_value(&k, &name))
                    .await
                    .map(|entry| ResponseBody::XcomValue { key: k, entry }),
            ),
            Request::LoadEventLog { dag_id } => or_error(
                key,
                ctx.gated(ctx.client.event_logs(&dag_id, EVENT_LOG_LIMIT))
                    .await
                    .map(|events| ResponseBody::EventLog { dag_id, events }),
            ),
            Request::LoadDagWarnings { dag_id } => or_error(
                key,
                ctx.gated(ctx.client.dag_warnings(&dag_id))
                    .await
                    .map(|warnings| ResponseBody::DagWarnings { dag_id, warnings }),
            ),
            Request::LoadLog { key: k, try_number } => or_error(
                key,
                ctx.gated(ctx.client.task_log_text(&k, try_number))
                    .await
                    .map(|text| ResponseBody::Log {
                        key: k,
                        try_number,
                        text,
                    }),
            ),
            Request::LoadSource { dag_id, file_token } => or_error(
                key,
                ctx.gated(ctx.client.dag_source(&file_token))
                    .await
                    .map(|text| ResponseBody::Source { dag_id, text }),
            ),
            Request::LoadToday {
                from,
                to,
                band_dag_ids,
                other_dag_ids,
                since,
            } => or_error(
                key,
                load_today(&ctx, from, to, band_dag_ids, other_dag_ids, since).await,
            ),
            Request::LoadWeekRuns { dag_ids, from, to } => {
                or_error(key, load_week_runs(&ctx, dag_ids, from, to).await)
            }
            Request::LoadWeekChanges { dag_ids, since } => {
                or_error(key, load_week_changes(&ctx, dag_ids, since).await)
            }
            Request::LoadVariables => or_error(
                key,
                ctx.gated(ctx.client.list_variables())
                    .await
                    .map(ResponseBody::Variables),
            ),
            Request::LoadVariable(k) => or_error(
                key,
                ctx.gated(ctx.client.variable(&k))
                    .await
                    .map(ResponseBody::Variable),
            ),
            Request::AddVariable { variable } => {
                write_variable(&ctx, key, VariableOp::Add(variable)).await
            }
            Request::EditVariable { opened, edit } => {
                write_variable(&ctx, key, VariableOp::Edit { opened, edit }).await
            }
            Request::DeleteVariable { opened } => {
                write_variable(&ctx, key, VariableOp::Delete(opened)).await
            }
            Request::AddConnection { connection } => {
                write_connection(&ctx, key, ConnectionOp::Add(connection)).await
            }
            Request::EditConnection { opened, edit } => {
                write_connection(&ctx, key, ConnectionOp::Edit { opened, edit }).await
            }
            Request::DeleteConnection { opened } => {
                write_connection(&ctx, key, ConnectionOp::Delete(opened)).await
            }
            Request::LoadConnections => or_error(
                key,
                ctx.gated(ctx.client.list_connections())
                    .await
                    .map(ResponseBody::Connections),
            ),
            Request::LoadConnection(id) => or_error(
                key,
                ctx.gated(ctx.client.connection(&id))
                    .await
                    .map(|c| ResponseBody::Connection(Box::new(c))),
            ),
            Request::LoadRun { dag_id, run_id } => or_error(
                key,
                ctx.gated(ctx.client.dag_run(&dag_id, &run_id))
                    .await
                    .map(|_| ResponseBody::Run { dag_id, run_id }),
            ),
            Request::LoadFirstRun { dag_id } => {
                let query = RunQuery {
                    limit: 1,
                    order_by: Some("execution_date".into()),
                    ..RunQuery::default()
                };
                let page = ctx.gated(ctx.client.list_dag_runs(&dag_id, &query)).await;
                or_error(
                    key,
                    page.map(|page| ResponseBody::FirstRun {
                        since: page
                            .items
                            .first()
                            .and_then(|r| r.data_interval_end.or(r.logical_date)),
                        dag_id,
                    }),
                )
            }
            Request::LoadFailedTask { dag_id, run_id } => {
                or_error(key, load_failed_task(&ctx, dag_id, run_id).await)
            }
            Request::LoadFailureError { key: k, try_number } => or_error(
                key,
                ctx.gated(ctx.client.task_log_text(&k, try_number))
                    .await
                    .map(|text| ResponseBody::FailureError {
                        key: k,
                        error: error_summary(&text),
                    }),
            ),
            Request::LoadTaskError {
                key: k,
                try_number,
                tz,
                dags_root,
            } => or_error(
                key,
                ctx.gated(ctx.client.task_log_text(&k, try_number))
                    .await
                    .map(|text| ResponseBody::TaskError {
                        key: k,
                        try_number,
                        tz,
                        text: read_log(&text, tz, dags_root.as_deref()),
                    }),
            ),
            Request::MintWebLogin => or_error(
                key,
                ctx.gated(ctx.client.web_login())
                    .await
                    .map(ResponseBody::WebLogin),
            ),
            Request::SetPaused { dag_id, paused } => match &ctx.writer {
                None => ResponseBody::Error {
                    request: key,
                    error: ClientError::NotAllowed("a write from a read-only instance".into()),
                },
                Some(writer) => or_error(
                    key,
                    ctx.gated(writer.set_paused(&dag_id, paused))
                        .await
                        .map(|dag| ResponseBody::PausedSet { dag: Box::new(dag) }),
                ),
            },
            Request::Trigger { dag_id, trigger } => match &ctx.writer {
                None => ResponseBody::Error {
                    request: key,
                    error: ClientError::NotAllowed("a write from a read-only instance".into()),
                },
                Some(writer) => or_error(
                    key,
                    ctx.gated(writer.trigger(&dag_id, &trigger))
                        .await
                        .map(|run| ResponseBody::Triggered {
                            dag_id,
                            run: Box::new(run),
                        }),
                ),
            },
            Request::Clear {
                dag_id,
                clear,
                dry_run,
            } => match &ctx.writer {
                None => ResponseBody::Error {
                    request: key,
                    error: ClientError::NotAllowed("a write from a read-only instance".into()),
                },
                Some(writer) => or_error(
                    key,
                    ctx.gated(writer.clear(&dag_id, &clear, dry_run))
                        .await
                        .map(|tis| {
                            if dry_run {
                                ResponseBody::ClearPreview { dag_id, clear, tis }
                            } else {
                                ResponseBody::Cleared { dag_id, clear, tis }
                            }
                        }),
                ),
            },
            Request::MarkTask { dag_id, mark } => match &ctx.writer {
                None => no_writer(key),
                Some(writer) => or_error(
                    key,
                    ctx.gated(writer.mark_task(&dag_id, &mark))
                        .await
                        .map(|()| ResponseBody::MarkedTask { dag_id, mark }),
                ),
            },
            Request::MarkRun {
                dag_id,
                run_id,
                state,
            } => match &ctx.writer {
                None => no_writer(key),
                Some(writer) => or_error(
                    key,
                    ctx.gated(writer.mark_run(&dag_id, &run_id, state))
                        .await
                        .map(|run| ResponseBody::MarkedRun {
                            dag_id,
                            run: Box::new(run),
                            state,
                        }),
                ),
            },
            Request::MarkPreview {
                dag_id,
                run_id,
                task_id,
            } => match &ctx.writer {
                None => no_writer(key),
                Some(writer) => or_error(
                    key,
                    ctx.gated(writer.mark_preview(&dag_id, &run_id, &task_id))
                        .await
                        .map(|tis| ResponseBody::MarkPreview {
                            dag_id,
                            run_id,
                            task_id,
                            tis,
                        }),
                ),
            },
            Request::RoleCheck { dag_id } => ResponseBody::RoleChecked {
                view_only: role_check(&ctx, &dag_id).await,
            },
            Request::LoadDayCounts {
                dag_id,
                day,
                zone,
                interval_minutes,
                finished,
            } => or_error(
                key,
                load_day_counts(&ctx, dag_id, day, zone, interval_minutes, finished).await,
            ),
            Request::GatherForLlm {
                dag_id,
                focus_run,
                focus_task,
            } => or_error(key, gather::dag(&ctx, dag_id, focus_run, focus_task).await),
            Request::GatherBrokenFileForLlm { filename } => {
                gather::broken_file(&ctx, filename).await
            }
        };
        drop(guard);
        let foreground = watch.answer();
        let last = match last {
            ResponseBody::Error { request, error } if !foreground => {
                ResponseBody::BackgroundError { request, error }
            }
            last => last,
        };
        let check_ok = matches!(&last, ResponseBody::Checked(report) if report.ok);
        ctx.send(last);
        let resend = if check_ok {
            Some(Request::RefreshDagList)
        } else {
            watch.close().then_some(again)
        };
        if let Some(request) = resend
            && let Some(tx) = ctx.requeue.upgrade()
        {
            let _ = tx.send(Sent {
                request,
                background: false,
                fresh: false,
            });
        }
    }));
}

fn or_error(request: RequestKey, result: Result<ResponseBody, ClientError>) -> ResponseBody {
    result.unwrap_or_else(|error| ResponseBody::Error { request, error })
}

/// What a read before a write allows. `unchanged` is `None` for an add: the
/// item must not exist. For an edit or delete it says whether Airflow's copy
/// still matches the one the dialog opened with.
fn after_read<T>(
    read: Result<T, ClientError>,
    unchanged: Option<impl FnOnce(&T) -> bool>,
) -> Result<(), Stop> {
    match (read, unchanged) {
        (Ok(_), None) => Err(Stop::Exists),
        (Err(ClientError::NotFound), None) => Ok(()),
        (Err(ClientError::NotFound), Some(_)) => Err(Stop::Gone),
        (Err(error), _) => Err(Stop::CheckFailed(error)),
        (Ok(now), Some(unchanged)) => {
            if unchanged(&now) {
                Ok(())
            } else {
                Err(Stop::Changed)
            }
        }
    }
}

enum VariableOp {
    Add(Variable),
    Edit {
        opened: Variable,
        edit: crate::airflow::client::VariableEdit,
    },
    Delete(Variable),
}

enum ConnectionOp {
    Add(NewConnection),
    Edit {
        opened: Connection,
        edit: ConnectionEdit,
    },
    Delete(Connection),
}

/// The answer for a write sent to an instance with no writer. Nothing is
/// called, not even the read.
/// True only when Airflow answers the role check with 403. Every answer goes
/// to the debug log, and none reaches the errors page.
async fn role_check(ctx: &Ctx, dag_id: &str) -> bool {
    let Some(writer) = &ctx.writer else {
        return false;
    };
    let answer = ctx.gated(writer.role_check(dag_id)).await;
    let view_only = matches!(answer, Err(ClientError::Forbidden));
    let what = match &answer {
        _ if view_only => "view only".to_string(),
        Ok(()) => "writable".to_string(),
        Err(e) => format!("writable ({})", crate::logic::errors::reason(e)),
    };
    crate::debug_log(&format!("role check on {dag_id}: {what}"));
    view_only
}

fn no_writer(request: RequestKey) -> ResponseBody {
    ResponseBody::Error {
        request,
        error: ClientError::NotAllowed("a write from a read-only instance".into()),
    }
}

/// The answer once the write was sent.
fn written_or_failed(
    item: Item,
    key: String,
    write: ItemWrite,
    request: RequestKey,
    sent: Result<(), ClientError>,
) -> ResponseBody {
    match sent {
        Ok(()) => ResponseBody::ItemWritten { item, key, write },
        Err(error) => ResponseBody::Error { request, error },
    }
}

/// Reads the variable, then sends the write only when the read allows it.
/// The read and the write are one request. The worker doesn't stop another
/// write on this instance from running between them; the handler's
/// `write_in_flight` does, by sending no second write until this one answers.
async fn write_variable(ctx: &Ctx, request_key: RequestKey, op: VariableOp) -> ResponseBody {
    let Some(writer) = ctx.writer.as_deref() else {
        return no_writer(request_key);
    };
    let (key, write) = match &op {
        VariableOp::Add(variable) => (variable.key.clone(), ItemWrite::Added),
        VariableOp::Edit { opened, .. } => (opened.key.clone(), ItemWrite::Saved),
        VariableOp::Delete(opened) => (opened.key.clone(), ItemWrite::Deleted),
    };
    let read = ctx.gated(ctx.client.variable(&key)).await;
    let checked = match &op {
        VariableOp::Add(_) => after_read(read, None::<fn(&Variable) -> bool>),
        VariableOp::Edit { opened, .. } | VariableOp::Delete(opened) => after_read(
            read,
            Some(|now: &Variable| crate::logic::variable_edit::same(opened, now)),
        ),
    };
    if let Err(stop) = checked {
        return ResponseBody::ItemStopped {
            item: Item::Variable,
            key,
            write,
            stop,
        };
    }
    let sent = match &op {
        VariableOp::Add(variable) => ctx.gated(writer.add_variable(variable)).await,
        VariableOp::Edit { opened, edit } => {
            ctx.gated(writer.edit_variable(&opened.key, edit)).await
        }
        VariableOp::Delete(opened) => ctx.gated(writer.delete_variable(&opened.key)).await,
    };
    written_or_failed(Item::Variable, key, write, request_key, sent)
}

/// Reads the connection, then sends the write only when the read allows it,
/// as `write_variable` does. `key` in the answer is the connection's id.
async fn write_connection(ctx: &Ctx, request_key: RequestKey, op: ConnectionOp) -> ResponseBody {
    let Some(writer) = ctx.writer.as_deref() else {
        return no_writer(request_key);
    };
    let (id, write) = match &op {
        ConnectionOp::Add(connection) => (connection.connection_id.clone(), ItemWrite::Added),
        ConnectionOp::Edit { opened, .. } => (opened.connection_id.clone(), ItemWrite::Saved),
        ConnectionOp::Delete(opened) => (opened.connection_id.clone(), ItemWrite::Deleted),
    };
    let read = ctx.gated(ctx.client.connection(&id)).await;
    let checked = match &op {
        ConnectionOp::Add(_) => after_read(read, None::<fn(&Connection) -> bool>),
        ConnectionOp::Edit { opened, .. } | ConnectionOp::Delete(opened) => after_read(
            read,
            Some(|now: &Connection| crate::logic::connection_edit::same(opened, now)),
        ),
    };
    if let Err(stop) = checked {
        return ResponseBody::ItemStopped {
            item: Item::Connection,
            key: id,
            write,
            stop,
        };
    }
    let sent = match &op {
        ConnectionOp::Add(connection) => ctx.gated(writer.add_connection(connection)).await,
        ConnectionOp::Edit { opened, edit } => {
            ctx.gated(writer.edit_connection(&opened.connection_id, edit))
                .await
        }
        ConnectionOp::Delete(opened) => {
            ctx.gated(writer.delete_connection(&opened.connection_id))
                .await
        }
    };
    written_or_failed(Item::Connection, id, write, request_key, sent)
}

async fn load_details(ctx: &Ctx, dag_id: &str) -> Result<ResponseBody, ClientError> {
    let (details, tasks) = tokio::join!(
        ctx.gated(ctx.client.dag_details(dag_id)),
        ctx.gated(ctx.client.list_tasks(dag_id))
    );
    Ok(ResponseBody::DagDetails {
        details: Box::new(details?),
        tasks: tasks?,
    })
}

async fn load_runs(
    ctx: &Ctx,
    dag_id: String,
    before: Option<DateTime<Utc>>,
    limit: u32,
) -> Result<ResponseBody, ClientError> {
    let query = RunQuery {
        limit: limit.clamp(1, 100),
        order_by: Some("-execution_date".into()),
        // The filter includes its bound; one microsecond keeps the run at `before` out
        execution_date_lte: before.map(|b| b - chrono::Duration::microseconds(1)),
        ..Default::default()
    };
    let newest = before.is_none().then(|| RunQuery {
        limit: query.limit,
        order_by: Some(NEWEST_MADE.into()),
        ..Default::default()
    });
    let newest = async {
        match &newest {
            Some(q) => ctx
                .gated(ctx.client.list_dag_runs(&dag_id, q))
                .await
                .map(|p| p.items),
            None => Ok(Vec::new()),
        }
    };
    let (page, made_last) =
        tokio::join!(ctx.gated(ctx.client.list_dag_runs(&dag_id, &query)), newest);
    Ok(ResponseBody::Runs {
        dag_id,
        runs: page?.items,
        made_last: made_last?,
    })
}

async fn load_grid_tis(
    ctx: &Ctx,
    dag_id: String,
    run_ids: &[String],
) -> Result<ResponseBody, ClientError> {
    // The client refuses an empty slice, and an empty window has nothing to load
    let tis = if run_ids.is_empty() {
        Vec::new()
    } else {
        ctx.gated(
            ctx.client
                .list_task_instances(std::slice::from_ref(&dag_id), run_ids),
        )
        .await?
    };
    Ok(ResponseBody::GridTis { dag_id, tis })
}

async fn load_failed_task(
    ctx: &Ctx,
    dag_id: String,
    run_id: String,
) -> Result<ResponseBody, ClientError> {
    let tis = ctx
        .gated(
            ctx.client
                .list_task_instances(std::slice::from_ref(&dag_id), std::slice::from_ref(&run_id)),
        )
        .await?;
    let task = first_failed_task(&tis).map(|ti| {
        let key = TiKey {
            dag_id: dag_id.clone(),
            run_id: run_id.clone(),
            task_id: ti.task_id.clone(),
            map_index: (ti.map_index >= 0).then_some(ti.map_index),
        };
        (key, ti.try_number.max(1))
    });
    Ok(ResponseBody::FailedTask {
        dag_id,
        run_id,
        task,
    })
}

async fn load_today(
    ctx: &Ctx,
    from: DateTime<Utc>,
    to: Option<DateTime<Utc>>,
    band_dag_ids: Vec<String>,
    other_dag_ids: Vec<String>,
    since: Option<DateTime<Utc>>,
) -> Result<ResponseBody, ClientError> {
    let at = (ctx.now)();
    let band = (!band_dag_ids.is_empty()).then(|| BatchRunQuery {
        dag_ids: band_dag_ids.clone(),
        states: vec!["failed".into(), "running".into()],
        start_date_gte: Some(from),
        start_date_lte: to,
        ..Default::default()
    });
    let (finished, active) = if other_dag_ids.is_empty() {
        (None, None)
    } else if let Some(since) = since {
        (
            Some(BatchRunQuery {
                dag_ids: other_dag_ids.clone(),
                end_date_gte: Some(since - OVERLAP),
                ..Default::default()
            }),
            Some(BatchRunQuery {
                dag_ids: other_dag_ids,
                states: vec!["queued".into(), "running".into()],
                ..Default::default()
            }),
        )
    } else {
        (
            Some(BatchRunQuery {
                dag_ids: other_dag_ids,
                start_date_gte: Some(from),
                start_date_lte: to,
                ..Default::default()
            }),
            None,
        )
    };
    let fetch = |q: Option<BatchRunQuery>| async move {
        match q {
            Some(q) => ctx.gated(ctx.client.list_dag_runs_batch(&q)).await,
            None => Ok(Vec::new()),
        }
    };
    let (band, finished, active) = tokio::join!(fetch(band), fetch(finished), fetch(active));
    let mut runs = band?;
    runs.extend(finished?);
    runs.extend(active?);
    Ok(ResponseBody::Today {
        from,
        to,
        at,
        full: since.is_none(),
        band_dag_ids,
        runs,
    })
}

async fn load_week_runs(
    ctx: &Ctx,
    dag_ids: Vec<String>,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
) -> Result<ResponseBody, ClientError> {
    // A run starts at or after the end of its interval, so a start filter finds
    // the runs of every interval ending in the window, however long the interval
    let at = (ctx.now)();
    let query = BatchRunQuery {
        dag_ids,
        start_date_gte: Some(from),
        start_date_lte: Some(to),
        ..Default::default()
    };
    // A queued run has no start date yet, so the window cannot see it
    let queued = BatchRunQuery {
        dag_ids: query.dag_ids.clone(),
        states: vec!["queued".into()],
        ..Default::default()
    };
    let (window, queued) = tokio::join!(
        ctx.gated(ctx.client.list_dag_runs_batch(&query)),
        ctx.gated(ctx.client.list_dag_runs_batch(&queued))
    );
    let mut runs = window?;
    let seen: HashSet<(String, String)> = runs
        .iter()
        .map(|r| (r.dag_id.clone(), r.dag_run_id.clone()))
        .collect();
    runs.extend(
        queued?
            .into_iter()
            .filter(|r| !seen.contains(&(r.dag_id.clone(), r.dag_run_id.clone()))),
    );
    Ok(ResponseBody::WeekRuns { from, to, at, runs })
}

/// A run that changed since `since` either started or ended since then; a
/// cleared run is queued until it starts again.
async fn load_week_changes(
    ctx: &Ctx,
    dag_ids: Vec<String>,
    since: DateTime<Utc>,
) -> Result<ResponseBody, ClientError> {
    let at = (ctx.now)();
    let started = BatchRunQuery {
        dag_ids: dag_ids.clone(),
        start_date_gte: Some(since),
        ..Default::default()
    };
    let ended = BatchRunQuery {
        dag_ids: dag_ids.clone(),
        end_date_gte: Some(since),
        ..Default::default()
    };
    let queued = BatchRunQuery {
        dag_ids,
        states: vec!["queued".into()],
        ..Default::default()
    };
    let (started, ended, queued) = tokio::join!(
        ctx.gated(ctx.client.list_dag_runs_batch(&started)),
        ctx.gated(ctx.client.list_dag_runs_batch(&ended)),
        ctx.gated(ctx.client.list_dag_runs_batch(&queued))
    );
    let mut seen = HashSet::new();
    let runs = started?
        .into_iter()
        .chain(ended?)
        .chain(queued?)
        .filter(|r| seen.insert((r.dag_id.clone(), r.dag_run_id.clone())))
        .collect();
    Ok(ResponseBody::WeekChanges { since, at, runs })
}

async fn load_day_counts(
    ctx: &Ctx,
    dag_id: String,
    day: NaiveDate,
    zone: Tz,
    interval_minutes: i64,
    finished: bool,
) -> Result<ResponseBody, ClientError> {
    let (start, end) = day_bounds(day, zone);
    // A run's logical date is the start of its interval, one interval before the day it ends on
    let interval = chrono::Duration::minutes(interval_minutes);
    let query = |states: Vec<String>| RunQuery {
        limit: 1,
        execution_date_gte: Some(start - interval),
        execution_date_lte: Some(end - interval - chrono::Duration::seconds(1)),
        states,
        ..Default::default()
    };
    let (all_query, failed_query) = (query(vec![]), query(vec!["failed".into()]));
    let (all, failed) = tokio::join!(
        ctx.gated(ctx.client.list_dag_runs(&dag_id, &all_query)),
        ctx.gated(ctx.client.list_dag_runs(&dag_id, &failed_query))
    );
    Ok(ResponseBody::DayCounts {
        dag_id,
        day,
        zone,
        counts: DayCounts {
            total: all?.total_entries,
            failed: failed?.total_entries,
        },
        finished,
    })
}

async fn check(ctx: &Ctx) -> ResponseBody {
    let report = ctx
        .gated(crate::airflow::check_instance(&ctx.cfg, &*ctx.client))
        .await;
    ctx.paused.send_if_modified(|paused| {
        let changed = *paused == report.ok;
        *paused = !report.ok;
        changed
    });
    ResponseBody::Checked(report)
}

/// Sends every response of the refresh except the last one, which it returns:
/// `Failures24h` when the refresh got that far, otherwise an `Error`.
async fn refresh_dag_list(ctx: &Arc<Ctx>) -> ResponseBody {
    let started = (ctx.now)();
    let fail = |request, error| ResponseBody::Error { request, error };

    let (dags, import_errors) = tokio::join!(
        ctx.gated(ctx.client.list_dags()),
        ctx.gated(ctx.client.import_errors())
    );
    let dags = match dags {
        Ok(d) => d,
        Err(e) => return fail(RequestKey::RefreshDagList, e),
    };
    let (import_errors, import_error) = match import_errors {
        Ok(v) => (v, None),
        Err(e) => (Vec::new(), Some(e)),
    };
    let all_ids: Vec<String> = dags.iter().map(|d| d.dag_id.clone()).collect();
    ctx.send(ResponseBody::DagList {
        dags,
        import_errors,
    });
    if let Some(e) = import_error {
        ctx.error(RequestKey::ImportErrors, e);
    }
    if all_ids.is_empty() {
        ctx.refresh.lock().unwrap().last_refresh = Some(started);
        ctx.send(ResponseBody::RecentRuns(vec![]));
        return ResponseBody::Failures24h(HashMap::new());
    }

    let (known_ids, new_ids, last) = {
        let st = ctx.refresh.lock().unwrap();
        let mut known = Vec::new();
        let mut new = Vec::new();
        let mut retries = Vec::new();
        for id in &all_ids {
            if st.known.contains(id) {
                known.push(id.clone());
            } else {
                match st.retry_at.get(id) {
                    None => new.push(id.clone()),
                    Some(at) if *at <= started => retries.push((*at, id.clone())),
                    Some(_) => {}
                }
            }
        }
        // Longest waiting first, so every failed DAG gets its turn
        retries.sort_by_key(|(at, _)| *at);
        new.extend(
            retries
                .into_iter()
                .take(HISTORY_RETRIES_PER_REFRESH)
                .map(|(_, id)| id),
        );
        (known, new, st.last_refresh)
    };

    let mut runs = Vec::new();
    let mut run_error = None;
    let mut advance = true;
    let mut fetched = HashSet::new();
    if !new_ids.is_empty() {
        let (got, answered, err) = first_runs(ctx, &new_ids).await;
        runs.extend(got);
        fetched = answered;
        run_error = err;
    }
    if let (Some(last), false) = (last, known_ids.is_empty()) {
        match incremental_runs(ctx, &known_ids, last).await {
            Ok(r) => runs.extend(r),
            Err(e) => {
                advance = false;
                run_error.get_or_insert(e);
            }
        }
    }
    {
        let mut st = ctx.refresh.lock().unwrap();
        let listed: HashSet<&String> = all_ids.iter().collect();
        st.known.retain(|id| listed.contains(id));
        st.retry_at.retain(|id, _| listed.contains(id));
        for id in new_ids {
            if fetched.contains(&id) {
                st.retry_at.remove(&id);
                st.known.insert(id);
            } else {
                st.retry_at.insert(id, started + HISTORY_RETRY_AFTER);
            }
        }
        if advance {
            st.last_refresh = Some(started);
        }
    }
    ctx.send(ResponseBody::RecentRuns(runs));
    if let Some(e) = run_error {
        ctx.error(RequestKey::DagRuns, e);
    }

    let failed = BatchRunQuery {
        dag_ids: all_ids,
        states: vec!["failed".into()],
        end_date_gte: Some(started - chrono::Duration::hours(24)),
        ..Default::default()
    };
    match ctx.gated(ctx.client.list_dag_runs_batch(&failed)).await {
        Ok(runs) => {
            let mut counts: HashMap<String, u32> = HashMap::new();
            for r in runs {
                *counts.entry(r.dag_id).or_default() += 1;
            }
            ResponseBody::Failures24h(counts)
        }
        Err(e) => fail(RequestKey::Failures24h, e),
    }
}

/// Returns the runs of every DAG that answered, the ids of those DAGs and the
/// first error, if any.
async fn first_runs(
    ctx: &Arc<Ctx>,
    dag_ids: &[String],
) -> (Vec<DagRun>, HashSet<String>, Option<ClientError>) {
    let mut set = tokio::task::JoinSet::new();
    for id in dag_ids {
        let ctx = ctx.clone();
        let id = id.clone();
        set.spawn(async move {
            let q = RunQuery {
                limit: 10,
                order_by: Some(NEWEST_MADE.into()),
                ..Default::default()
            };
            let page = ctx.gated_history(ctx.client.list_dag_runs(&id, &q)).await;
            (id, page)
        });
    }
    let mut all = Vec::new();
    let mut answered = HashSet::new();
    let mut error = None;
    while let Some(joined) = set.join_next().await {
        match joined {
            Ok((id, Ok(page))) => {
                all.extend(page.items);
                answered.insert(id);
            }
            Ok((_, Err(e))) => {
                error.get_or_insert(e);
            }
            Err(e) => {
                error.get_or_insert(ClientError::Network(format!("worker task failed: {e}")));
            }
        }
    }
    (all, answered, error)
}

async fn incremental_runs(
    ctx: &Ctx,
    dag_ids: &[String],
    last: DateTime<Utc>,
) -> Result<Vec<DagRun>, ClientError> {
    let finished = BatchRunQuery {
        dag_ids: dag_ids.to_vec(),
        end_date_gte: Some(last - OVERLAP),
        ..Default::default()
    };
    let active = BatchRunQuery {
        dag_ids: dag_ids.to_vec(),
        states: vec!["queued".into(), "running".into()],
        ..Default::default()
    };
    let (a, b) = tokio::join!(
        ctx.gated(ctx.client.list_dag_runs_batch(&finished)),
        ctx.gated(ctx.client.list_dag_runs_batch(&active))
    );
    let mut runs = a?;
    runs.extend(b?);
    Ok(runs)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::airflow::fake::FakeClient;
    use crate::airflow::types::Page;
    use crate::config::InstanceKind;
    use chrono::TimeZone;
    use tokio::time::Instant;

    fn dag(id: &str) -> Dag {
        serde_json::from_value(serde_json::json!({
            "dag_id": id, "is_paused": false, "fileloc": "/x.py", "file_token": "t",
        }))
        .unwrap()
    }

    fn cfg() -> InstanceConfig {
        InstanceConfig {
            name: "x".into(),
            kind: InstanceKind::Airflow {
                url: "http://127.0.0.1:1".into(),
                username: "a".into(),
                password: "b".into(),
            },
            production: false,
            read_only: true,
            source: None,
            login: None,
            tail_command: None,
        }
    }

    fn run(dag_id: &str) -> DagRun {
        serde_json::from_value(serde_json::json!({
            "dag_id": dag_id, "dag_run_id": "r", "run_type": "scheduled", "state": "failed",
        }))
        .unwrap()
    }

    fn now() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 11, 28, 12, 0, 0).unwrap()
    }

    fn fake(n: usize) -> Arc<FakeClient> {
        let f = Arc::new(FakeClient::new());
        f.set_list_dags(Ok((0..n).map(|i| dag(&format!("d{i}"))).collect()));
        f.set_import_errors(Ok(vec![]));
        f.set_list_dag_runs(Ok(Page {
            items: vec![],
            total_entries: 0,
        }));
        f.set_list_dag_runs_batch(Ok(vec![]));
        f
    }

    fn start(
        f: &Arc<FakeClient>,
        refresh: Duration,
    ) -> (WorkerHandle, mpsc::UnboundedReceiver<Response>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let h = spawn_with_clock(0, cfg(), f.clone(), None, tx, refresh, Arc::new(now));
        (h, rx)
    }

    fn start_with_writer(
        f: &Arc<FakeClient>,
        w: Option<Arc<crate::airflow::fake::FakeWriter>>,
        refresh: Duration,
    ) -> (WorkerHandle, mpsc::UnboundedReceiver<Response>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let writer = w.map(|w| w as Arc<dyn crate::airflow::client::AirflowWriter>);
        let h = spawn_with_clock(0, cfg(), f.clone(), writer, tx, refresh, Arc::new(now));
        (h, rx)
    }

    fn start_clock(
        f: &Arc<FakeClient>,
        refresh: Duration,
        clock: Arc<Mutex<DateTime<Utc>>>,
    ) -> (WorkerHandle, mpsc::UnboundedReceiver<Response>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let h = spawn_with_clock(
            0,
            cfg(),
            f.clone(),
            None,
            tx,
            refresh,
            Arc::new(move || *clock.lock().unwrap()),
        );
        (h, rx)
    }

    /// Receives until a `Failures24h` arrives, which ends every refresh.
    async fn until_refresh_done(rx: &mut mpsc::UnboundedReceiver<Response>) -> Vec<ResponseBody> {
        let mut out = vec![];
        loop {
            let r = rx.recv().await.expect("worker stopped");
            let done = matches!(
                r.body,
                ResponseBody::Failures24h(_)
                    | ResponseBody::Error {
                        request: RequestKey::RefreshDagList | RequestKey::Failures24h,
                        ..
                    }
            );
            out.push(r.body);
            if done {
                return out;
            }
        }
    }

    fn count(calls: &[String], prefix: &str) -> usize {
        calls.iter().filter(|c| c.starts_with(prefix)).count()
    }

    #[tokio::test(start_paused = true)]
    async fn first_refresh_fetches_last_10_runs_per_dag() {
        let f = fake(3);
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::RefreshDagList);
        let out = until_refresh_done(&mut rx).await;
        let calls = f.calls();
        assert_eq!(count(&calls, "list_dag_runs dag_id="), 3);
        assert!(calls.contains(&"list_dag_runs dag_id=d1 limit=10 offset=0".to_string()));
        assert_eq!(count(&calls, "list_dag_runs_batch"), 1, "failures only");
        assert!(matches!(out[0], ResponseBody::DagList { .. }));
        assert!(matches!(out[1], ResponseBody::RecentRuns(_)));
        assert!(matches!(out[2], ResponseBody::Failures24h(_)));
    }

    #[tokio::test(start_paused = true)]
    async fn first_refresh_asks_for_the_runs_airflow_made_last() {
        let f = fake(1);
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::RefreshDagList);
        until_refresh_done(&mut rx).await;
        let queries = f.run_queries();
        assert_eq!(queries.len(), 1);
        assert_eq!(queries[0].1.order_by.as_deref(), Some("-id"));
    }

    #[tokio::test(start_paused = true)]
    async fn later_refreshes_are_incremental() {
        let f = fake(3);
        let clock = Arc::new(Mutex::new(now()));
        let (h, mut rx) = start_clock(&f, Duration::from_secs(3600), clock.clone());
        h.send(Request::RefreshDagList);
        until_refresh_done(&mut rx).await;
        let before = f.calls().len();
        let later_now = now() + chrono::Duration::minutes(10);
        *clock.lock().unwrap() = later_now;
        h.send(Request::RefreshDagList);
        until_refresh_done(&mut rx).await;
        let calls = f.calls()[before..].to_vec();
        assert_eq!(count(&calls, "list_dag_runs dag_id="), 0);
        assert_eq!(count(&calls, "list_dag_runs_batch"), 3);
        let q = f.batch_queries();
        let later = &q[1..];
        let finished = later
            .iter()
            .find(|q| {
                q.end_date_gte == Some(now() - chrono::Duration::seconds(60)) && q.states.is_empty()
            })
            .expect("finished-since-last-refresh batch");
        assert_eq!(finished.dag_ids, vec!["d0", "d1", "d2"]);
        assert!(later.iter().any(|q| q.states == vec!["queued", "running"]));
        let failed = later.iter().find(|q| q.states == vec!["failed"]).unwrap();
        assert_eq!(
            failed.end_date_gte,
            Some(later_now - chrono::Duration::hours(24))
        );
    }

    fn ids(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    fn today(since: Option<DateTime<Utc>>) -> Request {
        Request::LoadToday {
            from: now() - chrono::Duration::hours(12),
            to: None,
            band_dag_ids: ids(&["busy"]),
            other_dag_ids: ids(&["a", "b"]),
            since,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn band_dags_fetch_only_failed_and_running() {
        let f = fake(0);
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(today(None));
        let ResponseBody::Today { full, runs, .. } = rx.recv().await.unwrap().body else {
            panic!("no Today")
        };
        assert!(full && runs.is_empty());
        let q = f.batch_queries();
        assert_eq!(q.len(), 2, "one call per group: {q:?}");
        let from = Some(now() - chrono::Duration::hours(12));
        let band = q.iter().find(|q| q.dag_ids == ["busy"]).unwrap();
        assert_eq!(band.states, vec!["failed", "running"]);
        assert_eq!(band.start_date_gte, from);
        let other = q.iter().find(|q| q.dag_ids == ["a", "b"]).unwrap();
        assert!(other.states.is_empty());
        assert_eq!(other.start_date_gte, from);
    }

    #[tokio::test(start_paused = true)]
    async fn a_today_load_with_an_end_asks_for_runs_that_started_by_then() {
        let f = fake(0);
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        let end = now() - chrono::Duration::hours(2);
        for since in [None, Some(now())] {
            h.send(Request::LoadToday {
                from: now() - chrono::Duration::hours(12),
                to: Some(end),
                band_dag_ids: ids(&["busy"]),
                other_dag_ids: ids(&["a", "b"]),
                since,
            });
            rx.recv().await.unwrap();
        }
        let q = f.batch_queries();
        let band: Vec<_> = q.iter().filter(|q| q.dag_ids == ["busy"]).collect();
        assert_eq!(band.len(), 2, "{q:?}");
        assert!(band.iter().all(|q| q.start_date_lte == Some(end)), "{q:?}");
        let full = q
            .iter()
            .find(|q| q.dag_ids == ["a", "b"] && q.start_date_gte.is_some())
            .unwrap();
        assert_eq!(full.start_date_lte, Some(end));
    }

    #[tokio::test(start_paused = true)]
    async fn later_today_loads_fetch_only_what_ended_since_plus_active_runs() {
        let f = fake(0);
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        let last = now() - chrono::Duration::minutes(5);
        h.send(today(Some(last)));
        let ResponseBody::Today { full, .. } = rx.recv().await.unwrap().body else {
            panic!("no Today")
        };
        assert!(!full);
        let q = f.batch_queries();
        // Band: failed and running. Others: ended since, and queued or running.
        assert_eq!(q.len(), 3, "{q:?}");
        let finished = q
            .iter()
            .find(|q| q.dag_ids == ["a", "b"] && q.states.is_empty())
            .unwrap();
        assert_eq!(
            finished.end_date_gte,
            Some(last - chrono::Duration::seconds(60))
        );
        assert_eq!(finished.start_date_gte, None);
        assert!(
            q.iter()
                .any(|q| q.dag_ids == ["a", "b"] && q.states == ["queued", "running"])
        );
        assert!(
            q.iter()
                .any(|q| q.dag_ids == ["busy"] && q.states == ["failed", "running"])
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_refresh_tick_with_today_open_makes_eight_calls() {
        let f = fake(3);
        let clock = Arc::new(Mutex::new(now()));
        let (h, mut rx) = start_clock(&f, Duration::from_secs(3600), clock.clone());
        h.send(Request::RefreshDagList);
        until_refresh_done(&mut rx).await;
        h.send(today(None));
        rx.recv().await.unwrap();
        let before = f.calls().len();
        *clock.lock().unwrap() = now() + chrono::Duration::seconds(15);
        h.send(Request::RefreshDagList);
        until_refresh_done(&mut rx).await;
        let list = f.calls().len() - before;
        h.send(today(Some(now())));
        rx.recv().await.unwrap();
        let both = f.calls().len() - before;
        // dag list, import errors, finished and active runs, 24 h failures; then
        // the band DAGs, and the others' finished and active runs
        assert_eq!((list, both - list), (5, 3));
    }

    #[tokio::test(start_paused = true)]
    async fn a_group_with_no_dags_makes_no_call() {
        let f = fake(0);
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::LoadToday {
            from: now(),
            to: None,
            band_dag_ids: vec![],
            other_dag_ids: ids(&["a"]),
            since: None,
        });
        rx.recv().await.unwrap();
        assert_eq!(f.batch_queries().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn today_loads_with_another_window_are_not_duplicates() {
        let f = fake(0);
        f.set_delay(Duration::from_secs(1));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(today(None));
        h.send(today(None));
        h.send(Request::LoadToday {
            from: now() - chrono::Duration::hours(13),
            to: None,
            band_dag_ids: ids(&["busy"]),
            other_dag_ids: ids(&["a", "b"]),
            since: None,
        });
        h.send(Request::LoadToday {
            from: now() - chrono::Duration::hours(12),
            to: Some(now() - chrono::Duration::hours(1)),
            band_dag_ids: ids(&["busy"]),
            other_dag_ids: ids(&["a", "b"]),
            since: None,
        });
        for _ in 0..3 {
            assert!(matches!(
                rx.recv().await.unwrap().body,
                ResponseBody::Today { .. }
            ));
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(rx.try_recv().is_err(), "the repeat was dropped");
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_today_load_sends_an_error_keyed_by_it() {
        let f = fake(0);
        f.set_list_dag_runs_batch(Err(ClientError::Network("down".into())));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(today(None));
        let ResponseBody::Error { request, .. } = rx.recv().await.unwrap().body else {
            panic!("no Error")
        };
        assert!(matches!(request, RequestKey::Today { full: true, .. }));
    }

    fn week_runs() -> Request {
        Request::LoadWeekRuns {
            dag_ids: ids(&["a", "b"]),
            from: now() - chrono::Duration::days(6),
            to: now(),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn week_runs_are_a_window_batch_plus_a_queued_batch_merged_by_run_id() {
        let f = fake(0);
        f.set_list_dag_runs_batch(Ok(vec![run("a")]));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(week_runs());
        let ResponseBody::WeekRuns { from, to, at, runs } = rx.recv().await.unwrap().body else {
            panic!("no WeekRuns")
        };
        assert_eq!((from, to), (now() - chrono::Duration::days(6), now()));
        assert_eq!(at, now(), "stamped when the fetch starts");
        // Both calls return the same canned run: one run id, kept once
        assert_eq!(runs.len(), 1);
        let q = f.batch_queries();
        assert_eq!(q.len(), 2, "{q:?}");
        let window = q.iter().find(|q| q.states.is_empty()).unwrap();
        assert_eq!(window.dag_ids, ["a", "b"]);
        assert_eq!(
            window.start_date_gte,
            Some(now() - chrono::Duration::days(6))
        );
        assert_eq!(window.start_date_lte, Some(now()));
        let queued = q.iter().find(|q| q.states == ["queued"]).unwrap();
        assert_eq!(queued.dag_ids, ["a", "b"]);
        assert_eq!(queued.start_date_gte, None);
        assert_eq!(queued.start_date_lte, None);
        assert_eq!(queued.execution_date_gte, None);
    }

    #[tokio::test(start_paused = true)]
    async fn week_changes_ask_for_runs_started_or_ended_since_and_queued_runs() {
        let f = fake(0);
        f.set_list_dag_runs_batch(Ok(vec![run("a")]));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        let since = now() - chrono::Duration::minutes(20);
        h.send(Request::LoadWeekChanges {
            dag_ids: ids(&["a", "b"]),
            since,
        });
        let ResponseBody::WeekChanges {
            since: answered_since,
            at,
            runs,
        } = rx.recv().await.unwrap().body
        else {
            panic!("no WeekChanges")
        };
        assert_eq!((answered_since, at), (since, now()));
        assert_eq!(runs.len(), 1, "one run id, kept once");
        let q = f.batch_queries();
        assert_eq!(q.len(), 3, "{q:?}");
        assert!(q.iter().all(|q| q.dag_ids == ["a", "b"]), "{q:?}");
        let started = |q: &&BatchRunQuery| {
            q.start_date_gte == Some(since) && q.end_date_gte.is_none() && q.states.is_empty()
        };
        let ended = |q: &&BatchRunQuery| {
            q.end_date_gte == Some(since) && q.start_date_gte.is_none() && q.states.is_empty()
        };
        let queued = |q: &&BatchRunQuery| {
            q.states == ["queued"] && q.start_date_gte.is_none() && q.end_date_gte.is_none()
        };
        assert_eq!(q.iter().filter(started).count(), 1, "{q:?}");
        assert_eq!(q.iter().filter(ended).count(), 1, "{q:?}");
        assert_eq!(q.iter().filter(queued).count(), 1, "{q:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn day_counts_ask_for_the_intervals_ending_that_day() {
        let f = fake(0);
        f.set_list_dag_runs(Ok(Page {
            items: vec![],
            total_entries: 21,
        }));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        let day = chrono::NaiveDate::from_ymd_opt(2026, 11, 25).unwrap();
        h.send(Request::LoadDayCounts {
            dag_id: "a".into(),
            day,
            zone: chrono_tz::Tz::UTC,
            interval_minutes: 60,
            finished: true,
        });
        let ResponseBody::DayCounts {
            dag_id,
            day: got,
            zone,
            counts,
            finished,
        } = rx.recv().await.unwrap().body
        else {
            panic!("no DayCounts")
        };
        assert_eq!(
            (dag_id.as_str(), got, zone, finished),
            ("a", day, chrono_tz::Tz::UTC, true)
        );
        assert_eq!((counts.total, counts.failed), (21, 21));
        let q = f.run_queries();
        assert_eq!(q.len(), 2, "all, and failed");
        let hour = chrono::Duration::minutes(60);
        let start = Utc.with_ymd_and_hms(2026, 11, 25, 0, 0, 0).unwrap();
        let end = start + chrono::Duration::days(1);
        for (id, query) in &q {
            assert_eq!(id, "a");
            assert_eq!(query.limit, 1);
            assert_eq!(query.execution_date_gte, Some(start - hour));
            assert_eq!(
                query.execution_date_lte,
                Some(end - hour - chrono::Duration::seconds(1))
            );
        }
        let mut states: Vec<_> = q.iter().map(|(_, q)| q.states.clone()).collect();
        states.sort();
        assert_eq!(
            states,
            vec![Vec::<String>::new(), vec!["failed".to_string()]]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn day_counts_cut_the_day_in_the_given_zone() {
        let f = fake(0);
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        let paris: chrono_tz::Tz = "Europe/Paris".parse().unwrap();
        h.send(Request::LoadDayCounts {
            dag_id: "a".into(),
            day: chrono::NaiveDate::from_ymd_opt(2026, 11, 25).unwrap(),
            zone: paris,
            interval_minutes: 0,
            finished: false,
        });
        rx.recv().await.unwrap();
        let q = f.run_queries();
        assert_eq!(
            q[0].1.execution_date_gte,
            Some(Utc.with_ymd_and_hms(2026, 11, 24, 23, 0, 0).unwrap())
        );
    }

    #[tokio::test(start_paused = true)]
    async fn day_counts_of_other_days_are_not_duplicates() {
        let f = fake(0);
        f.set_delay(Duration::from_secs(1));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        let load = |d: u32| Request::LoadDayCounts {
            dag_id: "a".into(),
            day: chrono::NaiveDate::from_ymd_opt(2026, 11, d).unwrap(),
            zone: chrono_tz::Tz::UTC,
            interval_minutes: 60,
            finished: true,
        };
        h.send(load(24));
        h.send(load(24));
        h.send(load(25));
        for _ in 0..2 {
            assert!(matches!(
                rx.recv().await.unwrap().body,
                ResponseBody::DayCounts { .. }
            ));
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(rx.try_recv().is_err(), "the repeat was dropped");
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_day_count_sends_an_error_keyed_by_it() {
        let f = fake(0);
        f.set_list_dag_runs(Err(ClientError::Network("down".into())));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::LoadDayCounts {
            dag_id: "a".into(),
            day: chrono::NaiveDate::from_ymd_opt(2026, 11, 25).unwrap(),
            zone: chrono_tz::Tz::UTC,
            interval_minutes: 60,
            finished: true,
        });
        let ResponseBody::Error { request, .. } = rx.recv().await.unwrap().body else {
            panic!("no Error")
        };
        assert!(matches!(request, RequestKey::DayCounts { .. }));
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_week_load_sends_an_error_keyed_by_it() {
        let f = fake(0);
        f.set_list_dag_runs_batch(Err(ClientError::Network("down".into())));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(week_runs());
        let ResponseBody::Error { request, .. } = rx.recv().await.unwrap().body else {
            panic!("no Error")
        };
        assert!(matches!(request, RequestKey::WeekRuns { .. }));
    }

    fn variable(key: &str) -> crate::airflow::types::Variable {
        crate::airflow::types::Variable {
            key: key.into(),
            value: Some("v".into()),
            description: None,
        }
    }

    fn connection(id: &str) -> crate::airflow::types::Connection {
        crate::airflow::types::Connection {
            connection_id: id.into(),
            conn_type: "http".into(),
            host: None,
            schema: None,
            login: None,
            port: None,
            description: None,
            extra: None,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn variables_and_connections_each_answer_one_response() {
        let f = fake(0);
        f.set_list_variables(Ok(vec![variable("a")]));
        f.set_list_connections(Ok(vec![connection("c1"), connection("c2")]));
        f.set_connection(Ok(connection("c1")));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::LoadVariables);
        let ResponseBody::Variables(vars) = rx.recv().await.unwrap().body else {
            panic!("no Variables")
        };
        assert_eq!(vars.len(), 1);
        h.send(Request::LoadConnections);
        let ResponseBody::Connections(conns) = rx.recv().await.unwrap().body else {
            panic!("no Connections")
        };
        assert_eq!(conns.len(), 2);
        h.send(Request::LoadConnection("c1".into()));
        let ResponseBody::Connection(conn) = rx.recv().await.unwrap().body else {
            panic!("no Connection")
        };
        assert_eq!(conn.connection_id, "c1");
        assert!(f.calls().contains(&"connection id=c1".to_string()));
    }

    #[tokio::test(start_paused = true)]
    async fn load_run_answers_found_or_an_error_keyed_by_the_run() {
        let f = fake(0);
        f.set_dag_run(Ok(serde_json::from_value(serde_json::json!({
            "dag_id": "d", "dag_run_id": "r", "run_type": "scheduled", "state": "success",
        }))
        .unwrap()));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        let ask = || Request::LoadRun {
            dag_id: "d".into(),
            run_id: "r".into(),
        };
        h.send(ask());
        assert!(matches!(
            rx.recv().await.unwrap().body,
            ResponseBody::Run { ref run_id, .. } if run_id == "r"
        ));
        f.set_dag_run(Err(ClientError::NotFound));
        h.send(ask());
        let ResponseBody::Error { request, error } = rx.recv().await.unwrap().body else {
            panic!("no Error")
        };
        assert_eq!(
            request,
            RequestKey::Run {
                dag_id: "d".into(),
                run_id: "r".into()
            }
        );
        assert_eq!(error, ClientError::NotFound);
    }

    #[tokio::test(start_paused = true)]
    async fn load_first_run_asks_for_the_oldest_run_and_answers_its_interval_end() {
        let f = fake(0);
        let first = |end: Option<&str>| -> Page<DagRun> {
            Page {
                items: end
                    .map(|end| {
                        serde_json::from_value(serde_json::json!({
                            "dag_id": "d", "dag_run_id": "r", "run_type": "scheduled",
                            "state": "success", "logical_date": "2026-11-25T06:00:00Z",
                            "data_interval_end": end,
                        }))
                        .unwrap()
                    })
                    .into_iter()
                    .collect(),
                total_entries: 9,
            }
        };
        f.set_list_dag_runs_for("d", Ok(first(Some("2026-11-26T06:00:00Z"))));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        let ask = || Request::LoadFirstRun { dag_id: "d".into() };
        h.send(ask());
        let ResponseBody::FirstRun { dag_id, since } = rx.recv().await.unwrap().body else {
            panic!("no FirstRun")
        };
        assert_eq!(dag_id, "d");
        assert_eq!(since, Some("2026-11-26T06:00:00Z".parse().unwrap()));
        let (id, query) = f.run_queries().pop().unwrap();
        assert_eq!(id, "d");
        assert_eq!(query.limit, 1);
        assert_eq!(query.order_by.as_deref(), Some("execution_date"));
        f.set_list_dag_runs_for("d", Ok(first(None)));
        h.send(ask());
        let ResponseBody::FirstRun { since, .. } = rx.recv().await.unwrap().body else {
            panic!("no FirstRun")
        };
        assert_eq!(since, None, "a DAG that never ran");
        f.set_list_dag_runs_for("d", Err(ClientError::NotFound));
        h.send(ask());
        let ResponseBody::Error { request, .. } = rx.recv().await.unwrap().body else {
            panic!("no Error")
        };
        assert_eq!(request, RequestKey::FirstRun("d".into()));
    }

    fn paused_dag(id: &str) -> Dag {
        let mut d = dag(id);
        d.is_paused = true;
        d
    }

    #[tokio::test(start_paused = true)]
    async fn set_paused_answers_with_the_dag() {
        let f = fake(1);
        let w = Arc::new(crate::airflow::fake::FakeWriter::default());
        w.answer_set_paused(Ok(paused_dag("a")));
        let (h, mut rx) = start_with_writer(&f, Some(w.clone()), Duration::from_secs(3600));
        check_ok(&f, &h, &mut rx).await;
        h.send(Request::SetPaused {
            dag_id: "a".into(),
            paused: true,
        });
        let ResponseBody::PausedSet { dag } = next(&mut rx).await.body else {
            panic!("no PausedSet")
        };
        assert!(dag.is_paused);
        assert_eq!(w.calls(), vec!["set_paused dag_id=a paused=true"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_worker_without_a_writer_refuses_set_paused() {
        let f = fake(1);
        let (h, mut rx) = start_with_writer(&f, None, Duration::from_secs(3600));
        check_ok(&f, &h, &mut rx).await;
        h.send(Request::SetPaused {
            dag_id: "a".into(),
            paused: true,
        });
        let body = next(&mut rx).await.body;
        assert!(
            matches!(
                body,
                ResponseBody::Error {
                    request: RequestKey::SetPaused { .. },
                    error: ClientError::NotAllowed(_),
                }
            ),
            "{body:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_write_is_an_error_and_is_not_retried() {
        let f = fake(1);
        let w = Arc::new(crate::airflow::fake::FakeWriter::default());
        w.answer_set_paused(Err(ClientError::Timeout));
        let (h, mut rx) = start_with_writer(&f, Some(w.clone()), Duration::from_secs(15));
        check_ok(&f, &h, &mut rx).await;
        h.send(Request::SetPaused {
            dag_id: "a".into(),
            paused: true,
        });
        let body = next(&mut rx).await.body;
        assert!(
            matches!(
                body,
                ResponseBody::Error {
                    request: RequestKey::SetPaused { .. },
                    error: ClientError::Timeout,
                }
            ),
            "{body:?}"
        );
        until_refresh_done(&mut rx).await;
        assert_eq!(w.calls().len(), 1);
    }

    fn a_trigger() -> crate::airflow::client::Trigger {
        crate::airflow::client::Trigger {
            conf: serde_json::json!({"window_days": 7})
                .as_object()
                .unwrap()
                .clone(),
            logical_date: None,
            note: None,
        }
    }

    fn a_run(dag_id: &str, run_id: &str) -> DagRun {
        serde_json::from_value(serde_json::json!({
            "dag_id": dag_id, "dag_run_id": run_id, "state": "queued", "run_type": "manual",
        }))
        .unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn trigger_answers_with_the_run() {
        let f = fake(1);
        let w = Arc::new(crate::airflow::fake::FakeWriter::default());
        w.answer_trigger(Ok(a_run("a", "manual__1")));
        let (h, mut rx) = start_with_writer(&f, Some(w.clone()), Duration::from_secs(3600));
        check_ok(&f, &h, &mut rx).await;
        h.send(Request::Trigger {
            dag_id: "a".into(),
            trigger: a_trigger(),
        });
        let ResponseBody::Triggered { dag_id, run } = next(&mut rx).await.body else {
            panic!("no Triggered")
        };
        assert_eq!(
            (dag_id.as_str(), run.dag_run_id.as_str()),
            ("a", "manual__1")
        );
        assert_eq!(
            w.calls(),
            vec![r#"trigger dag_id=a conf={"window_days":7} logical_date=none note=none"#]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_worker_without_a_writer_refuses_trigger() {
        let f = fake(1);
        let (h, mut rx) = start_with_writer(&f, None, Duration::from_secs(3600));
        check_ok(&f, &h, &mut rx).await;
        h.send(Request::Trigger {
            dag_id: "a".into(),
            trigger: a_trigger(),
        });
        let body = next(&mut rx).await.body;
        assert!(
            matches!(
                body,
                ResponseBody::Error {
                    request: RequestKey::Trigger { .. },
                    error: ClientError::NotAllowed(_),
                }
            ),
            "{body:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_trigger_is_an_error_and_is_not_retried() {
        let f = fake(1);
        let w = Arc::new(crate::airflow::fake::FakeWriter::default());
        w.answer_trigger(Err(ClientError::Timeout));
        let (h, mut rx) = start_with_writer(&f, Some(w.clone()), Duration::from_secs(15));
        check_ok(&f, &h, &mut rx).await;
        h.send(Request::Trigger {
            dag_id: "a".into(),
            trigger: a_trigger(),
        });
        let body = next(&mut rx).await.body;
        assert!(
            matches!(
                body,
                ResponseBody::Error {
                    request: RequestKey::Trigger { .. },
                    error: ClientError::Timeout,
                }
            ),
            "{body:?}"
        );
        until_refresh_done(&mut rx).await;
        assert_eq!(w.calls().len(), 1);
    }

    fn tiref(task: &str) -> crate::airflow::types::TiRef {
        crate::airflow::types::TiRef {
            dag_id: "a".into(),
            dag_run_id: "r".into(),
            task_id: task.into(),
            execution_date: None,
        }
    }

    fn a_clear() -> crate::airflow::client::Clear {
        crate::airflow::client::Clear {
            run_id: "r".into(),
            task_id: Some("load".into()),
            downstream: true,
            only_failed: false,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_clear_goes_through_the_writer() {
        let f = fake(1);
        let w = Arc::new(crate::airflow::fake::FakeWriter::default());
        w.answer_clear(Ok(vec![tiref("load")]));
        let (h, mut rx) = start_with_writer(&f, Some(w.clone()), Duration::from_secs(3600));
        check_ok(&f, &h, &mut rx).await;
        h.send(Request::Clear {
            dag_id: "a".into(),
            clear: a_clear(),
            dry_run: true,
        });
        let ResponseBody::ClearPreview { dag_id, clear, tis } = next(&mut rx).await.body else {
            panic!("no ClearPreview")
        };
        assert_eq!(
            (dag_id.as_str(), &clear, tis),
            ("a", &a_clear(), vec![tiref("load")])
        );
        h.send(Request::Clear {
            dag_id: "a".into(),
            clear: a_clear(),
            dry_run: false,
        });
        let ResponseBody::Cleared { dag_id, clear, tis } = next(&mut rx).await.body else {
            panic!("no Cleared")
        };
        assert_eq!(
            (dag_id.as_str(), &clear, tis),
            ("a", &a_clear(), vec![tiref("load")])
        );
        assert_eq!(
            w.calls(),
            vec![
                "clear dag_id=a run_id=r task_id=load downstream=true only_failed=false dry_run=true",
                "clear dag_id=a run_id=r task_id=load downstream=true only_failed=false dry_run=false",
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_worker_without_a_writer_refuses_clear() {
        let f = fake(1);
        let (h, mut rx) = start_with_writer(&f, None, Duration::from_secs(3600));
        check_ok(&f, &h, &mut rx).await;
        for dry_run in [true, false] {
            h.send(Request::Clear {
                dag_id: "a".into(),
                clear: a_clear(),
                dry_run,
            });
            let body = next(&mut rx).await.body;
            let ResponseBody::Error {
                request,
                error: ClientError::NotAllowed(_),
            } = &body
            else {
                panic!("{body:?}")
            };
            let expected = if dry_run {
                RequestKey::ClearPreview {
                    dag_id: "a".into(),
                    clear: a_clear(),
                }
            } else {
                RequestKey::Clear {
                    dag_id: "a".into(),
                    clear: a_clear(),
                }
            };
            assert_eq!(request, &expected);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_clear_answers_error() {
        let f = fake(1);
        let w = Arc::new(crate::airflow::fake::FakeWriter::default());
        w.answer_clear(Err(ClientError::Timeout));
        let (h, mut rx) = start_with_writer(&f, Some(w.clone()), Duration::from_secs(15));
        check_ok(&f, &h, &mut rx).await;
        h.send(Request::Clear {
            dag_id: "a".into(),
            clear: a_clear(),
            dry_run: false,
        });
        let body = next(&mut rx).await.body;
        assert!(
            matches!(
                body,
                ResponseBody::Error {
                    request: RequestKey::Clear { .. },
                    error: ClientError::Timeout,
                }
            ),
            "{body:?}"
        );
        until_refresh_done(&mut rx).await;
        assert_eq!(w.calls().len(), 1);
    }

    fn a_mark() -> crate::airflow::client::MarkTask {
        crate::airflow::client::MarkTask {
            run_id: "r".into(),
            task_id: "load".into(),
            map_index: None,
            state: crate::airflow::client::MarkState::Failed,
        }
    }

    async fn role_check_answer(
        answer: Option<Result<(), ClientError>>,
    ) -> (ResponseBody, Vec<String>) {
        let f = fake(1);
        let w = Arc::new(crate::airflow::fake::FakeWriter::default());
        let writer = answer.map(|a| {
            w.answer_role_check(a);
            w.clone()
        });
        let (h, mut rx) = start_with_writer(&f, writer.map(|w| w as _), Duration::from_secs(3600));
        check_ok(&f, &h, &mut rx).await;
        h.send_background(Request::RoleCheck { dag_id: "a".into() });
        let body = next(&mut rx).await.body;
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert!(rx.try_recv().is_err(), "one answer only");
        (body, w.calls())
    }

    #[tokio::test(start_paused = true)]
    async fn a_role_check_403_answers_view_only() {
        let (body, calls) = role_check_answer(Some(Err(ClientError::Forbidden))).await;
        assert!(
            matches!(body, ResponseBody::RoleChecked { view_only: true }),
            "{body:?}"
        );
        assert_eq!(calls, vec!["role_check dag_id=a"]);
    }

    #[tokio::test(start_paused = true)]
    async fn any_other_role_check_answer_is_writable() {
        for answer in [
            Ok(()),
            Err(ClientError::NotFound),
            Err(ClientError::Timeout),
            Err(ClientError::Network("down".into())),
        ] {
            let label = format!("{answer:?}");
            let (body, calls) = role_check_answer(Some(answer)).await;
            assert!(
                matches!(body, ResponseBody::RoleChecked { view_only: false }),
                "{label}: {body:?}"
            );
            assert_eq!(calls, vec!["role_check dag_id=a"], "{label}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_role_check_without_a_writer_calls_nothing() {
        let (body, calls) = role_check_answer(None).await;
        assert!(
            matches!(body, ResponseBody::RoleChecked { view_only: false }),
            "{body:?}"
        );
        assert!(calls.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_foreground_role_check_survives_a_switch_of_instance() {
        let f = fake(1);
        let w = Arc::new(crate::airflow::fake::FakeWriter::default());
        w.answer_role_check(Err(ClientError::Forbidden));
        let (h, mut rx) = start_with_writer(&f, Some(w.clone()), Duration::from_secs(3600));
        check_ok(&f, &h, &mut rx).await;
        h.send(Request::RoleCheck { dag_id: "a".into() });
        h.set_active(false);
        let body = next(&mut rx).await.body;
        assert!(
            matches!(body, ResponseBody::RoleChecked { view_only: true }),
            "{body:?}"
        );
        assert_eq!(w.calls(), vec!["role_check dag_id=a"]);
    }

    #[test]
    fn a_role_check_is_not_a_write() {
        assert!(!Request::RoleCheck { dag_id: "a".into() }.is_write());
    }

    #[tokio::test(start_paused = true)]
    async fn marks_go_through_the_writer() {
        use crate::airflow::client::MarkState;
        let f = fake(1);
        let w = Arc::new(crate::airflow::fake::FakeWriter::default());
        w.answer_mark_task(Ok(()));
        w.answer_mark_run(Ok(a_run("a", "r")));
        w.answer_mark_preview(Ok(vec![tiref("load")]));
        let (h, mut rx) = start_with_writer(&f, Some(w.clone()), Duration::from_secs(3600));
        check_ok(&f, &h, &mut rx).await;
        let reads = f.calls().len();
        h.send(Request::MarkPreview {
            dag_id: "a".into(),
            run_id: "r".into(),
            task_id: "load".into(),
        });
        let ResponseBody::MarkPreview {
            dag_id,
            run_id,
            task_id,
            tis,
        } = next(&mut rx).await.body
        else {
            panic!("no MarkPreview")
        };
        assert_eq!(
            (dag_id.as_str(), run_id.as_str(), task_id.as_str(), tis),
            ("a", "r", "load", vec![tiref("load")])
        );
        h.send(Request::MarkTask {
            dag_id: "a".into(),
            mark: a_mark(),
        });
        let ResponseBody::MarkedTask { dag_id, mark } = next(&mut rx).await.body else {
            panic!("no MarkedTask")
        };
        assert_eq!((dag_id.as_str(), &mark), ("a", &a_mark()));
        h.send(Request::MarkRun {
            dag_id: "a".into(),
            run_id: "r".into(),
            state: MarkState::Success,
        });
        let ResponseBody::MarkedRun { dag_id, run, state } = next(&mut rx).await.body else {
            panic!("no MarkedRun")
        };
        assert_eq!(
            (dag_id.as_str(), run.dag_run_id.as_str(), state),
            ("a", "r", MarkState::Success)
        );
        assert_eq!(
            w.calls(),
            vec![
                "mark_preview dag_id=a run_id=r task_id=load",
                "mark_task dag_id=a run_id=r task_id=load map_index=none state=failed",
                "mark_run dag_id=a run_id=r state=success",
            ]
        );
        assert_eq!(f.calls().len(), reads, "the read client was used");
    }

    #[tokio::test(start_paused = true)]
    async fn a_worker_without_a_writer_refuses_marks() {
        use crate::airflow::client::MarkState;
        let f = fake(1);
        let (h, mut rx) = start_with_writer(&f, None, Duration::from_secs(3600));
        check_ok(&f, &h, &mut rx).await;
        let requests = [
            (
                Request::MarkTask {
                    dag_id: "a".into(),
                    mark: a_mark(),
                },
                RequestKey::MarkTask {
                    dag_id: "a".into(),
                    mark: a_mark(),
                },
            ),
            (
                Request::MarkRun {
                    dag_id: "a".into(),
                    run_id: "r".into(),
                    state: MarkState::Failed,
                },
                RequestKey::MarkRun {
                    dag_id: "a".into(),
                    run_id: "r".into(),
                    state: MarkState::Failed,
                },
            ),
            (
                Request::MarkPreview {
                    dag_id: "a".into(),
                    run_id: "r".into(),
                    task_id: "load".into(),
                },
                RequestKey::MarkPreview {
                    dag_id: "a".into(),
                    run_id: "r".into(),
                    task_id: "load".into(),
                },
            ),
        ];
        for (request, key) in requests {
            assert!(request.is_write());
            assert_eq!(request.key(), key);
            h.send(request);
            let body = next(&mut rx).await.body;
            let ResponseBody::Error {
                request,
                error: ClientError::NotAllowed(_),
            } = &body
            else {
                panic!("{body:?}")
            };
            assert_eq!(request, &key);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_mark_answers_error() {
        let f = fake(1);
        let w = Arc::new(crate::airflow::fake::FakeWriter::default());
        w.answer_mark_task(Err(ClientError::Timeout));
        let (h, mut rx) = start_with_writer(&f, Some(w.clone()), Duration::from_secs(15));
        check_ok(&f, &h, &mut rx).await;
        h.send(Request::MarkTask {
            dag_id: "a".into(),
            mark: a_mark(),
        });
        let body = next(&mut rx).await.body;
        assert!(
            matches!(
                body,
                ResponseBody::Error {
                    request: RequestKey::MarkTask { .. },
                    error: ClientError::Timeout,
                }
            ),
            "{body:?}"
        );
        until_refresh_done(&mut rx).await;
        assert_eq!(w.calls().len(), 1);
    }

    fn var_with(key: &str, value: &str) -> Variable {
        Variable {
            key: key.into(),
            value: Some(value.into()),
            description: None,
        }
    }

    fn an_edit(opened: Variable) -> Request {
        Request::EditVariable {
            opened,
            edit: crate::airflow::client::VariableEdit {
                value: "new".into(),
                value_changed: true,
                description: None,
            },
        }
    }

    fn variable_reads(f: &FakeClient) -> Vec<String> {
        f.calls()
            .into_iter()
            .filter(|c| c.starts_with("variable key="))
            .collect()
    }

    #[tokio::test(start_paused = true)]
    async fn an_add_reads_then_writes() {
        let f = fake(1);
        f.set_variable(Err(ClientError::NotFound));
        let w = Arc::new(crate::airflow::fake::FakeWriter::default());
        w.answer_add_variable(Ok(()));
        let (h, mut rx) = start_with_writer(&f, Some(w.clone()), Duration::from_secs(3600));
        check_ok(&f, &h, &mut rx).await;
        h.send(Request::AddVariable {
            variable: var_with("write_a", "v"),
        });
        let body = next(&mut rx).await.body;
        let ResponseBody::ItemWritten { item, key, write } = body else {
            panic!("no ItemWritten: {body:?}")
        };
        assert_eq!(item, Item::Variable);
        assert_eq!(key, "write_a");
        assert_eq!(write, ItemWrite::Added);
        assert_eq!(variable_reads(&f), vec!["variable key=write_a"]);
        assert_eq!(w.calls(), vec!["add_variable key=write_a"]);
    }

    #[tokio::test(start_paused = true)]
    async fn an_add_of_an_existing_key_stops_unsent() {
        let f = fake(1);
        f.set_variable(Ok(var_with("write_a", "v")));
        let w = Arc::new(crate::airflow::fake::FakeWriter::default());
        let (h, mut rx) = start_with_writer(&f, Some(w.clone()), Duration::from_secs(3600));
        check_ok(&f, &h, &mut rx).await;
        h.send(Request::AddVariable {
            variable: var_with("write_a", "v"),
        });
        let body = next(&mut rx).await.body;
        let ResponseBody::ItemStopped {
            key, write, stop, ..
        } = body
        else {
            panic!("no ItemStopped: {body:?}")
        };
        assert_eq!(key, "write_a");
        assert_eq!(write, ItemWrite::Added);
        assert_eq!(stop, Stop::Exists);
        assert!(w.calls().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn an_edit_stops_when_someone_changed_it() {
        let f = fake(1);
        f.set_variable(Ok(var_with("write_a", "b")));
        let w = Arc::new(crate::airflow::fake::FakeWriter::default());
        let (h, mut rx) = start_with_writer(&f, Some(w.clone()), Duration::from_secs(3600));
        check_ok(&f, &h, &mut rx).await;
        h.send(an_edit(var_with("write_a", "a")));
        let body = next(&mut rx).await.body;
        let ResponseBody::ItemStopped { write, stop, .. } = body else {
            panic!("no ItemStopped: {body:?}")
        };
        assert_eq!(write, ItemWrite::Saved);
        assert_eq!(stop, Stop::Changed);
        assert!(w.calls().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn an_edit_or_delete_of_a_gone_key_stops() {
        let f = fake(1);
        f.set_variable(Err(ClientError::NotFound));
        let w = Arc::new(crate::airflow::fake::FakeWriter::default());
        let (h, mut rx) = start_with_writer(&f, Some(w.clone()), Duration::from_secs(3600));
        check_ok(&f, &h, &mut rx).await;
        h.send(an_edit(var_with("write_a", "a")));
        let body = next(&mut rx).await.body;
        assert!(
            matches!(
                body,
                ResponseBody::ItemStopped {
                    item: Item::Variable,
                    write: ItemWrite::Saved,
                    stop: Stop::Gone,
                    ..
                }
            ),
            "{body:?}"
        );
        h.send(Request::DeleteVariable {
            opened: var_with("write_a", "a"),
        });
        let body = next(&mut rx).await.body;
        assert!(
            matches!(
                body,
                ResponseBody::ItemStopped {
                    item: Item::Variable,
                    write: ItemWrite::Deleted,
                    stop: Stop::Gone,
                    ..
                }
            ),
            "{body:?}"
        );
        assert!(w.calls().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_check_stops_unsent() {
        let f = fake(1);
        f.set_variable(Err(ClientError::Timeout));
        let w = Arc::new(crate::airflow::fake::FakeWriter::default());
        let (h, mut rx) = start_with_writer(&f, Some(w.clone()), Duration::from_secs(3600));
        check_ok(&f, &h, &mut rx).await;
        h.send(Request::AddVariable {
            variable: var_with("write_a", "v"),
        });
        let body = next(&mut rx).await.body;
        let ResponseBody::ItemStopped { stop, .. } = body else {
            panic!("no ItemStopped: {body:?}")
        };
        assert_eq!(stop, Stop::CheckFailed(ClientError::Timeout));
        assert!(w.calls().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn an_unchanged_variable_is_written() {
        let f = fake(1);
        f.set_variable(Ok(var_with("write_a", "a")));
        let w = Arc::new(crate::airflow::fake::FakeWriter::default());
        w.answer_edit_variable(Ok(()));
        w.answer_delete_variable(Ok(()));
        let (h, mut rx) = start_with_writer(&f, Some(w.clone()), Duration::from_secs(3600));
        check_ok(&f, &h, &mut rx).await;
        h.send(an_edit(var_with("write_a", "a")));
        let body = next(&mut rx).await.body;
        assert!(
            matches!(
                body,
                ResponseBody::ItemWritten {
                    item: Item::Variable,
                    write: ItemWrite::Saved,
                    ..
                }
            ),
            "{body:?}"
        );
        h.send(Request::DeleteVariable {
            opened: var_with("write_a", "a"),
        });
        let body = next(&mut rx).await.body;
        assert!(
            matches!(
                body,
                ResponseBody::ItemWritten {
                    item: Item::Variable,
                    write: ItemWrite::Deleted,
                    ..
                }
            ),
            "{body:?}"
        );
        assert_eq!(
            w.calls(),
            vec![
                "edit_variable key=write_a value_changed=true description=none",
                "delete_variable key=write_a"
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_worker_without_a_writer_refuses_variable_writes_without_reading() {
        let f = fake(1);
        f.set_variable(Ok(var_with("write_a", "a")));
        let (h, mut rx) = start_with_writer(&f, None, Duration::from_secs(3600));
        check_ok(&f, &h, &mut rx).await;
        let requests = vec![
            Request::AddVariable {
                variable: var_with("write_a", "a"),
            },
            an_edit(var_with("write_a", "a")),
            Request::DeleteVariable {
                opened: var_with("write_a", "a"),
            },
        ];
        for request in requests {
            assert!(request.is_write());
            h.send(request);
            let body = next(&mut rx).await.body;
            assert!(
                matches!(
                    body,
                    ResponseBody::Error {
                        error: ClientError::NotAllowed(_),
                        ..
                    }
                ),
                "{body:?}"
            );
        }
        assert!(variable_reads(&f).is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_variable_write_answers_error() {
        let f = fake(1);
        f.set_variable(Ok(var_with("write_a", "a")));
        let w = Arc::new(crate::airflow::fake::FakeWriter::default());
        w.answer_edit_variable(Err(ClientError::Timeout));
        let (h, mut rx) = start_with_writer(&f, Some(w.clone()), Duration::from_secs(15));
        check_ok(&f, &h, &mut rx).await;
        h.send(an_edit(var_with("write_a", "a")));
        let body = next(&mut rx).await.body;
        assert!(
            matches!(
                body,
                ResponseBody::Error {
                    request: RequestKey::EditVariable { .. },
                    error: ClientError::Timeout,
                }
            ),
            "{body:?}"
        );
        assert_eq!(w.calls().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn load_variable_answers_the_variable() {
        let f = fake(1);
        f.set_variable(Ok(var_with("write_a", "a")));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        check_ok(&f, &h, &mut rx).await;
        h.send(Request::LoadVariable("write_a".into()));
        let ResponseBody::Variable(v) = next(&mut rx).await.body else {
            panic!("no Variable")
        };
        assert_eq!(v.key, "write_a");
    }

    #[tokio::test(start_paused = true)]
    async fn web_login_request_answers_with_the_login_or_an_error() {
        let f = fake(0);
        f.set_web_login(Ok(crate::airflow::client::WebLogin {
            origin: "https://h".into(),
            login_url: "https://h/aws_mwaa/aws-console-sso?login=true#tok".into(),
        }));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::MintWebLogin);
        let ResponseBody::WebLogin(login) = rx.recv().await.unwrap().body else {
            panic!("no WebLogin")
        };
        assert_eq!(login.origin, "https://h");
        assert!(login.login_url.ends_with("#tok"));

        f.set_web_login(Err(ClientError::Login(
            crate::airflow::client::LoginError::CredentialsExpired,
        )));
        h.send(Request::MintWebLogin);
        let body = rx.recv().await.unwrap().body;
        assert!(matches!(
            body,
            ResponseBody::Error {
                request: RequestKey::WebLogin,
                ..
            }
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_variables_load_sends_an_error_keyed_by_it() {
        let f = fake(0);
        f.set_list_variables(Err(ClientError::Forbidden));
        f.set_list_connections(Err(ClientError::Network("down".into())));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::LoadVariables);
        let ResponseBody::Error { request, error } = rx.recv().await.unwrap().body else {
            panic!("no Error")
        };
        assert_eq!(request, RequestKey::Variables);
        assert!(matches!(error, ClientError::Forbidden));
        h.send(Request::LoadConnections);
        let ResponseBody::Error { request, .. } = rx.recv().await.unwrap().body else {
            panic!("no Error")
        };
        assert_eq!(request, RequestKey::Connections);
    }

    #[tokio::test(start_paused = true)]
    async fn failures_are_counted_per_dag() {
        let f = fake(2);
        f.set_list_dag_runs_batch(Ok(vec![run("d0"), run("d0"), run("d1")]));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::RefreshDagList);
        let out = until_refresh_done(&mut rx).await;
        let Some(ResponseBody::Failures24h(m)) = out.last() else {
            panic!("no failures: {out:?}")
        };
        assert_eq!(m.get("d0"), Some(&2));
        assert_eq!(m.get("d1"), Some(&1));
    }

    #[tokio::test(start_paused = true)]
    async fn duplicate_requests_are_dropped() {
        let f = slow_fake(Duration::from_secs(1));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        for _ in 0..3 {
            h.send(event_log_request());
        }
        let body = next(&mut rx).await.body;
        assert!(matches!(body, ResponseBody::EventLog { .. }), "{body:?}");
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(count(&f.calls(), "event_logs"), 1);
        assert!(rx.try_recv().is_err());
        h.send(event_log_request());
        next(&mut rx).await;
        assert_eq!(count(&f.calls(), "event_logs"), 2);
    }

    fn list_with(paused: bool) -> Vec<Dag> {
        let mut d = dag("d0");
        d.is_paused = paused;
        vec![d]
    }

    /// The rest of a refresh, or `None` when it doesn't end within 30 s.
    async fn refresh_within_30s(
        rx: &mut mpsc::UnboundedReceiver<Response>,
    ) -> Option<Vec<ResponseBody>> {
        tokio::time::timeout(Duration::from_secs(30), until_refresh_done(rx))
            .await
            .ok()
    }

    fn last_dag_list(out: &[ResponseBody]) -> Option<&Vec<Dag>> {
        out.iter().rev().find_map(|b| match b {
            ResponseBody::DagList { dags, .. } => Some(dags),
            _ => None,
        })
    }

    #[tokio::test(start_paused = true)]
    async fn a_refresh_asked_for_while_one_runs_runs_once_more_after_it() {
        let f = fake(1);
        f.set_delay(Duration::from_secs(1));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::RefreshDagList);
        let first = next(&mut rx).await.body;
        assert_eq!(last_dag_list(&[first]), Some(&list_with(false)));
        // Two fresh asks while it runs, then Airflow changes
        h.send_fresh(Request::RefreshDagList);
        h.send_fresh(Request::RefreshDagList);
        tokio::task::yield_now().await;
        f.set_list_dags(Ok(list_with(true)));
        refresh_within_30s(&mut rx)
            .await
            .expect("the first refresh ends");
        let again = refresh_within_30s(&mut rx)
            .await
            .expect("a second refresh runs");
        assert_eq!(last_dag_list(&again), Some(&list_with(true)));
        let calls = f.calls();
        let lists: Vec<usize> = (0..calls.len())
            .filter(|&i| calls[i] == "list_dags")
            .collect();
        let first_end = calls
            .iter()
            .position(|c| c.starts_with("list_dag_runs_batch"));
        assert!(
            matches!((lists.as_slice(), first_end), ([_, second], Some(end)) if *second > end),
            "the second list call comes after the first refresh: {calls:?}"
        );
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_eq!(count(&f.calls(), "list_dags"), 2, "both asks share one run");
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn a_fresh_ask_that_joins_runs_once_more() {
        let f = fake(0);
        f.set_delay(Duration::from_secs(1));
        f.set_dag_details(Ok(details_value("x")));
        f.set_list_tasks(Ok(vec![task("a")]));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        let load = || Request::LoadDagDetails { dag_id: "x".into() };
        h.send(load());
        // The first load has read the DAG and waits on its tasks
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(count(&f.calls(), "dag_details"), 1);
        h.send_fresh(load());
        tokio::task::yield_now().await;
        let mut paused = details_value("x");
        paused.dag.is_paused = true;
        f.set_dag_details(Ok(paused));
        let is_paused = |body: ResponseBody| match body {
            ResponseBody::DagDetails { details, .. } => details.dag.is_paused,
            other => panic!("{other:?}"),
        };
        assert!(!is_paused(next(&mut rx).await.body), "the first load");
        let again = tokio::time::timeout(Duration::from_secs(30), rx.recv())
            .await
            .expect("a second load runs")
            .unwrap();
        assert!(is_paused(again.body));
        assert_eq!(count(&f.calls(), "dag_details"), 2);
        // Another DAG's load is not the same request
        h.send(Request::LoadDagDetails { dag_id: "y".into() });
        next(&mut rx).await;
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn a_plain_ask_that_joins_does_not_run_again() {
        let f = fake(0);
        f.set_delay(Duration::from_secs(1));
        f.set_dag_details(Ok(details_value("x")));
        f.set_list_tasks(Ok(vec![task("a")]));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        let load = || Request::LoadDagDetails { dag_id: "x".into() };
        h.send(load());
        tokio::time::sleep(Duration::from_millis(500)).await;
        h.send(load());
        tokio::task::yield_now().await;
        next(&mut rx).await;
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_eq!(count(&f.calls(), "dag_details"), 1);
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn a_write_sent_in_the_background_runs_in_the_foreground() {
        let f = fake(1);
        let w = Arc::new(crate::airflow::fake::FakeWriter::default());
        w.answer_set_paused(Err(ClientError::Forbidden));
        let (h, mut rx) = start_with_writer(&f, Some(w.clone()), Duration::from_secs(3600));
        check_ok(&f, &h, &mut rx).await;
        h.send_background(Request::SetPaused {
            dag_id: "a".into(),
            paused: true,
        });
        let body = next(&mut rx).await.body;
        assert!(
            matches!(
                body,
                ResponseBody::Error {
                    request: RequestKey::SetPaused { .. },
                    error: ClientError::Forbidden,
                }
            ),
            "{body:?}"
        );
    }

    /// A tick while a refresh runs adds no refresh after it: the next one
    /// waits for the next tick.
    #[tokio::test(start_paused = true)]
    async fn a_tick_while_a_refresh_runs_adds_no_refresh_after_it() {
        let f = fake(1);
        let (h, mut rx) = start(&f, Duration::from_secs(7));
        h.set_active(true);
        check_ok(&f, &h, &mut rx).await;
        f.set_delay(Duration::from_secs(10));
        // The first tick's refresh takes 30 s, past the next ticks
        until_refresh_done(&mut rx).await;
        let ended = Instant::now();
        loop {
            if matches!(next(&mut rx).await.body, ResponseBody::DagList { .. }) {
                break;
            }
        }
        assert!(
            ended.elapsed() > Duration::from_secs(10),
            "the next refresh started at once: {:?}",
            ended.elapsed()
        );
    }

    #[test]
    fn different_writes_never_share_a_request_and_the_same_write_does() {
        use crate::airflow::client::{Clear, Trigger};
        let clear = |run: &str, dry_run| Request::Clear {
            dag_id: "a".into(),
            clear: Clear {
                run_id: run.into(),
                task_id: Some("load".into()),
                downstream: false,
                only_failed: false,
            },
            dry_run,
        };
        let trigger = |conf: serde_json::Value| Request::Trigger {
            dag_id: "a".into(),
            trigger: Trigger {
                conf: conf.as_object().unwrap().clone(),
                logical_date: None,
                note: None,
            },
        };
        assert_ne!(clear("r1", false).key(), clear("r2", false).key());
        assert_ne!(clear("r1", true).key(), clear("r2", true).key());
        assert_ne!(
            trigger(serde_json::json!({"a": 1})).key(),
            trigger(serde_json::json!({"a": 2})).key()
        );
        assert_eq!(
            trigger(serde_json::json!({"a": 1, "b": 2})).key(),
            trigger(serde_json::json!({"b": 2, "a": 1})).key()
        );
        let mut lanes = Lanes::default();
        assert!(matches!(
            lanes.admit(clear("r1", false), false),
            Admit::Start(..)
        ));
        assert!(
            matches!(lanes.admit(clear("r2", false), false), Admit::Start(..)),
            "a different clear is its own request"
        );
        assert!(
            matches!(lanes.admit(clear("r1", false), false), Admit::Join(..)),
            "the same clear is sent once"
        );
    }

    #[test]
    fn a_fresh_ask_never_runs_a_write_again() {
        let mut lanes = Lanes::default();
        let write = Request::SetPaused {
            dag_id: "a".into(),
            paused: true,
        };
        let Admit::Start(_, watch) = lanes.admit(write.clone(), false) else {
            panic!("the write did not start")
        };
        let Admit::Join(ask, joined) = lanes.admit(write, false) else {
            panic!("the same write did not join")
        };
        lanes.run_again(ask, true, &joined);
        assert!(!watch.close(), "the task sends the write once");
        assert!(lanes.restart.is_empty());
    }

    #[test]
    fn different_variable_writes_never_share_a_request_and_the_same_write_does() {
        let described = |value: &str, description: Option<&str>| Variable {
            description: description.map(Into::into),
            ..var_with("k", value)
        };
        let add = |value: &str| Request::AddVariable {
            variable: var_with("k", value),
        };
        let save_of = |opened: Variable, value: &str, value_changed, description: Option<&str>| {
            Request::EditVariable {
                opened,
                edit: crate::airflow::client::VariableEdit {
                    value: value.into(),
                    value_changed,
                    description: description.map(Into::into),
                },
            }
        };
        let save = |value: &str| save_of(var_with("k", "old"), value, true, None);
        let delete = |opened: &str| Request::DeleteVariable {
            opened: var_with("k", opened),
        };

        assert_ne!(add("a").key(), add("b").key());
        assert_ne!(
            add("a").key(),
            Request::AddVariable {
                variable: described("a", Some("d")),
            }
            .key(),
            "an add with another description"
        );
        assert_ne!(save("a").key(), save("b").key());
        assert_ne!(
            save_of(var_with("k", "old"), "a", true, None).key(),
            save_of(var_with("k", "old"), "a", true, Some("d")).key(),
            "a save that also sets the description"
        );
        assert_ne!(
            save_of(var_with("k", "old"), "old", true, None).key(),
            save_of(var_with("k", "old"), "old", false, None).key(),
            "a save that sends the value and one that leaves it"
        );
        assert_ne!(
            save_of(var_with("k", "a"), "new", true, None).key(),
            save_of(var_with("k", "b"), "new", true, None).key(),
            "the same change checked against another value"
        );
        assert_ne!(
            save_of(described("a", None), "new", true, None).key(),
            save_of(described("a", Some("d")), "new", true, None).key(),
            "the same change checked against another description"
        );
        assert_ne!(delete("a").key(), delete("b").key());
        assert_eq!(save("a").key(), save("a").key());

        let mut lanes = Lanes::default();
        for (first, again, other) in [
            (add("a"), add("a"), add("b")),
            (save("a"), save("a"), save("b")),
            (delete("a"), delete("a"), delete("b")),
        ] {
            let case = format!("{first:?}");
            assert!(
                matches!(lanes.admit(first, false), Admit::Start(..)),
                "{case}"
            );
            assert!(
                matches!(lanes.admit(other, false), Admit::Start(..)),
                "{case}: a different write is its own request"
            );
            assert!(
                matches!(lanes.admit(again, false), Admit::Join(..)),
                "{case}: the same write is sent once"
            );
        }
    }

    #[test]
    fn after_read_decides_every_case() {
        let same = |a: &&str| *a == "a";
        let add = |read: Result<&str, ClientError>| after_read(read, None::<fn(&&str) -> bool>);
        let change = |read: Result<&str, ClientError>| after_read(read, Some(same));
        assert_eq!(add(Ok("a")), Err(Stop::Exists));
        assert_eq!(add(Err(ClientError::NotFound)), Ok(()));
        assert_eq!(
            add(Err(ClientError::Timeout)),
            Err(Stop::CheckFailed(ClientError::Timeout))
        );
        assert_eq!(change(Ok("a")), Ok(()));
        assert_eq!(change(Ok("b")), Err(Stop::Changed));
        assert_eq!(change(Err(ClientError::NotFound)), Err(Stop::Gone));
        assert_eq!(
            change(Err(ClientError::Timeout)),
            Err(Stop::CheckFailed(ClientError::Timeout))
        );
    }

    fn conn_with(id: &str, host: &str) -> crate::airflow::types::Connection {
        crate::airflow::types::Connection {
            host: Some(host.into()),
            ..connection(id)
        }
    }

    fn new_conn(id: &str, host: &str) -> crate::airflow::client::NewConnection {
        crate::airflow::client::NewConnection {
            connection_id: id.into(),
            conn_type: "http".into(),
            host: Some(host.into()),
            schema: None,
            login: None,
            port: None,
            password: None,
            description: None,
            extra: None,
        }
    }

    fn a_conn_edit(opened: crate::airflow::types::Connection, host: &str) -> Request {
        Request::EditConnection {
            opened,
            edit: crate::airflow::client::ConnectionEdit {
                changes: vec![crate::airflow::client::ConnChange::Host(Some(host.into()))],
            },
        }
    }

    #[test]
    fn debug_of_a_connection_request_leaves_out_the_opened_extra() {
        let opened = crate::airflow::types::Connection {
            extra: Some("hush".into()),
            ..conn_with("write_c", "h")
        };
        let edit = a_conn_edit(opened.clone(), "h2");
        let delete = Request::DeleteConnection { opened };
        for r in [edit, delete] {
            for shown in [format!("{r:?}"), format!("{:?}", r.key())] {
                assert!(!shown.contains("hush"), "{shown}");
                assert!(shown.contains("write_c"), "{shown}");
            }
        }
    }

    fn connection_reads(f: &FakeClient) -> Vec<String> {
        f.calls()
            .into_iter()
            .filter(|c| c.starts_with("connection id="))
            .collect()
    }

    #[tokio::test(start_paused = true)]
    async fn a_connection_add_reads_then_writes() {
        let f = fake(1);
        f.set_connection(Err(ClientError::NotFound));
        let w = Arc::new(crate::airflow::fake::FakeWriter::default());
        w.answer_add_connection(Ok(()));
        let (h, mut rx) = start_with_writer(&f, Some(w.clone()), Duration::from_secs(3600));
        check_ok(&f, &h, &mut rx).await;
        h.send(Request::AddConnection {
            connection: new_conn("write_c", "h"),
        });
        let body = next(&mut rx).await.body;
        let ResponseBody::ItemWritten { item, key, write } = body else {
            panic!("no ItemWritten: {body:?}")
        };
        assert_eq!(item, Item::Connection);
        assert_eq!(key, "write_c");
        assert_eq!(write, ItemWrite::Added);
        assert_eq!(connection_reads(&f), vec!["connection id=write_c"]);
        assert_eq!(w.calls(), vec!["add_connection id=write_c"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_connection_add_of_an_existing_id_stops_unsent() {
        let f = fake(1);
        f.set_connection(Ok(conn_with("write_c", "h")));
        let w = Arc::new(crate::airflow::fake::FakeWriter::default());
        let (h, mut rx) = start_with_writer(&f, Some(w.clone()), Duration::from_secs(3600));
        check_ok(&f, &h, &mut rx).await;
        h.send(Request::AddConnection {
            connection: new_conn("write_c", "h"),
        });
        let body = next(&mut rx).await.body;
        assert!(
            matches!(
                body,
                ResponseBody::ItemStopped {
                    item: Item::Connection,
                    write: ItemWrite::Added,
                    stop: Stop::Exists,
                    ..
                }
            ),
            "{body:?}"
        );
        assert!(w.calls().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_connection_edit_stops_when_someone_changed_it() {
        let f = fake(1);
        f.set_connection(Ok(conn_with("write_c", "b")));
        let w = Arc::new(crate::airflow::fake::FakeWriter::default());
        let (h, mut rx) = start_with_writer(&f, Some(w.clone()), Duration::from_secs(3600));
        check_ok(&f, &h, &mut rx).await;
        h.send(a_conn_edit(conn_with("write_c", "a"), "new"));
        let body = next(&mut rx).await.body;
        let ResponseBody::ItemStopped {
            item, write, stop, ..
        } = body
        else {
            panic!("no ItemStopped: {body:?}")
        };
        assert_eq!(item, Item::Connection);
        assert_eq!(write, ItemWrite::Saved);
        assert_eq!(stop, Stop::Changed);
        assert!(w.calls().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_connection_edit_or_delete_of_a_gone_id_stops() {
        let f = fake(1);
        f.set_connection(Err(ClientError::NotFound));
        let w = Arc::new(crate::airflow::fake::FakeWriter::default());
        let (h, mut rx) = start_with_writer(&f, Some(w.clone()), Duration::from_secs(3600));
        check_ok(&f, &h, &mut rx).await;
        h.send(a_conn_edit(conn_with("write_c", "a"), "new"));
        let body = next(&mut rx).await.body;
        assert!(
            matches!(
                body,
                ResponseBody::ItemStopped {
                    item: Item::Connection,
                    write: ItemWrite::Saved,
                    stop: Stop::Gone,
                    ..
                }
            ),
            "{body:?}"
        );
        h.send(Request::DeleteConnection {
            opened: conn_with("write_c", "a"),
        });
        let body = next(&mut rx).await.body;
        assert!(
            matches!(
                body,
                ResponseBody::ItemStopped {
                    item: Item::Connection,
                    write: ItemWrite::Deleted,
                    stop: Stop::Gone,
                    ..
                }
            ),
            "{body:?}"
        );
        assert!(w.calls().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_connection_edit_and_delete_write_when_unchanged() {
        let f = fake(1);
        f.set_connection(Ok(conn_with("write_c", "a")));
        let w = Arc::new(crate::airflow::fake::FakeWriter::default());
        w.answer_edit_connection(Ok(()));
        w.answer_delete_connection(Ok(()));
        let (h, mut rx) = start_with_writer(&f, Some(w.clone()), Duration::from_secs(3600));
        check_ok(&f, &h, &mut rx).await;
        h.send(a_conn_edit(conn_with("write_c", "a"), "new"));
        let body = next(&mut rx).await.body;
        assert!(
            matches!(
                body,
                ResponseBody::ItemWritten {
                    item: Item::Connection,
                    write: ItemWrite::Saved,
                    ..
                }
            ),
            "{body:?}"
        );
        h.send(Request::DeleteConnection {
            opened: conn_with("write_c", "a"),
        });
        let body = next(&mut rx).await.body;
        assert!(
            matches!(
                body,
                ResponseBody::ItemWritten {
                    item: Item::Connection,
                    write: ItemWrite::Deleted,
                    ..
                }
            ),
            "{body:?}"
        );
        assert_eq!(
            w.calls(),
            vec![
                "edit_connection id=write_c fields=host",
                "delete_connection id=write_c"
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_worker_without_a_writer_refuses_connection_writes_without_reading() {
        let f = fake(1);
        f.set_connection(Ok(conn_with("write_c", "a")));
        let (h, mut rx) = start_with_writer(&f, None, Duration::from_secs(3600));
        check_ok(&f, &h, &mut rx).await;
        let requests = vec![
            Request::AddConnection {
                connection: new_conn("write_c", "a"),
            },
            a_conn_edit(conn_with("write_c", "a"), "new"),
            Request::DeleteConnection {
                opened: conn_with("write_c", "a"),
            },
        ];
        for request in requests {
            assert!(request.is_write());
            h.send(request);
            let body = next(&mut rx).await.body;
            assert!(
                matches!(
                    body,
                    ResponseBody::Error {
                        error: ClientError::NotAllowed(_),
                        ..
                    }
                ),
                "{body:?}"
            );
        }
        assert!(connection_reads(&f).is_empty());
    }

    #[test]
    fn different_connection_writes_never_share_a_request_and_the_same_write_does() {
        let add = |host: &str| Request::AddConnection {
            connection: new_conn("c", host),
        };
        let save_of = |opened: &str, host: &str| a_conn_edit(conn_with("c", opened), host);
        let delete = |opened: &str| Request::DeleteConnection {
            opened: conn_with("c", opened),
        };

        assert_ne!(add("a").key(), add("b").key());
        assert_ne!(
            add("a").key(),
            Request::AddConnection {
                connection: crate::airflow::client::NewConnection {
                    password: Some("p".into()),
                    ..new_conn("c", "a")
                },
            }
            .key(),
            "an add with a password"
        );
        assert_ne!(save_of("old", "a").key(), save_of("old", "b").key());
        assert_ne!(
            save_of("a", "new").key(),
            save_of("b", "new").key(),
            "the same change checked against another opened copy"
        );
        assert_ne!(delete("a").key(), delete("b").key());
        assert_eq!(save_of("old", "a").key(), save_of("old", "a").key());

        let mut lanes = Lanes::default();
        for (first, again, other) in [
            (add("a"), add("a"), add("b")),
            (
                save_of("old", "a"),
                save_of("old", "a"),
                save_of("old", "b"),
            ),
            (delete("a"), delete("a"), delete("b")),
        ] {
            let case = format!("{first:?}");
            assert!(
                matches!(lanes.admit(first, false), Admit::Start(..)),
                "{case}"
            );
            assert!(
                matches!(lanes.admit(other, false), Admit::Start(..)),
                "{case}: a different write is its own request"
            );
            assert!(
                matches!(lanes.admit(again, false), Admit::Join(..)),
                "{case}: the same write is sent once"
            );
        }
    }

    #[test]
    fn a_write_admitted_in_the_background_starts_now() {
        let mut lanes = Lanes::default();
        let write = Request::SetPaused {
            dag_id: "a".into(),
            paused: true,
        };
        assert!(matches!(lanes.admit(write, true), Admit::Start(..)));
        assert!(lanes.queued.is_empty());
    }

    #[test]
    fn an_ask_after_the_task_answered_starts_the_request_once_its_key_is_free() {
        let details = || Request::LoadDagDetails { dag_id: "x".into() };
        let runs = || runs_request("x");
        let mut lanes = Lanes::default();
        for (request, fresh) in [
            (Request::RefreshDagList, true),
            (details(), true),
            (runs(), false),
        ] {
            let Admit::Start(_, watch) = lanes.admit(request.clone(), false) else {
                panic!("{request:?} did not start")
            };
            // The task has sent its answer and found nothing to run again
            assert!(!watch.close());
            let Admit::Join(ask, watch) = lanes.admit(request.clone(), false) else {
                panic!("{request:?} did not join")
            };
            lanes.run_again(ask, fresh, &watch);
        }
        let done = |lanes: &mut Lanes, request: Request| {
            lanes.finish(&Finished {
                key: request.key(),
                background: false,
            })
        };
        assert!(matches!(
            done(&mut lanes, Request::RefreshDagList),
            Some(Request::RefreshDagList)
        ));
        assert_eq!(
            done(&mut lanes, details()).map(|r| r.key()),
            Some(details().key())
        );
        assert!(
            done(&mut lanes, runs()).is_none(),
            "a plain ask doesn't run again"
        );
        assert!(lanes.restart.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn never_more_than_4_in_flight() {
        let f = fake(12);
        f.set_delay(Duration::from_secs(1));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::RefreshDagList);
        until_refresh_done(&mut rx).await;
        assert_eq!(f.max_in_flight(), MAX_IN_FLIGHT);
        assert_eq!(count(&f.calls(), "list_dag_runs dag_id="), 12);
    }

    /// Starts a first refresh of 40 DAGs whose calls take a second each, and
    /// waits until its first history calls are half done.
    async fn during_a_long_first_refresh() -> (
        Arc<FakeClient>,
        WorkerHandle,
        mpsc::UnboundedReceiver<Response>,
    ) {
        let f = fake(40);
        f.set_delay(Duration::from_secs(1));
        let (h, rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::RefreshDagList);
        tokio::time::sleep(Duration::from_millis(1500)).await;
        (f, h, rx)
    }

    #[tokio::test(start_paused = true)]
    async fn a_foreground_request_goes_ahead_of_the_waiting_history_calls() {
        let (f, h, mut rx) = during_a_long_first_refresh().await;
        h.send(runs_request("asked"));
        let t0 = Instant::now();
        loop {
            if let ResponseBody::Runs { .. } = next(&mut rx).await.body {
                break;
            }
        }
        // Half a second for a history call to end, then its own second
        assert_eq!(t0.elapsed(), Duration::from_millis(1500));
        assert_eq!(f.max_in_flight(), MAX_IN_FLIGHT);
    }

    #[tokio::test]
    async fn no_background_request_starts_while_a_history_call_waits() {
        let (responses, _rx) = mpsc::unbounded_channel();
        let (requeue, _requests) = mpsc::unbounded_channel();
        let ctx = Arc::new(Ctx {
            index: 0,
            cfg: cfg(),
            client: fake(1),
            writer: None,
            responses,
            permits: Semaphore::new(MAX_IN_FLIGHT),
            background_calls: Semaphore::new(MAX_BACKGROUND),
            history_calls: Semaphore::new(0),
            waiting: AtomicUsize::new(0),
            now: Arc::new(now),
            refresh: Mutex::new(RefreshState::default()),
            paused: watch::channel(false).0,
            requeue: requeue.downgrade(),
        });
        let (done_tx, _done) = mpsc::unbounded_channel();
        let mut lanes = Lanes::default();
        lanes.admit(runs_request("early"), true);
        let history = tokio::spawn({
            let ctx = ctx.clone();
            async move { ctx.gated_history(async {}).await }
        });
        tokio::task::yield_now().await;
        start_background(&ctx, &mut lanes, &done_tx).await;
        assert_eq!(
            lanes.background_running, 0,
            "a permit is free, but history waits"
        );

        ctx.history_calls.add_permits(1);
        history.await.unwrap();
        start_background(&ctx, &mut lanes, &done_tx).await;
        assert_eq!(lanes.background_running, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn history_calls_use_every_permit_when_nothing_else_waits() {
        let f = fake(40);
        f.set_delay(Duration::from_secs(1));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        let t0 = Instant::now();
        h.send(Request::RefreshDagList);
        until_refresh_done(&mut rx).await;
        // The DAG list, 40 history calls four at a time, and the failures batch
        assert_eq!(t0.elapsed(), Duration::from_secs(1 + 10 + 1));
    }

    /// A check that succeeds, and the refresh it starts.
    async fn check_ok(
        f: &FakeClient,
        h: &WorkerHandle,
        rx: &mut mpsc::UnboundedReceiver<Response>,
    ) {
        healthy(f);
        h.send(Request::Check);
        let r = rx.recv().await.unwrap();
        assert!(
            matches!(r.body, ResponseBody::Checked(ref c) if c.ok),
            "{r:?}"
        );
        until_refresh_done(rx).await;
    }

    /// The next response, or a panic when none comes within an hour of tokio time.
    async fn next(rx: &mut mpsc::UnboundedReceiver<Response>) -> Response {
        tokio::time::timeout(Duration::from_secs(3600), rx.recv())
            .await
            .expect("no response within an hour")
            .expect("worker stopped")
    }

    fn is_check(r: &Response, ok: bool) -> bool {
        matches!(&r.body, ResponseBody::Checked(c) if c.ok == ok)
    }

    #[tokio::test(start_paused = true)]
    async fn inactive_worker_refreshes_every_60s() {
        let f = fake(1);
        let (h, mut rx) = start(&f, Duration::from_secs(15));
        h.set_active(false);
        check_ok(&f, &h, &mut rx).await;
        let t0 = Instant::now();
        until_refresh_done(&mut rx).await;
        assert_eq!(t0.elapsed(), Duration::from_secs(60));
        until_refresh_done(&mut rx).await;
        assert_eq!(t0.elapsed(), Duration::from_secs(120));
    }

    #[tokio::test(start_paused = true)]
    async fn active_worker_refreshes_every_refresh_interval() {
        let f = fake(1);
        let (h, mut rx) = start(&f, Duration::from_secs(15));
        h.set_active(true);
        check_ok(&f, &h, &mut rx).await;
        let t0 = Instant::now();
        until_refresh_done(&mut rx).await;
        assert_eq!(t0.elapsed(), Duration::from_secs(15));
        until_refresh_done(&mut rx).await;
        assert_eq!(t0.elapsed(), Duration::from_secs(30));
    }

    #[tokio::test(start_paused = true)]
    async fn the_timer_sends_no_refresh_before_the_first_check_succeeds() {
        let f = fake(1);
        let (h, mut rx) = start(&f, Duration::from_secs(15));
        h.set_active(true);
        tokio::time::sleep(Duration::from_secs(59)).await;
        assert_eq!(count(&f.calls(), "list_dags"), 0);
        assert!(rx.try_recv().is_err());
        check_ok(&f, &h, &mut rx).await;
        let t0 = Instant::now();
        until_refresh_done(&mut rx).await;
        assert_eq!(t0.elapsed(), Duration::from_secs(15));
    }

    #[tokio::test(start_paused = true)]
    async fn network_error_marks_stale_and_keeps_data() {
        let f = Arc::new(FakeClient::new());
        f.set_list_dags(Err(ClientError::Network("down".into())));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::RefreshDagList);
        let r = rx.recv().await.unwrap();
        assert!(matches!(
            r.body,
            ResponseBody::Error {
                request: RequestKey::RefreshDagList,
                error: ClientError::Network(_)
            }
        ));
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(rx.try_recv().is_err(), "no DagList may follow an Error");
    }

    #[tokio::test(start_paused = true)]
    async fn check_request_sends_a_report() {
        let f = fake(2);
        f.set_health(Ok(crate::airflow::types::Health {
            scheduler_status: None,
        }));
        f.set_version(Ok(crate::airflow::types::Version {
            version: "2.10.0".into(),
        }));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::Check);
        let r = rx.recv().await.unwrap();
        assert_eq!(r.instance, 0);
        let ResponseBody::Checked(report) = r.body else {
            panic!()
        };
        assert!(report.ok);
        assert_eq!(report.dag_count, Some(2));
    }

    fn healthy(f: &FakeClient) {
        f.set_health(Ok(crate::airflow::types::Health {
            scheduler_status: None,
        }));
        f.set_version(Ok(crate::airflow::types::Version {
            version: "2.10.0".into(),
        }));
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_check_checks_again_every_60s_and_refreshes_once_one_succeeds() {
        let f = fake(2);
        f.set_health(Err(ClientError::Network("down".into())));
        let (h, mut rx) = start(&f, Duration::from_secs(15));
        h.set_active(true);
        h.send(Request::Check);
        assert!(is_check(&next(&mut rx).await, false));
        let t0 = Instant::now();
        assert!(is_check(&next(&mut rx).await, false));
        assert_eq!(t0.elapsed(), Duration::from_secs(60));
        assert!(is_check(&next(&mut rx).await, false));
        assert_eq!(t0.elapsed(), Duration::from_secs(120));
        assert_eq!(count(&f.calls(), "health"), 3);
        assert_eq!(
            count(&f.calls(), "list_dags"),
            0,
            "no refresh while it fails"
        );

        healthy(&f);
        assert!(is_check(&next(&mut rx).await, true));
        assert_eq!(t0.elapsed(), Duration::from_secs(180));
        let out = until_refresh_done(&mut rx).await;
        assert!(matches!(out[0], ResponseBody::DagList { .. }), "{out:?}");
        let t1 = Instant::now();
        until_refresh_done(&mut rx).await;
        assert_eq!(
            t1.elapsed(),
            Duration::from_secs(15),
            "back on the refresh timer"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_recheck_stops_the_refreshes_and_checks_again_60s_later() {
        let f = fake(1);
        let (h, mut rx) = start(&f, Duration::from_secs(15));
        h.set_active(true);
        check_ok(&f, &h, &mut rx).await;
        tokio::time::sleep(Duration::from_secs(5)).await;
        f.set_health(Err(ClientError::Network("down".into())));
        h.send(Request::Check);
        assert!(is_check(&next(&mut rx).await, false));
        let before = count(&f.calls(), "list_dags");
        let t0 = Instant::now();
        assert!(is_check(&next(&mut rx).await, false));
        assert_eq!(t0.elapsed(), Duration::from_secs(60));
        assert_eq!(count(&f.calls(), "list_dags"), before);
    }

    fn page(runs: Vec<DagRun>) -> Page<DagRun> {
        Page {
            total_entries: runs.len() as u64,
            items: runs,
        }
    }

    fn http_500() -> ClientError {
        ClientError::Http {
            status: 500,
            body: "x".into(),
        }
    }

    fn recent_runs(out: &[ResponseBody]) -> Vec<String> {
        out.iter()
            .find_map(|b| match b {
                ResponseBody::RecentRuns(r) => Some(r.iter().map(|r| r.dag_id.clone()).collect()),
                _ => None,
            })
            .expect("RecentRuns must still be sent")
    }

    fn runs_error(out: &[ResponseBody]) -> bool {
        out.iter().any(|b| {
            matches!(
                b,
                ResponseBody::Error {
                    request: RequestKey::DagRuns,
                    ..
                }
            )
        })
    }

    /// The `dag_ids` of the "ended since" batch of the refresh, which has no state filter.
    fn incremental_ids(queries: &[BatchRunQuery]) -> Vec<String> {
        queries
            .iter()
            .find(|q| q.states.is_empty())
            .map(|q| q.dag_ids.clone())
            .unwrap_or_default()
    }

    #[tokio::test(start_paused = true)]
    async fn one_failing_dag_keeps_the_others_and_is_fetched_again_a_minute_later() {
        let f = fake(3);
        f.set_list_dag_runs_for("d0", Ok(page(vec![run("d0")])));
        f.set_list_dag_runs_for("d1", Err(http_500()));
        f.set_list_dag_runs_for("d2", Ok(page(vec![run("d2")])));
        let clock = Arc::new(Mutex::new(now()));
        let (h, mut rx) = start_clock(&f, Duration::from_secs(3600), clock.clone());
        h.send(Request::RefreshDagList);
        let out = until_refresh_done(&mut rx).await;
        assert_eq!(recent_runs(&out), ["d0", "d2"]);
        assert!(runs_error(&out));
        assert!(matches!(out.last(), Some(ResponseBody::Failures24h(_))));

        // Too soon to ask again, and the DAG is not in the batches meanwhile
        *clock.lock().unwrap() = now() + chrono::Duration::seconds(15);
        let (before, queries) = (f.calls().len(), f.batch_queries().len());
        h.send(Request::RefreshDagList);
        until_refresh_done(&mut rx).await;
        assert_eq!(count(&f.calls()[before..], "list_dag_runs dag_id="), 0);
        assert_eq!(incremental_ids(&f.batch_queries()[queries..]), ["d0", "d2"]);

        f.set_list_dag_runs_for("d1", Ok(page(vec![run("d1")])));
        *clock.lock().unwrap() = now() + chrono::Duration::seconds(60);
        let before = f.calls().len();
        h.send(Request::RefreshDagList);
        let out = until_refresh_done(&mut rx).await;
        let calls = f.calls()[before..].to_vec();
        assert_eq!(count(&calls, "list_dag_runs dag_id="), 1, "{calls:?}");
        assert!(calls.contains(&"list_dag_runs dag_id=d1 limit=10 offset=0".to_string()));
        assert!(recent_runs(&out).contains(&"d1".to_string()));
        assert!(!runs_error(&out));

        *clock.lock().unwrap() = now() + chrono::Duration::seconds(75);
        let (before, queries) = (f.calls().len(), f.batch_queries().len());
        h.send(Request::RefreshDagList);
        until_refresh_done(&mut rx).await;
        assert_eq!(count(&f.calls()[before..], "list_dag_runs dag_id="), 0);
        assert_eq!(
            incremental_ids(&f.batch_queries()[queries..]),
            ["d0", "d1", "d2"]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn at_most_10_failed_dags_are_fetched_again_per_refresh() {
        let f = fake(25);
        f.set_list_dag_runs(Err(http_500()));
        let clock = Arc::new(Mutex::new(now()));
        let (h, mut rx) = start_clock(&f, Duration::from_secs(3600), clock.clone());
        let mut per_refresh = Vec::new();
        for later in [0, 60, 60, 60, 60, 119, 120] {
            *clock.lock().unwrap() = now() + chrono::Duration::seconds(later);
            let before = f.calls().len();
            h.send(Request::RefreshDagList);
            until_refresh_done(&mut rx).await;
            per_refresh.push(count(&f.calls()[before..], "list_dag_runs dag_id="));
        }
        assert_eq!(per_refresh, [25, 10, 10, 5, 0, 0, 10]);
    }

    #[tokio::test(start_paused = true)]
    async fn failed_failures_batch_does_not_repeat_the_first_fetch() {
        let f = fake(3);
        f.set_list_dag_runs_batch(Err(ClientError::Network("x".into())));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::RefreshDagList);
        let out = until_refresh_done(&mut rx).await;
        assert!(matches!(
            out.last(),
            Some(ResponseBody::Error {
                request: RequestKey::Failures24h,
                ..
            })
        ));
        let before = f.calls().len();
        h.send(Request::RefreshDagList);
        until_refresh_done(&mut rx).await;
        assert_eq!(count(&f.calls()[before..], "list_dag_runs dag_id="), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn repeated_set_active_does_not_push_the_timer_back() {
        let f = fake(1);
        let (h, mut rx) = start(&f, Duration::from_secs(15));
        h.set_active(true);
        check_ok(&f, &h, &mut rx).await;
        let t0 = Instant::now();
        let poke = async {
            loop {
                tokio::time::sleep(Duration::from_secs(5)).await;
                h.set_active(true);
            }
        };
        tokio::select! {
            _ = until_refresh_done(&mut rx) => {}
            _ = poke => unreachable!(),
        }
        assert_eq!(t0.elapsed(), Duration::from_secs(15));
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_right_after_a_refresh_is_not_dropped() {
        let f = fake(1);
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        for round in 1..=50 {
            h.send(Request::RefreshDagList);
            until_refresh_done(&mut rx).await;
            h.send(Request::RefreshDagList);
            until_refresh_done(&mut rx).await;
            assert_eq!(count(&f.calls(), "list_dags"), round * 2);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn new_dags_get_a_history_fetch_and_known_ones_stay_incremental() {
        let f = fake(2);
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::RefreshDagList);
        until_refresh_done(&mut rx).await;
        f.set_list_dags(Ok(vec![dag("d0"), dag("d1"), dag("d9")]));
        let before = f.calls().len();
        let qbefore = f.batch_queries().len();
        h.send(Request::RefreshDagList);
        until_refresh_done(&mut rx).await;
        let calls = f.calls()[before..].to_vec();
        assert_eq!(count(&calls, "list_dag_runs dag_id="), 1);
        assert!(calls.contains(&"list_dag_runs dag_id=d9 limit=10 offset=0".to_string()));
        let q = f.batch_queries()[qbefore..].to_vec();
        let inc = q.iter().find(|q| q.states.is_empty()).unwrap();
        assert_eq!(inc.dag_ids, vec!["d0", "d1"]);
    }

    #[tokio::test(start_paused = true)]
    async fn import_errors_failure_does_not_fail_the_refresh() {
        let f = fake(2);
        f.set_import_errors(Err(ClientError::Forbidden));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::RefreshDagList);
        let out = until_refresh_done(&mut rx).await;
        let Some(ResponseBody::DagList {
            dags,
            import_errors,
        }) = out.first()
        else {
            panic!("{out:?}")
        };
        assert_eq!(dags.len(), 2);
        assert!(import_errors.is_empty());
        assert!(out.iter().any(|b| matches!(
            b,
            ResponseBody::Error {
                request: RequestKey::ImportErrors,
                error: ClientError::Forbidden
            }
        )));
        assert!(out.iter().any(|b| matches!(b, ResponseBody::RecentRuns(_))));
        assert!(matches!(out.last(), Some(ResponseBody::Failures24h(_))));
    }

    fn details_value(id: &str) -> DagDetails {
        serde_json::from_value(serde_json::json!({
            "dag_id": id, "is_paused": false, "fileloc": "/x.py", "file_token": "t",
        }))
        .unwrap()
    }

    fn task(id: &str) -> Task {
        serde_json::from_value(serde_json::json!({"task_id": id})).unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn load_dag_details_returns_the_dag_and_its_tasks() {
        let f = fake(0);
        f.set_dag_details(Ok(details_value("x")));
        f.set_list_tasks(Ok(vec![task("a"), task("b")]));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::LoadDagDetails { dag_id: "x".into() });
        let r = rx.recv().await.unwrap();
        let ResponseBody::DagDetails { details, tasks } = r.body else {
            panic!("{:?}", r.body)
        };
        assert_eq!(details.dag.dag_id, "x");
        assert_eq!(tasks.len(), 2);
        let calls = f.calls();
        assert!(
            calls.contains(&"dag_details dag_id=x".to_string()),
            "{calls:?}"
        );
        assert!(
            calls.contains(&"list_tasks dag_id=x".to_string()),
            "{calls:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_tasks_call_fails_the_whole_details_load() {
        let f = fake(0);
        f.set_dag_details(Ok(details_value("x")));
        f.set_list_tasks(Err(ClientError::Forbidden));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::LoadDagDetails { dag_id: "x".into() });
        let r = rx.recv().await.unwrap();
        assert!(
            matches!(
                r.body,
                ResponseBody::Error {
                    request: RequestKey::DagDetails(ref id),
                    error: ClientError::Forbidden
                } if id == "x"
            ),
            "{:?}",
            r.body
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_runs_refresh_also_asks_for_the_runs_airflow_made_last() {
        let f = fake(0);
        f.set_list_dag_runs(Ok(page(vec![run("x")])));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::LoadRuns {
            dag_id: "x".into(),
            before: None,
            limit: 8,
        });
        let body = rx.recv().await.unwrap().body;
        let ResponseBody::Runs { made_last, .. } = body else {
            panic!("{body:?}");
        };
        assert_eq!(made_last.len(), 1);
        let mut asked: Vec<(Option<String>, u32)> = f
            .run_queries()
            .into_iter()
            .map(|(_, q)| (q.order_by, q.limit))
            .collect();
        asked.sort();
        assert_eq!(
            asked,
            [
                (Some("-execution_date".into()), 8),
                (Some(NEWEST_MADE.into()), 8)
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_older_page_asks_for_one_page_only() {
        let f = fake(0);
        f.set_list_dag_runs(Ok(page(vec![run("x")])));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::LoadRuns {
            dag_id: "x".into(),
            before: Some(Utc.with_ymd_and_hms(2026, 11, 20, 6, 0, 0).unwrap()),
            limit: 8,
        });
        let body = rx.recv().await.unwrap().body;
        let ResponseBody::Runs { made_last, .. } = body else {
            panic!("{body:?}");
        };
        assert!(made_last.is_empty());
        assert_eq!(f.run_queries().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn load_runs_asks_for_older_runs_and_caps_the_page_at_100() {
        let f = fake(0);
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::LoadRuns {
            dag_id: "x".into(),
            before: None,
            limit: 500,
        });
        let r = rx.recv().await.unwrap();
        assert!(matches!(r.body, ResponseBody::Runs { ref dag_id, .. } if dag_id == "x"));
        let before = Utc.with_ymd_and_hms(2026, 11, 20, 6, 0, 0).unwrap();
        h.send(Request::LoadRuns {
            dag_id: "x".into(),
            before: Some(before),
            limit: 8,
        });
        rx.recv().await.unwrap();
        assert_eq!(
            f.calls(),
            [
                "list_dag_runs dag_id=x limit=100 offset=0",
                "list_dag_runs dag_id=x limit=100 offset=0",
                "list_dag_runs dag_id=x limit=8 offset=0 execution_date_lte=2026-11-20T05:59:59.999999+00:00"
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn ti_batch_is_bounded_to_visible_runs() {
        let f = fake(0);
        f.set_list_task_instances(Ok(vec![]));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::LoadGridTis {
            dag_id: "x".into(),
            run_ids: vec!["r2".into(), "r1".into()],
        });
        let r = rx.recv().await.unwrap();
        assert!(matches!(r.body, ResponseBody::GridTis { ref dag_id, .. } if dag_id == "x"));
        assert_eq!(
            f.calls(),
            vec!["list_task_instances dag_ids=[x] run_ids=[r2,r1]"]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn no_runs_means_no_task_instance_call() {
        let f = fake(0);
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::LoadGridTis {
            dag_id: "x".into(),
            run_ids: vec![],
        });
        let r = rx.recv().await.unwrap();
        assert!(matches!(r.body, ResponseBody::GridTis { ref tis, .. } if tis.is_empty()));
        assert!(f.calls().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn loads_for_different_dags_or_pages_are_not_duplicates() {
        let f = fake(0);
        f.set_delay(Duration::from_secs(1));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        let runs = |dag: &str, before| Request::LoadRuns {
            dag_id: dag.into(),
            before,
            limit: 10,
        };
        let page = Some(Utc.with_ymd_and_hms(2026, 11, 20, 6, 0, 0).unwrap());
        for request in [
            runs("x", None),
            runs("x", None),
            runs("y", None),
            runs("x", page),
        ] {
            h.send(request);
        }
        for _ in 0..3 {
            rx.recv().await.unwrap();
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(rx.try_recv().is_err(), "the second x load was a duplicate");
        // Two calls for each refresh, one for the page
        assert_eq!(count(&f.calls(), "list_dag_runs dag_id="), 5);
    }

    #[test]
    fn request_keys_tell_loads_apart() {
        let a = Request::LoadGridTis {
            dag_id: "x".into(),
            run_ids: vec!["r1".into()],
        };
        let b = Request::LoadGridTis {
            dag_id: "x".into(),
            run_ids: vec!["r2".into()],
        };
        assert_ne!(a.key(), b.key());
        assert_eq!(a.key(), a.clone().key());
        assert_ne!(
            Request::LoadDagDetails { dag_id: "x".into() }.key(),
            Request::LoadDagDetails { dag_id: "y".into() }.key()
        );
    }

    fn tikey(map_index: Option<i64>) -> TiKey {
        TiKey {
            dag_id: "x".into(),
            run_id: "r".into(),
            task_id: "t".into(),
            map_index,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn panel_requests_call_their_client_methods() {
        let f = fake(0);
        f.set_task_instance(Ok(serde_json::from_value(serde_json::json!({
            "dag_id": "x", "dag_run_id": "r", "task_id": "t", "map_index": 4,
            "state": "failed", "try_number": 1,
        }))
        .unwrap()));
        f.set_list_mapped(Ok(vec![]));
        f.set_task_tries(Ok(vec![]));
        f.set_ti_dependencies(Ok(vec![("Trigger Rule".into(), "r".into())]));
        f.set_xcom_entries(Ok(vec![]));
        f.set_xcom_value(Ok(XComEntry {
            key: "k".into(),
            value: None,
        }));
        f.set_event_logs(Ok(vec![]));
        f.set_dag_warnings(Ok(vec![]));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        let key = tikey(Some(4));
        for request in [
            Request::LoadTi(key.clone()),
            Request::LoadMapped(tikey(None)),
            Request::LoadTries(key.clone()),
            Request::LoadDeps(key.clone()),
            Request::LoadXcom(key.clone()),
            Request::LoadXcomValue(key.clone(), "k".into()),
            Request::LoadEventLog { dag_id: "x".into() },
            Request::LoadDagWarnings { dag_id: "x".into() },
        ] {
            h.send(request);
        }
        let mut bodies = Vec::new();
        for _ in 0..8 {
            bodies.push(rx.recv().await.unwrap().body);
        }
        let calls = f.calls();
        for want in [
            "task_instance dag_id=x run_id=r task_id=t map_index=4",
            "list_mapped dag_id=x run_id=r task_id=t",
            "task_tries dag_id=x run_id=r task_id=t map_index=4",
            "ti_dependencies dag_id=x run_id=r task_id=t map_index=4",
            "xcom_entries dag_id=x run_id=r task_id=t map_index=4",
            "xcom_value dag_id=x run_id=r task_id=t map_index=4 key=k",
            "event_logs dag_id=x limit=100",
            "dag_warnings dag_id=x",
        ] {
            assert!(calls.contains(&want.to_string()), "{want} not in {calls:?}");
        }
        let has = |f: fn(&ResponseBody) -> bool| bodies.iter().any(f);
        assert!(has(
            |b| matches!(b, ResponseBody::Ti(t) if t.map_index == 4)
        ));
        assert!(has(
            |b| matches!(b, ResponseBody::Mapped { key, .. } if key.map_index.is_none())
        ));
        assert!(has(|b| matches!(b, ResponseBody::Tries { .. })));
        assert!(has(
            |b| matches!(b, ResponseBody::Deps { deps, .. } if deps.len() == 1)
        ));
        assert!(has(|b| matches!(b, ResponseBody::Xcom { .. })));
        assert!(has(
            |b| matches!(b, ResponseBody::XcomValue { entry, .. } if entry.key == "k")
        ));
        assert!(has(
            |b| matches!(b, ResponseBody::EventLog { dag_id, .. } if dag_id == "x")
        ));
        assert!(has(|b| matches!(b, ResponseBody::DagWarnings { .. })));
    }

    #[tokio::test(start_paused = true)]
    async fn load_log_asks_for_the_text_of_one_try() {
        let f = fake(0);
        f.set_task_log_text(Ok("host\nline\n".into()));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::LoadLog {
            key: tikey(None),
            try_number: 2,
        });
        let body = rx.recv().await.unwrap().body;
        assert!(matches!(
            body,
            ResponseBody::Log { try_number: 2, ref text, .. } if text == "host\nline\n"
        ));
        assert!(
            f.calls()
                .contains(&"task_log_text dag_id=x run_id=r task_id=t try=2".to_string()),
            "{:?}",
            f.calls()
        );
        let log = |t| {
            Request::LoadLog {
                key: tikey(None),
                try_number: t,
            }
            .key()
        };
        assert_ne!(log(1), log(2));
    }

    fn failed_ti(task: &str, map_index: i64, end: &str) -> TaskInstance {
        serde_json::from_value(serde_json::json!({
            "dag_id": "x", "dag_run_id": "r", "task_id": task, "map_index": map_index,
            "state": "failed", "try_number": 2, "end_date": end,
        }))
        .unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn load_failed_task_picks_the_first_failure_of_one_bounded_batch() {
        let f = fake(0);
        f.set_list_task_instances(Ok(vec![
            failed_ti("b", -1, "2026-11-28T10:00:09Z"),
            failed_ti("fan", 3, "2026-11-28T10:00:05Z"),
        ]));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send_background(Request::LoadFailedTask {
            dag_id: "x".into(),
            run_id: "r".into(),
        });
        let body = rx.recv().await.unwrap().body;
        let ResponseBody::FailedTask {
            dag_id,
            run_id,
            task,
        } = body
        else {
            panic!("{body:?}");
        };
        assert_eq!((dag_id.as_str(), run_id.as_str()), ("x", "r"));
        let (key, try_number) = task.unwrap();
        assert_eq!(
            (key.task_id.as_str(), key.map_index, try_number),
            ("fan", Some(3), 2)
        );
        assert_eq!(
            f.calls(),
            vec!["list_task_instances dag_ids=[x] run_ids=[r]"]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn load_failed_task_without_a_failure_answers_none() {
        let f = fake(0);
        f.set_list_task_instances(Ok(vec![]));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send_background(Request::LoadFailedTask {
            dag_id: "x".into(),
            run_id: "r".into(),
        });
        let body = rx.recv().await.unwrap().body;
        assert!(
            matches!(body, ResponseBody::FailedTask { task: None, .. }),
            "{body:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn load_failure_error_reads_the_log_and_keeps_only_the_summary() {
        let f = fake(0);
        f.set_task_log_text(Ok("host\nline\nValueError: boom\nINFO - done\n".into()));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send_background(Request::LoadFailureError {
            key: tikey(None),
            try_number: 2,
        });
        let body = rx.recv().await.unwrap().body;
        assert!(
            matches!(
                body,
                ResponseBody::FailureError { error: Some(ref e), .. } if e == "ValueError: boom"
            ),
            "{body:?}"
        );
        assert_eq!(
            f.calls(),
            vec!["task_log_text dag_id=x run_id=r task_id=t try=2"]
        );
        let a = Request::LoadFailureError {
            key: tikey(None),
            try_number: 1,
        }
        .key();
        let b = Request::LoadFailureError {
            key: tikey(None),
            try_number: 2,
        }
        .key();
        assert_ne!(a, b);
    }

    #[tokio::test(start_paused = true)]
    async fn load_task_error_reads_the_log_and_trims_it() {
        use crate::logic::task_error::ErrorText;
        let f = fake(0);
        f.set_task_log_text(Ok("host\n*** Found\n\
             [2026-11-28T10:00:00.000+0000] {x.py:1} ERROR - Task failed with exception\n\
             ValueError: boom\n"
            .into()));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::LoadTaskError {
            key: tikey(Some(3)),
            try_number: 2,
            tz: chrono_tz::Tz::UTC,
            dags_root: None,
        });
        let body = rx.recv().await.unwrap().body;
        assert!(
            matches!(
                body,
                ResponseBody::TaskError {
                    try_number: 2,
                    text: ErrorText::Found { summary: Some(ref s), .. },
                    ..
                } if s == "ValueError: boom"
            ),
            "{body:?}"
        );
        assert_eq!(
            f.calls(),
            vec!["task_log_text dag_id=x run_id=r task_id=t map_index=3 try=2"]
        );
        let key = |n| {
            Request::LoadTaskError {
                key: tikey(None),
                try_number: n,
                tz: chrono_tz::Tz::UTC,
                dags_root: None,
            }
            .key()
        };
        assert_ne!(key(1), key(2));
    }

    #[tokio::test(start_paused = true)]
    async fn load_source_asks_for_the_text_by_file_token() {
        let f = fake(0);
        f.set_dag_source(Ok("print(1)\n".into()));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::LoadSource {
            dag_id: "x".into(),
            file_token: "tok".into(),
        });
        let body = rx.recv().await.unwrap().body;
        assert!(matches!(
            body,
            ResponseBody::Source { ref dag_id, ref text } if dag_id == "x" && text == "print(1)\n"
        ));
        assert!(f.calls().contains(&"dag_source file_token=tok".to_string()));
        let source = |d: &str, t: &str| {
            Request::LoadSource {
                dag_id: d.into(),
                file_token: t.into(),
            }
            .key()
        };
        assert_ne!(source("x", "a"), source("y", "a"));
        assert_ne!(source("x", "a"), source("x", "b"));
    }

    #[test]
    fn panel_request_keys_carry_their_identity() {
        let ti = |i| Request::LoadTi(tikey(i)).key();
        assert_ne!(ti(Some(1)), ti(Some(2)));
        assert_eq!(ti(Some(1)), ti(Some(1)));
        assert_ne!(
            Request::LoadTi(tikey(None)).key(),
            Request::LoadXcom(tikey(None)).key()
        );
        let value = |k: &str| Request::LoadXcomValue(tikey(None), k.into()).key();
        assert_ne!(value("a"), value("b"));
        assert_ne!(
            Request::LoadEventLog { dag_id: "x".into() }.key(),
            Request::LoadEventLog { dag_id: "y".into() }.key()
        );
    }

    /// A page of older runs: one client call, so one permit.
    fn runs_request(dag_id: &str) -> Request {
        Request::LoadRuns {
            dag_id: dag_id.into(),
            before: Some(Utc.with_ymd_and_hms(2026, 11, 20, 6, 0, 0).unwrap()),
            limit: 10,
        }
    }

    /// The DAG ids of the next `n` `Runs` responses, in arrival order.
    async fn run_ids(rx: &mut mpsc::UnboundedReceiver<Response>, n: usize) -> Vec<String> {
        let mut ids = Vec::new();
        while ids.len() < n {
            let ResponseBody::Runs { dag_id, .. } = next(rx).await.body else {
                panic!("not a Runs response")
            };
            ids.push(dag_id);
        }
        ids
    }

    #[tokio::test(start_paused = true)]
    async fn background_waits_behind_foreground() {
        let f = fake(1);
        f.set_delay(Duration::from_secs(1));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        for id in ["b0", "b1", "b2"] {
            h.send_background(runs_request(id));
        }
        for id in ["f0", "f1", "f2"] {
            h.send(runs_request(id));
        }
        let t0 = Instant::now();
        let first = run_ids(&mut rx, 4).await;
        for id in ["f0", "f1", "f2"] {
            assert!(first.contains(&id.to_string()), "{first:?}");
        }
        assert_eq!(first[3], "b0");
        assert_eq!(t0.elapsed(), Duration::from_secs(1));
        // Only one background request fits beside the three foreground ones
        // until they finish, so b1 and b2 come a second later.
        let rest = run_ids(&mut rx, 2).await;
        assert_eq!(rest, ["b1", "b2"]);
        assert_eq!(t0.elapsed(), Duration::from_secs(2));
    }

    #[tokio::test(start_paused = true)]
    async fn at_most_two_background_requests_run_at_once() {
        let f = fake(1);
        f.set_delay(Duration::from_secs(1));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        for id in ["b0", "b1", "b2", "b3", "b4", "b5"] {
            h.send_background(runs_request(id));
        }
        let t0 = Instant::now();
        run_ids(&mut rx, 6).await;
        assert_eq!(f.max_in_flight(), 2);
        assert_eq!(t0.elapsed(), Duration::from_secs(3));
    }

    #[tokio::test(start_paused = true)]
    async fn foreground_send_promotes_a_queued_background_request() {
        let f = fake(1);
        f.set_delay(Duration::from_secs(1));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        for id in ["f0", "f1", "f2", "f3"] {
            h.send(runs_request(id));
        }
        for id in ["b0", "b1", "b2"] {
            h.send_background(runs_request(id));
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        h.send(runs_request("b2"));
        let t0 = Instant::now();
        run_ids(&mut rx, 7).await;
        // Promoted, b2 starts with b0 and b1 when the first four finish. Left
        // in the background lane it would wait for one of them.
        assert_eq!(
            t0.elapsed(),
            Duration::from_secs(2) - Duration::from_millis(10)
        );
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert!(rx.try_recv().is_err());
        assert_eq!(count(&f.calls(), "list_dag_runs dag_id=b2"), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn background_dedupes_against_foreground() {
        let f = fake(1);
        f.set_delay(Duration::from_secs(1));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(runs_request("x"));
        h.send_background(runs_request("x"));
        h.send_background(runs_request("y"));
        h.send_background(runs_request("y"));
        h.send(runs_request("y"));
        let mut ids = run_ids(&mut rx, 2).await;
        ids.sort();
        assert_eq!(ids, ["x", "y"]);
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert!(rx.try_recv().is_err());
        assert_eq!(count(&f.calls(), "list_dag_runs dag_id=x"), 1);
        assert_eq!(count(&f.calls(), "list_dag_runs dag_id=y"), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn background_calls_never_hold_more_than_two_permits() {
        let f = fake(1);
        f.set_delay(Duration::from_secs(1));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        for hours in [0, 1] {
            h.send_background(Request::LoadToday {
                from: now() - chrono::Duration::hours(hours),
                to: None,
                band_dag_ids: vec!["b".into()],
                other_dag_ids: vec!["c".into()],
                since: Some(now()),
            });
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        h.send(runs_request("f"));
        let t0 = Instant::now();
        loop {
            if let ResponseBody::Runs { .. } = next(&mut rx).await.body {
                break;
            }
        }
        assert_eq!(t0.elapsed(), Duration::from_secs(1));
    }

    #[tokio::test(start_paused = true)]
    async fn a_key_sent_again_as_soon_as_it_answers_runs() {
        let f = fake(1);
        f.set_delay(Duration::from_secs(1));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(runs_request("x"));
        for _ in 0..5 {
            run_ids(&mut rx, 1).await;
            h.send(runs_request("x"));
            h.send_background(runs_request("y"));
        }
        assert_eq!(run_ids(&mut rx, 1).await.len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn going_inactive_drops_queued_background_requests() {
        let f = fake(1);
        f.set_delay(Duration::from_secs(1));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.set_active(true);
        tokio::time::sleep(Duration::from_millis(1)).await;
        for id in ["b0", "b1", "b2", "b3"] {
            h.send_background(runs_request(id));
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        h.set_active(false);
        let mut ids = run_ids(&mut rx, 2).await;
        ids.sort();
        assert_eq!(ids, ["b0", "b1"]);
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert!(rx.try_recv().is_err());
        assert_eq!(count(&f.calls(), "list_dag_runs dag_id=b"), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn only_a_background_request_answers_with_a_background_error() {
        let f = Arc::new(FakeClient::new());
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(runs_request("front"));
        let body = next(&mut rx).await.body;
        assert!(matches!(body, ResponseBody::Error { .. }), "{body:?}");
        h.send_background(runs_request("back"));
        let body = next(&mut rx).await.body;
        assert!(
            matches!(
                body,
                ResponseBody::BackgroundError {
                    request: RequestKey::Runs { ref dag_id, .. },
                    ..
                } if dag_id == "back"
            ),
            "{body:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_background_request_frees_its_slot() {
        let f = Arc::new(FakeClient::new());
        f.set_delay(Duration::from_secs(1));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send_background(runs_request("bad"));
        let ResponseBody::BackgroundError { .. } = next(&mut rx).await.body else {
            panic!("no BackgroundError")
        };
        f.set_list_dag_runs(Ok(Page {
            items: vec![],
            total_entries: 0,
        }));
        for id in ["b0", "b1", "b2", "b3"] {
            h.send_background(runs_request(id));
        }
        let t0 = Instant::now();
        run_ids(&mut rx, 4).await;
        assert_eq!(f.max_in_flight(), 2);
        assert_eq!(t0.elapsed(), Duration::from_secs(2));
    }

    fn event_log_request() -> Request {
        Request::LoadEventLog { dag_id: "d".into() }
    }

    /// A fake whose event log and DAG list calls take `delay`.
    fn slow_fake(delay: Duration) -> Arc<FakeClient> {
        let f = fake(1);
        f.set_event_logs(Ok(vec![]));
        f.set_delay(delay);
        f
    }

    fn is_slow(body: &ResponseBody) -> bool {
        matches!(body, ResponseBody::Slow { .. })
    }

    #[tokio::test(start_paused = true)]
    async fn a_foreground_request_past_ten_seconds_says_it_is_slow() {
        let f = slow_fake(Duration::from_secs(30));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(event_log_request());
        let t0 = Instant::now();
        let body = next(&mut rx).await.body;
        assert!(
            matches!(
                body,
                ResponseBody::Slow {
                    request: RequestKey::EventLog(ref d)
                } if d == "d"
            ),
            "{body:?}"
        );
        assert_eq!(t0.elapsed(), SLOW_AFTER);
        let body = next(&mut rx).await.body;
        assert!(matches!(body, ResponseBody::EventLog { .. }), "{body:?}");
        assert_eq!(t0.elapsed(), Duration::from_secs(30));
        tokio::time::sleep(Duration::from_secs(20)).await;
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_answered_within_ten_seconds_never_says_it_is_slow() {
        let f = slow_fake(Duration::from_secs(5));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(event_log_request());
        let body = next(&mut rx).await.body;
        assert!(matches!(body, ResponseBody::EventLog { .. }), "{body:?}");
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn a_background_request_never_says_it_is_slow() {
        let f = slow_fake(Duration::from_secs(30));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send_background(event_log_request());
        let t0 = Instant::now();
        let body = next(&mut rx).await.body;
        assert!(matches!(body, ResponseBody::EventLog { .. }), "{body:?}");
        assert_eq!(t0.elapsed(), Duration::from_secs(30));
        tokio::time::sleep(Duration::from_secs(20)).await;
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn a_check_never_says_it_is_slow() {
        let f = slow_fake(Duration::from_secs(30));
        healthy(&f);
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::Check);
        let t0 = Instant::now();
        let r = next(&mut rx).await;
        assert!(is_check(&r, true), "{r:?}");
        assert_eq!(t0.elapsed(), Duration::from_secs(30));
    }

    #[tokio::test(start_paused = true)]
    async fn a_refresh_never_says_it_is_slow() {
        let f = slow_fake(Duration::from_secs(30));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::RefreshDagList);
        let t0 = Instant::now();
        let out = until_refresh_done(&mut rx).await;
        assert!(t0.elapsed() > SLOW_AFTER);
        assert!(!out.iter().any(is_slow), "{out:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_foreground_ask_that_joins_a_running_background_load_gets_the_slow_notice() {
        let f = slow_fake(Duration::from_secs(30));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send_background(event_log_request());
        tokio::time::sleep(Duration::from_secs(3)).await;
        h.send(event_log_request());
        let t0 = Instant::now();
        let body = next(&mut rx).await.body;
        assert!(
            matches!(
                body,
                ResponseBody::Slow {
                    request: RequestKey::EventLog(ref d)
                } if d == "d"
            ),
            "{body:?}"
        );
        assert_eq!(t0.elapsed(), SLOW_AFTER);
        let body = next(&mut rx).await.body;
        assert!(matches!(body, ResponseBody::EventLog { .. }), "{body:?}");
        assert_eq!(t0.elapsed(), Duration::from_secs(27));
        tokio::time::sleep(Duration::from_secs(20)).await;
        assert!(rx.try_recv().is_err());
        assert_eq!(count(&f.calls(), "event_logs"), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_joined_background_load_that_fails_reports_a_foreground_error() {
        let f = slow_fake(Duration::from_secs(5));
        f.set_event_logs(Err(ClientError::Network("down".into())));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send_background(event_log_request());
        tokio::time::sleep(Duration::from_secs(1)).await;
        h.send(event_log_request());
        let body = next(&mut rx).await.body;
        assert!(
            matches!(
                body,
                ResponseBody::Error {
                    request: RequestKey::EventLog(ref d),
                    ..
                } if d == "d"
            ),
            "{body:?}"
        );
        assert_eq!(count(&f.calls(), "event_logs"), 1);
    }

    const FAILED_LOG: &str = include_str!("../../tests/fixtures/v1/log_failed.txt");
    const DUPLICATE: &str = "ValueError: duplicate key value violates unique constraint";

    fn gather_request(focus_run: Option<&str>) -> Request {
        Request::GatherForLlm {
            dag_id: "x".into(),
            focus_run: focus_run.map(String::from),
            focus_task: None,
        }
    }

    fn run_in(id: &str, state: &str, end: Option<&str>) -> DagRun {
        serde_json::from_value(serde_json::json!({
            "dag_id": "x", "dag_run_id": id, "run_type": "scheduled",
            "state": state, "end_date": end,
        }))
        .unwrap()
    }

    fn ti_in(run_id: &str, ti: TaskInstance) -> TaskInstance {
        TaskInstance {
            dag_run_id: run_id.into(),
            ..ti
        }
    }

    fn try_of(n: u32) -> TaskInstance {
        TaskInstance {
            try_number: n,
            ..failed_ti("a", -1, "2026-11-28T10:00:00Z")
        }
    }

    /// DAG `x` with three runs, newest first: r3 failed, r2 succeeded, r1
    /// failed. Task `a` failed in r3 and r1 on its second try; both tries failed.
    fn gather_fake() -> Arc<FakeClient> {
        let f = fake(0);
        f.set_dag_details(Ok(details_value("x")));
        f.set_list_tasks(Ok(vec![task("a")]));
        f.set_list_dag_runs(Ok(page(vec![
            run_in("r3", "failed", Some("2026-11-28T10:00:00Z")),
            run_in("r2", "success", Some("2026-11-28T09:00:00Z")),
            run_in("r1", "failed", Some("2026-11-28T08:00:00Z")),
        ])));
        f.set_list_task_instances(Ok(vec![
            ti_in("r3", failed_ti("a", -1, "2026-11-28T10:00:00Z")),
            ti_in("r1", failed_ti("a", -1, "2026-11-28T08:00:00Z")),
        ]));
        f.set_task_instance(Ok(failed_ti("a", -1, "2026-11-28T10:00:00Z")));
        f.set_task_tries(Ok(vec![try_of(1), try_of(2)]));
        f.set_task_log_text(Ok(FAILED_LOG.into()));
        f.set_dag_source(Ok("print(1)\n".into()));
        f.set_dag_warnings(Ok(vec![]));
        f.set_event_logs(Ok(vec![]));
        f.set_list_variables(Ok(vec![variable("v1")]));
        f.set_list_connections(Ok(vec![connection("c1")]));
        f.set_version(Ok(crate::airflow::types::Version {
            version: "2.10.1".into(),
        }));
        f
    }

    async fn bundle(rx: &mut mpsc::UnboundedReceiver<Response>) -> LlmBundle {
        let body = rx.recv().await.unwrap().body;
        let ResponseBody::ForLlm(b) = body else {
            panic!("{body:?}");
        };
        *b
    }

    fn failure_runs(b: &LlmBundle) -> Vec<&str> {
        b.failures.iter().map(|d| d.run_id.as_str()).collect()
    }

    #[tokio::test(start_paused = true)]
    async fn gather_puts_the_runs_newest_first_by_the_time_they_ran() {
        let f = gather_fake();
        let run = |id: &str, run_type: &str, state: &str, logical: &str, end: &str| {
            serde_json::from_value(serde_json::json!({
                "dag_id": "x", "dag_run_id": id, "run_type": run_type, "state": state,
                "logical_date": logical, "data_interval_end": end,
            }))
            .unwrap()
        };
        // Airflow's order: the manual run has the later logical date
        f.set_list_dag_runs(Ok(page(vec![
            run(
                "manual",
                "manual",
                "success",
                "2026-11-25T14:00:00Z",
                "2026-11-02T10:00:00Z",
            ),
            run(
                "r3",
                "scheduled",
                "failed",
                "2026-11-02T10:00:00Z",
                "2026-12-02T10:00:00Z",
            ),
        ])));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(gather_request(None));
        let b = bundle(&mut rx).await;
        let ids: Vec<&str> = b
            .runs
            .as_deref()
            .unwrap()
            .iter()
            .map(|r| r.dag_run_id.as_str())
            .collect();
        assert_eq!(ids, ["r3", "manual"]);
    }

    #[tokio::test(start_paused = true)]
    async fn gather_reads_once_and_bounds_the_batch() {
        let f = gather_fake();
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(gather_request(None));
        let b = bundle(&mut rx).await;
        assert_eq!(failure_runs(&b), vec!["r3"]);
        let tries: Vec<(u32, Option<&str>)> = b.failures[0]
            .tries
            .as_ref()
            .unwrap()
            .iter()
            .map(|t| (t.try_number, t.error.as_deref()))
            .collect();
        assert_eq!(tries, vec![(1, Some(DUPLICATE)), (2, None)]);
        assert_eq!(b.failures[0].log.as_deref(), Ok(FAILED_LOG));
        assert_eq!(
            b.history_errors,
            HashMap::from([("r1".to_string(), DUPLICATE.to_string())])
        );
        assert_eq!(b.variables, Ok(vec!["v1".to_string()]));
        assert_eq!(b.connections, Ok(vec!["c1".to_string()]));
        assert_eq!(b.version.as_deref(), Ok("2.10.1"));
        assert_eq!(b.source.as_deref(), Ok("print(1)\n"));
        assert_eq!(f.run_queries()[0].1.order_by.as_deref(), Some("-id"));
        let mut calls = f.calls();
        calls.sort();
        let mut want = vec![
            "dag_details dag_id=x",
            "list_tasks dag_id=x",
            "list_dag_runs dag_id=x limit=25 offset=0",
            "dag_warnings dag_id=x",
            "event_logs dag_id=x limit=100",
            "list_variables",
            "list_connections",
            "version",
            "dag_source file_token=t",
            "list_task_instances dag_ids=[x] run_ids=[r3,r2,r1]",
            "task_instance dag_id=x run_id=r3 task_id=a",
            "task_tries dag_id=x run_id=r3 task_id=a",
            "task_log_text dag_id=x run_id=r3 task_id=a try=2",
            "task_log_text dag_id=x run_id=r3 task_id=a try=1",
            "task_log_text dag_id=x run_id=r1 task_id=a try=2",
        ];
        want.sort();
        assert_eq!(calls, want);
    }

    #[tokio::test(start_paused = true)]
    async fn a_selected_older_failure_is_a_second_focus() {
        let f = gather_fake();
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(gather_request(Some("r1")));
        let b = bundle(&mut rx).await;
        assert_eq!(failure_runs(&b), vec!["r3", "r1"]);
        assert!(!b.history_errors.contains_key("r1"), "{b:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn the_newest_failed_run_is_a_focus_after_a_later_success() {
        let f = gather_fake();
        f.set_list_dag_runs(Ok(page(vec![
            run_in("r3", "success", Some("2026-11-28T10:00:00Z")),
            run_in("r2", "failed", Some("2026-11-28T09:00:00Z")),
            run_in("r1", "success", Some("2026-11-28T08:00:00Z")),
        ])));
        f.set_list_task_instances(Ok(vec![ti_in(
            "r2",
            failed_ti("a", -1, "2026-11-28T09:00:00Z"),
        )]));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(gather_request(None));
        let b = bundle(&mut rx).await;
        assert_eq!(failure_runs(&b), vec!["r2"]);
        assert!(b.history_errors.is_empty(), "{b:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_focus_run_that_did_not_fail_adds_nothing() {
        let f = gather_fake();
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(gather_request(Some("r2")));
        let b = bundle(&mut rx).await;
        assert_eq!(failure_runs(&b), vec!["r3"]);
        assert!(b.history_errors.contains_key("r1"), "{b:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn failed_tasks_are_capped_with_the_selected_one_first() {
        let f = gather_fake();
        let failed =
            |task: &str, map_index: i64, end: &str| ti_in("r3", failed_ti(task, map_index, end));
        f.set_list_task_instances(Ok(vec![
            failed("d", -1, "2026-11-28T10:00:03Z"),
            failed("fan", 2, "2026-11-28T10:00:00Z"),
            failed("c", -1, "2026-11-28T10:00:02Z"),
            failed("z", -1, "2026-11-28T10:00:09Z"),
            failed("fan", 0, "2026-11-28T10:00:05Z"),
            failed("b", -1, "2026-11-28T10:00:01Z"),
        ]));
        f.set_task_instance(Err(ClientError::Forbidden));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::GatherForLlm {
            dag_id: "x".into(),
            focus_run: Some("r3".into()),
            focus_task: Some("z".into()),
        });
        let b = bundle(&mut rx).await;
        let shown: Vec<(&str, i64, &[i64])> = b
            .failures
            .iter()
            .map(|d| {
                (
                    d.ti.task_id.as_str(),
                    d.ti.map_index,
                    d.other_failed_map_indexes.as_slice(),
                )
            })
            .collect();
        assert_eq!(
            shown,
            vec![("z", -1, &[][..]), ("fan", 0, &[2][..]), ("b", -1, &[][..])]
        );
        let calls = f.calls();
        assert!(
            calls.contains(&"task_instance dag_id=x run_id=r3 task_id=fan map_index=0".to_string()),
            "{calls:?}"
        );
        assert_eq!(count(&calls, "task_instance"), 3, "{calls:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn gather_reads_only_the_previous_failed_try_log() {
        let f = gather_fake();
        f.set_list_task_instances(Ok(vec![TaskInstance {
            try_number: 4,
            ..ti_in("r3", failed_ti("a", -1, "2026-11-28T10:00:00Z"))
        }]));
        f.set_task_tries(Ok((1..=4).map(try_of).collect()));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(gather_request(None));
        let b = bundle(&mut rx).await;
        let tries: Vec<(u32, Option<&str>)> = b.failures[0]
            .tries
            .as_ref()
            .unwrap()
            .iter()
            .map(|t| (t.try_number, t.error.as_deref()))
            .collect();
        assert_eq!(
            tries,
            vec![(1, None), (2, None), (3, Some(DUPLICATE)), (4, None)]
        );
        let mut logs: Vec<String> = f
            .calls()
            .into_iter()
            .filter(|c| c.starts_with("task_log_text"))
            .collect();
        logs.sort();
        assert_eq!(
            logs,
            vec![
                "task_log_text dag_id=x run_id=r3 task_id=a try=3",
                "task_log_text dag_id=x run_id=r3 task_id=a try=4",
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn no_runs_means_no_batch_call() {
        let f = gather_fake();
        f.set_list_dag_runs(Ok(page(vec![])));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(gather_request(None));
        let b = bundle(&mut rx).await;
        assert_eq!(b.runs, Ok(vec![]));
        assert!(b.failures.is_empty());
        assert_eq!(
            count(&f.calls(), "list_task_instances"),
            0,
            "{:?}",
            f.calls()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn refused_parts_become_reasons_and_the_answer_still_comes() {
        let f = gather_fake();
        f.set_list_variables(Err(ClientError::Forbidden));
        f.set_event_logs(Err(ClientError::Forbidden));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(gather_request(None));
        let b = bundle(&mut rx).await;
        let refused = crate::logic::errors::reason(&ClientError::Forbidden);
        assert_eq!(b.variables, Err(refused.clone()));
        assert_eq!(b.events, Err(refused));
        assert_eq!(b.connections, Ok(vec!["c1".to_string()]));
        assert_eq!(failure_runs(&b), vec!["r3"]);
    }

    #[tokio::test(start_paused = true)]
    async fn details_failing_fails_the_whole_gather() {
        let f = gather_fake();
        f.set_dag_details(Err(ClientError::Forbidden));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(gather_request(None));
        let body = rx.recv().await.unwrap().body;
        assert!(
            matches!(
                body,
                ResponseBody::Error {
                    request: RequestKey::ForLlm(ref id),
                    error: ClientError::Forbidden,
                } if id == "x"
            ),
            "{body:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn waiting_tasks_get_their_reasons() {
        use crate::airflow::types::TiState;
        let f = gather_fake();
        f.set_list_dag_runs(Ok(page(vec![
            run_in("r4", "running", None),
            run_in("r3", "success", Some("2026-11-28T10:00:00Z")),
        ])));
        let in_r4 = |task: &str, state: TiState| TaskInstance {
            state,
            end_date: None,
            ..ti_in("r4", failed_ti(task, -1, "2026-11-28T10:00:00Z"))
        };
        let mut tis = vec![in_r4("busy", TiState::Running)];
        tis.extend((1..=7).map(|i| in_r4(&format!("q{i}"), TiState::Queued)));
        f.set_list_task_instances(Ok(tis));
        f.set_ti_dependencies(Ok(vec![(
            "Trigger Rule".into(),
            "upstream tasks have not succeeded".into(),
        )]));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(gather_request(None));
        let b = bundle(&mut rx).await;
        let waiting: Vec<&str> = b.waiting.iter().map(|w| w.task_id.as_str()).collect();
        assert_eq!(waiting, vec!["q1", "q2", "q3", "q4", "q5"]);
        assert!(
            b.waiting
                .iter()
                .all(|w| w.reasons.as_ref().is_ok_and(|r| r.len() == 1)),
            "{:?}",
            b.waiting
        );
        let calls = f.calls();
        assert_eq!(count(&calls, "ti_dependencies"), 5, "{calls:?}");
        assert!(
            calls.contains(&"ti_dependencies dag_id=x run_id=r4 task_id=q1".to_string()),
            "{calls:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn broken_file_gather_reads_only_the_lists() {
        let f = gather_fake();
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::GatherBrokenFileForLlm {
            filename: "/dags/broken.py".into(),
        });
        let body = rx.recv().await.unwrap().body;
        let ResponseBody::BrokenFileForLlm(b) = body else {
            panic!("{body:?}");
        };
        assert_eq!(
            *b,
            LlmBrokenFile {
                filename: "/dags/broken.py".into(),
                version: Ok("2.10.1".into()),
                variables: Ok(vec!["v1".into()]),
                connections: Ok(vec!["c1".into()]),
            }
        );
        let mut calls = f.calls();
        calls.sort();
        assert_eq!(calls, vec!["list_connections", "list_variables", "version"]);
    }

    #[test]
    fn one_gather_key_per_dag() {
        let gather = |dag: &str, run: Option<&str>, task: Option<&str>| {
            Request::GatherForLlm {
                dag_id: dag.into(),
                focus_run: run.map(String::from),
                focus_task: task.map(String::from),
            }
            .key()
        };
        assert_eq!(gather("x", None, None), gather("x", Some("r1"), Some("a")));
        assert_eq!(gather("x", None, None), RequestKey::ForLlm("x".into()));
        assert_ne!(gather("x", None, None), gather("y", None, None));
        assert_eq!(
            Request::GatherBrokenFileForLlm {
                filename: "f.py".into()
            }
            .key(),
            RequestKey::BrokenFileForLlm("f.py".into())
        );
    }
}
