//! One background worker per Airflow instance.
//!
//! The app sends `Request`s and gets `Response`s back; the worker holds no UI
//! data. Rules:
//! - A request whose `RequestKey` is already queued or running is dropped.
//! - At most `MAX_IN_FLIGHT` client calls run at once. Every client call takes
//!   a permit, including the per-DAG run calls inside one refresh.
//! - A failed `Check` pauses the timer until a later `Check` succeeds; a
//!   successful one starts a refresh at once.
//! - A timer sends `RefreshDagList` every `refresh` while active, every 60 s
//!   while inactive. The timer starts at spawn; it does not refresh at once.
//! - A DAG id not seen by an earlier refresh gets the last 10 runs (one call
//!   per DAG, one combined `RecentRuns`). Known DAGs get two batches: runs
//!   that ended since the last refresh (minus a 60 s overlap) and runs that
//!   are queued or running. A DAG counts as seen after one attempt, even a
//!   failed one, so a failing call is not repeated on every tick.
//! - Partial failures send their data first, then an `Error` keyed by the
//!   step: `ImportErrors` (the `DagList` carries an empty list), `DagRuns`
//!   (some per-DAG or batch calls failed) or `Failures24h`. Only a failed DAG
//!   list ends a refresh with `Error { RefreshDagList }`.
//! - `LoadDagDetails`, `LoadRuns`, `LoadGridTis` and the task instance loads
//!   (`LoadTi`, `LoadMapped`, `LoadTries`, `LoadXcom`, `LoadXcomValue`,
//!   `LoadEventLog`, `LoadDagWarnings`, `LoadLog`, `LoadSource`) answer one request each and never
//!   refresh by themselves. Their keys carry the DAG id (and the page, run
//!   ids or task instance), so loads for different DAGs are not duplicates. A
//!   failed load sends `Error` keyed by that request.
//! - Failures in the last 24 h come from one batch call and are sent as
//!   per-DAG counts. A refresh's last response is sent after its request key
//!   is freed, so the app may re-send the request at once.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio::sync::{Semaphore, mpsc, watch};

use crate::airflow::client::{AirflowClient, BatchRunQuery, ClientError, RunQuery, TiKey};
use crate::airflow::types::{
    Dag, DagDetails, DagRun, DagWarning, EventLog, ImportError, Task, TaskInstance, XComEntry,
};
use crate::config::InstanceConfig;
use crate::logic::startup::CheckReport;

pub const MAX_IN_FLIGHT: usize = 4;
const INACTIVE_REFRESH: Duration = Duration::from_secs(60);
const EVENT_LOG_LIMIT: u32 = 100;
const OVERLAP: chrono::Duration = chrono::Duration::seconds(60);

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
    /// The next three only label `Error` responses for one step of a refresh.
    /// No `Request` maps to them, so they are never deduped.
    ImportErrors,
    DagRuns,
    Failures24h,
}

impl Request {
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
    /// Newest first.
    Runs {
        dag_id: String,
        runs: Vec<DagRun>,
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
    Error {
        request: RequestKey,
        error: ClientError,
    },
}

pub struct WorkerHandle {
    pub tx: mpsc::UnboundedSender<Request>,
    active: watch::Sender<bool>,
}

impl WorkerHandle {
    pub fn send(&self, request: Request) {
        let _ = self.tx.send(request);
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
    responses: mpsc::UnboundedSender<Response>,
    refresh: Duration,
) -> WorkerHandle {
    spawn_with_clock(index, cfg, client, responses, refresh, Arc::new(Utc::now))
}

pub fn spawn_with_clock(
    index: usize,
    cfg: InstanceConfig,
    client: Arc<dyn AirflowClient>,
    responses: mpsc::UnboundedSender<Response>,
    refresh: Duration,
    now: Clock,
) -> WorkerHandle {
    let (tx, rx) = mpsc::unbounded_channel();
    let (active_tx, active_rx) = watch::channel(false);
    let ctx = Arc::new(Ctx {
        index,
        cfg,
        client,
        responses,
        permits: Semaphore::new(MAX_IN_FLIGHT),
        now,
        refresh: Mutex::new(RefreshState::default()),
        paused: AtomicBool::new(false),
        requeue: tx.downgrade(),
    });
    tokio::spawn(run(ctx, rx, active_rx, refresh));
    WorkerHandle {
        tx,
        active: active_tx,
    }
}

struct Ctx {
    index: usize,
    cfg: InstanceConfig,
    client: Arc<dyn AirflowClient>,
    responses: mpsc::UnboundedSender<Response>,
    permits: Semaphore,
    now: Clock,
    refresh: Mutex<RefreshState>,
    /// True after a failed `Check` until a later one succeeds. The timer sends
    /// no refresh while it is set.
    paused: AtomicBool,
    /// Lets a successful check start the first refresh. Weak so the worker
    /// still stops when the handle is dropped.
    requeue: mpsc::WeakUnboundedSender<Request>,
}

/// Set after one attempt at the run fetch, whether or not it succeeded, so a
/// failing call is not repeated for every DAG on every tick.
#[derive(Default)]
struct RefreshState {
    /// DAG ids whose history was fetched. Ids not in here get the per-DAG
    /// fetch; the rest are refreshed in batches.
    known: HashSet<String>,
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
    async fn gated<T>(&self, call: impl std::future::Future<Output = T>) -> T {
        let _permit = self
            .permits
            .acquire()
            .await
            .expect("semaphore is never closed");
        call.await
    }
}

/// Reports the key as finished even if the task panics, so the key cannot
/// stay in the in-flight set and block every later request of that kind.
struct Done {
    key: RequestKey,
    tx: mpsc::UnboundedSender<RequestKey>,
}

impl Drop for Done {
    fn drop(&mut self) {
        let _ = self.tx.send(self.key.clone());
    }
}

fn period(active: bool, refresh: Duration) -> Duration {
    if active { refresh } else { INACTIVE_REFRESH }
}

fn ticker(period: Duration) -> tokio::time::Interval {
    let mut t = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
    t.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    t
}

async fn run(
    ctx: Arc<Ctx>,
    mut rx: mpsc::UnboundedReceiver<Request>,
    mut active_rx: watch::Receiver<bool>,
    refresh: Duration,
) {
    let (done_tx, mut done_rx) = mpsc::unbounded_channel::<RequestKey>();
    let mut in_flight: HashSet<RequestKey> = HashSet::new();
    let mut timer = ticker(period(*active_rx.borrow(), refresh));

    loop {
        // Finished keys are handled first. A task drops its `Done` before it
        // sends its last response, so a request sent after that response
        // always finds its key already free.
        let request = tokio::select! {
            biased;
            Some(key) = done_rx.recv() => {
                in_flight.remove(&key);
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
                timer = ticker(period(*active_rx.borrow(), refresh));
                continue;
            }
            _ = timer.tick() => {
                if ctx.paused.load(Ordering::Relaxed) {
                    continue;
                }
                Request::RefreshDagList
            }
        };
        let key = request.key();
        if !in_flight.insert(key.clone()) {
            continue;
        }
        let guard = Done {
            key: key.clone(),
            tx: done_tx.clone(),
        };
        let ctx = ctx.clone();
        tokio::spawn(async move {
            let last = match request {
                Request::Check => check(&ctx).await,
                Request::RefreshDagList => refresh_dag_list(&ctx).await,
                Request::LoadDagDetails { dag_id } => {
                    or_error(key, load_details(&ctx, &dag_id).await)
                }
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
            };
            drop(guard);
            let check_ok = matches!(&last, ResponseBody::Checked(report) if report.ok);
            ctx.send(last);
            if check_ok && let Some(tx) = ctx.requeue.upgrade() {
                let _ = tx.send(Request::RefreshDagList);
            }
        });
    }
}

fn or_error(request: RequestKey, result: Result<ResponseBody, ClientError>) -> ResponseBody {
    result.unwrap_or_else(|error| ResponseBody::Error { request, error })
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
    let page = ctx.gated(ctx.client.list_dag_runs(&dag_id, &query)).await?;
    Ok(ResponseBody::Runs {
        dag_id,
        runs: page.items,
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

async fn check(ctx: &Ctx) -> ResponseBody {
    let report = ctx
        .gated(crate::airflow::check_instance(&ctx.cfg, &*ctx.client))
        .await;
    ctx.paused.store(!report.ok, Ordering::Relaxed);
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
        let (known, new): (Vec<_>, Vec<_>) = all_ids
            .iter()
            .cloned()
            .partition(|id| st.known.contains(id));
        (known, new, st.last_refresh)
    };

    let mut runs = Vec::new();
    let mut run_error = None;
    let mut advance = true;
    if !new_ids.is_empty() {
        let (got, err) = first_runs(ctx, &new_ids).await;
        runs.extend(got);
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
        st.known = all_ids.iter().cloned().collect();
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

/// Returns the runs of every DAG that answered and the first error, if any.
async fn first_runs(ctx: &Arc<Ctx>, dag_ids: &[String]) -> (Vec<DagRun>, Option<ClientError>) {
    let mut set = tokio::task::JoinSet::new();
    for id in dag_ids {
        let ctx = ctx.clone();
        let id = id.clone();
        set.spawn(async move {
            let q = RunQuery {
                limit: 10,
                order_by: Some("-execution_date".into()),
                ..Default::default()
            };
            ctx.gated(ctx.client.list_dag_runs(&id, &q)).await
        });
    }
    let mut all = Vec::new();
    let mut error = None;
    while let Some(joined) = set.join_next().await {
        match joined {
            Ok(Ok(page)) => all.extend(page.items),
            Ok(Err(e)) => {
                error.get_or_insert(e);
            }
            Err(e) => {
                error.get_or_insert(ClientError::Network(format!("worker task failed: {e}")));
            }
        }
    }
    (all, error)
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
        let h = spawn_with_clock(0, cfg(), f.clone(), tx, refresh, Arc::new(now));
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
        let f = fake(1);
        f.set_delay(Duration::from_secs(1));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::RefreshDagList);
        h.send(Request::RefreshDagList);
        h.send(Request::RefreshDagList);
        until_refresh_done(&mut rx).await;
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(count(&f.calls(), "list_dags"), 1);
        assert!(rx.try_recv().is_err());
        h.send(Request::RefreshDagList);
        until_refresh_done(&mut rx).await;
        assert_eq!(count(&f.calls(), "list_dags"), 2);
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

    #[tokio::test(start_paused = true)]
    async fn inactive_worker_refreshes_every_60s() {
        let f = fake(1);
        let (h, mut rx) = start(&f, Duration::from_secs(15));
        h.set_active(false);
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
        let t0 = Instant::now();
        until_refresh_done(&mut rx).await;
        assert_eq!(t0.elapsed(), Duration::from_secs(15));
        until_refresh_done(&mut rx).await;
        assert_eq!(t0.elapsed(), Duration::from_secs(30));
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
    async fn failed_check_pauses_the_timer_until_a_check_succeeds() {
        let f = fake(2);
        f.set_health(Err(ClientError::Network("down".into())));
        let (h, mut rx) = start(&f, Duration::from_secs(15));
        h.send(Request::Check);
        let r = rx.recv().await.unwrap();
        assert!(matches!(r.body, ResponseBody::Checked(ref c) if !c.ok));
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(count(&f.calls(), "list_dags"), 0);
        assert!(rx.try_recv().is_err(), "no refresh while paused");

        healthy(&f);
        h.send(Request::Check);
        let r = rx.recv().await.unwrap();
        assert!(matches!(r.body, ResponseBody::Checked(ref c) if c.ok));
        let out = until_refresh_done(&mut rx).await;
        assert!(matches!(out[0], ResponseBody::DagList { .. }), "{out:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_recheck_pauses_a_running_timer() {
        let f = fake(1);
        healthy(&f);
        let (h, mut rx) = start(&f, Duration::from_secs(15));
        h.send(Request::Check);
        rx.recv().await.unwrap();
        until_refresh_done(&mut rx).await;
        f.set_health(Err(ClientError::Network("down".into())));
        h.send(Request::Check);
        rx.recv().await.unwrap();
        let before = count(&f.calls(), "list_dags");
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(count(&f.calls(), "list_dags"), before);
    }

    fn page(runs: Vec<DagRun>) -> Page<DagRun> {
        Page {
            total_entries: runs.len() as u64,
            items: runs,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn one_failing_dag_keeps_the_others_and_is_not_retried_as_first() {
        let f = fake(3);
        f.set_list_dag_runs_for("d0", Ok(page(vec![run("d0")])));
        f.set_list_dag_runs_for(
            "d1",
            Err(ClientError::Http {
                status: 500,
                body: "x".into(),
            }),
        );
        f.set_list_dag_runs_for("d2", Ok(page(vec![run("d2")])));
        let (h, mut rx) = start(&f, Duration::from_secs(3600));
        h.send(Request::RefreshDagList);
        let out = until_refresh_done(&mut rx).await;
        let runs = out
            .iter()
            .find_map(|b| match b {
                ResponseBody::RecentRuns(r) => Some(r.len()),
                _ => None,
            })
            .expect("RecentRuns must still be sent");
        assert_eq!(runs, 2);
        assert!(out.iter().any(|b| matches!(
            b,
            ResponseBody::Error {
                request: RequestKey::DagRuns,
                ..
            }
        )));
        assert!(matches!(out.last(), Some(ResponseBody::Failures24h(_))));

        let before = f.calls().len();
        h.send(Request::RefreshDagList);
        until_refresh_done(&mut rx).await;
        let calls = f.calls()[before..].to_vec();
        assert_eq!(count(&calls, "list_dag_runs dag_id="), 0);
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
        let calls = f.calls();
        assert_eq!(calls[0], "list_dag_runs dag_id=x limit=100 offset=0");
        assert_eq!(
            calls[1],
            "list_dag_runs dag_id=x limit=8 offset=0 execution_date_lte=2026-11-20T05:59:59.999999+00:00"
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
        assert_eq!(count(&f.calls(), "list_dag_runs dag_id="), 3);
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
}
