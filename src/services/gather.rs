//! The gather behind the LLM summary: every read-only call for one DAG, or
//! for a broken file, answered as one bundle. Every call goes through
//! `Ctx::gated`.

use std::collections::{HashMap, HashSet};

use futures_util::future::join_all;

use crate::airflow::client::{ClientError, RunQuery, TiKey};
use crate::airflow::types::{DagRun, RunState, TaskInstance, TiState};
use crate::logic::errors::reason;
use crate::logic::failure::{error_summary, first_failed_task};
use crate::logic::runs::sort_newest_first;
use crate::model::llm::{FailureDetail, LlmBrokenFile, LlmBundle, Part, TryLine, WaitReason};
use crate::model::waits;

use super::instance::{Ctx, NEWEST_MADE, ResponseBody};

const RUNS: u32 = 25;
const EVENTS: u32 = 100;
const FAILED_TASKS_PER_RUN: usize = 3;
const HISTORY_ERRORS: usize = 5;
const WAITING: usize = 5;

/// Only a failed DAG details call fails the gather. Any other failed call
/// becomes its part's reason.
pub(super) async fn dag(
    ctx: &Ctx,
    dag_id: String,
    focus_run: Option<String>,
    focus_task: Option<String>,
) -> Result<ResponseBody, ClientError> {
    let client = &ctx.client;
    let query = RunQuery {
        limit: RUNS,
        order_by: Some(NEWEST_MADE.into()),
        ..RunQuery::default()
    };
    let (details, tasks, runs, warnings, events, variables, connections, version) = tokio::join!(
        ctx.gated(client.dag_details(&dag_id)),
        ctx.gated(client.list_tasks(&dag_id)),
        ctx.gated(client.list_dag_runs(&dag_id, &query)),
        ctx.gated(client.dag_warnings(&dag_id)),
        ctx.gated(client.event_logs(&dag_id, EVENTS)),
        ctx.gated(client.list_variables()),
        ctx.gated(client.list_connections()),
        ctx.gated(client.version()),
    );
    let details = details?;
    let runs = part(runs.map(|mut page| {
        sort_newest_first(&mut page.items);
        page.items
    }));
    let run_ids: Vec<String> = runs
        .as_deref()
        .unwrap_or_default()
        .iter()
        .map(|r| r.dag_run_id.clone())
        .collect();
    let (source, tis) = tokio::join!(
        ctx.gated(client.dag_source(&details.dag.file_token)),
        batch(ctx, &dag_id, &run_ids),
    );

    let run_list = runs.as_deref().unwrap_or_default();
    let ti_list = tis.as_deref().unwrap_or_default();
    let focus = focus_runs(run_list, focus_run.as_deref());
    let rows = focus.iter().flat_map(|run| {
        let first = focus_task
            .as_deref()
            .filter(|_| focus_run.as_deref() == Some(run.as_str()));
        failed_tasks(ti_list, run, first)
    });
    let (failures, history_errors, waiting) = tokio::join!(
        join_all(rows.map(|(row, others)| failure(ctx, row, others))),
        history(ctx, run_list, ti_list, &focus),
        waiting_reasons(ctx, run_list, ti_list),
    );

    Ok(ResponseBody::ForLlm(Box::new(LlmBundle {
        dag_id,
        version: part(version.map(|v| v.version)),
        details,
        tasks: part(tasks),
        runs,
        tis,
        failures,
        history_errors,
        waiting,
        warnings: part(warnings),
        events: part(events),
        variables: part(variables.map(|vs| vs.into_iter().map(|v| v.key).collect())),
        connections: part(connections.map(|cs| cs.into_iter().map(|c| c.connection_id).collect())),
        source: part(source),
    })))
}

/// A file with an import error has no DAG, so only the lists and the version are read.
pub(super) async fn broken_file(ctx: &Ctx, filename: String) -> ResponseBody {
    let client = &ctx.client;
    let (version, variables, connections) = tokio::join!(
        ctx.gated(client.version()),
        ctx.gated(client.list_variables()),
        ctx.gated(client.list_connections()),
    );
    ResponseBody::BrokenFileForLlm(Box::new(LlmBrokenFile {
        filename,
        version: part(version.map(|v| v.version)),
        variables: part(variables.map(|vs| vs.into_iter().map(|v| v.key).collect())),
        connections: part(connections.map(|cs| cs.into_iter().map(|c| c.connection_id).collect())),
    }))
}

fn part<T>(result: Result<T, ClientError>) -> Part<T> {
    result.map_err(|e| reason(&e))
}

/// The client refuses an empty run list, and no runs means no task instances.
async fn batch(ctx: &Ctx, dag_id: &str, run_ids: &[String]) -> Part<Vec<TaskInstance>> {
    if run_ids.is_empty() {
        return Ok(Vec::new());
    }
    let dag_ids = [dag_id.to_string()];
    part(
        ctx.gated(ctx.client.list_task_instances(&dag_ids, run_ids))
            .await,
    )
}

fn ti_key(ti: &TaskInstance) -> TiKey {
    TiKey {
        dag_id: ti.dag_id.clone(),
        run_id: ti.dag_run_id.clone(),
        task_id: ti.task_id.clone(),
        map_index: (ti.map_index >= 0).then_some(ti.map_index),
    }
}

/// The newest failed run, then `selected` when it failed and is another run.
/// `runs` is newest first.
fn focus_runs(runs: &[DagRun], selected: Option<&str>) -> Vec<String> {
    let mut focus: Vec<String> = runs
        .iter()
        .find(|r| r.state == RunState::Failed)
        .map(|r| r.dag_run_id.clone())
        .into_iter()
        .collect();
    let selected = selected.filter(|id| {
        !focus.iter().any(|f| f == id)
            && runs
                .iter()
                .any(|r| r.dag_run_id == *id && r.state == RunState::Failed)
    });
    focus.extend(selected.map(String::from));
    focus
}

/// Up to `FAILED_TASKS_PER_RUN` failed tasks of one run: `first` when it
/// failed, then in `first_failed_task`'s order.
fn failed_tasks(
    tis: &[TaskInstance],
    run_id: &str,
    first: Option<&str>,
) -> Vec<(TaskInstance, Vec<i64>)> {
    let mut left: Vec<TaskInstance> = tis
        .iter()
        .filter(|t| t.dag_run_id == run_id && t.state == TiState::Failed)
        .cloned()
        .collect();
    let mut picked: Vec<_> = first
        .and_then(|task| take_task(&mut left, task))
        .into_iter()
        .collect();
    while picked.len() < FAILED_TASKS_PER_RUN
        && let Some(next) = first_failed_task(&left).map(|t| t.task_id.clone())
    {
        picked.extend(take_task(&mut left, &next));
    }
    picked
}

/// Removes every row of `task_id` from `left`. Returns the one with the lowest
/// map index, and the other rows' map indexes.
fn take_task(left: &mut Vec<TaskInstance>, task_id: &str) -> Option<(TaskInstance, Vec<i64>)> {
    let (mut mine, rest): (Vec<_>, Vec<_>) = std::mem::take(left)
        .into_iter()
        .partition(|t| t.task_id == task_id);
    *left = rest;
    mine.sort_by_key(|t| t.map_index);
    let others = mine.iter().skip(1).map(|t| t.map_index).collect();
    mine.into_iter().next().map(|row| (row, others))
}

/// The batch row stands in for the task instance when that call fails.
async fn failure(ctx: &Ctx, row: TaskInstance, others: Vec<i64>) -> FailureDetail {
    let key = ti_key(&row);
    let last = row.try_number.max(1);
    let (ti, tries, log) = tokio::join!(
        ctx.gated(ctx.client.task_instance(&key)),
        ctx.gated(ctx.client.task_tries(&key)),
        ctx.gated(ctx.client.task_log_text(&key, last)),
    );
    let tries = match tries {
        Ok(tries) => Ok(try_lines(ctx, &key, last, tries).await),
        Err(e) => Err(reason(&e)),
    };
    FailureDetail {
        run_id: row.dag_run_id.clone(),
        ti: ti.unwrap_or(row),
        tries,
        log: part(log),
        other_failed_map_indexes: others,
    }
}

/// Only the latest failed try before `last` gets an error line, from its own
/// log, so a failure costs at most two full-log fetches and older tries show
/// no error. The last try gets none here: its error comes from the failure's log.
async fn try_lines(ctx: &Ctx, key: &TiKey, last: u32, tries: Vec<TaskInstance>) -> Vec<TryLine> {
    let previous = tries
        .iter()
        .filter(|t| t.try_number < last && t.state == TiState::Failed)
        .map(|t| t.try_number)
        .max();
    let mut error = match previous {
        Some(n) => ctx
            .gated(ctx.client.task_log_text(key, n))
            .await
            .ok()
            .and_then(|log| error_summary(&log)),
        None => None,
    };
    tries
        .into_iter()
        .map(|t| TryLine {
            error: if Some(t.try_number) == previous {
                error.take()
            } else {
                None
            },
            try_number: t.try_number,
            state: t.state,
            duration: t.duration,
        })
        .collect()
}

/// One error line for each of up to `HISTORY_ERRORS` failed runs that aren't
/// a focus, newest first, from the last try of the run's first failed task.
async fn history(
    ctx: &Ctx,
    runs: &[DagRun],
    tis: &[TaskInstance],
    focus: &[String],
) -> HashMap<String, String> {
    let firsts: Vec<TaskInstance> = runs
        .iter()
        .filter(|r| r.state == RunState::Failed && !focus.contains(&r.dag_run_id))
        .filter_map(|r| {
            let run_tis: Vec<TaskInstance> = tis
                .iter()
                .filter(|t| t.dag_run_id == r.dag_run_id)
                .cloned()
                .collect();
            first_failed_task(&run_tis).cloned()
        })
        .take(HISTORY_ERRORS)
        .collect();
    let errors = join_all(firsts.iter().map(|ti| async move {
        let log = ctx
            .gated(ctx.client.task_log_text(&ti_key(ti), ti.try_number.max(1)))
            .await
            .ok()?;
        Some((ti.dag_run_id.clone(), error_summary(&log)?))
    }))
    .await;
    errors.into_iter().flatten().collect()
}

/// Why up to `WAITING` tasks of the newest run have not started, when that run
/// is queued or running. One instance per task.
async fn waiting_reasons(ctx: &Ctx, runs: &[DagRun], tis: &[TaskInstance]) -> Vec<WaitReason> {
    let Some(run) = runs
        .first()
        .filter(|r| matches!(r.state, RunState::Queued | RunState::Running))
    else {
        return Vec::new();
    };
    let mut seen = HashSet::new();
    let waiting = tis
        .iter()
        .filter(|t| t.dag_run_id == run.dag_run_id && waits(&t.state))
        .filter(|t| seen.insert(t.task_id.as_str()))
        .take(WAITING);
    join_all(waiting.map(|t| async move {
        WaitReason {
            task_id: t.task_id.clone(),
            reasons: part(ctx.gated(ctx.client.ti_dependencies(&ti_key(t))).await),
        }
    }))
    .await
}
