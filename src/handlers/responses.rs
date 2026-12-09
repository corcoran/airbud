use std::collections::HashMap;

use crate::airflow::client::TiKey;
use crate::cache::Snapshot;
use crate::logic::banner::{Target, details_banner, panel_banner, partial_banner, refresh_banner};
use crate::logic::errors::describe;
use crate::logic::grid::{task_order, window_start};
use crate::logic::runs::{merge_recent, merge_runs};
use crate::model::week::FirstRun;
use crate::model::{
    Access, Ask, DetailsState, GridCursor, InstanceStatus, Model, Screen, TiId, WorkerCommand,
};
use crate::services::instance::{Request, RequestKey, Response, ResponseBody};

const RUNS_KEPT: usize = 10;

/// Applies one worker response. Only a `DagList` counts as a refresh: it alone
/// clears `stale` and sets `last_refreshed`. A failed refresh keeps the data and
/// marks it stale. A failed part of a refresh (import errors, runs, 24 h
/// failures) only sets the banner: the DAG list arrived in the same refresh.
/// A failed background load goes where its error would go, but never to the
/// banner: nobody asked for it on screen.
///
/// On the details screen, a `DagList` is the worker's refresh tick, so it
/// asks again for the newest runs; arriving runs ask for the task instances
/// of the runs on screen.
pub fn apply(model: &mut Model, r: Response) {
    model.ui.week_shown.take();
    let (r, background) = match r.body {
        ResponseBody::BackgroundError { request, error } => (
            Response {
                instance: r.instance,
                body: ResponseBody::Error { request, error },
            },
            true,
        ),
        body => (
            Response {
                instance: r.instance,
                body,
            },
            false,
        ),
    };
    let r = match r.body {
        ResponseBody::ForLlm(bundle) => {
            crate::handlers::llm::on_bundle(model, r.instance, *bundle);
            return;
        }
        ResponseBody::BrokenFileForLlm(answer) => {
            crate::handlers::llm::on_broken_file(model, r.instance, *answer);
            return;
        }
        ResponseBody::LlmText { text, name } => {
            crate::handlers::llm::on_written(model, text, &name);
            return;
        }
        ResponseBody::PausedSet { dag } => {
            crate::handlers::actions::paused_set(model, r.instance, *dag);
            return;
        }
        ResponseBody::Triggered { dag_id, run } => {
            crate::handlers::trigger::triggered(model, r.instance, &dag_id, *run);
            return;
        }
        ResponseBody::ClearPreview { dag_id, clear, tis } => {
            crate::handlers::clear::preview_arrived(model, r.instance, &dag_id, clear, tis);
            return;
        }
        ResponseBody::Cleared { dag_id, tis, .. } => {
            crate::handlers::clear::cleared(model, r.instance, &dag_id, &tis);
            return;
        }
        ResponseBody::MarkedTask { dag_id, mark } => {
            crate::handlers::mark::marked_task(model, r.instance, &dag_id, &mark);
            return;
        }
        ResponseBody::MarkedRun { dag_id, run, state } => {
            crate::handlers::mark::marked_run(model, r.instance, &dag_id, &run.dag_run_id, state);
            return;
        }
        ResponseBody::MarkPreview {
            dag_id,
            run_id,
            task_id,
            tis,
        } => {
            crate::handlers::mark::preview_arrived(
                model, r.instance, &dag_id, &run_id, &task_id, &tis,
            );
            return;
        }
        ResponseBody::ItemWritten { item, key, write } => {
            crate::handlers::item_writes::written(model, r.instance, item, &key, write);
            return;
        }
        ResponseBody::ItemStopped {
            item,
            key,
            write,
            stop,
        } => {
            crate::handlers::item_writes::stopped(model, r.instance, item, &key, write, stop);
            return;
        }
        body => Response {
            instance: r.instance,
            body,
        },
    };
    if let ResponseBody::Slow { request } = &r.body {
        crate::handlers::errors::note_slow(model, r.instance, request);
        return;
    }
    // A failed clear preview shows in its dialog. It never reaches the banner or `stale`.
    if let ResponseBody::Error { request, error } = &r.body
        && matches!(request, RequestKey::ClearPreview { .. })
    {
        crate::handlers::clear::preview_failed(model, r.instance, request, error);
        return;
    }
    if let ResponseBody::Error { request, error } = &r.body
        && matches!(request, RequestKey::MarkPreview { .. })
    {
        crate::handlers::mark::preview_failed(model, r.instance, request, error);
        return;
    }
    // A write's failure is its own toast. It never reaches the banner or `stale`.
    if let ResponseBody::Error { request, error } = &r.body
        && let Some((action, _)) = crate::logic::actions::write_action(request)
    {
        if action == crate::logic::actions::Action::Trigger {
            crate::handlers::trigger::trigger_failed(model, r.instance, request, error);
        } else if action.item().is_some() {
            crate::handlers::item_writes::write_failed(model, r.instance, request, error);
        } else {
            crate::handlers::actions::write_failed(model, r.instance, request, error);
        }
        return;
    }
    let selected = r.instance == model.selected;
    if matches!(
        &r.body,
        ResponseBody::DagList { .. }
            | ResponseBody::Error {
                request: RequestKey::RefreshDagList,
                ..
            }
    ) && let Some(instance) = model.instances.get_mut(r.instance)
    {
        for step in instance.refresh_streaks.begin() {
            model.errors.heal(r.instance, &describe(&step));
        }
    }
    if let ResponseBody::Error { request, error } = &r.body {
        crate::handlers::errors::note_failure(model, r.instance, request, error, background);
        if let (RequestKey::Today { .. }, Some(instance)) =
            (request, model.instances.get_mut(r.instance))
        {
            instance.today.load_failed(request);
        }
        if let RequestKey::DagDetails(dag_id) = request {
            crate::handlers::trigger::details_failed(model, r.instance, dag_id, error);
        }
    }
    if let ResponseBody::Checked(report) = &r.body {
        crate::handlers::errors::note_check_failure(model, r.instance, report);
        // The user must log in, so the prompt must not wait under the splash.
        if report.failed_step == Some(crate::logic::startup::CheckStep::Credentials) {
            model.ui.splash = None;
        }
    }
    match &r.body {
        ResponseBody::Log {
            key,
            try_number,
            text,
        } => {
            if selected {
                crate::handlers::log::apply_text(model, key, *try_number, text);
            }
            return;
        }
        ResponseBody::Error {
            request: RequestKey::Log(key, try_number),
            error,
        } => {
            if selected {
                crate::handlers::log::apply_error(model, key, *try_number, error);
            }
            return;
        }
        ResponseBody::TaskError {
            key,
            try_number,
            tz,
            text,
        } => {
            crate::handlers::task_error::apply(
                model,
                r.instance,
                key,
                *try_number,
                *tz,
                text.clone(),
            );
            return;
        }
        ResponseBody::Error {
            request: RequestKey::TaskError(key, try_number),
            error,
        } => {
            crate::handlers::task_error::apply_failed(model, r.instance, key, *try_number, error);
            return;
        }
        ResponseBody::Highlighted { lines, highlights } => {
            crate::handlers::code::apply_highlights(model, lines, highlights);
            return;
        }
        ResponseBody::Source { dag_id, text } => {
            if selected {
                crate::handlers::code::apply_source(model, dag_id, text);
            }
            return;
        }
        ResponseBody::Error {
            request: RequestKey::Source { dag_id, .. },
            error,
        } => {
            if selected {
                crate::handlers::code::apply_error(model, dag_id, error);
            }
            return;
        }
        ResponseBody::Run { dag_id, run_id } => {
            if selected {
                crate::handlers::switch::run_answered(model, dag_id, run_id, None);
            }
            return;
        }
        ResponseBody::Error {
            request: RequestKey::Run { dag_id, run_id },
            error,
        } => {
            if selected {
                crate::handlers::switch::run_answered(model, dag_id, run_id, Some(error));
            }
            return;
        }
        ResponseBody::FailedTask {
            dag_id,
            run_id,
            task,
        } => {
            crate::handlers::failure::apply_task(
                model,
                r.instance,
                dag_id.clone(),
                run_id.clone(),
                task.clone(),
            );
            return;
        }
        ResponseBody::Error {
            request: RequestKey::ForLlm(_) | RequestKey::BrokenFileForLlm(_),
            ..
        } => return,
        ResponseBody::FailureError { key, error } => {
            crate::handlers::failure::apply_error(model, r.instance, key, error.clone());
            return;
        }
        ResponseBody::Error {
            request: RequestKey::FailedTask { dag_id, run_id },
            ..
        } => {
            crate::handlers::failure::apply_failed_load(model, r.instance, dag_id, run_id);
            return;
        }
        ResponseBody::Error {
            request: RequestKey::FailureError(key, _),
            ..
        } => {
            crate::handlers::failure::apply_failed_load(
                model,
                r.instance,
                &key.dag_id,
                &key.run_id,
            );
            return;
        }
        ResponseBody::WebLogin(login) => {
            crate::handlers::web::on_login(model, r.instance, login.clone());
            return;
        }
        ResponseBody::Error {
            request: RequestKey::WebLogin,
            error,
        } => {
            crate::handlers::web::on_login_error(model, r.instance, error);
            return;
        }
        ResponseBody::Variables(variables) => {
            if selected {
                crate::handlers::varconn::apply_variables(model, variables.clone());
            }
            return;
        }
        ResponseBody::Connections(connections) => {
            if selected {
                crate::handlers::varconn::apply_connections(model, connections.clone());
            }
            return;
        }
        ResponseBody::Connection(connection) => {
            crate::handlers::connection_edit::loaded(model, r.instance, (**connection).clone());
            if selected {
                crate::handlers::varconn::apply_connection(model, (**connection).clone());
            }
            return;
        }
        ResponseBody::Error {
            request:
                request @ (RequestKey::Variables | RequestKey::Connections | RequestKey::Connection(_)),
            error,
        } => {
            if let RequestKey::Connection(id) = request {
                crate::handlers::connection_edit::load_failed(model, r.instance, id, error);
            }
            if selected {
                crate::handlers::varconn::apply_error(model, request, error);
            }
            return;
        }
        ResponseBody::Variable(variable) => {
            crate::handlers::variable_edit::loaded(model, r.instance, variable.clone());
            return;
        }
        ResponseBody::Error {
            request: RequestKey::Variable(key),
            error,
        } => {
            crate::handlers::variable_edit::load_failed(model, r.instance, key, error);
            return;
        }
        _ => {}
    }
    let ti_seen = match &r.body {
        ResponseBody::Ti(ti) if selected => Some((**ti).clone()),
        _ => None,
    };
    let refresh_details = selected && matches!(r.body, ResponseBody::DagList { .. });
    let runs_arrived = selected && matches!(r.body, ResponseBody::Runs { .. });
    let anchors = match &r.body {
        ResponseBody::Runs { dag_id, .. } if selected => run_anchors(model, dag_id),
        _ => None,
    };
    let list_arrived = selected && matches!(r.body, ResponseBody::DagList { .. });
    let runs_changed = selected
        && matches!(
            r.body,
            ResponseBody::DagList { .. } | ResponseBody::RecentRuns(_)
        );
    let runs_dag = match &r.body {
        ResponseBody::Runs { dag_id, .. } if selected => Some(dag_id.clone()),
        _ => None,
    };
    let tries_arrived = selected && matches!(r.body, ResponseBody::Tries { .. });
    let grid_filled = selected
        && matches!(
            r.body,
            ResponseBody::DagDetails { .. } | ResponseBody::Runs { .. }
        );
    let grid_arrived = selected && matches!(r.body, ResponseBody::GridTis { .. });
    let week_arrived = selected
        && matches!(
            r.body,
            ResponseBody::WeekRuns { .. }
                | ResponseBody::WeekChanges { .. }
                | ResponseBody::DayCounts { .. }
        );
    let details_seen = match &r.body {
        ResponseBody::DagDetails { details, .. } => Some((r.instance, details.clone())),
        _ => None,
    };
    let older_page = update_instance(model, r, background);
    if let Some((instance, details)) = details_seen {
        crate::handlers::actions::details_arrived(model, instance, &details);
        crate::handlers::trigger::details_arrived(model, instance, &details);
    }
    if let Some(ti) = ti_seen {
        crate::handlers::log::note_ti(model, &ti);
    }
    if tries_arrived {
        crate::handlers::details::apply_pending_try(model);
    }
    if grid_arrived {
        model.refresh_panel();
        // With bars on, a picked instance row waits for its run's task instances
        if model.ui.bars && model.ui.mapped_pick.is_some() {
            model.request_panel();
        }
    }
    if let Some(anchors) = anchors {
        restore_anchors(model, anchors);
        // An older page adds runs off to the left; the columns on screen are the same
        if !older_page {
            model.request_visible_tis();
        }
    } else if !older_page
        && runs_dag.is_some_and(|dag| {
            model
                .nav
                .active_stack()
                .iter()
                .any(|s| matches!(s, Screen::DagDetails { dag_id, .. } if *dag_id == dag))
        })
    {
        // A log or code screen is on top of the details grid
        model.request_visible_tis();
    }
    if runs_arrived {
        crate::handlers::today::resolve_pending_run(model);
    }
    if grid_filled {
        crate::handlers::keyboard::apply_pending_moves(model);
    }
    if week_arrived {
        model.request_first_runs();
    }
    // The background lane is first come, first served: the lines on screen go before the prefetch
    if runs_changed {
        crate::handlers::failure::request_lines(model);
    }
    if list_arrived {
        crate::handlers::switch::resume(model);
        model.prefetch();
    }
    if refresh_details {
        model.refresh_details();
        model.refresh_today();
        model.refresh_week();
    }
    model.sync_list_selection();
}

/// The runs the details cursor and scroll point at, by id. A refresh can put
/// newer runs in front of them, and the cursor must stay on its run.
struct RunAnchors {
    cursor: Option<String>,
    scroll: Option<String>,
}

fn run_anchors(model: &Model, dag_id: &str) -> Option<RunAnchors> {
    let Screen::DagDetails {
        dag_id: open,
        cursor,
        scroll,
    } = model.nav.base()
    else {
        return None;
    };
    let runs = model.details(dag_id).map_or(&[][..], |d| &d.runs[..]);
    let id_at = |i: usize| runs.get(i).map(|r| r.dag_run_id.clone());
    (open == dag_id).then(|| RunAnchors {
        cursor: cursor.run().and_then(id_at),
        // Scroll 0 follows the newest run and has no anchor
        scroll: (*scroll > 0).then(|| id_at(*scroll)).flatten(),
    })
}

fn restore_anchors(model: &mut Model, anchors: RunAnchors) {
    let Screen::DagDetails { dag_id, .. } = model.nav.base().clone() else {
        return;
    };
    let Some(state) = model.details(&dag_id) else {
        return;
    };
    let position = |id: &Option<String>| {
        id.as_ref()
            .and_then(|id| state.runs.iter().position(|r| &r.dag_run_id == id))
    };
    let (cursor_at, scroll_at) = (position(&anchors.cursor), position(&anchors.scroll));
    let len = state.runs.len();
    let visible = model.visible_runs(&dag_id);
    if let Screen::DagDetails { cursor, scroll, .. } = model.nav.base_mut() {
        if let Some(run) = cursor_at {
            *cursor = match *cursor {
                GridCursor::Run(_) => GridCursor::Run(run),
                GridCursor::Cell { task, .. } => GridCursor::Cell { task, run },
                GridCursor::None => GridCursor::None,
            };
        }
        if let Some(at) = scroll_at {
            *scroll = at;
        }
        *scroll = window_start(*scroll, cursor.run(), visible, len);
    }
}

/// The DAG, a name for the failed load, and the "asked once" mark to clear so a later try can ask again.
fn panel_request(request: &RequestKey) -> Option<(String, &'static str, Option<Ask>)> {
    Some(match request {
        RequestKey::Ti(k) => (
            k.dag_id.clone(),
            "the task instance",
            Some(Ask::Ti(TiId::of(k))),
        ),
        RequestKey::Tries(k) => (k.dag_id.clone(), "the tries", Some(Ask::Tries(TiId::of(k)))),
        RequestKey::Deps(k) => (
            k.dag_id.clone(),
            "what it waits on",
            Some(Ask::Deps(TiId::of(k))),
        ),
        RequestKey::Mapped(k) => (k.dag_id.clone(), "the mapped instances", None),
        RequestKey::Xcom(k) => (k.dag_id.clone(), "the XCom keys", None),
        RequestKey::XcomValue(k, _) => (k.dag_id.clone(), "the XCom value", None),
        RequestKey::EventLog(dag_id) => (dag_id.clone(), "the event log", None),
        _ => return None,
    })
}

/// Fills an instance from its cached snapshot. The data is marked stale and
/// `last_refreshed` is the time it was saved, so the list shows at once.
pub fn apply_snapshot(model: &mut Model, index: usize, snapshot: Snapshot) {
    if let Some(instance) = model.instances.get_mut(index) {
        instance.dags = snapshot.dags;
        instance.recent_runs = snapshot.recent;
        instance.runs_loaded = true;
        instance.import_errors = snapshot.import_errors;
        instance.stale = true;
        instance.cached = true;
        instance.last_refreshed = Some(snapshot.at);
    }
    model.sync_list_selection();
}

/// Returns true when the response was the answer to an older-runs request.
fn update_instance(model: &mut Model, r: Response, background: bool) -> bool {
    let now = model.now;
    let tz = model.tz;
    let Some(instance) = model.instances.get_mut(r.instance) else {
        return false;
    };
    match r.body {
        ResponseBody::Checked(report) => {
            if report.ok {
                instance.status = InstanceStatus::Ok {
                    dag_count: report.dag_count.unwrap_or(0),
                    version: report.version.unwrap_or_default(),
                };
                instance.version_warning = report.version_warning;
                if instance.access == Access::Writable
                    && let Some(dag_id) = report.first_dag
                {
                    model.outbox.push(WorkerCommand::Send {
                        instance: r.instance,
                        request: Request::RoleCheck { dag_id },
                    });
                }
            } else {
                if instance.last_refreshed.is_some() {
                    instance.stale = true;
                    instance.banner = Some(report.message.clone());
                }
                instance.status = InstanceStatus::Failed(report.message);
                instance.version_warning = None;
            }
        }
        ResponseBody::RoleChecked { view_only } => {
            if view_only {
                instance.access = Access::ViewOnlyRole;
            }
        }
        ResponseBody::DagList {
            dags,
            import_errors,
        } => {
            instance
                .recent_runs
                .retain(|id, _| dags.iter().any(|d| &d.dag_id == id));
            let version = match &instance.status {
                InstanceStatus::Ok { version, .. } => version.clone(),
                _ => String::new(),
            };
            instance.status = InstanceStatus::Ok {
                dag_count: dags.len(),
                version,
            };
            instance.dags = dags;
            instance.import_errors = import_errors;
            instance.stale = false;
            instance.cached = false;
            instance.banner = None;
            instance.last_refreshed = Some(now);
            model
                .errors
                .heal(r.instance, &describe(&RequestKey::RefreshDagList));
        }
        ResponseBody::RecentRuns(runs) => {
            merge_recent(&mut instance.recent_runs, runs, RUNS_KEPT);
            instance.runs_loaded = true;
        }
        ResponseBody::Failures24h(counts) => {
            instance.failures_24h = counts;
        }
        ResponseBody::DagDetails { details, tasks } => {
            instance.today.zone_settled(&details.dag.dag_id);
            let state = instance
                .details
                .entry(details.dag.dag_id.clone())
                .or_default();
            state.order = task_order(&tasks);
            state.tasks = tasks;
            state.details = Some(*details);
            state.error = None;
        }
        ResponseBody::Runs {
            dag_id,
            runs,
            made_last,
        } => {
            let state = instance.details.entry(dag_id.clone()).or_default();
            let older = state.take_older_reply(&runs);
            state.take_page(&runs);
            merge_runs(&mut state.runs, runs);
            merge_runs(&mut state.runs, made_last);
            if !older {
                state.loaded_at = Some(now);
                state.newest_runs_failures = 0;
                let key = RequestKey::Runs {
                    dag_id,
                    before: None,
                };
                model.errors.heal(r.instance, &describe(&key));
            }
            return older;
        }
        ResponseBody::GridTis { dag_id, tis } => {
            let state: &mut DetailsState = instance.details.entry(dag_id).or_default();
            let mut by_run: HashMap<String, Vec<_>> = HashMap::new();
            for ti in tis {
                by_run.entry(ti.dag_run_id.clone()).or_default().push(ti);
            }
            state.tis.extend(by_run);
            state.version += 1;
            state.forget_outdated_tries();
        }
        ResponseBody::Ti(ti) => {
            let state = instance.details.entry(ti.dag_id.clone()).or_default();
            let key = TiKey {
                dag_id: ti.dag_id.clone(),
                run_id: ti.dag_run_id.clone(),
                task_id: ti.task_id.clone(),
                map_index: (ti.map_index >= 0).then_some(ti.map_index),
            };
            state.panel_errors.remove(&RequestKey::Ti(key));
            state.ti_full.insert(TiId::of_ti(&ti), *ti);
            state.forget_outdated_tries();
        }
        ResponseBody::Mapped { key, tis } => {
            let state = instance.details.entry(key.dag_id.clone()).or_default();
            state.panel_errors.remove(&RequestKey::Mapped(key.clone()));
            state.mapped.insert(TiId::of(&key), tis);
            state.version += 1;
        }
        ResponseBody::Tries { key, tries } => {
            let state = instance.details.entry(key.dag_id.clone()).or_default();
            state.panel_errors.remove(&RequestKey::Tries(key.clone()));
            state.tries.insert(TiId::of(&key), tries);
        }
        ResponseBody::Xcom { key, entries } => {
            let state = instance.details.entry(key.dag_id.clone()).or_default();
            state.panel_errors.remove(&RequestKey::Xcom(key.clone()));
            state.xcom.insert(TiId::of(&key), entries);
        }
        ResponseBody::XcomValue { key, entry } => {
            let state = instance.details.entry(key.dag_id.clone()).or_default();
            state
                .panel_errors
                .remove(&RequestKey::XcomValue(key.clone(), entry.key.clone()));
            state
                .xcom_values
                .insert((TiId::of(&key), entry.key.clone()), entry);
        }
        ResponseBody::EventLog { dag_id, events } => {
            let state = instance.details.entry(dag_id.clone()).or_default();
            state
                .panel_errors
                .remove(&RequestKey::EventLog(dag_id.clone()));
            state.events = Some(events);
        }
        ResponseBody::Deps { key, deps } => {
            let state = instance.details.entry(key.dag_id.clone()).or_default();
            state.panel_errors.remove(&RequestKey::Deps(key.clone()));
            state.deps.insert(TiId::of(&key), deps);
        }
        ResponseBody::DagWarnings { dag_id, warnings } => {
            instance.details.entry(dag_id).or_default().warnings = warnings;
        }
        ResponseBody::Today {
            from,
            to,
            at,
            full,
            band_dag_ids,
            runs,
        } => instance.today.apply(from, to, at, full, band_dag_ids, runs),
        ResponseBody::WeekRuns { from, to, at, runs } => {
            instance.week.apply_runs(from, to, at, runs);
        }
        ResponseBody::WeekChanges { since, at, runs } => {
            instance.week.apply_changes(since, at, runs)
        }
        ResponseBody::DayCounts {
            dag_id,
            day,
            zone,
            counts,
            finished,
        } => instance
            .week
            .apply_counts(dag_id, zone, day, counts, finished),
        ResponseBody::FirstRun { dag_id, since } => {
            let known = since.map_or(FirstRun::Never, FirstRun::Since);
            instance.week.first_runs.insert(dag_id, known);
        }
        ResponseBody::Log { .. }
        | ResponseBody::FailedTask { .. }
        | ResponseBody::FailureError { .. }
        | ResponseBody::TaskError { .. }
        | ResponseBody::Source { .. }
        | ResponseBody::Highlighted { .. }
        | ResponseBody::Variables(_)
        | ResponseBody::Variable(_)
        | ResponseBody::ItemWritten { .. }
        | ResponseBody::ItemStopped { .. }
        | ResponseBody::Connections(_)
        | ResponseBody::Connection(_)
        | ResponseBody::WebLogin(_)
        | ResponseBody::PausedSet { .. }
        | ResponseBody::Triggered { .. }
        | ResponseBody::ClearPreview { .. }
        | ResponseBody::Cleared { .. }
        | ResponseBody::MarkedTask { .. }
        | ResponseBody::MarkedRun { .. }
        | ResponseBody::MarkPreview { .. }
        | ResponseBody::Run { .. }
        | ResponseBody::ForLlm(_)
        | ResponseBody::BrokenFileForLlm(_)
        | ResponseBody::LlmText { .. }
        | ResponseBody::BackgroundError { .. }
        | ResponseBody::Slow { .. } => {}
        ResponseBody::Error { request, error } => {
            // The startup panel already says why a never-loaded instance failed.
            if instance.last_refreshed.is_none()
                && matches!(instance.status, InstanceStatus::Failed(_))
            {
                return false;
            }
            let target = Target {
                host: &instance.host,
                env: &instance.env,
                region: &instance.region,
                has_login: instance.login.is_some(),
            };
            if let RequestKey::DagDetails(dag_id) = request {
                instance.today.zone_settled(&dag_id);
                instance.details.entry(dag_id).or_default().error =
                    Some(details_banner(&error, &target));
                return false;
            }
            if let Some((dag_id, what, ask)) = panel_request(&request) {
                let target = Target {
                    host: &instance.host,
                    env: &instance.env,
                    region: &instance.region,
                    has_login: instance.login.is_some(),
                };
                let state = instance.details.entry(dag_id).or_default();
                if let Some(ask) = ask {
                    state.asked.remove(&ask);
                }
                state
                    .panel_errors
                    .insert(request.clone(), panel_banner(what, &error, &target));
                return false;
            }
            if let RequestKey::DagWarnings(_) = &request {
                return false;
            }
            if let RequestKey::Runs {
                dag_id,
                before: Some(_),
            } = &request
                && let Some(state) = instance.details.get_mut(dag_id)
            {
                state.older_pending = None;
            }
            if background {
                return false;
            }
            let whole = matches!(request, RequestKey::Check | RequestKey::RefreshDagList);
            instance.banner = Some(if whole {
                refresh_banner(&error, &target, instance.last_refreshed, tz)
            } else {
                partial_banner(&error, &target)
            });
            if whole {
                instance.stale = true;
            }
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::airflow::client::{ClientError, LoginError};
    use crate::airflow::types::{Dag, DagRun};
    use crate::config::Config;
    use crate::logic::startup::{CheckReport, CheckStep};
    use crate::model::{Access, GridCursor, InstanceStatus, Screen, WorkerCommand};
    use crate::services::instance::{Request, RequestKey, ResponseBody};
    use chrono::{TimeZone, Utc};
    use std::collections::HashMap;

    fn model() -> Model {
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a:1\n    username: u\n    password: p\n  - name: b\n    kind: mwaa\n    environment: env-b\n    region: eu-west-1\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, chrono_tz::Tz::UTC);
        m.now = Utc.with_ymd_and_hms(2026, 11, 28, 10, 42, 0).unwrap();
        m
    }

    fn dag(id: &str) -> Dag {
        serde_json::from_value(serde_json::json!({
            "dag_id": id, "is_paused": false, "fileloc": "/x.py", "file_token": "t",
        }))
        .unwrap()
    }

    fn run(dag_id: &str, id: &str, state: &str) -> DagRun {
        serde_json::from_value(serde_json::json!({
            "dag_id": dag_id, "dag_run_id": id, "run_type": "scheduled", "state": state,
            "logical_date": "2026-11-28T01:00:00Z",
        }))
        .unwrap()
    }

    fn send(m: &mut Model, instance: usize, body: ResponseBody) {
        apply(m, Response { instance, body });
    }

    fn report(ok: bool) -> CheckReport {
        CheckReport {
            first_dag: None,
            ok,
            failed_step: (!ok).then_some(CheckStep::Webserver),
            message: if ok { "Connected" } else { "a:1 not answering" }.into(),
            version: ok.then(|| "2.10.3".to_string()),
            version_warning: None,
            dag_count: ok.then_some(48),
            why: String::new(),
            transient: false,
        }
    }

    #[test]
    fn a_login_prompt_ends_the_splash() {
        let mut m = model();
        m.ui.splash = Some(m.now);
        let failed = CheckReport {
            failed_step: Some(CheckStep::Credentials),
            message: "AWS credentials expired. Press A to log in, or log in and press r".into(),
            ..report(false)
        };
        send(&mut m, 0, ResponseBody::Checked(failed));
        assert_eq!(m.ui.splash, None);
    }

    #[test]
    fn other_failed_checks_leave_the_splash() {
        let mut m = model();
        m.ui.splash = Some(m.now);
        send(&mut m, 0, ResponseBody::Checked(report(false)));
        assert_eq!(m.ui.splash, Some(m.now));
    }

    fn checked_with(first_dag: Option<&str>) -> ResponseBody {
        ResponseBody::Checked(CheckReport {
            first_dag: first_dag.map(String::from),
            ..report(true)
        })
    }

    fn role_checks(m: &Model) -> Vec<(usize, String)> {
        m.outbox
            .iter()
            .filter_map(|c| match c {
                WorkerCommand::Send {
                    instance,
                    request: Request::RoleCheck { dag_id },
                } => Some((*instance, dag_id.clone())),
                // A switch of instance clears the background queue, so a
                // queued check could be lost
                WorkerCommand::Background {
                    request: Request::RoleCheck { .. },
                    ..
                } => panic!("the role check goes in the foreground"),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_good_check_sends_one_role_check_in_the_foreground() {
        let mut m = model();
        send(&mut m, 0, checked_with(Some("a")));
        assert_eq!(role_checks(&m), vec![(0, "a".to_string())]);
    }

    #[test]
    fn no_role_check_when_read_only_view_only_or_no_dags() {
        for access in [Access::ReadOnlyConfig, Access::ViewOnlyRole] {
            let mut m = model();
            m.instances[0].access = access;
            send(&mut m, 0, checked_with(Some("a")));
            assert!(role_checks(&m).is_empty(), "{access:?}");
        }
        let mut m = model();
        send(&mut m, 0, checked_with(None));
        assert!(role_checks(&m).is_empty());
        send(&mut m, 0, ResponseBody::Checked(report(false)));
        assert!(role_checks(&m).is_empty());
    }

    #[test]
    fn a_reconnect_checks_again_only_while_writable() {
        let mut m = model();
        send(&mut m, 0, checked_with(Some("a")));
        send(&mut m, 0, checked_with(Some("a")));
        assert_eq!(role_checks(&m).len(), 2);
        m.outbox.clear();
        send(&mut m, 0, ResponseBody::RoleChecked { view_only: true });
        send(&mut m, 0, checked_with(Some("a")));
        assert!(role_checks(&m).is_empty());
    }

    #[test]
    fn view_only_sets_the_role_quietly() {
        let mut m = model();
        send(&mut m, 0, checked_with(Some("a")));
        send(&mut m, 0, ResponseBody::RoleChecked { view_only: true });
        assert_eq!(m.instances[0].access, Access::ViewOnlyRole);
        assert!(m.ui.toasts.is_empty(), "{:?}", m.ui.toasts);
        assert!(m.errors.entries().is_empty());
        assert_eq!(m.instances[0].banner, None);
        assert!(!m.instances[0].stale);
    }

    #[test]
    fn writable_answer_changes_nothing() {
        let mut m = model();
        send(&mut m, 0, ResponseBody::RoleChecked { view_only: false });
        assert_eq!(m.instances[0].access, Access::Writable);
        assert!(m.ui.toasts.is_empty());
    }

    #[test]
    fn a_late_answer_sets_its_own_instance() {
        let mut m = model();
        m.selected = 1;
        send(&mut m, 0, ResponseBody::RoleChecked { view_only: true });
        assert_eq!(m.instances[0].access, Access::ViewOnlyRole);
        assert_eq!(m.instances[1].access, Access::Writable);
    }

    fn dag_list(ids: &[&str]) -> ResponseBody {
        ResponseBody::DagList {
            dags: ids.iter().map(|i| dag(i)).collect(),
            import_errors: vec![],
        }
    }

    fn snapshot() -> Snapshot {
        Snapshot {
            dags: vec![dag("x"), dag("y")],
            recent: HashMap::from([("x".to_string(), vec![run("x", "r", "failed")])]),
            import_errors: vec![],
            at: Utc.with_ymd_and_hms(2026, 11, 28, 7, 0, 0).unwrap(),
        }
    }

    #[test]
    fn failed_runs_ask_for_their_error_and_failed_loads_raise_no_banner() {
        let mut m = model();
        send(&mut m, 0, dag_list(&["x"]));
        assert!(!m.outbox.iter().any(|c| matches!(
            c,
            crate::model::WorkerCommand::Background {
                request: Request::LoadFailedTask { .. },
                ..
            }
        )),);
        m.outbox.clear();
        send(
            &mut m,
            0,
            ResponseBody::RecentRuns(vec![run("x", "r", "failed")]),
        );
        assert!(matches!(
            m.outbox.as_slice(),
            [crate::model::WorkerCommand::Background {
                instance: 0,
                request: Request::LoadFailedTask { .. }
            }]
        ));
        send(
            &mut m,
            0,
            ResponseBody::Error {
                request: RequestKey::FailedTask {
                    dag_id: "x".into(),
                    run_id: "r".into(),
                },
                error: ClientError::Http {
                    status: 500,
                    body: "x".into(),
                },
            },
        );
        assert!(m.instances[0].banner.is_none());
        let line = &m.instances[0].failure_lines[&("x".to_string(), "r".to_string())];
        assert!(line.settled);
    }

    #[test]
    fn runs_count_as_loaded_once_recent_runs_or_a_snapshot_arrive() {
        let mut m = model();
        send(&mut m, 0, dag_list(&["x"]));
        assert!(!m.instances[0].runs_loaded);
        send(&mut m, 0, ResponseBody::RecentRuns(vec![]));
        assert!(m.instances[0].runs_loaded);
        apply_snapshot(&mut m, 1, snapshot());
        assert!(m.instances[1].runs_loaded);
    }

    #[test]
    fn startup_marks_cached_data_stale() {
        let mut m = model();
        apply_snapshot(&mut m, 0, snapshot());
        let i = &m.instances[0];
        assert_eq!(i.dags.len(), 2);
        assert_eq!(i.recent_runs["x"].len(), 1);
        assert!(i.stale && i.cached);
        assert_eq!(i.last_refreshed, Some(snapshot().at));
        assert!(!m.shows_startup(), "the cached list shows at once");
        assert!(m.instances[1].last_refreshed.is_none());
    }

    #[test]
    fn first_live_dag_list_replaces_cached_data() {
        let mut m = model();
        apply_snapshot(&mut m, 0, snapshot());
        send(&mut m, 0, dag_list(&["z"]));
        let i = &m.instances[0];
        assert!(!i.stale && !i.cached);
        assert_eq!(i.last_refreshed, Some(m.now));
        assert_eq!(i.dags.len(), 1);
    }

    #[test]
    fn the_first_live_list_asks_for_cached_failure_lines_before_the_prefetch() {
        let mut m = model();
        apply_snapshot(&mut m, 0, snapshot());
        send(&mut m, 0, dag_list(&["x", "y"]));
        let background: Vec<Request> = std::mem::take(&mut m.outbox)
            .into_iter()
            .filter_map(|c| match c {
                crate::model::WorkerCommand::Background { request, .. } => Some(request),
                _ => None,
            })
            .collect();
        let lines = background
            .iter()
            .position(|r| matches!(r, Request::LoadFailedTask { dag_id, .. } if dag_id == "x"));
        let prefetch = background.iter().position(|r| {
            matches!(
                r,
                Request::LoadToday { .. } | Request::LoadVariables | Request::LoadConnections
            )
        });
        assert!(lines.is_some() && prefetch.is_some(), "{background:?}");
        assert!(
            lines < prefetch,
            "the lines on screen go before the prefetch: {background:?}"
        );
    }

    #[test]
    fn failed_check_keeps_the_cached_list_with_the_failure_in_the_banner() {
        let mut m = model();
        apply_snapshot(&mut m, 0, snapshot());
        send(&mut m, 0, ResponseBody::Checked(report(false)));
        let i = &m.instances[0];
        assert_eq!(i.dags.len(), 2);
        assert!(i.stale && i.cached);
        assert_eq!(i.banner.as_deref(), Some("a:1 not answering"));
        assert!(!m.shows_startup());
    }

    #[test]
    fn failed_check_without_cache_leaves_the_banner_empty() {
        let mut m = model();
        send(&mut m, 0, ResponseBody::Checked(report(false)));
        assert_eq!(m.instances[0].banner, None);
    }

    #[test]
    fn dag_list_recovers_a_failed_status() {
        let mut m = model();
        m.instances[0].status = InstanceStatus::Failed("a:1 not answering".into());
        send(&mut m, 0, dag_list(&["x", "y"]));
        assert_eq!(
            m.instances[0].status,
            InstanceStatus::Ok {
                dag_count: 2,
                version: String::new()
            }
        );
    }

    #[test]
    fn dag_list_keeps_the_known_version() {
        let mut m = model();
        send(&mut m, 0, ResponseBody::Checked(report(true)));
        send(&mut m, 0, dag_list(&["x"]));
        assert_eq!(
            m.instances[0].status,
            InstanceStatus::Ok {
                dag_count: 1,
                version: "2.10.3".into()
            }
        );
    }

    #[test]
    fn recent_runs_alone_do_not_count_as_a_loaded_list() {
        let mut m = model();
        send(
            &mut m,
            0,
            ResponseBody::RecentRuns(vec![run("x", "r", "success")]),
        );
        send(&mut m, 0, ResponseBody::Failures24h(HashMap::new()));
        assert_eq!(m.instances[0].last_refreshed, None);
        m.instances[0].stale = true;
        send(&mut m, 0, ResponseBody::RecentRuns(vec![]));
        assert!(m.instances[0].stale, "only a DagList clears stale");
    }

    #[test]
    fn no_banner_for_a_never_loaded_failed_instance() {
        let mut m = model();
        m.instances[0].status = InstanceStatus::Failed("a:1 not answering".into());
        send(
            &mut m,
            0,
            ResponseBody::Error {
                request: RequestKey::RefreshDagList,
                error: ClientError::Network("x".into()),
            },
        );
        assert_eq!(m.instances[0].banner, None);
    }

    #[test]
    fn checked_ok_sets_status_and_leaves_refreshing_to_the_worker() {
        let mut m = model();
        send(&mut m, 0, ResponseBody::Checked(report(true)));
        assert_eq!(
            m.instances[0].status,
            InstanceStatus::Ok {
                dag_count: 48,
                version: "2.10.3".into()
            }
        );
        assert!(m.outbox.is_empty());
    }

    #[test]
    fn checked_failure_keeps_the_message_and_does_not_refresh() {
        let mut m = model();
        send(&mut m, 0, ResponseBody::Checked(report(false)));
        assert_eq!(
            m.instances[0].status,
            InstanceStatus::Failed("a:1 not answering".into())
        );
        assert!(m.outbox.is_empty());
    }

    #[test]
    fn checked_carries_the_version_warning() {
        let mut m = model();
        let mut r = report(true);
        r.version_warning =
            Some("Airflow 2.9.0 is older than 2.10. Some details may be missing.".into());
        send(&mut m, 1, ResponseBody::Checked(r));
        assert!(
            m.instances[1]
                .version_warning
                .as_deref()
                .unwrap()
                .contains("2.9.0")
        );
        send(&mut m, 1, ResponseBody::Checked(report(true)));
        assert_eq!(m.instances[1].version_warning, None);
    }

    #[test]
    fn the_cursor_follows_its_dag_across_refreshes() {
        let mut m = model();
        send(&mut m, 0, dag_list(&["b", "c", "d"]));
        m.ui.selected_dag = Some("c".into());
        m.sync_list_selection();
        assert_eq!(m.nav.list().0, 1);
        // A new DAG sorts in before it
        send(&mut m, 0, dag_list(&["a", "b", "c", "d"]));
        assert_eq!(m.nav.list().0, 2);
        assert_eq!(m.ui.selected_dag.as_deref(), Some("c"));
        // Its DAG disappears: the cursor keeps its place
        send(&mut m, 0, dag_list(&["a", "b", "d"]));
        assert_eq!(m.nav.list().0, 2);
        assert_eq!(m.ui.selected_dag.as_deref(), Some("d"));
        send(&mut m, 0, dag_list(&["a"]));
        assert_eq!(m.nav.list().0, 0);
        assert_eq!(m.ui.selected_dag.as_deref(), Some("a"));
    }

    #[test]
    fn new_failures_move_a_dag_between_groups_without_losing_the_cursor() {
        let mut m = model();
        send(&mut m, 0, dag_list(&["a", "b", "c"]));
        m.ui.selected_dag = Some("c".into());
        m.sync_list_selection();
        send(
            &mut m,
            0,
            ResponseBody::RecentRuns(vec![run("c", "r1", "failed")]),
        );
        assert_eq!(m.nav.list().0, 0);
        assert_eq!(m.ui.selected_dag.as_deref(), Some("c"));
    }

    #[test]
    fn a_cursor_the_user_has_not_moved_stays_on_the_first_row() {
        let mut m = model();
        send(&mut m, 0, dag_list(&["a", "b", "c"]));
        send(
            &mut m,
            0,
            ResponseBody::RecentRuns(vec![run("c", "r1", "failed")]),
        );
        assert_eq!(m.nav.list().0, 0);
        assert_eq!(m.selected_dag_id().as_deref(), Some("c"));
        // Once opened (anchored) it follows its DAG
        crate::handlers::keyboard::handle_key(
            &mut m,
            crossterm::event::KeyEvent::new(
                crossterm::event::KeyCode::Enter,
                crossterm::event::KeyModifiers::NONE,
            ),
        );
        send(
            &mut m,
            0,
            ResponseBody::RecentRuns(vec![run("a", "r1", "failed")]),
        );
        assert_eq!(m.selected_dag_id().as_deref(), Some("c"));
        assert_eq!(m.nav.list().0, 1);
    }

    #[test]
    fn dag_list_fills_the_instance_and_clears_stale() {
        let mut m = model();
        m.instances[0].stale = true;
        m.instances[0].banner = Some("old".into());
        send(&mut m, 0, dag_list(&["x", "y"]));
        let i = &m.instances[0];
        assert_eq!(i.dags.len(), 2);
        assert!(!i.stale);
        assert_eq!(i.banner, None);
        assert_eq!(i.last_refreshed, Some(m.now));
    }

    #[test]
    fn recent_runs_merge_by_run_id() {
        let mut m = model();
        send(&mut m, 0, dag_list(&["x"]));
        let ended = |id: &str, state: &str, end: &str| -> DagRun {
            serde_json::from_value(serde_json::json!({
                "dag_id": "x", "dag_run_id": id, "run_type": "scheduled", "state": state,
                "logical_date": "2026-11-28T01:00:00Z", "start_date": end, "end_date": end,
            }))
            .unwrap()
        };
        send(
            &mut m,
            0,
            ResponseBody::RecentRuns(vec![ended("r1", "running", "2026-11-28T03:00:00Z")]),
        );
        assert_eq!(m.instances[0].failing_count(), 0);
        send(
            &mut m,
            0,
            ResponseBody::RecentRuns(vec![
                ended("r1", "failed", "2026-11-28T03:00:00Z"),
                ended("r2", "success", "2026-11-28T02:00:00Z"),
            ]),
        );
        assert_eq!(m.instances[0].recent_runs["x"].len(), 2);
        assert_eq!(
            m.instances[0].failing_count(),
            1,
            "r1 was replaced, not kept as running"
        );
    }

    #[test]
    fn failures_24h_are_stored() {
        let mut m = model();
        send(
            &mut m,
            0,
            ResponseBody::Failures24h(HashMap::from([("x".to_string(), 3)])),
        );
        assert_eq!(m.instances[0].failures_24h["x"], 3);
    }

    #[test]
    fn stale_banner_shows_after_error() {
        let mut m = model();
        send(&mut m, 0, dag_list(&["x"]));
        m.now += chrono::Duration::seconds(30);
        send(
            &mut m,
            0,
            ResponseBody::Error {
                request: RequestKey::RefreshDagList,
                error: ClientError::Network("boom".into()),
            },
        );
        let i = &m.instances[0];
        assert!(i.stale);
        assert_eq!(i.dags.len(), 1, "data is kept");
        assert_eq!(
            i.banner.as_deref(),
            Some("Couldn't refresh: can't reach Airflow. The data is from 10:42.")
        );
    }

    #[test]
    fn login_errors_use_the_check_wording() {
        let mut m = model();
        send(
            &mut m,
            1,
            ResponseBody::Error {
                request: RequestKey::RefreshDagList,
                error: ClientError::Login(LoginError::AccessDenied),
            },
        );
        assert_eq!(
            m.instances[1].banner.as_deref(),
            Some("Your AWS identity can't open this MWAA environment")
        );
    }

    #[test]
    fn partial_errors_set_the_banner_but_not_stale() {
        let mut m = model();
        send(&mut m, 0, dag_list(&["x"]));
        for key in [
            RequestKey::ImportErrors,
            RequestKey::DagRuns,
            RequestKey::Failures24h,
        ] {
            m.instances[0].banner = None;
            send(
                &mut m,
                0,
                ResponseBody::Error {
                    request: key,
                    error: ClientError::Forbidden,
                },
            );
            assert_eq!(
                m.instances[0].banner.as_deref(),
                Some("Some details didn't refresh: Airflow refused access.")
            );
            assert!(!m.instances[0].stale);
        }
    }

    #[test]
    fn a_response_for_an_unknown_instance_is_ignored() {
        let mut m = model();
        send(&mut m, 9, dag_list(&["x"]));
    }

    #[test]
    fn dag_list_drops_runs_of_removed_dags() {
        let mut m = model();
        send(&mut m, 0, dag_list(&["x", "y"]));
        send(
            &mut m,
            0,
            ResponseBody::RecentRuns(vec![run("x", "r", "success"), run("y", "r", "success")]),
        );
        send(&mut m, 0, dag_list(&["x"]));
        assert!(m.instances[0].recent_runs.contains_key("x"));
        assert!(!m.instances[0].recent_runs.contains_key("y"));
    }

    fn dated_run(id: &str, logical: &str, state: &str) -> DagRun {
        serde_json::from_value(serde_json::json!({
            "dag_id": "d", "dag_run_id": id, "run_type": "scheduled", "state": state,
            "logical_date": logical,
        }))
        .unwrap()
    }

    fn day_run(day: u32, state: &str) -> DagRun {
        dated_run(
            &format!("r{day}"),
            &format!("2026-11-{day:02}T06:00:00Z"),
            state,
        )
    }

    fn details_body() -> ResponseBody {
        ResponseBody::DagDetails {
            details: Box::new(
                serde_json::from_value(serde_json::json!({
                    "dag_id": "d", "is_paused": false, "fileloc": "/d.py", "file_token": "t",
                }))
                .unwrap(),
            ),
            tasks: ["load", "extract"]
                .map(|id| {
                    serde_json::from_value(serde_json::json!({
                        "task_id": id,
                        "downstream_task_ids": if id == "extract" { vec!["load"] } else { vec![] },
                    }))
                    .unwrap()
                })
                .to_vec(),
        }
    }

    fn runs_body(runs: Vec<DagRun>) -> ResponseBody {
        ResponseBody::Runs {
            dag_id: "d".into(),
            runs,
            made_last: Vec::new(),
        }
    }

    /// Details open on `d` in instance 0, three runs fit, outbox emptied.
    fn open_details() -> Model {
        let mut m = model();
        m.ui.width = 22 + 6 * 3;
        m.open_details("d".into());
        m.outbox.clear();
        m
    }

    fn sent(m: &Model) -> Vec<crate::services::instance::Request> {
        m.outbox
            .iter()
            .filter_map(|c| match c {
                crate::model::WorkerCommand::Send { request, .. } => Some(request.clone()),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn details_arrive_with_tasks_in_dependency_order() {
        let mut m = open_details();
        send(&mut m, 0, details_body());
        let d = m.details("d").unwrap();
        assert_eq!(d.order, ["extract", "load"]);
        assert!(d.details.is_some() && d.error.is_none());
        assert_eq!(m.instances[0].banner, None);
    }

    #[test]
    fn runs_merge_by_run_id_newest_first() {
        let mut m = open_details();
        send(
            &mut m,
            0,
            runs_body(vec![day_run(26, "success"), day_run(27, "running")]),
        );
        send(
            &mut m,
            0,
            runs_body(vec![day_run(28, "success"), day_run(27, "failed")]),
        );
        let runs = &m.details("d").unwrap().runs;
        let ids: Vec<_> = runs.iter().map(|r| r.dag_run_id.as_str()).collect();
        assert_eq!(ids, ["r28", "r27", "r26"]);
        assert_eq!(runs[1].state, crate::airflow::types::RunState::Failed);
    }

    #[test]
    fn runs_arriving_request_task_instances_for_the_visible_runs_only() {
        let mut m = open_details();
        let runs = (20..=27).map(|d| day_run(d, "success")).collect();
        send(&mut m, 0, runs_body(runs));
        let requests = sent(&m);
        assert_eq!(requests.len(), 1, "{requests:?}");
        let crate::services::instance::Request::LoadGridTis { dag_id, run_ids } = &requests[0]
        else {
            panic!("{requests:?}")
        };
        assert_eq!(dag_id, "d");
        assert_eq!(run_ids, &["r27", "r26", "r25"]);
    }

    #[test]
    fn a_new_run_does_not_move_the_cursor_off_its_run() {
        let mut m = open_details();
        send(
            &mut m,
            0,
            runs_body((24..=27).map(|d| day_run(d, "success")).collect()),
        );
        *m.nav.base_mut() = Screen::DagDetails {
            dag_id: "d".into(),
            cursor: GridCursor::Cell { task: 1, run: 2 },
            scroll: 1,
        };
        send(&mut m, 0, runs_body(vec![day_run(28, "success")]));
        assert_eq!(
            *m.nav.base(),
            Screen::DagDetails {
                dag_id: "d".into(),
                cursor: GridCursor::Cell { task: 1, run: 3 },
                scroll: 2,
            }
        );
    }

    #[test]
    fn following_the_newest_run_stays_on_the_newest() {
        let mut m = open_details();
        send(&mut m, 0, runs_body(vec![day_run(26, "success")]));
        send(&mut m, 0, runs_body(vec![day_run(27, "success")]));
        assert_eq!(
            *m.nav.base(),
            Screen::DagDetails {
                dag_id: "d".into(),
                cursor: GridCursor::None,
                scroll: 0,
            }
        );
    }

    #[test]
    fn task_instances_replace_per_run() {
        let mut m = open_details();
        let ti = |run: &str, task: &str, state: &str| -> crate::airflow::types::TaskInstance {
            serde_json::from_value(serde_json::json!({
                "dag_id": "d", "dag_run_id": run, "task_id": task, "map_index": -1,
                "state": state, "try_number": 1,
            }))
            .unwrap()
        };
        let body = |tis| ResponseBody::GridTis {
            dag_id: "d".into(),
            tis,
        };
        send(
            &mut m,
            0,
            body(vec![ti("r1", "a", "running"), ti("r2", "a", "success")]),
        );
        send(
            &mut m,
            0,
            body(vec![ti("r1", "a", "success"), ti("r1", "b", "failed")]),
        );
        let d = m.details("d").unwrap();
        assert_eq!(d.tis["r1"].len(), 2);
        assert_eq!(d.tis["r2"].len(), 1);
        assert_eq!(
            d.task_tis("r1", "a")[0].state,
            crate::airflow::types::TiState::Success
        );
    }

    #[test]
    fn a_failed_details_load_is_one_plain_line_and_not_the_banner() {
        let mut m = open_details();
        send(
            &mut m,
            0,
            ResponseBody::Error {
                request: RequestKey::DagDetails("d".into()),
                error: ClientError::NotFound,
            },
        );
        assert_eq!(
            m.details("d").unwrap().error.as_deref(),
            Some("Couldn't load this DAG: Airflow doesn't have that page.")
        );
        assert_eq!(m.instances[0].banner, None);
        send(&mut m, 0, details_body());
        assert_eq!(m.details("d").unwrap().error, None);
    }

    #[test]
    fn failed_run_or_task_instance_loads_use_the_partial_banner() {
        let mut m = open_details();
        send(
            &mut m,
            0,
            ResponseBody::Error {
                request: RequestKey::Runs {
                    dag_id: "d".into(),
                    before: None,
                },
                error: ClientError::Forbidden,
            },
        );
        assert_eq!(
            m.instances[0].banner.as_deref(),
            Some("Some details didn't refresh: Airflow refused access.")
        );
    }

    #[test]
    fn a_dag_list_refresh_reloads_the_open_dag_and_its_runs() {
        let mut m = open_details();
        send(&mut m, 0, dag_list(&["d"]));
        let requests = sent(&m);
        let ids: Vec<(&str, &str)> = requests
            .iter()
            .map(|r| match r {
                Request::LoadRuns { dag_id, .. } => ("runs", dag_id.as_str()),
                Request::LoadDagDetails { dag_id } => ("details", dag_id.as_str()),
                Request::LoadDagWarnings { dag_id } => ("warnings", dag_id.as_str()),
                other => panic!("{other:?}"),
            })
            .collect();
        for want in ["runs", "details", "warnings"] {
            assert!(ids.contains(&(want, "d")), "{requests:?}");
        }
        assert_eq!(ids.len(), 3, "{requests:?}");
        // Not on the details screen: nothing extra
        m.outbox.clear();
        m.nav.pop();
        send(&mut m, 0, dag_list(&["d"]));
        assert!(sent(&m).is_empty());
    }

    #[test]
    fn runs_for_a_dag_the_user_left_do_not_move_the_open_dags_cursor() {
        let mut m = open_details();
        send(
            &mut m,
            0,
            runs_body((24..=27).map(|d| day_run(d, "success")).collect()),
        );
        let at = Screen::DagDetails {
            dag_id: "d".into(),
            cursor: GridCursor::Cell { task: 0, run: 2 },
            scroll: 1,
        };
        *m.nav.base_mut() = at.clone();
        m.outbox.clear();
        let other = |id: &str| -> DagRun {
            serde_json::from_value(serde_json::json!({
                "dag_id": "other", "dag_run_id": id, "run_type": "scheduled",
                "state": "success", "logical_date": "2026-11-29T06:00:00Z",
            }))
            .unwrap()
        };
        send(
            &mut m,
            0,
            ResponseBody::Runs {
                dag_id: "other".into(),
                runs: vec![other("x1"), other("x2")],
                made_last: Vec::new(),
            },
        );
        send(
            &mut m,
            0,
            ResponseBody::GridTis {
                dag_id: "other".into(),
                tis: vec![],
            },
        );
        assert_eq!(*m.nav.base(), at);
        assert!(sent(&m).is_empty());
    }

    #[test]
    fn a_refresh_of_another_instance_does_not_reload_the_open_details() {
        let mut m = open_details();
        send(&mut m, 1, dag_list(&["d"]));
        assert!(sent(&m).is_empty());
    }

    #[test]
    fn a_failed_background_load_leaves_the_banner_alone() {
        let mut m = model();
        m.instances[0].last_refreshed = Some(m.now);
        let failed = |request| ResponseBody::BackgroundError {
            request,
            error: ClientError::Network("down".into()),
        };
        for request in [
            RequestKey::Runs {
                dag_id: "a".into(),
                before: None,
            },
            Request::LoadToday {
                from: m.now,
                to: None,
                band_dag_ids: vec![],
                other_dag_ids: vec!["a".into()],
                since: None,
            }
            .key(),
        ] {
            apply(
                &mut m,
                Response {
                    instance: 0,
                    body: failed(request.clone()),
                },
            );
            assert_eq!(m.instances[0].banner, None, "{request:?}");
        }
        m.instances[0].stale = true;
        m.instances[0].banner = Some("Couldn't refresh. The data is from 10:42".into());
        apply(
            &mut m,
            Response {
                instance: 0,
                body: failed(RequestKey::Runs {
                    dag_id: "a".into(),
                    before: None,
                }),
            },
        );
        assert_eq!(
            m.instances[0].banner.as_deref(),
            Some("Couldn't refresh. The data is from 10:42")
        );
    }

    #[test]
    fn a_failed_background_load_still_reaches_its_screen() {
        let mut m = model();
        m.instances[0].last_refreshed = Some(m.now);
        apply(
            &mut m,
            Response {
                instance: 0,
                body: ResponseBody::BackgroundError {
                    request: RequestKey::Variables,
                    error: ClientError::Forbidden,
                },
            },
        );
        assert_eq!(m.varconn.variables, crate::model::Loaded::Forbidden);
        apply(
            &mut m,
            Response {
                instance: 0,
                body: ResponseBody::Error {
                    request: RequestKey::Runs {
                        dag_id: "a".into(),
                        before: None,
                    },
                    error: ClientError::Network("down".into()),
                },
            },
        );
        assert!(
            m.instances[0].banner.is_some(),
            "a foreground load still says so"
        );
    }
}
