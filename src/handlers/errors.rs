//! Records every failed request and decides whether it earns a toast, and
//! toasts a request that is slow to answer.

use crate::airflow::client::ClientError;
use crate::logic::errors::{What, debug_line, describe, reason, transient};
use crate::logic::startup::CheckReport;
use crate::model::errors::TOAST_AGAIN_AFTER;
use crate::model::{Model, Screen, Toast};
use crate::services::instance::RequestKey;

/// Records a failed request and raises a toast when it earns one. A failed
/// DAG list must begin its refresh's streaks before this is called.
pub fn note_failure(
    model: &mut Model,
    instance: usize,
    request: &RequestKey,
    error: &ClientError,
    background: bool,
) {
    let what = describe(request);
    let why = reason(error);
    let name = model
        .instances
        .get(instance)
        .map(|i| i.name.clone())
        .unwrap_or_default();
    crate::debug_log(&debug_line(&name, &what.text, error));
    let now = model.now;
    let text = what.text.clone();
    let dialog_load = matches!(request, RequestKey::Connection(id)
        if crate::handlers::connection_edit::is_loading(model, instance, id));
    let streak = match request {
        RequestKey::RefreshDagList
        | RequestKey::ImportErrors
        | RequestKey::DagRuns
        | RequestKey::Failures24h => model
            .instances
            .get_mut(instance)
            .map_or(0, |i| i.refresh_streaks.failed(request)),
        RequestKey::Runs {
            dag_id,
            before: None,
        } if !background => model.instances.get_mut(instance).map_or(0, |i| {
            let state = i.details.entry(dag_id.clone()).or_default();
            state.newest_runs_failures += 1;
            state.newest_runs_failures
        }),
        _ => 0,
    };
    let entry = model
        .errors
        .record(now, instance, what, why.clone(), transient(error));
    let recently =
        |t: Option<chrono::DateTime<chrono::Utc>>| t.is_some_and(|t| now - t < TOAST_AGAIN_AFTER);
    match request {
        // The startup panel, the details line, the error box and these
        // handlers already say it.
        RequestKey::Check
        | RequestKey::DagDetails(_)
        | RequestKey::WebLogin
        | RequestKey::Run { .. }
        | RequestKey::Variable(_)
        | RequestKey::TaskError(..) => return,
        RequestKey::Connection(_) if dialog_load => return,
        // A refresh step, and the newest runs the details screen asks for on
        // each refresh, toast once per streak, on the second failure in a
        // row. The banner already shows the first.
        RequestKey::RefreshDagList => {
            let live = model
                .instances
                .get(instance)
                .is_some_and(|i| i.last_refreshed.is_some() && !i.cached);
            if !live || streak != 2 || recently(entry.toasted_at) {
                return;
            }
        }
        RequestKey::ImportErrors | RequestKey::DagRuns | RequestKey::Failures24h => {
            if streak != 2 || recently(entry.toasted_at) {
                return;
            }
        }
        RequestKey::Runs { before: None, .. } if !background => {
            if streak != 2 || recently(entry.toasted_at) {
                return;
            }
        }
        _ if background => {
            if recently(model.errors.last_background_toast) {
                return;
            }
            model.errors.last_background_toast = Some(now);
            model.ui.toasts.push(Toast::info(
                "Some background loads failed. Press ! to see them.",
            ));
            return;
        }
        _ => {
            if recently(entry.toasted_at) {
                return;
            }
        }
    }
    entry.toasted_at = Some(now);
    let place = if instance == model.selected {
        String::new()
    } else {
        format!(" on {name}")
    };
    model
        .ui
        .toasts
        .push(Toast::error(format!("Couldn't load {text}{place}: {why}.")));
}

/// Records a failed write and always toasts `text`. A write is something the
/// user just asked for, so the 5-minute rule for repeated toasts does not apply.
pub fn note_write_failure(
    model: &mut Model,
    instance: usize,
    request: &RequestKey,
    error: &ClientError,
    text: String,
) {
    note_named_write_failure(model, instance, describe(request), error, text);
}

/// `note_write_failure` for a write named by `what`.
pub fn note_named_write_failure(
    model: &mut Model,
    instance: usize,
    what: What,
    error: &ClientError,
    text: String,
) {
    record_named_write_failure(model, instance, what, error);
    model.ui.toasts.push(Toast::error(text));
}

/// Puts a failed write on the errors page, with its short phrase only.
pub fn record_write_failure(
    model: &mut Model,
    instance: usize,
    request: &RequestKey,
    error: &ClientError,
) {
    record_named_write_failure(model, instance, describe(request), error);
}

fn record_named_write_failure(model: &mut Model, instance: usize, what: What, error: &ClientError) {
    let why = reason(error);
    let name = model
        .instances
        .get(instance)
        .map_or("", |i| i.name.as_str());
    crate::debug_log(&debug_line(name, &what.text, error));
    let now = model.now;
    model
        .errors
        .record(now, instance, what, why, transient(error))
        .toasted_at = Some(now);
}

/// Records a failed instance check. The startup panel and the banner already
/// say it, so it never toasts.
pub fn note_check_failure(model: &mut Model, instance: usize, report: &CheckReport) {
    if report.ok {
        return;
    }
    let what = describe(&RequestKey::Check);
    let name = model
        .instances
        .get(instance)
        .map_or("", |i| i.name.as_str());
    crate::debug_log(&format!("failed: {name}: {}: {}", what.text, report.why));
    let now = model.now;
    model
        .errors
        .record(now, instance, what, report.why.clone(), report.transient);
}

/// Toasts a request still waiting on Airflow, unless the same instance and
/// request toasted in the last `TOAST_AGAIN_AFTER`. A slow request is not an
/// error and is not recorded. Schedule asks for the details of every cron DAG,
/// so a slow `DagDetails` toasts only while that DAG's view is open.
pub fn note_slow(model: &mut Model, instance: usize, request: &RequestKey) {
    // The error box already says it is loading
    if let RequestKey::TaskError(..) = request {
        return;
    }
    if let RequestKey::DagDetails(dag_id) = request {
        let open = instance == model.selected
            && matches!(model.nav.base(), Screen::DagDetails { dag_id: d, .. } if d == dag_id);
        if !open {
            return;
        }
    }
    let now = model.now;
    let key = (instance, describe(request).text);
    let toasts = &mut model.errors.slow_toasts;
    toasts.retain(|_, at| now - *at < TOAST_AGAIN_AFTER);
    if toasts.contains_key(&key) {
        return;
    }
    let text = key.1.clone();
    toasts.insert(key, now);
    let place = match model.instances.get(instance) {
        Some(i) if instance != model.selected => format!(" on {}", i.name),
        _ => String::new(),
    };
    model.ui.toasts.push(Toast::info(format!(
        "Still waiting on Airflow for {text}{place}…"
    )));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::airflow::client::ClientError;
    use crate::config::Config;
    use crate::handlers::responses::apply;
    use crate::model::{Model, ToastKind};
    use crate::services::instance::{RequestKey, Response, ResponseBody};
    use chrono::{DateTime, Duration, Utc};

    const YAML: &str = "instances:\n  - name: a\n    kind: airflow\n    url: http://a:1\n    username: u\n    password: p\n  - name: b\n    kind: airflow\n    url: http://b:1\n    username: u\n    password: p\n";

    fn model() -> Model {
        let mut m = Model::from_config(
            &Config::from_yaml(YAML, &|_| None).unwrap(),
            chrono_tz::Tz::UTC,
        );
        m.now = DateTime::parse_from_rfc3339("2026-11-30T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        m
    }

    fn fail(m: &mut Model, instance: usize, request: RequestKey, background: bool) {
        let error = ClientError::Timeout;
        let body = if background {
            ResponseBody::BackgroundError { request, error }
        } else {
            ResponseBody::Error { request, error }
        };
        apply(m, Response { instance, body });
    }

    fn send(m: &mut Model, instance: usize, body: ResponseBody) {
        apply(m, Response { instance, body });
    }

    fn loaded(m: &mut Model, instance: usize) {
        apply(
            m,
            Response {
                instance,
                body: ResponseBody::DagList {
                    dags: vec![],
                    import_errors: vec![],
                },
            },
        );
    }

    fn event_log() -> RequestKey {
        RequestKey::EventLog("d".into())
    }

    #[test]
    fn a_write_failure_toasts_every_time() {
        let mut m = model();
        let key = RequestKey::SetPaused {
            dag_id: "d".into(),
            paused: true,
        };
        for _ in 0..2 {
            note_write_failure(&mut m, 0, &key, &ClientError::Forbidden, "No.".to_string());
        }
        assert_eq!(m.ui.toasts.len(), 2);
        assert!(
            m.ui.toasts
                .iter()
                .all(|t| t.message == "No." && t.kind == ToastKind::Error)
        );
        assert_eq!(m.errors.entries().len(), 1);
        assert_eq!(m.errors.entries()[0].count, 2);
    }

    #[test]
    fn a_failed_event_log_toasts_what_and_why() {
        let mut m = model();
        fail(&mut m, 0, event_log(), false);
        assert_eq!(m.ui.toasts.len(), 1);
        assert_eq!(
            m.ui.toasts[0].message,
            "Couldn't load the event log of d: timed out after 30 s."
        );
        assert_eq!(m.ui.toasts[0].kind, ToastKind::Error);
        assert_eq!(m.errors.entries().len(), 1);
    }

    #[test]
    fn the_same_error_again_within_five_minutes_only_counts() {
        let mut m = model();
        fail(&mut m, 0, event_log(), false);
        m.now += Duration::minutes(4);
        fail(&mut m, 0, event_log(), false);
        assert_eq!(m.errors.entries()[0].count, 2);
        assert_eq!(m.ui.toasts.len(), 1);
        m.now += TOAST_AGAIN_AFTER;
        fail(&mut m, 0, event_log(), false);
        assert_eq!(m.errors.entries()[0].count, 3);
        assert_eq!(m.ui.toasts.len(), 2);
    }

    #[test]
    fn background_failures_toast_once_every_five_minutes() {
        let mut m = model();
        fail(&mut m, 0, event_log(), true);
        fail(&mut m, 0, RequestKey::Variables, true);
        assert_eq!(m.ui.toasts.len(), 1);
        assert_eq!(
            m.ui.toasts[0].message,
            "Some background loads failed. Press ! to see them."
        );
        assert_eq!(m.ui.toasts[0].kind, ToastKind::Info);
        assert_eq!(m.errors.entries().len(), 2);
        m.now += TOAST_AGAIN_AFTER;
        fail(&mut m, 0, event_log(), true);
        assert_eq!(m.ui.toasts.len(), 2);
    }

    #[test]
    fn a_failed_refresh_toasts_once_on_its_second_failure_in_a_row() {
        let mut m = model();
        loaded(&mut m, 0);
        fail(&mut m, 0, RequestKey::RefreshDagList, false);
        assert!(m.ui.toasts.is_empty(), "one failure may heal by itself");
        fail(&mut m, 0, RequestKey::RefreshDagList, false);
        assert_eq!(m.ui.toasts.len(), 1);
        assert_eq!(
            m.ui.toasts[0].message,
            "Couldn't load the DAG list: timed out after 30 s."
        );
        m.now += TOAST_AGAIN_AFTER;
        fail(&mut m, 0, RequestKey::RefreshDagList, false);
        assert_eq!(m.ui.toasts.len(), 1);
        assert_eq!(m.errors.entries()[0].count, 3);
    }

    #[test]
    fn a_failed_refresh_on_another_instance_names_it() {
        let mut m = model();
        loaded(&mut m, 1);
        fail(&mut m, 1, RequestKey::RefreshDagList, false);
        fail(&mut m, 1, RequestKey::RefreshDagList, false);
        assert_eq!(m.ui.toasts.len(), 1);
        assert_eq!(
            m.ui.toasts[0].message,
            "Couldn't load the DAG list on b: timed out after 30 s."
        );
    }

    #[test]
    fn a_refresh_that_heals_each_time_never_toasts() {
        let mut m = model();
        for _ in 0..10 {
            loaded(&mut m, 0);
            m.now += Duration::seconds(15);
            fail(&mut m, 0, RequestKey::RefreshDagList, false);
            m.now += Duration::seconds(15);
        }
        assert!(m.ui.toasts.is_empty());
        assert_eq!(m.errors.entries()[0].count, 10);
    }

    #[test]
    fn a_refresh_failing_twice_in_a_row_again_soon_toasts_once_in_five_minutes() {
        let mut m = model();
        let twice = |m: &mut Model| {
            loaded(m, 0);
            fail(m, 0, RequestKey::RefreshDagList, false);
            fail(m, 0, RequestKey::RefreshDagList, false);
        };
        twice(&mut m);
        assert_eq!(m.ui.toasts.len(), 1);
        m.now += Duration::seconds(30);
        twice(&mut m);
        assert_eq!(m.ui.toasts.len(), 1);
        m.now += TOAST_AGAIN_AFTER;
        twice(&mut m);
        assert_eq!(m.ui.toasts.len(), 2, "five minutes after the last toast");
    }

    const PARTS: [RequestKey; 3] = [
        RequestKey::ImportErrors,
        RequestKey::DagRuns,
        RequestKey::Failures24h,
    ];

    #[test]
    fn a_refresh_part_that_fails_once_and_heals_does_not_toast() {
        for part in PARTS {
            let mut m = model();
            loaded(&mut m, 0);
            fail(&mut m, 0, part.clone(), false);
            m.now += Duration::seconds(15);
            loaded(&mut m, 0);
            m.now += Duration::seconds(15);
            loaded(&mut m, 0);
            assert!(m.ui.toasts.is_empty(), "{part:?}");
            assert_eq!(m.errors.entries()[0].count, 1, "{part:?}");
        }
    }

    #[test]
    fn a_refresh_part_failing_on_every_refresh_toasts_once_on_the_second() {
        for part in PARTS {
            let mut m = model();
            loaded(&mut m, 0);
            fail(&mut m, 0, part.clone(), false);
            assert!(m.ui.toasts.is_empty(), "{part:?}");
            for _ in 1..60 {
                m.now += Duration::seconds(15);
                loaded(&mut m, 0);
                fail(&mut m, 0, part.clone(), false);
            }
            assert_eq!(m.ui.toasts.len(), 1, "{part:?}");
            assert_eq!(m.errors.entries()[0].count, 60, "{part:?}");
            m.now += TOAST_AGAIN_AFTER;
            loaded(&mut m, 0);
            for _ in 0..2 {
                loaded(&mut m, 0);
                fail(&mut m, 0, part.clone(), false);
            }
            assert_eq!(m.ui.toasts.len(), 2, "twice in a row after it healed");
        }
    }

    #[test]
    fn a_part_that_did_not_run_after_a_failed_dag_list_keeps_its_streak() {
        let mut m = model();
        loaded(&mut m, 0);
        fail(&mut m, 0, RequestKey::ImportErrors, false);
        fail(&mut m, 0, RequestKey::RefreshDagList, false);
        loaded(&mut m, 0);
        fail(&mut m, 0, RequestKey::ImportErrors, false);
        assert_eq!(m.ui.toasts.len(), 1);
        assert_eq!(
            m.ui.toasts[0].message,
            "Couldn't load the import errors: timed out after 30 s."
        );
    }

    fn newest_runs(dag_id: &str) -> RequestKey {
        RequestKey::Runs {
            dag_id: dag_id.into(),
            before: None,
        }
    }

    fn runs_arrive(m: &mut Model, dag_id: &str) {
        send(
            m,
            0,
            ResponseBody::Runs {
                dag_id: dag_id.into(),
                runs: vec![],
                made_last: vec![],
            },
        );
    }

    #[test]
    fn the_newest_runs_failing_once_and_healing_do_not_toast() {
        let mut m = model();
        for _ in 0..3 {
            fail(&mut m, 0, newest_runs("d"), false);
            runs_arrive(&mut m, "d");
        }
        assert!(m.ui.toasts.is_empty());
        assert_eq!(m.errors.entries()[0].count, 3);
    }

    #[test]
    fn the_newest_runs_failing_twice_in_a_row_toast_once() {
        let mut m = model();
        fail(&mut m, 0, newest_runs("d"), false);
        assert!(m.ui.toasts.is_empty(), "one failure may heal by itself");
        fail(&mut m, 0, newest_runs("d"), false);
        assert_eq!(m.ui.toasts.len(), 1);
        assert_eq!(
            m.ui.toasts[0].message,
            "Couldn't load the runs of d: timed out after 30 s."
        );
        for _ in 0..10 {
            m.now += Duration::seconds(15);
            fail(&mut m, 0, newest_runs("d"), false);
        }
        assert_eq!(m.ui.toasts.len(), 1);
    }

    #[test]
    fn each_dags_newest_runs_keep_their_own_streak() {
        let mut m = model();
        fail(&mut m, 0, newest_runs("a"), false);
        fail(&mut m, 0, newest_runs("b"), false);
        assert!(m.ui.toasts.is_empty());
    }

    #[test]
    fn an_older_page_of_runs_arriving_keeps_the_newest_runs_streak() {
        let mut m = model();
        fail(&mut m, 0, newest_runs("d"), false);
        m.instances[0]
            .details
            .entry("d".into())
            .or_default()
            .older_pending = Some(m.now);
        runs_arrive(&mut m, "d");
        fail(&mut m, 0, newest_runs("d"), false);
        assert_eq!(m.ui.toasts.len(), 1);
    }

    #[test]
    fn a_background_failure_does_not_count_toward_the_newest_runs_streak() {
        let mut m = model();
        fail(&mut m, 0, newest_runs("d"), true);
        fail(&mut m, 0, newest_runs("d"), false);
        assert!(
            m.ui.toasts
                .iter()
                .all(|t| !t.message.starts_with("Couldn't load the runs")),
            "{:?}",
            m.ui.toasts.iter().map(|t| &t.message).collect::<Vec<_>>()
        );
    }

    #[test]
    fn a_dag_list_that_arrives_again_stops_counting_its_failure() {
        let mut m = model();
        loaded(&mut m, 0);
        fail(&mut m, 0, RequestKey::RefreshDagList, false);
        assert_eq!(m.errors.unseen(), 1);
        loaded(&mut m, 0);
        assert_eq!(m.errors.unseen(), 0);
        assert_eq!(m.errors.entries().len(), 1);
    }

    #[test]
    fn a_refresh_part_that_runs_again_without_failing_stops_counting() {
        for part in PARTS {
            let mut m = model();
            loaded(&mut m, 0);
            fail(&mut m, 0, part.clone(), false);
            loaded(&mut m, 0);
            assert_eq!(m.errors.unseen(), 1, "{part:?}");
            loaded(&mut m, 0);
            assert_eq!(m.errors.unseen(), 0, "{part:?}");
        }
    }

    #[test]
    fn the_newest_runs_arriving_stop_counting_their_failure() {
        let mut m = model();
        fail(&mut m, 0, newest_runs("d"), false);
        assert_eq!(m.errors.unseen(), 1);
        runs_arrive(&mut m, "d");
        assert_eq!(m.errors.unseen(), 0);
    }

    #[test]
    fn an_older_page_of_runs_arriving_keeps_counting_a_failure() {
        let mut m = model();
        fail(&mut m, 0, newest_runs("d"), false);
        m.instances[0]
            .details
            .entry("d".into())
            .or_default()
            .older_pending = Some(m.now);
        runs_arrive(&mut m, "d");
        assert_eq!(m.errors.unseen(), 1);
    }

    #[test]
    fn an_older_page_of_runs_toasts_on_its_first_failure() {
        let mut m = model();
        let older = RequestKey::Runs {
            dag_id: "d".into(),
            before: Some(m.now),
        };
        fail(&mut m, 0, older, false);
        assert_eq!(m.ui.toasts.len(), 1);
    }

    #[test]
    fn an_error_on_another_instance_names_it() {
        let mut m = model();
        fail(&mut m, 1, event_log(), false);
        assert_eq!(
            m.ui.toasts[0].message,
            "Couldn't load the event log of d on b: timed out after 30 s."
        );
        assert_eq!(m.errors.entries()[0].instance, 1);
    }

    #[test]
    fn a_failed_today_load_toasts() {
        let mut m = model();
        let request = RequestKey::Today {
            from: m.now,
            to: None,
            band_dag_ids: vec![],
            full: true,
        };
        fail(&mut m, 0, request, false);
        assert_eq!(m.ui.toasts.len(), 1);
        assert_eq!(
            m.ui.toasts[0].message,
            "Couldn't load Today: timed out after 30 s."
        );
    }

    fn slow(m: &mut Model, instance: usize, request: RequestKey) {
        apply(
            m,
            Response {
                instance,
                body: ResponseBody::Slow { request },
            },
        );
    }

    #[test]
    fn a_slow_request_toasts_once() {
        let mut m = model();
        slow(&mut m, 0, event_log());
        assert_eq!(m.ui.toasts.len(), 1);
        assert_eq!(
            m.ui.toasts[0].message,
            "Still waiting on Airflow for the event log of d…"
        );
        assert_eq!(m.ui.toasts[0].kind, ToastKind::Info);
        assert!(m.errors.entries().is_empty(), "slow is not an error");
        m.now += Duration::minutes(4);
        slow(&mut m, 0, event_log());
        assert_eq!(m.ui.toasts.len(), 1);
        m.now += Duration::minutes(1);
        slow(&mut m, 0, event_log());
        assert_eq!(m.ui.toasts.len(), 2, "five minutes after the last toast");
    }

    #[test]
    fn a_slow_dag_details_load_toasts_only_on_that_dags_view() {
        use crate::model::{GridCursor, Screen};
        let details = || RequestKey::DagDetails("d".into());
        let view = |dag_id: &str| Screen::DagDetails {
            dag_id: dag_id.into(),
            cursor: GridCursor::None,
            scroll: 0,
        };
        let mut m = model();
        slow(&mut m, 0, details());
        assert!(
            m.ui.toasts.is_empty(),
            "Schedule loads details nobody opened"
        );
        m.nav.push(view("other"));
        slow(&mut m, 0, details());
        assert!(m.ui.toasts.is_empty(), "another DAG's view");
        slow(&mut m, 1, RequestKey::DagDetails("other".into()));
        assert!(
            m.ui.toasts.is_empty(),
            "the same DAG id on another instance"
        );
        m.nav.pop();
        m.nav.push(view("d"));
        slow(&mut m, 0, details());
        assert_eq!(m.ui.toasts.len(), 1);
        assert_eq!(
            m.ui.toasts[0].message,
            "Still waiting on Airflow for the details of d…"
        );
    }

    #[test]
    fn a_slow_request_on_another_instance_names_it() {
        let mut m = model();
        slow(&mut m, 0, event_log());
        slow(&mut m, 1, event_log());
        assert_eq!(m.ui.toasts.len(), 2);
        assert_eq!(
            m.ui.toasts[1].message,
            "Still waiting on Airflow for the event log of d on b…"
        );
    }

    #[test]
    fn a_failed_check_report_is_recorded_but_not_toasted() {
        use crate::logic::startup::{CheckReport, CheckStep};
        let mut m = model();
        let report = |ok: bool| CheckReport {
            ok,
            failed_step: (!ok).then_some(CheckStep::Webserver),
            message: "a:1 not answering".into(),
            version: None,
            version_warning: None,
            dag_count: None,
            why: if ok { "" } else { "can't reach Airflow" }.into(),
            transient: !ok,
        };
        send(&mut m, 0, ResponseBody::Checked(report(true)));
        assert!(m.errors.entries().is_empty());
        send(&mut m, 0, ResponseBody::Checked(report(false)));
        send(&mut m, 0, ResponseBody::Checked(report(false)));
        assert!(m.ui.toasts.is_empty());
        let [entry] = m.errors.entries() else {
            panic!("one entry")
        };
        assert_eq!(entry.what.text, "the instance check");
        assert_eq!(entry.why, "can't reach Airflow");
        assert!(entry.transient);
        assert_eq!(entry.count, 2);
    }

    #[test]
    fn a_failed_check_is_recorded_but_not_toasted() {
        let mut m = model();
        fail(&mut m, 0, RequestKey::Check, false);
        assert!(m.ui.toasts.is_empty());
        assert_eq!(m.errors.entries().len(), 1);
    }
}
