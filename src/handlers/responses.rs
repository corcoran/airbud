use crate::cache::Snapshot;
use crate::logic::banner::{Target, partial_banner, refresh_banner};
use crate::logic::runs::merge_recent;
use crate::model::{InstanceStatus, Model};
use crate::services::instance::{RequestKey, Response, ResponseBody};

const RUNS_KEPT: usize = 10;

/// Applies one worker response. Only a `DagList` counts as a refresh: it alone
/// clears `stale` and sets `last_refreshed`. A failed refresh keeps the data and
/// marks it stale. A failed part of a refresh (import errors, runs, 24 h
/// failures) only sets the banner: the DAG list arrived in the same refresh.
pub fn apply(model: &mut Model, r: Response) {
    update_instance(model, r);
    model.sync_list_selection();
}

/// Fills an instance from its cached snapshot. The data is marked stale and
/// `last_refreshed` is the time it was saved, so the list shows at once.
pub fn apply_snapshot(model: &mut Model, index: usize, snapshot: Snapshot) {
    if let Some(instance) = model.instances.get_mut(index) {
        instance.dags = snapshot.dags;
        instance.recent_runs = snapshot.recent;
        instance.import_errors = snapshot.import_errors;
        instance.stale = true;
        instance.cached = true;
        instance.last_refreshed = Some(snapshot.at);
    }
    model.sync_list_selection();
}

fn update_instance(model: &mut Model, r: Response) {
    let now = model.now;
    let tz = model.tz;
    let Some(instance) = model.instances.get_mut(r.instance) else {
        return;
    };
    match r.body {
        ResponseBody::Checked(report) => {
            if report.ok {
                instance.status = InstanceStatus::Ok {
                    dag_count: report.dag_count.unwrap_or(0),
                    version: report.version.unwrap_or_default(),
                };
                instance.version_warning = report.version_warning;
            } else {
                if instance.last_refreshed.is_some() {
                    instance.stale = true;
                    instance.banner = Some(report.message.clone());
                }
                instance.status = InstanceStatus::Failed(report.message);
                instance.version_warning = None;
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
        }
        ResponseBody::RecentRuns(runs) => {
            merge_recent(&mut instance.recent_runs, runs, RUNS_KEPT);
        }
        ResponseBody::Failures24h(counts) => {
            instance.failures_24h = counts;
        }
        ResponseBody::Error { request, error } => {
            // The startup panel already says why a never-loaded instance failed.
            if instance.last_refreshed.is_none()
                && matches!(instance.status, InstanceStatus::Failed(_))
            {
                return;
            }
            let target = Target {
                host: &instance.host,
                env: &instance.env,
                region: &instance.region,
            };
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::airflow::client::{ClientError, LoginError};
    use crate::airflow::types::{Dag, DagRun};
    use crate::config::Config;
    use crate::logic::startup::{CheckReport, CheckStep};
    use crate::model::InstanceStatus;
    use crate::services::instance::{RequestKey, ResponseBody};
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
            ok,
            failed_step: (!ok).then_some(CheckStep::Webserver),
            message: if ok { "Connected" } else { "a:1 not answering" }.into(),
            version: ok.then(|| "2.10.3".to_string()),
            version_warning: None,
            dag_count: ok.then_some(48),
        }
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
            Some("Couldn't refresh: can't reach Airflow. Showing data from 10:42.")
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
}
