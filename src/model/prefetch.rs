//! Loads nobody asked for on screen yet: the instance's Today, variables and
//! connections once its DAG list is in, and the DAG under a resting cursor.
//! They all go out with `send_background`, behind anything on screen.

use jiff::{SignedDuration, Timestamp};

use crate::logic::today;
use crate::logic::week::{day_bounds, week_days};
use crate::model::{Model, Screen};
use crate::services::instance::Request;

/// The cursor must stay on a DAG this long before its DAG view loads.
const REST: SignedDuration = SignedDuration::from_millis(300);

/// The DAG under the cursor and since when. Its loads go out once, after `REST`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rest {
    pub dag_id: String,
    pub since: Timestamp,
    pub sent: bool,
}

impl Model {
    /// True when `at` is within `refresh_seconds` of now.
    pub fn is_fresh(&self, at: Option<Timestamp>) -> bool {
        at.is_some_and(|at| self.now - at < SignedDuration::from_secs(self.refresh_seconds))
    }

    /// The DAG's details and newest runs arrived within `refresh_seconds`.
    pub fn details_are_fresh(&self, dag_id: &str) -> bool {
        self.details(dag_id)
            .is_some_and(|d| d.details.is_some() && self.is_fresh(d.loaded_at))
    }

    /// The root of the Schedule tab has data that is still fresh.
    pub fn schedule_is_fresh(&self) -> bool {
        let Some(instance) = self.selected_instance() else {
            return false;
        };
        match self.nav.base() {
            Screen::Today { .. } => {
                let frame = self.today_frame(self.ui.width);
                instance.today.loaded.as_ref().is_some_and(|l| {
                    frame.is_some_and(|f| l.covers(f.start, f.end())) && self.is_fresh(Some(l.at))
                })
            }
            Screen::Week { end_day, .. } => {
                let days = week_days(*end_day, self.week_day_count());
                let from = day_bounds(days[0], self.tz).0;
                let to = day_bounds(*end_day, self.tz).1;
                instance.week.covers(from, to) && self.is_fresh(instance.week.loaded_at)
            }
            _ => false,
        }
    }

    /// Sends the one-time loads once for the selected instance: Today,
    /// variables and connections. Nothing goes out before the DAG list is in,
    /// and the tab on screen has asked for its own.
    pub fn prefetch(&mut self) {
        if self.prefetched {
            return;
        }
        self.prefetched = true;
        let on_today = matches!(self.nav.base(), Screen::Today { .. });
        if !on_today {
            let (start, cell_minutes) = self.nav.today_window().unwrap_or_else(|| {
                (
                    today::midnight(self.now, self.tz),
                    today::default_cell_minutes(self.ui.width),
                )
            });
            if let Some(request) = self.today_load(start, cell_minutes) {
                self.send_background(request);
            }
        }
        if !matches!(self.nav.base(), Screen::Variables { .. }) {
            self.send_background(Request::LoadVariables);
        }
        if !matches!(self.nav.base(), Screen::Connections { .. }) {
            self.send_background(Request::LoadConnections);
        }
    }

    /// The selected instance has a DAG list from Airflow, and its last refresh worked.
    pub fn selected_is_live(&self) -> bool {
        self.selected_instance()
            .is_some_and(|i| i.last_refreshed.is_some() && !i.cached && !i.stale)
    }

    /// `prefetch` for an instance that is already loaded and live. One that
    /// is not waits for its first DAG list.
    pub fn prefetch_if_live(&mut self) {
        if self.selected_is_live() {
            self.prefetch();
        }
    }

    /// The DAG under the cursor on a DAG list, Today or Week row. Today and
    /// Week show every DAG, so a chosen one that still exists is the answer
    /// without building their rows.
    fn cursor_dag(&self) -> Option<String> {
        if self.shows_startup() {
            return None;
        }
        let chosen = |id: &Option<String>| {
            id.clone().filter(|id| {
                self.selected_instance()
                    .is_some_and(|i| i.dags.iter().any(|d| d.dag_id == *id))
            })
        };
        match self.nav.base() {
            Screen::DagList { .. } if self.ui.dag_search.typing => None,
            Screen::DagList { .. } => self.selected_dag_id(),
            Screen::Today { .. } => chosen(&self.ui.today_selected).or_else(|| {
                let rows = self.today_rows_now();
                rows.get(self.today_cursor(&rows)).map(|r| r.dag_id.clone())
            }),
            Screen::Week { .. } => chosen(&self.ui.week_selected).or_else(|| {
                let rows = self.week_rows();
                rows.get(self.week_cursor(&rows)).map(|r| r.dag_id.clone())
            }),
            _ => None,
        }
    }

    /// Follows the cursor. After it has stayed on one DAG for `REST`, that
    /// DAG's view loads go out in the background, unless they are fresh.
    pub fn tick_rest(&mut self) {
        let dag_id = if self.selected_is_live() {
            self.cursor_dag()
        } else {
            None
        };
        let Some(dag_id) = dag_id else {
            self.rest = None;
            return;
        };
        let now = self.now;
        let rest = match self.rest.take() {
            Some(rest) if rest.dag_id == dag_id => rest,
            _ => Rest {
                dag_id: dag_id.clone(),
                since: now,
                sent: false,
            },
        };
        let due = !rest.sent && now - rest.since >= REST;
        self.rest = Some(Rest {
            sent: rest.sent || due,
            ..rest
        });
        if due && !self.details_are_fresh(&dag_id) {
            for request in self.dag_load_requests(dag_id) {
                self.send_background(request);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::airflow::types::{Dag, Variable};
    use crate::config::Config;
    use crate::handlers::responses::apply;
    use crate::logic::zone::instant;
    use crate::model::{Loaded, Tab, WorkerCommand};
    use crate::services::instance::{Response, ResponseBody};

    fn dag(id: &str) -> Dag {
        serde_json::from_value(serde_json::json!({
            "dag_id": id, "is_paused": false, "fileloc": "/x.py", "file_token": "t",
            "schedule_interval": {"__type": "CronExpression", "value": "0 6 * * *"},
        }))
        .unwrap()
    }

    fn at(s: i64) -> Timestamp {
        instant(2026, 11, 29, 9, 0, 0) + SignedDuration::from_secs(s)
    }

    fn model() -> Model {
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n  - name: b\n    kind: airflow\n    url: http://b\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, crate::logic::zone::Tz::UTC);
        m.now = at(0);
        m.ui.width = 100;
        m
    }

    fn feed(m: &mut Model, instance: usize, body: ResponseBody) {
        apply(m, Response { instance, body });
    }

    fn dag_list(m: &mut Model, instance: usize) {
        feed(
            m,
            instance,
            ResponseBody::DagList {
                dags: vec![dag("alpha"), dag("beta")],
                import_errors: vec![],
            },
        );
    }

    /// Every command sent since the last call, as `(lane, request)`.
    fn lanes(m: &mut Model) -> Vec<(&'static str, Request)> {
        std::mem::take(&mut m.outbox)
            .into_iter()
            .filter_map(|c| match c {
                WorkerCommand::Send { request, .. } => Some(("send", request)),
                WorkerCommand::SendFresh { request, .. } => Some(("fresh", request)),
                WorkerCommand::Background { request, .. } => Some(("background", request)),
                WorkerCommand::SetActive { .. } => None,
            })
            .collect()
    }

    fn background(m: &mut Model) -> Vec<Request> {
        lanes(m)
            .into_iter()
            .filter(|(lane, _)| *lane == "background")
            .map(|(_, r)| r)
            .collect()
    }

    fn is_dag_load(r: &Request, dag_id: &str) -> bool {
        match r {
            Request::LoadDagDetails { dag_id: d }
            | Request::LoadDagWarnings { dag_id: d }
            | Request::LoadRuns { dag_id: d, .. } => d == dag_id,
            _ => false,
        }
    }

    fn variable(value: &str) -> Variable {
        Variable {
            key: "api_key".into(),
            value: Some(value.into()),
            description: None,
        }
    }

    #[test]
    fn first_dag_list_prefetches_today_and_varconn_once() {
        let mut m = model();
        dag_list(&mut m, 0);
        let sent = background(&mut m);
        assert_eq!(sent.len(), 3, "{sent:?}");
        assert!(matches!(sent[0], Request::LoadToday { .. }));
        assert!(matches!(sent[1], Request::LoadVariables));
        assert!(matches!(sent[2], Request::LoadConnections));
        dag_list(&mut m, 0);
        assert!(background(&mut m).is_empty(), "only once");
    }

    #[test]
    fn another_instances_dag_list_prefetches_nothing() {
        let mut m = model();
        dag_list(&mut m, 1);
        assert!(lanes(&mut m).is_empty());
    }

    #[test]
    fn prefetch_uses_the_background_lane() {
        let mut m = model();
        dag_list(&mut m, 0);
        let all = lanes(&mut m);
        let prefetched: Vec<_> = all
            .iter()
            .filter(|(_, r)| {
                matches!(
                    r,
                    Request::LoadToday { .. } | Request::LoadVariables | Request::LoadConnections
                )
            })
            .collect();
        assert_eq!(prefetched.len(), 3);
        assert!(
            prefetched.iter().all(|(lane, _)| *lane == "background"),
            "{all:?}"
        );
    }

    #[test]
    fn a_switch_prefetches_again_for_a_live_instance() {
        let mut m = model();
        dag_list(&mut m, 0);
        dag_list(&mut m, 1);
        m.instances[1].last_refreshed = Some(m.now);
        lanes(&mut m);
        crate::handlers::switch::switch_instance(&mut m, 1);
        let sent = background(&mut m);
        assert!(sent.iter().any(|r| matches!(r, Request::LoadVariables)));
        assert!(sent.iter().any(|r| matches!(r, Request::LoadConnections)));
        assert!(sent.iter().any(|r| matches!(r, Request::LoadToday { .. })));
    }

    #[test]
    fn a_switch_to_an_instance_without_a_list_waits_for_it() {
        let mut m = model();
        dag_list(&mut m, 0);
        lanes(&mut m);
        crate::handlers::switch::switch_instance(&mut m, 1);
        assert!(background(&mut m).is_empty());
        dag_list(&mut m, 1);
        assert_eq!(background(&mut m).len(), 3);
    }

    fn rested(m: &mut Model) {
        dag_list(m, 0);
        m.instances[0].last_refreshed = Some(m.now);
        lanes(m);
    }

    #[test]
    fn cursor_rest_prefetches_one_dag() {
        let mut m = model();
        rested(&mut m);
        m.tick();
        m.now = at(0) + SignedDuration::from_millis(200);
        m.tick();
        assert!(lanes(&mut m).is_empty(), "not rested yet");
        m.now = at(0) + SignedDuration::from_millis(350);
        m.tick();
        let all = lanes(&mut m);
        assert!(all.iter().all(|(lane, _)| *lane == "background"), "{all:?}");
        let requests: Vec<_> = all.into_iter().map(|(_, r)| r).collect();
        assert_eq!(requests.len(), 3, "{requests:?}");
        assert!(requests.iter().all(|r| is_dag_load(r, "alpha")));
        m.now = at(5);
        m.tick();
        assert!(lanes(&mut m).is_empty(), "once per rest");
    }

    #[test]
    fn rest_prefetch_waits_while_the_dag_filter_is_typing() {
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let mut m = model();
        rested(&mut m);
        for code in [KeyCode::Char('/'), KeyCode::Char('b')] {
            crate::handlers::keyboard::handle_key(&mut m, KeyEvent::new(code, KeyModifiers::NONE));
        }
        assert_eq!(m.selected_dag_id().as_deref(), Some("beta"));
        for step in 0..=10 {
            m.now = at(0) + SignedDuration::from_millis(100 * step);
            m.tick_rest();
        }
        let sent = lanes(&mut m);
        assert!(
            !sent
                .iter()
                .any(|(_, r)| is_dag_load(r, "alpha") || is_dag_load(r, "beta")),
            "{sent:?}"
        );
        crate::handlers::keyboard::handle_key(
            &mut m,
            KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE),
        );
        for step in 11..=20 {
            m.now = at(0) + SignedDuration::from_millis(100 * step);
            m.tick_rest();
        }
        let sent = background(&mut m);
        assert_eq!(sent.len(), 3, "{sent:?}");
        assert!(sent.iter().all(|r| is_dag_load(r, "beta")), "{sent:?}");
    }

    #[test]
    fn a_stale_instance_gets_no_cursor_rest_loads() {
        let mut m = model();
        rested(&mut m);
        m.instances[0].stale = true;
        m.tick();
        m.now = at(1);
        m.tick();
        assert!(lanes(&mut m).is_empty());
    }

    #[test]
    fn a_resting_cursor_on_today_or_week_uses_the_selected_dag_without_building_rows() {
        let mut m = model();
        let dags: Vec<Dag> = (0..150)
            .map(|i| {
                serde_json::from_value(serde_json::json!({
                    "dag_id": format!("d{i:03}"), "is_paused": false, "fileloc": "/x.py",
                    "file_token": "t",
                    "schedule_interval": {"__type": "CronExpression", "value": "*/2 * * * *"},
                }))
                .unwrap()
            })
            .collect();
        feed(
            &mut m,
            0,
            ResponseBody::DagList {
                dags,
                import_errors: vec![],
            },
        );
        m.instances[0].last_refreshed = Some(m.now);
        for (key, tab) in [('2', None), ('2', Some(crossterm::event::KeyCode::Tab))] {
            m.open_tab(Tab::Dags);
            crate::handlers::keyboard::handle_key(
                &mut m,
                crossterm::event::KeyEvent::new(
                    crossterm::event::KeyCode::Char(key),
                    crossterm::event::KeyModifiers::NONE,
                ),
            );
            if let Some(code) = tab {
                crate::handlers::keyboard::handle_key(
                    &mut m,
                    crossterm::event::KeyEvent::new(code, crossterm::event::KeyModifiers::NONE),
                );
            }
            m.ui.today_selected = Some("d120".into());
            m.ui.week_selected = Some("d120".into());
            m.rest = None;
            lanes(&mut m);
            let started = std::time::Instant::now();
            for step in 0..50 {
                m.now = at(0) + SignedDuration::from_millis(100 * step);
                m.tick_rest();
            }
            let took = started.elapsed();
            let sent = background(&mut m);
            assert!(
                !sent.is_empty() && sent.iter().all(|r| is_dag_load(r, "d120")),
                "{sent:?}"
            );
            // Building 150 rows takes over 10 ms a tick in a debug build
            assert!(took < std::time::Duration::from_millis(100), "{took:?}");
        }
    }

    #[test]
    fn moving_on_cancels_an_unsent_prefetch() {
        let mut m = model();
        rested(&mut m);
        m.tick();
        m.now = at(0) + SignedDuration::from_millis(200);
        m.tick();
        crate::handlers::keyboard::handle_key(
            &mut m,
            crossterm::event::KeyEvent::new(
                crossterm::event::KeyCode::Down,
                crossterm::event::KeyModifiers::NONE,
            ),
        );
        lanes(&mut m);
        m.tick();
        m.now = at(0) + SignedDuration::from_millis(450);
        m.tick();
        assert!(lanes(&mut m).is_empty(), "alpha was left before its rest");
        m.now = at(0) + SignedDuration::from_millis(550);
        m.tick();
        let requests = background(&mut m);
        assert_eq!(requests.len(), 3);
        assert!(requests.iter().all(|r| is_dag_load(r, "beta")));
    }

    #[test]
    fn a_dag_loaded_a_moment_ago_is_not_prefetched() {
        let mut m = model();
        rested(&mut m);
        feed(
            &mut m,
            0,
            ResponseBody::Runs {
                dag_id: "alpha".into(),
                runs: vec![],
                made_last: Vec::new(),
            },
        );
        m.instances[0].details.get_mut("alpha").unwrap().details = Some(
            serde_json::from_value(serde_json::json!({
                "dag_id": "alpha", "is_paused": false, "fileloc": "/x.py", "file_token": "t",
            }))
            .unwrap(),
        );
        m.tick();
        m.now = at(1);
        m.tick();
        assert!(lanes(&mut m).is_empty());
    }

    #[test]
    fn broken_file_rows_are_not_prefetched() {
        let mut m = model();
        feed(
            &mut m,
            0,
            ResponseBody::DagList {
                dags: vec![],
                import_errors: vec![
                    serde_json::from_value(serde_json::json!({
                        "filename": "/dags/broken.py", "stack_trace": "boom",
                    }))
                    .unwrap(),
                ],
            },
        );
        m.instances[0].last_refreshed = Some(m.now);
        lanes(&mut m);
        assert!(matches!(
            m.selected_row(),
            Some(crate::logic::dag_list::ListRow::BrokenFile { .. })
        ));
        m.tick();
        m.now = at(2);
        m.tick();
        assert!(lanes(&mut m).is_empty());
    }

    #[test]
    fn opening_a_tab_refreshes_only_when_old() {
        let mut m = model();
        dag_list(&mut m, 0);
        m.instances[0].last_refreshed = Some(m.now);
        feed(&mut m, 0, ResponseBody::Variables(vec![variable("v")]));
        lanes(&mut m);

        m.now = at(5);
        m.open_tab(Tab::Variables);
        assert!(lanes(&mut m).is_empty(), "5 s old: shown at once");
        assert!(matches!(m.varconn.variables, Loaded::Ready(_)));
        m.open_tab(Tab::Dags);

        m.now = at(20);
        m.open_tab(Tab::Variables);
        let sent = lanes(&mut m);
        assert!(
            matches!(sent.as_slice(), [("send", Request::LoadVariables)]),
            "{sent:?}"
        );
        assert!(
            matches!(m.varconn.variables, Loaded::Ready(_)),
            "the old list stays up while it loads"
        );
    }

    #[test]
    fn opening_the_schedule_refreshes_only_when_old() {
        let mut m = model();
        dag_list(&mut m, 0);
        m.instances[0].last_refreshed = Some(m.now);
        let load = background(&mut m)
            .into_iter()
            .find(|r| matches!(r, Request::LoadToday { .. }))
            .unwrap();
        let Request::LoadToday {
            from, band_dag_ids, ..
        } = load
        else {
            unreachable!()
        };
        feed(
            &mut m,
            0,
            ResponseBody::Today {
                from,
                to: None,
                at: at(0),
                full: true,
                band_dag_ids,
                runs: vec![],
            },
        );
        m.now = at(5);
        m.open_tab(Tab::Schedule);
        assert!(
            !lanes(&mut m)
                .iter()
                .any(|(_, r)| matches!(r, Request::LoadToday { .. }))
        );
        m.open_tab(Tab::Dags);
        m.now = at(20);
        m.open_tab(Tab::Schedule);
        assert!(
            lanes(&mut m)
                .iter()
                .any(|(lane, r)| *lane == "send" && matches!(r, Request::LoadToday { .. }))
        );
    }

    #[test]
    fn opening_a_dag_view_refreshes_only_when_old() {
        let mut m = model();
        rested(&mut m);
        let details = serde_json::from_value(serde_json::json!({
            "dag_id": "alpha", "is_paused": false, "fileloc": "/x.py", "file_token": "t",
        }))
        .unwrap();
        feed(
            &mut m,
            0,
            ResponseBody::DagDetails {
                details: Box::new(details),
                tasks: vec![],
            },
        );
        feed(
            &mut m,
            0,
            ResponseBody::Runs {
                dag_id: "alpha".into(),
                runs: vec![],
                made_last: Vec::new(),
            },
        );
        lanes(&mut m);
        m.now = at(5);
        m.open_details("alpha".into());
        assert!(
            !lanes(&mut m).iter().any(|(_, r)| is_dag_load(r, "alpha")),
            "fresh: nothing asked"
        );
        m.nav.pop();
        m.now = at(20);
        m.open_details("alpha".into());
        let sent = lanes(&mut m);
        assert_eq!(
            sent.iter()
                .filter(|(lane, r)| *lane == "send" && is_dag_load(r, "alpha"))
                .count(),
            3
        );
    }

    #[test]
    fn varconn_is_cleared_on_instance_switch_and_never_cached() {
        let mut m = model();
        dag_list(&mut m, 0);
        m.instances[0].last_refreshed = Some(m.now);
        feed(
            &mut m,
            0,
            ResponseBody::Variables(vec![variable("needle-variable-value")]),
        );
        assert!(
            matches!(m.varconn.variables, Loaded::Ready(_)),
            "kept without its tab open"
        );

        let dir = tempfile::tempdir().unwrap();
        let cache = crate::cache::Cache::open(dir.path()).unwrap();
        crate::handlers::cache::save(&cache, &m, 0);
        drop(cache);
        let mut stored = Vec::new();
        for entry in std::fs::read_dir(dir.path()).unwrap() {
            stored.extend(std::fs::read(entry.unwrap().path()).unwrap());
        }
        assert!(!stored.is_empty());
        assert!(!stored.windows(6).any(|w| w == b"needle"));

        crate::handlers::switch::switch_instance(&mut m, 1);
        assert_eq!(m.varconn.variables, Loaded::Loading);
        assert_eq!(m.varconn.variables_at, None);
        feed(&mut m, 0, ResponseBody::Variables(vec![variable("late")]));
        assert_eq!(
            m.varconn.variables,
            Loaded::Loading,
            "an answer from the instance left is dropped"
        );
    }
}
