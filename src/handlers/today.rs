use crossterm::event::KeyCode;
use jiff::SignedDuration;

use crate::handlers::keyboard::list_step;
use crate::logic::cursor::{self, Step};
use crate::logic::grid::window_start;
use crate::logic::today::{midnight, run_to_open, step_zoom};
use crate::model::{GridCursor, Model, Screen, Toast};

const PAGE: usize = 10;

/// Keys of the Today screen. Returns false for a key it leaves to the global handler.
///
/// Up and Down move a row cursor. Enter opens the run under the "now" column
/// on the DAG details page, or the latest run in the row when none is there.
pub fn key(model: &mut Model, code: KeyCode) -> bool {
    let vim = model.ui.vim_mode;
    if let Some(step) = list_step(code, vim, model.ui.page(PAGE)) {
        move_row(model, step);
        return true;
    }
    match code {
        KeyCode::Left => move_window(model, -1),
        KeyCode::Right => move_window(model, 1),
        KeyCode::Char('h') if vim => move_window(model, -1),
        KeyCode::Char('l') if vim => move_window(model, 1),
        KeyCode::Char('+' | '=') => zoom(model, -1),
        KeyCode::Char('-' | '_') => zoom(model, 1),
        KeyCode::Char('t') => {
            let start = midnight(model.now, model.tz);
            if let Screen::Today { start: s, .. } = model.nav.base_mut() {
                *s = start;
            }
            model.request_today(true);
        }
        KeyCode::Tab | KeyCode::BackTab => {
            model.nav.toggle_schedule_view();
            model.load_schedule_view();
        }
        KeyCode::Enter => open_run(model),
        KeyCode::Char('j' | 'k' | 'h' | 'l') => {}
        _ => return false,
    }
    true
}

fn move_window(model: &mut Model, hours: i64) {
    if let Screen::Today { start, .. } = model.nav.base_mut() {
        *start += SignedDuration::from_hours(hours);
    }
    model.note_schedule_move();
}

fn zoom(model: &mut Model, direction: i32) {
    if let Screen::Today { cell_minutes, .. } = model.nav.base_mut() {
        *cell_minutes = step_zoom(*cell_minutes, direction);
    }
    model.note_schedule_move();
}

fn move_row(model: &mut Model, step: Step) {
    let rows = model.today_rows_now();
    if rows.is_empty() {
        return;
    }
    let to = cursor::land(model.today_cursor(&rows), rows.len(), step);
    if let Screen::Today { scroll_row, .. } = model.nav.base_mut() {
        *scroll_row = to;
    }
    model.ui.today_selected = Some(rows[to].dag_id.clone());
}

/// `z` changes the zone the day starts in. `Model::place_schedule` has put
/// the window back on midnight there, and the runs are loaded again for it:
/// now when Today is on screen, else when it is next shown.
pub fn zone_changed(model: &mut Model) {
    if let Some(instance) = model.instances.get_mut(model.selected) {
        instance.today.loaded = None;
    }
    model.request_today(false);
}

fn open_run(model: &mut Model) {
    let rows = model.today_rows_now();
    let Some(row) = rows.get(model.today_cursor(&rows)) else {
        return;
    };
    let dag_id = row.dag_id.clone();
    let runs = model.today_runs_of(&dag_id);
    let Some(run) = run_to_open(&runs, model.now) else {
        model
            .ui
            .toasts
            .push(Toast::info(format!("{dag_id} has no run to open.")));
        return;
    };
    let run_id = run.dag_run_id.clone();
    show_run(model, dag_id, run_id);
}

/// Opens the DAG details with the cursor on the run once the runs have arrived.
pub fn show_run(model: &mut Model, dag_id: String, run_id: String) {
    let loaded = model.details_are_fresh(&dag_id);
    model.open_details(dag_id.clone());
    model.ui.pending_run = Some((dag_id, run_id));
    if loaded {
        resolve_pending_run(model);
    }
}

/// Puts the details cursor on the run Today asked for once the runs have
/// arrived. When the run is older than the ones loaded, asks for older pages
/// until it turns up or the history ends.
pub fn resolve_pending_run(model: &mut Model) {
    let Some((dag_id, run_id)) = model.ui.pending_run.clone() else {
        return;
    };
    let Screen::DagDetails { dag_id: open, .. } = model.nav.base().clone() else {
        model.ui.pending_run = None;
        return;
    };
    if open != dag_id {
        model.ui.pending_run = None;
        return;
    }
    let Some(state) = model.details(&dag_id) else {
        return;
    };
    let found = state.runs.iter().position(|r| r.dag_run_id == run_id);
    let (len, ended) = (state.runs.len(), state.history_end);
    match found {
        Some(at) => {
            model.ui.pending_run = None;
            let visible = model.visible_runs(&dag_id);
            let first = window_start(0, Some(at), visible, len);
            if let Screen::DagDetails { cursor, scroll, .. } = model.nav.base_mut() {
                *cursor = GridCursor::Run(at);
                *scroll = first;
            }
            model.ui.reset_panel();
            model.request_visible_tis();
        }
        None if ended => {
            model.ui.pending_run = None;
            model
                .ui
                .toasts
                .push(Toast::info("That run is no longer in the run history."));
        }
        None => model.request_older_runs(&dag_id),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::handlers::keyboard::handle_key;
    use crate::handlers::responses::apply;
    use crate::logic::zone::{instant, named};
    use crate::model::WorkerCommand;
    use crate::services::instance::{Request, Response, ResponseBody};
    use crossterm::event::{KeyEvent, KeyModifiers};
    use jiff::Timestamp;

    fn at(h: u32, m: u32) -> Timestamp {
        instant(2026, 11, 28, h, m, 0)
    }

    fn dag(id: &str, cron: &str) -> crate::airflow::types::Dag {
        serde_json::from_value(serde_json::json!({
            "dag_id": id, "is_paused": false, "fileloc": "/x.py", "file_token": "t",
            "schedule_interval": {"__type": "CronExpression", "value": cron},
        }))
        .unwrap()
    }

    fn run(
        dag_id: &str,
        id: &str,
        state: &str,
        start: &str,
        end: Option<&str>,
    ) -> crate::airflow::types::DagRun {
        serde_json::from_value(serde_json::json!({
            "dag_id": dag_id, "dag_run_id": id, "run_type": "scheduled", "state": state,
            "logical_date": start, "start_date": start, "end_date": end,
        }))
        .unwrap()
    }

    /// Two DAGs: `busy` every 2 minutes (a band at 15 minutes) and `daily`.
    fn model() -> Model {
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a:1\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, crate::logic::zone::Tz::UTC);
        m.now = at(9, 10);
        m.ui.width = 100;
        feed(
            &mut m,
            ResponseBody::DagList {
                dags: vec![dag("busy", "*/2 * * * *"), dag("daily", "0 13 * * *")],
                import_errors: vec![],
            },
        );
        m.instances[0].last_refreshed = Some(m.now);
        m.outbox.clear();
        m
    }

    fn feed(m: &mut Model, body: ResponseBody) {
        apply(m, Response { instance: 0, body });
    }

    fn press(m: &mut Model, code: KeyCode) {
        handle_key(m, KeyEvent::new(code, KeyModifiers::NONE));
    }

    /// The Today loads sent since the last call. Zone lookups are left out.
    fn sent(m: &mut Model) -> Vec<Request> {
        std::mem::take(&mut m.outbox)
            .into_iter()
            .filter_map(|c| match c {
                WorkerCommand::Send { request, .. } | WorkerCommand::SendFresh { request, .. } => {
                    Some(request)
                }
                WorkerCommand::Background { .. } | WorkerCommand::SetActive { .. } => None,
            })
            .filter(|r| !matches!(r, Request::LoadDagDetails { .. }))
            .collect()
    }

    fn today_answer(m: &mut Model, full: bool, runs: Vec<crate::airflow::types::DagRun>) {
        feed(
            m,
            ResponseBody::Today {
                from: at(0, 0),
                to: None,
                at: at(9, 10),
                full,
                band_dag_ids: vec!["busy".into()],
                runs,
            },
        );
    }

    #[test]
    fn s_opens_today_at_midnight_and_asks_for_its_runs() {
        let mut m = model();
        press(&mut m, KeyCode::Char('2'));
        assert!(matches!(
            m.nav.base(),
            Screen::Today { start, cell_minutes: 15, scroll_row: 0 } if *start == at(0, 0)
        ));
        let [
            Request::LoadToday {
                from,
                to,
                band_dag_ids,
                other_dag_ids,
                since,
            },
        ] = &sent(&mut m)[..]
        else {
            panic!("expected one LoadToday")
        };
        assert_eq!(*from, at(0, 0));
        assert_eq!(*to, None, "the window holds now");
        assert_eq!(band_dag_ids, &["busy"]);
        assert_eq!(other_dag_ids, &["daily"]);
        assert_eq!(*since, None);
    }

    #[test]
    fn the_refresh_tick_asks_for_what_is_new_only_while_the_screen_is_open() {
        let mut m = model();
        press(&mut m, KeyCode::Char('2'));
        today_answer(&mut m, true, vec![]);
        m.outbox.clear();
        feed(
            &mut m,
            ResponseBody::DagList {
                dags: vec![dag("busy", "*/2 * * * *"), dag("daily", "0 13 * * *")],
                import_errors: vec![],
            },
        );
        let reqs = sent(&mut m);
        let today: Vec<_> = reqs
            .iter()
            .filter(|r| matches!(r, Request::LoadToday { .. }))
            .collect();
        let [Request::LoadToday { since, from, .. }] = &today[..] else {
            panic!("{reqs:?}")
        };
        assert_eq!(*since, Some(at(9, 10)));
        assert_eq!(*from, at(0, 0));

        press(&mut m, KeyCode::Esc);
        m.outbox.clear();
        feed(
            &mut m,
            ResponseBody::DagList {
                dags: vec![dag("busy", "*/2 * * * *"), dag("daily", "0 13 * * *")],
                import_errors: vec![],
            },
        );
        assert!(
            !sent(&mut m)
                .iter()
                .any(|r| matches!(r, Request::LoadToday { .. }))
        );
    }

    #[test]
    fn tab_back_to_a_fresh_today_asks_for_nothing_again() {
        let mut m = model();
        press(&mut m, KeyCode::Char('2'));
        today_answer(&mut m, true, vec![]);
        press(&mut m, KeyCode::Tab);
        m.outbox.clear();
        press(&mut m, KeyCode::Tab);
        assert!(matches!(m.nav.base(), Screen::Today { .. }));
        let reqs = sent(&mut m);
        assert!(
            !reqs.iter().any(|r| matches!(r, Request::LoadToday { .. })),
            "{reqs:?}"
        );
    }

    #[test]
    fn z_on_a_screen_opened_from_today_reloads_today_on_the_way_back() {
        let mut m = model();
        m.local_tz = "America/Toronto".parse().unwrap();
        press(&mut m, KeyCode::Char('2'));
        today_answer(&mut m, true, vec![]);
        m.nav.push(Screen::DagDetails {
            dag_id: "busy".into(),
            cursor: crate::model::GridCursor::None,
            scroll: 0,
        });
        press(&mut m, KeyCode::Char('z'));
        assert!(
            m.instances[0].today.loaded.is_none(),
            "kept the old zone's runs"
        );
        m.outbox.clear();
        press(&mut m, KeyCode::Esc);
        assert!(matches!(m.nav.base(), Screen::Today { .. }));
        let reqs = sent(&mut m);
        let from = reqs.iter().find_map(|r| match r {
            Request::LoadToday { from, .. } => Some(*from),
            _ => None,
        });
        // Midnight in Toronto
        assert_eq!(from, Some(at(5, 0)), "{reqs:?}");
    }

    /// Lets the window stay put long enough for its load to go out.
    fn settle(m: &mut Model) {
        m.now += crate::model::today::SETTLE;
        m.tick();
    }

    #[test]
    fn holding_left_loads_once_for_the_window_it_stops_on() {
        let mut m = model();
        press(&mut m, KeyCode::Char('2'));
        today_answer(&mut m, true, vec![]);
        m.outbox.clear();
        for _ in 0..5 {
            press(&mut m, KeyCode::Left);
            m.now += SignedDuration::from_millis(30);
            m.tick();
        }
        assert!(
            sent(&mut m).is_empty(),
            "nothing loads while the window moves"
        );
        settle(&mut m);
        let reqs = sent(&mut m);
        let [Request::LoadToday { from, .. }] = &reqs[..] else {
            panic!("{reqs:?}")
        };
        assert_eq!(*from, at(0, 0) - SignedDuration::from_hours(5));
        settle(&mut m);
        assert!(sent(&mut m).is_empty(), "one load per stop");
    }

    #[test]
    fn leaving_today_before_it_settles_loads_nothing_for_it() {
        let mut m = model();
        press(&mut m, KeyCode::Char('2'));
        today_answer(&mut m, true, vec![]);
        press(&mut m, KeyCode::Left);
        press(&mut m, KeyCode::Char('1'));
        m.outbox.clear();
        settle(&mut m);
        assert!(
            !sent(&mut m)
                .iter()
                .any(|r| matches!(r, Request::LoadToday { .. }))
        );
    }

    #[test]
    fn moving_inside_the_loaded_window_sends_nothing() {
        let mut m = model();
        press(&mut m, KeyCode::Char('2'));
        today_answer(&mut m, true, vec![]);
        m.outbox.clear();
        press(&mut m, KeyCode::Right);
        press(&mut m, KeyCode::Right);
        assert!(sent(&mut m).is_empty());
        let Screen::Today { start, .. } = m.nav.base() else {
            panic!()
        };
        assert_eq!(*start, at(2, 0));
        press(&mut m, KeyCode::Char('t'));
        let Screen::Today { start, .. } = m.nav.base() else {
            panic!()
        };
        assert_eq!(*start, at(0, 0));
    }

    #[test]
    fn moving_before_the_loaded_window_reloads_from_there() {
        let mut m = model();
        press(&mut m, KeyCode::Char('2'));
        today_answer(&mut m, true, vec![]);
        m.outbox.clear();
        press(&mut m, KeyCode::Left);
        settle(&mut m);
        let [
            Request::LoadToday {
                from, since: None, ..
            },
        ] = &sent(&mut m)[..]
        else {
            panic!("expected a full load")
        };
        assert_eq!(*from, at(0, 0) - SignedDuration::from_hours(1));
    }

    #[test]
    fn zooming_without_changing_the_bands_sends_nothing() {
        let mut m = model();
        press(&mut m, KeyCode::Char('2'));
        today_answer(&mut m, true, vec![]);
        m.outbox.clear();
        // Two-minute runs are a band at 5, 15 and 30 minutes, and `daily` never is
        press(&mut m, KeyCode::Char('+'));
        press(&mut m, KeyCode::Char('-'));
        press(&mut m, KeyCode::Char('-'));
        assert!(sent(&mut m).is_empty());
        let Screen::Today { cell_minutes, .. } = m.nav.base() else {
            panic!()
        };
        assert_eq!(*cell_minutes, 30);
    }

    #[test]
    fn a_band_dag_that_stops_being_one_is_fetched_whole() {
        let mut m = model();
        m.instances[0].dags = vec![dag("every10", "*/10 * * * *"), dag("daily", "0 13 * * *")];
        press(&mut m, KeyCode::Char('2'));
        let reqs = sent(&mut m);
        let [Request::LoadToday { band_dag_ids, .. }] = &reqs[..] else {
            panic!()
        };
        assert_eq!(band_dag_ids, &["every10"]);
        feed(
            &mut m,
            ResponseBody::Today {
                from: at(0, 0),
                to: None,
                at: at(9, 10),
                full: true,
                band_dag_ids: vec!["every10".into()],
                runs: vec![],
            },
        );
        press(&mut m, KeyCode::Char('+'));
        press(&mut m, KeyCode::Char('+'));
        settle(&mut m);
        let reqs = sent(&mut m);
        let Some(Request::LoadToday {
            band_dag_ids,
            other_dag_ids,
            since: None,
            ..
        }) = reqs.last()
        else {
            panic!("{reqs:?}")
        };
        assert!(band_dag_ids.is_empty(), "10 minutes is not a band at 5");
        assert_eq!(other_dag_ids, &["every10", "daily"]);
    }

    #[test]
    fn a_dag_stays_a_band_until_its_full_runs_arrive() {
        let mut m = model();
        m.instances[0].dags = vec![dag("every10", "*/10 * * * *"), dag("daily", "0 13 * * *")];
        press(&mut m, KeyCode::Char('2'));
        feed(
            &mut m,
            ResponseBody::Today {
                from: at(0, 0),
                to: None,
                at: at(9, 10),
                full: true,
                band_dag_ids: vec!["every10".into()],
                runs: vec![],
            },
        );
        press(&mut m, KeyCode::Char('+'));
        let band = |m: &Model| {
            m.today_rows_now()
                .into_iter()
                .find(|r| r.dag_id == "every10")
                .unwrap()
                .band
        };
        assert!(band(&m), "only its failed and running runs are loaded");
        feed(
            &mut m,
            ResponseBody::Today {
                from: at(0, 0),
                to: None,
                at: at(9, 11),
                full: true,
                band_dag_ids: vec![],
                runs: vec![],
            },
        );
        assert!(!band(&m), "10 minutes is not a band at 5");
    }

    fn screen_text(m: &Model) -> String {
        crate::ui::testing::render_to_string(100, 30, |f| crate::ui::render(f, m))
    }

    /// `every10` is a band at 15 minutes per cell. Its runs at 15 have loaded,
    /// and `+` has sent the full reload that 5 minutes per cell needs.
    fn zoomed_in_before_its_runs_arrive() -> Model {
        let mut m = model();
        m.instances[0].dags = vec![dag("every10", "*/10 * * * *"), dag("daily", "0 13 * * *")];
        press(&mut m, KeyCode::Char('2'));
        assert!(
            !screen_text(&m).contains("Loading runs"),
            "the header says loading… for the first load"
        );
        feed(
            &mut m,
            ResponseBody::Today {
                from: at(0, 0),
                to: None,
                at: at(9, 10),
                full: true,
                band_dag_ids: vec!["every10".into()],
                runs: vec![],
            },
        );
        press(&mut m, KeyCode::Char('+'));
        settle(&mut m);
        m
    }

    #[test]
    fn a_reload_of_the_runs_on_screen_says_loading_until_they_arrive() {
        let mut m = zoomed_in_before_its_runs_arrive();
        assert!(screen_text(&m).contains("Loading runs…"));
        let reqs = sent(&mut m);
        let Some(Request::LoadToday {
            from,
            to,
            band_dag_ids,
            since: None,
            ..
        }) = reqs.last()
        else {
            panic!("{reqs:?}")
        };
        feed(
            &mut m,
            ResponseBody::Today {
                from: *from,
                to: *to,
                at: at(9, 11),
                full: true,
                band_dag_ids: band_dag_ids.clone(),
                runs: vec![],
            },
        );
        assert!(!screen_text(&m).contains("Loading runs"));
    }

    #[test]
    fn zooming_back_before_the_reload_answers_stops_saying_loading() {
        let mut m = zoomed_in_before_its_runs_arrive();
        press(&mut m, KeyCode::Char('-'));
        settle(&mut m);
        assert!(!screen_text(&m).contains("Loading runs"));
    }

    #[test]
    fn a_failed_reload_stops_saying_loading() {
        let mut m = zoomed_in_before_its_runs_arrive();
        let reqs = sent(&mut m);
        let Some(load) = reqs.last() else {
            panic!("no reload")
        };
        feed(
            &mut m,
            ResponseBody::Error {
                request: load.key(),
                error: crate::airflow::client::ClientError::Network("down".into()),
            },
        );
        m.ui.toasts.clear();
        assert!(!screen_text(&m).contains("Loading runs"));
    }

    #[test]
    fn a_full_reload_asks_only_for_the_window_on_screen() {
        let mut m = model();
        m.instances[0].dags = vec![dag("every10", "*/10 * * * *"), dag("daily", "0 13 * * *")];
        press(&mut m, KeyCode::Char('2'));
        feed(
            &mut m,
            ResponseBody::Today {
                from: at(0, 0) - SignedDuration::from_hours(24),
                to: None,
                at: at(9, 10),
                full: true,
                band_dag_ids: vec!["every10".into()],
                runs: vec![],
            },
        );
        m.outbox.clear();
        press(&mut m, KeyCode::Char('+'));
        settle(&mut m);
        let reqs = sent(&mut m);
        let [
            Request::LoadToday {
                from, since: None, ..
            },
        ] = &reqs[..]
        else {
            panic!("{reqs:?}")
        };
        assert_eq!(*from, at(0, 0), "the day before is off screen");
    }

    #[test]
    fn a_window_in_the_past_asks_for_runs_up_to_its_end() {
        let mut m = model();
        press(&mut m, KeyCode::Char('2'));
        today_answer(&mut m, true, vec![]);
        m.outbox.clear();
        // 18 hours wide, so a day back it ends before now
        for _ in 0..24 {
            press(&mut m, KeyCode::Left);
        }
        settle(&mut m);
        let reqs = sent(&mut m);
        let [Request::LoadToday { from, to, .. }] = &reqs[..] else {
            panic!("{reqs:?}")
        };
        assert_eq!(*from, at(0, 0) - SignedDuration::from_hours(24));
        assert_eq!(*to, Some(at(18, 0) - SignedDuration::from_hours(24)));
    }

    #[test]
    fn the_runs_of_a_past_window_do_not_cover_today() {
        let mut m = model();
        press(&mut m, KeyCode::Char('2'));
        let day_before = at(0, 0) - SignedDuration::from_hours(24);
        feed(
            &mut m,
            ResponseBody::Today {
                from: day_before,
                to: Some(day_before + SignedDuration::from_hours(18)),
                at: at(9, 10),
                full: true,
                band_dag_ids: vec!["busy".into()],
                runs: vec![],
            },
        );
        m.outbox.clear();
        press(&mut m, KeyCode::Char('t'));
        let reqs = sent(&mut m);
        let [
            Request::LoadToday {
                from,
                to: None,
                since: None,
                ..
            },
        ] = &reqs[..]
        else {
            panic!("{reqs:?}")
        };
        assert_eq!(*from, at(0, 0));
    }

    #[test]
    fn an_answer_fetched_before_the_one_shown_is_dropped() {
        let mut m = model();
        press(&mut m, KeyCode::Char('2'));
        let answer = |fetched: Timestamp, runs| ResponseBody::Today {
            from: at(0, 0),
            to: None,
            at: fetched,
            full: true,
            band_dag_ids: vec!["busy".into()],
            runs,
        };
        let done = run(
            "daily",
            "d1",
            "success",
            "2026-11-28T09:00:00Z",
            Some("2026-11-28T09:05:00Z"),
        );
        feed(&mut m, answer(at(9, 10), vec![done]));
        feed(&mut m, answer(at(9, 5), vec![]));
        let t = &m.instances[0].today;
        assert_eq!(t.runs["daily"].len(), 1, "the older answer replaced it");
        assert_eq!(t.loaded.as_ref().unwrap().at, at(9, 10));
    }

    #[test]
    fn answers_replace_band_runs_and_merge_the_rest() {
        let mut m = model();
        press(&mut m, KeyCode::Char('2'));
        today_answer(
            &mut m,
            true,
            vec![
                run("busy", "b1", "running", "2026-11-28T09:08:00Z", None),
                run("daily", "d1", "running", "2026-11-28T09:00:00Z", None),
            ],
        );
        today_answer(
            &mut m,
            false,
            vec![run(
                "daily",
                "d1",
                "success",
                "2026-11-28T09:00:00Z",
                Some("2026-11-28T09:05:00Z"),
            )],
        );
        let t = &m.instances[0].today;
        assert!(
            !t.runs.contains_key("busy"),
            "the band's runs were replaced"
        );
        assert_eq!(t.runs["daily"].len(), 1);
        assert_eq!(
            t.runs["daily"][0].state,
            crate::airflow::types::RunState::Success
        );
        assert_eq!(t.loaded.as_ref().unwrap().from, at(0, 0));
    }

    #[test]
    fn up_and_down_move_the_row_cursor_and_do_not_switch_instance() {
        let mut m = model();
        press(&mut m, KeyCode::Char('2'));
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Down);
        assert!(matches!(m.nav.base(), Screen::Today { scroll_row: 1, .. }));
        press(&mut m, KeyCode::Up);
        assert!(matches!(m.nav.base(), Screen::Today { scroll_row: 0, .. }));
    }

    #[test]
    fn up_and_down_wrap_round_the_rows() {
        let mut m = model();
        press(&mut m, KeyCode::Char('2'));
        press(&mut m, KeyCode::Up);
        assert!(matches!(m.nav.base(), Screen::Today { scroll_row: 1, .. }));
        press(&mut m, KeyCode::Down);
        assert!(matches!(m.nav.base(), Screen::Today { scroll_row: 0, .. }));
    }

    #[test]
    fn g_gg_end_and_home_jump_to_the_last_and_first_rows() {
        let mut m = model();
        m.ui.vim_mode = true;
        press(&mut m, KeyCode::Char('2'));
        press(&mut m, KeyCode::Char('G'));
        assert!(matches!(m.nav.base(), Screen::Today { scroll_row: 1, .. }));
        press(&mut m, KeyCode::Char('g'));
        press(&mut m, KeyCode::Char('g'));
        assert!(matches!(m.nav.base(), Screen::Today { scroll_row: 0, .. }));
        press(&mut m, KeyCode::End);
        assert!(matches!(m.nav.base(), Screen::Today { scroll_row: 1, .. }));
        press(&mut m, KeyCode::Home);
        assert!(matches!(m.nav.base(), Screen::Today { scroll_row: 0, .. }));
    }

    #[test]
    fn vim_keys_move_hours_and_rows_only_in_vim_mode() {
        let mut m = model();
        press(&mut m, KeyCode::Char('2'));
        press(&mut m, KeyCode::Char('l'));
        press(&mut m, KeyCode::Char('j'));
        assert!(
            matches!(m.nav.base(), Screen::Today { start, scroll_row: 0, .. } if *start == at(0, 0))
        );
        m.ui.vim_mode = true;
        press(&mut m, KeyCode::Char('l'));
        press(&mut m, KeyCode::Char('j'));
        assert!(
            matches!(m.nav.base(), Screen::Today { start, scroll_row: 1, .. } if *start == at(1, 0))
        );
    }

    #[test]
    fn the_time_zone_key_still_works_on_this_screen() {
        let mut m = model();
        m.local_tz = "America/Toronto".parse().unwrap();
        press(&mut m, KeyCode::Char('2'));
        press(&mut m, KeyCode::Char('z'));
        assert_eq!(m.tz, m.local_tz);
    }

    #[test]
    fn enter_opens_the_run_under_now_with_the_cursor_on_it() {
        let mut m = model();
        press(&mut m, KeyCode::Char('2'));
        today_answer(
            &mut m,
            true,
            vec![
                run(
                    "busy",
                    "x_old",
                    "failed",
                    "2026-11-28T06:02:00Z",
                    Some("2026-11-28T06:03:00Z"),
                ),
                run("busy", "x_live", "running", "2026-11-28T09:09:00Z", None),
            ],
        );
        m.outbox.clear();
        // `busy` fills the window from the start, so it is the first row
        press(&mut m, KeyCode::Enter);
        assert!(matches!(m.nav.base(), Screen::DagDetails { dag_id, .. } if dag_id == "busy"));
        assert_eq!(m.ui.pending_run, Some(("busy".into(), "x_live".into())));
        feed(
            &mut m,
            ResponseBody::Runs {
                dag_id: "busy".into(),
                runs: vec![
                    run("busy", "x_live", "running", "2026-11-28T09:09:00Z", None),
                    run(
                        "busy",
                        "x_mid",
                        "success",
                        "2026-11-28T09:00:00Z",
                        Some("2026-11-28T09:01:00Z"),
                    ),
                ],
                made_last: Vec::new(),
            },
        );
        let Screen::DagDetails { cursor, .. } = m.nav.base() else {
            panic!()
        };
        assert_eq!(*cursor, GridCursor::Run(0));
        assert_eq!(m.ui.pending_run, None);
    }

    #[test]
    fn an_older_run_is_looked_for_page_by_page() {
        let mut m = model();
        press(&mut m, KeyCode::Char('2'));
        today_answer(
            &mut m,
            true,
            vec![run(
                "busy",
                "x_old",
                "failed",
                "2026-11-28T06:02:00Z",
                Some("2026-11-28T06:03:00Z"),
            )],
        );
        // The newest page does not hold it, so the next older page is asked for
        press(&mut m, KeyCode::Enter);
        m.outbox.clear();
        feed(
            &mut m,
            ResponseBody::Runs {
                dag_id: "busy".into(),
                runs: vec![run(
                    "busy",
                    "x_new",
                    "success",
                    "2026-11-28T09:00:00Z",
                    Some("2026-11-28T09:01:00Z"),
                )],
                made_last: Vec::new(),
            },
        );
        let reqs = sent(&mut m);
        assert!(
            reqs.iter().any(|r| matches!(
                r,
                Request::LoadRuns {
                    before: Some(_),
                    ..
                }
            )),
            "{reqs:?}"
        );
        assert!(m.ui.pending_run.is_some());
        feed(
            &mut m,
            ResponseBody::Runs {
                dag_id: "busy".into(),
                runs: vec![run(
                    "busy",
                    "x_old",
                    "failed",
                    "2026-11-28T06:02:00Z",
                    Some("2026-11-28T06:03:00Z"),
                )],
                made_last: Vec::new(),
            },
        );
        let Screen::DagDetails { cursor, .. } = m.nav.base() else {
            panic!()
        };
        assert_eq!(*cursor, GridCursor::Run(1));
        assert_eq!(m.ui.pending_run, None);
    }

    #[test]
    fn enter_on_a_dag_with_no_run_says_so() {
        let mut m = model();
        press(&mut m, KeyCode::Char('2'));
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Enter);
        assert!(matches!(m.nav.base(), Screen::Today { .. }));
        assert!(m.ui.toasts.last().unwrap().message.contains("daily"));
    }

    fn show(m: &Model, w: u16, h: u16) -> ratatui::buffer::Buffer {
        crate::ui::testing::render_to_buffer(w, h, |f| crate::ui::render(f, m))
    }

    /// The name on the highlighted row, as drawn.
    fn highlighted(m: &Model, w: u16, h: u16) -> String {
        let buf = show(m, w, h);
        let y = (5..h)
            .find(|y| {
                buf[(2, *y)]
                    .modifier
                    .contains(ratatui::style::Modifier::REVERSED)
            })
            .expect("a highlighted row");
        (2..w).map(|x| buf[(x, y)].symbol()).collect::<String>()
    }

    /// Five DAGs scheduled at different hours, at 100 columns.
    fn five() -> Model {
        let mut m = model();
        m.instances[0].dags = vec![
            dag("aaa_late_one", "0 20 * * *"),
            dag("bbb_mid_one", "0 13 * * *"),
            dag("ccc_early_one", "0 6 * * *"),
            dag("ddd_none_one", "0 23 * * *"),
            dag("eee_busy_one", "*/2 * * * *"),
        ];
        crate::ui::testing::know_zones(&mut m, "UTC");
        press(&mut m, KeyCode::Char('2'));
        feed(
            &mut m,
            ResponseBody::Today {
                from: at(0, 0),
                to: None,
                at: at(9, 10),
                full: true,
                band_dag_ids: vec!["eee_busy_one".into()],
                runs: vec![
                    run(
                        "aaa_late_one",
                        "late",
                        "success",
                        "2026-11-28T08:00:00Z",
                        Some("2026-11-28T08:05:00Z"),
                    ),
                    run(
                        "bbb_mid_one",
                        "mid",
                        "success",
                        "2026-11-28T05:00:00Z",
                        Some("2026-11-28T05:05:00Z"),
                    ),
                    run(
                        "ccc_early_one",
                        "early",
                        "success",
                        "2026-11-28T01:00:00Z",
                        Some("2026-11-28T01:05:00Z"),
                    ),
                ],
            },
        );
        m.outbox.clear();
        m
    }

    #[test]
    fn enter_opens_the_highlighted_row_whatever_its_position() {
        // Drawn order: eee (band), ccc, bbb, aaa, ddd
        let order = [
            "eee_busy_one",
            "ccc_early_one",
            "bbb_mid_one",
            "aaa_late_one",
            "ddd_none_one",
        ];
        for (n, want) in order.iter().enumerate() {
            let mut m = five();
            for _ in 0..n {
                press(&mut m, KeyCode::Down);
            }
            assert!(highlighted(&m, 100, 30).starts_with(&want[..10]), "row {n}");
            press(&mut m, KeyCode::Enter);
            match m.nav.base() {
                Screen::DagDetails { dag_id, .. } => assert_eq!(dag_id, want, "row {n}"),
                _ => assert!(
                    m.ui.toasts.last().unwrap().message.contains(want),
                    "row {n} (no run, so a toast)"
                ),
            }
        }
    }

    #[test]
    fn the_cursor_stays_on_its_dag_when_the_rows_reorder() {
        let mut m = five();
        // Move to bbb (third row), then let aaa's schedule move it ahead of bbb
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Down);
        assert!(highlighted(&m, 100, 30).starts_with("bbb_mid"));
        m.instances[0].dags[0] = dag("aaa_late_one", "0 1 * * *");
        assert!(highlighted(&m, 100, 30).starts_with("bbb_mid"));
        press(&mut m, KeyCode::Char('+'));
        assert!(highlighted(&m, 100, 30).starts_with("bbb_mid"));
        press(&mut m, KeyCode::Down);
        assert!(highlighted(&m, 100, 30).starts_with("ddd_none"));
    }

    #[test]
    fn a_selected_dag_that_is_gone_falls_back_to_the_same_row() {
        let mut m = five();
        press(&mut m, KeyCode::Down);
        m.instances[0].dags.retain(|d| d.dag_id != "ccc_early_one");
        assert!(!highlighted(&m, 100, 30).is_empty());
    }

    fn zone_requests(m: &mut Model) -> Vec<String> {
        std::mem::take(&mut m.outbox)
            .into_iter()
            .filter_map(|c| match c {
                WorkerCommand::Background {
                    request: Request::LoadDagDetails { dag_id },
                    ..
                } => Some(dag_id),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn opening_today_asks_once_for_the_details_of_cron_dags_with_no_known_zone() {
        let mut m = model();
        let mut paused = dag("paused_one", "0 13 * * *");
        paused.is_paused = true;
        let mut manual = dag("manual_one", "0 1 * * *");
        manual.schedule_interval = None;
        m.instances[0]
            .dags
            .extend([paused, manual, dag("known", "0 5 * * *")]);
        let known_details = serde_json::from_value(serde_json::json!({
            "dag_id": "known", "is_paused": false, "fileloc": "/x.py", "file_token": "t",
            "timezone": "America/Toronto",
        }))
        .unwrap();
        m.instances[0]
            .details
            .entry("known".into())
            .or_default()
            .details = Some(known_details);
        press(&mut m, KeyCode::Char('2'));
        let mut asked = zone_requests(&mut m);
        asked.sort();
        assert_eq!(asked, ["busy", "daily"]);
        // The next tick does not ask again
        let dags = m.instances[0].dags.clone();
        feed(
            &mut m,
            ResponseBody::DagList {
                dags,
                import_errors: vec![],
            },
        );
        assert!(zone_requests(&mut m).is_empty());
    }

    #[test]
    fn a_zone_lookup_dropped_by_an_instance_switch_is_asked_again() {
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a:1\n    username: u\n    password: p\n  - name: b\n    kind: airflow\n    url: http://b:1\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, crate::logic::zone::Tz::UTC);
        m.local_tz = "America/Toronto".parse().unwrap();
        m.now = at(9, 10);
        m.ui.width = 100;
        m.instances[0].dags = vec![dag("daily", "0 13 * * *")];
        m.instances[0].last_refreshed = Some(m.now);
        press(&mut m, KeyCode::Char('2'));
        assert_eq!(zone_requests(&mut m), ["daily"]);
        // Still queued in the background lane: going inactive drops it, with no answer
        m.select_instance(1);
        m.select_instance(0);
        assert_eq!(
            zone_requests(&mut m),
            ["daily"],
            "asked again on coming back"
        );
        assert_eq!(
            m.instances[0].today.zone_asked.get("daily").copied(),
            Some(1),
            "the dropped ask doesn't use up a try"
        );
    }

    #[test]
    fn zone_lookups_go_in_the_background() {
        let mut m = model();
        press(&mut m, KeyCode::Char('2'));
        let background: Vec<bool> = m
            .outbox
            .iter()
            .filter_map(|c| match c {
                WorkerCommand::Send {
                    request: Request::LoadDagDetails { .. },
                    ..
                } => Some(false),
                WorkerCommand::Background {
                    request: Request::LoadDagDetails { .. },
                    ..
                } => Some(true),
                _ => None,
            })
            .collect();
        assert!(!background.is_empty());
        assert!(background.iter().all(|b| *b), "{background:?}");
    }

    #[test]
    fn a_zone_that_arrives_turns_the_expected_bars_on() {
        let mut m = model();
        press(&mut m, KeyCode::Char('2'));
        let timeline = |m: &Model| {
            let buf = show(m, 100, 30);
            (0..30u16)
                .map(|y| {
                    (0..100u16)
                        .map(|x| buf[(x, y)].symbol())
                        .collect::<String>()
                })
                .find(|l| l.contains("daily"))
                .unwrap()
        };
        let before = timeline(&m);
        assert!(
            before.contains("13:00~") && !before.contains('░'),
            "{before}"
        );
        feed(
            &mut m,
            ResponseBody::DagDetails {
                details: Box::new(
                    serde_json::from_value(serde_json::json!({
                        "dag_id": "daily", "is_paused": false, "fileloc": "/x.py",
                        "file_token": "t", "timezone": "America/Toronto",
                        "schedule_interval": {"__type": "CronExpression", "value": "0 13 * * *"},
                    }))
                    .unwrap(),
                ),
                tasks: vec![],
            },
        );
        let after = timeline(&m);
        // 13:00 in Toronto is 18:00 UTC, which is cell 72 and off this 18 hour window,
        // so the bar is not there, and the tilde is gone
        assert!(after.contains("13:00") && !after.contains('~'), "{after}");
    }

    fn daily_details(m: &mut Model, start: &str, end: &str) {
        feed(
            m,
            ResponseBody::DagDetails {
                details: Box::new(
                    serde_json::from_value(serde_json::json!({
                        "dag_id": "daily", "is_paused": false, "fileloc": "/x.py",
                        "file_token": "t", "timezone": "UTC",
                        "schedule_interval": {"__type": "CronExpression", "value": "0 13 * * *"},
                        "next_dagrun_data_interval_start": start,
                        "next_dagrun_data_interval_end": end,
                    }))
                    .unwrap(),
                ),
                tasks: vec![],
            },
        );
    }

    #[test]
    fn a_dag_reported_as_utc_uses_the_zone_its_next_interval_fits() {
        use crate::logic::today::Zone;
        let mut m = model();
        press(&mut m, KeyCode::Char('2'));
        daily_details(
            &mut m,
            "2026-11-29T18:00:00+00:00",
            "2026-11-30T18:00:00+00:00",
        );
        assert_eq!(
            crate::model::today::zone_of(&m.instances[0], "daily", m.tz),
            Zone::Known("America/New_York".into())
        );
    }

    #[test]
    fn the_runs_loaded_for_the_week_break_a_zone_tie() {
        use crate::airflow::types::DagRun;
        use crate::logic::today::Zone;
        let run = |start: &str, end: &str| -> DagRun {
            serde_json::from_value(serde_json::json!({
                "dag_id": "daily", "dag_run_id": format!("scheduled__{start}"),
                "run_type": "scheduled", "state": "success",
                "data_interval_start": start, "data_interval_end": end,
            }))
            .unwrap()
        };
        let mut m = model();
        press(&mut m, KeyCode::Char('2'));
        feed(
            &mut m,
            ResponseBody::DagDetails {
                details: Box::new(
                    serde_json::from_value(serde_json::json!({
                        "dag_id": "daily", "is_paused": false, "fileloc": "/x.py",
                        "file_token": "t", "timezone": "UTC",
                        "schedule_interval": {"__type": "CronExpression", "value": "0 */2 * * *"},
                        "next_dagrun_data_interval_start": "2026-11-04T16:00:00+00:00",
                        "next_dagrun_data_interval_end": "2026-11-04T18:00:00+00:00",
                    }))
                    .unwrap(),
                ),
                tasks: vec![],
            },
        );
        // Every two hours in Los Angeles: even UTC hours since November 1, odd ones before
        let recent: Vec<DagRun> = (0..10)
            .map(|h| {
                let at = |k: i64| {
                    (utc_at(2026, 11, 4, 14) - jiff::SignedDuration::from_hours(2 * (h + k)))
                        .to_string()
                };
                run(&at(1), &at(0))
            })
            .collect();
        let instance = &mut m.instances[0];
        instance.recent_runs.insert("daily".into(), recent);
        instance.week.runs.insert(
            "daily".into(),
            vec![run(
                "2026-10-30T15:00:00+00:00",
                "2026-10-30T17:00:00+00:00",
            )],
        );
        // UTC fits every run since the change; Chicago and Los Angeles fit them all
        let la = named("America/Los_Angeles");
        assert_eq!(
            crate::model::today::zone_of(&m.instances[0], "daily", la),
            Zone::Known("America/Los_Angeles".into())
        );
    }

    fn utc_at(y: i32, mo: u32, d: u32, h: u32) -> Timestamp {
        instant(y, mo, d, h, 0, 0)
    }

    #[test]
    fn a_dag_whose_next_interval_fits_no_zone_is_unmatched() {
        use crate::logic::today::Zone;
        let mut m = model();
        press(&mut m, KeyCode::Char('2'));
        daily_details(
            &mut m,
            "2026-11-29T18:00:00+00:00",
            "2026-11-30T18:07:00+00:00",
        );
        assert_eq!(
            crate::model::today::zone_of(&m.instances[0], "daily", m.tz),
            Zone::Unmatched
        );
    }

    #[test]
    fn a_dag_whose_next_interval_fits_no_zone_is_not_looked_up_again() {
        let mut m = model();
        press(&mut m, KeyCode::Char('2'));
        daily_details(
            &mut m,
            "2026-11-29T18:00:00+00:00",
            "2026-11-30T18:07:00+00:00",
        );
        m.outbox.clear();
        m.send_zone_lookups(true);
        let asked = m.outbox.iter().any(|c| {
            matches!(c, WorkerCommand::Background {
                request: Request::LoadDagDetails { dag_id, .. }, ..
            } if dag_id == "daily")
        });
        assert!(!asked);
    }

    fn tick(m: &mut Model) {
        let dags = m.instances[0].dags.clone();
        feed(
            m,
            ResponseBody::DagList {
                dags,
                import_errors: vec![],
            },
        );
    }

    fn details_failed(m: &mut Model, dag_id: &str) {
        feed(
            m,
            ResponseBody::Error {
                request: crate::services::instance::RequestKey::DagDetails(dag_id.into()),
                error: crate::airflow::client::ClientError::Network("down".into()),
            },
        );
    }

    fn daily_schedule_text(m: &Model) -> String {
        let out = crate::ui::testing::render_to_string(100, 30, |f| crate::ui::render(f, m));
        out.lines()
            .find(|l| l.contains("daily"))
            .unwrap()
            .to_string()
    }

    #[test]
    fn a_failed_zone_request_is_asked_again_on_the_next_tick_not_before() {
        let mut m = model();
        press(&mut m, KeyCode::Char('2'));
        assert!(zone_requests(&mut m).contains(&"daily".to_string()));
        // Still waiting for the answer: a tick must not ask again
        tick(&mut m);
        assert!(!zone_requests(&mut m).contains(&"daily".to_string()));
        details_failed(&mut m, "daily");
        // Keys do not retry; the tick does
        press(&mut m, KeyCode::Right);
        assert!(zone_requests(&mut m).is_empty());
        tick(&mut m);
        assert!(zone_requests(&mut m).contains(&"daily".to_string()));
    }

    #[test]
    fn only_the_tick_retries_a_failed_zone_lookup_not_reentering_z_or_an_instance_switch() {
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a:1\n    username: u\n    password: p\n  - name: b\n    kind: airflow\n    url: http://b:1\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, crate::logic::zone::Tz::UTC);
        m.local_tz = "America/Toronto".parse().unwrap();
        m.now = at(9, 10);
        m.ui.width = 100;
        m.instances[0].dags = vec![dag("daily", "0 13 * * *")];
        m.instances[0].last_refreshed = Some(m.now);
        press(&mut m, KeyCode::Char('2'));
        assert_eq!(
            zone_requests(&mut m),
            ["daily"],
            "the first ask goes out at once"
        );
        details_failed(&mut m, "daily");

        press(&mut m, KeyCode::Esc);
        press(&mut m, KeyCode::Char('2'));
        assert!(zone_requests(&mut m).is_empty(), "reopening");
        press(&mut m, KeyCode::Char('z'));
        assert!(zone_requests(&mut m).is_empty(), "z");
        m.select_instance(1);
        m.select_instance(0);
        assert!(zone_requests(&mut m).is_empty(), "switching instance");

        tick(&mut m);
        assert_eq!(zone_requests(&mut m), ["daily"], "the tick retries");
    }

    #[test]
    fn after_three_failures_the_row_says_the_zone_is_not_known() {
        let mut m = model();
        press(&mut m, KeyCode::Char('2'));
        for attempt in 1..=3 {
            assert!(
                zone_requests(&mut m).contains(&"daily".to_string()),
                "attempt {attempt}"
            );
            assert!(
                daily_schedule_text(&m).contains("13:00~"),
                "loading until the last fails"
            );
            details_failed(&mut m, "daily");
            tick(&mut m);
        }
        assert!(zone_requests(&mut m).is_empty(), "no fourth attempt");
        let row = daily_schedule_text(&m);
        assert!(row.contains("13:00?") && !row.contains('░'), "{row}");
        // Nothing is asked again after leaving and coming back, and no toast was raised
        press(&mut m, KeyCode::Esc);
        press(&mut m, KeyCode::Char('2'));
        assert!(zone_requests(&mut m).is_empty());
        assert!(m.ui.toasts.is_empty());
    }

    #[test]
    fn a_success_after_a_failure_turns_the_expected_bars_on() {
        let mut m = model();
        press(&mut m, KeyCode::Char('2'));
        details_failed(&mut m, "daily");
        tick(&mut m);
        feed(
            &mut m,
            ResponseBody::DagDetails {
                details: Box::new(
                    serde_json::from_value(serde_json::json!({
                        "dag_id": "daily", "is_paused": false, "fileloc": "/x.py",
                        "file_token": "t", "timezone": "UTC",
                        "schedule_interval": {"__type": "CronExpression", "value": "0 13 * * *"},
                    }))
                    .unwrap(),
                ),
                tasks: vec![],
            },
        );
        let row = daily_schedule_text(&m);
        assert!(
            row.contains("13:00") && !row.contains('~') && !row.contains('?'),
            "{row}"
        );
        assert!(row.contains('░'), "{row}");
        press(&mut m, KeyCode::Esc);
        m.outbox.clear();
        press(&mut m, KeyCode::Char('2'));
        assert!(
            !zone_requests(&mut m).contains(&"daily".to_string()),
            "known zone is not asked again"
        );
    }

    #[test]
    fn the_marks_are_explained_on_the_screen_only_when_a_row_has_one() {
        let mut m = model();
        press(&mut m, KeyCode::Char('2'));
        let out = crate::ui::testing::render_to_string(100, 30, |f| crate::ui::render(f, &m));
        assert!(
            out.contains("~ time zone loading · ? time zone not known"),
            "{out}"
        );
        crate::ui::testing::know_zones(&mut m, "UTC");
        let out = crate::ui::testing::render_to_string(100, 30, |f| crate::ui::render(f, &m));
        assert!(!out.contains("time zone loading"), "{out}");
    }

    #[test]
    fn z_snaps_the_window_to_midnight_in_the_new_zone_and_reloads() {
        let mut m = model();
        m.local_tz = "America/Toronto".parse().unwrap();
        press(&mut m, KeyCode::Char('2'));
        today_answer(&mut m, true, vec![]);
        press(&mut m, KeyCode::Right);
        m.outbox.clear();
        press(&mut m, KeyCode::Char('z'));
        let Screen::Today { start, .. } = m.nav.base() else {
            panic!()
        };
        assert_eq!(*start, instant(2026, 11, 28, 5, 0, 0));
        let loads: Vec<_> = sent(&mut m)
            .into_iter()
            .filter(|r| matches!(r, Request::LoadToday { since: None, .. }))
            .collect();
        assert_eq!(loads.len(), 1, "one full load");
        press(&mut m, KeyCode::Char('z'));
        let Screen::Today { start, .. } = m.nav.base() else {
            panic!()
        };
        assert_eq!(*start, at(0, 0));
    }

    #[test]
    fn switching_instance_asks_the_new_one_for_its_runs() {
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a:1\n    username: u\n    password: p\n  - name: b\n    kind: airflow\n    url: http://b:1\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, crate::logic::zone::Tz::UTC);
        m.now = at(9, 10);
        m.instances[1].dags = vec![dag("other", "0 13 * * *")];
        m.nav.push(Screen::Today {
            start: at(0, 0),
            cell_minutes: 15,
            scroll_row: 3,
        });
        m.select_instance(1);
        assert!(matches!(m.nav.base(), Screen::Today { scroll_row: 0, .. }));
        let reqs: Vec<_> = m
            .outbox
            .iter()
            .filter_map(|c| match c {
                WorkerCommand::Send {
                    instance,
                    request: Request::LoadToday { .. },
                } => Some(*instance),
                _ => None,
            })
            .collect();
        assert_eq!(reqs, [1]);
    }
}
