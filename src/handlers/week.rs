use crossterm::event::KeyCode;
use jiff::Span;

use crate::handlers::keyboard::list_step;
use crate::handlers::today::show_run;
use crate::logic::cursor::{self, Step};
use crate::logic::format::day_label;
use crate::logic::week::week_days;
use crate::model::{Model, Screen, Toast};

const PAGE: usize = 10;

/// Keys of the Week tab. Returns false for a key it leaves to the global handler.
///
/// Left and Right move the day cursor and scroll the window by a day at its
/// edge; the window never goes past today. Up and Down move the row cursor.
/// Enter opens the run in the cell, or the DAG's details for a row of counts.
pub fn key(model: &mut Model, code: KeyCode) -> bool {
    let vim = model.ui.vim_mode;
    if let Some(step) = list_step(code, vim, model.ui.page(PAGE)) {
        move_row(model, step);
        return true;
    }
    model.ui.week_shown.take();
    match code {
        KeyCode::Left => move_day(model, -1),
        KeyCode::Right => move_day(model, 1),
        KeyCode::Char('h') if vim => move_day(model, -1),
        KeyCode::Char('l') if vim => move_day(model, 1),
        KeyCode::Char('t') => go_to_today(model),
        KeyCode::Tab | KeyCode::BackTab => {
            model.nav.toggle_schedule_view();
            model.load_schedule_view();
        }
        KeyCode::Enter => open_cell(model),
        KeyCode::Char('j' | 'k' | 'h' | 'l') => {}
        _ => return false,
    }
    true
}

fn move_day(model: &mut Model, by: i64) {
    let today = model.today_date();
    let days = model.week_day_count();
    let Screen::Week { end_day, back, .. } = model.nav.base_mut() else {
        return;
    };
    *back = (*back).min(days - 1);
    let target = *back as i64 - by;
    if (0..days as i64).contains(&target) {
        *back = target as usize;
        return;
    }
    if by < 0 {
        *end_day -= Span::new().days(1);
    } else if *end_day < today {
        *end_day += Span::new().days(1);
    } else {
        return;
    }
    model.note_schedule_move();
}

fn go_to_today(model: &mut Model) {
    let today = model.today_date();
    if let Screen::Week { end_day, back, .. } = model.nav.base_mut() {
        *end_day = today;
        *back = 0;
    }
    model.request_week(true);
}

fn move_row(model: &mut Model, step: Step) {
    let rows = model.shown_week_rows().unwrap_or_else(|| model.week_rows());
    if rows.is_empty() {
        return;
    }
    let to = cursor::land(model.week_cursor(&rows), rows.len(), step);
    if let Screen::Week { scroll_row, .. } = model.nav.base_mut() {
        *scroll_row = to;
    }
    model.ui.week_selected = Some(rows[to].dag_id.clone());
}

/// `z` changes the zone the days are cut in. `Model::place_schedule` has put
/// the week back on today there, and everything is loaded again for it: now
/// when the Week is on screen, else when it is next shown.
pub fn zone_changed(model: &mut Model) {
    if let Some(instance) = model.instances.get_mut(model.selected) {
        instance.week.reset_runs();
    }
    model.request_week(false);
}

fn open_cell(model: &mut Model) {
    let rows = model.week_rows();
    let Screen::Week { end_day, .. } = *model.nav.base() else {
        return;
    };
    let col = model.week_col();
    let Some(row) = rows.get(model.week_cursor(&rows)) else {
        return;
    };
    let dag_id = row.dag_id.clone();
    if row.frequent {
        model.open_details(dag_id);
        return;
    }
    match row.run_ids.get(col).cloned().flatten() {
        Some(run_id) => show_run(model, dag_id, run_id),
        None => {
            let day = day_label(week_days(end_day, model.week_day_count())[col]);
            model
                .ui
                .toasts
                .push(Toast::info(format!("{dag_id} has no run on {day}.")));
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::cache::DayCounts;
    use crate::config::Config;
    use crate::handlers::keyboard::handle_key;
    use crate::handlers::responses::apply;
    use crate::logic::zone::Tz;
    use crate::logic::zone::{date, instant, named};
    use crate::model::{Model, Screen, WorkerCommand};
    use crate::services::instance::{Request, RequestKey, Response, ResponseBody};
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
    use jiff::Timestamp;
    use jiff::civil::Date;

    fn at(d: u32, h: u32, m: u32) -> Timestamp {
        instant(2026, 11, d, h, m, 0)
    }

    fn day(d: u32) -> Date {
        date(2026, 11, d)
    }

    fn dag(id: &str, cron: Option<&str>) -> crate::airflow::types::Dag {
        serde_json::from_value(serde_json::json!({
            "dag_id": id, "is_paused": false, "fileloc": "/x.py", "file_token": "t",
            "schedule_interval": cron.map(|c| serde_json::json!({"__type": "CronExpression", "value": c})),
        }))
        .unwrap()
    }

    fn run(dag_id: &str, end: &str, state: &str) -> crate::airflow::types::DagRun {
        serde_json::from_value(serde_json::json!({
            "dag_id": dag_id, "dag_run_id": format!("{dag_id}-{end}"), "run_type": "scheduled",
            "state": state, "start_date": end, "data_interval_end": end,
        }))
        .unwrap()
    }

    /// `busy` runs every 2 minutes (counts), `daily` at 06:00 and `manual_one` has no schedule.
    /// Now is Saturday 28 November 09:10 UTC.
    fn model() -> Model {
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a:1\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, Tz::UTC);
        m.now = at(28, 9, 10);
        m.ui.width = 120;
        feed(
            &mut m,
            ResponseBody::DagList {
                dags: vec![
                    dag("busy", Some("*/2 * * * *")),
                    dag("daily", Some("0 6 * * *")),
                    dag("manual_one", None),
                ],
                import_errors: vec![],
            },
        );
        m.instances[0].last_refreshed = Some(m.now);
        crate::ui::testing::know_zones(&mut m, "UTC");
        m.outbox.clear();
        m
    }

    fn feed(m: &mut Model, body: ResponseBody) {
        apply(m, Response { instance: 0, body });
    }

    fn press(m: &mut Model, code: KeyCode) {
        handle_key(m, KeyEvent::new(code, KeyModifiers::NONE));
    }

    /// The Week loads sent since the last call. Zone lookups are left out.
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

    fn count_days(reqs: &[Request]) -> Vec<(Date, bool)> {
        let mut days: Vec<_> = reqs
            .iter()
            .filter_map(|r| match r {
                Request::LoadDayCounts {
                    day,
                    finished,
                    dag_id,
                    ..
                } => {
                    assert_eq!(dag_id, "busy");
                    Some((*day, *finished))
                }
                _ => None,
            })
            .collect();
        days.sort();
        days
    }

    fn week_loads(reqs: &[Request]) -> Vec<Request> {
        reqs.iter()
            .filter(|r| matches!(r, Request::LoadWeekRuns { .. }))
            .cloned()
            .collect()
    }

    fn open_week(m: &mut Model) {
        press(m, KeyCode::Char('2'));
        press(m, KeyCode::Tab);
        m.outbox.clear();
    }

    /// Lets the window stay put long enough for its load to go out.
    fn settle(m: &mut Model) {
        m.now += crate::model::today::SETTLE;
        m.tick();
    }

    #[test]
    fn holding_left_past_the_edge_loads_once_for_the_week_it_stops_on() {
        let mut m = model();
        open_week(&mut m);
        week_answer(&mut m, vec![]);
        for _ in 0..10 {
            press(&mut m, KeyCode::Left);
            m.now += jiff::SignedDuration::from_millis(30);
            m.tick();
        }
        assert!(
            matches!(m.nav.base(), Screen::Week { end_day, back: 6, .. } if *end_day == day(24))
        );
        assert!(
            week_loads(&sent(&mut m)).is_empty(),
            "nothing loads while it moves"
        );
        settle(&mut m);
        let reqs = sent(&mut m);
        let [Request::LoadWeekRuns { from, to, .. }] = &week_loads(&reqs)[..] else {
            panic!("{reqs:?}")
        };
        // Only the days the loaded week (22nd to 28th) doesn't cover
        assert_eq!((*from, *to), (at(18, 0, 0), at(22, 0, 0)));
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

    fn put_counts(m: &mut Model, d: u32, finished: bool) {
        feed(
            m,
            ResponseBody::DayCounts {
                dag_id: "busy".into(),
                day: day(d),
                zone: Tz::UTC,
                counts: DayCounts {
                    total: 720,
                    failed: 0,
                },
                finished,
            },
        );
    }

    fn week_answer(m: &mut Model, runs: Vec<crate::airflow::types::DagRun>) {
        let now = m.now;
        feed(
            m,
            ResponseBody::WeekRuns {
                from: at(22, 0, 0),
                to: at(29, 0, 0),
                at: now,
                runs,
            },
        );
    }

    /// The DAG ids of the first-run asks since the last call.
    fn first_run_asks(m: &mut Model) -> Vec<String> {
        std::mem::take(&mut m.outbox)
            .into_iter()
            .filter_map(|c| match c {
                WorkerCommand::Background {
                    request: Request::LoadFirstRun { dag_id },
                    ..
                } => Some(dag_id),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_dag_with_nothing_on_the_first_day_asks_for_its_first_run_once() {
        use crate::logic::week::Cell;
        let mut m = model();
        open_week(&mut m);
        let since_26 = || {
            (26..=28)
                .map(|d| run("daily", &format!("2026-11-{d}T06:00:00Z"), "success"))
                .collect::<Vec<_>>()
        };
        week_answer(&mut m, since_26());
        assert_eq!(first_run_asks(&mut m), ["daily"]);
        week_answer(&mut m, since_26());
        assert!(
            first_run_asks(&mut m).is_empty(),
            "asked again while waiting"
        );
        feed(
            &mut m,
            ResponseBody::FirstRun {
                dag_id: "daily".into(),
                since: Some(at(26, 6, 0)),
            },
        );
        let rows = m.week_rows();
        let daily = rows.iter().find(|r| r.dag_id == "daily").unwrap();
        assert_eq!(daily.cells[..4], vec![Cell::NotScheduled; 4], "{daily:?}");
        assert!(!daily.red, "{daily:?}");
        week_answer(&mut m, since_26());
        assert!(first_run_asks(&mut m).is_empty());
    }

    #[test]
    fn a_dag_that_had_never_run_is_asked_again_once_it_runs() {
        let mut m = model();
        open_week(&mut m);
        week_answer(&mut m, vec![]);
        assert_eq!(first_run_asks(&mut m), ["daily"]);
        feed(
            &mut m,
            ResponseBody::FirstRun {
                dag_id: "daily".into(),
                since: None,
            },
        );
        week_answer(&mut m, vec![]);
        assert!(first_run_asks(&mut m).is_empty());
        week_answer(
            &mut m,
            vec![run("daily", "2026-11-28T06:00:00Z", "success")],
        );
        assert_eq!(first_run_asks(&mut m), ["daily"]);
    }

    #[test]
    fn tab_on_today_opens_the_week_and_asks_for_runs_and_counts() {
        let mut m = model();
        press(&mut m, KeyCode::Char('2'));
        m.outbox.clear();
        press(&mut m, KeyCode::Tab);
        let Screen::Week { end_day, .. } = m.nav.base() else {
            panic!("{:?}", m.nav.base())
        };
        assert_eq!(*end_day, day(28));
        let reqs = sent(&mut m);
        let [Request::LoadWeekRuns { dag_ids, from, to }] = &week_loads(&reqs)[..] else {
            panic!("{reqs:?}")
        };
        assert_eq!(
            dag_ids,
            &["daily", "manual_one"],
            "never a frequent DAG's runs"
        );
        assert_eq!((*from, *to), (at(22, 0, 0), at(29, 0, 0)));
        let days = count_days(&reqs);
        assert_eq!(days.len(), 7);
        assert_eq!(days[6], (day(28), false));
        assert!(days[..6].iter().all(|(_, finished)| *finished));
    }

    #[test]
    fn tab_back_to_a_fresh_week_asks_for_nothing_again() {
        let mut m = model();
        open_week(&mut m);
        week_answer(&mut m, vec![]);
        for d in 22..=28 {
            put_counts(&mut m, d, d < 28);
        }
        press(&mut m, KeyCode::Tab);
        m.outbox.clear();
        press(&mut m, KeyCode::Tab);
        assert!(matches!(m.nav.base(), Screen::Week { .. }));
        let reqs = sent(&mut m);
        assert!(week_loads(&reqs).is_empty(), "{reqs:?}");
        assert!(count_days(&reqs).is_empty(), "{reqs:?}");
    }

    #[test]
    fn tab_on_the_week_goes_back_to_today_and_esc_leaves() {
        let mut m = model();
        open_week(&mut m);
        press(&mut m, KeyCode::Tab);
        assert!(matches!(m.nav.base(), Screen::Today { .. }));
        press(&mut m, KeyCode::Tab);
        press(&mut m, KeyCode::Esc);
        assert!(matches!(m.nav.base(), Screen::DagList { .. }));
    }

    #[test]
    fn tab_toggles_today_and_week() {
        let mut m = model();
        press(&mut m, KeyCode::Char('2'));
        assert!(matches!(m.nav.base(), Screen::Today { .. }));
        press(&mut m, KeyCode::Tab);
        assert!(matches!(m.nav.base(), Screen::Week { .. }));
        press(&mut m, KeyCode::BackTab);
        assert!(matches!(m.nav.base(), Screen::Today { .. }));
        press(&mut m, KeyCode::BackTab);
        assert!(matches!(m.nav.base(), Screen::Week { .. }));
        press(&mut m, KeyCode::Tab);
        assert!(matches!(m.nav.base(), Screen::Today { .. }));
    }

    #[test]
    fn finished_days_come_from_cache() {
        let mut m = model();
        for d in 22..=27 {
            put_counts(&mut m, d, true);
        }
        press(&mut m, KeyCode::Char('2'));
        press(&mut m, KeyCode::Tab);
        let days = count_days(&sent(&mut m));
        assert_eq!(days, [(day(28), false)], "only today is asked for");
    }

    #[test]
    fn a_day_that_ended_less_than_two_hours_ago_is_asked_for_again() {
        let mut m = model();
        m.now = at(28, 1, 30);
        for d in 22..=27 {
            put_counts(&mut m, d, d < 27);
        }
        press(&mut m, KeyCode::Char('2'));
        press(&mut m, KeyCode::Tab);
        let days = count_days(&sent(&mut m));
        assert_eq!(days, [(day(27), false), (day(28), false)]);
        // Two hours after midnight it is settled and is asked for one last time
        m.now = at(28, 2, 0);
        tick(&mut m);
        assert_eq!(
            count_days(&sent(&mut m)),
            [(day(27), true), (day(28), false)]
        );
        put_counts(&mut m, 27, true);
        tick(&mut m);
        assert_eq!(count_days(&sent(&mut m)), [(day(28), false)]);
    }

    #[test]
    fn the_tick_asks_again_for_runs_and_unfinished_days_only_while_the_week_is_open() {
        let mut m = model();
        open_week(&mut m);
        for d in 22..=27 {
            put_counts(&mut m, d, true);
        }
        put_counts(&mut m, 28, false);
        tick(&mut m);
        let reqs = sent(&mut m);
        assert!(
            reqs.iter()
                .any(|r| matches!(r, Request::LoadWeekRuns { .. }))
        );
        assert_eq!(count_days(&reqs), [(day(28), false)]);
        press(&mut m, KeyCode::Esc);
        m.outbox.clear();
        tick(&mut m);
        assert!(!sent(&mut m).iter().any(|r| matches!(
            r,
            Request::LoadWeekRuns { .. } | Request::LoadDayCounts { .. }
        )));
    }

    #[test]
    fn a_finished_answer_is_kept_by_zone() {
        let mut m = model();
        put_counts(&mut m, 25, true);
        let entry = &m.instances[0].week.counts[&("busy".to_string(), Tz::UTC, day(25))];
        assert!(entry.finished);
        assert_eq!(entry.counts.total, 720);
    }

    #[test]
    fn left_at_the_edge_moves_the_window_and_asks_only_for_what_is_missing() {
        let mut m = model();
        open_week(&mut m);
        week_answer(&mut m, vec![]);
        for d in 22..=28 {
            put_counts(&mut m, d, d < 28);
        }
        press(&mut m, KeyCode::Left);
        assert!(
            matches!(m.nav.base(), Screen::Week { end_day, back: 1, .. } if *end_day == day(28))
        );
        assert!(
            sent(&mut m).is_empty(),
            "the cursor moved inside the window"
        );
        for _ in 0..5 {
            press(&mut m, KeyCode::Left);
        }
        assert!(
            matches!(m.nav.base(), Screen::Week { end_day, back: 6, .. } if *end_day == day(28))
        );
        press(&mut m, KeyCode::Left);
        assert!(
            matches!(m.nav.base(), Screen::Week { end_day, back: 6, .. } if *end_day == day(27))
        );
        settle(&mut m);
        let reqs = sent(&mut m);
        assert_eq!(count_days(&reqs), [(day(21), true)]);
        let [Request::LoadWeekRuns { from, to, .. }] = &week_loads(&reqs)[..] else {
            panic!("{reqs:?}")
        };
        assert_eq!((*from, *to), (at(21, 0, 0), at(22, 0, 0)));
        let now = m.now;
        feed(
            &mut m,
            ResponseBody::WeekRuns {
                from: at(21, 0, 0),
                to: at(22, 0, 0),
                at: now,
                runs: vec![],
            },
        );
        press(&mut m, KeyCode::Right);
        assert!(sent(&mut m).is_empty(), "the loaded window covers it");
        press(&mut m, KeyCode::Char('t'));
        assert!(
            matches!(m.nav.base(), Screen::Week { end_day, back: 0, .. } if *end_day == day(28))
        );
        let reqs = sent(&mut m);
        assert!(count_days(&reqs).is_empty(), "every day is known");
        assert!(
            week_loads(&reqs).is_empty(),
            "this week is still loaded: {reqs:?}"
        );
    }

    #[test]
    fn one_day_past_the_edge_asks_for_that_day_and_a_seen_week_asks_nothing() {
        let mut m = model();
        open_week(&mut m);
        week_answer(&mut m, vec![]);
        for _ in 0..7 {
            press(&mut m, KeyCode::Left);
        }
        settle(&mut m);
        let reqs = sent(&mut m);
        let [Request::LoadWeekRuns { from, to, .. }] = &week_loads(&reqs)[..] else {
            panic!("{reqs:?}")
        };
        assert_eq!((*from, *to), (at(21, 0, 0), at(22, 0, 0)));
        assert_eq!(
            changes_since(&reqs),
            None,
            "a key press asks for no changes"
        );
        let now = m.now;
        feed(
            &mut m,
            ResponseBody::WeekRuns {
                from: at(21, 0, 0),
                to: at(22, 0, 0),
                at: now,
                runs: vec![],
            },
        );
        for _ in 0..7 {
            press(&mut m, KeyCode::Right);
        }
        settle(&mut m);
        assert!(
            week_loads(&sent(&mut m)).is_empty(),
            "the week was loaded already"
        );
    }

    #[test]
    fn a_late_answer_still_counts_and_a_newer_copy_of_a_run_replaces_it() {
        let mut m = model();
        open_week(&mut m);
        week_answer(
            &mut m,
            vec![run("daily", "2026-11-27T06:00:00Z", "running")],
        );
        let now = m.now;
        feed(
            &mut m,
            ResponseBody::WeekRuns {
                from: at(15, 0, 0),
                to: at(22, 0, 0),
                at: now,
                runs: vec![],
            },
        );
        assert!(m.instances[0].week.covers(at(15, 0, 0), at(29, 0, 0)));
        week_answer(
            &mut m,
            vec![run("daily", "2026-11-27T06:00:00Z", "success")],
        );
        let runs = &m.instances[0].week.runs["daily"];
        assert_eq!(runs.len(), 1, "{runs:?}");
        assert_eq!(runs[0].state, crate::airflow::types::RunState::Success);
    }

    #[test]
    fn once_synced_a_refresh_asks_only_for_changes() {
        let mut m = model();
        open_week(&mut m);
        week_answer(&mut m, vec![]);
        let synced = m.now;
        m.now += jiff::SignedDuration::from_secs(15);
        tick(&mut m);
        let reqs = sent(&mut m);
        assert!(week_loads(&reqs).is_empty(), "{reqs:?}");
        let changes: Vec<_> = reqs
            .iter()
            .filter_map(|r| match r {
                Request::LoadWeekChanges { dag_ids, since } => Some((*since, dag_ids.clone())),
                _ => None,
            })
            .collect();
        assert_eq!(changes.len(), 1, "{reqs:?}");
        assert_eq!(changes[0].0, synced - crate::model::week::SYNC_OVERLAP);
        assert!(changes[0].1.contains(&"daily".to_string()));
    }

    fn changes_since(reqs: &[Request]) -> Option<Timestamp> {
        reqs.iter().find_map(|r| match r {
            Request::LoadWeekChanges { since, .. } => Some(*since),
            _ => None,
        })
    }

    #[test]
    fn before_any_answer_a_refresh_loads_the_window_and_no_changes() {
        let mut m = model();
        open_week(&mut m);
        tick(&mut m);
        let reqs = sent(&mut m);
        let [Request::LoadWeekRuns { from, to, .. }] = &week_loads(&reqs)[..] else {
            panic!("{reqs:?}")
        };
        assert_eq!((*from, *to), (at(22, 0, 0), at(29, 0, 0)));
        assert_eq!(changes_since(&reqs), None);
    }

    #[test]
    fn a_refresh_fills_gaps_and_asks_for_changes_since_the_oldest_fetch() {
        let mut m = model();
        open_week(&mut m);
        let fetched = m.now - jiff::SignedDuration::from_mins(1);
        feed(
            &mut m,
            ResponseBody::WeekRuns {
                from: at(8, 0, 0),
                to: at(15, 0, 0),
                at: fetched,
                runs: vec![],
            },
        );
        tick(&mut m);
        let reqs = sent(&mut m);
        let [Request::LoadWeekRuns { from, to, .. }] = &week_loads(&reqs)[..] else {
            panic!("{reqs:?}")
        };
        assert_eq!((*from, *to), (at(22, 0, 0), at(29, 0, 0)));
        assert_eq!(
            changes_since(&reqs),
            Some(fetched - crate::model::week::SYNC_OVERLAP)
        );
    }

    #[test]
    fn an_answer_that_lands_late_keeps_the_sync_point_at_its_fetch_time() {
        let mut m = model();
        open_week(&mut m);
        week_answer(
            &mut m,
            vec![run("daily", "2026-11-28T06:00:00Z", "running")],
        );
        m.now += jiff::SignedDuration::from_secs(15);
        tick(&mut m);
        let since = changes_since(&sent(&mut m)).unwrap();
        let fetched = m.now;
        // The lid closed: the answer lands at 09:30
        m.now = at(28, 9, 30);
        feed(
            &mut m,
            ResponseBody::WeekChanges {
                since,
                at: fetched,
                runs: vec![run("daily", "2026-11-28T06:00:00Z", "running")],
            },
        );
        m.now += jiff::SignedDuration::from_secs(15);
        tick(&mut m);
        assert_eq!(
            changes_since(&sent(&mut m)),
            Some(fetched - crate::model::week::SYNC_OVERLAP)
        );
    }

    #[test]
    fn a_late_older_copy_pulls_the_sync_point_back_so_the_next_sync_fetches_it_again() {
        let mut m = model();
        open_week(&mut m);
        week_answer(&mut m, vec![]);
        let since = m.now - crate::model::week::SYNC_OVERLAP;
        let gap_fetched = m.now + jiff::SignedDuration::from_secs(10);
        let sync_fetched = m.now + jiff::SignedDuration::from_secs(20);
        m.now += jiff::SignedDuration::from_secs(30);
        feed(
            &mut m,
            ResponseBody::WeekChanges {
                since,
                at: sync_fetched,
                runs: vec![run("daily", "2026-11-21T06:00:00Z", "success")],
            },
        );
        feed(
            &mut m,
            ResponseBody::WeekRuns {
                from: at(21, 0, 0),
                to: at(22, 0, 0),
                at: gap_fetched,
                runs: vec![run("daily", "2026-11-21T06:00:00Z", "running")],
            },
        );
        assert_eq!(m.instances[0].week.synced_at, Some(gap_fetched));
        m.now += jiff::SignedDuration::from_secs(15);
        tick(&mut m);
        assert_eq!(
            changes_since(&sent(&mut m)),
            Some(gap_fetched - crate::model::week::SYNC_OVERLAP)
        );
    }

    #[test]
    fn a_window_that_reaches_now_never_moves_the_sync_point_forward() {
        let mut m = model();
        m.now = at(28, 23, 40);
        open_week(&mut m);
        week_answer(&mut m, vec![]);
        m.now = at(29, 0, 5);
        press(&mut m, KeyCode::Char('t'));
        let _ = sent(&mut m);
        let now = m.now;
        feed(
            &mut m,
            ResponseBody::WeekRuns {
                from: at(29, 0, 0),
                to: at(30, 0, 0),
                at: now,
                runs: vec![],
            },
        );
        tick(&mut m);
        assert_eq!(
            changes_since(&sent(&mut m)),
            Some(at(28, 23, 40) - crate::model::week::SYNC_OVERLAP)
        );
    }

    #[test]
    fn a_change_replaces_the_run_on_its_old_day_and_moves_the_sync_point() {
        let mut m = model();
        open_week(&mut m);
        week_answer(&mut m, vec![run("daily", "2026-11-26T06:00:00Z", "failed")]);
        let since = m.now - crate::model::week::SYNC_OVERLAP;
        m.now += jiff::SignedDuration::from_mins(1);
        let now = m.now;
        feed(
            &mut m,
            ResponseBody::WeekChanges {
                since,
                at: now,
                runs: vec![run("daily", "2026-11-26T06:00:00Z", "success")],
            },
        );
        let week = &m.instances[0].week;
        assert_eq!(week.runs["daily"].len(), 1);
        assert_eq!(
            week.runs["daily"][0].state,
            crate::airflow::types::RunState::Success
        );
        assert_eq!(week.synced_at, Some(m.now));
        assert_eq!(
            week.covered,
            [(at(22, 0, 0), at(29, 0, 0))],
            "changes add no coverage"
        );
    }

    #[test]
    fn a_rerun_in_an_old_week_changes_that_days_cell() {
        let mut m = model();
        open_week(&mut m);
        week_answer(&mut m, vec![]);
        // Six steps to the edge, seven more back: the week of the 15th to the 21st
        for _ in 0..13 {
            press(&mut m, KeyCode::Left);
        }
        settle(&mut m);
        let _ = sent(&mut m);
        let now = m.now;
        feed(
            &mut m,
            ResponseBody::WeekRuns {
                from: at(15, 0, 0),
                to: at(22, 0, 0),
                at: now,
                runs: vec![run("daily", "2026-11-18T06:00:00Z", "failed")],
            },
        );
        let cell = |m: &Model| {
            let rows = m.week_rows();
            let row = rows.iter().find(|r| r.dag_id == "daily").unwrap();
            row.cells[3].clone()
        };
        assert!(
            matches!(cell(&m), crate::logic::week::Cell::Failed(_)),
            "{:?}",
            cell(&m)
        );
        let since = m.instances[0].week.synced_at.unwrap() - crate::model::week::SYNC_OVERLAP;
        m.now += jiff::SignedDuration::from_mins(2);
        let now = m.now;
        feed(
            &mut m,
            ResponseBody::WeekChanges {
                since,
                at: now,
                runs: vec![run("daily", "2026-11-18T06:00:00Z", "success")],
            },
        );
        assert!(
            matches!(cell(&m), crate::logic::week::Cell::OnTime(_)),
            "{:?}",
            cell(&m)
        );
    }

    #[test]
    fn right_stops_at_today() {
        let mut m = model();
        open_week(&mut m);
        for _ in 0..3 {
            press(&mut m, KeyCode::Right);
        }
        assert!(
            matches!(m.nav.base(), Screen::Week { end_day, back: 0, .. } if *end_day == day(28))
        );
    }

    #[test]
    fn z_snaps_to_today_in_the_new_zone_and_reloads_with_that_zone() {
        let mut m = model();
        m.local_tz = "America/Toronto".parse().unwrap();
        m.now = at(28, 1, 0);
        open_week(&mut m);
        week_answer(&mut m, vec![]);
        for _ in 0..7 {
            press(&mut m, KeyCode::Left);
        }
        m.outbox.clear();
        press(&mut m, KeyCode::Char('z'));
        // 01:00 UTC is still the 27th in Toronto
        let Screen::Week { end_day, back, .. } = m.nav.base() else {
            panic!()
        };
        assert_eq!((*end_day, *back), (day(27), 0));
        let reqs = sent(&mut m);
        let zones: Vec<Tz> = reqs
            .iter()
            .filter_map(|r| match r {
                Request::LoadDayCounts { zone, .. } => Some(*zone),
                _ => None,
            })
            .collect();
        assert_eq!(zones.len(), 7);
        assert!(zones.iter().all(|z| *z == m.local_tz));
        let [Request::LoadWeekRuns { from, to, .. }] = &week_loads(&reqs)[..] else {
            panic!("{reqs:?}")
        };
        assert_eq!(*from, at(21, 5, 0));
        assert_eq!(*to, at(28, 5, 0));
        press(&mut m, KeyCode::Char('z'));
        assert!(matches!(m.nav.base(), Screen::Week { end_day, .. } if *end_day == day(28)));
    }

    #[test]
    fn z_on_a_screen_opened_from_the_week_reloads_the_week_on_the_way_back() {
        let mut m = model();
        m.local_tz = "America/Toronto".parse().unwrap();
        open_week(&mut m);
        week_answer(&mut m, vec![]);
        m.nav.push(Screen::DagDetails {
            dag_id: "daily".into(),
            cursor: crate::model::GridCursor::None,
            scroll: 0,
        });
        press(&mut m, KeyCode::Char('z'));
        assert!(
            m.instances[0].week.covered.is_empty(),
            "kept the old zone's runs"
        );
        m.outbox.clear();
        press(&mut m, KeyCode::Esc);
        assert!(matches!(m.nav.base(), Screen::Week { .. }));
        let reqs = sent(&mut m);
        let [Request::LoadWeekRuns { from, .. }] = &week_loads(&reqs)[..] else {
            panic!("{reqs:?}")
        };
        // Midnight on the 22nd in Toronto
        assert_eq!(*from, at(22, 5, 0));
    }

    #[test]
    fn an_answer_for_another_window_is_kept_and_merged() {
        let mut m = model();
        open_week(&mut m);
        let now = m.now;
        feed(
            &mut m,
            ResponseBody::WeekRuns {
                from: at(20, 0, 0),
                to: at(27, 0, 0),
                at: now,
                runs: vec![run("daily", "2026-11-26T06:00:00Z", "success")],
            },
        );
        assert_eq!(m.instances[0].week.covered, [(at(20, 0, 0), at(27, 0, 0))]);
        week_answer(
            &mut m,
            vec![run("daily", "2026-11-26T06:00:00Z", "success")],
        );
        assert_eq!(m.instances[0].week.runs["daily"].len(), 1);
        assert_eq!(m.instances[0].week.covered, [(at(20, 0, 0), at(29, 0, 0))]);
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
    fn zone_lookups_go_out_on_open_and_are_retried_only_by_the_tick() {
        let mut m = model();
        m.instances[0].details.clear();
        press(&mut m, KeyCode::Char('2'));
        zone_requests(&mut m);
        press(&mut m, KeyCode::Tab);
        // Today already asked: the week does not ask a second time
        assert!(zone_requests(&mut m).is_empty());
        feed(
            &mut m,
            ResponseBody::Error {
                request: RequestKey::DagDetails("daily".into()),
                error: crate::airflow::client::ClientError::Network("x".into()),
            },
        );
        press(&mut m, KeyCode::Left);
        assert!(zone_requests(&mut m).is_empty(), "keys do not retry");
        tick(&mut m);
        assert!(zone_requests(&mut m).contains(&"daily".to_string()));
    }

    #[test]
    fn enter_on_a_run_cell_opens_that_run_and_on_a_frequent_row_the_details() {
        let mut m = model();
        open_week(&mut m);
        week_answer(
            &mut m,
            vec![
                run("daily", "2026-11-27T06:00:00Z", "failed"),
                run("daily", "2026-11-28T06:00:00Z", "success"),
            ],
        );
        // Rows: busy (frequent), daily, manual_one. Down to daily, one day back
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Left);
        press(&mut m, KeyCode::Enter);
        assert!(
            matches!(m.nav.base(), Screen::DagDetails { dag_id, .. } if dag_id == "daily"),
            "{:?}",
            m.nav.base()
        );
        assert_eq!(
            m.ui.pending_run,
            Some(("daily".into(), "daily-2026-11-27T06:00:00Z".into()))
        );
        press(&mut m, KeyCode::Esc);
        assert!(matches!(m.nav.base(), Screen::Week { .. }));
        // The frequent row opens its details
        press(&mut m, KeyCode::Up);
        press(&mut m, KeyCode::Enter);
        assert!(matches!(m.nav.base(), Screen::DagDetails { dag_id, .. } if dag_id == "busy"));
        assert_eq!(m.ui.pending_run, None);
    }

    #[test]
    fn enter_on_a_day_with_no_run_says_so() {
        let mut m = model();
        open_week(&mut m);
        week_answer(&mut m, vec![]);
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Enter);
        assert!(matches!(m.nav.base(), Screen::Week { .. }));
        let toast = &m.ui.toasts.last().unwrap().message;
        assert_eq!(toast, "daily has no run on Sat 28.");
    }

    #[test]
    fn switching_instance_reloads_the_week() {
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a:1\n    username: u\n    password: p\n  - name: b\n    kind: airflow\n    url: http://b:1\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, Tz::UTC);
        m.now = at(28, 9, 10);
        m.instances[1].dags = vec![dag("other", Some("0 13 * * *"))];
        m.nav.push(Screen::Week {
            end_day: day(28),
            back: 4,
            scroll_row: 3,
        });
        m.select_instance(1);
        assert!(matches!(
            m.nav.base(),
            Screen::Week {
                scroll_row: 0,
                back: 4,
                ..
            }
        ));
        let to: Vec<_> = m
            .outbox
            .iter()
            .filter_map(|c| match c {
                WorkerCommand::Send {
                    instance,
                    request: Request::LoadWeekRuns { .. },
                } => Some(*instance),
                _ => None,
            })
            .collect();
        assert_eq!(to, [1]);
    }

    fn draw(m: &Model) {
        crate::ui::testing::render_to_buffer(120, 30, |f| crate::ui::render(f, m));
    }

    fn on_week() -> Model {
        let mut m = model();
        press(&mut m, KeyCode::Char('2'));
        press(&mut m, KeyCode::Tab);
        m
    }

    fn week_row(m: &Model) -> usize {
        match m.nav.base() {
            Screen::Week { scroll_row, .. } => *scroll_row,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn up_and_down_wrap_round_the_rows() {
        let mut m = on_week();
        let last = m.week_rows().len() - 1;
        assert!(last > 0);
        press(&mut m, KeyCode::Up);
        assert_eq!(week_row(&m), last);
        press(&mut m, KeyCode::Down);
        assert_eq!(week_row(&m), 0);
    }

    #[test]
    fn g_and_gg_jump_and_keep_the_rows_on_screen() {
        let mut m = on_week();
        m.ui.vim_mode = true;
        draw(&m);
        let last = m.week_rows().len() - 1;
        press(&mut m, KeyCode::Char('G'));
        assert_eq!(week_row(&m), last);
        press(&mut m, KeyCode::Char('g'));
        press(&mut m, KeyCode::Char('g'));
        assert_eq!(week_row(&m), 0);
        assert!(m.shown_week_rows().is_some());
    }

    #[test]
    fn the_cursor_moves_over_the_rows_on_screen() {
        let mut m = on_week();
        draw(&m);
        let shown = m.week_rows();
        // A DAG the frame on screen does not show yet
        m.instances[0].dags.push(dag("early", Some("0 1 * * *")));
        let fresh = m.week_rows();
        assert_ne!(fresh[1].dag_id, shown[1].dag_id);
        press(&mut m, KeyCode::Down);
        assert_eq!(
            m.ui.week_selected.as_deref(),
            Some(shown[1].dag_id.as_str())
        );
    }

    #[test]
    fn a_response_drops_the_rows_on_screen() {
        let mut m = on_week();
        draw(&m);
        let mut dags = m.instances[0].dags.clone();
        dags.push(dag("early", Some("0 1 * * *")));
        feed(
            &mut m,
            ResponseBody::DagList {
                dags,
                import_errors: vec![],
            },
        );
        let fresh = m.week_rows();
        press(&mut m, KeyCode::Down);
        assert_eq!(
            m.ui.week_selected.as_deref(),
            Some(fresh[1].dag_id.as_str())
        );
    }

    #[test]
    fn only_a_row_move_keeps_the_rows_on_screen() {
        let mut m = on_week();
        draw(&m);
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::PageUp);
        assert!(m.shown_week_rows().is_some());
        press(&mut m, KeyCode::Char('t'));
        assert!(m.shown_week_rows().is_none());
    }

    #[test]
    fn rows_drawn_for_another_zone_week_or_instance_are_not_reused() {
        let mut m = on_week();
        draw(&m);
        assert!(m.shown_week_rows().is_some());
        m.tz = named("America/Toronto");
        assert!(m.shown_week_rows().is_none());
        m.tz = Tz::UTC;
        if let Screen::Week { end_day, .. } = m.nav.base_mut() {
            *end_day = day(21);
        }
        assert!(m.shown_week_rows().is_none());
        if let Screen::Week { end_day, .. } = m.nav.base_mut() {
            *end_day = day(28);
        }
        assert!(m.shown_week_rows().is_some());
        m.selected = 1;
        assert!(m.shown_week_rows().is_none());
    }

    #[test]
    fn expected_counts_are_kept_one_per_day_and_today_moves_by_the_minute() {
        let mut m = on_week();
        for d in 22..=28 {
            feed(
                &mut m,
                ResponseBody::DayCounts {
                    dag_id: "busy".into(),
                    day: day(d),
                    zone: Tz::UTC,
                    counts: DayCounts {
                        total: 700,
                        failed: 0,
                    },
                    finished: d < 28,
                },
            );
        }
        let busy = crate::logic::schedule::parse_schedule(
            Some(&crate::airflow::types::ScheduleInterval::Cron(
                "*/2 * * * *".into(),
            )),
            None,
            Some("UTC"),
        );
        let today = |m: &Model| {
            m.instances[0]
                .week
                .expected
                .borrow()
                .get(&(busy.clone(), at(28, 0, 0)))
                .copied()
        };
        let kept = |m: &Model| m.instances[0].week.expected.borrow().len();
        m.now = at(28, 9, 10) + jiff::SignedDuration::from_secs(5);
        let first = m.week_rows();
        assert_eq!(kept(&m), 7);
        let count = |to| crate::logic::week::expected_count(&busy, at(28, 0, 0), to);
        assert_eq!(today(&m), Some((at(28, 9, 11), count(at(28, 9, 11)))));
        m.now = at(28, 9, 10) + jiff::SignedDuration::from_secs(45);
        assert_eq!(m.week_rows(), first);
        m.now = at(28, 9, 11) + jiff::SignedDuration::from_secs(5);
        m.week_rows();
        assert_eq!(kept(&m), 7);
        assert_eq!(today(&m), Some((at(28, 9, 12), count(at(28, 9, 12)))));
    }

    fn day_under_cursor(m: &Model) -> Date {
        let Screen::Week { end_day, .. } = m.nav.base() else {
            panic!("not on Week");
        };
        crate::logic::week::week_days(*end_day, m.week_day_count())[m.week_col()]
    }

    #[test]
    fn a_wide_screen_shows_and_loads_more_days() {
        let mut m = model();
        m.ui.box_width = 300;
        press(&mut m, KeyCode::Char('2'));
        press(&mut m, KeyCode::Tab);
        let reqs = sent(&mut m);
        assert!(
            reqs.iter()
                .any(|r| matches!(r, Request::LoadWeekRuns { from, .. } if *from == at(6, 0, 0))),
            "{reqs:?}"
        );
        assert_eq!(m.week_rows()[0].cells.len(), 23);
        assert_eq!(day_under_cursor(&m), day(28));
    }

    #[test]
    fn the_cursor_keeps_its_day_when_the_screen_widens() {
        let mut m = on_week();
        press(&mut m, KeyCode::Left);
        press(&mut m, KeyCode::Left);
        assert_eq!(day_under_cursor(&m), day(26));
        m.ui.box_width = 300;
        assert_eq!(day_under_cursor(&m), day(26));
        m.ui.box_width = 120;
        assert_eq!(day_under_cursor(&m), day(26));
    }

    #[test]
    fn left_past_the_oldest_day_moves_a_wide_window_by_a_day() {
        let mut m = model();
        m.ui.box_width = 300;
        press(&mut m, KeyCode::Char('2'));
        press(&mut m, KeyCode::Tab);
        for _ in 0..22 {
            press(&mut m, KeyCode::Left);
        }
        assert_eq!(day_under_cursor(&m), day(6));
        press(&mut m, KeyCode::Left);
        assert_eq!(day_under_cursor(&m), day(5));
        assert!(matches!(m.nav.base(), Screen::Week { end_day, .. } if *end_day == day(27)));
    }

    #[test]
    fn a_cursor_past_the_oldest_day_after_a_narrowing_sits_on_the_oldest() {
        let mut m = model();
        m.ui.box_width = 300;
        press(&mut m, KeyCode::Char('2'));
        press(&mut m, KeyCode::Tab);
        for _ in 0..20 {
            press(&mut m, KeyCode::Left);
        }
        m.ui.box_width = 120;
        assert_eq!(day_under_cursor(&m), day(22));
    }

    #[test]
    fn widening_the_screen_loads_the_new_days_once_it_settles() {
        let mut m = on_week();
        m.outbox.clear();
        m.set_box_width(120);
        assert!(m.ui.schedule_moved_at.is_none());
        m.set_box_width(300);
        m.tick_schedule();
        assert!(sent(&mut m).is_empty(), "loads before it settles");
        m.now += jiff::SignedDuration::from_secs(1);
        m.tick_schedule();
        let reqs = sent(&mut m);
        assert!(
            reqs.iter()
                .any(|r| matches!(r, Request::LoadWeekRuns { from, .. } if *from == at(6, 0, 0))),
            "{reqs:?}"
        );
    }

    #[test]
    fn the_day_count_comes_from_the_box_not_the_screen() {
        let mut m = on_week();
        m.ui.box_width = 300;
        m.ui.width = 60;
        assert_eq!(m.week_day_count(), 23);
    }

    #[test]
    fn day_counts_ask_for_the_newest_week_first_and_the_rest_in_the_background() {
        let mut m = model();
        m.ui.box_width = 300;
        press(&mut m, KeyCode::Char('2'));
        press(&mut m, KeyCode::Tab);
        let counted = |background: bool| -> Vec<Date> {
            m.outbox
                .iter()
                .filter_map(|c| match c {
                    WorkerCommand::Send {
                        request: Request::LoadDayCounts { day, .. },
                        ..
                    } if !background => Some(*day),
                    WorkerCommand::Background {
                        request: Request::LoadDayCounts { day, .. },
                        ..
                    } if background => Some(*day),
                    _ => None,
                })
                .collect()
        };
        assert_eq!(counted(false), (22..=28).rev().map(day).collect::<Vec<_>>());
        assert_eq!(counted(true), (6..=21).rev().map(day).collect::<Vec<_>>());
    }
}
