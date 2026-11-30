//! Keys of the details screen below the grid: the panel, its tries, and the overlays.

use crossterm::event::KeyCode;

use crate::logic::secrets::should_hide;
use crate::model::{Model, Overlay, Toast};

/// Rows the panel scrolls per page key.
const PANEL_PAGE: usize = 5;
const OVERLAY_PAGE: usize = 10;

fn panel_page(model: &Model) -> isize {
    model.ui.page(PANEL_PAGE) as isize
}

/// A key on the details screen that belongs to the panel, its tries or an overlay.
pub fn key(model: &mut Model, code: KeyCode) {
    match code {
        KeyCode::Enter => enter(model),
        KeyCode::PageUp => scroll(&model.ui.panel_scroll, -panel_page(model)),
        KeyCode::PageDown => scroll(&model.ui.panel_scroll, panel_page(model)),
        KeyCode::Char('R') => open_for_ti(model, Overlay::Rendered { selected: 0 }),
        KeyCode::Char('X') => open_for_ti(model, Overlay::Xcom { selected: 0 }),
        KeyCode::Char('E') => open(model, Overlay::Events),
        KeyCode::Char('[') => step_try(model, -1),
        KeyCode::Char(']') => step_try(model, 1),
        _ => {}
    }
}

fn scroll(at: &std::cell::Cell<usize>, by: isize) {
    at.set(at.get().saturating_add_signed(by));
}

fn open(model: &mut Model, overlay: Overlay) {
    model.ui.overlay_scroll.set(0);
    model.ui.overlay = Some(overlay);
    model.request_overlay();
}

/// Opens an overlay that shows one task instance. A mapped cell needs one of its instances picked first.
fn open_for_ti(model: &mut Model, overlay: Overlay) {
    match model.selected_ti() {
        None => model
            .ui
            .toasts
            .push(Toast::info("Select a task instance first.")),
        Some(sel) if sel.mapped_summary => model.ui.toasts.push(Toast::info(
            "Pick one instance first: press Enter on the mapped cell.",
        )),
        Some(_) => {
            model.request_panel();
            open(model, overlay);
        }
    }
}

fn enter(model: &mut Model) {
    let Some(sel) = model.selected_ti() else {
        return;
    };
    let mapped = sel.mapped_summary || model.ui.mapped_pick.is_some();
    if !mapped {
        model.request_panel();
        return;
    }
    let at = model
        .ui
        .mapped_pick
        .and_then(|pick| {
            model
                .mapped_instances()
                .iter()
                .position(|t| t.map_index == pick)
        })
        .unwrap_or(0);
    open(model, Overlay::Mapped { selected: at });
}

fn step_try(model: &mut Model, delta: i32) {
    let Some(sel) = model.selected_ti() else {
        return;
    };
    if sel.mapped_summary {
        model.ui.toasts.push(Toast::info(
            "Pick one instance first: press Enter on the mapped cell.",
        ));
        return;
    }
    let id = crate::model::TiId::of(&sel.key);
    let loaded = model
        .details(&sel.key.dag_id)
        .is_some_and(|d| d.tries.contains_key(&id));
    if loaded {
        step_loaded(model, delta);
    } else {
        // The step is applied when the tries arrive
        model.ui.pending_try = Some(delta);
        model.request_tries();
    }
}

fn step_loaded(model: &mut Model, delta: i32) {
    let Some(sel) = model.selected_ti() else {
        return;
    };
    let id = crate::model::TiId::of(&sel.key);
    let next = model
        .details(&sel.key.dag_id)
        .and_then(|d| d.tries.get(&id))
        .and_then(|tries| crate::logic::details::step_try(tries, model.ui.try_pick, delta));
    if let Some(next) = next {
        model.ui.try_pick = Some(next);
        model.ui.panel_scroll.set(0);
    }
}

/// Takes the `[` or `]` that was pressed before the tries arrived.
pub fn apply_pending_try(model: &mut Model) {
    if let Some(delta) = model.ui.pending_try.take() {
        step_loaded(model, delta);
    }
}

/// A key while an overlay is open. Overlays take every key, so the grid behind stays put.
pub fn overlay_key(model: &mut Model, code: KeyCode) {
    let Some(overlay) = model.ui.overlay.clone() else {
        return;
    };
    let rows = match overlay {
        Overlay::Mapped { .. } => model.mapped_instances().len(),
        Overlay::Xcom { .. } => model.xcom_entries().len(),
        Overlay::Rendered { .. } => model.rendered_fields().len(),
        Overlay::XcomValue { .. } | Overlay::Events => 0,
    };
    let last = rows.saturating_sub(1);
    let by = match code {
        KeyCode::Up | KeyCode::Char('k') => -1,
        KeyCode::Down | KeyCode::Char('j') => 1,
        KeyCode::PageUp => -(model.ui.page(OVERLAY_PAGE) as isize),
        KeyCode::PageDown => model.ui.page(OVERLAY_PAGE) as isize,
        KeyCode::Home => isize::MIN / 2,
        KeyCode::End => isize::MAX / 2,
        _ => 0,
    };
    match (&overlay, code) {
        (Overlay::XcomValue { key }, KeyCode::Esc | KeyCode::Char('q')) => {
            let selected = model
                .xcom_entries()
                .iter()
                .position(|e| &e.key == key)
                .unwrap_or(0);
            model.ui.overlay_scroll.set(0);
            model.ui.revealed.clear();
            model.ui.overlay = Some(Overlay::Xcom { selected });
        }
        (_, KeyCode::Esc | KeyCode::Char('q')) => model.ui.close_overlay(),
        (Overlay::Mapped { selected }, KeyCode::Enter) => {
            let pick = model.mapped_instances().get(*selected).map(|t| t.map_index);
            if pick.is_some() {
                model.ui.mapped_pick = pick;
                model.ui.try_pick = None;
                model.ui.panel_scroll.set(0);
                model.ui.close_overlay();
                model.request_panel();
            }
        }
        (Overlay::Xcom { selected }, KeyCode::Enter) => {
            if let Some(entry) = model.xcom_entries().get(*selected) {
                let key = entry.key.clone();
                open(model, Overlay::XcomValue { key });
            }
        }
        (Overlay::Rendered { selected }, KeyCode::Char('r')) => {
            if let Some((key, _)) = model.rendered_fields().get(*selected)
                && should_hide(key)
            {
                model.ui.revealed.insert(format!("rendered/{key}"));
            }
        }
        (Overlay::XcomValue { key }, KeyCode::Char('r')) if should_hide(key) => {
            model.ui.revealed.insert(format!("xcom/{key}"));
        }
        (
            Overlay::Mapped { selected }
            | Overlay::Xcom { selected }
            | Overlay::Rendered { selected },
            _,
        ) if by != 0 => {
            let to = selected.saturating_add_signed(by).min(last);
            model.ui.overlay = Some(match overlay {
                Overlay::Mapped { .. } => Overlay::Mapped { selected: to },
                Overlay::Xcom { .. } => Overlay::Xcom { selected: to },
                _ => Overlay::Rendered { selected: to },
            });
        }
        (_, _) if by != 0 => scroll(&model.ui.overlay_scroll, by),
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handlers::keyboard::handle_key;
    use crate::handlers::responses::apply;
    use crate::model::{GridCursor, Overlay, Screen};
    use crate::services::instance::{Request, Response, ResponseBody};
    use crate::ui::testing::{details_model as model, ti};
    use crossterm::event::{KeyEvent, KeyModifiers};

    fn press(m: &mut Model, code: KeyCode) {
        handle_key(m, KeyEvent::new(code, KeyModifiers::NONE));
    }

    fn feed(m: &mut Model, body: ResponseBody) {
        apply(m, Response { instance: 0, body });
    }

    fn sent(m: &mut Model) -> Vec<Request> {
        std::mem::take(&mut m.outbox)
            .into_iter()
            .filter_map(|c| match c {
                crate::model::WorkerCommand::Send { request, .. } => Some(request),
                _ => None,
            })
            .collect()
    }

    fn cursor(m: &Model) -> GridCursor {
        match m.nav.base() {
            Screen::DagDetails { cursor, .. } => *cursor,
            other => panic!("{other:?}"),
        }
    }

    fn on_plain(m: &mut Model) {
        for _ in 0..2 {
            press(m, KeyCode::Down);
        }
        assert_eq!(cursor(m), GridCursor::Cell { task: 0, run: 0 });
    }

    fn on_fan(m: &mut Model) {
        on_plain(m);
        sent(m);
        press(m, KeyCode::Down);
    }

    #[test]
    fn panel_follows_cursor() {
        let mut m = model();
        on_plain(&mut m);
        let requests = sent(&mut m);
        let tis: Vec<_> = requests
            .iter()
            .filter(|r| matches!(r, Request::LoadTi(_)))
            .collect();
        assert_eq!(tis.len(), 1, "{requests:?}");
        let Request::LoadTi(key) = tis[0] else {
            panic!()
        };
        assert_eq!((key.task_id.as_str(), key.map_index), ("plain", None));
        // Moving off and back asks nothing new
        press(&mut m, KeyCode::Up);
        press(&mut m, KeyCode::Down);
        assert!(
            sent(&mut m)
                .iter()
                .all(|r| !matches!(r, Request::LoadTi(_)))
        );
        // The answer is what the panel uses
        let mut full = ti("plain", -1, "failed");
        full.hostname = Some("worker-9".into());
        feed(&mut m, ResponseBody::Ti(Box::new(full)));
        assert_eq!(
            m.panel_ti().unwrap().0.hostname.as_deref(),
            Some("worker-9")
        );
    }

    #[test]
    fn the_run_row_and_nothing_ask_for_no_task_instance() {
        let mut m = model();
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Up);
        assert!(
            sent(&mut m)
                .iter()
                .all(|r| !matches!(r, Request::LoadTi(_)))
        );
    }

    #[test]
    fn a_failed_task_instance_load_can_be_asked_again() {
        let mut m = model();
        on_plain(&mut m);
        sent(&mut m);
        let key = crate::airflow::client::TiKey {
            dag_id: "d".into(),
            run_id: "r1".into(),
            task_id: "plain".into(),
            map_index: None,
        };
        feed(
            &mut m,
            ResponseBody::Error {
                request: crate::services::instance::RequestKey::Ti(key),
                error: crate::airflow::client::ClientError::Forbidden,
            },
        );
        assert!(m.current_error().is_some());
        press(&mut m, KeyCode::Up);
        press(&mut m, KeyCode::Down);
        assert!(sent(&mut m).iter().any(|r| matches!(r, Request::LoadTi(_))));
    }

    #[test]
    fn a_running_task_instance_is_asked_again_on_the_refresh_tick() {
        let mut m = model();
        on_plain(&mut m);
        sent(&mut m);
        m.refresh_panel();
        assert!(sent(&mut m).is_empty(), "failed is final");
        feed(
            &mut m,
            ResponseBody::Ti(Box::new(ti("plain", -1, "running"))),
        );
        m.refresh_panel();
        assert!(matches!(sent(&mut m).as_slice(), [Request::LoadTi(_)]));
    }

    #[test]
    fn mapped_list_opens_on_enter() {
        let mut m = model();
        on_fan(&mut m);
        let requests = sent(&mut m);
        assert!(
            requests.iter().all(|r| !matches!(r, Request::LoadTi(_))),
            "a mapped cell shows its summary, not one instance: {requests:?}"
        );
        press(&mut m, KeyCode::Enter);
        assert_eq!(m.ui.overlay, Some(Overlay::Mapped { selected: 0 }));
        let requests = sent(&mut m);
        let [Request::LoadMapped(key)] = requests.as_slice() else {
            panic!("{requests:?}")
        };
        assert_eq!((key.task_id.as_str(), key.map_index), ("fan", None));
        assert_eq!(
            m.mapped_instances().len(),
            3,
            "the grid's instances show first"
        );
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Enter);
        assert_eq!(m.ui.overlay, None);
        assert_eq!(m.ui.mapped_pick, Some(1));
        let requests = sent(&mut m);
        let [Request::LoadTi(key)] = requests.as_slice() else {
            panic!("{requests:?}")
        };
        assert_eq!(key.map_index, Some(1));
    }

    #[test]
    fn moving_the_cursor_forgets_the_picked_instance() {
        let mut m = model();
        on_fan(&mut m);
        press(&mut m, KeyCode::Enter);
        press(&mut m, KeyCode::Enter);
        assert_eq!(m.ui.mapped_pick, Some(0));
        press(&mut m, KeyCode::Up);
        assert_eq!(m.ui.mapped_pick, None);
    }

    #[test]
    fn esc_closes_an_overlay_before_leaving_the_screen() {
        let mut m = model();
        press(&mut m, KeyCode::Char('E'));
        assert_eq!(m.ui.overlay, Some(Overlay::Events));
        assert!(matches!(
            sent(&mut m).as_slice(),
            [Request::LoadEventLog { dag_id }] if dag_id == "d"
        ));
        press(&mut m, KeyCode::Esc);
        assert_eq!(m.ui.overlay, None);
        assert!(matches!(m.nav.base(), Screen::DagDetails { .. }));
    }

    #[test]
    fn overlay_keys_do_not_move_the_grid() {
        let mut m = model();
        on_plain(&mut m);
        press(&mut m, KeyCode::Char('E'));
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Char('q'));
        assert_eq!(cursor(&m), GridCursor::Cell { task: 0, run: 0 });
        assert!(matches!(m.nav.base(), Screen::DagDetails { .. }));
    }

    #[test]
    fn xcom_keys_open_and_enter_loads_a_value() {
        let mut m = model();
        on_plain(&mut m);
        sent(&mut m);
        press(&mut m, KeyCode::Char('X'));
        assert!(matches!(sent(&mut m).as_slice(), [Request::LoadXcom(_)]));
        let key = crate::airflow::client::TiKey {
            dag_id: "d".into(),
            run_id: "r1".into(),
            task_id: "plain".into(),
            map_index: None,
        };
        feed(
            &mut m,
            ResponseBody::Xcom {
                key,
                entries: vec![
                    crate::airflow::types::XComEntry {
                        key: "a".into(),
                        value: None,
                    },
                    crate::airflow::types::XComEntry {
                        key: "return_value".into(),
                        value: None,
                    },
                ],
            },
        );
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Enter);
        assert_eq!(
            m.ui.overlay,
            Some(Overlay::XcomValue {
                key: "return_value".into()
            })
        );
        let requests = sent(&mut m);
        assert!(
            matches!(requests.as_slice(), [Request::LoadXcomValue(_, k)] if k == "return_value"),
            "{requests:?}"
        );
        press(&mut m, KeyCode::Esc);
        assert_eq!(m.ui.overlay, Some(Overlay::Xcom { selected: 1 }));
        press(&mut m, KeyCode::Esc);
        assert_eq!(m.ui.overlay, None);
    }

    #[test]
    fn a_mapped_cell_must_pick_an_instance_before_templates_or_xcom() {
        let mut m = model();
        on_fan(&mut m);
        sent(&mut m);
        press(&mut m, KeyCode::Char('R'));
        press(&mut m, KeyCode::Char('X'));
        assert_eq!(m.ui.overlay, None);
        assert_eq!(m.ui.toasts.len(), 2);
        assert!(m.ui.toasts[0].message.contains("Enter"));
    }

    #[test]
    fn templates_need_a_task_instance() {
        let mut m = model();
        press(&mut m, KeyCode::Char('R'));
        assert_eq!(m.ui.overlay, None);
        assert_eq!(m.ui.toasts.len(), 1);
        on_plain(&mut m);
        press(&mut m, KeyCode::Char('R'));
        assert_eq!(m.ui.overlay, Some(Overlay::Rendered { selected: 0 }));
    }

    #[test]
    fn brackets_load_tries_once_then_switch() {
        let mut m = model();
        on_plain(&mut m);
        sent(&mut m);
        press(&mut m, KeyCode::Char('['));
        assert!(matches!(sent(&mut m).as_slice(), [Request::LoadTries(_)]));
        press(&mut m, KeyCode::Char('['));
        assert!(sent(&mut m).is_empty(), "asked once");
        m.ui.try_pick = None;
        let key = crate::airflow::client::TiKey {
            dag_id: "d".into(),
            run_id: "r1".into(),
            task_id: "plain".into(),
            map_index: None,
        };
        let tries = (1..=3)
            .map(|n| {
                let mut t = ti("plain", -1, "failed");
                t.try_number = n;
                t
            })
            .collect();
        feed(&mut m, ResponseBody::Tries { key, tries });
        assert_eq!(m.ui.try_pick, Some(2), "the waiting step lands");
        assert_eq!(m.panel_ti().unwrap().1, Some((2, 3)));
        press(&mut m, KeyCode::Char('['));
        press(&mut m, KeyCode::Char('['));
        assert_eq!(m.ui.try_pick, Some(1), "stops at the first try");
        press(&mut m, KeyCode::Char(']'));
        assert_eq!(m.ui.try_pick, Some(2));
    }

    #[test]
    fn page_keys_scroll_the_panel() {
        let mut m = model();
        press(&mut m, KeyCode::PageDown);
        assert_eq!(m.ui.panel_scroll.get(), 5);
        press(&mut m, KeyCode::PageUp);
        press(&mut m, KeyCode::PageUp);
        assert_eq!(m.ui.panel_scroll.get(), 0);
    }

    #[test]
    fn r_reveals_a_hidden_rendered_value() {
        let mut m = model();
        on_plain(&mut m);
        let mut full = ti("plain", -1, "failed");
        full.rendered_fields = Some(serde_json::json!({"db_password": "hunter2", "table": "t"}));
        feed(&mut m, ResponseBody::Ti(Box::new(full)));
        press(&mut m, KeyCode::Char('R'));
        press(&mut m, KeyCode::Char('r'));
        assert!(
            m.ui.revealed.contains("rendered/db_password"),
            "{:?}",
            m.ui.revealed
        );
        press(&mut m, KeyCode::Esc);
        assert!(m.ui.revealed.is_empty(), "closing hides it again");
    }

    #[test]
    fn a_newer_grid_state_wins_over_a_loaded_instance_and_is_asked_again() {
        let mut m = model();
        on_plain(&mut m);
        let mut full = ti("plain", -1, "running");
        full.state = crate::airflow::types::TiState::Running;
        feed(&mut m, ResponseBody::Ti(Box::new(full)));
        sent(&mut m);
        feed(
            &mut m,
            ResponseBody::GridTis {
                dag_id: "d".into(),
                tis: vec![ti("plain", -1, "success")],
            },
        );
        assert_eq!(
            m.panel_ti().unwrap().0.state,
            crate::airflow::types::TiState::Success,
            "the grid is fresher"
        );
        assert!(sent(&mut m).iter().any(|r| matches!(r, Request::LoadTi(_))));
        feed(
            &mut m,
            ResponseBody::Ti(Box::new(ti("plain", -1, "success"))),
        );
        sent(&mut m);
        m.refresh_panel();
        assert!(
            sent(&mut m).is_empty(),
            "now they agree and the state is final"
        );
    }

    #[test]
    fn a_new_try_in_the_grid_makes_the_loaded_instance_stale() {
        let mut m = model();
        on_plain(&mut m);
        feed(
            &mut m,
            ResponseBody::Ti(Box::new(ti("plain", -1, "failed"))),
        );
        sent(&mut m);
        let mut again = ti("plain", -1, "failed");
        again.try_number = 2;
        feed(
            &mut m,
            ResponseBody::GridTis {
                dag_id: "d".into(),
                tis: vec![again],
            },
        );
        assert_eq!(m.panel_ti().unwrap().0.try_number, 2);
        assert!(sent(&mut m).iter().any(|r| matches!(r, Request::LoadTi(_))));
    }

    #[test]
    fn a_no_status_instance_is_asked_again_on_the_refresh_tick() {
        let mut m = model();
        on_plain(&mut m);
        let mut none = ti("plain", -1, "failed");
        none.state = crate::airflow::types::TiState::NoStatus;
        feed(&mut m, ResponseBody::Ti(Box::new(none)));
        feed(
            &mut m,
            ResponseBody::GridTis {
                dag_id: "d".into(),
                tis: vec![{
                    let mut t = ti("plain", -1, "failed");
                    t.state = crate::airflow::types::TiState::NoStatus;
                    t
                }],
            },
        );
        sent(&mut m);
        m.refresh_panel();
        assert!(sent(&mut m).iter().any(|r| matches!(r, Request::LoadTi(_))));
    }

    #[test]
    fn a_load_error_shows_only_for_the_view_that_failed() {
        let mut m = model();
        on_plain(&mut m);
        let key = crate::airflow::client::TiKey {
            dag_id: "d".into(),
            run_id: "r1".into(),
            task_id: "plain".into(),
            map_index: None,
        };
        feed(
            &mut m,
            ResponseBody::Error {
                request: crate::services::instance::RequestKey::Ti(key),
                error: crate::airflow::client::ClientError::Forbidden,
            },
        );
        assert!(m.current_error().is_some());
        press(&mut m, KeyCode::Char('E'));
        assert!(m.current_error().is_none(), "not the event log's error");
        press(&mut m, KeyCode::Esc);
        press(&mut m, KeyCode::Down);
        assert!(m.current_error().is_none(), "not the next cell's error");
        press(&mut m, KeyCode::Up);
        assert!(m.current_error().is_some());
    }

    #[test]
    fn a_waiting_instance_asks_for_its_dependencies_once_and_again_on_the_tick() {
        let mut m = model();
        on_plain(&mut m);
        let at_start = sent(&mut m);
        assert!(
            !at_start.iter().any(|r| matches!(r, Request::LoadDeps(_))),
            "a failed instance is not waiting"
        );
        feed(
            &mut m,
            ResponseBody::GridTis {
                dag_id: "d".into(),
                tis: vec![{
                    let mut t = ti("plain", -1, "failed");
                    t.state = crate::airflow::types::TiState::Scheduled;
                    t
                }],
            },
        );
        let deps = |v: Vec<Request>| {
            v.iter()
                .filter(|r| matches!(r, Request::LoadDeps(_)))
                .count()
        };
        assert_eq!(deps(sent(&mut m)), 1);
        m.refresh_panel();
        assert_eq!(deps(sent(&mut m)), 1, "again on every tick while it waits");
    }

    #[test]
    fn the_first_bracket_steps_once_the_tries_arrive() {
        let mut m = model();
        on_plain(&mut m);
        sent(&mut m);
        press(&mut m, KeyCode::Char('['));
        assert_eq!(m.ui.try_pick, None);
        let key = crate::airflow::client::TiKey {
            dag_id: "d".into(),
            run_id: "r1".into(),
            task_id: "plain".into(),
            map_index: None,
        };
        let tries = (1..=3)
            .map(|n| {
                let mut t = ti("plain", -1, "failed");
                t.try_number = n;
                t
            })
            .collect();
        feed(&mut m, ResponseBody::Tries { key, tries });
        assert_eq!(m.ui.try_pick, Some(2));
    }

    #[test]
    fn leaving_an_xcom_value_hides_revealed_secrets_again() {
        let mut m = model();
        on_plain(&mut m);
        press(&mut m, KeyCode::Char('X'));
        let key = crate::airflow::client::TiKey {
            dag_id: "d".into(),
            run_id: "r1".into(),
            task_id: "plain".into(),
            map_index: None,
        };
        feed(
            &mut m,
            ResponseBody::Xcom {
                key,
                entries: vec![crate::airflow::types::XComEntry {
                    key: "api_token".into(),
                    value: None,
                }],
            },
        );
        press(&mut m, KeyCode::Enter);
        press(&mut m, KeyCode::Char('r'));
        assert!(!m.ui.revealed.is_empty());
        press(&mut m, KeyCode::Esc);
        assert!(m.ui.revealed.is_empty());
    }
}
