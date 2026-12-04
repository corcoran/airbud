//! Keys of the details screen below the grid: the panel, its tries, and the overlays.

use crossterm::event::KeyCode;

use crate::handlers::keyboard::list_step;
use crate::logic::cursor::{self, Step};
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
        KeyCode::Tab => tab(model),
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
        Some(sel) if sel.mapped_summary => model.ui.toasts.push(Toast::info(PICK_FIRST)),
        Some(_) => {
            model.request_panel();
            open(model, overlay);
        }
    }
}

/// What the toasts say when a key needs one mapped instance and none is picked.
pub const PICK_FIRST: &str = "Pick an instance first: press Tab on the mapped cell.";

fn enter(model: &mut Model) {
    let Some(sel) = model.selected_ti() else {
        return;
    };
    if sel.mapped_summary || sel.key.map_index.is_some() {
        focus_list(model);
    } else {
        model.request_panel();
    }
}

/// What the toast says when `Tab` has nowhere to go.
pub const NOTHING_TO_TAB: &str = "This cell has no instances or error to show.";

/// `Tab` from the grid: into a mapped cell's instance list, else into the error box.
fn tab(model: &mut Model) {
    let mapped = model
        .selected_ti()
        .is_some_and(|s| s.mapped_summary || s.key.map_index.is_some());
    if mapped {
        focus_list(model);
    } else if model.error_target().is_some_and(|t| t.has_error) {
        model.ui.error_focus = true;
        model.ui.error_scroll.set(0);
    } else {
        model.ui.toasts.push(Toast::info(NOTHING_TO_TAB));
    }
}

/// Gives the panel's instance list the focus, with its cursor on the picked
/// instance, else the first failed one, and asks for the full list.
pub fn focus_list(model: &mut Model) {
    let mapped = model
        .selected_ti()
        .is_some_and(|s| s.mapped_summary || s.key.map_index.is_some());
    if !mapped {
        model
            .ui
            .toasts
            .push(Toast::info("This task has no mapped instances."));
        return;
    }
    let refs = model.mapped_refs();
    let first_failed =
        crate::logic::failure::first_failed_task(refs.iter().copied()).map(|t| t.map_index);
    let at = model
        .ui
        .mapped_pick
        .or(first_failed)
        .and_then(|n| refs.iter().position(|t| t.map_index == n))
        .unwrap_or(0);
    model.ui.instance_list = Some(at);
    model.ui.panel_scroll.set(0);
    model.request_mapped();
}

/// A key while the instance list has the focus. Returns false for a key the
/// list leaves to the rest of the app. The grid and details keys do nothing.
pub fn list_key(model: &mut Model, code: KeyCode) -> bool {
    let Some(at) = model.ui.instance_list else {
        return false;
    };
    let rows: Vec<i64> = model.mapped_refs().iter().map(|t| t.map_index).collect();
    let at = at.min(rows.len().saturating_sub(1));
    if let Some(step) = list_step(code, model.ui.vim_mode, model.ui.page(OVERLAY_PAGE)) {
        model.ui.instance_list = Some(cursor::land(at, rows.len(), step));
        return true;
    }
    match code {
        KeyCode::Enter => {
            if let Some(&pick) = rows.get(at) {
                model.ui.mapped_pick = Some(pick);
                model.ui.try_pick = None;
                model.ui.panel_scroll.set(0);
                model.ui.instance_list = None;
                model.request_panel();
            }
            true
        }
        KeyCode::Tab if model.error_target().is_some_and(|t| t.has_error) => {
            model.ui.error_focus = true;
            model.ui.error_scroll.set(0);
            true
        }
        KeyCode::Tab | KeyCode::Esc | KeyCode::Char('q') => {
            model.ui.instance_list = None;
            model.ui.panel_scroll.set(0);
            true
        }
        KeyCode::Left
        | KeyCode::Right
        | KeyCode::Char('L' | 'R' | 'X' | 'E' | 'c' | '[' | ']' | 'h' | 'l' | 'j' | 'k') => true,
        _ => false,
    }
}

/// A key while the error box has the focus. Returns false for a key the box
/// leaves to the rest of the app, such as the DAG actions, which act on the grid selection.
pub fn error_key(model: &mut Model, code: KeyCode) -> bool {
    if let Some(step) = list_step(code, model.ui.vim_mode, model.ui.page(OVERLAY_PAGE)) {
        scroll(&model.ui.error_scroll, scroll_by(step));
        return true;
    }
    match code {
        KeyCode::Char('L') => {
            if let Some(target) = model.error_target() {
                crate::handlers::log::open_at(model, target.key, target.try_number);
            }
            true
        }
        KeyCode::Tab | KeyCode::Esc | KeyCode::Char('q') => {
            model.ui.error_focus = false;
            model.ui.instance_list = None;
            model.ui.error_scroll.set(0);
            true
        }
        KeyCode::Enter
        | KeyCode::Left
        | KeyCode::Right
        | KeyCode::Char('R' | 'X' | 'E' | 'c' | '[' | ']' | 'h' | 'l' | 'j' | 'k') => true,
        _ => false,
    }
}

fn step_try(model: &mut Model, delta: i32) {
    let Some(sel) = model.selected_ti() else {
        return;
    };
    if sel.mapped_summary {
        model.ui.toasts.push(Toast::info(PICK_FIRST));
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
        Overlay::Xcom { .. } => model.xcom_entries().len(),
        Overlay::Rendered { .. } => model.rendered_fields().len(),
        Overlay::XcomValue { .. } | Overlay::Events => 0,
    };
    // `j` and `k` move here without vim mode too
    if let Some(step) = list_step(code, true, model.ui.page(OVERLAY_PAGE)) {
        model.ui.overlay = Some(match overlay {
            Overlay::Xcom { selected } => Overlay::Xcom {
                selected: cursor::land(selected, rows, step),
            },
            Overlay::Rendered { selected } => Overlay::Rendered {
                selected: cursor::land(selected, rows, step),
            },
            Overlay::XcomValue { .. } | Overlay::Events => {
                scroll(&model.ui.overlay_scroll, scroll_by(step));
                overlay
            }
        });
        return;
    }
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
        _ => {}
    }
}

/// How far a step scrolls a view that drawing limits to its content.
fn scroll_by(step: Step) -> isize {
    match step {
        Step::Up => -1,
        Step::Down => 1,
        Step::Page(by) => by,
        Step::Top => isize::MIN / 2,
        Step::Bottom => isize::MAX / 2,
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

    /// `on_fan` with bars on, then down onto instance `index`.
    fn on_instance(m: &mut Model, index: usize) {
        press(m, KeyCode::Char('b'));
        on_fan(m);
        for _ in 0..=index {
            press(m, KeyCode::Down);
        }
    }

    #[test]
    fn down_from_a_mapped_task_steps_onto_its_first_instance_with_bars() {
        let mut m = model();
        on_instance(&mut m, 0);
        assert_eq!(cursor(&m), GridCursor::Cell { task: 1, run: 0 });
        assert_eq!(m.ui.mapped_pick, Some(0));
        let requests = sent(&mut m);
        assert!(
            requests
                .iter()
                .any(|r| matches!(r, Request::LoadTi(key) if key.map_index == Some(0))),
            "{requests:?}"
        );
    }

    #[test]
    fn up_from_the_first_instance_goes_back_to_the_task_row() {
        let mut m = model();
        on_instance(&mut m, 0);
        press(&mut m, KeyCode::Up);
        assert_eq!(cursor(&m), GridCursor::Cell { task: 1, run: 0 });
        assert_eq!(m.ui.mapped_pick, None);
    }

    #[test]
    fn up_from_the_first_row_goes_to_the_run_row_with_bars() {
        let mut m = model();
        press(&mut m, KeyCode::Char('b'));
        on_plain(&mut m);
        press(&mut m, KeyCode::Up);
        assert_eq!(cursor(&m), GridCursor::Run(0));
    }

    #[test]
    fn down_past_the_last_instance_stays_put() {
        let mut m = model();
        on_instance(&mut m, 2);
        press(&mut m, KeyCode::Down);
        assert_eq!(cursor(&m), GridCursor::Cell { task: 1, run: 0 });
        assert_eq!(m.ui.mapped_pick, Some(2));
    }

    #[test]
    fn left_keeps_the_instance_row_with_bars() {
        let mut m = model();
        feed(
            &mut m,
            ResponseBody::Runs {
                dag_id: "d".into(),
                runs: vec![
                    serde_json::from_value(serde_json::json!({
                        "dag_id": "d", "dag_run_id": "r0", "run_type": "scheduled",
                        "state": "success", "logical_date": "2026-11-26T06:00:00Z",
                    }))
                    .unwrap(),
                ],
                made_last: Vec::new(),
            },
        );
        let older = |i| {
            let mut t = ti("fan", i, "success");
            t.dag_run_id = "r0".into();
            t
        };
        feed(
            &mut m,
            ResponseBody::GridTis {
                dag_id: "d".into(),
                tis: (0..=2).map(older).collect(),
            },
        );
        on_instance(&mut m, 1);
        press(&mut m, KeyCode::Left);
        assert_eq!(cursor(&m), GridCursor::Cell { task: 1, run: 1 });
        assert_eq!(m.ui.mapped_pick, Some(1));
    }

    #[test]
    fn left_into_an_unloaded_run_shows_the_summary_until_it_loads() {
        let mut m = model();
        feed(
            &mut m,
            ResponseBody::Runs {
                dag_id: "d".into(),
                runs: vec![
                    serde_json::from_value(serde_json::json!({
                        "dag_id": "d", "dag_run_id": "r0", "run_type": "scheduled",
                        "state": "success", "logical_date": "2026-11-26T06:00:00Z",
                    }))
                    .unwrap(),
                ],
                made_last: Vec::new(),
            },
        );
        on_instance(&mut m, 2);
        sent(&mut m);
        press(&mut m, KeyCode::Left);
        assert_eq!(m.ui.mapped_pick, Some(2), "the row stays");
        let asks_r0 = |requests: &[Request]| {
            requests.iter().any(|r| {
                matches!(r, Request::LoadTi(key) if key.run_id == "r0" && key.map_index == Some(2))
            })
        };
        let requests = sent(&mut m);
        assert!(!asks_r0(&requests), "{requests:?}");
        let older = |i| {
            let mut t = ti("fan", i, "success");
            t.dag_run_id = "r0".into();
            t
        };
        feed(
            &mut m,
            ResponseBody::GridTis {
                dag_id: "d".into(),
                tis: (0..=2).map(older).collect(),
            },
        );
        let requests = sent(&mut m);
        assert!(asks_r0(&requests), "{requests:?}");
    }

    #[test]
    fn down_past_the_last_instance_on_screen_stays_put() {
        let mut m = model();
        feed(
            &mut m,
            ResponseBody::Runs {
                dag_id: "d".into(),
                runs: vec![
                    serde_json::from_value(serde_json::json!({
                        "dag_id": "d", "dag_run_id": "r0", "run_type": "scheduled",
                        "state": "success", "logical_date": "2026-11-26T06:00:00Z",
                    }))
                    .unwrap(),
                ],
                made_last: Vec::new(),
            },
        );
        let older = |i| {
            let mut t = ti("fan", i, "success");
            t.dag_run_id = "r0".into();
            t
        };
        feed(
            &mut m,
            ResponseBody::GridTis {
                dag_id: "d".into(),
                tis: (0..=5).map(older).collect(),
            },
        );
        // One bar column fits, so r0 and its instances 3 to 5 are off screen
        m.ui.width = 22 + 10;
        on_instance(&mut m, 2);
        press(&mut m, KeyCode::Down);
        assert_eq!(m.ui.mapped_pick, Some(2));
    }

    #[test]
    fn b_off_on_an_instance_row_keeps_the_pick() {
        let mut m = model();
        on_instance(&mut m, 1);
        press(&mut m, KeyCode::Char('b'));
        assert!(!m.ui.bars);
        assert_eq!(cursor(&m), GridCursor::Cell { task: 1, run: 0 });
        assert_eq!(m.ui.mapped_pick, Some(1));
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

    fn ctrl(m: &mut Model, c: char) {
        handle_key(m, KeyEvent::new(KeyCode::Char(c), KeyModifiers::CONTROL));
    }

    fn fan_key() -> crate::airflow::client::TiKey {
        crate::airflow::client::TiKey {
            dag_id: "d".into(),
            run_id: "r1".into(),
            task_id: "fan".into(),
            map_index: None,
        }
    }

    #[test]
    fn the_list_follows_the_grid_without_asking_again() {
        let mut m = model();
        on_fan(&mut m);
        let full: Vec<_> = (0..3)
            .map(|i| {
                let mut t = ti("fan", i, if i == 1 { "failed" } else { "success" });
                t.rendered_fields = Some(serde_json::json!({"op_kwargs": {"item": i + 1}}));
                t
            })
            .collect();
        feed(
            &mut m,
            ResponseBody::Mapped {
                key: fan_key(),
                tis: full,
            },
        );
        let mut grid = vec![ti("plain", -1, "failed")];
        grid.extend((0..3).map(|i| ti("fan", i, if i == 0 { "success" } else { "failed" })));
        feed(
            &mut m,
            ResponseBody::GridTis {
                dag_id: "d".into(),
                tis: grid,
            },
        );
        sent(&mut m);
        m.refresh_panel();
        let requests = sent(&mut m);
        assert!(
            requests
                .iter()
                .all(|r| !matches!(r, Request::LoadMapped(_))),
            "{requests:?}"
        );
        let shown = m.mapped_instances();
        assert_eq!(shown[2].state, crate::airflow::types::TiState::Failed);
        assert_eq!(
            shown[2].rendered_fields,
            Some(serde_json::json!({"op_kwargs": {"item": 3}})),
            "the loaded inputs stay"
        );
    }

    #[test]
    fn tab_focuses_the_instance_list_and_enter_picks() {
        let mut m = model();
        on_fan(&mut m);
        let requests = sent(&mut m);
        assert!(
            requests.iter().all(|r| !matches!(r, Request::LoadTi(_))),
            "a mapped cell shows its summary, not one instance: {requests:?}"
        );
        press(&mut m, KeyCode::Tab);
        assert_eq!(m.ui.instance_list, Some(1), "on the first failed instance");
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
        assert_eq!((m.ui.instance_list, m.ui.mapped_pick), (None, Some(2)));
        let requests = sent(&mut m);
        let [Request::LoadTi(key)] = requests.as_slice() else {
            panic!("{requests:?}")
        };
        assert_eq!(key.map_index, Some(2));
    }

    #[test]
    fn tab_on_a_failed_cell_focuses_the_error_box() {
        let mut m = model();
        on_plain(&mut m);
        press(&mut m, KeyCode::Tab);
        assert!(m.error_focused());
        assert_eq!(m.ui.instance_list, None);
    }

    #[test]
    fn tab_on_a_cell_with_nothing_says_so() {
        let mut m = model();
        feed(
            &mut m,
            ResponseBody::GridTis {
                dag_id: "d".into(),
                tis: vec![ti("plain", -1, "success")],
            },
        );
        on_plain(&mut m);
        press(&mut m, KeyCode::Tab);
        assert!(!m.ui.error_focus);
        assert_eq!(m.ui.toasts.last().unwrap().message, NOTHING_TO_TAB);
    }

    #[test]
    fn tab_into_the_list_starts_on_the_first_failed_instance() {
        let mut m = model();
        on_fan(&mut m);
        press(&mut m, KeyCode::Tab);
        assert_eq!(m.ui.instance_list, Some(1));
        assert!(m.list_focused());
    }

    #[test]
    fn tab_in_the_list_moves_to_the_box_on_a_failed_instance() {
        let mut m = model();
        on_fan(&mut m);
        press(&mut m, KeyCode::Tab);
        press(&mut m, KeyCode::Tab);
        assert!(m.error_focused());
        assert!(!m.list_focused());
        assert_eq!(m.ui.instance_list, Some(1));
        assert_eq!(
            m.error_target().unwrap().label,
            crate::model::task_error::TargetLabel::Instance(1)
        );
    }

    #[test]
    fn tab_in_the_list_on_an_instance_with_no_error_goes_back_to_the_grid() {
        let mut m = model();
        on_fan(&mut m);
        press(&mut m, KeyCode::Tab);
        press(&mut m, KeyCode::Up);
        press(&mut m, KeyCode::Tab);
        assert!(!m.ui.error_focus);
        assert_eq!(m.ui.instance_list, None);
    }

    #[test]
    fn keys_in_the_error_box_scroll_and_esc_goes_back() {
        let mut m = model();
        on_plain(&mut m);
        press(&mut m, KeyCode::Tab);
        press(&mut m, KeyCode::Down);
        assert_eq!(m.ui.error_scroll.get(), 1);
        press(&mut m, KeyCode::Right);
        assert_eq!(
            cursor(&m),
            GridCursor::Cell { task: 0, run: 0 },
            "the grid does not move"
        );
        press(&mut m, KeyCode::Esc);
        assert!(!m.ui.error_focus);
        assert_eq!(m.ui.error_scroll.get(), 0);
        assert!(
            matches!(m.nav.current(), Screen::DagDetails { .. }),
            "Esc leaves the box, not the screen"
        );
    }

    #[test]
    fn enter_in_the_error_box_does_not_pick_the_list_instance() {
        let mut m = model();
        on_fan(&mut m);
        press(&mut m, KeyCode::Tab);
        press(&mut m, KeyCode::Tab);
        press(&mut m, KeyCode::Enter);
        assert_eq!(m.ui.mapped_pick, None);
        assert!(m.error_focused());
    }

    #[test]
    fn l_in_the_error_box_opens_the_log_of_the_shown_instance() {
        let mut m = model();
        on_fan(&mut m);
        press(&mut m, KeyCode::Tab);
        press(&mut m, KeyCode::Tab);
        press(&mut m, KeyCode::Char('L'));
        let Screen::TaskLog { key, try_number } = m.nav.current() else {
            panic!("{:?}", m.nav.current())
        };
        assert_eq!((key.map_index, *try_number), (Some(1), 1));
    }

    #[test]
    fn a_grid_move_clears_the_error_focus_and_scroll() {
        // The arrows can't move the grid while the box has focus, but a
        // refresh's grid move calls reset_panel
        let mut m = model();
        on_plain(&mut m);
        press(&mut m, KeyCode::Tab);
        press(&mut m, KeyCode::Down);
        m.ui.reset_panel();
        assert!(!m.ui.error_focus);
        assert_eq!(m.ui.error_scroll.get(), 0);
    }

    #[test]
    fn the_list_cursor_past_the_end_clamps() {
        let mut m = model();
        on_fan(&mut m);
        m.ui.instance_list = Some(9);
        assert_eq!(
            m.error_target().unwrap().label,
            crate::model::task_error::TargetLabel::Instance(2)
        );
    }

    #[test]
    fn enter_on_a_mapped_cell_focuses_the_list_too() {
        let mut m = model();
        on_fan(&mut m);
        press(&mut m, KeyCode::Enter);
        assert_eq!(m.ui.instance_list, Some(1));
        assert_eq!(m.ui.overlay, None);
    }

    #[test]
    fn tab_returns_to_the_picked_row_and_esc_keeps_the_pick() {
        let mut m = model();
        on_fan(&mut m);
        press(&mut m, KeyCode::Tab);
        press(&mut m, KeyCode::Enter);
        let at = cursor(&m);
        press(&mut m, KeyCode::Tab);
        assert_eq!((m.ui.instance_list, m.ui.mapped_pick), (Some(1), Some(1)));
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Esc);
        assert_eq!((m.ui.instance_list, m.ui.mapped_pick), (None, Some(1)));
        assert_eq!(cursor(&m), at);
        assert!(matches!(m.nav.base(), Screen::DagDetails { .. }));
        press(&mut m, KeyCode::Tab);
        press(&mut m, KeyCode::Char('q'));
        assert_eq!((m.ui.instance_list, m.ui.mapped_pick), (None, Some(1)));
        assert!(matches!(m.nav.base(), Screen::DagDetails { .. }));
    }

    #[test]
    fn j_and_k_move_the_list_only_in_vim_mode() {
        let mut m = model();
        on_fan(&mut m);
        press(&mut m, KeyCode::Tab);
        press(&mut m, KeyCode::Char('j'));
        assert_eq!(m.ui.instance_list, Some(1));
        m.ui.vim_mode = true;
        press(&mut m, KeyCode::Char('j'));
        assert_eq!(m.ui.instance_list, Some(2));
        press(&mut m, KeyCode::Char('k'));
        assert_eq!(m.ui.instance_list, Some(1));
    }

    #[test]
    fn up_and_down_wrap_round_the_instance_list() {
        let mut m = model();
        on_fan(&mut m);
        press(&mut m, KeyCode::Tab);
        press(&mut m, KeyCode::Home);
        press(&mut m, KeyCode::Up);
        assert_eq!(m.ui.instance_list, Some(2));
        press(&mut m, KeyCode::Down);
        assert_eq!(m.ui.instance_list, Some(0));
    }

    /// The rendered templates open on a task with two fields.
    fn rendered_open() -> Model {
        let mut m = model();
        on_plain(&mut m);
        let mut full = ti("plain", -1, "failed");
        full.rendered_fields = Some(serde_json::json!({"sql": "select 1", "table": "t"}));
        feed(&mut m, ResponseBody::Ti(Box::new(full)));
        press(&mut m, KeyCode::Char('R'));
        m
    }

    fn rendered_row(m: &Model) -> usize {
        match m.ui.overlay {
            Some(Overlay::Rendered { selected }) => selected,
            ref other => panic!("{other:?}"),
        }
    }

    #[test]
    fn up_and_down_wrap_round_an_overlay_list() {
        let mut m = rendered_open();
        press(&mut m, KeyCode::Up);
        assert_eq!(rendered_row(&m), 1);
        press(&mut m, KeyCode::Down);
        assert_eq!(rendered_row(&m), 0);
    }

    #[test]
    fn g_and_gg_jump_in_an_overlay_list() {
        let mut m = rendered_open();
        press(&mut m, KeyCode::Char('G'));
        assert_eq!(rendered_row(&m), 1);
        press(&mut m, KeyCode::Char('g'));
        press(&mut m, KeyCode::Char('g'));
        assert_eq!(rendered_row(&m), 0);
    }

    #[test]
    fn g_scrolls_an_overlay_view_to_the_end_like_end() {
        let mut m = model();
        m.ui.overlay = Some(Overlay::Events);
        press(&mut m, KeyCode::End);
        let end = m.ui.overlay_scroll.get();
        assert!(end > 0);
        press(&mut m, KeyCode::Home);
        assert_eq!(m.ui.overlay_scroll.get(), 0);
        press(&mut m, KeyCode::Char('G'));
        assert_eq!(m.ui.overlay_scroll.get(), end);
    }

    #[test]
    fn list_keys_jump_and_page_like_the_dag_list() {
        let mut m = model();
        on_fan(&mut m);
        press(&mut m, KeyCode::Tab);
        press(&mut m, KeyCode::Char('G'));
        assert_eq!(m.ui.instance_list, Some(2));
        press(&mut m, KeyCode::Char('g'));
        press(&mut m, KeyCode::Char('g'));
        assert_eq!(m.ui.instance_list, Some(0));
        press(&mut m, KeyCode::End);
        assert_eq!(m.ui.instance_list, Some(2));
        press(&mut m, KeyCode::Home);
        assert_eq!(m.ui.instance_list, Some(0));
        press(&mut m, KeyCode::PageDown);
        assert_eq!(m.ui.instance_list, Some(2));
        ctrl(&mut m, 'u');
        assert_eq!(m.ui.instance_list, Some(0));
        ctrl(&mut m, 'd');
        assert_eq!(m.ui.instance_list, Some(2));
    }

    #[test]
    fn details_keys_do_nothing_while_the_list_has_focus() {
        let mut m = model();
        on_fan(&mut m);
        press(&mut m, KeyCode::Tab);
        let at = cursor(&m);
        for code in [
            KeyCode::Char('L'),
            KeyCode::Char('R'),
            KeyCode::Char('X'),
            KeyCode::Char('E'),
            KeyCode::Char('c'),
            KeyCode::Char('['),
            KeyCode::Char(']'),
            KeyCode::Char('h'),
            KeyCode::Char('l'),
            KeyCode::Left,
            KeyCode::Right,
        ] {
            press(&mut m, code);
            assert!(
                matches!(m.nav.current(), Screen::DagDetails { .. }),
                "{code:?}"
            );
        }
        assert_eq!(m.ui.overlay, None);
        assert!(m.ui.toasts.is_empty(), "{:?}", m.ui.toasts);
        assert_eq!(cursor(&m), at);
        assert_eq!(m.ui.instance_list, Some(1));
        press(&mut m, KeyCode::Char('?'));
        assert_eq!(m.nav.current(), &Screen::Help);
    }

    /// The grid refreshes with only instance 0 of `fan` left.
    fn shrink_fan(m: &mut Model) {
        feed(
            m,
            ResponseBody::GridTis {
                dag_id: "d".into(),
                tis: vec![ti("plain", -1, "failed"), ti("fan", 0, "success")],
            },
        );
    }

    #[test]
    fn enter_picks_the_last_row_left_when_the_list_shrinks() {
        let mut m = model();
        on_fan(&mut m);
        press(&mut m, KeyCode::Tab);
        press(&mut m, KeyCode::End);
        assert_eq!(m.ui.instance_list, Some(2));
        shrink_fan(&mut m);
        press(&mut m, KeyCode::Enter);
        assert_eq!(m.ui.mapped_pick, Some(0));
    }

    #[test]
    fn the_cursor_clamps_when_the_list_shrinks() {
        let mut m = model();
        on_fan(&mut m);
        press(&mut m, KeyCode::Tab);
        press(&mut m, KeyCode::End);
        shrink_fan(&mut m);
        press(&mut m, KeyCode::Down);
        assert_eq!(m.ui.instance_list, Some(0));
    }

    #[test]
    fn the_focus_is_dropped_when_the_cell_stops_being_mapped() {
        let mut m = model();
        on_fan(&mut m);
        press(&mut m, KeyCode::Tab);
        let task = |id: &str, mapped: bool| {
            serde_json::from_value(serde_json::json!({"task_id": id, "is_mapped": mapped})).unwrap()
        };
        feed(
            &mut m,
            ResponseBody::DagDetails {
                details: Box::new(
                    serde_json::from_value(serde_json::json!({
                        "dag_id": "d", "is_paused": false, "fileloc": "/d.py", "file_token": "t",
                    }))
                    .unwrap(),
                ),
                tasks: vec![task("plain", false), task("fan", false)],
            },
        );
        feed(
            &mut m,
            ResponseBody::GridTis {
                dag_id: "d".into(),
                tis: vec![ti("plain", -1, "failed"), ti("fan", -1, "success")],
            },
        );
        press(&mut m, KeyCode::Up);
        assert_eq!(
            cursor(&m),
            GridCursor::Cell { task: 0, run: 0 },
            "the grid moved"
        );
        assert_eq!(m.ui.instance_list, None);
    }

    #[test]
    fn switching_instance_gives_the_focus_back_to_the_grid() {
        let two = "instances:\n  - name: a\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n  - name: b\n    kind: airflow\n    url: http://b\n    username: u\n    password: p\n";
        for (code, mods) in [
            (KeyCode::Char('i'), KeyModifiers::NONE),
            (KeyCode::Char('2'), KeyModifiers::ALT),
        ] {
            let mut m = crate::ui::testing::details_model_for(two);
            on_fan(&mut m);
            press(&mut m, KeyCode::Tab);
            assert_eq!(m.ui.instance_list, Some(1));
            handle_key(&mut m, KeyEvent::new(code, mods));
            assert_eq!(m.selected, 1, "{code:?}");
            assert_eq!(m.ui.instance_list, None, "{code:?}");
        }
    }

    #[test]
    fn switching_instance_clears_the_error_focus() {
        let two = "instances:\n  - name: a\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n  - name: b\n    kind: airflow\n    url: http://b\n    username: u\n    password: p\n";
        let mut m = crate::ui::testing::details_model_for(two);
        on_plain(&mut m);
        press(&mut m, KeyCode::Tab);
        assert!(m.ui.error_focus);
        press(&mut m, KeyCode::Char('i'));
        assert_eq!(m.selected, 1);
        assert!(!m.ui.error_focus);
    }

    #[test]
    fn reset_panel_clears_the_list_focus() {
        let mut m = model();
        m.ui.instance_list = Some(1);
        m.ui.reset_panel();
        assert_eq!(m.ui.instance_list, None);
    }

    #[test]
    fn moving_the_cursor_forgets_the_picked_instance() {
        let mut m = model();
        on_fan(&mut m);
        press(&mut m, KeyCode::Enter);
        press(&mut m, KeyCode::Enter);
        assert_eq!(m.ui.mapped_pick, Some(1));
        press(&mut m, KeyCode::Up);
        assert_eq!(m.ui.mapped_pick, None);
        assert_eq!(m.ui.instance_list, None);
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
        assert!(m.ui.toasts[0].message.contains("Tab"));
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
