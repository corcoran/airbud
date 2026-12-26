//! The DAG view's error box: which instance and try it is about, what is known of
//! its log, and when to ask for it.

use crate::logic::zone::Tz;
use jiff::{SignedDuration, Timestamp};

use crate::airflow::client::TiKey;
use crate::airflow::types::{RunState, TaskInstance, TiState};
use crate::logic::failure::first_failed_task;
use crate::logic::task_error::{ErrorText, has_error};
use crate::model::{GridCursor, Model, Screen, TiId};
use crate::services::instance::Request;

/// The cursor must stay on one error this long before its log is asked for.
pub const ERROR_REST: SignedDuration = SignedDuration::from_millis(300);

/// What the box's title names besides the try.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TargetLabel {
    Plain,
    /// The run row's first failed task: `publish`, or `fan[1]` for a mapped instance.
    Task(String),
    /// A mapped instance.
    Instance(i64),
}

/// The task instance and try the error box is about.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ErrorTarget {
    /// `map_index` is set for a mapped instance.
    pub key: TiKey,
    pub try_number: u32,
    pub label: TargetLabel,
    /// False only for the instance list's cursor on an instance without an error.
    pub has_error: bool,
}

impl ErrorTarget {
    pub fn id(&self) -> (TiId, u32) {
        (TiId::of(&self.key), self.try_number)
    }

    fn of(ti: &TaskInstance, label: TargetLabel) -> ErrorTarget {
        ErrorTarget {
            key: TiKey {
                dag_id: ti.dag_id.clone(),
                run_id: ti.dag_run_id.clone(),
                task_id: ti.task_id.clone(),
                map_index: (ti.map_index >= 0).then_some(ti.map_index),
            },
            try_number: ti.try_number.max(1),
            label,
            has_error: has_error(&ti.state),
        }
    }
}

/// The error box's target and since when the cursor has been on it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ErrorRest {
    pub id: (TiId, u32),
    /// The display zone when it started. A switch with `z` starts a new rest.
    pub tz: Tz,
    pub since: Timestamp,
    pub sent: bool,
}

impl Model {
    /// What the error box is about, or `None` when there is no box.
    pub fn error_target(&self) -> Option<ErrorTarget> {
        let Screen::DagDetails { dag_id, cursor, .. } = self.nav.base() else {
            return None;
        };
        let state = self.details(dag_id)?;
        match cursor {
            GridCursor::Run(i) => {
                let run = state.runs.get(*i).filter(|r| r.state == RunState::Failed)?;
                let ti = first_failed_task(state.tis.get(&run.dag_run_id)?)?;
                let name = if ti.map_index >= 0 {
                    format!("{}[{}]", ti.task_id, ti.map_index)
                } else {
                    ti.task_id.clone()
                };
                Some(ErrorTarget::of(ti, TargetLabel::Task(name)))
            }
            GridCursor::Cell { .. } => {
                let sel = self.selected_ti()?;
                let mapped = sel.mapped_summary || sel.key.map_index.is_some();
                if mapped && self.ui.instance_list.is_some() && self.instance_list_shown() {
                    let refs = self.mapped_refs();
                    // The grid's rule: a mapped task gets a box once an instance failed
                    if !refs.iter().any(|t| t.state == TiState::Failed) {
                        return None;
                    }
                    let at = self.ui.instance_list?.min(refs.len() - 1);
                    let ti = refs[at];
                    let label = TargetLabel::Instance(ti.map_index);
                    if Some(ti.map_index) == self.ui.mapped_pick
                        && let Some((shown, _)) = self.panel_ti()
                    {
                        // The picked instance keeps the try `[` and `]` picked
                        return Some(ErrorTarget::of(&shown, label));
                    }
                    return Some(ErrorTarget::of(ti, label));
                }
                if sel.mapped_summary {
                    let ti = first_failed_task(self.mapped_refs())?;
                    return Some(ErrorTarget::of(ti, TargetLabel::Instance(ti.map_index)));
                }
                let (shown, _) = self.panel_ti()?;
                has_error(&shown.state).then(|| ErrorTarget {
                    key: sel.key.clone(),
                    try_number: shown.try_number.max(1),
                    label: match sel.key.map_index {
                        Some(n) => TargetLabel::Instance(n),
                        None => TargetLabel::Plain,
                    },
                    has_error: true,
                })
            }
            _ => None,
        }
    }

    /// What is known of the target's log. `None` until something arrives in
    /// the display zone: text from before a `z` has its times in the old zone.
    pub fn error_text(&self, target: &ErrorTarget) -> Option<&ErrorText> {
        self.details(&target.key.dag_id)?
            .task_errors
            .get(&target.id())
            .filter(|(tz, _)| *tz == self.tz)
            .map(|(_, text)| text)
    }

    /// Follows the error box's target. After it has stayed on one for
    /// `ERROR_REST`, its log is asked for once, unless its error is already known.
    pub fn tick_error_rest(&mut self) {
        let Some(target) = self.error_target() else {
            self.ui.error_rest = None;
            return;
        };
        let id = target.id();
        let now = self.now;
        let tz = self.tz;
        let rest = match self.ui.error_rest.take() {
            Some(rest) if rest.id == id && rest.tz == tz => rest,
            _ => ErrorRest {
                id: id.clone(),
                tz,
                since: now,
                sent: false,
            },
        };
        let due = !rest.sent && now - rest.since >= ERROR_REST;
        self.ui.error_rest = Some(ErrorRest {
            sent: rest.sent || due,
            ..rest
        });
        if !due || !target.has_error {
            return;
        }
        // Only the last fallback of `dags_root` needs the DAG's file
        let file = self.dag_file(&target.key.dag_id).unwrap_or_default();
        let dags_root = self
            .selected_instance()
            .and_then(|instance| instance.dags_root(&file));
        let Some(state) = self.selected_details_mut(&target.key.dag_id) else {
            return;
        };
        let known = state
            .task_errors
            .get(&id)
            .is_some_and(|(at, text)| *at == tz && text.is_final());
        if known || !state.errors_asked.insert(id.clone()) {
            return;
        }
        state.task_errors.remove(&id);
        self.send_selected(Request::LoadTaskError {
            key: target.key,
            try_number: target.try_number,
            tz,
            dags_root,
        });
    }
}

/// Helpers the error box's tests share.
#[cfg(test)]
pub mod testing {
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

    use crate::airflow::client::TiKey;
    use crate::handlers::keyboard::handle_key;
    use crate::handlers::responses::apply;
    use crate::logic::task_error::ErrorText;
    use crate::model::{GridCursor, Model, Screen, WorkerCommand};
    use crate::services::instance::{Request, Response, ResponseBody};

    /// `details_model`'s YAML with a second instance.
    pub const TWO_INSTANCES_YAML: &str = "instances:\n  - name: demo\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n  - name: other\n    kind: airflow\n    url: http://b\n    username: u\n    password: p\n";

    pub fn key(task: &str) -> TiKey {
        TiKey {
            dag_id: "d".into(),
            run_id: "r1".into(),
            task_id: task.into(),
            map_index: None,
        }
    }

    pub fn found(summary: &str) -> ErrorText {
        ErrorText::Found {
            summary: Some(summary.into()),
            lines: vec![summary.into()],
        }
    }

    /// A `TaskError` for `key(task)`, read in UTC, the zone of `details_model`.
    pub fn task_error_body(task: &str, try_number: u32, text: ErrorText) -> ResponseBody {
        ResponseBody::TaskError {
            key: key(task),
            try_number,
            tz: crate::logic::zone::Tz::UTC,
            text,
        }
    }

    pub fn press(m: &mut Model, code: KeyCode) {
        handle_key(m, KeyEvent::new(code, KeyModifiers::NONE));
    }

    pub fn feed(m: &mut Model, body: ResponseBody) {
        apply(m, Response { instance: 0, body });
    }

    /// Drains the outbox and returns the requests sent to an instance.
    pub fn sent(m: &mut Model) -> Vec<Request> {
        std::mem::take(&mut m.outbox)
            .into_iter()
            .filter_map(|c| match c {
                WorkerCommand::Send { request, .. } => Some(request),
                _ => None,
            })
            .collect()
    }

    /// Drains the outbox and returns the error box's log requests.
    pub fn asked(m: &mut Model) -> Vec<Request> {
        sent(m)
            .into_iter()
            .filter(|r| matches!(r, Request::LoadTaskError { .. }))
            .collect()
    }

    /// One whole rest: a tick, the rest's length, and a tick.
    pub fn rest(m: &mut Model) {
        m.tick();
        m.now += super::ERROR_REST;
        m.tick();
    }

    pub fn cursor(m: &Model) -> GridCursor {
        match m.nav.base() {
            Screen::DagDetails { cursor, .. } => *cursor,
            other => panic!("{other:?}"),
        }
    }

    /// The grid cursor on task `plain` of run `r1`.
    pub fn on_plain(m: &mut Model) {
        for _ in 0..2 {
            press(m, KeyCode::Down);
        }
        assert_eq!(cursor(m), GridCursor::Cell { task: 0, run: 0 });
    }

    /// The grid cursor on mapped task `fan` of run `r1`, with no instance picked.
    pub fn on_fan(m: &mut Model) {
        on_plain(m);
        sent(m);
        press(m, KeyCode::Down);
    }
}

#[cfg(test)]
mod tests {
    use super::testing::*;
    use super::*;
    use crate::airflow::client::ClientError;
    use crate::handlers::responses::apply;
    use crate::logic::task_error::ErrorText;
    use crate::logic::zone::named;
    use crate::services::instance::{Request, RequestKey, Response, ResponseBody};
    use crate::ui::testing::{details_model, details_model_for, ti};
    use crossterm::event::KeyCode;

    #[test]
    fn the_failed_plain_cell_targets_its_try() {
        let mut m = details_model();
        on_plain(&mut m);
        let t = m.error_target().unwrap();
        assert_eq!(
            (
                t.key.task_id.as_str(),
                t.key.map_index,
                t.try_number,
                t.label,
                t.has_error
            ),
            ("plain", None, 1, TargetLabel::Plain, true)
        );
    }

    #[test]
    fn a_mapped_summary_targets_the_first_failed_instance() {
        let mut m = details_model();
        on_fan(&mut m);
        let t = m.error_target().unwrap();
        assert_eq!(
            (t.key.map_index, t.label, t.has_error),
            (Some(1), TargetLabel::Instance(1), true)
        );
    }

    #[test]
    fn the_list_cursor_drives_the_target() {
        let mut m = details_model();
        on_fan(&mut m);
        m.ui.instance_list = Some(0);
        let t = m.error_target().unwrap();
        assert_eq!((t.label, t.has_error), (TargetLabel::Instance(0), false));
        m.ui.instance_list = Some(1);
        assert!(m.error_target().unwrap().has_error);
    }

    #[test]
    fn a_mapped_task_with_no_failed_instance_has_no_target() {
        let mut m = details_model();
        feed(
            &mut m,
            ResponseBody::GridTis {
                dag_id: "d".into(),
                tis: vec![
                    ti("plain", -1, "failed"),
                    ti("fan", 0, "success"),
                    ti("fan", 1, "success"),
                ],
            },
        );
        on_fan(&mut m);
        assert_eq!(m.error_target(), None);
        m.ui.instance_list = Some(0);
        assert_eq!(m.error_target(), None);
    }

    #[test]
    fn the_failed_run_row_targets_its_first_failed_task() {
        let mut m = details_model();
        press(&mut m, KeyCode::Down);
        let t = m.error_target().unwrap();
        // No end dates in the fixture, so the tie goes by task id: fan before plain
        assert_eq!(t.label, TargetLabel::Task("fan[1]".into()));
        assert_eq!(t.key.map_index, Some(1));
    }

    #[test]
    fn a_success_cell_has_no_target() {
        let mut m = details_model();
        feed(
            &mut m,
            ResponseBody::GridTis {
                dag_id: "d".into(),
                tis: vec![ti("plain", -1, "success")],
            },
        );
        on_plain(&mut m);
        assert_eq!(m.error_target(), None);
    }

    #[test]
    fn the_log_goes_out_once_after_a_300ms_rest() {
        let mut m = details_model();
        on_plain(&mut m);
        sent(&mut m);
        m.tick();
        assert!(asked(&mut m).is_empty());
        m.now += jiff::SignedDuration::from_millis(299);
        m.tick();
        assert!(asked(&mut m).is_empty());
        m.now += jiff::SignedDuration::from_millis(1);
        m.tick();
        let asked_now = asked(&mut m);
        let [
            Request::LoadTaskError {
                key, try_number, ..
            },
        ] = asked_now.as_slice()
        else {
            panic!("{asked_now:?}")
        };
        assert_eq!((key.task_id.as_str(), *try_number), ("plain", 1));
        m.now += jiff::SignedDuration::from_secs(5);
        m.tick();
        assert!(asked(&mut m).is_empty());
    }

    #[test]
    fn a_found_error_is_kept_and_never_asked_again() {
        let mut m = details_model();
        on_plain(&mut m);
        rest(&mut m);
        assert_eq!(asked(&mut m).len(), 1);
        feed(
            &mut m,
            task_error_body("plain", 1, found("ValueError: boom")),
        );
        press(&mut m, KeyCode::Up);
        press(&mut m, KeyCode::Down);
        rest(&mut m);
        assert!(asked(&mut m).is_empty());
        let t = m.error_target().unwrap();
        assert!(matches!(m.error_text(&t), Some(ErrorText::Found { .. })));
    }

    #[test]
    fn an_unreadable_log_is_asked_again_after_coming_back() {
        let mut m = details_model();
        on_plain(&mut m);
        rest(&mut m);
        asked(&mut m);
        feed(
            &mut m,
            ResponseBody::Error {
                request: RequestKey::TaskError(key("plain"), 1),
                error: ClientError::Forbidden,
            },
        );
        let t = m.error_target().unwrap();
        assert!(
            matches!(m.error_text(&t), Some(ErrorText::Unreadable(r)) if r.starts_with("Couldn't load the log")),
            "{:?}",
            m.error_text(&t)
        );
        press(&mut m, KeyCode::Up);
        press(&mut m, KeyCode::Down);
        rest(&mut m);
        assert_eq!(asked(&mut m).len(), 1);
    }

    #[test]
    fn a_log_with_no_error_is_asked_again_after_coming_back() {
        let mut m = details_model();
        on_plain(&mut m);
        rest(&mut m);
        asked(&mut m);
        feed(
            &mut m,
            task_error_body("plain", 1, ErrorText::NoError(vec!["done".into()])),
        );
        press(&mut m, KeyCode::Up);
        press(&mut m, KeyCode::Down);
        rest(&mut m);
        assert_eq!(asked(&mut m).len(), 1);
    }

    #[test]
    fn a_time_zone_switch_reads_the_log_again() {
        let mut m = details_model();
        on_plain(&mut m);
        rest(&mut m);
        asked(&mut m);
        feed(
            &mut m,
            task_error_body("plain", 1, found("ValueError: boom")),
        );
        m.tz = named("Asia/Tokyo");
        let t = m.error_target().unwrap();
        assert_eq!(
            m.error_text(&t),
            None,
            "times in the old zone are not shown"
        );
        rest(&mut m);
        let again = asked(&mut m);
        let [Request::LoadTaskError { tz, .. }] = again.as_slice() else {
            panic!("{again:?}")
        };
        assert_eq!(*tz, named("Asia/Tokyo"));
    }

    #[test]
    fn an_answer_in_a_zone_left_while_it_loaded_is_asked_again() {
        let mut m = details_model();
        on_plain(&mut m);
        rest(&mut m);
        asked(&mut m);
        m.tz = named("Asia/Tokyo");
        rest(&mut m);
        assert!(asked(&mut m).is_empty(), "the first answer is on its way");
        feed(
            &mut m,
            task_error_body("plain", 1, found("ValueError: boom")),
        );
        rest(&mut m);
        assert_eq!(asked(&mut m).len(), 1);
    }

    #[test]
    fn a_failed_or_slow_box_load_shows_in_the_box_not_a_toast() {
        let mut m = details_model();
        on_plain(&mut m);
        rest(&mut m);
        asked(&mut m);
        m.ui.toasts.clear();
        feed(
            &mut m,
            ResponseBody::Slow {
                request: RequestKey::TaskError(key("plain"), 1),
            },
        );
        feed(
            &mut m,
            ResponseBody::Error {
                request: RequestKey::TaskError(key("plain"), 1),
                error: ClientError::Forbidden,
            },
        );
        assert!(m.ui.toasts.is_empty(), "{:?}", m.ui.toasts);
        assert_eq!(m.errors.entries().len(), 1, "the errors page still has it");
    }

    #[test]
    fn a_mapped_task_whose_only_bad_instance_waits_to_retry_has_no_box() {
        let mut m = details_model();
        feed(
            &mut m,
            ResponseBody::GridTis {
                dag_id: "d".into(),
                tis: vec![
                    ti("plain", -1, "failed"),
                    ti("fan", 0, "success"),
                    ti("fan", 1, "up_for_retry"),
                    ti("fan", 2, "success"),
                ],
            },
        );
        on_fan(&mut m);
        assert_eq!(m.error_target(), None);
        m.ui.instance_list = Some(1);
        assert_eq!(m.error_target(), None, "the list follows the grid's rule");
    }

    #[test]
    fn the_dags_folder_is_known_without_the_dags_file() {
        let mut m = details_model();
        m.instances[0].remote_dags = Some("/opt/airflow/dags".into());
        if let Some(d) = m.instances[0]
            .details
            .get_mut("d")
            .and_then(|s| s.details.as_mut())
        {
            d.dag.fileloc = String::new();
        }
        on_plain(&mut m);
        rest(&mut m);
        let asked_now = asked(&mut m);
        let [Request::LoadTaskError { dags_root, .. }] = asked_now.as_slice() else {
            panic!("{asked_now:?}")
        };
        assert_eq!(dags_root.as_deref(), Some("/opt/airflow/dags"));
    }

    #[test]
    fn the_list_keeps_an_earlier_try_picked_on_its_instance() {
        let mut m = details_model();
        let mut retried = ti("fan", 1, "success");
        retried.try_number = 2;
        feed(
            &mut m,
            ResponseBody::GridTis {
                dag_id: "d".into(),
                tis: vec![
                    ti("plain", -1, "failed"),
                    ti("fan", 0, "success"),
                    retried.clone(),
                    ti("fan", 2, "failed"),
                ],
            },
        );
        on_fan(&mut m);
        press(&mut m, KeyCode::Tab);
        press(&mut m, KeyCode::Up);
        press(&mut m, KeyCode::Enter);
        assert_eq!(m.ui.mapped_pick, Some(1));
        press(&mut m, KeyCode::Esc);
        press(&mut m, KeyCode::Char('['));
        let first = ti("fan", 1, "failed");
        feed(
            &mut m,
            ResponseBody::Tries {
                key: crate::airflow::client::TiKey {
                    map_index: Some(1),
                    ..key("fan")
                },
                tries: vec![first, retried],
            },
        );
        let t = m.error_target().unwrap();
        assert_eq!(
            (t.try_number, t.has_error),
            (1, true),
            "try 1 from the grid"
        );
        press(&mut m, KeyCode::Tab);
        assert!(m.list_focused());
        let t = m.error_target().unwrap();
        assert_eq!((t.try_number, t.has_error), (1, true), "and from the list");
    }

    #[test]
    fn a_late_answer_is_kept_under_its_own_try() {
        let mut m = details_model();
        on_plain(&mut m);
        feed(&mut m, task_error_body("plain", 2, found("Old: try two")));
        let t = m.error_target().unwrap();
        assert_eq!(m.error_text(&t), None);
    }

    #[test]
    fn an_answer_for_another_instance_does_not_land_here() {
        let mut m = details_model_for(TWO_INSTANCES_YAML);
        on_plain(&mut m);
        apply(
            &mut m,
            Response {
                instance: 1,
                body: task_error_body("plain", 1, found("x")),
            },
        );
        let t = m.error_target().unwrap();
        assert_eq!(m.error_text(&t), None);
    }
}
