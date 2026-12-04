//! Which open screens survive a switch to another instance.

use crate::model::Screen;

/// The DAG and, for a task log, the run a screen is about. `None` for the
/// screens that belong to the whole instance.
fn scope(screen: &Screen) -> Option<(&str, Option<&str>)> {
    match screen {
        Screen::DagDetails { dag_id, .. } | Screen::Code { dag_id, .. } => {
            Some((dag_id.as_str(), None))
        }
        Screen::TaskLog { key, .. } => Some((key.dag_id.as_str(), Some(key.run_id.as_str()))),
        _ => None,
    }
}

/// Keeps the screens whose DAG, and run, exist on `instance`. The first one
/// that doesn't is dropped with every DAG screen above it, and the toast says
/// why. The screens of the whole instance always stay.
///
/// A `None` answer means the target hasn't loaded that yet. The screens from
/// there up stay as they are, to be resolved again when the data arrives.
pub fn resolve_on_switch(
    stack: &[Screen],
    instance: &str,
    has_dag: &dyn Fn(&str) -> Option<bool>,
    has_run: &dyn Fn(&str, &str) -> Option<bool>,
) -> (Vec<Screen>, Option<String>) {
    let mut kept = Vec::new();
    let mut toast = None;
    let mut dropping = false;
    for (at, screen) in stack.iter().enumerate() {
        let Some((dag_id, run_id)) = scope(screen) else {
            kept.push(screen.clone());
            continue;
        };
        if dropping {
            continue;
        }
        let gone = match has_dag(dag_id) {
            None => {
                kept.extend(stack[at..].iter().cloned());
                return (kept, toast);
            }
            Some(false) => Some(format!("{dag_id} isn't on {instance}")),
            Some(true) => match run_id.map(|run| has_run(dag_id, run)) {
                Some(None) => {
                    kept.extend(stack[at..].iter().cloned());
                    return (kept, toast);
                }
                Some(Some(false)) => Some(format!("That run isn't on {instance}")),
                _ => None,
            },
        };
        match gone {
            Some(message) => {
                toast = Some(message);
                dropping = true;
            }
            None => kept.push(screen.clone()),
        }
    }
    (kept, toast)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::airflow::client::TiKey;
    use crate::model::GridCursor;

    fn list() -> Screen {
        Screen::DagList {
            selected: 0,
            filter: crate::logic::dag_list::ListFilter::default(),
        }
    }

    fn details(dag: &str) -> Screen {
        Screen::DagDetails {
            dag_id: dag.into(),
            cursor: GridCursor::None,
            scroll: 0,
        }
    }

    fn log(dag: &str, run: &str) -> Screen {
        Screen::TaskLog {
            key: TiKey {
                dag_id: dag.into(),
                run_id: run.into(),
                task_id: "t".into(),
                map_index: None,
            },
            try_number: 1,
        }
    }

    fn today() -> Screen {
        Screen::Today {
            start: chrono::DateTime::UNIX_EPOCH,
            cell_minutes: 30,
            scroll_row: 0,
        }
    }

    const YES: &dyn Fn(&str) -> Option<bool> = &|_| Some(true);
    const RUN_YES: &dyn Fn(&str, &str) -> Option<bool> = &|_, _| Some(true);

    #[test]
    fn same_dag_survives_switch() {
        let stack = vec![list(), details("a"), log("a", "r1")];
        let (out, toast) = resolve_on_switch(&stack, "beta", YES, RUN_YES);
        assert_eq!(out, stack);
        assert_eq!(toast, None);
    }

    #[test]
    fn missing_dag_truncates_with_toast() {
        let stack = vec![list(), details("a"), log("a", "r1")];
        let (out, toast) = resolve_on_switch(&stack, "beta", &|_| Some(false), RUN_YES);
        assert_eq!(out, vec![list()]);
        assert_eq!(toast.as_deref(), Some("a isn't on beta"));
    }

    #[test]
    fn missing_run_drops_to_details() {
        let stack = vec![list(), details("a"), log("a", "r1")];
        let (out, toast) = resolve_on_switch(&stack, "beta", YES, &|_, _| Some(false));
        assert_eq!(out, vec![list(), details("a")]);
        assert_eq!(toast.as_deref(), Some("That run isn't on beta"));
    }

    #[test]
    fn instance_wide_screens_always_survive() {
        let stack = vec![today(), details("a"), log("a", "r1"), Screen::Help];
        let (out, toast) = resolve_on_switch(&stack, "beta", &|_| Some(false), RUN_YES);
        assert_eq!(out, vec![today(), Screen::Help]);
        assert_eq!(toast.as_deref(), Some("a isn't on beta"));
        for root in [
            Screen::Variables { selected: 2 },
            Screen::Connections { selected: 1 },
        ] {
            let wide = vec![root];
            let (out, toast) =
                resolve_on_switch(&wide, "beta", &|_| Some(false), &|_, _| Some(false));
            assert_eq!(out, wide);
            assert_eq!(toast, None);
        }
    }

    #[test]
    fn unknown_target_keeps_stack() {
        let stack = vec![list(), details("a"), log("a", "r1")];
        let (out, toast) = resolve_on_switch(&stack, "beta", &|_| None, &|_, _| None);
        assert_eq!(out, stack);
        assert_eq!(toast, None);
    }

    #[test]
    fn unknown_run_keeps_the_log() {
        let stack = vec![list(), details("a"), log("a", "r1")];
        let (out, toast) = resolve_on_switch(&stack, "beta", YES, &|_, _| None);
        assert_eq!(out, stack);
        assert_eq!(toast, None);
    }
}
