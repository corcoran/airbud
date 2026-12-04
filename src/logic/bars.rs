//! Task time bars: how long each task instance queued and ran, drawn as a
//! bar in a grid cell, and the grid rows when mapped instances get their own.

use chrono::{DateTime, Utc};

use crate::airflow::types::{TaskInstance, TiState};

/// Width of one run column while bars are on.
pub const BAR_COL_WIDTH: u16 = 10;
/// Instance rows a mapped task shows before a `More` row.
pub const INSTANCE_ROW_CAP: usize = 50;
/// One to seven eighths of a character, from the left.
const EIGHTHS: [char; 7] = ['▏', '▎', '▍', '▌', '▋', '▊', '▉'];

/// Seconds a task instance spent queued and running. `waiting`: it is still in the queue.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TaskTime {
    pub queued: f64,
    pub ran: f64,
    pub waiting: bool,
}

impl TaskTime {
    pub fn total(&self) -> f64 {
        self.queued + self.ran
    }
}

fn seconds(from: DateTime<Utc>, to: DateTime<Utc>) -> f64 {
    ((to - from).num_milliseconds().max(0)) as f64 / 1000.0
}

/// How long `ti` queued and ran. `None` when it has no time of its own: it
/// never ran, or its dates are left over from an earlier try.
pub fn task_time(ti: &TaskInstance, now: DateTime<Utc>) -> Option<TaskTime> {
    let (q, s, e) = (ti.queued_when, ti.start_date, ti.end_date);
    match ti.state {
        TiState::Skipped
        | TiState::UpstreamFailed
        | TiState::Removed
        | TiState::NoStatus
        | TiState::Scheduled
        | TiState::Unknown(_) => None,
        TiState::Queued => {
            let q = q.filter(|q| s.is_none_or(|s| *q > s))?;
            Some(TaskTime {
                queued: seconds(q, now),
                ran: 0.0,
                waiting: true,
            })
        }
        TiState::Running
        | TiState::Deferred
        | TiState::UpForReschedule
        | TiState::Restarting
        | TiState::Success
        | TiState::Failed
        | TiState::UpForRetry => {
            let s = s?;
            let open = matches!(
                ti.state,
                TiState::Running
                    | TiState::Deferred
                    | TiState::UpForReschedule
                    | TiState::Restarting
            );
            let ran = match e {
                Some(e) => seconds(s, e),
                None if open => seconds(s, now),
                None => return None,
            };
            let queued = q.filter(|q| *q < s).map_or(0.0, |q| seconds(q, s));
            Some(TaskTime {
                queued,
                ran,
                waiting: false,
            })
        }
    }
}

/// The instance with the longest total, for a mapped task's own bar.
pub fn longest_time(tis: &[&TaskInstance], now: DateTime<Utc>) -> Option<TaskTime> {
    tis.iter()
        .filter_map(|ti| task_time(ti, now))
        .max_by(|a, b| a.total().total_cmp(&b.total()))
}

/// The longest total, or 0.0 when there is none.
pub fn scale(times: impl IntoIterator<Item = TaskTime>) -> f64 {
    times.into_iter().map(|t| t.total()).fold(0.0, f64::max)
}

/// The bar's text, not padded, for a cell `chars` wide. A full cell is
/// `scale`. Every bar is at least one eighth long. The queued part is whole
/// `░` characters and leaves the run part at least one eighth.
pub fn bar_text(time: TaskTime, scale: f64, chars: usize) -> String {
    let most = chars * 8;
    let len = if scale > 0.0 {
        ((time.total() / scale * most as f64).round() as usize).clamp(1, most)
    } else {
        1
    };
    if time.waiting {
        let shade = ((len as f64 / 8.0).round() as usize).clamp(1, chars);
        return "░".repeat(shade);
    }
    let queued = if scale > 0.0 {
        (time.queued / scale * chars as f64).round() as usize
    } else {
        0
    };
    let queued = queued.min((len - 1) / 8);
    let run = len - queued * 8;
    let mut text = "░".repeat(queued);
    text.push_str(&"█".repeat(run / 8));
    if run % 8 > 0 {
        text.push(EIGHTHS[run % 8 - 1]);
    }
    text
}

/// One row of the grid while bars are on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GridRow {
    /// A task, by its place in the task order.
    Task(usize),
    /// One map index of a mapped task.
    Instance { task: usize, map_index: i64 },
    /// The instances past `INSTANCE_ROW_CAP`. The cursor never stops here.
    More { task: usize, hidden: usize },
}

/// The grid's rows. `instances[t]` is task `t`'s sorted map indexes, empty
/// for a plain task.
pub fn grid_rows(instances: &[Vec<i64>]) -> Vec<GridRow> {
    let mut rows = Vec::new();
    for (task, indexes) in instances.iter().enumerate() {
        rows.push(GridRow::Task(task));
        rows.extend(
            indexes
                .iter()
                .take(INSTANCE_ROW_CAP)
                .map(|&map_index| GridRow::Instance { task, map_index }),
        );
        if indexes.len() > INSTANCE_ROW_CAP {
            rows.push(GridRow::More {
                task,
                hidden: indexes.len() - INSTANCE_ROW_CAP,
            });
        }
    }
    rows
}

/// The row the cursor is on: `pick`'s instance row when it has one, else the task row.
pub fn cursor_row(rows: &[GridRow], task: usize, pick: Option<i64>) -> Option<usize> {
    pick.and_then(|map_index| {
        rows.iter()
            .position(|r| *r == GridRow::Instance { task, map_index })
    })
    .or_else(|| rows.iter().position(|r| *r == GridRow::Task(task)))
}

/// The next row up or down that is not a `More` row. `None` past either end.
pub fn next_row(rows: &[GridRow], at: usize, down: bool) -> Option<usize> {
    let stops = |i: &usize| !matches!(rows[*i], GridRow::More { .. });
    if down {
        (at + 1..rows.len()).find(stops)
    } else {
        (0..at).rev().find(stops)
    }
}

#[cfg(test)]
mod tests {
    use super::GridRow::{Instance, More, Task};
    use super::*;
    use chrono::{DateTime, Utc};
    use serde_json::{Value, json};

    fn at(clock: &str) -> Value {
        json!(format!("2026-12-03T{clock}Z"))
    }

    fn now() -> DateTime<Utc> {
        "2026-12-03T06:15:00Z".parse().unwrap()
    }

    /// A task instance in `state` (`None` for no state) with the given clock times.
    fn ti(
        state: Option<&str>,
        queued: Option<&str>,
        start: Option<&str>,
        end: Option<&str>,
    ) -> TaskInstance {
        let time = |c: Option<&str>| c.map_or(Value::Null, at);
        serde_json::from_value(json!({
            "dag_id": "d", "dag_run_id": "r", "task_id": "t", "map_index": -1,
            "state": state, "try_number": 1,
            "queued_when": time(queued), "start_date": time(start), "end_date": time(end),
        }))
        .unwrap()
    }

    fn t(queued: f64, ran: f64) -> TaskTime {
        TaskTime {
            queued,
            ran,
            waiting: false,
        }
    }

    #[test]
    fn finished_task_has_queue_and_run_time() {
        let done = ti(
            Some("success"),
            Some("06:00:00"),
            Some("06:00:30"),
            Some("06:02:30"),
        );
        assert_eq!(task_time(&done, now()), Some(t(30.0, 120.0)));
    }

    #[test]
    fn running_task_runs_up_to_now() {
        let running = ti(Some("running"), None, Some("06:10:00"), None);
        assert_eq!(task_time(&running, now()).map(|t| t.ran), Some(300.0));
    }

    #[test]
    fn queued_task_waits_up_to_now() {
        let queued = ti(Some("queued"), Some("06:11:00"), None, None);
        assert_eq!(
            task_time(&queued, now()),
            Some(TaskTime {
                queued: 240.0,
                ran: 0.0,
                waiting: true
            })
        );
    }

    #[test]
    fn queued_after_an_old_start_counts_only_the_wait() {
        let queued = ti(
            Some("queued"),
            Some("06:10:00"),
            Some("06:00:00"),
            Some("06:02:00"),
        );
        assert_eq!(
            task_time(&queued, now()),
            Some(TaskTime {
                queued: 300.0,
                ran: 0.0,
                waiting: true
            })
        );
    }

    #[test]
    fn cleared_and_scheduled_tasks_have_no_time() {
        for state in [None, Some("scheduled")] {
            let left = ti(state, Some("05:59:00"), Some("06:00:00"), Some("06:02:00"));
            assert_eq!(task_time(&left, now()), None, "{state:?}");
        }
    }

    #[test]
    fn states_that_did_not_run_have_no_time() {
        for state in ["skipped", "upstream_failed", "removed"] {
            let never = ti(Some(state), None, Some("06:00:00"), Some("06:00:00"));
            assert_eq!(task_time(&never, now()), None, "{state}");
        }
    }

    #[test]
    fn unknown_state_has_no_time() {
        let odd = ti(
            Some("some_new_state"),
            None,
            Some("06:00:00"),
            Some("06:02:00"),
        );
        assert_eq!(task_time(&odd, now()), None);
    }

    #[test]
    fn a_queue_after_the_start_is_not_a_queue() {
        let done = ti(
            Some("success"),
            Some("06:05:00"),
            Some("06:00:00"),
            Some("06:02:00"),
        );
        assert_eq!(task_time(&done, now()), Some(t(0.0, 120.0)));
    }

    #[test]
    fn no_start_means_no_time() {
        assert_eq!(
            task_time(&ti(Some("success"), None, None, None), now()),
            None
        );
        let failed = ti(Some("failed"), Some("06:00:00"), None, None);
        assert_eq!(task_time(&failed, now()), None);
    }

    #[test]
    fn backwards_dates_clamp_to_zero() {
        let skewed = ti(Some("success"), None, Some("06:05:00"), Some("06:00:00"));
        assert_eq!(task_time(&skewed, now()), Some(t(0.0, 0.0)));
    }

    #[test]
    fn longest_instance_wins() {
        let a = ti(Some("success"), None, Some("06:00:00"), Some("06:01:00"));
        let b = ti(Some("failed"), None, Some("06:00:00"), Some("06:05:00"));
        let c = ti(Some("success"), None, Some("06:00:00"), Some("06:02:00"));
        let none = ti(Some("skipped"), None, Some("06:00:00"), Some("07:00:00"));
        assert_eq!(
            longest_time(&[&a, &b, &c, &none], now()),
            Some(t(0.0, 300.0))
        );
        assert_eq!(longest_time(&[], now()), None);
        assert_eq!(longest_time(&[&none], now()), None);
    }

    #[test]
    fn scale_is_the_longest_total() {
        assert_eq!(scale([t(30.0, 120.0), t(0.0, 300.0)]), 300.0);
        assert_eq!(scale([]), 0.0);
    }

    #[test]
    fn full_scale_fills_the_cell() {
        assert_eq!(bar_text(t(0.0, 60.0), 60.0, 9), "█████████");
    }

    #[test]
    fn half_scale_ends_in_an_eighth() {
        assert_eq!(bar_text(t(0.0, 30.0), 60.0, 9), "████▌");
    }

    #[test]
    fn tiny_time_still_gets_a_sliver() {
        assert_eq!(bar_text(t(0.0, 1.0), 3600.0, 9), "▏");
    }

    #[test]
    fn zero_scale_draws_slivers() {
        assert_eq!(bar_text(t(0.0, 0.0), 0.0, 9), "▏");
    }

    #[test]
    fn queue_part_is_whole_shade_characters() {
        assert_eq!(bar_text(t(20.0, 40.0), 60.0, 9), "░░░██████");
    }

    #[test]
    fn short_queue_is_hidden() {
        assert_eq!(bar_text(t(2.0, 58.0), 60.0, 9), "█████████");
    }

    #[test]
    fn the_queue_leaves_room_for_the_run() {
        assert_eq!(bar_text(t(60.0, 1.0), 61.0, 9), "░░░░░░░░█");
    }

    #[test]
    fn waiting_bar_is_all_shade() {
        let waiting = |queued| TaskTime {
            queued,
            ran: 0.0,
            waiting: true,
        };
        assert_eq!(bar_text(waiting(20.0), 60.0, 9), "░░░");
        assert_eq!(bar_text(waiting(1.0), 3600.0, 9), "░");
    }

    #[test]
    fn plain_tasks_are_one_row_each() {
        assert_eq!(grid_rows(&[vec![], vec![]]), [Task(0), Task(1)]);
    }

    #[test]
    fn mapped_tasks_list_their_instances() {
        assert_eq!(
            grid_rows(&[vec![], vec![0, 1, 2], vec![]]),
            [
                Task(0),
                Task(1),
                Instance {
                    task: 1,
                    map_index: 0
                },
                Instance {
                    task: 1,
                    map_index: 1
                },
                Instance {
                    task: 1,
                    map_index: 2
                },
                Task(2),
            ]
        );
    }

    #[test]
    fn more_than_fifty_instances_end_in_a_more_row() {
        let rows = grid_rows(&[(0..60).collect()]);
        assert_eq!(rows.len(), 52);
        assert_eq!(
            rows[50],
            Instance {
                task: 0,
                map_index: 49
            }
        );
        assert_eq!(
            rows[51],
            More {
                task: 0,
                hidden: 10
            }
        );
    }

    #[test]
    fn the_cursor_sits_on_the_picked_instance_row() {
        let rows = grid_rows(&[vec![], vec![0, 1, 2]]);
        assert_eq!(cursor_row(&rows, 1, Some(2)), Some(4));
        assert_eq!(cursor_row(&rows, 1, None), Some(1));
    }

    #[test]
    fn a_pick_with_no_row_falls_back_to_the_task_row() {
        let rows = grid_rows(&[vec![], vec![0, 1, 2]]);
        assert_eq!(cursor_row(&rows, 1, Some(30)), Some(1));
        assert_eq!(cursor_row(&rows, 9, None), None);
    }

    #[test]
    fn next_row_skips_the_more_row() {
        let rows = grid_rows(&[(0..51).collect(), vec![]]);
        assert_eq!(rows[51], More { task: 0, hidden: 1 });
        assert_eq!(next_row(&rows, 50, true), Some(52));
        assert_eq!(next_row(&rows, 52, false), Some(50));
        assert_eq!(next_row(&rows, 0, false), None);
        assert_eq!(next_row(&rows, 52, true), None);
    }
}
