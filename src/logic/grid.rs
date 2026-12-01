//! Pure pieces of the DAG details grid: task order, bar chart, cell text, scrolling.

use std::collections::{BTreeSet, HashMap, HashSet};

use chrono::{DateTime, Utc};

use crate::airflow::types::{DagRun, RunState, Task, TaskInstance, TiState};
use crate::logic::states::ti_symbol;

/// Width of one run column.
pub const COL_WIDTH: u16 = 6;
/// Rows of the duration bar chart.
pub const BAR_ROWS: u16 = 3;
pub const LABEL_MIN: u16 = 22;
const LABEL_MAX: u16 = 34;
const BLOCKS: [char; 9] = [' ', '▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'];

/// Task ids with every task after the tasks it depends on. Tasks that are
/// ready together go in id order. Tasks in a cycle, if the data has one, come
/// last in id order.
pub fn task_order(tasks: &[Task]) -> Vec<String> {
    let ids: BTreeSet<&str> = tasks.iter().map(|t| t.task_id.as_str()).collect();
    let mut waiting_on: HashMap<&str, usize> = ids.iter().map(|id| (*id, 0)).collect();
    let mut downstream: HashMap<&str, BTreeSet<&str>> = HashMap::new();
    for task in tasks {
        for next in &task.downstream_task_ids {
            let (from, to) = (task.task_id.as_str(), next.as_str());
            if ids.contains(to) && downstream.entry(from).or_default().insert(to) {
                *waiting_on.get_mut(to).expect("every id is counted") += 1;
            }
        }
    }
    let mut ready: BTreeSet<&str> = ids
        .iter()
        .copied()
        .filter(|id| waiting_on[id] == 0)
        .collect();
    let mut order: Vec<String> = Vec::with_capacity(ids.len());
    let mut placed: HashSet<&str> = HashSet::new();
    while let Some(id) = ready.pop_first() {
        placed.insert(id);
        order.push(id.to_string());
        for next in downstream.get(id).into_iter().flatten() {
            let n = waiting_on.get_mut(next).expect("every id is counted");
            *n -= 1;
            if *n == 0 {
                ready.insert(next);
            }
        }
    }
    order.extend(
        ids.iter()
            .filter(|id| !placed.contains(**id))
            .map(|id| id.to_string()),
    );
    order
}

/// What follows a mapped task's name in the task column.
pub const MAPPED_MARK: &str = " [ ]";

/// Width of the task label column: the longest task id, with the mark of a
/// mapped task, plus a gap, within limits. Each item is `(task id, mapped)`.
pub fn label_width<'a>(tasks: impl IntoIterator<Item = (&'a str, bool)>) -> u16 {
    let longest = tasks
        .into_iter()
        .map(|(id, mapped)| id.chars().count() + if mapped { MAPPED_MARK.len() } else { 0 })
        .max()
        .unwrap_or(0);
    (longest as u16 + 2).clamp(LABEL_MIN, LABEL_MAX)
}

/// How many run columns fit next to a label column.
pub fn visible_run_count(width: u16, label_width: u16, col_width: u16) -> usize {
    usize::from(width.saturating_sub(label_width) / col_width.max(1))
}

/// One row of text per bar row, top to bottom, one char per run. The longest
/// run fills every row. `None` and zero are blank.
pub fn duration_bars(durations: &[Option<f64>], rows: u16) -> Vec<Vec<char>> {
    let max = durations.iter().flatten().copied().fold(0.0_f64, f64::max);
    let levels = f64::from(rows) * 8.0;
    // Eighths of a row each bar is tall. A real but tiny duration still shows a sliver.
    let heights: Vec<usize> = durations
        .iter()
        .map(|d| match d {
            Some(v) if *v > 0.0 && max > 0.0 => ((v / max * levels).round() as usize).max(1),
            _ => 0,
        })
        .collect();
    (0..rows)
        .map(|row| {
            let base = usize::from(rows - 1 - row) * 8;
            heights
                .iter()
                .map(|h| BLOCKS[h.saturating_sub(base).min(8)])
                .collect()
        })
        .collect()
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MappedSummary {
    pub total: usize,
    pub failed: usize,
    pub overall: TiState,
}

pub fn mapped_summary(tis: &[&TaskInstance]) -> MappedSummary {
    let states: Vec<TiState> = tis.iter().map(|t| t.state.clone()).collect();
    MappedSummary {
        total: tis.len(),
        failed: states.iter().filter(|s| **s == TiState::Failed).count(),
        overall: overall_state(&states),
    }
}

/// The state that stands for a group. Airflow's own order puts the worst
/// first. An empty group, or a state this app doesn't know, counts as no status.
pub fn overall_state(states: &[TiState]) -> TiState {
    fn rank(s: &TiState) -> usize {
        match s {
            TiState::Failed => 0,
            TiState::UpstreamFailed => 1,
            TiState::UpForRetry => 2,
            TiState::UpForReschedule => 3,
            TiState::Queued => 4,
            TiState::Scheduled => 5,
            TiState::Deferred => 6,
            TiState::Running => 7,
            TiState::Restarting => 8,
            TiState::NoStatus | TiState::Unknown(_) => 9,
            TiState::Success => 10,
            TiState::Skipped => 11,
            TiState::Removed => 12,
        }
    }
    states
        .iter()
        .min_by_key(|s| rank(s))
        .cloned()
        .unwrap_or(TiState::NoStatus)
}

/// What one grid cell shows and the state that picks its color.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GridCell {
    pub text: String,
    pub state: TiState,
}

/// `tis` are the task instances of one task in one run.
pub fn cell(is_mapped: bool, tis: &[&TaskInstance]) -> GridCell {
    let summary = mapped_summary(tis);
    let mapped = is_mapped || tis.iter().any(|t| t.map_index >= 0);
    let text = if mapped && summary.failed > 0 {
        let full = format!("{}✗/{}", summary.failed, summary.total);
        // A column is 6 wide and needs a gap
        if full.chars().count() < usize::from(COL_WIDTH) {
            full
        } else {
            format!("{}✗", summary.failed)
        }
    } else {
        ti_symbol(&summary.overall).0.to_string()
    };
    GridCell {
        text,
        state: summary.overall,
    }
}

/// Seconds a run took. A run still going counts up to `now`. A run that never started has none.
pub fn run_duration(run: &DagRun, now: DateTime<Utc>) -> Option<f64> {
    let start = run.start_date?;
    let end = match (run.end_date, &run.state) {
        (Some(end), _) => end,
        (None, RunState::Running | RunState::Queued) => now,
        (None, _) => return None,
    };
    Some((end - start).num_milliseconds().max(0) as f64 / 1000.0)
}

/// First run shown, as an index into the newest-first run list, so that the
/// cursor's run is on screen. `scroll` is kept when it already is.
pub fn window_start(scroll: usize, cursor_run: Option<usize>, visible: usize, len: usize) -> usize {
    let visible = visible.max(1);
    let start = scroll.min(len.saturating_sub(visible));
    match cursor_run {
        Some(c) if c < start => c,
        Some(c) if c >= start + visible => c + 1 - visible,
        _ => start,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn task(id: &str, down: &[&str]) -> Task {
        serde_json::from_value(serde_json::json!({
            "task_id": id, "downstream_task_ids": down,
        }))
        .unwrap()
    }

    fn ti(task_id: &str, map_index: i64, state: &str) -> TaskInstance {
        serde_json::from_value(serde_json::json!({
            "dag_id": "d", "dag_run_id": "r", "task_id": task_id, "map_index": map_index,
            "state": state, "try_number": 1,
        }))
        .unwrap()
    }

    fn run(state: &str, start: Option<&str>, end: Option<&str>) -> DagRun {
        serde_json::from_value(serde_json::json!({
            "dag_id": "d", "dag_run_id": "r", "run_type": "scheduled", "state": state,
            "start_date": start, "end_date": end,
        }))
        .unwrap()
    }

    #[test]
    fn task_order_is_topological_with_id_ties() {
        let tasks = [
            task("load", &[]),
            task("extract_b", &["load"]),
            task("extract_a", &["load"]),
            task("start", &["extract_b", "extract_a"]),
        ];
        assert_eq!(
            task_order(&tasks),
            ["start", "extract_a", "extract_b", "load"]
        );
    }

    #[test]
    fn task_order_never_loops_on_cycles_or_unknown_ids() {
        let tasks = [
            task("a", &["b", "ghost"]),
            task("b", &["a"]),
            task("c", &[]),
            task("c", &[]),
        ];
        let order = task_order(&tasks);
        assert_eq!(order, ["c", "a", "b"]);
    }

    #[test]
    fn label_width_fits_the_longest_id_within_limits() {
        assert_eq!(label_width([("a", false)]), LABEL_MIN);
        assert_eq!(label_width([("record_silver_refresh_task", false)]), 28);
        assert_eq!(label_width([(&*"x".repeat(80), false)]), 34);
        assert_eq!(label_width([]), LABEL_MIN);
    }

    #[test]
    fn a_mapped_task_counts_its_marker() {
        // 26 + 4 + 2
        assert_eq!(label_width([("record_silver_refresh_task", true)]), 32);
        assert_eq!(label_width([(&*"x".repeat(80), true)]), 34);
    }

    #[test]
    fn visible_run_count_divides_the_room_left() {
        assert_eq!(visible_run_count(120, 30, 6), 15);
        assert_eq!(visible_run_count(20, 30, 6), 0);
    }

    #[test]
    fn duration_bars_max_fills_rows() {
        let bars = duration_bars(&[Some(13.0), Some(12.0), Some(41.0)], 3);
        assert_eq!(bars.len(), 3);
        for row in &bars {
            assert_eq!(row[2], '█');
        }
        assert_eq!(bars[0][0], ' ');
        assert_eq!(bars[2][0], '█');
        assert_eq!(bars[0][1], ' ');
        assert_eq!(bars[2][1], '▇');
    }

    #[test]
    fn duration_bars_none_is_blank() {
        let bars = duration_bars(&[None, Some(5.0), Some(0.0)], 3);
        for row in &bars {
            assert_eq!(row[0], ' ');
            assert_eq!(row[2], ' ');
        }
        assert_eq!(bars[2][1], '█');
        assert_eq!(duration_bars(&[None, None], 3), vec![vec![' '; 2]; 3]);
        assert_eq!(duration_bars(&[], 3), vec![Vec::<char>::new(); 3]);
    }

    #[test]
    fn tiny_but_real_durations_show_a_sliver() {
        let bars = duration_bars(&[Some(1.0), Some(10_000.0)], 3);
        assert_eq!(bars[2][0], '▁');
    }

    #[test]
    fn overall_state_follows_airflow_priority() {
        use TiState::*;
        assert_eq!(overall_state(&[Success, Failed, Running]), Failed);
        assert_eq!(overall_state(&[Success, Skipped]), Success);
        assert_eq!(overall_state(&[]), NoStatus);
        assert_eq!(
            overall_state(&[Running, Queued, UpstreamFailed]),
            UpstreamFailed
        );
        assert_eq!(overall_state(&[Removed, Skipped]), Skipped);
        assert_eq!(overall_state(&[Success, NoStatus]), NoStatus);
        assert_eq!(overall_state(&[Restarting, Running]), Running);
    }

    #[test]
    fn mapped_cell_text() {
        let mut tis: Vec<TaskInstance> = (0..40).map(|i| ti("t", i, "success")).collect();
        for t in tis.iter_mut().take(3) {
            t.state = TiState::Failed;
        }
        let refs: Vec<&TaskInstance> = tis.iter().collect();
        let summary = mapped_summary(&refs);
        assert_eq!(
            summary,
            MappedSummary {
                total: 40,
                failed: 3,
                overall: TiState::Failed
            }
        );
        assert_eq!(cell(true, &refs).text, "3✗/40");

        let fine: Vec<TaskInstance> = (0..4).map(|i| ti("t", i, "success")).collect();
        let refs: Vec<&TaskInstance> = fine.iter().collect();
        assert_eq!(cell(true, &refs).text, "■");
    }

    #[test]
    fn a_wide_mapped_count_falls_back_to_the_failure_count() {
        let tis: Vec<TaskInstance> = (0..120).map(|i| ti("t", i, "failed")).collect();
        let refs: Vec<&TaskInstance> = tis.iter().collect();
        assert_eq!(cell(true, &refs).text, "120✗");
    }

    #[test]
    fn grid_handles_null_dates_and_empty_mapping() {
        let now: DateTime<Utc> = "2026-11-28T10:00:00Z".parse().unwrap();
        let going = run("running", Some("2026-11-28T09:30:00Z"), None);
        assert_eq!(run_duration(&going, now), Some(1800.0));
        let queued = run("queued", None, None);
        assert_eq!(run_duration(&queued, now), None);
        let done = run(
            "success",
            Some("2026-11-28T09:00:00Z"),
            Some("2026-11-28T09:12:00Z"),
        );
        assert_eq!(run_duration(&done, now), Some(720.0));

        assert_eq!(cell(true, &[]).text, "·");
        assert_eq!(cell(false, &[]).text, "·");
        let one = ti("t", -1, "failed");
        assert_eq!(cell(false, &[&one]).text, "✗");
    }

    #[test]
    fn window_follows_the_cursor_and_keeps_scroll_otherwise() {
        assert_eq!(window_start(0, None, 5, 20), 0);
        assert_eq!(window_start(3, None, 5, 20), 3);
        assert_eq!(window_start(0, Some(7), 5, 20), 3);
        assert_eq!(window_start(10, Some(2), 5, 20), 2);
        assert_eq!(window_start(6, Some(8), 5, 20), 6);
        assert_eq!(window_start(30, None, 5, 20), 15);
        assert_eq!(window_start(0, Some(0), 5, 0), 0);
    }
}
