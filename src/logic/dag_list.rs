use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};

use crate::airflow::types::{Dag, DagRun, ImportError, RunState};
use crate::logic::format::schedule_short;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DagGroup {
    FailingNow,
    RecoveredRecently,
    Other,
    /// The one group of a filtered list. It has no heading, and no row's
    /// `group` is ever `Matches`.
    Matches,
}

/// The DAG list's `P` and `R` settings.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ListFilter {
    pub hide_paused: bool,
    pub only_running: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DagRow {
    pub dag_id: String,
    /// Only when it differs from `dag_id`.
    pub display_name: Option<String>,
    pub description: Option<String>,
    pub group: DagGroup,
    pub paused: bool,
    /// One of the 10 newest runs is running.
    pub running: bool,
    pub schedule: String,
    /// The newest run: its state, when it started and how long it took.
    /// `None` for the duration while it runs.
    pub last_run: Option<(RunState, DateTime<Utc>, Option<f64>)>,
    /// Oldest first, at most 10.
    pub recent: Vec<RunState>,
    pub next_run: Option<DateTime<Utc>>,
    pub tags: Vec<String>,
    /// The labels in `tags` that are local on this DAG. Empty until the model fills it.
    pub local_tags: Vec<String>,
    pub failures_24h: u32,
    pub import_error: bool,
}

/// One line of the DAG list: a DAG, or a file that failed to load and so
/// produced no DAG.
#[derive(Debug, Clone, PartialEq)]
pub enum ListRow {
    Dag(DagRow),
    BrokenFile {
        /// Relative to the remote DAGs folder when the file is inside it.
        file: String,
        line: Option<u32>,
        message: String,
    },
}

impl ListRow {
    /// Identifies the row across refreshes. A DAG id, or the file of a broken file.
    pub fn key(&self) -> &str {
        match self {
            ListRow::Dag(row) => &row.dag_id,
            ListRow::BrokenFile { file, .. } => file,
        }
    }

    pub fn dag(&self) -> Option<&DagRow> {
        match self {
            ListRow::Dag(row) => Some(row),
            ListRow::BrokenFile { .. } => None,
        }
    }
}

/// Import-error files, for [`is_failing_now`].
pub fn import_files(import_errors: &[ImportError]) -> HashSet<&str> {
    import_errors.iter().map(|e| e.filename.as_str()).collect()
}

/// The latest finished run failed, or the DAG's file has an import error.
/// A running or queued run does not hide the finished one before it. A paused
/// DAG only counts for an import error.
pub fn is_failing_now(dag: &Dag, runs: Option<&Vec<DagRun>>, import_files: &HashSet<&str>) -> bool {
    dag.has_import_errors == Some(true)
        || import_files.contains(dag.fileloc.as_str())
        || !dag.is_paused
            && runs
                .into_iter()
                .flatten()
                .filter(|r| matches!(r.state, RunState::Success | RunState::Failed))
                .max_by_key(|r| (r.end_date, r.start_date))
                .is_some_and(|r| r.state == RunState::Failed)
}

/// Import errors of files that no listed DAG comes from.
pub fn broken_file_errors<'a>(
    dags: &'a [Dag],
    import_errors: &'a [ImportError],
) -> impl Iterator<Item = &'a ImportError> {
    let loaded: HashSet<&str> = dags.iter().map(|d| d.fileloc.as_str()).collect();
    import_errors
        .iter()
        .filter(move |e| !loaded.contains(e.filename.as_str()))
}

/// Rows in display order. Empty groups are left out. `recent` holds each DAG's
/// runs newest first. Paused DAGs are always in `Other`, and dropped from it
/// when `filter.hide_paused`. Broken files come first in `FailingNow`, and only
/// when `show_broken_files`. With `filter.only_running`, only running DAGs are
/// left, in their usual groups, and no broken files.
#[allow(clippy::too_many_arguments)]
pub fn build_rows(
    dags: &[Dag],
    recent: &HashMap<String, Vec<DagRun>>,
    failures_24h: &HashMap<String, u32>,
    import_errors: &[ImportError],
    remote_dags: Option<&str>,
    visible: &dyn Fn(&str) -> bool,
    filter: ListFilter,
    show_broken_files: bool,
) -> Vec<(DagGroup, Vec<ListRow>)> {
    let files = import_files(import_errors);
    let mut groups: [Vec<DagRow>; 3] = Default::default();
    for dag in dags.iter().filter(|d| visible(&d.dag_id)) {
        let runs = recent.get(&dag.dag_id);
        let failures = failures_24h.get(&dag.dag_id).copied().unwrap_or(0);
        let (group, slot) = if is_failing_now(dag, runs, &files) {
            (DagGroup::FailingNow, 0)
        } else if dag.is_paused && filter.hide_paused {
            continue;
        } else if failures > 0 && !dag.is_paused {
            (DagGroup::RecoveredRecently, 1)
        } else {
            (DagGroup::Other, 2)
        };
        let row = row(dag, group, runs, failures, &files);
        if filter.only_running && !row.running {
            continue;
        }
        groups[slot].push(row);
    }
    let mut broken: Vec<ListRow> = if show_broken_files && !filter.only_running {
        broken_file_errors(dags, import_errors)
            .map(|error| {
                let summary = import_summary(error, remote_dags);
                ListRow::BrokenFile {
                    file: summary.file,
                    line: summary.line,
                    message: summary.message,
                }
            })
            .collect()
    } else {
        Vec::new()
    };
    broken.sort_by(|a, b| a.key().cmp(b.key()));
    let order = [
        DagGroup::FailingNow,
        DagGroup::RecoveredRecently,
        DagGroup::Other,
    ];
    order
        .into_iter()
        .zip(groups)
        .map(|(group, mut dag_rows)| {
            dag_rows.sort_by(|a, b| a.dag_id.cmp(&b.dag_id));
            let mut rows = if group == DagGroup::FailingNow {
                std::mem::take(&mut broken)
            } else {
                Vec::new()
            };
            rows.extend(dag_rows.into_iter().map(ListRow::Dag));
            (group, rows)
        })
        .filter(|(_, rows)| !rows.is_empty())
        .collect()
}

/// The longest a display name in the DAG list gets before it is cut.
pub const NAME_MAX: usize = 40;

/// The DAG's display name, when it says something its id does not.
fn display_name(dag: &Dag) -> Option<&str> {
    dag.dag_display_name
        .as_deref()
        .filter(|n| !n.trim().is_empty() && *n != dag.dag_id)
}

/// How many characters the DAG list's name column needs, at most `NAME_MAX`.
/// `0` when no DAG has a display name.
pub fn name_width(dags: &[Dag]) -> usize {
    dags.iter()
        .filter_map(display_name)
        .map(|n| n.chars().count())
        .max()
        .unwrap_or(0)
        .min(NAME_MAX)
}

fn row(
    dag: &Dag,
    group: DagGroup,
    runs: Option<&Vec<DagRun>>,
    failures_24h: u32,
    files: &HashSet<&str>,
) -> DagRow {
    let runs = runs.map(Vec::as_slice).unwrap_or_default();
    let last_run = runs.first().and_then(|run| {
        let started = run.start_date.or(run.logical_date)?;
        let secs = match (run.start_date, run.end_date) {
            (Some(start), Some(end)) => Some((end - start).num_milliseconds() as f64 / 1000.0),
            _ => None,
        };
        Some((run.state.clone(), started, secs))
    });
    DagRow {
        dag_id: dag.dag_id.clone(),
        display_name: display_name(dag).map(Into::into),
        description: dag.description.clone().filter(|d| !d.is_empty()),
        group,
        paused: dag.is_paused,
        running: runs.iter().take(10).any(|r| r.state == RunState::Running),
        schedule: schedule_short(
            dag.schedule_interval.as_ref(),
            dag.timetable_description.as_deref(),
        ),
        last_run,
        recent: runs
            .iter()
            .take(10)
            .rev()
            .map(|r| r.state.clone())
            .collect(),
        next_run: if dag.is_paused {
            None
        } else {
            dag.next_dagrun_create_after
        },
        tags: dag.tags.iter().map(|t| t.name.clone()).collect(),
        local_tags: Vec::new(),
        failures_24h,
        import_error: dag.has_import_errors == Some(true) || files.contains(dag.fileloc.as_str()),
    }
}

/// The one-line form of an import error for the banner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportSummary {
    /// Relative to the remote DAGs folder when the file is inside it.
    pub file: String,
    /// The line of the file named in the trace, when the trace names one.
    pub line: Option<u32>,
    /// The last line of the trace.
    pub message: String,
}

pub fn import_summary(error: &ImportError, remote_dags: Option<&str>) -> ImportSummary {
    ImportSummary {
        file: relative_file(&error.filename, remote_dags),
        line: trace_line(&error.stack_trace, &error.filename),
        message: error
            .stack_trace
            .lines()
            .rev()
            .find(|l| !l.trim().is_empty())
            .unwrap_or("")
            .trim()
            .to_string(),
    }
}

fn relative_file(file: &str, remote_dags: Option<&str>) -> String {
    if let Some(root) = remote_dags {
        let root = root.trim_end_matches('/');
        if let Some(rest) = file.strip_prefix(root).and_then(|r| r.strip_prefix('/')) {
            return rest.to_string();
        }
    }
    match file.rfind("/dags/") {
        Some(i) => file[i + "/dags/".len()..].to_string(),
        None => file.rsplit('/').next().unwrap_or(file).to_string(),
    }
}

/// The last frame in the trace that is in `file`.
fn trace_line(trace: &str, file: &str) -> Option<u32> {
    let marker = format!("File \"{file}\", line ");
    trace.lines().rev().find_map(|l| {
        let rest = l.trim_start().strip_prefix(&marker)?;
        let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
        digits.parse().ok()
    })
}

#[cfg(test)]
mod summary_tests {
    use super::*;

    fn error(file: &str, trace: &str) -> ImportError {
        serde_json::from_value(serde_json::json!({
            "filename": file, "stack_trace": trace, "timestamp": null,
        }))
        .unwrap()
    }

    const TRACE: &str = "Traceback (most recent call last):\n  File \"<frozen importlib._bootstrap>\", line 241, in _call\n  File \"/opt/airflow/dags/sub/broken_dag.py\", line 2, in <module>\n    import nope\nModuleNotFoundError: No module named 'nope'\n";

    #[test]
    fn file_is_relative_to_the_remote_dags_folder() {
        let e = error("/opt/airflow/dags/sub/broken_dag.py", TRACE);
        let s = import_summary(&e, Some("/opt/airflow/dags"));
        assert_eq!(s.file, "sub/broken_dag.py");
        assert_eq!(s.line, Some(2));
        assert_eq!(s.message, "ModuleNotFoundError: No module named 'nope'");
    }

    #[test]
    fn without_a_configured_folder_the_last_dags_directory_is_used() {
        let e = error("/usr/local/airflow/dags/x/y.py", "boom");
        let s = import_summary(&e, None);
        assert_eq!(s.file, "x/y.py");
        assert_eq!(s.line, None);
        assert_eq!(s.message, "boom");
        let e = error("/srv/other/y.py", "");
        assert_eq!(import_summary(&e, None).file, "y.py");
        assert_eq!(import_summary(&e, None).message, "");
    }

    #[test]
    fn syntax_error_trace_gives_its_line() {
        let trace = "Traceback (most recent call last):\n  File \"/d/dags/a.py\", line 7\n    x = (\n        ^\nSyntaxError: '(' was never closed\n";
        let s = import_summary(&error("/d/dags/a.py", trace), Some("/d/dags/"));
        assert_eq!((s.file.as_str(), s.line), ("a.py", Some(7)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dag(id: &str, file: &str) -> Dag {
        serde_json::from_value(serde_json::json!({
            "dag_id": id, "is_paused": false, "fileloc": file, "file_token": "t",
        }))
        .unwrap()
    }

    fn paused(id: &str) -> Dag {
        let mut d = dag(id, &format!("/{id}.py"));
        d.is_paused = true;
        d
    }

    fn run(dag_id: &str, id: &str, state: &str, hour: u32) -> DagRun {
        let at = format!("2026-11-28T{hour:02}:00:00Z");
        let end = (state != "running").then_some(format!("2026-11-28T{hour:02}:30:00Z"));
        serde_json::from_value(serde_json::json!({
            "dag_id": dag_id, "dag_run_id": id, "run_type": "scheduled", "state": state,
            "logical_date": at, "start_date": at, "end_date": end,
        }))
        .unwrap()
    }

    /// Newest first, like the app keeps them.
    fn recent(runs: Vec<DagRun>) -> HashMap<String, Vec<DagRun>> {
        let mut map = HashMap::new();
        crate::logic::runs::merge_recent(&mut map, runs, 10);
        map
    }

    fn import_error(file: &str) -> ImportError {
        serde_json::from_value(serde_json::json!({
            "filename": file, "stack_trace": "x", "timestamp": null,
        }))
        .unwrap()
    }

    fn rows(
        dags: &[Dag],
        recent: &HashMap<String, Vec<DagRun>>,
        failures: &[(&str, u32)],
        errors: &[ImportError],
        hide_paused: bool,
    ) -> Vec<(DagGroup, Vec<DagRow>)> {
        list_rows(dags, recent, failures, errors, hide_paused, true)
            .into_iter()
            .map(|(g, rows)| {
                (
                    g,
                    rows.into_iter().filter_map(|r| r.dag().cloned()).collect(),
                )
            })
            .filter(|(_, rows): &(DagGroup, Vec<DagRow>)| !rows.is_empty())
            .collect()
    }

    fn list_rows(
        dags: &[Dag],
        recent: &HashMap<String, Vec<DagRun>>,
        failures: &[(&str, u32)],
        errors: &[ImportError],
        hide_paused: bool,
        show_broken_files: bool,
    ) -> Vec<(DagGroup, Vec<ListRow>)> {
        let failures = failures.iter().map(|(k, v)| (k.to_string(), *v)).collect();
        build_rows(
            dags,
            recent,
            &failures,
            errors,
            Some("/opt/airflow/dags"),
            &|_| true,
            ListFilter {
                hide_paused,
                ..ListFilter::default()
            },
            show_broken_files,
        )
    }

    fn ids(groups: &[(DagGroup, Vec<DagRow>)], group: DagGroup) -> Vec<&str> {
        groups
            .iter()
            .filter(|(g, _)| *g == group)
            .flat_map(|(_, rows)| rows.iter().map(|r| r.dag_id.as_str()))
            .collect()
    }

    #[test]
    fn latest_failed_run_is_failing_now() {
        let dags = [dag("a", "/a.py"), dag("b", "/b.py")];
        let runs = recent(vec![
            run("a", "1", "success", 1),
            run("a", "2", "failed", 2),
            run("b", "1", "failed", 1),
            run("b", "2", "success", 2),
        ]);
        let groups = rows(&dags, &runs, &[], &[], false);
        assert_eq!(ids(&groups, DagGroup::FailingNow), ["a"]);
        assert_eq!(ids(&groups, DagGroup::Other), ["b"]);
    }

    #[test]
    fn import_error_is_failing_now() {
        let mut flagged = dag("flagged", "/f.py");
        flagged.has_import_errors = Some(true);
        let dags = [flagged, dag("by_file", "/g.py"), dag("fine", "/h.py")];
        let groups = rows(&dags, &HashMap::new(), &[], &[import_error("/g.py")], false);
        assert_eq!(ids(&groups, DagGroup::FailingNow), ["by_file", "flagged"]);
        assert!(groups[0].1.iter().all(|r| r.import_error));
        assert_eq!(ids(&groups, DagGroup::Other), ["fine"]);
    }

    #[test]
    fn recovered_dag_shows_24h_count() {
        let dags = [dag("a", "/a.py")];
        let runs = recent(vec![
            run("a", "1", "failed", 1),
            run("a", "2", "success", 2),
        ]);
        let groups = rows(&dags, &runs, &[("a", 2)], &[], false);
        assert_eq!(ids(&groups, DagGroup::RecoveredRecently), ["a"]);
        assert_eq!(groups[0].1[0].failures_24h, 2);
    }

    #[test]
    fn running_latest_uses_previous_finished_run_for_grouping() {
        let dags = [dag("a", "/a.py"), dag("b", "/b.py")];
        let runs = recent(vec![
            run("a", "1", "failed", 1),
            run("a", "2", "running", 2),
            run("b", "1", "success", 1),
            run("b", "2", "running", 2),
        ]);
        let groups = rows(&dags, &runs, &[], &[], false);
        assert_eq!(ids(&groups, DagGroup::FailingNow), ["a"]);
        let b = &groups[1].1[0];
        assert!(b.running);
        assert_eq!(b.last_run.as_ref().unwrap().0, RunState::Running);
        assert_eq!(b.last_run.as_ref().unwrap().2, None);
    }

    #[test]
    fn paused_rows_hidden_when_requested() {
        let dags = [dag("a", "/a.py"), paused("p"), paused("q")];
        let runs = recent(vec![run("q", "1", "failed", 1)]);
        let shown = rows(&dags, &runs, &[], &[], false);
        assert_eq!(ids(&shown, DagGroup::Other), ["a", "p", "q"]);
        assert!(shown[0].1[1].paused);
        let hidden = rows(&dags, &runs, &[], &[], true);
        assert_eq!(ids(&hidden, DagGroup::Other), ["a"]);
        assert!(ids(&hidden, DagGroup::FailingNow).is_empty());
    }

    #[test]
    fn hide_paused_hides_a_paused_failed_dag() {
        let dags = [paused("q")];
        let runs = recent(vec![run("q", "1", "failed", 1)]);
        assert!(rows(&dags, &runs, &[("q", 1)], &[], true).is_empty());
    }

    #[test]
    fn paused_dag_with_failed_last_run_is_not_failing_now() {
        let d = paused("q");
        let runs = recent(vec![run("q", "1", "failed", 1)]);
        assert!(!is_failing_now(&d, runs.get("q"), &HashSet::new()));
    }

    #[test]
    fn paused_dag_with_import_error_is_still_failing_now() {
        let mut flagged = paused("flagged");
        flagged.has_import_errors = Some(true);
        assert!(is_failing_now(&flagged, None, &HashSet::new()));
        let by_file = paused("by_file");
        let files = HashSet::from(["/by_file.py"]);
        assert!(is_failing_now(&by_file, None, &files));
    }

    #[test]
    fn paused_dags_never_sit_in_failing_or_recent_groups() {
        let dags = [paused("q")];
        let runs = recent(vec![run("q", "1", "failed", 1)]);
        let groups = rows(&dags, &runs, &[("q", 3)], &[], false);
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].0, DagGroup::Other);
        assert_eq!(groups[0].1[0].dag_id, "q");
        assert_eq!(
            groups[0].1[0].last_run.as_ref().unwrap().0,
            RunState::Failed
        );
    }

    #[test]
    fn groups_in_order_and_empty_groups_omitted() {
        let dags = [
            dag("z_ok", "/z.py"),
            dag("a_fail", "/a.py"),
            dag("m_rec", "/m.py"),
        ];
        let runs = recent(vec![
            run("a_fail", "1", "failed", 1),
            run("m_rec", "1", "success", 1),
        ]);
        let groups = rows(&dags, &runs, &[("m_rec", 1)], &[], false);
        let order: Vec<_> = groups.iter().map(|(g, _)| *g).collect();
        assert_eq!(
            order,
            [
                DagGroup::FailingNow,
                DagGroup::RecoveredRecently,
                DagGroup::Other
            ]
        );
        let only = rows(&dags[..1], &HashMap::new(), &[], &[], false);
        assert_eq!(only.len(), 1);
        assert_eq!(only[0].0, DagGroup::Other);
        assert!(rows(&[], &HashMap::new(), &[], &[], false).is_empty());
    }

    #[test]
    fn row_fields_come_from_the_dag_and_its_runs() {
        let mut d = dag("a", "/a.py");
        d.next_dagrun_create_after = Some("2026-11-29T06:00:00Z".parse().unwrap());
        d.tags = vec![crate::airflow::types::Tag { name: "dwh".into() }];
        d.schedule_interval = Some(crate::airflow::types::ScheduleInterval::Cron(
            "0 6 * * *".into(),
        ));
        let runs = recent(vec![
            run("a", "1", "success", 1),
            run("a", "2", "failed", 2),
        ]);
        let groups = rows(&[d], &runs, &[], &[], false);
        let row = &groups[0].1[0];
        assert_eq!(row.schedule, "06:00");
        assert_eq!(row.tags, ["dwh"]);
        assert_eq!(row.recent, [RunState::Success, RunState::Failed]);
        assert_eq!(row.next_run, Some("2026-11-29T06:00:00Z".parse().unwrap()));
        let (state, start, secs) = row.last_run.clone().unwrap();
        assert_eq!(state, RunState::Failed);
        assert_eq!(
            start,
            "2026-11-28T02:00:00Z".parse::<DateTime<Utc>>().unwrap()
        );
        assert_eq!(secs, Some(1800.0));
    }

    #[test]
    fn name_width_is_the_longest_differing_name_capped() {
        let named = |id: &str, name: Option<&str>| {
            let mut d = dag(id, &format!("/{id}.py"));
            d.dag_display_name = name.map(Into::into);
            d
        };
        let dags = [
            named("a", None),
            named("b", Some("b")),
            named("c", Some("Nightly load")),
            named("d", Some(&"x".repeat(50))),
        ];
        assert_eq!(name_width(&dags[..3]), 12);
        assert_eq!(name_width(&dags), NAME_MAX);
        assert_eq!(NAME_MAX, 40);
        assert_eq!(name_width(&dags[..2]), 0);
    }

    #[test]
    fn a_blank_display_name_is_no_name() {
        let mut d = dag("a", "/a.py");
        d.dag_display_name = Some(" \t ".into());
        assert_eq!(name_width(std::slice::from_ref(&d)), 0);
        let groups = rows(&[d], &HashMap::new(), &[], &[], false);
        assert_eq!(groups[0].1[0].display_name, None);
    }

    #[test]
    fn recent_keeps_ten_and_paused_has_no_next_run() {
        let mut p = paused("p");
        p.next_dagrun_create_after = Some("2026-11-29T06:00:00Z".parse().unwrap());
        let runs: Vec<_> = (0..12)
            .map(|i| run("p", &format!("r{i}"), "success", i))
            .collect();
        let groups = rows(&[p], &recent(runs), &[], &[], false);
        assert_eq!(groups[0].1[0].recent.len(), 10);
        assert_eq!(groups[0].1[0].next_run, None);
    }

    #[test]
    fn the_instance_bar_count_equals_the_failing_now_rows() {
        let mut flagged = dag("flagged", "/f.py");
        flagged.has_import_errors = Some(true);
        let dags = [flagged, dag("a", "/a.py"), dag("b", "/b.py"), paused("p")];
        let runs = recent(vec![run("a", "1", "failed", 1), run("p", "1", "failed", 1)]);
        let errors = [import_error("/b.py"), import_error("/gone.py")];
        let groups = list_rows(&dags, &runs, &[], &errors, true, true);
        let failing_rows = groups
            .iter()
            .find(|(g, _)| *g == DagGroup::FailingNow)
            .map_or(0, |(_, rows)| rows.len());
        assert_eq!(
            crate::logic::failing::failing_dags(&dags, &runs, &errors)
                + crate::logic::failing::broken_files(&dags, &errors),
            failing_rows
        );
    }

    #[test]
    fn visible_filter_applies() {
        let dags = [dag("a", "/a.py"), dag("b", "/b.py")];
        let groups = build_rows(
            &dags,
            &HashMap::new(),
            &HashMap::new(),
            &[],
            None,
            &|id| id == "b",
            ListFilter::default(),
            true,
        );
        let groups: Vec<_> = groups
            .into_iter()
            .map(|(g, rows)| {
                (
                    g,
                    rows.into_iter().filter_map(|r| r.dag().cloned()).collect(),
                )
            })
            .collect();
        assert_eq!(ids(&groups, DagGroup::Other), ["b"]);
    }

    fn broken(file: &str, trace: &str) -> ImportError {
        serde_json::from_value(serde_json::json!({
            "filename": file, "stack_trace": trace, "timestamp": null,
        }))
        .unwrap()
    }

    const TRACE: &str = "Traceback (most recent call last):\n  File \"/opt/airflow/dags/broken_dag.py\", line 2, in <module>\n    import nope\nModuleNotFoundError: No module named 'nope'\n";

    #[test]
    fn broken_file_becomes_the_first_failing_row() {
        let dags = [dag("a", "/a.py")];
        let runs = recent(vec![run("a", "1", "failed", 1)]);
        let errors = [broken("/opt/airflow/dags/broken_dag.py", TRACE)];
        let groups = list_rows(&dags, &runs, &[], &errors, false, true);
        let (group, failing) = &groups[0];
        assert_eq!(*group, DagGroup::FailingNow);
        assert_eq!(
            failing[0],
            ListRow::BrokenFile {
                file: "broken_dag.py".into(),
                line: Some(2),
                message: "ModuleNotFoundError: No module named 'nope'".into(),
            }
        );
        assert_eq!(failing[1].key(), "a");
    }

    #[test]
    fn a_broken_file_alone_makes_the_failing_group() {
        let errors = [broken("/opt/airflow/dags/x.py", "boom")];
        let groups = list_rows(&[], &HashMap::new(), &[], &errors, false, true);
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].0, DagGroup::FailingNow);
    }

    #[test]
    fn no_file_row_when_a_listed_dag_comes_from_that_file() {
        let dags = [dag("a", "/opt/airflow/dags/a.py")];
        let errors = [broken("/opt/airflow/dags/a.py", "boom")];
        let groups = list_rows(&dags, &HashMap::new(), &[], &errors, false, true);
        assert_eq!(groups.len(), 1);
        assert!(groups[0].1.iter().all(|r| r.dag().is_some()));
        assert_eq!(groups[0].1.len(), 1);
    }

    #[test]
    fn broken_files_hide_under_a_tag_filter() {
        let errors = [broken("/opt/airflow/dags/x.py", "boom")];
        let groups = list_rows(&[], &HashMap::new(), &[], &errors, false, false);
        assert!(groups.is_empty());
    }

    #[test]
    fn broken_files_stay_when_paused_dags_are_hidden() {
        let dags = [paused("p")];
        let errors = [broken("/opt/airflow/dags/x.py", "boom")];
        let groups = list_rows(&dags, &HashMap::new(), &[], &errors, true, true);
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].1[0].key(), "x.py");
    }

    const RUNNING: ListFilter = ListFilter {
        hide_paused: false,
        only_running: true,
    };

    fn filtered(
        dags: &[Dag],
        recent: &HashMap<String, Vec<DagRun>>,
        errors: &[ImportError],
        filter: ListFilter,
    ) -> Vec<(DagGroup, Vec<String>)> {
        build_rows(
            dags,
            recent,
            &HashMap::new(),
            errors,
            Some("/opt/airflow/dags"),
            &|_| true,
            filter,
            true,
        )
        .into_iter()
        .map(|(g, rows)| (g, rows.iter().map(|r| r.key().to_string()).collect()))
        .collect()
    }

    #[test]
    fn an_older_running_run_counts_as_running() {
        let dags = [dag("a", "/a.py"), dag("b", "/b.py")];
        let runs = recent(vec![
            run("a", "1", "running", 1),
            run("a", "2", "success", 2),
            run("b", "1", "queued", 1),
        ]);
        let groups = rows(&dags, &runs, &[], &[], false);
        let row = |id: &str| {
            groups
                .iter()
                .flat_map(|(_, r)| r)
                .find(|r| r.dag_id == id)
                .unwrap()
                .clone()
        };
        assert!(row("a").running);
        assert!(!row("b").running);
    }

    #[test]
    fn only_running_keeps_running_dags_in_every_group() {
        let dags = ["fail_run", "fail_idle", "ok_run", "ok_idle", "queued"]
            .map(|id| dag(id, &format!("/{id}.py")));
        let runs = recent(vec![
            run("fail_run", "1", "failed", 1),
            run("fail_run", "2", "running", 2),
            run("fail_idle", "1", "failed", 1),
            run("ok_run", "1", "success", 1),
            run("ok_run", "2", "running", 2),
            run("ok_idle", "1", "success", 1),
            run("queued", "1", "success", 1),
            run("queued", "2", "queued", 2),
        ]);
        assert_eq!(
            filtered(&dags, &runs, &[], RUNNING),
            [
                (DagGroup::FailingNow, vec!["fail_run".to_string()]),
                (DagGroup::Other, vec!["ok_run".to_string()]),
            ]
        );
    }

    #[test]
    fn only_running_hides_broken_files() {
        let dags = [dag("a", "/opt/airflow/dags/a.py")];
        let runs = recent(vec![run("a", "1", "running", 1)]);
        let errors = [import_error("/opt/airflow/dags/broken.py")];
        let all = filtered(&dags, &runs, &errors, ListFilter::default());
        assert_eq!(
            all[0],
            (DagGroup::FailingNow, vec!["broken.py".to_string()])
        );
        assert_eq!(
            filtered(&dags, &runs, &errors, RUNNING),
            [(DagGroup::Other, vec!["a".to_string()])]
        );
    }

    #[test]
    fn a_running_paused_dag_shows_unless_paused_dags_are_hidden() {
        let dags = [paused("p")];
        let runs = recent(vec![run("p", "1", "running", 1)]);
        assert_eq!(
            filtered(&dags, &runs, &[], RUNNING),
            [(DagGroup::Other, vec!["p".to_string()])]
        );
        let both = ListFilter {
            hide_paused: true,
            only_running: true,
        };
        assert!(filtered(&dags, &runs, &[], both).is_empty());
    }
}
