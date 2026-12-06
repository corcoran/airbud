//! Cleaning log lines and finding what matters in them: errors and file references.

use std::collections::HashMap;
use std::ops::Range;

/// Lines at the top of a task log that are not task output: the host name and the
/// "Reading remote log" line. They are shown but never scanned.
pub const HEADER_LINES: usize = 2;

/// Drops ANSI escape sequences and control characters. A tab becomes four spaces.
pub fn sanitize(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut chars = line.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\x1b' => skip_escape(&mut chars),
            '\t' => out.push_str("    "),
            c if c.is_control() => {}
            c => out.push(c),
        }
    }
    out
}

/// Skips what follows an ESC: a CSI sequence, an OSC string, or one other character.
fn skip_escape(chars: &mut std::iter::Peekable<std::str::Chars<'_>>) {
    match chars.next() {
        Some('[') => {
            for c in chars.by_ref() {
                if ('\u{40}'..='\u{7e}').contains(&c) {
                    break;
                }
            }
        }
        Some(']') => {
            while let Some(c) = chars.next() {
                if c == '\x07' || (c == '\x1b' && chars.next_if_eq(&'\\').is_some()) {
                    break;
                }
            }
        }
        _ => {}
    }
}

/// A file and line in the log: a traceback's `File "path", line N`, or the
/// `{name.py:N}` Airflow puts after the time, once its full path is known.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileRef {
    /// Index of the line it is on.
    pub line: usize,
    /// The full path on Airflow's machine.
    pub path: String,
    pub lineno: u32,
    /// Char range of `"path", line N` or `name.py:N` in the line.
    pub span: Range<usize>,
    /// Where the full path came from, when the line gave only the name.
    pub named: Option<Named>,
}

/// Where a name-only reference got its full path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Named {
    /// The first traceback line of the log with that path, by index.
    Traceback(usize),
    /// The file of the DAG the log belongs to.
    DagFile,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LogScan {
    /// Indexes of error lines, ascending.
    pub errors: Vec<usize>,
    /// By line; on a line, traceback paths before name-only ones, then by place.
    pub file_refs: Vec<FileRef>,
}

/// Why Airflow could not read the log from CloudWatch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CloudWatchError {
    /// The log stream does not exist: the task has written nothing yet.
    NoStream,
    /// Any other failure, with the AWS error code when Airflow gives one.
    Failed(Option<String>),
}

/// Reads Airflow's CloudWatch block among its own lines: the first line, then
/// the error under it, such as `*** An error occurred (ThrottlingException) ...`.
pub fn cloudwatch_error(lines: &[String]) -> Option<CloudWatchError> {
    let messages = airflow_messages(lines);
    let at = messages
        .iter()
        .position(|l| l.starts_with("*** Unable to read remote logs from Cloudwatch"))?;
    let detail = messages.get(at + 1).map_or("", String::as_str);
    if detail.contains("log stream does not exist") {
        return Some(CloudWatchError::NoStream);
    }
    let code = detail
        .split_once("An error occurred (")
        .and_then(|(_, rest)| rest.split_once(')'))
        .map(|(code, _)| code.to_string())
        .filter(|code| !code.is_empty());
    Some(CloudWatchError::Failed(code))
}

/// When the CloudWatch log stream does not exist yet, keeps only the line that
/// names it from the top of the log: the worker's host name, AWS's error and the
/// worker's go. The notice above the log says it. Read anything else from these
/// lines first.
pub fn hide_missing_stream_noise(lines: &mut Vec<String>) {
    if cloudwatch_error(lines) != Some(CloudWatchError::NoStream) {
        return;
    }
    let from = usize::from(lines.first().is_some_and(|l| !l.starts_with("***")));
    let header = from + airflow_messages(lines).len();
    let keep: Vec<String> = lines[from..header]
        .iter()
        .filter(|l| l.starts_with("*** Unable to read remote logs from Cloudwatch"))
        .cloned()
        .collect();
    lines.splice(..header, keep);
}

/// A `*** Could not read served logs` line among Airflow's own: Airflow could
/// not reach the worker for the live log of a running task.
pub fn live_log_unreachable(lines: &[String]) -> bool {
    airflow_messages(lines)
        .iter()
        .any(|l| l.starts_with("*** Could not read served logs"))
}

pub fn scan(lines: &[String]) -> LogScan {
    scan_with(lines, None)
}

/// Airflow's own `***` lines at the top of a log, under the host name, with the
/// blank lines between them: MWAA's CloudWatch handler ends its error with one.
/// Task output comes after them, and a line of it can start with `***` too.
pub fn airflow_messages(lines: &[String]) -> &[String] {
    let from = usize::from(lines.first().is_some_and(|l| !l.starts_with("***")));
    let rest = lines.get(from..).unwrap_or_default();
    let count = rest
        .iter()
        .take_while(|l| l.starts_with("***") || l.trim().is_empty())
        .count();
    &rest[..count]
}

/// `scan`, also resolving each `{name.py:N}` Airflow writes after the time.
/// Its full path is the one path named `name.py` among the log's traceback
/// paths and `dag_file`; with none, or two or more, it is no reference.
pub fn scan_with(lines: &[String], dag_file: Option<&str>) -> LogScan {
    let file_ref = regex::Regex::new(r#"File "([^"]+)", line (\d+)"#).expect("valid pattern");
    let name_ref =
        regex::Regex::new(r"^\[[^\]]*\] \{([^{}:/\s]+\.py):(\d+)\}").expect("valid pattern");
    let mut out = LogScan::default();
    let mut names = Vec::new();
    let mut in_traceback = false;
    for (index, line) in lines.iter().enumerate().skip(HEADER_LINES) {
        if line.contains("File \"")
            && let Some(found) = file_ref_in(&file_ref, index, line)
        {
            out.file_refs.push(found);
        }
        if line.starts_with('[')
            && let Some(found) = name_ref_in(&name_ref, index, line)
        {
            names.push(found);
        }
        if in_traceback && (line.starts_with(' ') || line.is_empty()) {
            continue;
        }
        if in_traceback {
            in_traceback = false;
            out.errors.push(index);
        } else if line == "Traceback (most recent call last):" {
            in_traceback = true;
            out.errors.push(index);
        } else if line.contains(" ERROR ") {
            out.errors.push(index);
        }
    }
    let by_name = traceback_paths(&out.file_refs);
    let mut resolved = Vec::new();
    for (name, mut found) in names {
        if let Some((path, named)) = full_path(&name, &by_name, dag_file) {
            found.path = path;
            found.named = Some(named);
            resolved.push(found);
        }
    }
    out.file_refs.extend(resolved);
    out.file_refs
        .sort_by_key(|r| (r.line, r.named.is_some(), r.span.start));
    out
}

/// The distinct traceback paths by file name, each with the first line naming it.
fn traceback_paths(refs: &[FileRef]) -> HashMap<&str, Vec<(&str, usize)>> {
    let mut by_name: HashMap<&str, Vec<(&str, usize)>> = HashMap::new();
    for r in refs {
        let name = r.path.rsplit('/').next().unwrap_or(&r.path);
        let paths = by_name.entry(name).or_default();
        if !paths.iter().any(|(p, _)| *p == r.path) {
            paths.push((&r.path, r.line));
        }
    }
    by_name
}

/// Packages share this name too widely for a single path to place it.
const TOO_COMMON: &str = "__init__.py";

/// The one full path named `name` among the traceback paths and the DAG's
/// file, and where it came from.
fn full_path(
    name: &str,
    by_name: &HashMap<&str, Vec<(&str, usize)>>,
    dag_file: Option<&str>,
) -> Option<(String, Named)> {
    if name == TOO_COMMON {
        return None;
    }
    let mut paths: Vec<(&str, Named)> = by_name
        .get(name)
        .into_iter()
        .flatten()
        .map(|&(path, line)| (path, Named::Traceback(line)))
        .collect();
    if let Some(file) = dag_file.filter(|f| f.rsplit('/').next() == Some(name)) {
        match paths.iter_mut().find(|(p, _)| *p == file) {
            Some(found) => found.1 = Named::DagFile,
            None => paths.push((file, Named::DagFile)),
        }
    }
    match paths.as_slice() {
        [(path, named)] => Some((path.to_string(), named.clone())),
        _ => None,
    }
}

/// The `{name.py:N}` after the time on an Airflow log line, with its name.
/// Its path is empty until it is resolved.
fn name_ref_in(pattern: &regex::Regex, index: usize, line: &str) -> Option<(String, FileRef)> {
    let caps = pattern.captures(line)?;
    let (name, number) = (caps.get(1)?, caps.get(2)?);
    let chars = |bytes: usize| line[..bytes].chars().count();
    Some((
        name.as_str().to_string(),
        FileRef {
            line: index,
            path: String::new(),
            lineno: number.as_str().parse().ok()?,
            span: chars(name.start())..chars(number.end()),
            named: None,
        },
    ))
}

fn file_ref_in(pattern: &regex::Regex, index: usize, line: &str) -> Option<FileRef> {
    let caps = pattern.captures(line)?;
    let (path, number, whole) = (caps.get(1)?, caps.get(2)?, caps.get(0)?);
    let start = path.start() - 1;
    let chars = |bytes: usize| line[..bytes].chars().count();
    Some(FileRef {
        line: index,
        path: path.as_str().to_string(),
        lineno: number.as_str().parse().ok()?,
        span: chars(start)..chars(whole.end()),
        named: None,
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    fn lines(text: &str) -> Vec<String> {
        text.lines().map(sanitize).collect()
    }

    const FAILED: &str = include_str!("../../tests/fixtures/v1/log_failed.txt");

    #[test]
    fn strips_control_characters() {
        assert_eq!(sanitize("\x1b[31mred\x1b[0m\x07"), "red");
        assert_eq!(sanitize("a\tb"), "a    b");
        assert_eq!(sanitize("x\r"), "x");
        assert_eq!(sanitize("\x1b]0;title\x07ok"), "ok");
        assert_eq!(sanitize("café ✗"), "café ✗");
    }

    #[test]
    fn finds_error_lines_and_exception_line() {
        let lines = lines(FAILED);
        let found = scan(&lines).errors;
        let text: Vec<&str> = found.iter().map(|i| lines[*i].as_str()).collect();
        assert!(text[0].contains("ERROR - Task failed with exception"));
        assert_eq!(text[1], "Traceback (most recent call last):");
        assert_eq!(
            text[2],
            "ValueError: duplicate key value violates unique constraint"
        );
        assert!(text[3].contains("ERROR - Failed to execute job"));
        assert_eq!(text.len(), 6, "{text:#?}");
        assert!(found.windows(2).all(|w| w[0] < w[1]));
    }

    #[test]
    fn header_lines_are_never_errors() {
        let lines = vec![
            "host ERROR - x".to_string(),
            "*** Reading remote log from Cloudwatch ERROR ".to_string(),
            "a ERROR - y".to_string(),
        ];
        assert_eq!(scan(&lines).errors, vec![2]);
    }

    #[test]
    fn finds_file_refs_with_line_numbers() {
        let lines = lines(FAILED);
        let refs = scan(&lines).file_refs;
        let mine: Vec<_> = refs
            .iter()
            .filter(|r| r.path == "/opt/airflow/dags/lib/db_helpers.py")
            .collect();
        assert_eq!(mine.len(), 2);
        assert_eq!(mine[0].lineno, 2);
        let line = &lines[mine[0].line];
        let shown: String = line
            .chars()
            .skip(mine[0].span.start)
            .take(mine[0].span.len())
            .collect();
        assert_eq!(shown, "\"/opt/airflow/dags/lib/db_helpers.py\", line 2");
    }

    #[test]
    fn spans_count_chars_not_bytes() {
        let lines = vec![
            "é".to_string(),
            "é".to_string(),
            "  ✗ File \"/a/é.py\", line 7, in f".into(),
        ];
        let r = &scan(&lines).file_refs[0];
        let shown: String = lines[2]
            .chars()
            .skip(r.span.start)
            .take(r.span.len())
            .collect();
        assert_eq!(shown, "\"/a/é.py\", line 7");
    }

    #[test]
    fn a_live_log_airflow_could_not_reach_is_found_under_the_host_line() {
        let lines = vec![
            "ip-10-0-0-1.ec2.internal".to_string(),
            "*** Could not read served logs: HTTPConnectionPool(host='ip-10-0-0-1', port=8793)"
                .into(),
        ];
        assert!(live_log_unreachable(&lines));
    }

    #[test]
    fn a_log_without_that_line_is_reachable() {
        let lines = vec![
            "host".to_string(),
            "*** Reading remote log from Cloudwatch".into(),
            "[t] {x.py:1} INFO - Could not read served logs".into(),
        ];
        assert!(!live_log_unreachable(&lines));
    }

    /// A task that prints two lines in one message gets a second line with no
    /// time in front of it.
    pub(crate) fn task_output_with_a_served_logs_line() -> Vec<String> {
        vec![
            "host".to_string(),
            "*** Found local files:".into(),
            "***   * /opt/airflow/logs/dag_id=d/run_id=r/task_id=t/attempt=1.log".into(),
            "[t] {x.py:1} INFO - start".into(),
            "*** Could not read served logs: for url 'http://h:8793/log/elsewhere/attempt=1.log'"
                .into(),
        ]
    }

    #[test]
    fn a_served_logs_line_in_the_task_output_is_not_airflows() {
        let lines = task_output_with_a_served_logs_line();
        assert!(!live_log_unreachable(&lines));
    }

    #[test]
    fn airflow_messages_are_the_star_lines_under_the_host() {
        let lines = task_output_with_a_served_logs_line();
        assert_eq!(airflow_messages(&lines), &lines[1..3]);
        let no_host = vec!["*** Reading remote log".to_string(), "[t] x".into()];
        assert_eq!(airflow_messages(&no_host), &no_host[..1]);
    }

    /// MWAA's CloudWatch handler reads CloudWatch first. When that fails it
    /// writes its error and a blank line, then falls back to the worker.
    pub(crate) fn mwaa_cloudwatch_and_worker_failed() -> Vec<String> {
        vec![
            "ip-10-0-0-1.ec2.internal".to_string(),
            "*** Unable to read remote logs from Cloudwatch (log_group: airflow-e-Task, log_stream: dag_id=d/run_id=r/task_id=t/attempt=1.log)".into(),
            "*** An error occurred (ThrottlingException) when calling the GetLogEvents operation".into(),
            String::new(),
            "*** Could not read served logs: HTTPConnectionPool(host='ip-10-0-0-1.ec2.internal', port=8793): Max retries exceeded with url: /log/dag_id=d/run_id=r/task_id=t/attempt=1.log (Caused by X)".into(),
        ]
    }

    #[test]
    fn the_mwaa_fallback_after_a_blank_line_is_still_airflows() {
        let lines = mwaa_cloudwatch_and_worker_failed();
        assert!(live_log_unreachable(&lines));
    }

    /// What MWAA shows for a task that has not written its log yet.
    pub(crate) fn mwaa_no_stream_yet() -> Vec<String> {
        vec![
            "ip-10-0-0-1.ec2.internal".to_string(),
            "*** Unable to read remote logs from Cloudwatch (log_group: airflow-e-Task, log_stream: dag_id=d/run_id=r/task_id=t/attempt=1.log)".into(),
            "*** An error occurred (ResourceNotFoundException) when calling the GetLogEvents operation: The specified log stream does not exist.".into(),
        ]
    }

    #[test]
    fn a_missing_cloudwatch_stream_means_no_log_yet() {
        let lines = mwaa_no_stream_yet();
        assert_eq!(cloudwatch_error(&lines), Some(CloudWatchError::NoStream));
    }

    #[test]
    fn another_cloudwatch_error_keeps_its_code() {
        let lines = mwaa_cloudwatch_and_worker_failed();
        assert_eq!(
            cloudwatch_error(&lines),
            Some(CloudWatchError::Failed(Some("ThrottlingException".into())))
        );
    }

    #[test]
    fn a_cloudwatch_error_without_a_code_is_still_a_failure() {
        let lines = vec![
            "host".to_string(),
            "*** Unable to read remote logs from Cloudwatch (log_group: g, log_stream: s)".into(),
            "*** Could not connect to the endpoint URL".into(),
        ];
        assert_eq!(
            cloudwatch_error(&lines),
            Some(CloudWatchError::Failed(None))
        );
    }

    #[test]
    fn a_cloudwatch_line_in_the_task_output_is_ignored() {
        let lines = vec![
            "host".to_string(),
            "*** Reading remote log from Cloudwatch log_group: g log_stream: s.".into(),
            "[t] {x.py:1} INFO - start".into(),
            "*** Unable to read remote logs from Cloudwatch (log_group: g, log_stream: s)".into(),
        ];
        assert_eq!(cloudwatch_error(&lines), None);
    }

    #[test]
    fn hiding_a_missing_stream_keeps_only_the_line_naming_the_stream() {
        let mut lines = mwaa_no_stream_yet();
        let unable = lines[1].clone();
        lines.push(String::new());
        lines.push("*** Could not read served logs: timed out".into());
        lines.push("[t] {x.py:1} INFO - start".into());
        hide_missing_stream_noise(&mut lines);
        assert_eq!(lines, vec![unable, "[t] {x.py:1} INFO - start".into()]);
    }

    #[test]
    fn hiding_leaves_other_logs_alone() {
        let mut lines = mwaa_cloudwatch_and_worker_failed();
        hide_missing_stream_noise(&mut lines);
        assert_eq!(lines, mwaa_cloudwatch_and_worker_failed());
    }

    #[test]
    fn scan_handles_100k_lines() {
        let mut lines: Vec<String> = (0..100_000)
            .map(|i| format!("[2026-11-28T00:00:00.000+0000] {{x.py:{i}}} INFO - line {i}"))
            .collect();
        for at in [10_000, 50_000, 99_000] {
            lines[at] = "[t] {x.py:1} ERROR - boom".into();
        }
        let started = std::time::Instant::now();
        let scan = scan(&lines);
        assert_eq!(scan.errors, vec![10_000, 50_000, 99_000]);
        if !cfg!(debug_assertions) {
            assert!(started.elapsed().as_secs_f64() < 1.0);
        }
    }

    mod named {
        use super::*;

        const NAMED: &str = "[2026-11-27T19:58:38.672+0000] {last_10_days.py:207} ERROR - north (site_index 2): no usable feed (None), error {'code': 'TELEMETRY_ERROR', 'message': 'timeout'}";
        const MINE: &str = "/usr/local/airflow/dags/reports/last_10_days.py";

        fn log(body: &[&str]) -> Vec<String> {
            let mut lines = vec!["header".to_string(), "header".to_string()];
            lines.extend(body.iter().map(|l| l.to_string()));
            lines
        }

        fn frame(path: &str) -> String {
            format!("  File \"{path}\", line 218, in run")
        }

        fn on_line(scan: &LogScan, line: usize) -> Option<&FileRef> {
            scan.file_refs.iter().find(|r| r.line == line)
        }

        #[test]
        fn a_name_only_line_takes_the_full_path_from_a_traceback_in_the_same_log() {
            let lines = log(&[NAMED, "Traceback (most recent call last):", &frame(MINE)]);
            let scan = scan_with(&lines, None);
            let r = on_line(&scan, 2).expect("a reference on the named line");
            assert_eq!(r.path, MINE);
            assert_eq!(r.lineno, 207);
            assert_eq!(r.named, Some(Named::Traceback(4)));
            let shown: String = lines[2]
                .chars()
                .skip(r.span.start)
                .take(r.span.len())
                .collect();
            assert_eq!(shown, "last_10_days.py:207");
        }

        #[test]
        fn a_name_only_line_takes_the_dag_file_when_the_name_matches() {
            let scan = scan_with(&log(&[NAMED]), Some(MINE));
            let r = on_line(&scan, 2).expect("a reference on the named line");
            assert_eq!(
                (r.path.as_str(), r.named.clone()),
                (MINE, Some(Named::DagFile))
            );
        }

        #[test]
        fn the_dag_file_and_a_traceback_that_agree_are_one_path() {
            let scan = scan_with(&log(&[NAMED, &frame(MINE)]), Some(MINE));
            assert_eq!(on_line(&scan, 2).unwrap().named, Some(Named::DagFile));
        }

        #[test]
        fn two_full_paths_with_the_name_leave_it_unresolved() {
            let other = "/usr/local/airflow/dags/old/last_10_days.py";
            for (body, dag_file) in [
                (vec![NAMED.to_string(), frame(MINE), frame(other)], None),
                (vec![NAMED.to_string(), frame(other)], Some(MINE)),
            ] {
                let body: Vec<&str> = body.iter().map(String::as_str).collect();
                let scan = scan_with(&log(&body), dag_file);
                assert!(on_line(&scan, 2).is_none());
            }
        }

        #[test]
        fn a_name_nothing_mentions_is_unresolved() {
            let scan = scan_with(&log(&[NAMED]), Some("/usr/local/airflow/dags/other.py"));
            assert!(on_line(&scan, 2).is_none());
        }

        #[test]
        fn on_a_line_with_both_the_traceback_path_comes_first() {
            let lines = log(&[&format!(
                "[t] {{last_10_days.py:1}} ERROR - from {}",
                frame("/opt/airflow/dags/x.py").trim()
            )]);
            let scan = scan_with(&lines, Some(MINE));
            let on_two: Vec<_> = scan.file_refs.iter().filter(|r| r.line == 2).collect();
            assert_eq!(on_two.len(), 2);
            assert_eq!(on_two[0].named, None);
            assert_eq!(on_two[0].path, "/opt/airflow/dags/x.py");
        }

        #[test]
        fn an_init_file_is_never_placed_by_name() {
            let init = "/usr/local/airflow/dags/reports/__init__.py";
            let lines = log(&["[t] {__init__.py:4} WARNING - x", &frame(init)]);
            let scan = scan_with(&lines, None);
            assert!(on_line(&scan, 2).is_none());
        }

        #[test]
        fn only_the_airflow_prefix_names_a_file() {
            let lines = log(&[
                "printed {last_10_days.py:207} by hand",
                "[2026-11-27T19:58:38.672+0000] {last_10_days.py:207} INFO - see {other.py:3}",
            ]);
            let scan = scan_with(&lines, Some(MINE));
            assert!(on_line(&scan, 2).is_none());
            let r = on_line(&scan, 3).expect("the prefix is a reference");
            assert_eq!(r.lineno, 207);
            assert_eq!(scan.file_refs.len(), 1);
        }
    }
}
