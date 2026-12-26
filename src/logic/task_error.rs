//! What the DAG view's error box shows for one try of a task: its log cut down to the error.

use crate::logic::zone::Tz;

use crate::airflow::types::TiState;
use crate::logic::failure::error_summary;
use crate::logic::llm::trim::{Keep, Prepared, cut_line};
use crate::logic::paths::relative;
use crate::logic::traceback::{
    CloudWatchError, airflow_messages, cloudwatch_error, live_log_unreachable, sanitize,
};

/// Lines of a log with no error block that the box shows, from its end.
pub const NO_ERROR_TAIL: usize = 20;

/// Every error block and what follows the last one, without the log's head.
const ERRORS_ONLY: Keep = Keep {
    head: 0,
    tail: 0,
    every_error_block: true,
};

const LAST_LINES: Keep = Keep {
    head: 0,
    tail: NO_ERROR_TAIL,
    every_error_block: true,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ErrorText {
    /// The exception line, when there is one, and the log's error blocks.
    Found {
        summary: Option<String>,
        lines: Vec<String>,
    },
    /// The log has no error block. Its last lines.
    NoError(Vec<String>),
    /// Why the log could not be read.
    Unreadable(String),
}

impl ErrorText {
    /// A finished try's log does not change once its error is found. Anything
    /// else may read differently later, such as a CloudWatch log that arrives late.
    pub fn is_final(&self) -> bool {
        matches!(self, ErrorText::Found { .. })
    }
}

/// A task instance in this state has a failed try whose log holds the error.
pub fn has_error(state: &TiState) -> bool {
    matches!(state, TiState::Failed | TiState::UpForRetry)
}

/// The box's text for one try's log. Frames outside `dags_root` fold into a count.
pub fn read_log(text: &str, tz: Tz, dags_root: Option<&str>) -> ErrorText {
    let prepared = Prepared::task_log(text, tz);
    let frame = |path: &str| relative(path, dags_root);
    if prepared.has_errors() {
        let mut lines = prepared.trim(&frame, ERRORS_ONLY).lines;
        if lines.first().is_some_and(|l| is_gap(l)) {
            lines.remove(0);
        }
        if lines.last().is_some_and(|l| is_gap(l)) {
            lines.pop();
        }
        return ErrorText::Found {
            summary: error_summary(text).map(|s| cut_line(&s).into_owned()),
            lines: cut_all(lines),
        };
    }
    if let Some(reason) = unreadable(text) {
        return ErrorText::Unreadable(reason);
    }
    let mut lines = prepared.trim(&frame, LAST_LINES).lines;
    if lines.first().is_some_and(|l| is_gap(l)) {
        lines.remove(0);
    }
    ErrorText::NoError(cut_all(lines))
}

/// Each line cut at 2 KB, so one huge line can't fill the box with thousands of rows.
fn cut_all(lines: Vec<String>) -> Vec<String> {
    lines
        .into_iter()
        .map(|l| match cut_line(&l) {
            std::borrow::Cow::Borrowed(_) => l,
            cut => cut.into_owned(),
        })
        .collect()
}

/// The `… N lines` marker `trim` puts where it dropped lines.
fn is_gap(line: &str) -> bool {
    line.starts_with("… ") && line.ends_with(" lines")
}

/// Airflow's notice that it could not read the log, in plain words.
fn unreadable(text: &str) -> Option<String> {
    let head: Vec<String> = text.lines().take(50).map(sanitize).collect();
    match cloudwatch_error(&head) {
        Some(CloudWatchError::NoStream) => {
            return Some("CloudWatch has no log for this task.".into());
        }
        Some(CloudWatchError::Failed(Some(code))) => {
            return Some(format!(
                "Airflow couldn't read this log from CloudWatch: {code}."
            ));
        }
        Some(CloudWatchError::Failed(None)) => {
            return Some("Airflow couldn't read this log from CloudWatch.".into());
        }
        None => {}
    }
    if live_log_unreachable(&head) {
        return Some("Airflow couldn't reach the worker for this log.".into());
    }
    airflow_messages(&head)
        .iter()
        .any(|l| l.starts_with("*** Log file does not exist"))
        .then(|| "Airflow has no log file for this try.".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::airflow::types::TiState;
    use crate::logic::zone::Tz;

    const FAILED: &str = include_str!("../../tests/fixtures/v1/log_failed.txt");
    const ROOT: Option<&str> = Some("/opt/airflow/dags");
    const CALLBACK_LOG: &str = "host\n\
        [t] {taskinstance.py:3310} ERROR - Task failed with exception\n\
        Traceback (most recent call last):\n  File \"/opt/airflow/dags/a.py\", line 4, in f\n    load()\n\
        ValueError: duplicate key value violates unique constraint\n\
        [t] {taskinstance.py:1225} INFO - Marking task as FAILED.\n\
        [t] {taskinstance.py:1564} ERROR - Error when executing on_failure_callback\n\
        Traceback (most recent call last):\n  File \"/opt/airflow/dags/a.py\", line 9, in alert\n    post()\n\
        requests.exceptions.ConnectionError: Failed to reach hooks.slack.com\n";

    fn is_gap(line: &str) -> bool {
        line.starts_with("… ") && line.ends_with(" lines")
    }

    #[test]
    fn read_log_keeps_the_error_blocks_of_the_fixture() {
        let ErrorText::Found { summary, lines } = read_log(FAILED, Tz::UTC, ROOT) else {
            panic!()
        };
        assert_eq!(
            summary.as_deref(),
            Some("ValueError: duplicate key value violates unique constraint")
        );
        assert_eq!(
            &lines[..8],
            [
                "04:23:03 ERROR Task failed with exception",
                "Traceback (most recent call last):",
                "  … 7 library frames",
                "  reports_ingest.py:13 in load_rows",
                "    insert_rows([{\"id\": 1}, {\"id\": 1}])",
                "  lib/db_helpers.py:2 in insert_rows",
                "    raise ValueError(\"duplicate key value violates unique constraint\")",
                "ValueError: duplicate key value violates unique constraint",
            ]
        );
        assert!(
            lines[8].starts_with("04:23:03 INFO Marking task as FAILED."),
            "{lines:?}"
        );
        assert!(!is_gap(&lines[0]), "{lines:?}");
        assert!(!is_gap(lines.last().unwrap()), "{lines:?}");
    }

    #[test]
    fn read_log_summary_is_the_task_exception_not_a_failed_callback() {
        let ErrorText::Found { summary, lines } = read_log(CALLBACK_LOG, Tz::UTC, ROOT) else {
            panic!()
        };
        assert_eq!(
            summary.as_deref(),
            Some("ValueError: duplicate key value violates unique constraint")
        );
        assert!(
            lines.iter().any(
                |l| l == "requests.exceptions.ConnectionError: Failed to reach hooks.slack.com"
            ),
            "{lines:?}"
        );
    }

    #[test]
    fn read_log_without_an_error_keeps_the_last_20_lines() {
        let text = format!(
            "host\n*** Found\n{}",
            (0..30)
                .map(|i| format!("[2026-11-29T04:23:03.000+0000] {{x.py:1}} INFO - step {i}\n"))
                .collect::<String>()
        );
        let ErrorText::NoError(lines) = read_log(&text, Tz::UTC, ROOT) else {
            panic!()
        };
        assert_eq!(lines.len(), NO_ERROR_TAIL, "{lines:?}");
        assert_eq!(lines.last().unwrap(), "04:23:03 INFO step 29");
    }

    #[test]
    fn read_log_names_why_airflow_could_not_read_it() {
        let cw = |detail: &str| {
            format!(
                "host\n*** Unable to read remote logs from Cloudwatch (log_group: g, log_stream: s)\n*** {detail}\n"
            )
        };
        let reason = |text: &str| match read_log(text, Tz::UTC, ROOT) {
            ErrorText::Unreadable(r) => r,
            other => panic!("{other:?}"),
        };
        assert_eq!(
            reason(&cw(
                "An error occurred (ResourceNotFoundException) when calling the GetLogEvents operation: The specified log stream does not exist."
            )),
            "CloudWatch has no log for this task."
        );
        assert_eq!(
            reason(&cw(
                "An error occurred (ThrottlingException) when calling the GetLogEvents operation: Rate exceeded"
            )),
            "Airflow couldn't read this log from CloudWatch: ThrottlingException."
        );
        assert_eq!(
            reason(
                "host\n*** Could not read served logs: HTTPConnectionPool(host='w', port=8793)\n"
            ),
            "Airflow couldn't reach the worker for this log."
        );
        assert_eq!(
            reason("host\n*** Log file does not exist: /opt/airflow/logs/x/attempt=2.log\n"),
            "Airflow has no log file for this try."
        );
    }

    #[test]
    fn read_log_on_a_huge_log_is_quick() {
        let mut big = String::from("host\n*** Found\n");
        for i in 0..100_000 {
            big.push_str(&format!(
                "[2026-11-28T10:00:00.000+0000] {{x.py:1}} INFO - line {i}\n"
            ));
        }
        big.push_str(
            "[2026-11-28T10:00:01.000+0000] {x.py:2} ERROR - Task failed with exception\n\
             RuntimeError: at the end\n",
        );
        let started = std::time::Instant::now();
        assert!(matches!(
            read_log(&big, Tz::UTC, ROOT),
            ErrorText::Found { .. }
        ));
        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "{:?}",
            started.elapsed()
        );
    }

    #[test]
    fn read_log_cuts_long_lines_as_the_llm_copy_does() {
        let huge = format!("ValueError: bad row {}", "x".repeat(100_000));
        let text = format!(
            "host\n*** Found\n[2026-11-28T10:00:01.000+0000] {{x.py:2}} ERROR - Task failed with exception\n{huge}\n"
        );
        let ErrorText::Found { summary, lines } = read_log(&text, Tz::UTC, ROOT) else {
            panic!()
        };
        let summary = summary.unwrap();
        assert!(
            summary.ends_with("(cut at 2 KB)"),
            "{}",
            &summary[summary.len() - 40..]
        );
        assert!(summary.len() < 2100, "{}", summary.len());
        assert!(
            lines.iter().all(|l| l.len() < 2100),
            "{:?}",
            lines.iter().map(String::len).collect::<Vec<_>>()
        );
    }

    #[test]
    fn has_error_is_failed_and_up_for_retry_only() {
        assert!(has_error(&TiState::Failed));
        assert!(has_error(&TiState::UpForRetry));
        for s in [
            TiState::Success,
            TiState::Running,
            TiState::UpstreamFailed,
            TiState::Queued,
        ] {
            assert!(!has_error(&s), "{s:?}");
        }
    }

    #[test]
    fn only_a_found_error_is_final() {
        assert!(
            ErrorText::Found {
                summary: None,
                lines: Vec::new()
            }
            .is_final()
        );
        assert!(!ErrorText::NoError(Vec::new()).is_final());
        assert!(!ErrorText::Unreadable(String::new()).is_final());
    }
}
