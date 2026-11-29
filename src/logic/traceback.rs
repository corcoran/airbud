//! Cleaning log lines and finding what matters in them: errors and file references.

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

/// A `File "path", line N` reference in a traceback.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileRef {
    /// Index of the line it is on.
    pub line: usize,
    pub path: String,
    pub lineno: u32,
    /// Char range of `"path", line N` in the line.
    pub span: Range<usize>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LogScan {
    /// Indexes of error lines, ascending.
    pub errors: Vec<usize>,
    pub file_refs: Vec<FileRef>,
}

pub fn scan(lines: &[String]) -> LogScan {
    let file_ref = regex::Regex::new(r#"File "([^"]+)", line (\d+)"#).expect("valid pattern");
    let mut out = LogScan::default();
    let mut in_traceback = false;
    for (index, line) in lines.iter().enumerate().skip(HEADER_LINES) {
        if line.contains("File \"")
            && let Some(found) = file_ref_in(&file_ref, index, line)
        {
            out.file_refs.push(found);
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
    out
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
    })
}

#[cfg(test)]
mod tests {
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
}
