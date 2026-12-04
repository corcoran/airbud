//! Cuts a task log or an import-error traceback down to the lines that explain a failure.

use std::borrow::Cow;
use std::sync::LazyLock;

use chrono::DateTime;
use chrono_tz::Tz;
use regex::Regex;

use crate::logic::traceback::{HEADER_LINES, sanitize, scan};

/// How much of a log to keep. The head and the lines before the first error give
/// context; the error blocks are the point.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Keep {
    pub head: usize,
    pub tail: usize,
    pub every_error_block: bool,
}

pub const FULL: Keep = Keep {
    head: 10,
    tail: 40,
    every_error_block: true,
};

/// The kept lines, and how many lines the input had.
pub struct Trimmed {
    pub lines: Vec<String>,
    pub total: usize,
}

const AFTER_LAST_ERROR: usize = 5;

/// The most bytes of one line that are kept.
const LINE_CUT: usize = 2048;

/// The lines Python writes between the tracebacks of a chained exception.
const CHAIN_LINES: [&str; 2] = [
    "The above exception was the direct cause of the following exception:",
    "During handling of the above exception, another exception occurred:",
];

/// A line that says the task was killed or timed out.
static KILL: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new("SIGTERM|SIGKILL|zombie|Killed|out of memory|OOM|timed out|Timeout").unwrap()
});

static STAMPED: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\[([^\]]+)\] (?:\{[^}]*\} )?(?:(\w+) - )?(.*)$").unwrap());
static FRAME: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"^\s+File "([^"]+)", line (\d+), in (.*)$"#).unwrap());

/// A task log or a traceback read once: its lines cleaned, and its error blocks
/// and kill lines found. Trimming it again with a tighter `Keep` only picks lines.
pub struct Prepared {
    /// `HEADER_LINES` blank lines, then the lines that are trimmed. `scan` never sees
    /// the first `HEADER_LINES` lines of what it is given.
    padded: Vec<String>,
    /// How many lines the input had.
    total: usize,
    blocks: Vec<(usize, usize)>,
    kills: Vec<usize>,
    /// Timestamped lines are shortened to this zone. A traceback has none.
    tz: Option<Tz>,
}

impl Prepared {
    /// A task log. The host line, the `***` lines after it, the pre-task group and
    /// everything from the post-task group on are dropped.
    pub fn task_log(text: &str, tz: Tz) -> Prepared {
        let all: Vec<String> = text.lines().map(sanitize).collect();
        let total = all.len();
        Prepared::new(task_lines(all), total, Some(tz))
    }

    /// An import-error traceback. It has no timestamps and no header.
    pub fn trace(text: &str) -> Prepared {
        let all: Vec<String> = text.lines().map(sanitize).collect();
        let total = all.len();
        Prepared::new(all, total, None)
    }

    fn new(lines: Vec<String>, total: usize, tz: Option<Tz>) -> Prepared {
        let mut padded = Vec::with_capacity(HEADER_LINES + lines.len());
        padded.resize(HEADER_LINES, String::new());
        padded.extend(lines);
        let errors: Vec<usize> = scan(&padded)
            .errors
            .into_iter()
            .map(|index| index - HEADER_LINES)
            .collect();
        let lines = &padded[HEADER_LINES..];
        let blocks = error_blocks(lines, &errors);
        let kills = lines
            .iter()
            .enumerate()
            .filter(|(_, line)| KILL.is_match(line))
            .map(|(index, _)| index)
            .collect();
        Prepared {
            padded,
            total,
            blocks,
            kills,
            tz,
        }
    }

    /// The log has at least one error block.
    pub fn has_errors(&self) -> bool {
        !self.blocks.is_empty()
    }

    fn lines(&self) -> &[String] {
        &self.padded[HEADER_LINES..]
    }

    /// The kept lines with their stamps shortened, and a gap marker for each run of
    /// dropped lines. A long line is kept whole: `cut_line` cuts it, after secrets are hidden.
    pub fn trim(&self, frame: &dyn Fn(&str) -> Option<String>, keep: Keep) -> Trimmed {
        let kept = self.select(keep);
        let mut items = Vec::new();
        let mut skipped = 0;
        for (line, kept) in self.lines().iter().zip(&kept) {
            if *kept {
                if skipped > 0 {
                    items.push(Item::Gap(skipped));
                    skipped = 0;
                }
                items.push(shorten(line, self.tz));
            } else {
                skipped += 1;
            }
        }
        if skipped > 0 {
            items.push(Item::Gap(skipped));
        }
        Trimmed {
            lines: rewrite_frames(&collapse_repeats(items), frame),
            total: self.total,
        }
    }

    /// Which lines to keep.
    fn select(&self, keep: Keep) -> Vec<bool> {
        let n = self.lines().len();
        let blocks = match &self.blocks[..] {
            [.., last] if !keep.every_error_block => std::slice::from_ref(last),
            all => all,
        };
        let mut kept = vec![false; n];
        let mut mark = |range: std::ops::Range<usize>| {
            for slot in &mut kept[range.start.min(n)..range.end.min(n)] {
                *slot = true;
            }
        };
        mark(0..keep.head);
        match (blocks.first(), blocks.last()) {
            (Some(first), Some(last)) => {
                mark(first.0.saturating_sub(keep.tail)..first.0);
                for (start, end) in blocks {
                    mark(*start..end + 1);
                }
                mark(last.1 + 1..last.1 + 1 + AFTER_LAST_ERROR);
            }
            _ => mark(n.saturating_sub(keep.tail)..n),
        }
        for index in &self.kills {
            kept[*index] = true;
        }
        kept
    }
}

fn task_lines(all: Vec<String>) -> Vec<String> {
    let mut out = Vec::new();
    let mut in_header = true;
    let mut in_pre = false;
    for (index, line) in all.into_iter().enumerate() {
        if in_header && (index == 0 || line.starts_with("***")) {
            continue;
        }
        in_header = false;
        let marker = line.contains("::");
        if marker && line.contains("::group::Post task execution logs") {
            break;
        }
        if in_pre {
            in_pre = !(marker && line.contains("::endgroup::"));
            continue;
        }
        if marker && line.contains("::group::Pre task execution logs") {
            in_pre = true;
            continue;
        }
        out.push(line);
    }
    out
}

enum Item {
    Line { time: Option<String>, body: String },
    Gap(usize),
}

/// Inclusive `(start, end)` line ranges: an error line with its traceback and exception
/// line. An error line directly followed by a traceback is one block, and so are
/// blocks with only blank lines and Python's chain lines between them.
fn error_blocks(lines: &[String], errors: &[usize]) -> Vec<(usize, usize)> {
    let mut blocks: Vec<(usize, usize)> = Vec::new();
    let mut k = 0;
    while k < errors.len() {
        let start = errors[k];
        let mut end = start;
        k += 1;
        if lines[start] == "Traceback (most recent call last):" {
            end = match errors.get(k) {
                Some(exception) => *exception,
                None => lines.len() - 1,
            };
            k += 1;
        }
        match blocks.last_mut() {
            Some(last) if last.1 + 1 >= start || chained(&lines[last.1 + 1..start]) => {
                last.1 = last.1.max(end)
            }
            _ => blocks.push((start, end)),
        }
    }
    blocks
}

fn chained(between: &[String]) -> bool {
    between.iter().all(|line| {
        let line = line.trim();
        line.is_empty() || CHAIN_LINES.contains(&line)
    })
}

/// `line` cut at `LINE_CUT` bytes, on a char boundary. Cut only after secrets
/// are hidden: a cut can drop the end of a key or the `@` of a URL.
pub fn cut_line(line: &str) -> Cow<'_, str> {
    if line.len() <= LINE_CUT {
        return Cow::Borrowed(line);
    }
    let mut at = LINE_CUT;
    while !line.is_char_boundary(at) {
        at -= 1;
    }
    Cow::Owned(format!("{} (cut at 2 KB)", &line[..at]))
}

/// `[2026-11-29T04:23:03.660+0000] {file.py:1} ERROR - text` becomes
/// `04:23:03` plus `ERROR text`.
fn shorten(line: &str, tz: Option<Tz>) -> Item {
    let plain = || Item::Line {
        time: None,
        body: line.to_string(),
    };
    let Some(tz) = tz else { return plain() };
    let Some(caps) = STAMPED.captures(line) else {
        return plain();
    };
    let Ok(stamp) = DateTime::parse_from_str(&caps[1], "%Y-%m-%dT%H:%M:%S%.f%z") else {
        return plain();
    };
    let body = match caps.get(2) {
        Some(level) => format!("{} {}", level.as_str(), &caps[3]),
        None => caps[3].to_string(),
    };
    Item::Line {
        time: Some(stamp.with_timezone(&tz).format("%H:%M:%S").to_string()),
        body,
    }
}

/// Consecutive timestamped lines with the same text become one line ending ` (×N)`.
fn collapse_repeats(items: Vec<Item>) -> Vec<String> {
    let mut out = Vec::new();
    let mut run: Option<(String, String, usize)> = None;
    let flush = |run: &mut Option<(String, String, usize)>, out: &mut Vec<String>| {
        if let Some((time, body, count)) = run.take() {
            out.push(match count {
                1 => format!("{time} {body}"),
                _ => format!("{time} {body} (×{count})"),
            });
        }
    };
    for item in items {
        match item {
            Item::Line {
                time: Some(time),
                body,
            } => match &mut run {
                Some((_, last, count)) if *last == body => *count += 1,
                _ => {
                    flush(&mut run, &mut out);
                    run = Some((time, body, 1));
                }
            },
            Item::Line { time: None, body } => {
                flush(&mut run, &mut out);
                out.push(body);
            }
            Item::Gap(count) => {
                flush(&mut run, &mut out);
                out.push(format!("… {} lines", thousands(count)));
            }
        }
    }
    flush(&mut run, &mut out);
    out
}

/// `1840` as `1,840`.
pub fn thousands(n: usize) -> String {
    let digits = n.to_string();
    let mut out = String::new();
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

fn is_underline(line: &str) -> bool {
    let trimmed = line.trim();
    !trimmed.is_empty() && trimmed.chars().all(|c| c == '^' || c == '~' || c == ' ')
}

enum After {
    Nothing,
    OwnFrame,
    LibraryFrame,
}

/// Frames in the dags folder become `  path:N in f` plus their code line. Every other
/// frame, its code line and the `^^^` lines collapse into a count.
fn rewrite_frames(lines: &[String], frame: &dyn Fn(&str) -> Option<String>) -> Vec<String> {
    let mut out = Vec::new();
    let mut library = 0;
    let mut after = After::Nothing;
    let flush = |library: &mut usize, out: &mut Vec<String>| {
        match *library {
            0 => {}
            1 => out.push("  … 1 library frame".to_string()),
            n => out.push(format!("  … {n} library frames")),
        }
        *library = 0;
    };
    for line in lines {
        if let Some(caps) = FRAME.captures(line) {
            match frame(&caps[1]) {
                Some(path) => {
                    flush(&mut library, &mut out);
                    out.push(format!("  {path}:{} in {}", &caps[2], &caps[3]));
                    after = After::OwnFrame;
                }
                None => {
                    library += 1;
                    after = After::LibraryFrame;
                }
            }
            continue;
        }
        if is_underline(line) {
            continue;
        }
        match after {
            After::LibraryFrame if line.starts_with(' ') => continue,
            After::OwnFrame if line.starts_with(' ') => {
                out.push(line.clone());
                after = After::Nothing;
                continue;
            }
            _ => {}
        }
        after = After::Nothing;
        flush(&mut library, &mut out);
        out.push(line.clone());
    }
    flush(&mut library, &mut out);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const FAILED: &str = include_str!("../../../tests/fixtures/v1/log_failed.txt");

    fn dags(path: &str) -> Option<String> {
        path.strip_prefix("/opt/airflow/dags/").map(str::to_string)
    }

    fn log(lines: &[String], keep: Keep) -> Trimmed {
        let text = format!("host1\n*** Reading\n{}", lines.join("\n"));
        Prepared::task_log(&text, Tz::UTC).trim(&dags, keep)
    }

    fn info(i: usize, text: &str) -> String {
        format!("[2026-11-29T04:23:03.{i:03}+0000] {{x.py:1}} INFO - {text}")
    }

    fn error_block(text: &str) -> Vec<String> {
        vec![
            "[2026-11-29T05:00:00.000+0000] {x.py:1} ERROR - Task failed".to_string(),
            "Traceback (most recent call last):".to_string(),
            "  File \"/opt/airflow/dags/a.py\", line 3, in run".to_string(),
            "    boom()".to_string(),
            format!("ValueError: {text}"),
        ]
    }

    #[test]
    fn the_fixture_log_comes_down_to_what_matters() {
        let got = Prepared::task_log(FAILED, Tz::UTC).trim(&dags, FULL);
        assert_eq!(got.total, 107);
        let mut want = vec![
            "04:23:03 ERROR Task failed with exception",
            "Traceback (most recent call last):",
            "  … 7 library frames",
            "  reports_ingest.py:13 in load_rows",
            "    insert_rows([{\"id\": 1}, {\"id\": 1}])",
            "  lib/db_helpers.py:2 in insert_rows",
            "    raise ValueError(\"duplicate key value violates unique constraint\")",
            "ValueError: duplicate key value violates unique constraint",
        ];
        let marking = got.lines.last().unwrap().as_str();
        assert!(
            marking.starts_with("04:23:03 INFO Marking task as FAILED. dag_id=reports_ingest, "),
            "{marking}"
        );
        want.push(marking);
        assert_eq!(got.lines, want);
    }

    #[test]
    fn long_logs_keep_the_head_the_run_up_and_the_error() {
        let mut lines: Vec<String> = (0..500).map(|i| info(i, &format!("step {i}"))).collect();
        lines.extend(error_block("bad"));
        lines.extend((0..3).map(|i| info(i, &format!("after {i}"))));
        let got = log(&lines, FULL);
        assert_eq!(got.total, 2 + 508);
        assert_eq!(got.lines[10], "… 450 lines");
        assert_eq!(got.lines[11], "04:23:03 INFO step 460");
        let text = got.lines.join("\n");
        assert!(text.contains("05:00:00 ERROR Task failed"));
        assert!(text.contains("  a.py:3 in run\n    boom()\nValueError: bad"));
        assert!(text.ends_with("04:23:03 INFO after 2"));
    }

    #[test]
    fn an_error_on_the_first_task_line_is_found() {
        let mut lines = error_block("first");
        lines.extend((0..300).map(|i| info(i, &format!("later {i}"))));
        let got = log(&lines, FULL);
        assert_eq!(got.lines[0], "05:00:00 ERROR Task failed");
        assert_eq!(got.lines[4], "ValueError: first");
        assert!(got.lines.contains(&"… 295 lines".to_string()));
    }

    #[test]
    fn kill_lines_survive_a_gap() {
        let mut lines: Vec<String> = (0..300).map(|i| info(i, &format!("step {i}"))).collect();
        lines[150] = info(150, "Received SIGTERM. Terminating subprocesses.");
        let got = log(&lines, FULL);
        let at = got
            .lines
            .iter()
            .position(|l| l.contains("SIGTERM"))
            .unwrap();
        assert_eq!(got.lines[at - 1], "… 140 lines");
        assert_eq!(got.lines[at + 1], "… 109 lines");
    }

    #[test]
    fn repeats_collapse() {
        let mut lines: Vec<String> = (0..12).map(|i| info(i, "Waiting for lock")).collect();
        lines.push(info(0, "done"));
        let keep = Keep { head: 50, ..FULL };
        let got = log(&lines, keep);
        assert_eq!(
            got.lines,
            vec!["04:23:03 INFO Waiting for lock (×12)", "04:23:03 INFO done"]
        );
    }

    #[test]
    fn only_the_last_error_block_when_asked() {
        let mut lines: Vec<String> = (0..100).map(|i| info(i, &format!("a {i}"))).collect();
        lines.extend(error_block("first one"));
        lines.extend((0..100).map(|i| info(i, &format!("b {i}"))));
        lines.extend(error_block("second one"));
        let keep = Keep {
            every_error_block: false,
            ..FULL
        };
        let text = log(&lines, keep).lines.join("\n");
        assert!(!text.contains("first one"));
        assert!(text.contains("ValueError: second one"));
        let text = log(&lines, FULL).lines.join("\n");
        assert!(text.contains("first one") && text.contains("second one"));
    }

    #[test]
    fn long_lines_are_cut_at_2_kb() {
        let mut lines = vec![info(0, &format!("Response: {}", "é".repeat(25_000)))];
        lines.extend(error_block("bad"));
        let got = log(&lines, FULL);
        let long = &cut_line(&got.lines[0]).into_owned();
        assert!(long.starts_with("04:23:03 INFO Response: é"), "{long}");
        assert!(long.ends_with("é (cut at 2 KB)"), "{long}");
        assert!(
            long.len() <= 2048 + " (cut at 2 KB)".len(),
            "{}",
            long.len()
        );
        assert_eq!(got.lines.last().unwrap(), "ValueError: bad");

        let trace = format!(
            "Traceback (most recent call last):\n  File \"/opt/airflow/dags/a.py\", line 1, in <module>\n    boom()\nValueError: {}",
            "x".repeat(5000)
        );
        let got = Prepared::trace(&trace).trim(&dags, FULL);
        let exception = &cut_line(got.lines.last().unwrap()).into_owned();
        assert!(exception.ends_with("x (cut at 2 KB)"), "{exception}");
        assert_eq!(exception.len(), 2048 + " (cut at 2 KB)".len());
    }

    /// An error block, then `phrase` between two tracebacks, the second caused
    /// by the first.
    fn chained(phrase: &str) -> Vec<String> {
        let mut lines: Vec<String> = (0..20).map(|i| info(i, &format!("a {i}"))).collect();
        lines.extend(error_block("first one"));
        lines.extend((0..100).map(|i| info(i, &format!("b {i}"))));
        lines.extend([
            "[2026-11-29T05:00:00.000+0000] {x.py:1} ERROR - Task failed".to_string(),
            "Traceback (most recent call last):".to_string(),
            "  File \"/opt/airflow/dags/a.py\", line 3, in run".to_string(),
            "    lookup()".to_string(),
            "KeyError: 'root'".to_string(),
            String::new(),
            phrase.to_string(),
            String::new(),
            "Traceback (most recent call last):".to_string(),
            "  File \"/opt/airflow/dags/a.py\", line 5, in run".to_string(),
            "    raise ValueError(\"wrapped\")".to_string(),
            "ValueError: wrapped".to_string(),
        ]);
        lines
    }

    #[test]
    fn a_chained_exception_is_one_block() {
        for phrase in [
            "The above exception was the direct cause of the following exception:",
            "During handling of the above exception, another exception occurred:",
        ] {
            let lines = chained(phrase);
            let want = format!(
                "KeyError: 'root'\n\n{phrase}\n\nTraceback (most recent call last):\n  a.py:5 in run"
            );
            let text = log(&lines, FULL).lines.join("\n");
            assert!(text.contains(&want), "{text}");
            assert!(text.contains("first one"), "{text}");
            let last_only = Keep {
                every_error_block: false,
                ..FULL
            };
            let text = log(&lines, last_only).lines.join("\n");
            assert!(text.contains(&want), "{text}");
            assert!(
                text.contains("05:00:00 ERROR Task failed\nTraceback"),
                "{text}"
            );
            assert!(text.ends_with("ValueError: wrapped"), "{text}");
            assert!(!text.contains("first one"), "{text}");
        }
    }

    #[test]
    fn trace_keeps_frames_in_the_dags_folder() {
        let text = "Traceback (most recent call last):\n  File \"<frozen importlib._bootstrap>\", line 241, in _call_with_frames_removed\n  File \"/opt/airflow/dags/broken_dag.py\", line 2, in <module>\n    import module_that_does_not_exist  # noqa: F401\nModuleNotFoundError: No module named 'module_that_does_not_exist'";
        let got = Prepared::trace(text).trim(&dags, FULL);
        assert_eq!(got.total, 5);
        assert_eq!(
            got.lines,
            vec![
                "Traceback (most recent call last):",
                "  … 1 library frame",
                "  broken_dag.py:2 in <module>",
                "    import module_that_does_not_exist  # noqa: F401",
                "ModuleNotFoundError: No module named 'module_that_does_not_exist'",
            ]
        );
    }

    #[test]
    fn a_100k_line_log_trims_quickly() {
        let mut lines: Vec<String> = (0..100_000)
            .map(|i| info(i % 1000, &format!("line {i}")))
            .collect();
        lines.extend(error_block("end"));
        let started = std::time::Instant::now();
        let got = log(&lines, FULL);
        assert!(got.lines.iter().any(|l| l.contains("… 99,950 lines")));
        assert!(got.lines.last().unwrap().contains("ValueError: end"));
        if !cfg!(debug_assertions) {
            assert!(started.elapsed().as_secs_f64() < 1.0);
        }
    }
}
