use std::ops::Range;

/// Chars of context a slid cursor line keeps before its first match.
pub const SLIDE_CONTEXT: usize = 8;

/// Char ranges of each match of `query` in `line`, left to right, without overlaps.
/// Case is ignored unless `query` has a capital letter.
pub fn find_in_line(line: &str, query: &str) -> Vec<Range<usize>> {
    Needle::new(query).find(line)
}

/// The lines that hold `query` at least once.
pub fn matching_lines(lines: &[String], query: &str) -> Vec<usize> {
    let needle = Needle::new(query);
    if needle.chars.is_empty() {
        return Vec::new();
    }
    (0..lines.len())
        .filter(|&i| needle.is_in(&lines[i]))
        .collect()
}

struct Needle {
    chars: Vec<char>,
    /// `chars` as a string.
    text: String,
    exact: bool,
}

/// Ignoring case compares each char's first lowercase char.
fn fold(c: char, exact: bool) -> char {
    if exact {
        c
    } else {
        c.to_lowercase().next().unwrap_or(c)
    }
}

impl Needle {
    fn new(query: &str) -> Needle {
        let exact = query.chars().any(char::is_uppercase);
        let chars: Vec<char> = query.chars().map(|c| fold(c, exact)).collect();
        let text = chars.iter().collect();
        Needle { chars, text, exact }
    }

    /// Folding keeps one char per char, so a match in the folded text is a match of chars.
    fn is_in(&self, line: &str) -> bool {
        if self.exact {
            line.contains(&self.text)
        } else {
            let folded: String = line.chars().map(|c| fold(c, false)).collect();
            folded.contains(&self.text)
        }
    }

    fn find(&self, line: &str) -> Vec<Range<usize>> {
        let n = self.chars.len();
        if n == 0 {
            return Vec::new();
        }
        let hay: Vec<char> = line.chars().map(|c| fold(c, self.exact)).collect();
        let mut found = Vec::new();
        let mut at = 0;
        while at + n <= hay.len() {
            if hay[at..at + n] == self.chars[..] {
                found.push(at..at + n);
                at += n;
            } else {
                at += 1;
            }
        }
        found
    }
}

/// The char a cut line of `len` chars starts at so its first match shows at `width`
/// columns. 0 when the match already ends inside the cut line.
pub fn slide_start(len: usize, first: &Range<usize>, width: usize) -> usize {
    let shown = if len > width {
        width.saturating_sub(1)
    } else {
        len
    };
    if first.end <= shown {
        0
    } else {
        first.start.saturating_sub(SLIDE_CONTEXT).max(1)
    }
}

/// The count on the hint line. It counts lines, not matches.
pub fn count_label(matches: &[usize], cursor: usize) -> String {
    match (matches.binary_search(&cursor), matches.len()) {
        (_, 0) => "no match".into(),
        (Ok(i), n) => format!("match {} of {n}", i + 1),
        (Err(_), 1) => "1 match".into(),
        (Err(_), n) => format!("{n} matches"),
    }
}

/// Where `n` or `N` lands. `wrapped` is true when it passed an end of the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Step {
    pub line: usize,
    pub wrapped: bool,
}

/// The target after (or before) `cursor`, wrapping at the ends. `targets` is sorted.
pub fn step(targets: &[usize], cursor: usize, forward: bool) -> Option<Step> {
    let found = if forward {
        targets.iter().find(|t| **t > cursor)
    } else {
        targets.iter().rev().find(|t| **t < cursor)
    };
    match found {
        Some(&line) => Some(Step {
            line,
            wrapped: false,
        }),
        None => {
            let line = if forward {
                *targets.first()?
            } else {
                *targets.last()?
            };
            Some(Step {
                line,
                wrapped: true,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn step_goes_to_the_next_and_previous_target() {
        assert_eq!(
            step(&[3, 8], 4, true),
            Some(Step {
                line: 8,
                wrapped: false
            })
        );
        assert_eq!(
            step(&[3, 8], 4, false),
            Some(Step {
                line: 3,
                wrapped: false
            })
        );
    }

    #[test]
    fn step_wraps_at_the_ends() {
        assert_eq!(
            step(&[3, 8], 8, true),
            Some(Step {
                line: 3,
                wrapped: true
            })
        );
        assert_eq!(
            step(&[3, 8], 3, false),
            Some(Step {
                line: 8,
                wrapped: true
            })
        );
    }

    #[test]
    fn step_with_one_target_wraps_onto_it() {
        assert_eq!(
            step(&[5], 5, true),
            Some(Step {
                line: 5,
                wrapped: true
            })
        );
    }

    #[test]
    fn step_without_targets_is_none() {
        assert_eq!(step(&[], 0, true), None);
    }

    #[test]
    fn lowercase_ignores_case_and_a_capital_does_not() {
        assert_eq!(
            find_in_line("Timeout then timeout", "timeout"),
            vec![0..7, 13..20]
        );
        assert_eq!(find_in_line("Timeout then timeout", "Timeout"), vec![0..7]);
    }

    #[test]
    fn multibyte_matches_use_char_positions() {
        assert_eq!(find_in_line("café ✓ CAFÉ", "café"), vec![0..4, 7..11]);
    }

    #[test]
    fn empty_query_finds_nothing() {
        assert!(find_in_line("abc", "").is_empty());
    }

    #[test]
    fn matches_do_not_overlap() {
        assert_eq!(find_in_line("aaaa", "aa"), vec![0..2, 2..4]);
    }

    #[test]
    fn matching_lines_lists_each_line_once() {
        let lines = vec!["a x x".to_string(), "b".into(), "x".into()];
        assert_eq!(matching_lines(&lines, "x"), vec![0, 2]);
    }

    #[test]
    fn slide_start_slides_only_when_the_match_is_past_the_edge() {
        assert_eq!(slide_start(100, &(10..17), 40), 0);
        assert_eq!(slide_start(30, &(20..27), 40), 0);
        assert_eq!(slide_start(100, &(70..77), 40), 62);
        assert_eq!(slide_start(100, &(41..60), 40), 33);
    }

    #[test]
    fn a_huge_log_is_searched_quickly() {
        let lines: Vec<String> = (0..50_000)
            .map(|i| {
                format!("[2026-11-29T04:23:03.660+0000] {{x.py:1}} INFO - line {i} of the log")
            })
            .collect();
        let started = std::time::Instant::now();
        assert_eq!(matching_lines(&lines, "line 49999 ").len(), 1);
        assert_eq!(matching_lines(&lines, "Line 49999 ").len(), 0);
        assert!(
            started.elapsed() < std::time::Duration::from_secs(3),
            "{:?}",
            started.elapsed()
        );
    }

    #[test]
    fn count_label_reads_plainly() {
        assert_eq!(count_label(&[], 0), "no match");
        assert_eq!(count_label(&[2, 5, 9], 5), "match 2 of 3");
        assert_eq!(count_label(&[2, 5, 9], 4), "3 matches");
        assert_eq!(count_label(&[2], 4), "1 match");
    }
}
