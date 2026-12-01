use std::ops::Range;

/// Continuation rows are drawn after this many spaces.
pub const INDENT: usize = 2;

/// Char ranges of each row of `line` at `width` columns. Rows break after
/// the last space that fits, or at the limit when none does. A space right
/// after that limit stays on the row, one column past the edge, so no row
/// starts with it. Never empty.
pub fn wrap_line(line: &str, width: usize) -> Vec<Range<usize>> {
    let chars: Vec<char> = line.chars().collect();
    let first = width.max(1);
    let rest = width.saturating_sub(INDENT).max(1);
    let mut rows = Vec::new();
    let mut pos = 0;
    loop {
        let limit = if rows.is_empty() { first } else { rest };
        if chars.len() - pos <= limit {
            rows.push(pos..chars.len());
            return rows;
        }
        let end = match chars[pos..pos + limit].iter().rposition(|&c| c == ' ') {
            Some(i) => pos + i + 1,
            None if chars[pos + limit] == ' ' => pos + limit + 1,
            None => pos + limit,
        };
        rows.push(pos..end);
        if end == chars.len() {
            return rows;
        }
        pos = end;
    }
}

/// How many rows `line` takes on screen.
pub fn line_rows(line: &str, width: usize, wrap: bool) -> usize {
    if !wrap || width == 0 {
        1
    } else {
        wrap_line(line, width).len()
    }
}

/// The first log line on screen. Starts from `top`, moves down until the
/// cursor line fits in `rows` (or is at the top if taller), and never leaves
/// empty rows below the last line. `height` is called only near the cursor
/// and near the end.
pub fn window_top(
    top: usize,
    cursor: usize,
    len: usize,
    rows: usize,
    height: &dyn Fn(usize) -> usize,
) -> usize {
    if cursor < top {
        return cursor;
    }
    let mut start = cursor;
    let mut used = height(cursor);
    if used <= rows {
        while start > top {
            let h = height(start - 1);
            if used + h > rows {
                break;
            }
            used += h;
            start -= 1;
        }
    }
    if len == 0 {
        return start;
    }
    let mut fill = len - 1;
    used = height(fill);
    if used <= rows {
        while fill > 0 {
            let h = height(fill - 1);
            if used + h > rows {
                break;
            }
            used += h;
            fill -= 1;
        }
    }
    start.min(fill)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_line_is_one_row() {
        assert_eq!(wrap_line("abc", 10), vec![0..3]);
    }
    #[test]
    fn empty_line_is_one_empty_row() {
        assert_eq!(wrap_line("", 10), vec![0..0]);
    }
    #[test]
    fn breaks_after_the_last_space_that_fits() {
        assert_eq!(wrap_line("aaa bbb ccc", 8), vec![0..8, 8..11]);
    }
    #[test]
    fn hard_breaks_a_word_longer_than_the_row() {
        assert_eq!(wrap_line("abcdefghij", 4), vec![0..4, 4..6, 6..8, 8..10]);
    }
    #[test]
    fn a_space_after_a_hard_break_ends_the_broken_row() {
        let url = "u".repeat(78);
        let line = format!("{url} {}", "v".repeat(100));
        assert_eq!(wrap_line(&line, 78), vec![0..79, 79..155, 155..179]);
        let line = format!("{} ab cd", "a".repeat(10));
        assert_eq!(wrap_line(&line, 10), vec![0..11, 11..16]);
        assert_eq!(wrap_line("abcd ", 4), vec![0..5]);
    }
    #[test]
    fn multibyte_chars_count_as_one() {
        assert_eq!(wrap_line("ééééé", 3), vec![0..3, 3..4, 4..5]);
    }
    #[test]
    fn tiny_widths_never_loop() {
        for w in 0..=3 {
            let rows = wrap_line("abc def", w);
            assert_eq!(rows.first().unwrap().start, 0);
            assert_eq!(rows.last().unwrap().end, 7);
            assert!(rows.iter().all(|r| !r.is_empty()), "width {w}: {rows:?}");
        }
    }
    #[test]
    fn line_rows_is_one_without_wrap_or_width() {
        assert_eq!(line_rows("abcdefghij", 4, false), 1);
        assert_eq!(line_rows("abcdefghij", 0, true), 1);
        assert_eq!(line_rows("abcdefghij", 4, true), 4);
    }
    #[test]
    fn window_top_keeps_top_when_the_cursor_is_in_view() {
        assert_eq!(window_top(2, 4, 10, 5, &|_| 1), 2);
    }
    #[test]
    fn window_top_moves_up_to_the_cursor() {
        assert_eq!(window_top(5, 3, 10, 5, &|_| 1), 3);
    }
    #[test]
    fn window_top_moves_down_until_the_whole_cursor_line_fits() {
        let h = [1, 1, 3, 1];
        assert_eq!(window_top(0, 2, 4, 3, &|i| h[i]), 2);
    }
    #[test]
    fn a_line_taller_than_the_screen_starts_at_its_top() {
        let h = [1, 5, 1];
        assert_eq!(window_top(0, 1, 3, 3, &|i| h[i]), 1);
    }
    #[test]
    fn window_top_leaves_no_empty_rows_at_the_end() {
        assert_eq!(window_top(9, 9, 10, 4, &|_| 1), 6);
    }
    #[test]
    fn window_top_measures_only_nearby_lines() {
        let calls = std::cell::Cell::new(0);
        let top = window_top(25_000, 25_001, 50_000, 20, &|_| {
            calls.set(calls.get() + 1);
            1
        });
        assert_eq!(top, 25_000);
        assert!(calls.get() < 100, "{} calls", calls.get());
    }
}
