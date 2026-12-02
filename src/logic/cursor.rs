//! Where a list cursor lands after a move.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    /// One row up. From the first row it goes round to the last.
    Up,
    /// One row down. From the last row it goes round to the first.
    Down,
    /// Some rows up (negative) or down. It stops at the first or last row.
    Page(isize),
    Top,
    Bottom,
}

/// The row `step` lands on from `at` in a list of `len` rows.
pub fn land(at: usize, len: usize, step: Step) -> usize {
    let last = len.saturating_sub(1);
    let at = at.min(last);
    match step {
        Step::Up if at == 0 => last,
        Step::Up => at - 1,
        Step::Down if at == last => 0,
        Step::Down => at + 1,
        Step::Page(by) => at.saturating_add_signed(by).min(last),
        Step::Top => 0,
        Step::Bottom => last,
    }
}

/// Like `land`, but Up and Down stop at the ends. For views that scroll.
pub fn scroll(at: usize, len: usize, step: Step) -> usize {
    match step {
        Step::Up => land(at, len, Step::Page(-1)),
        Step::Down => land(at, len, Step::Page(1)),
        _ => land(at, len, step),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn up_and_down_move_one_row() {
        assert_eq!(land(2, 5, Step::Up), 1);
        assert_eq!(land(2, 5, Step::Down), 3);
    }

    #[test]
    fn up_from_the_first_row_goes_to_the_last() {
        assert_eq!(land(0, 5, Step::Up), 4);
    }

    #[test]
    fn down_from_the_last_row_goes_to_the_first() {
        assert_eq!(land(4, 5, Step::Down), 0);
    }

    #[test]
    fn pages_stop_at_the_ends() {
        assert_eq!(land(1, 5, Step::Page(-10)), 0);
        assert_eq!(land(3, 5, Step::Page(10)), 4);
        assert_eq!(land(1, 5, Step::Page(2)), 3);
    }

    #[test]
    fn top_and_bottom_go_to_the_ends() {
        assert_eq!(land(2, 5, Step::Top), 0);
        assert_eq!(land(2, 5, Step::Bottom), 4);
    }

    #[test]
    fn a_row_past_a_shrunk_list_counts_as_the_last() {
        assert_eq!(land(9, 5, Step::Up), 3);
        assert_eq!(land(9, 5, Step::Down), 0);
    }

    #[test]
    fn a_scroll_stops_at_the_ends() {
        assert_eq!(scroll(0, 5, Step::Up), 0);
        assert_eq!(scroll(4, 5, Step::Down), 4);
        assert_eq!(scroll(2, 5, Step::Down), 3);
        assert_eq!(scroll(3, 5, Step::Page(10)), 4);
        assert_eq!(scroll(2, 5, Step::Bottom), 4);
    }

    #[test]
    fn an_empty_list_stays_on_zero() {
        for step in [Step::Up, Step::Down, Step::Page(3), Step::Top, Step::Bottom] {
            assert_eq!(land(0, 0, step), 0, "{step:?}");
        }
    }
}
