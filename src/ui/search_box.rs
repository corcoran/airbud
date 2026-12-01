use ratatui::text::{Line, Span};

use crate::model::search::SearchBox;
use crate::ui::theme;

/// The search line: `/ text` with a block while typing, in secondary when kept.
/// Text too long for `width` is cut from the left and starts with `…`.
pub fn line(search: &SearchBox, width: usize) -> Line<'static> {
    if width == 0 {
        return Line::default();
    }
    let mut full = format!("/ {}", search.text);
    if search.typing {
        full.push('█');
    }
    let chars: Vec<char> = full.chars().collect();
    let shown: String = if chars.len() > width {
        std::iter::once('…')
            .chain(chars[chars.len() - (width - 1)..].iter().copied())
            .collect()
    } else {
        full
    };
    if search.typing {
        Line::from(Span::raw(shown))
    } else {
        Line::from(Span::styled(shown, theme::SECONDARY))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ui::theme;

    fn text(line: &Line) -> String {
        line.spans.iter().map(|s| s.content.as_ref()).collect()
    }

    fn boxed(t: &str, typing: bool) -> SearchBox {
        let mut b = SearchBox::default();
        b.text = t.to_string();
        b.typing = typing;
        b
    }

    #[test]
    fn typing_draws_the_text_and_a_block() {
        assert_eq!(text(&line(&boxed("prce", true), 40)), "/ prce█");
    }

    #[test]
    fn typing_empty_draws_only_the_block() {
        assert_eq!(text(&line(&boxed("", true), 40)), "/ █");
    }

    #[test]
    fn kept_draws_in_secondary_without_a_block() {
        let l = line(&boxed("prce", false), 40);
        assert_eq!(text(&l), "/ prce");
        assert!(l.spans.iter().all(|s| s.style == theme::SECONDARY));
    }

    #[test]
    fn long_text_is_cut_from_the_left() {
        let t = text(&line(&boxed("abcdefghijklmnop", true), 10));
        assert_eq!(t, "…ijklmnop█");
        assert_eq!(t.chars().count(), 10);
    }

    #[test]
    fn zero_width_is_empty() {
        assert_eq!(text(&line(&boxed("a", true), 0)), "");
    }
}
