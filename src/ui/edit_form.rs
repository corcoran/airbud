//! Parts the variable and connection dialogs share.

use ratatui::{
    style::{Modifier, Style},
    text::{Line, Span},
    widgets::Block,
};

use crate::logic::review::ReviewLine;
use crate::logic::text_box::TextBox;
use crate::ui::dialogs::frame;
use crate::ui::theme;

pub const FORM_HINT: &str = " ⇥ next field  ^E editor  ^S review  Esc cancel ";
pub const HIDDEN: &str = "••••••••  hidden · ^R shows";
pub const LABEL_WIDTH: usize = 11;

/// The instance name as the title shows it: in capitals on production.
pub fn shown_name(production: bool, name: &str) -> String {
    if production {
        name.to_uppercase()
    } else {
        name.to_string()
    }
}

/// The dialog's bordered block. Production gets a red border and title.
pub fn boxed(title: &str, hint: &'static str, production: bool) -> Block<'static> {
    let mut block = frame(title, hint);
    if production {
        block = block
            .border_style(theme::PRODUCTION)
            .title_style(theme::PRODUCTION);
    }
    block
}

/// A line of `text` clipped to `room` chars, scrolled sideways so `cursor`
/// (a char column) stays in view. The cursor cell is drawn reversed.
pub fn text_line(text: &str, cursor: Option<usize>, room: usize) -> Vec<Span<'static>> {
    let room = room.max(2);
    let len = text.chars().count();
    let start = cursor.map_or(0, |c| (c + 1).saturating_sub(room));
    let visible: String = text.chars().skip(start).take(room).collect();
    let Some(c) = cursor else {
        return vec![Span::raw(visible)];
    };
    let at = c - start;
    let before: String = visible.chars().take(at).collect();
    let under = visible.chars().nth(at);
    let after: String = visible.chars().skip(at + 1).collect();
    debug_assert!(c <= len);
    vec![
        Span::raw(before),
        Span::styled(
            under.map_or(" ".to_string(), String::from),
            Style::new().add_modifier(Modifier::REVERSED),
        ),
        Span::raw(after),
    ]
}

/// The marker and label that start a field's first row.
pub fn head(label: &str, focused: bool) -> String {
    let mark = if focused { "▸" } else { " " };
    format!(" {mark} {label:<LABEL_WIDTH$}  ")
}

/// Room for a field's text on a dialog `inner` columns wide.
pub fn text_room(inner: usize) -> usize {
    inner.saturating_sub(LABEL_WIDTH + 7)
}

/// A field's rows: at most `max_rows` lines, scrolled so the cursor's line
/// shows. A masked field is one row of `HIDDEN`.
pub fn field_rows(
    label: &str,
    focused: bool,
    b: &TextBox,
    masked: bool,
    max_rows: usize,
    room: usize,
) -> Vec<Line<'static>> {
    let indent = " ".repeat(LABEL_WIDTH + 6);
    if masked {
        return vec![Line::from(vec![
            Span::raw(head(label, focused)),
            Span::styled(HIDDEN, theme::SECONDARY),
        ])];
    }
    let (row, col) = b.cursor();
    let lines = b.lines();
    let first = (row + 1)
        .saturating_sub(max_rows)
        .min(lines.len().saturating_sub(max_rows));
    let end = (first + max_rows).min(lines.len());
    (first..end)
        .map(|i| {
            let mut spans = vec![Span::raw(if i == first {
                head(label, focused)
            } else {
                indent.clone()
            })];
            let cursor = (focused && i == row).then_some(col);
            spans.extend(text_line(&lines[i], cursor, room));
            Line::from(spans)
        })
        .collect()
}

/// One review line as the dialog draws it.
pub fn review_spans(line: &ReviewLine) -> Line<'static> {
    let side = |s: &str| {
        if s.is_empty() {
            "(empty)".to_string()
        } else {
            s.to_string()
        }
    };
    match line {
        ReviewLine::Key(k) => {
            Line::styled(format!(" {k}"), Style::new().add_modifier(Modifier::BOLD))
        }
        ReviewLine::Label(s) => Line::styled(format!(" {s}"), theme::SECONDARY),
        ReviewLine::Old(s) => Line::styled(format!("   - {s}"), theme::ERROR),
        ReviewLine::New(s) => Line::styled(format!("   + {s}"), theme::OK),
        ReviewLine::Change {
            label,
            old: Some(old),
            new,
        } => Line::from(format!(" {label}  {} → {}", side(old), side(new))),
        ReviewLine::Change {
            label,
            old: None,
            new,
        } => Line::from(format!(" {label}  {}", side(new))),
        ReviewLine::Note(s) => Line::styled(format!(" {s}"), theme::SECONDARY),
    }
}
