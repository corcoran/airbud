use crate::logic::states::StateColor;
use ratatui::style::{Color, Modifier, Style};

pub const PRODUCTION: Style = Style::new().fg(Color::Red);
pub const SELECTED: Style = Style::new().add_modifier(Modifier::REVERSED);
pub const TOAST_INFO: Style = Style::new().fg(Color::Cyan);
pub const TOAST_ERROR: Style = Style::new().fg(Color::Red);
pub const WARNING: Style = Style::new().fg(Color::Yellow);
/// A line in a form that says what is wrong.
pub const ERROR: Style = Style::new().fg(Color::Red);
pub const OK: Style = Style::new().fg(Color::Green);
pub const GRAY: Color = Color::Indexed(244);
pub const SECONDARY: Style = Style::new().fg(GRAY);
/// A tag from `tags.yaml` that no DAG file gives.
pub const LOCAL_TAG: Style = Style::new().fg(Color::Magenta);
pub const BORDER: Style = Style::new().fg(GRAY);
pub const FOCUS: Style = Style::new().fg(Color::Cyan);
pub const HEADER: Style = Style::new().fg(Color::Cyan).add_modifier(Modifier::BOLD);
/// A match on the cursor line. It can't be yellow: a WARNING cursor line is a yellow bar.
pub const CURRENT_MATCH: Style = Style::new().fg(Color::Black).bg(Color::Cyan);
pub const MATCH: Style = Style::new().fg(Color::Black).bg(Color::Yellow);
pub const NOTICE_INFO: Style = Style::new()
    .fg(Color::Black)
    .bg(Color::Cyan)
    .add_modifier(Modifier::BOLD);
pub const NOTICE_WARNING: Style = Style::new()
    .fg(Color::Black)
    .bg(Color::Yellow)
    .add_modifier(Modifier::BOLD);

pub fn color(c: StateColor) -> Color {
    match c {
        StateColor::Green => Color::Green,
        StateColor::Red => Color::Red,
        StateColor::LightRed => Color::LightRed,
        StateColor::Yellow => Color::Yellow,
        StateColor::Cyan => Color::Cyan,
        StateColor::Blue => Color::Blue,
        StateColor::Magenta => Color::Magenta,
        StateColor::Gray => Color::Gray,
        StateColor::DarkGray => GRAY,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn state_colors_map_to_named_ansi_colors() {
        assert_eq!(color(StateColor::LightRed), Color::LightRed);
        assert_eq!(color(StateColor::Gray), Color::Gray);
        assert_eq!(color(StateColor::DarkGray), GRAY);
        assert_eq!(color(StateColor::Green), Color::Green);
    }

    #[test]
    fn secondary_is_gray_244() {
        assert_eq!(SECONDARY.fg, Some(Color::Indexed(244)));
        assert_eq!(BORDER.fg, Some(Color::Indexed(244)));
        assert_eq!(FOCUS.fg, Some(Color::Cyan));
    }
}
