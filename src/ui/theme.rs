use crate::logic::states::StateColor;
use ratatui::style::{Color, Modifier, Style};

pub const PRODUCTION: Style = Style::new().fg(Color::Red);
pub const SELECTED: Style = Style::new().add_modifier(Modifier::REVERSED);
pub const TOAST_INFO: Style = Style::new().fg(Color::Cyan);
pub const TOAST_ERROR: Style = Style::new().fg(Color::Red);
pub const WARNING: Style = Style::new().fg(Color::Yellow);
pub const OK: Style = Style::new().fg(Color::Green);
pub const DIM: Style = Style::new().fg(Color::DarkGray);
pub const HEADER: Style = Style::new().fg(Color::Cyan).add_modifier(Modifier::BOLD);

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
        StateColor::DarkGray => Color::DarkGray,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn state_colors_map_to_named_ansi_colors() {
        assert_eq!(color(StateColor::LightRed), Color::LightRed);
        assert_eq!(color(StateColor::Gray), Color::Gray);
        assert_eq!(color(StateColor::DarkGray), Color::DarkGray);
        assert_eq!(color(StateColor::Green), Color::Green);
    }
}
