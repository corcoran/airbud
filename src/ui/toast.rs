use ratatui::{
    Frame,
    layout::Rect,
    widgets::{Block, Borders, Clear, Paragraph},
};

use crate::model::{Toast, ToastKind};
use crate::ui::theme;

/// Draws `toast` on the bottom rows of `area`. Over the whole screen, that is
/// the keys box, so it never hides a box title or what a screen shows.
pub fn render(f: &mut Frame, area: Rect, toast: &Toast) {
    let style = match toast.kind {
        ToastKind::Info => theme::TOAST_INFO,
        ToastKind::Error => theme::TOAST_ERROR,
    };
    let width = (toast.message.chars().count() as u16 + 4).min(area.width);
    let height = 3.min(area.height);
    let rect = Rect {
        x: area.x + area.width.saturating_sub(width) / 2,
        y: area.y + area.height.saturating_sub(height),
        width,
        height,
    };
    f.render_widget(Clear, rect);
    f.render_widget(
        Paragraph::new(toast.message.as_str())
            .block(Block::default().borders(Borders::ALL).border_style(style)),
        rect,
    );
}
