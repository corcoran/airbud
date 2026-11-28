use ratatui::{Frame, layout::Rect, text::Line, widgets::Paragraph};

use crate::model::Model;
use crate::ui::theme;

pub fn render(f: &mut Frame, area: Rect, model: &Model) {
    let moves = if model.ui.vim_mode {
        "↑↓/jk move"
    } else {
        "↑↓ move"
    };
    let text = format!("{moves}  i next instance  z time zone  ? help  q quit");
    f.render_widget(Paragraph::new(Line::styled(text, theme::DIM)), area);
}
