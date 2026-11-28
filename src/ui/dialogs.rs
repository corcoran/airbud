use ratatui::{
    Frame,
    layout::Rect,
    text::Line,
    widgets::{Block, Borders, Clear, Paragraph},
};

use crate::model::{Dialog, Model};
use crate::ui::theme;

pub fn render_dialog(_f: &mut Frame, _area: Rect, dialog: &Dialog) {
    match *dialog {}
}

pub fn render_help(f: &mut Frame, area: Rect, model: &Model) {
    let move_keys = if model.ui.vim_mode {
        "↑/↓ or j/k"
    } else {
        "↑/↓"
    };
    let rows = [
        (move_keys, "move"),
        ("i", "next instance"),
        ("z", "switch between UTC and local time"),
        ("?", "show or hide this help"),
        ("Esc or q", "close help, or quit"),
    ];
    let mut lines: Vec<Line> = rows
        .iter()
        .map(|(key, what)| Line::from(format!("{key:<12}{what}")))
        .collect();
    lines.push(Line::default());
    lines.push(Line::styled("Press Esc to close.", theme::DIM));

    let width = 52.min(area.width);
    let height = (lines.len() as u16 + 2).min(area.height);
    let rect = Rect {
        x: area.x + area.width.saturating_sub(width) / 2,
        y: area.y + area.height.saturating_sub(height) / 2,
        width,
        height,
    };
    f.render_widget(Clear, rect);
    f.render_widget(
        Paragraph::new(lines).block(
            Block::default()
                .borders(Borders::ALL)
                .title(" Keys ")
                .border_style(theme::HEADER),
        ),
        rect,
    );
}
