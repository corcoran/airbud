use ratatui::{
    Frame,
    layout::Rect,
    text::{Line, Span},
    widgets::Paragraph,
};

use crate::model::{InstanceStatus, Model};
use crate::ui::theme;

pub fn render(f: &mut Frame, area: Rect, model: &Model) {
    let name_width = model
        .instances
        .iter()
        .map(|i| i.name.chars().count())
        .max()
        .unwrap_or(0);
    let lines: Vec<Line> = model
        .instances
        .iter()
        .enumerate()
        .map(|(index, instance)| {
            let selected = index == model.selected;
            let name_style = if instance.production {
                theme::PRODUCTION
            } else {
                Default::default()
            };
            let status = match instance.status {
                InstanceStatus::NotChecked => "not checked yet",
            };
            let line = Line::from(vec![
                Span::raw(if selected { "> " } else { "  " }),
                Span::styled(format!("{:<name_width$}", instance.name), name_style),
                Span::raw("  "),
                Span::raw(instance.detail.clone()),
                Span::raw("  "),
                Span::styled(status, theme::DIM),
            ]);
            if selected {
                line.style(theme::SELECTED)
            } else {
                line
            }
        })
        .collect();
    let content = Rect {
        y: area.y.saturating_add(1).min(area.bottom()),
        height: area.height.saturating_sub(1),
        ..area
    };
    f.render_widget(Paragraph::new(lines), content);
}
