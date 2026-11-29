use ratatui::{Frame, layout::Rect, text::Line, widgets::Paragraph};

use crate::model::{Dialog, Model, Screen};
use crate::ui::{startup, theme};

pub fn render(f: &mut Frame, area: Rect, model: &Model) {
    let moves = if model.ui.vim_mode {
        "↑↓/jk move"
    } else {
        "↑↓ move"
    };
    let text = if let Some(dialog) = &model.ui.dialog {
        match dialog {
            Dialog::Text { .. } => "Esc close  ↑↓ scroll",
            Dialog::TagList { .. } => "⏎ filter  ↑↓ move  Esc close",
            Dialog::TagEdit { input: Some(_), .. } => "⏎ add  Esc cancel",
            Dialog::TagEdit { .. } => "a add  d remove  ↑↓ move  Esc save",
        }
        .to_string()
    } else if startup::visible(model) {
        format!("{moves}  i next instance  r recheck  S startup  z time zone  ? help  q quit")
    } else {
        match model.nav.base() {
            Screen::DagDetails { .. } => "Esc back  i instance  z time zone  ? help".to_string(),
            _ if model.ui.banner_focus => {
                format!("⏎ show error  {moves}  i instance  z time zone  ? help  q quit")
            }
            _ => {
                let full = format!(
                    "⏎ open  {moves}  g/G ends  0–9 tag  # tags  T edit tags  P paused  i instance  S startup  z time zone  ? help  q quit"
                );
                if full.chars().count() <= usize::from(area.width) {
                    full
                } else {
                    format!(
                        "⏎ open  {moves}  0–9 tag  # tags  T edit tags  P paused  ? help  q quit"
                    )
                }
            }
        }
    };
    f.render_widget(Paragraph::new(Line::styled(text, theme::DIM)), area);
}

#[cfg(test)]
mod tests {
    use crate::config::Config;
    use crate::model::Model;
    use crate::ui::testing::render_to_string;

    #[test]
    fn a_narrow_legend_keeps_the_tag_keys_help_and_quit() {
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, chrono_tz::Tz::UTC);
        m.instances[0].last_refreshed = Some(m.now);
        let out = render_to_string(80, 24, |f| crate::ui::render(f, &m));
        let legend = out.lines().last().unwrap();
        for key in ["0–9 tag", "# tags", "T edit tags", "? help", "q quit"] {
            assert!(legend.contains(key), "{legend}");
        }
    }
}
