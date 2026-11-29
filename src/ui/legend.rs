use ratatui::{Frame, layout::Rect, text::Line, widgets::Paragraph};

use crate::model::{Detail, Dialog, Model, Overlay, Screen};
use crate::ui::{startup, theme};

pub fn render(f: &mut Frame, area: Rect, model: &Model) {
    let moves = if model.ui.vim_mode {
        "↑↓/jk move"
    } else {
        "↑↓ move"
    };
    let text = if let Some(overlay) = &model.ui.overlay {
        match overlay {
            Overlay::Mapped { .. } => "⏎ pick  ↑↓ move  PgUp/PgDn page  Esc close",
            Overlay::Rendered { .. } => "↑↓ move  r reveal  Esc close",
            Overlay::Xcom { .. } => "⏎ show value  ↑↓ move  Esc close",
            Overlay::XcomValue { .. } => "↑↓ scroll  r reveal  Esc back",
            Overlay::Events => "↑↓ scroll  PgUp/PgDn page  Esc close",
        }
        .to_string()
    } else if let Some(dialog) = &model.ui.dialog {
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
            Screen::DagDetails { .. } => details_legend(model.ui.vim_mode, area.width),
            Screen::TaskLog { .. } => log_legend(area.width),
            Screen::Code { .. } => code_legend(area.width),
            Screen::Today { .. } => today_legend(model.ui.vim_mode, area.width),
            Screen::Week { .. } => week_legend(model.ui.vim_mode, area.width),
            Screen::Variables { .. } | Screen::Connections { .. } => {
                varconn_legend(model, area.width)
            }
            _ if model.ui.banner_focus => {
                format!("⏎ show error  {moves}  i instance  z time zone  ? help  q quit")
            }
            _ => list_legend(moves, area.width),
        }
    };
    f.render_widget(Paragraph::new(Line::styled(text, theme::DIM)), area);
}

/// The DAG list keys, cut down step by step to fit `width`. Every step keeps
/// `s`, `W`, `?` and `q`.
fn list_legend(moves: &str, width: u16) -> String {
    let options = [
        format!(
            "⏎ open  {moves}  g/G ends  s schedule  v variables  c connections  W web UI  0–9 tag  # tags  T edit tags  P paused  i instance  S startup  z time zone  ? help  q quit"
        ),
        format!(
            "⏎ open  {moves}  s schedule  v variables  c connections  W web UI  0–9 tag  # tags  T edit tags  P paused  i instance  ? help  q quit"
        ),
        "⏎ open  s schedule  v variables  c connections  W web UI  # tags  T tags  P paused  i instance  ? help  q quit".to_string(),
        "⏎ open  s schedule  v variables  c connections  W web UI  # tags  ? help  q quit".to_string(),
        "⏎ open  s schedule  v vars  c conns  W web  # tags  ? help  q quit".to_string(),
        "⏎ s v c W #  ? help  q quit".to_string(),
    ];
    let fits = |s: &&String| s.chars().count() <= usize::from(width);
    options.iter().find(fits).unwrap_or(&options[5]).clone()
}

/// The log keys, cut down step by step to fit `width`.
fn log_legend(width: u16) -> String {
    let options = [
        "e error  n/N next/prev  [ ] tries  f follow  ⏎ open file  c copy  o pager  Esc back",
        "e error  n/N next/prev  [ ] tries  f follow  ⏎ open  c copy  o pager  Esc back",
        "e n/N errors  [ ] tries  f follow  ⏎ open  c o  Esc back",
        "e n/N  [ ]  f  ⏎  c o  Esc back",
    ];
    let fits = |s: &&&str| s.chars().count() <= usize::from(width);
    (*options.iter().find(fits).unwrap_or(&options[3])).to_string()
}

/// The code keys, cut down step by step to fit `width`.
fn code_legend(width: u16) -> String {
    let options = [
        "↑↓ scroll  Tab imports  o open local  ⏎ open import  Esc back",
        "↑↓ scroll  Tab imports  o open  ⏎ open import  Esc back",
        "↑↓  Tab  o  ⏎  Esc back",
    ];
    let fits = |s: &&&str| s.chars().count() <= usize::from(width);
    (*options.iter().find(fits).unwrap_or(&options[2])).to_string()
}

/// The Today keys, cut down step by step to fit `width`.
fn today_legend(vim: bool, width: u16) -> String {
    let hour = if vim { "←→/hl hour" } else { "←→ hour" };
    let options = [
        format!("{hour}  +/- zoom  t today  Tab week  ⏎ open run  Esc back"),
        format!("{hour}  +/- zoom  t today  ⏎ open run  Esc back"),
        "←→  +/-  t  ⏎  Esc back".to_string(),
    ];
    let fits = |s: &&String| s.chars().count() <= usize::from(width);
    options.iter().find(fits).unwrap_or(&options[2]).clone()
}

/// The Week keys, cut down step by step to fit `width`.
fn week_legend(vim: bool, width: u16) -> String {
    let day = if vim { "←→/hl day" } else { "←→ day" };
    let options = [
        format!("{day}  ↑↓ row  t today  Tab timeline  ⏎ open  Esc back"),
        format!("{day}  t today  Tab timeline  ⏎ open  Esc back"),
        "←→  t  Tab  ⏎  Esc back".to_string(),
    ];
    let fits = |s: &&String| s.chars().count() <= usize::from(width);
    options.iter().find(fits).unwrap_or(&options[2]).clone()
}

/// The variables and connections keys, cut down step by step to fit `width`.
fn varconn_legend(model: &Model, width: u16) -> String {
    let variables = matches!(model.nav.base(), Screen::Variables { .. });
    let options: [&str; 3] = match (&model.varconn.detail, variables) {
        (Some(Detail::Variable { .. }), _) => [
            "↑↓ scroll  r reveal  y copy value  Esc back",
            "↑↓  r  y  Esc back",
            "Esc back",
        ],
        (Some(Detail::Connection { .. }), _) => [
            "↑↓ scroll  r reveal  Esc back",
            "↑↓  r  Esc back",
            "Esc back",
        ],
        (None, true) => [
            "⏎ view  ↑↓ move  y copy value  r reveal  Tab connections  Esc back  ? help",
            "⏎ view  y copy  r reveal  Tab  Esc back",
            "⏎  y  r  Tab  Esc back",
        ],
        (None, false) => [
            "⏎ view  ↑↓ move  Tab variables  Esc back  ? help",
            "⏎ view  Tab  Esc back",
            "⏎  Tab  Esc back",
        ],
    };
    let fits = |s: &&&str| s.chars().count() <= usize::from(width);
    (*options.iter().find(fits).unwrap_or(&options[2])).to_string()
}

/// The details keys, cut down step by step to fit `width`.
fn details_legend(vim: bool, width: u16) -> String {
    let log = if vim { "L" } else { "l" };
    let (runs, tasks) = if vim {
        ("↔/hl run", "↑↓/jk task")
    } else {
        ("↔ run", "↑↓ task")
    };
    let options = [
        format!(
            "{runs}  {tasks}  ⏎ open  R templates  X xcom  E events  {log} log  c code  [ ] tries  s schedule  W web UI  Esc back  ? help"
        ),
        format!(
            "{runs}  {tasks}  ⏎ open  R X E views  {log} log  c code  [ ] tries  s schedule  W web UI  Esc back  ? help"
        ),
        format!(
            "↔ ↑↓ ⏎  R X E  {log} log  c code  [ ] tries  s schedule  W web UI  Esc back  ? help"
        ),
        format!("↔ ↑↓ ⏎  R X E {log} c  [ ]  s W  Esc back  ? help"),
    ];
    let fits = |s: &&String| s.chars().count() <= usize::from(width);
    options.iter().find(fits).unwrap_or(&options[3]).clone()
}

#[cfg(test)]
mod tests {
    use crate::config::Config;
    use crate::model::Model;
    use crate::ui::testing::render_to_string;

    #[test]
    fn the_details_legend_lists_the_view_keys_and_shrinks_to_fit() {
        let full = super::details_legend(false, 120);
        assert_eq!(
            full,
            "↔ run  ↑↓ task  ⏎ open  R templates  X xcom  E events  l log  c code  [ ] tries  s schedule  W web UI  Esc back  ? help"
        );
        assert!(super::details_legend(true, 120).contains("L log"));
        for width in [80, 70, 40, 20] {
            let text = super::details_legend(false, width);
            assert!(
                text.contains("Esc back") && text.contains("? help"),
                "{text}"
            );
            assert!(text.contains('s') && text.contains('W'), "{text}");
        }
        let at_80 = super::details_legend(false, 80);
        assert!(at_80.chars().count() <= 80, "{at_80}");
        assert!(
            at_80.contains("s schedule") && at_80.contains("W web UI"),
            "{at_80}"
        );
        assert!(super::details_legend(false, 70).chars().count() <= 70);
        assert!(super::details_legend(true, 120).starts_with("↔/hl run  ↑↓/jk task"));
    }

    fn list_footer(width: u16) -> String {
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, chrono_tz::Tz::UTC);
        m.instances[0].last_refreshed = Some(m.now);
        let out = render_to_string(width, 24, |f| crate::ui::render(f, &m));
        out.lines().last().unwrap().to_string()
    }

    #[test]
    fn the_list_legend_leads_with_the_screens_and_the_web_ui() {
        assert_eq!(
            list_footer(120),
            "⏎ open  s schedule  v variables  c connections  W web UI  # tags  T tags  P paused  i instance  ? help  q quit"
        );
        let wide = list_footer(200);
        for key in [
            "g/G ends",
            "S startup",
            "z time zone",
            "0–9 tag",
            "T edit tags",
        ] {
            assert!(wide.contains(key), "{wide}");
        }
        for width in [80, 60, 30] {
            let text = list_footer(width);
            assert!(text.chars().count() <= usize::from(width), "{text}");
            for key in ["s", "W", "? help", "q quit"] {
                assert!(text.contains(key), "{width}: {text}");
            }
        }
    }

    #[test]
    fn the_variables_legend_names_reveal_and_copy_and_shrinks_to_fit() {
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, chrono_tz::Tz::UTC);
        m.nav.push(crate::model::Screen::Variables { selected: 0 });
        assert_eq!(
            super::varconn_legend(&m, 120),
            "⏎ view  ↑↓ move  y copy value  r reveal  Tab connections  Esc back  ? help"
        );
        let narrow = super::varconn_legend(&m, 50);
        assert!(
            narrow.contains("Esc back") && narrow.chars().count() <= 50,
            "{narrow}"
        );
        m.nav.pop();
        m.nav
            .push(crate::model::Screen::Connections { selected: 0 });
        assert!(super::varconn_legend(&m, 120).contains("Tab variables"));
    }

    #[test]
    fn the_code_legend_lists_its_keys() {
        assert_eq!(
            super::code_legend(120),
            "↑↓ scroll  Tab imports  o open local  ⏎ open import  Esc back"
        );
        assert!(super::code_legend(30).contains("Esc back"));
    }

    #[test]
    fn the_log_legend_lists_its_keys_and_shrinks_to_fit() {
        assert_eq!(
            super::log_legend(120),
            "e error  n/N next/prev  [ ] tries  f follow  ⏎ open file  c copy  o pager  Esc back"
        );
        for width in [70, 50, 30] {
            let text = super::log_legend(width);
            assert!(text.contains("Esc back"), "{text}");
            assert!(text.chars().count() <= width.into() || width < 32, "{text}");
        }
    }

    #[test]
    fn the_legend_at_80_columns_keeps_the_screens_the_web_ui_help_and_quit() {
        assert_eq!(
            list_footer(80),
            "⏎ open  s schedule  v variables  c connections  W web UI  # tags  ? help  q quit"
        );
    }
}
