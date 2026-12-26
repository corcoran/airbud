use ratatui::{
    Frame,
    layout::Rect,
    text::{Line, Span},
    widgets::Paragraph,
};

use crate::logic::keys::{ScreenKind, fit, shown_keys};
use crate::model::search::TypingIn;
use crate::model::{Dialog, Model, Overlay, Screen};
use crate::ui::theme;

/// Rows of keys in the keys box: two when the terminal is tall enough.
pub fn key_rows(terminal_height: u16) -> u16 {
    if terminal_height >= 30 { 2 } else { 1 }
}

pub fn render(f: &mut Frame, area: Rect, model: &Model) {
    let text: std::borrow::Cow<str> = if model.typing_in() == Some(TypingIn::Dags) {
        "⏎ keep  Esc cancel  ↑↓ move  ^U clear".into()
    } else if model.typing_in() == Some(TypingIn::Log) {
        "⏎ keep  Esc cancel  ^U clear".into()
    } else if let Some(overlay) = &model.ui.overlay {
        match overlay {
            Overlay::Rendered { .. } => "↑↓ move  r reveal  Esc close".into(),
            Overlay::Xcom { .. } => "⏎ show value  ↑↓ move  Esc close".into(),
            Overlay::XcomValue { .. } => "↑↓ scroll  r reveal  Esc back".into(),
            Overlay::Events | Overlay::Docs { .. } => "↑↓ scroll  PgUp/PgDn page  Esc close".into(),
        }
    } else if model.error_focused()
        && model.ui.dialog.is_none()
        && matches!(model.nav.current(), Screen::DagDetails { .. })
    {
        if model.ui.vim_mode {
            "↑↓/jk scroll  PgUp/PgDn page  L log  Tab/Esc back".into()
        } else {
            "↑↓ scroll  PgUp/PgDn page  L log  Tab/Esc back".into()
        }
    } else if model.list_focused()
        && model.ui.dialog.is_none()
        && matches!(model.nav.current(), Screen::DagDetails { .. })
    {
        let moves = if model.ui.vim_mode {
            "↑↓/jk move"
        } else {
            "↑↓ move"
        };
        let back = if model.error_target().is_some_and(|t| t.has_error) {
            "Tab error  Esc back"
        } else {
            "Tab/Esc back"
        };
        format!("⏎ pick  {moves}  PgUp/PgDn page  D docs  {back}").into()
    } else if model.focus() == crate::model::ui::BoxFocus::Details
        && model.ui.dialog.is_none()
        && matches!(model.nav.current(), Screen::DagDetails { .. })
    {
        let scroll = if model.ui.vim_mode {
            "↑↓/jk scroll"
        } else {
            "↑↓ scroll"
        };
        let back = if model.error_target().is_some_and(|t| t.has_error) {
            "Tab error  Esc back"
        } else {
            "Tab/Esc back"
        };
        format!("{scroll}  PgUp/PgDn page  D docs  {back}").into()
    } else if let Some(dialog) = &model.ui.dialog {
        match dialog {
            Dialog::Text { .. } => "Esc close  ↑↓ scroll".into(),
            Dialog::TagList { .. } => "⏎ filter  ↑↓ move  Esc close".into(),
            Dialog::Instances { .. } => "⏎ switch  ↑↓ move  Esc close".into(),
            Dialog::TagEdit { input: Some(_), .. } => "⏎ add  Esc cancel".into(),
            Dialog::TagEdit { .. } => "a add  d remove  ↑↓ move  Esc save".into(),
            Dialog::Pause(d) => crate::ui::dialogs::pause_hint(d).trim().to_string().into(),
            Dialog::Trigger(t) => crate::ui::dialogs::trigger_legend(t).into(),
            Dialog::Clear(d) => crate::ui::dialogs::clear_hint(d).trim().to_string().into(),
            Dialog::Mark(d) => crate::ui::dialogs::mark_hint(d).trim().to_string().into(),
            Dialog::VariableEdit(d) => crate::ui::variable_dialogs::variable_hint(d)
                .trim()
                .to_string()
                .into(),
            Dialog::VariableDelete(d) => crate::ui::variable_dialogs::delete_hint(d)
                .trim()
                .to_string()
                .into(),
            Dialog::ConnectionEdit(d) => crate::ui::connection_dialogs::connection_hint(d)
                .trim()
                .to_string()
                .into(),
            Dialog::ConnectionDelete(d) => crate::ui::connection_dialogs::connection_delete_hint(d)
                .trim()
                .to_string()
                .into(),
        }
    } else {
        let kind = ScreenKind::of(model);
        let rows = fit(
            &shown_keys(model),
            &kind.everywhere(),
            area.width,
            area.height,
        );
        let lines: Vec<Line> = rows
            .into_iter()
            .map(|row| {
                let mut spans = Vec::new();
                for (at, (keys, label)) in row.into_iter().enumerate() {
                    if at > 0 {
                        spans.push(Span::raw("  "));
                    }
                    if label.is_empty() {
                        spans.push(Span::styled(keys, theme::SECONDARY));
                    } else {
                        spans.push(Span::raw(keys));
                        spans.push(Span::styled(format!(" {label}"), theme::SECONDARY));
                    }
                }
                Line::from(spans)
            })
            .collect();
        f.render_widget(Paragraph::new(lines), area);
        return;
    };
    f.render_widget(
        Paragraph::new(Line::styled(text.into_owned(), theme::SECONDARY)),
        area,
    );
}

#[cfg(test)]
mod tests {
    use crate::config::Config;
    use crate::logic::keys::{ScreenKind, fit, screen_keys};
    use crate::model::{Model, Tab};
    use crate::ui::testing::render_to_string;

    fn model() -> Model {
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, crate::logic::zone::Tz::UTC);
        m.instances[0].last_refreshed = Some(m.now);
        m
    }

    /// The text of the keys box's rows.
    fn keys_box(m: &Model, width: u16, height: u16) -> Vec<String> {
        let out = render_to_string(width, height, |f| crate::ui::render(f, m));
        crate::ui::testing::keys_box_rows(&out)
    }

    fn joined(m: &Model, width: u16, rows: u16) -> Vec<String> {
        let kind = ScreenKind::of(m);
        fit(
            &screen_keys(kind, m.ui.vim_mode),
            &kind.everywhere(),
            width - 4,
            rows,
        )
        .into_iter()
        .map(|row| {
            row.into_iter()
                .map(|(k, l)| {
                    if l.is_empty() {
                        k.to_string()
                    } else {
                        format!("{k} {l}")
                    }
                })
                .collect::<Vec<_>>()
                .join("  ")
        })
        .collect()
    }

    #[test]
    fn the_details_and_instance_list_keys_name_d_docs_and_d_opens_them() {
        use crate::handlers::keyboard::handle_key;
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let press = |m: &mut Model, code| handle_key(m, KeyEvent::new(code, KeyModifiers::NONE));
        let mut m = crate::ui::testing::details_model();
        m.instances[0]
            .details
            .get_mut("d")
            .unwrap()
            .details
            .as_mut()
            .unwrap()
            .doc_md = Some("# DAG".into());
        press(&mut m, KeyCode::Tab);
        let out = render_to_string(120, 30, |f| crate::ui::render(f, &m));
        assert!(
            out.contains("↑↓ scroll  PgUp/PgDn page  D docs  Tab/Esc back"),
            "{out}"
        );
        press(&mut m, KeyCode::Char('D'));
        assert!(matches!(
            m.ui.overlay,
            Some(crate::model::Overlay::Docs { .. })
        ));
        press(&mut m, KeyCode::Esc);

        // On the mapped task, the details box is its instance list
        press(&mut m, KeyCode::Esc);
        for _ in 0..3 {
            press(&mut m, KeyCode::Down);
        }
        press(&mut m, KeyCode::Tab);
        let out = render_to_string(120, 30, |f| crate::ui::render(f, &m));
        assert!(
            out.contains("⏎ pick  ↑↓ move  PgUp/PgDn page  D docs"),
            "{out}"
        );
        press(&mut m, KeyCode::Char('D'));
        assert!(matches!(
            m.ui.overlay,
            Some(crate::model::Overlay::Docs { .. })
        ));
    }

    #[test]
    fn the_clear_dialog_puts_its_hint_in_the_keys_box() {
        let mut m = model();
        m.ui.dialog = Some(crate::model::Dialog::Clear(crate::model::ui::ClearDialog {
            instance: 0,
            instance_name: "a".into(),
            production: false,
            dag_id: "d".into(),
            run_id: "r".into(),
            run_label: "r".into(),
            task_id: None,
            mapped: false,
            choice: 0,
            asked: None,
            preview: crate::model::ui::Preview::Asking,
            scroll: 0,
            sending: false,
        }));
        let rows = keys_box(&m, 100, 24).join(" ");
        assert!(
            rows.contains("1-2 choose  y or ⏎ clear  Esc cancel"),
            "{rows}"
        );
    }

    #[test]
    fn the_mark_dialog_puts_its_hint_in_the_keys_box() {
        let mut m = model();
        m.ui.dialog = Some(crate::model::Dialog::Mark(crate::model::ui::MarkDialog {
            instance: 0,
            instance_name: "a".into(),
            production: false,
            dag_id: "d".into(),
            run_id: "r".into(),
            run_label: "r".into(),
            run_state: crate::airflow::types::RunState::Failed,
            target: crate::model::ui::MarkTarget::Run,
            choice: 0,
            rows: crate::model::ui::MarkRows::Asking,
            scroll: 0,
            sending: false,
        }));
        let rows = keys_box(&m, 100, 24).join(" ");
        assert!(
            rows.contains("1-2 choose   y or ⏎ mark   Esc cancel"),
            "{rows}"
        );
    }

    #[test]
    fn keys_box_matches_the_table() {
        let mut m = model();
        for vim in [false, true] {
            m.ui.vim_mode = vim;
            for tab in [Tab::Dags, Tab::Schedule, Tab::Variables, Tab::Connections] {
                m.nav.set_tab(tab);
                for (w, h) in [(80, 24), (120, 24), (100, 30)] {
                    let rows = if h >= 30 { 2 } else { 1 };
                    let mut want = joined(&m, w, rows);
                    want.retain(|r| !r.is_empty());
                    assert_eq!(keys_box(&m, w, h), want, "{tab:?} {w}x{h}");
                }
            }
        }
    }

    #[test]
    fn the_log_keys_box_shows_t_tail_only_with_a_tail_command() {
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        for (tail, want) in [
            ("", false),
            ("    tail_command: \"tail {log_path}\"\n", true),
        ] {
            let yaml = format!(
                "instances:\n  - name: demo\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n{tail}"
            );
            let mut m = crate::ui::testing::details_model_for(&yaml);
            if let crate::model::Screen::DagDetails { cursor, .. } = m.nav.base_mut() {
                *cursor = crate::model::GridCursor::Cell { task: 0, run: 0 };
            }
            crate::handlers::keyboard::handle_key(
                &mut m,
                KeyEvent::new(KeyCode::Char('L'), KeyModifiers::NONE),
            );
            let rows = keys_box(&m, 140, 30).join("\n");
            assert_eq!(rows.contains("f follow  t tail"), want, "{rows}");
        }
    }

    #[test]
    fn two_rows_only_when_30_tall() {
        let m = model();
        let rows = |h| {
            let out = render_to_string(80, h, |f| crate::ui::render(f, &m));
            let lines: Vec<&str> = out.lines().collect();
            lines.len() - lines.iter().position(|l| l.starts_with("┌ Keys")).unwrap() - 2
        };
        assert_eq!(rows(29), 1);
        assert_eq!(rows(30), 2);
        assert_eq!(super::key_rows(24), 1);
        assert_eq!(super::key_rows(30), 2);
    }

    #[test]
    fn the_list_keys_keep_the_tabs_help_and_quit_at_80_columns() {
        let rows = keys_box(&model(), 80, 24);
        for key in ["1-4 tabs", "? help", "q quit", "⏎ open"] {
            assert!(rows[0].contains(key), "{rows:?}");
        }
        assert!(rows[0].chars().count() <= 76, "{rows:?}");
    }

    #[test]
    fn the_web_ui_key_survives_80_columns_on_every_tab() {
        let mut m = model();
        for tab in [Tab::Dags, Tab::Schedule, Tab::Variables, Tab::Connections] {
            m.nav.set_tab(tab);
            let rows = keys_box(&m, 80, 24);
            // On the DAG list `p pause`, and on Variables and Connections `a add`, sit before it and take its room at 80 columns.
            let key = match tab {
                Tab::Dags => "p pause",
                Tab::Variables | Tab::Connections => "a add",
                _ => "W web UI",
            };
            assert!(rows[0].contains(key), "{tab:?} {rows:?}");
            if matches!(tab, Tab::Dags | Tab::Variables | Tab::Connections) {
                assert!(keys_box(&m, 100, 24)[0].contains("W web UI"));
            }
        }
    }

    #[test]
    fn the_variables_keys_name_reveal_and_copy() {
        let mut m = model();
        m.nav.set_tab(Tab::Variables);
        let rows = keys_box(&m, 160, 24);
        for key in ["⏎ view", "r reveal", "y copy", "Esc back"] {
            assert!(rows[0].contains(key), "{rows:?}");
        }
        m.nav.set_tab(Tab::Connections);
        let rows = keys_box(&m, 120, 24);
        assert!(
            rows[0].starts_with("⏎ view") && !rows[0].contains("reveal"),
            "{rows:?}"
        );
    }

    #[test]
    fn dag_view_keeps_the_log_key_at_80_columns() {
        let mut m = model();
        m.open_details("daily".into());
        let rows = keys_box(&m, 80, 24);
        assert!(rows[0].starts_with("L log  x clear"), "{rows:?}");
    }

    fn startup_model() -> Model {
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        Model::from_config(&config, crate::logic::zone::Tz::UTC)
    }

    #[test]
    fn the_startup_panel_shows_the_startup_keys_and_no_esc() {
        let rows = keys_box(&startup_model(), 100, 24);
        assert!(
            rows[0].contains("r recheck") && rows[0].contains("S startup"),
            "{rows:?}"
        );
        assert!(
            !rows[0].contains("1-4") && !rows[0].contains("Esc"),
            "{rows:?}"
        );
        assert!(
            rows[0].contains("? help") && rows[0].contains("q quit"),
            "{rows:?}"
        );
    }

    #[test]
    fn the_forced_startup_panel_shows_esc_close() {
        let mut m = model();
        m.ui.startup_forced = true;
        let rows = keys_box(&m, 100, 24);
        assert!(
            rows[0].contains("Esc close") && rows[0].contains("q quit"),
            "{rows:?}"
        );
    }

    #[test]
    fn keys_box_while_typing_in_the_log() {
        use crate::handlers::keyboard::handle_key;
        use crate::model::{GridCursor, Screen};
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let mut m = crate::ui::testing::details_model();
        if let Screen::DagDetails { cursor, .. } = m.nav.base_mut() {
            *cursor = GridCursor::Cell { task: 0, run: 0 };
        }
        for c in ['L', '/'] {
            handle_key(&mut m, KeyEvent::new(KeyCode::Char(c), KeyModifiers::NONE));
        }
        assert_eq!(keys_box(&m, 100, 24), vec!["⏎ keep  Esc cancel  ^U clear"]);
        handle_key(&mut m, KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
        let rows = keys_box(&m, 100, 24);
        assert!(rows[0].starts_with("/ search  n/N next/prev"), "{rows:?}");
    }

    #[test]
    fn keys_box_while_typing_on_dags() {
        use crate::handlers::keyboard::handle_key;
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let mut m = model();
        m.instances[0].dags = vec![
            serde_json::from_value(serde_json::json!({
                "dag_id": "daily", "is_paused": false, "fileloc": "/d.py", "file_token": "t",
            }))
            .unwrap(),
        ];
        for c in ['/', 'd'] {
            handle_key(&mut m, KeyEvent::new(KeyCode::Char(c), KeyModifiers::NONE));
        }
        assert_eq!(
            keys_box(&m, 100, 24),
            vec!["⏎ keep  Esc cancel  ↑↓ move  ^U clear"]
        );
        handle_key(&mut m, KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
        let rows = keys_box(&m, 100, 24);
        assert!(
            rows[0].starts_with("⏎ open  p pause  t trigger  W web UI"),
            "{rows:?}"
        );
    }

    #[test]
    fn esc_does_what_the_startup_hints_say() {
        use crate::handlers::keyboard::{KeyOutcome, handle_key};
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let esc = KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE);
        let mut m = startup_model();
        assert_eq!(handle_key(&mut m, esc), KeyOutcome::Quit);
        let mut m = model();
        m.ui.startup_forced = true;
        assert_eq!(handle_key(&mut m, esc), KeyOutcome::Continue);
        assert!(!m.ui.startup_forced);
    }

    fn read_only_model(read_only: bool) -> Model {
        let mut m = model();
        if read_only {
            m.instances[0].access = crate::model::Access::ReadOnlyConfig;
        }
        m
    }

    #[test]
    fn read_only_hides_t_too() {
        for (read_only, shown) in [(true, false), (false, true)] {
            let mut m = read_only_model(read_only);
            let keys = keys_box(&m, 160, 24).join(" ");
            assert_eq!(keys.contains("t trigger"), shown, "{keys}");
            m.nav.push(crate::model::Screen::Help);
            let out = render_to_string(100, 30, |f| crate::ui::render(f, &m));
            assert_eq!(out.contains("trigger a run of the DAG"), shown, "{out}");
        }
    }

    #[test]
    fn read_only_hides_p_from_the_keys_box_and_help() {
        for (read_only, shown) in [(true, false), (false, true)] {
            let mut m = read_only_model(read_only);
            let keys = keys_box(&m, 120, 24).join(" ");
            assert_eq!(keys.contains("p pause"), shown, "{keys}");
            m.nav.push(crate::model::Screen::Help);
            let out = render_to_string(100, 30, |f| crate::ui::render(f, &m));
            assert_eq!(out.contains("pause or unpause"), shown, "{out}");
        }
    }
}
