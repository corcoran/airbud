//! The DAG list's filter: `/` and the keys typed into its box.

use crate::handlers::keyboard::move_cursor;
use crate::logic::cursor::Step;
use crate::model::Model;
use crate::model::search::BoxKey;

/// `/` on the DAG list.
pub fn open(model: &mut Model) {
    model.ui.dag_search_return = model.selected_row().map(|r| r.key().to_string());
    model.ui.dag_search.open();
}

/// What a key typed into the filter's box did. A change puts the cursor on
/// the best match. A cancel puts it back where `/` found it.
pub fn key(model: &mut Model, result: BoxKey) {
    match result {
        BoxKey::Changed => {
            *model.nav.list_mut().0 = 0;
            model.ui.selected_dag = model.selected_row().map(|r| r.key().to_string());
        }
        BoxKey::Cancel => model.ui.selected_dag = model.ui.dag_search_return.clone(),
        BoxKey::Up => move_cursor(model, Step::Up),
        BoxKey::Down => move_cursor(model, Step::Down),
        BoxKey::Keep | BoxKey::Ignored => {}
    }
    model.sync_list_selection();
}

/// Turns a kept filter off. The cursor stays on its row.
pub fn clear(model: &mut Model) {
    model.ui.selected_dag = model.selected_row().map(|r| r.key().to_string());
    model.ui.dag_search.clear();
    model.sync_list_selection();
}

#[cfg(test)]
mod tests {
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

    use crate::airflow::types::Dag;
    use crate::config::Config;
    use crate::handlers::keyboard::{KeyOutcome, handle_key};
    use crate::handlers::responses::apply;
    use crate::logic::dag_list::DagGroup;
    use crate::logic::dag_list::ListFilter;
    use crate::model::{Model, Screen, Tab};
    use crate::services::instance::{Response, ResponseBody};

    fn dag(id: &str, tags: &[&str], paused: bool) -> Dag {
        serde_json::from_value(serde_json::json!({
            "dag_id": id, "is_paused": paused, "fileloc": format!("/{id}.py"), "file_token": "t",
            "tags": tags.iter().map(|t| serde_json::json!({"name": t})).collect::<Vec<_>>(),
        }))
        .unwrap()
    }

    fn dags() -> Vec<Dag> {
        vec![
            dag("address_geocoding", &["geo"], false),
            dag("parse_rollup_into_csv_export", &["dwh"], false),
            dag("price_data_5_mins", &["pricing"], false),
            dag("price_projected", &["pricing"], false),
            dag("weather_sync", &["weather"], true),
        ]
    }

    /// Instance `a` with a loaded list in name order. `b` has none yet.
    fn loaded() -> Model {
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n  - name: b\n    kind: airflow\n    url: http://b\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, crate::logic::zone::Tz::UTC);
        m.instances[0].dags = dags();
        m.instances[0].last_refreshed = Some(m.now);
        m.sync_list_selection();
        m
    }

    fn press(m: &mut Model, code: KeyCode) -> KeyOutcome {
        handle_key(m, KeyEvent::new(code, KeyModifiers::NONE))
    }

    fn type_str(m: &mut Model, text: &str) {
        for c in text.chars() {
            assert_eq!(press(m, KeyCode::Char(c)), KeyOutcome::Continue, "{c}");
        }
    }

    fn kept(m: &mut Model, text: &str) {
        press(m, KeyCode::Char('/'));
        type_str(m, text);
        press(m, KeyCode::Enter);
    }

    fn keys(m: &Model) -> Vec<String> {
        m.dag_rows()
            .into_iter()
            .flat_map(|(_, rows)| rows.into_iter().map(|r| r.key().to_string()))
            .collect()
    }

    fn groups(m: &Model) -> Vec<DagGroup> {
        m.dag_rows().into_iter().map(|(g, _)| g).collect()
    }

    fn selected(m: &Model) -> Option<String> {
        m.selected_dag_id()
    }

    #[test]
    fn slash_opens_and_app_keys_become_text() {
        let mut m = loaded();
        press(&mut m, KeyCode::Char('/'));
        assert!(m.ui.dag_search.typing);
        type_str(&mut m, "q1?gjk");
        assert_eq!(m.ui.dag_search.text, "q1?gjk");
        assert_eq!(m.nav.tab(), Tab::Dags);
        assert!(matches!(m.nav.current(), Screen::DagList { .. }));
        assert!(!m.ui.pending_g);
    }

    #[test]
    fn capital_r_and_p_typed_into_the_filter_are_text() {
        let mut m = loaded();
        press(&mut m, KeyCode::Char('/'));
        type_str(&mut m, "RP");
        assert_eq!(m.ui.dag_search.text, "RP");
        assert_eq!(m.nav.list().1, ListFilter::default());
    }

    #[test]
    fn typing_ranks_and_puts_the_cursor_on_the_best_match() {
        let mut m = loaded();
        press(&mut m, KeyCode::End);
        assert_eq!(selected(&m).as_deref(), Some("weather_sync"));
        press(&mut m, KeyCode::Char('/'));
        type_str(&mut m, "price");
        assert_eq!(
            keys(&m),
            [
                "price_data_5_mins",
                "price_projected",
                "parse_rollup_into_csv_export"
            ]
        );
        assert_eq!(groups(&m), [DagGroup::Matches]);
        assert_eq!(selected(&m).as_deref(), Some("price_data_5_mins"));
        assert_eq!(m.nav.list().0, 0);
        type_str(&mut m, "_p");
        assert_eq!(keys(&m), ["price_projected"]);
        assert_eq!(selected(&m).as_deref(), Some("price_projected"));
    }

    #[test]
    fn arrows_move_while_typing() {
        let mut m = loaded();
        press(&mut m, KeyCode::Char('/'));
        type_str(&mut m, "price");
        press(&mut m, KeyCode::Down);
        assert_eq!(selected(&m).as_deref(), Some("price_projected"));
        assert_eq!(m.selected, 0, "Down did not switch instance");
        assert!(m.ui.dag_search.typing);
        press(&mut m, KeyCode::Up);
        assert_eq!(selected(&m).as_deref(), Some("price_data_5_mins"));
        assert_eq!(m.ui.dag_search.text, "price");
    }

    #[test]
    fn enter_keeps_then_enter_opens_the_dag() {
        let mut m = loaded();
        kept(&mut m, "proj");
        assert!(m.ui.dag_search.is_kept());
        assert!(matches!(m.nav.base(), Screen::DagList { .. }));
        assert_eq!(keys(&m), ["price_projected"]);
        press(&mut m, KeyCode::Enter);
        assert!(
            matches!(m.nav.base(), Screen::DagDetails { dag_id, .. } if dag_id == "price_projected"),
            "{:?}",
            m.nav.base()
        );
    }

    #[test]
    fn esc_while_typing_restores_the_previous_filter_and_dag() {
        let mut m = loaded();
        kept(&mut m, "price");
        press(&mut m, KeyCode::Down);
        assert_eq!(selected(&m).as_deref(), Some("price_projected"));
        press(&mut m, KeyCode::Char('/'));
        type_str(&mut m, "x");
        assert_eq!(m.ui.dag_search.text, "pricex");
        assert_eq!(press(&mut m, KeyCode::Esc), KeyOutcome::Continue);
        assert_eq!(m.ui.dag_search.text, "price");
        assert!(m.ui.dag_search.is_kept());
        assert_eq!(selected(&m).as_deref(), Some("price_projected"));
    }

    #[test]
    fn esc_clears_the_filter_then_the_tag_then_quits() {
        let mut m = loaded();
        m.tags.pick("pricing");
        m.sync_list_selection();
        kept(&mut m, "proj");
        assert_eq!(press(&mut m, KeyCode::Esc), KeyOutcome::Continue);
        assert_eq!(m.ui.dag_search.text, "");
        assert_eq!(m.tags.filter.as_deref(), Some("pricing"));
        assert_eq!(keys(&m), ["price_data_5_mins", "price_projected"]);
        assert_eq!(selected(&m).as_deref(), Some("price_projected"));
        assert_eq!(press(&mut m, KeyCode::Esc), KeyOutcome::Continue);
        assert_eq!(m.tags.filter, None);
        assert_eq!(selected(&m).as_deref(), Some("price_projected"));
        assert_eq!(press(&mut m, KeyCode::Esc), KeyOutcome::Quit);
    }

    #[test]
    fn the_filter_survives_opening_a_dag_and_coming_back() {
        let mut m = loaded();
        kept(&mut m, "price");
        press(&mut m, KeyCode::Down);
        press(&mut m, KeyCode::Enter);
        assert!(matches!(m.nav.base(), Screen::DagDetails { .. }));
        press(&mut m, KeyCode::Esc);
        assert!(m.ui.dag_search.is_kept());
        assert_eq!(m.ui.dag_search.text, "price");
        assert_eq!(groups(&m), [DagGroup::Matches]);
        assert_eq!(selected(&m).as_deref(), Some("price_projected"));
    }

    #[test]
    fn the_filter_survives_another_tab() {
        let mut m = loaded();
        kept(&mut m, "price");
        press(&mut m, KeyCode::Char('2'));
        assert_eq!(m.nav.tab(), Tab::Schedule);
        press(&mut m, KeyCode::Char('1'));
        assert_eq!(m.nav.tab(), Tab::Dags);
        assert_eq!(m.ui.dag_search.text, "price");
        assert_eq!(groups(&m), [DagGroup::Matches]);
    }

    #[test]
    fn switching_instance_clears_the_filter() {
        let mut m = loaded();
        kept(&mut m, "price");
        press(&mut m, KeyCode::Char('i'));
        assert_eq!(m.selected, 1);
        assert_eq!(m.ui.dag_search, Default::default());
        assert_eq!(m.ui.dag_search_return, None);
    }

    #[test]
    fn a_refresh_while_typing_keeps_the_ranking() {
        let refresh = |m: &mut Model| {
            apply(
                m,
                Response {
                    instance: 0,
                    body: ResponseBody::DagList {
                        dags: dags(),
                        import_errors: vec![],
                    },
                },
            );
        };
        let mut m = loaded();
        press(&mut m, KeyCode::Char('/'));
        type_str(&mut m, "price");
        refresh(&mut m);
        assert!(m.ui.dag_search.typing);
        assert_eq!(groups(&m), [DagGroup::Matches]);
        assert_eq!(keys(&m)[0], "price_data_5_mins");
        assert_eq!(m.nav.list().0, 0);
        press(&mut m, KeyCode::Down);
        refresh(&mut m);
        assert_eq!(selected(&m).as_deref(), Some("price_projected"));
        assert_eq!(keys(&m).len(), 3);
    }

    #[test]
    fn slash_does_nothing_on_the_startup_panel() {
        let mut m = loaded();
        m.ui.startup_forced = true;
        press(&mut m, KeyCode::Char('/'));
        assert!(!m.ui.dag_search.typing);
        assert_eq!(m.typing_in(), None);
        m.ui.startup_forced = false;
        m.instances[0].last_refreshed = None;
        press(&mut m, KeyCode::Char('/'));
        assert!(!m.ui.dag_search.typing);
    }
}
