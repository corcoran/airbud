use nucleo_matcher::pattern::{AtomKind, CaseMatching, Normalization, Pattern};
use nucleo_matcher::{Config, Matcher, Utf32Str};

use crate::logic::dag_list::ListRow;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatchField {
    Id,
    DisplayName,
    Description,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowMatch {
    pub field: MatchField,
    /// Positions of the matched letters in that field, sorted, no repeats. They count
    /// grapheme clusters, which equal chars in ASCII text. In other text a highlight
    /// drifts after a cluster of several chars, such as `e` and a combining accent.
    pub positions: Vec<u32>,
}

/// The rows that match `query`, best first. `rows` comes in normal list order,
/// which breaks ties. A broken file matches on its file path, as `Id`. Ids,
/// display names and paths match fuzzily. A description must contain each word
/// as typed, since long text holds almost any letters in order.
pub fn rank(query: &str, rows: Vec<ListRow>) -> Vec<(ListRow, RowMatch)> {
    let fuzzy = Pattern::parse(query, CaseMatching::Smart, Normalization::Smart);
    let mut plain = Pattern::parse(query, CaseMatching::Smart, Normalization::Smart);
    for atom in &mut plain.atoms {
        if atom.kind == AtomKind::Fuzzy {
            atom.kind = AtomKind::Substring;
        }
    }
    let mut matcher = Matcher::new(Config::DEFAULT);
    let mut scored: Vec<(u32, ListRow, RowMatch)> = Vec::new();
    for row in rows {
        let mut best: Option<(u32, RowMatch)> = None;
        let mut try_field = |field: MatchField, text: &str| {
            let pattern = if field == MatchField::Description {
                &plain
            } else {
                &fuzzy
            };
            let mut buf = Vec::new();
            let mut positions = Vec::new();
            let Some(score) =
                pattern.indices(Utf32Str::new(text, &mut buf), &mut matcher, &mut positions)
            else {
                return;
            };
            positions.sort_unstable();
            positions.dedup();
            if best.as_ref().is_none_or(|(b, _)| score > *b) {
                best = Some((score, RowMatch { field, positions }));
            }
        };
        match &row {
            ListRow::Dag(dag) => {
                try_field(MatchField::Id, &dag.dag_id);
                if let Some(name) = &dag.display_name {
                    try_field(MatchField::DisplayName, name);
                }
                if let Some(desc) = &dag.description {
                    try_field(MatchField::Description, desc);
                }
            }
            ListRow::BrokenFile { file, .. } => try_field(MatchField::Id, file),
        }
        if let Some((score, m)) = best {
            scored.push((score, row, m));
        }
    }
    let tier = |m: &RowMatch| u8::from(m.field == MatchField::Description);
    scored.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| tier(&a.2).cmp(&tier(&b.2))));
    scored.into_iter().map(|(_, r, m)| (r, m)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logic::dag_list::{DagGroup, DagRow, ListRow};

    fn dag(id: &str, display: Option<&str>, desc: Option<&str>) -> ListRow {
        ListRow::Dag(DagRow {
            dag_id: id.into(),
            display_name: display.map(Into::into),
            description: desc.map(Into::into),
            group: DagGroup::Other,
            paused: false,
            running: false,
            schedule: String::new(),
            last_run: None,
            recent: Vec::new(),
            next_run: None,
            tags: Vec::new(),
            local_tags: Vec::new(),
            failures_24h: 0,
            import_error: false,
        })
    }

    fn broken(file: &str) -> ListRow {
        ListRow::BrokenFile {
            file: file.into(),
            line: None,
            message: String::new(),
        }
    }

    fn keys(found: &[(ListRow, RowMatch)]) -> Vec<&str> {
        found.iter().map(|(r, _)| r.key()).collect()
    }

    #[test]
    fn a_close_match_beats_scattered_letters() {
        let rows = vec![
            dag("parse_rollup_into_csv_export", None, None),
            dag("price_projected", None, None),
        ];
        assert_eq!(keys(&rank("price", rows))[0], "price_projected");
    }

    #[test]
    fn an_id_beats_a_description_on_a_tie() {
        let rows = vec![
            dag("x_daily", None, Some("weather_sync")),
            dag("weather_sync", None, None),
        ];
        assert_eq!(keys(&rank("weather_sync", rows))[0], "weather_sync");
    }

    #[test]
    fn ties_keep_list_order() {
        let rows = vec![dag("load_b", None, None), dag("load_a", None, None)];
        assert_eq!(keys(&rank("load", rows)), ["load_b", "load_a"]);
    }

    #[test]
    fn case_is_smart() {
        assert!(rank("Price", vec![dag("price_x", None, None)]).is_empty());
        assert_eq!(rank("price", vec![dag("Price_X", None, None)]).len(), 1);
    }

    #[test]
    fn accented_letters_match_their_plain_forms() {
        let found = rank("cafe", vec![dag("menu", None, Some("café"))]);
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].1.field, MatchField::Description);
    }

    #[test]
    fn display_name_counts_only_when_different() {
        let found = rank("nice", vec![dag("ugly_id", Some("Nice Name"), None)]);
        assert_eq!(found[0].1.field, MatchField::DisplayName);
        let found = rank("ugly", vec![dag("ugly_id", Some("Nice Name"), None)]);
        assert_eq!(found[0].1.field, MatchField::Id);
        assert!(rank("zzz", vec![dag("ugly_id", Some("Nice Name"), None)]).is_empty());
    }

    #[test]
    fn a_broken_file_matches_on_its_path() {
        let found = rank("oops", vec![broken("dags/oops.py")]);
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].1.field, MatchField::Id);
    }

    #[test]
    fn positions_point_at_the_matched_letters() {
        let found = rank("prce", vec![dag("price_projected", None, None)]);
        assert_eq!(found[0].1.positions, [0, 1, 3, 4]);
        assert_eq!(found[0].1.field, MatchField::Id);
    }

    #[test]
    fn every_word_must_match() {
        let rows = vec![
            dag("price_data_5_mins", None, None),
            dag("price_projected", None, None),
        ];
        assert_eq!(keys(&rank("price data", rows)), ["price_data_5_mins"]);
    }

    #[test]
    fn a_description_needs_each_word_as_written() {
        let desc = Some("Copies price forecasts to staging");
        assert!(rank("cps", vec![dag("nightly_job", None, desc)]).is_empty());
    }

    #[test]
    fn a_description_matches_words_inside_it() {
        let desc = Some("Copies price forecasts to staging");
        let found = rank("forecast", vec![dag("nightly_job", None, desc)]);
        assert_eq!(found[0].1.field, MatchField::Description);
        assert_eq!(found[0].1.positions, (13..21).collect::<Vec<u32>>());
        assert_eq!(
            rank("stag price", vec![dag("nightly_job", None, desc)]).len(),
            1
        );
    }

    #[test]
    fn ids_stay_fuzzy_when_descriptions_do_not() {
        let found = rank("ngtj", vec![dag("nightly_job", None, Some("ngt j"))]);
        assert_eq!(found[0].1.field, MatchField::Id);
    }

    #[test]
    fn rows_without_a_match_are_left_out() {
        let rows = vec![dag("alpha", None, None), dag("beta", None, None)];
        assert!(rank("zzz", rows).is_empty());
    }
}
