use std::collections::HashMap;

use regex::Regex;

use crate::airflow::types::Dag;

/// DAG ids or globs with their tags.
pub type Entries = Vec<(String, Vec<String>)>;

/// The user's own tags from `tags.yaml`. Keys are DAG ids or globs, in file order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LocalTags {
    /// Applies to every instance.
    pub all: Entries,
    /// Instance name, then its keys. Applies to that instance only.
    pub per_instance: Vec<(String, Entries)>,
}

impl LocalTags {
    /// The tags `all` gives to exactly this DAG id. Globs don't count.
    pub fn exact(&self, dag_id: &str) -> Vec<String> {
        self.all
            .iter()
            .find(|(key, _)| key == dag_id)
            .map(|(_, tags)| tags.clone())
            .unwrap_or_default()
    }

    /// Replaces the tags `all` gives to this DAG id. No tags removes the entry.
    pub fn set_exact(&mut self, dag_id: &str, tags: Vec<String>) {
        let at = self.all.iter().position(|(key, _)| key == dag_id);
        match (at, tags.is_empty()) {
            (Some(i), true) => {
                self.all.remove(i);
            }
            (Some(i), false) => self.all[i].1 = tags,
            (None, false) => self.all.push((dag_id.to_string(), tags)),
            (None, true) => {}
        }
    }
}

/// Reads the parsed YAML of `tags.yaml`. An empty file is `null` and gives no tags.
/// Keys come back sorted: the parsed form does not keep the file's order.
pub fn parse_local_tags(v: &serde_json::Value) -> anyhow::Result<LocalTags> {
    let mut out = LocalTags::default();
    let map = match v {
        serde_json::Value::Null => return Ok(out),
        serde_json::Value::Object(map) => map,
        _ => anyhow::bail!("tags.yaml must be a mapping of `all` and instance names to DAG ids"),
    };
    for (section, value) in map {
        let entries = parse_entries(section, value)?;
        if section == "all" {
            out.all = entries;
        } else {
            out.per_instance.push((section.clone(), entries));
        }
    }
    Ok(out)
}

fn parse_entries(section: &str, value: &serde_json::Value) -> anyhow::Result<Entries> {
    let map = match value {
        serde_json::Value::Null => return Ok(Vec::new()),
        serde_json::Value::Object(map) => map,
        _ => anyhow::bail!("`{section}` in tags.yaml must map DAG ids to lists of tags"),
    };
    map.iter()
        .map(|(key, tags)| {
            let tags = match tags {
                serde_json::Value::String(one) => vec![one.clone()],
                serde_json::Value::Array(items) => items
                    .iter()
                    .map(|t| match t {
                        serde_json::Value::String(s) => Ok(s.clone()),
                        serde_json::Value::Number(_) | serde_json::Value::Bool(_) => {
                            Ok(t.to_string())
                        }
                        _ => anyhow::bail!("`{key}` in `{section}` must list tags as text"),
                    })
                    .collect::<anyhow::Result<Vec<_>>>()?,
                _ => anyhow::bail!("`{key}` in `{section}` must be a list of tags"),
            };
            Ok((key.clone(), tags))
        })
        .collect()
}

const HEADER: &str = "# Written by airbud. airbud does not keep comments in this file.\n";

pub fn render_local_tags(t: &LocalTags) -> String {
    let mut out = String::from(HEADER);
    render_section(&mut out, "all", &t.all);
    for (name, entries) in &t.per_instance {
        render_section(&mut out, name, entries);
    }
    out
}

fn render_section(out: &mut String, name: &str, entries: &Entries) {
    out.push_str(&format!("{}:\n", scalar(name)));
    for (key, tags) in entries {
        let tags: Vec<String> = tags.iter().map(|t| scalar(t)).collect();
        out.push_str(&format!("  {}: [{}]\n", scalar(key), tags.join(", ")));
    }
}

/// Plain when a YAML reader can't mistake it for anything else, double-quoted otherwise.
fn scalar(s: &str) -> String {
    let mut chars = s.chars();
    let plain = chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
        && !matches!(
            s.to_ascii_lowercase().as_str(),
            "true" | "false" | "null" | "yes" | "no" | "on" | "off" | "y" | "n"
        );
    if plain {
        return s.to_string();
    }
    let mut quoted = String::from("\"");
    for c in s.chars() {
        match c {
            '"' => quoted.push_str("\\\""),
            '\\' => quoted.push_str("\\\\"),
            c if c.is_control() => quoted.push_str(&format!("\\u{:04x}", c as u32)),
            c => quoted.push(c),
        }
    }
    quoted.push('"');
    quoted
}

/// Every tag of every DAG on one instance, merged and with hidden tags left out.
#[derive(Debug, Clone, Default)]
pub struct TagIndex {
    /// Lowercase tags of each DAG.
    by_dag: HashMap<String, Vec<String>>,
    /// The lowercase tags each DAG has from its own file, sorted.
    airflow_by_dag: HashMap<String, Vec<String>>,
    /// Lowercase tag to the spelling shown.
    labels: HashMap<String, String>,
    counts: HashMap<String, usize>,
}

impl TagIndex {
    pub fn build(
        dags: &[Dag],
        local: &LocalTags,
        instance: &str,
        hide: &[String],
        hide_matching: Option<&Regex>,
    ) -> TagIndex {
        let hide: Vec<String> = hide.iter().map(|t| t.to_lowercase()).collect();
        let rules: Vec<(Rule, &[String])> = local
            .all
            .iter()
            .chain(
                local
                    .per_instance
                    .iter()
                    .filter(|(name, _)| name == instance)
                    .flat_map(|(_, entries)| entries),
            )
            .map(|(key, tags)| (Rule::new(key), tags.as_slice()))
            .collect();
        let hidden = |name: &str| {
            hide.contains(&name.to_lowercase()) || hide_matching.is_some_and(|re| re.is_match(name))
        };

        let mut by_dag = HashMap::new();
        let mut airflow_by_dag = HashMap::new();
        let mut spellings: HashMap<String, HashMap<String, usize>> = HashMap::new();
        for dag in dags {
            // Airflow's names come first, so `keys` holds them before any local one
            let from_file = dag.tags.len();
            let names = dag
                .tags
                .iter()
                .map(|t| t.name.as_str())
                .chain(
                    rules
                        .iter()
                        .filter(|(rule, _)| rule.matches(&dag.dag_id))
                        .flat_map(|(_, tags)| tags.iter().map(String::as_str)),
                )
                .enumerate()
                .filter(|(_, name)| !name.is_empty() && !hidden(name));
            let mut keys: Vec<String> = Vec::new();
            let mut airflow: Vec<String> = Vec::new();
            for (at, name) in names {
                let key = name.to_lowercase();
                if keys.contains(&key) {
                    continue;
                }
                *spellings
                    .entry(key.clone())
                    .or_default()
                    .entry(name.to_string())
                    .or_default() += 1;
                if at < from_file {
                    airflow.push(key.clone());
                }
                keys.push(key);
            }
            keys.sort();
            airflow.sort();
            by_dag.insert(dag.dag_id.clone(), keys);
            airflow_by_dag.insert(dag.dag_id.clone(), airflow);
        }

        let mut labels = HashMap::new();
        let mut counts = HashMap::new();
        for (key, seen) in spellings {
            let mut seen: Vec<_> = seen.into_iter().collect();
            seen.sort_by(|(a, na), (b, nb)| {
                nb.cmp(na)
                    .then_with(|| (*b == key).cmp(&(*a == key)))
                    .then_with(|| a.cmp(b))
            });
            counts.insert(key.clone(), seen.iter().map(|(_, n)| n).sum());
            labels.insert(key, seen.remove(0).0);
        }
        TagIndex {
            by_dag,
            airflow_by_dag,
            labels,
            counts,
        }
    }

    /// The tag exists and no DAG has it from its own file.
    pub fn is_local(&self, label: &str) -> bool {
        let key = label.to_lowercase();
        self.labels.contains_key(&key) && !self.airflow_by_dag.values().any(|t| t.contains(&key))
    }

    /// The DAG has the tag, and not from its own file.
    pub fn is_local_on(&self, dag_id: &str, label: &str) -> bool {
        let key = label.to_lowercase();
        self.has(dag_id, &key)
            && !self
                .airflow_by_dag
                .get(dag_id)
                .is_some_and(|t| t.contains(&key))
    }

    /// The labels of the tags the DAG has from its own file, hidden ones left out.
    pub fn airflow_tags_for(&self, dag_id: &str) -> Vec<String> {
        self.airflow_by_dag
            .get(dag_id)
            .into_iter()
            .flatten()
            .map(|key| self.labels[key].clone())
            .collect()
    }

    /// The labels of one DAG's tags, in alphabetical order.
    pub fn tags_for(&self, dag_id: &str) -> Vec<String> {
        self.by_dag
            .get(dag_id)
            .into_iter()
            .flatten()
            .map(|key| self.labels[key].clone())
            .collect()
    }

    /// Labels with their DAG counts: recently used first (newest first in
    /// `recent`), then the most DAGs, then by name.
    pub fn row(&self, recent: &[String]) -> Vec<(String, usize)> {
        let rank = |key: &str| recent.iter().position(|r| r.to_lowercase() == key);
        let mut keys: Vec<&String> = self.labels.keys().collect();
        keys.sort_by(|a, b| {
            let (ra, rb) = (rank(a), rank(b));
            match (ra, rb) {
                (Some(x), Some(y)) => x.cmp(&y),
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => self.counts[*b].cmp(&self.counts[*a]).then_with(|| a.cmp(b)),
            }
        });
        keys.into_iter()
            .map(|key| (self.labels[key].clone(), self.counts[key]))
            .collect()
    }

    pub fn has(&self, dag_id: &str, tag: &str) -> bool {
        let tag = tag.to_lowercase();
        self.by_dag
            .get(dag_id)
            .is_some_and(|keys| keys.contains(&tag))
    }
}

/// A `tags.yaml` key: a DAG id, or a glob such as `isle_*`.
enum Rule {
    Exact(String),
    Glob(String, glob::Pattern),
}

impl Rule {
    fn new(key: &str) -> Rule {
        match glob::Pattern::new(key) {
            Ok(pattern) => Rule::Glob(key.to_string(), pattern),
            Err(_) => Rule::Exact(key.to_string()),
        }
    }

    fn matches(&self, dag_id: &str) -> bool {
        match self {
            Rule::Exact(key) => key == dag_id,
            Rule::Glob(key, pattern) => key == dag_id || pattern.matches(dag_id),
        }
    }
}

/// The tag filter after `step` stops from `current`. The stops are "all" (`None`), then each
/// tag of `row`. Stepping past either end wraps. A `current` that is not in `row` counts as "all".
pub fn cycle(row: &[(String, usize)], current: Option<&str>, step: i32) -> Option<String> {
    let at = current
        .and_then(|c| {
            row.iter()
                .position(|(label, _)| label.to_lowercase() == c.to_lowercase())
        })
        .map_or(0, |i| i + 1);
    let stops = row.len() as i32 + 1;
    let next = (at as i32 + step).rem_euclid(stops) as usize;
    next.checked_sub(1).map(|i| row[i].0.clone())
}

/// Which of `labels` to draw in `width` columns so `selected` is visible. Each label takes
/// its length plus 2 for the gap before it. A `‹` or `›` takes 2 more where labels are cut off.
/// The window starts as far left as it can, so it only scrolls once `selected` runs off the end.
pub fn row_window(
    labels: &[String],
    selected: usize,
    width: usize,
) -> (std::ops::Range<usize>, bool, bool) {
    let cost = |i: usize| labels[i].chars().count() + 2;
    let end_from = |start: usize, room: usize| {
        let mut used = 0;
        let mut end = start;
        while end < labels.len() && used + cost(end) <= room {
            used += cost(end);
            end += 1;
        }
        end
    };
    for start in 0..=selected.min(labels.len().saturating_sub(1)) {
        let room = width.saturating_sub(if start > 0 { 2 } else { 0 });
        let mut end = end_from(start, room);
        if end < labels.len() {
            end = end_from(start, room.saturating_sub(2));
        }
        if end > selected {
            return (start..end, start > 0, end < labels.len());
        }
    }
    let at = selected.min(labels.len().saturating_sub(1));
    (
        at..(at + 1).min(labels.len()),
        at > 0,
        at + 1 < labels.len(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dag(id: &str, tags: &[&str]) -> Dag {
        serde_json::from_value(serde_json::json!({
            "dag_id": id, "is_paused": false, "fileloc": format!("/{id}.py"), "file_token": "t",
            "tags": tags.iter().map(|t| serde_json::json!({"name": t})).collect::<Vec<_>>(),
        }))
        .unwrap()
    }

    fn index(dags: &[Dag], local: &LocalTags, hide: &[&str], re: Option<&str>) -> TagIndex {
        let hide: Vec<String> = hide.iter().map(|s| s.to_string()).collect();
        let re = re.map(|r| Regex::new(r).unwrap());
        TagIndex::build(dags, local, "prod", &hide, re.as_ref())
    }

    fn entries(items: &[(&str, &[&str])]) -> Entries {
        items
            .iter()
            .map(|(k, t)| (k.to_string(), t.iter().map(|s| s.to_string()).collect()))
            .collect()
    }

    #[test]
    fn merges_case_insensitively_with_most_common_spelling() {
        let dags = [
            dag("a", &["ISLE"]),
            dag("b", &["isle"]),
            dag("c", &["isle"]),
            dag("d", &["isle"]),
        ];
        let idx = index(&dags, &LocalTags::default(), &[], None);
        assert_eq!(idx.row(&[]), [("isle".to_string(), 4)]);
        assert_eq!(idx.tags_for("a"), ["isle"]);
        assert!(idx.has("a", "Isle") && idx.has("a", "ISLE"));
    }

    #[test]
    fn a_tie_prefers_the_lowercase_spelling() {
        let dags = [dag("a", &["Prices"]), dag("b", &["prices"])];
        let idx = index(&dags, &LocalTags::default(), &[], None);
        assert_eq!(idx.row(&[]), [("prices".to_string(), 2)]);
        let dags = [dag("a", &["Prices"]), dag("b", &["PRICES"])];
        let idx = index(&dags, &LocalTags::default(), &[], None);
        assert_eq!(idx.row(&[]), [("PRICES".to_string(), 2)]);
    }

    #[test]
    fn hides_listed_and_matching_tags() {
        let dags = [dag("a", &["Production", "isle", "DEMO-12"])];
        let idx = index(
            &dags,
            &LocalTags::default(),
            &["production"],
            Some(r"^DEMO-\d+$"),
        );
        assert_eq!(idx.row(&[]), [("isle".to_string(), 1)]);
        assert_eq!(idx.tags_for("a"), ["isle"]);
        assert!(!idx.has("a", "production"));
    }

    #[test]
    fn glob_local_tags_apply() {
        let local = LocalTags {
            all: entries(&[("isle_*", &["isle"]), ("exact_one", &["mine"])]),
            per_instance: Vec::new(),
        };
        let dags = [
            dag("isle_load", &[]),
            dag("exact_one", &[]),
            dag("other", &[]),
        ];
        let idx = index(&dags, &local, &[], None);
        assert_eq!(idx.tags_for("isle_load"), ["isle"]);
        assert_eq!(idx.tags_for("exact_one"), ["mine"]);
        assert!(idx.tags_for("other").is_empty());
    }

    #[test]
    fn local_and_airflow_tags_merge_without_double_counting() {
        let local = LocalTags {
            all: entries(&[("a", &["ISLE"])]),
            per_instance: Vec::new(),
        };
        let idx = index(&[dag("a", &["isle"])], &local, &[], None);
        assert_eq!(idx.row(&[]), [("isle".to_string(), 1)]);
    }

    fn all(items: &[(&str, &[&str])]) -> LocalTags {
        LocalTags {
            all: entries(items),
            per_instance: Vec::new(),
        }
    }

    #[test]
    fn a_tag_only_tags_yaml_gives_is_local() {
        let dags = [dag("a", &["ops"]), dag("b", &[])];
        let local = all(&[("a", &["mine"]), ("b", &["ops"])]);
        let idx = index(&dags, &local, &[], None);
        assert!(idx.is_local("mine"));
        assert!(idx.is_local("MINE"));
        // Airflow has it on a
        assert!(!idx.is_local("ops"));
        assert!(!idx.is_local("nothing"));
        assert!(idx.is_local_on("a", "mine"));
        assert!(!idx.is_local_on("a", "ops"));
        // Local on b, though Airflow's on a
        assert!(idx.is_local_on("b", "ops"));
        assert!(!idx.is_local_on("b", "mine"));
    }

    #[test]
    fn a_local_tag_the_dag_file_also_has_is_not_local_on_that_dag() {
        let idx = index(&[dag("a", &["mine"])], &all(&[("a", &["Mine"])]), &[], None);
        assert!(!idx.is_local("mine"));
        assert!(!idx.is_local_on("a", "Mine"));
    }

    #[test]
    fn glob_rules_make_local_tags() {
        let idx = index(
            &[dag("isle_load", &[])],
            &all(&[("isle_*", &["isle"])]),
            &[],
            None,
        );
        assert!(idx.is_local_on("isle_load", "isle"));
    }

    #[test]
    fn airflow_tags_for_leaves_out_local_and_hidden_tags() {
        let dags = [dag("a", &["reports", "ops", "production", "DEMO-1"])];
        let idx = index(
            &dags,
            &all(&[("a", &["mine"])]),
            &["production"],
            Some(r"^DEMO-\d+$"),
        );
        assert_eq!(idx.airflow_tags_for("a"), ["ops", "reports"]);
        assert!(idx.airflow_tags_for("missing").is_empty());
    }

    #[test]
    fn instance_local_tags_only_apply_there() {
        let local = LocalTags {
            all: Vec::new(),
            per_instance: vec![("prod".into(), entries(&[("a", &["backup"])]))],
        };
        let dags = [dag("a", &[])];
        assert_eq!(index(&dags, &local, &[], None).tags_for("a"), ["backup"]);
        let other = TagIndex::build(&dags, &local, "staging", &[], None);
        assert!(other.tags_for("a").is_empty());
    }

    #[test]
    fn recent_tags_come_first_in_row() {
        let dags = [
            dag("a", &["big"]),
            dag("b", &["big"]),
            dag("c", &["small"]),
            dag("d", &["tiny"]),
        ];
        let idx = index(&dags, &LocalTags::default(), &[], None);
        let names = |recent: &[&str]| -> Vec<String> {
            let recent: Vec<String> = recent.iter().map(|s| s.to_string()).collect();
            idx.row(&recent).into_iter().map(|(n, _)| n).collect()
        };
        assert_eq!(names(&[]), ["big", "small", "tiny"]);
        assert_eq!(names(&["TINY", "small"]), ["tiny", "small", "big"]);
        assert_eq!(names(&["gone", "tiny"]), ["tiny", "big", "small"]);
    }

    #[test]
    fn render_then_parse_round_trips() {
        let local = LocalTags {
            all: entries(&[
                ("daily_dwh_health_digest", &["mine", "two words"]),
                ("isle_*", &["isle"]),
                ("true", &["yes", "a\"b\\c"]),
            ]),
            per_instance: vec![(
                "production".into(),
                entries(&[("internal_timescaledb_daily_backup", &["backup"])]),
            )],
        };
        let text = render_local_tags(&local);
        assert!(text.contains("\"isle_*\": [isle]"), "{text}");
        let value: serde_json::Value = serde_saphyr::from_str(&text).unwrap();
        assert_eq!(parse_local_tags(&value).unwrap(), local);
    }

    #[test]
    fn render_starts_with_comment_header() {
        assert!(
            render_local_tags(&LocalTags::default())
                .starts_with("# Written by airbud. airbud does not keep comments in this file.\n")
        );
    }

    #[test]
    fn parse_reads_the_spec_example_and_empty_files() {
        let text = "all:\n  \"isle_*\": [isle]\n  daily_dwh_health_digest: [mine]\nproduction:\n  backup_dag: [backup]\n";
        let value: serde_json::Value = serde_saphyr::from_str(text).unwrap();
        let tags = parse_local_tags(&value).unwrap();
        assert_eq!(tags.exact("daily_dwh_health_digest"), ["mine"]);
        assert_eq!(tags.per_instance[0].0, "production");
        assert_eq!(
            parse_local_tags(&serde_json::Value::Null).unwrap(),
            LocalTags::default()
        );
        assert!(parse_local_tags(&serde_json::json!([1])).is_err());
        assert!(parse_local_tags(&serde_json::json!({"all": {"a": {"b": 1}}})).is_err());
    }

    #[test]
    fn set_exact_adds_replaces_and_removes() {
        let mut t = LocalTags::default();
        t.set_exact("a", vec!["x".into()]);
        t.set_exact("a", vec!["y".into()]);
        assert_eq!(t.exact("a"), ["y"]);
        t.set_exact("a", Vec::new());
        assert!(t.all.is_empty());
    }

    fn row_of(names: &[&str]) -> Vec<(String, usize)> {
        names.iter().map(|n| (n.to_string(), 1)).collect()
    }

    #[test]
    fn cycle_visits_all_then_each_tag_and_wraps() {
        let row = row_of(&["ops", "reports"]);
        assert_eq!(cycle(&row, None, 1).as_deref(), Some("ops"));
        assert_eq!(cycle(&row, Some("ops"), 1).as_deref(), Some("reports"));
        assert_eq!(cycle(&row, Some("reports"), 1), None);
        assert_eq!(cycle(&row, None, -1).as_deref(), Some("reports"));
        assert_eq!(cycle(&row, Some("ops"), -1), None);
        assert_eq!(cycle(&row, Some("REPORTS"), -1).as_deref(), Some("ops"));
        assert_eq!(cycle(&row_of(&[]), None, 1), None);
    }

    #[test]
    fn cycle_from_a_tag_not_in_the_row_starts_at_all() {
        let row = row_of(&["ops"]);
        assert_eq!(cycle(&row, Some("gone"), 1).as_deref(), Some("ops"));
    }

    #[test]
    fn row_window_shows_everything_that_fits() {
        let labels: Vec<String> = ["all", "ops 3"].map(String::from).to_vec();
        assert_eq!(row_window(&labels, 0, 40), (0..2, false, false));
    }

    #[test]
    fn row_window_keeps_the_selected_tag_in_view_with_many_tags() {
        let mut labels = vec!["all".to_string()];
        labels.extend((1..=30).map(|i| format!("{}{} {i}", "t".repeat(i % 18 + 2), i)));
        let width = 80 - 4;
        for selected in 0..labels.len() {
            let (range, left, right) = row_window(&labels, selected, width);
            assert!(range.contains(&selected), "{selected}: {range:?}");
            assert_eq!(left, range.start > 0, "{selected}");
            assert_eq!(right, range.end < labels.len(), "{selected}");
            let used: usize = labels[range.clone()]
                .iter()
                .map(|l| l.chars().count() + 2)
                .sum::<usize>()
                + 2 * usize::from(left)
                + 2 * usize::from(right);
            assert!(used <= width, "{selected}: {used} > {width}");
        }
    }
}
