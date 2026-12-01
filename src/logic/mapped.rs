//! The rows of a mapped task's instance list, and the label that tells each
//! instance apart.

use std::collections::{BTreeMap, HashMap, HashSet};

use chrono::{DateTime, Utc};
use serde_json::Value;

use crate::airflow::types::{TaskInstance, TiState};
use crate::logic::format::short_duration;
use crate::logic::secrets::should_hide;

/// One row of the instance list.
#[derive(Debug, Clone, PartialEq)]
pub struct InstanceRow {
    pub map_index: i64,
    pub state: TiState,
    /// `5s`, or `—` when the instance has not started.
    pub duration: String,
    pub label: Option<String>,
}

/// The rows of `tis`, by map index, with their labels from `labels` (by map index).
pub fn instance_rows(
    tis: &[&TaskInstance],
    labels: &HashMap<i64, String>,
    now: DateTime<Utc>,
) -> Vec<InstanceRow> {
    let mut rows: Vec<InstanceRow> = tis
        .iter()
        .map(|t| InstanceRow {
            map_index: t.map_index,
            state: t.state.clone(),
            duration: seconds(t, now).map_or_else(|| "—".into(), short_duration),
            label: labels.get(&t.map_index).cloned(),
        })
        .collect();
    rows.sort_by_key(|r| r.map_index);
    rows
}

/// The labels of `tis` by map index, for the instances that have one.
pub fn label_map(tis: &[TaskInstance]) -> HashMap<i64, String> {
    tis.iter()
        .zip(instance_labels(tis))
        .filter_map(|(t, label)| Some((t.map_index, label?)))
        .collect()
}

/// How long the instance ran. A running one counts up to `now`.
fn seconds(t: &TaskInstance, now: DateTime<Utc>) -> Option<f64> {
    t.duration.or_else(|| {
        let end = t
            .end_date
            .or_else(|| (t.state == TiState::Running).then_some(now))?;
        Some((end - t.start_date?).num_milliseconds().max(0) as f64 / 1000.0)
    })
}

/// A label for each of `tis`, in the same order: the `rendered_map_index`
/// Airflow rendered for it, else the rendered inputs whose values differ
/// between the instances, as `name=value, name=value`. Only instances with
/// rendered fields are compared, so one alone, or one that has not started,
/// gets no label from its inputs.
pub fn instance_labels(tis: &[TaskInstance]) -> Vec<Option<String>> {
    let leaves: Vec<Option<Vec<(Path, &Value)>>> = tis
        .iter()
        .map(|t| match &t.rendered_fields {
            Some(v @ Value::Object(map)) if !map.is_empty() => {
                let mut out = Vec::new();
                flatten(v, &mut Vec::new(), &mut out);
                Some(out)
            }
            _ => None,
        })
        .collect();
    let differing = differing_paths(&leaves);
    tis.iter()
        .zip(&leaves)
        .map(|(t, leaves)| {
            if let Some(name) = t.rendered_map_index.as_deref().map(one_line)
                && !name.is_empty()
            {
                return Some(name);
            }
            let parts: Vec<String> = leaves
                .iter()
                .flatten()
                .filter(|(path, value)| differing.contains(path) && shown(path, value))
                .map(|(path, value)| format!("{}={}", name_of(path), text_of(value)))
                .collect();
            (!parts.is_empty()).then(|| one_line(&parts.join(", ")))
        })
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Step {
    Key(String),
    Index(usize),
}

type Path = Vec<Step>;

/// The leaves of `v` with their paths. An empty object or array is a leaf.
fn flatten<'a>(v: &'a Value, path: &mut Path, out: &mut Vec<(Path, &'a Value)>) {
    match v {
        Value::Object(map) if !map.is_empty() => {
            for (k, child) in map {
                path.push(Step::Key(k.clone()));
                flatten(child, path, out);
                path.pop();
            }
        }
        Value::Array(items) if !items.is_empty() => {
            for (i, child) in items.iter().enumerate() {
                path.push(Step::Index(i));
                flatten(child, path, out);
                path.pop();
            }
        }
        leaf => out.push((path.clone(), leaf)),
    }
}

/// Paths whose value is not the same in every instance that has fields.
/// A path some of them lack counts as differing.
fn differing_paths(leaves: &[Option<Vec<(Path, &Value)>>]) -> HashSet<Path> {
    let with_fields: Vec<BTreeMap<&Path, &Value>> = leaves
        .iter()
        .flatten()
        .map(|l| l.iter().map(|(p, v)| (p, *v)).collect())
        .collect();
    if with_fields.len() < 2 {
        return HashSet::new();
    }
    let all: HashSet<&Path> = with_fields.iter().flat_map(|m| m.keys().copied()).collect();
    all.into_iter()
        .filter(|path| {
            let first = with_fields[0].get(path);
            with_fields.iter().any(|m| m.get(path) != first)
        })
        .cloned()
        .collect()
}

/// A secret-looking key anywhere on the path, or a value Airflow masked, is not shown.
fn shown(path: &Path, value: &Value) -> bool {
    let secret = path
        .iter()
        .any(|s| matches!(s, Step::Key(k) if should_hide(k)));
    !secret && value.as_str() != Some("***")
}

/// The path's last key, with the indexes after it: `item`, `op_args[0]`.
fn name_of(path: &Path) -> String {
    let at = path
        .iter()
        .rposition(|s| matches!(s, Step::Key(_)))
        .unwrap_or(0);
    path[at..]
        .iter()
        .map(|s| match s {
            Step::Key(k) => k.clone(),
            Step::Index(i) => format!("[{i}]"),
        })
        .collect()
}

/// `text` with each run of whitespace and control characters made one space,
/// since a label is drawn on one line.
fn one_line(text: &str) -> String {
    text.split(|c: char| c.is_whitespace() || c.is_control())
        .filter(|piece| !piece.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

fn text_of(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::airflow::types::{TaskInstance, TiState};
    use chrono::{TimeZone, Utc};
    use serde_json::json;

    fn ti(map_index: i64, extra: serde_json::Value) -> TaskInstance {
        let mut v = json!({
            "dag_id": "d", "dag_run_id": "r", "task_id": "t", "map_index": map_index,
            "state": "success", "try_number": 1,
        });
        v.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        serde_json::from_value(v).unwrap()
    }

    #[test]
    fn rendered_map_index_wins() {
        let tis = [
            ti(
                0,
                json!({"rendered_map_index": "site-A", "rendered_fields": {"op_kwargs": {"item": 1}}}),
            ),
            ti(
                1,
                json!({"rendered_map_index": "", "rendered_fields": {"op_kwargs": {"item": 2}}}),
            ),
        ];
        assert_eq!(
            instance_labels(&tis),
            [Some("site-A".into()), Some("item=2".into())]
        );
    }

    #[test]
    fn only_the_inputs_that_differ_make_the_label() {
        let f = |i: i64| json!({"rendered_fields": {"op_args": [], "op_kwargs": {"item": i, "mode": "x"}, "templates_dict": null}});
        let tis = [ti(0, f(1)), ti(1, f(2)), ti(2, f(3))];
        assert_eq!(
            instance_labels(&tis),
            [
                Some("item=1".into()),
                Some("item=2".into()),
                Some("item=3".into())
            ]
        );
    }

    #[test]
    fn nested_keys_use_the_last_key_and_strings_lose_their_quotes() {
        let f = |id: &str| json!({"rendered_fields": {"op_kwargs": {"site": {"id": id, "region": "eu"}}}});
        assert_eq!(
            instance_labels(&[ti(0, f("A1")), ti(1, f("B2"))])[0].as_deref(),
            Some("id=A1")
        );
    }

    #[test]
    fn array_elements_are_named_by_parent_and_index() {
        let f = |v: i64| json!({"rendered_fields": {"op_args": [v, "same"]}});
        assert_eq!(
            instance_labels(&[ti(0, f(1)), ti(1, f(2))])[1].as_deref(),
            Some("op_args[0]=2")
        );
    }

    #[test]
    fn several_differing_inputs_join_with_commas() {
        let f =
            |s: &str, r: &str| json!({"rendered_fields": {"op_kwargs": {"site": s, "region": r}}});
        let labels = instance_labels(&[ti(0, f("A", "eu")), ti(1, f("B", "us"))]);
        // Keys come in serde_json's order, which is by name
        assert_eq!(labels[0].as_deref(), Some("region=eu, site=A"));
    }

    #[test]
    fn secret_keys_are_left_out() {
        let f =
            |i: i64, k: &str| json!({"rendered_fields": {"op_kwargs": {"item": i, "api_key": k}}});
        assert_eq!(
            instance_labels(&[ti(0, f(1, "a")), ti(1, f(2, "b"))])[0].as_deref(),
            Some("item=1")
        );
    }

    #[test]
    fn masked_values_are_left_out() {
        let f = |i: i64, v: &str| json!({"rendered_fields": {"op_kwargs": {"item": i, "conn": v}}});
        assert_eq!(
            instance_labels(&[ti(0, f(1, "***")), ti(1, f(2, "x"))])[0].as_deref(),
            Some("item=1")
        );
    }

    #[test]
    fn no_label_without_fields_or_with_one_instance() {
        assert_eq!(
            instance_labels(&[ti(0, json!({})), ti(1, json!({}))]),
            [None, None]
        );
        assert_eq!(
            instance_labels(&[ti(
                0,
                json!({"rendered_fields": {"op_kwargs": {"item": 1}}})
            )]),
            [None]
        );
    }

    #[test]
    fn instances_without_fields_are_left_out_of_the_comparison() {
        let f = |i: i64| json!({"rendered_fields": {"op_kwargs": {"item": i}}});
        let labels = instance_labels(&[ti(0, f(1)), ti(1, json!({})), ti(2, f(3))]);
        assert_eq!(labels, [Some("item=1".into()), None, Some("item=3".into())]);
    }

    #[test]
    fn line_breaks_and_tabs_in_a_label_become_single_spaces() {
        let f = |c: &str| json!({"rendered_fields": {"bash_command": c}});
        let labels = instance_labels(&[
            ti(0, f("echo a\n  echo b")),
            ti(1, f("echo c\techo d\r\n")),
            ti(2, json!({"rendered_map_index": "site\nA"})),
        ]);
        assert_eq!(
            labels,
            [
                Some("bash_command=echo a echo b".into()),
                Some("bash_command=echo c echo d".into()),
                Some("site A".into())
            ]
        );
    }

    #[test]
    fn instances_with_empty_fields_are_left_out_of_the_comparison() {
        // Airflow sends `{}` for an instance that has not started
        let f = |i: i64| json!({"rendered_fields": {"op_kwargs": {"item": i}}});
        let labels = instance_labels(&[
            ti(0, f(1)),
            ti(1, json!({"rendered_fields": {}})),
            ti(2, f(3)),
        ]);
        assert_eq!(labels, [Some("item=1".into()), None, Some("item=3".into())]);
    }

    #[test]
    fn rows_are_sorted_and_carry_duration_and_label() {
        let now = Utc.with_ymd_and_hms(2026, 11, 28, 9, 0, 10).unwrap();
        let tis = [
            ti(
                1,
                json!({"state": "running", "start_date": "2026-11-28T09:00:00Z", "rendered_fields": {"op_kwargs": {"item": 2}}}),
            ),
            ti(
                0,
                json!({"duration": 5.0, "rendered_fields": {"op_kwargs": {"item": 1}}}),
            ),
        ];
        let refs: Vec<&TaskInstance> = tis.iter().collect();
        let rows = instance_rows(&refs, &label_map(&tis), now);
        assert_eq!(rows.iter().map(|r| r.map_index).collect::<Vec<_>>(), [0, 1]);
        assert_eq!(
            (rows[0].duration.as_str(), rows[0].label.as_deref()),
            ("5s", Some("item=1"))
        );
        assert_eq!(
            (rows[1].duration.as_str(), &rows[1].state),
            ("10s", &TiState::Running)
        );
    }
}
