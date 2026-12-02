//! Airflow's built-in connection types and a sample extra for each type with one.
//! The data is exported by `demo/export_conn_types.py`.

use std::collections::BTreeSet;
use std::sync::OnceLock;

use serde::Deserialize;

/// A type offered in the picker.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConnType {
    pub id: String,
    pub name: String,
}

/// A type that Airflow registers, with its web UI name.
#[derive(Debug)]
pub struct BuiltIn {
    pub id: &'static str,
    pub name: &'static str,
    pub sample: Option<&'static str>,
}

#[derive(Deserialize)]
struct Raw {
    id: String,
    name: String,
    sample: Option<String>,
}

pub fn built_in() -> &'static [BuiltIn] {
    static TYPES: OnceLock<Vec<BuiltIn>> = OnceLock::new();
    TYPES.get_or_init(|| {
        let raw: Vec<Raw> = serde_json::from_str(include_str!("conn_types.json"))
            .expect("conn_types.json is valid");
        raw.into_iter()
            .map(|r| BuiltIn {
                id: Box::leak(r.id.into_boxed_str()),
                name: Box::leak(r.name.into_boxed_str()),
                sample: r.sample.map(|s| &*Box::leak(s.into_boxed_str())),
            })
            .collect()
    })
}

fn find(conn_type: &str) -> Option<&'static BuiltIn> {
    built_in().iter().find(|b| b.id == conn_type)
}

pub fn sample(conn_type: &str) -> Option<&'static str> {
    find(conn_type).and_then(|b| b.sample)
}

pub fn name_of(conn_type: &str) -> Option<&'static str> {
    find(conn_type).map(|b| b.name)
}

/// The built-in types plus the given ids, sorted by name ignoring case.
/// An id that is not built in uses itself as its name. Empty ids are skipped.
pub fn type_list<'a>(in_use: impl IntoIterator<Item = &'a str>) -> Vec<ConnType> {
    let mut list: Vec<ConnType> = built_in()
        .iter()
        .map(|b| ConnType {
            id: b.id.to_string(),
            name: b.name.to_string(),
        })
        .collect();
    let extra: BTreeSet<&str> = in_use
        .into_iter()
        .filter(|id| !id.is_empty() && find(id).is_none())
        .collect();
    list.extend(extra.into_iter().map(|id| ConnType {
        id: id.to_string(),
        name: id.to_string(),
    }));
    list.sort_by_key(|t| t.name.to_lowercase());
    list
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    fn object(conn_type: &str) -> serde_json::Map<String, Value> {
        let text = sample(conn_type).expect("sample");
        match serde_json::from_str(text).expect("json") {
            Value::Object(map) => map,
            other => panic!("not an object: {other}"),
        }
    }

    #[test]
    fn forty_nine_built_in_types() {
        assert_eq!(built_in().len(), 49);
        assert_eq!(name_of("aws"), Some("Amazon Web Services"));
        assert_eq!(name_of("http"), Some("HTTP"));
    }

    #[test]
    fn web_ui_samples_are_kept() {
        assert_eq!(object("aws")["region_name"], "us-east-1");
    }

    #[test]
    fn generated_samples_hold_every_key() {
        let gcp = object("google_cloud_platform");
        assert!(gcp.contains_key("project") && gcp.contains_key("key_path"));
        let snow = object("snowflake");
        assert!(snow.contains_key("account") && snow.contains_key("warehouse"));
        for b in built_in() {
            if let Some(text) = b.sample {
                assert!(
                    matches!(serde_json::from_str::<Value>(text), Ok(Value::Object(_))),
                    "{}",
                    b.id
                );
            }
        }
    }

    #[test]
    fn samples_merge_form_fields_and_examples() {
        let snow = object("snowflake");
        for key in ["account", "warehouse", "authenticator"] {
            assert!(snow.contains_key(key), "{key}");
        }
        assert!(object("adls").contains_key("tenant_id"));
        assert_eq!(object("aws")["region_name"], "us-east-1");
        let with_sample = built_in().iter().filter(|b| b.sample.is_some()).count();
        assert_eq!(with_sample, 29);
    }

    #[test]
    fn types_without_fields_have_no_sample() {
        assert_eq!(sample("http"), None);
        assert_eq!(sample("postgres"), None);
        assert_eq!(sample("nope"), None);
    }

    #[test]
    fn type_list_adds_types_in_use_and_sorts_by_name() {
        let list = type_list(["custom_x", "aws", ""]);
        assert_eq!(list.len(), 50);
        let custom = ConnType {
            id: "custom_x".into(),
            name: "custom_x".into(),
        };
        assert_eq!(list.iter().filter(|t| **t == custom).count(), 1);
        let names: Vec<String> = list.iter().map(|t| t.name.to_lowercase()).collect();
        let mut sorted = names.clone();
        sorted.sort();
        assert_eq!(names, sorted);
    }
}
