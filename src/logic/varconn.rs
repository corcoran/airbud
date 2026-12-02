//! Text for the variables and connections screens. Everything returned is safe to draw.

use crate::airflow::types::{Connection, Variable};
use crate::logic::secrets::should_hide;
use crate::logic::traceback::sanitize;

/// What stands in for a value the app hides.
pub const HIDDEN: &str = "*** hidden · r reveals";

/// What the connection detail view says for the password. Airflow's API never returns one.
pub const PASSWORD: &str = "can't be read";

/// What stands in for a field with nothing in it.
pub const NONE: &str = "—";

/// One line for a list cell: each line break and the indent after it become
/// one space, and control characters go.
pub fn one_line(text: &str) -> String {
    let joined = text
        .split(['\r', '\n'])
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    sanitize(&joined)
}

/// The lines of a value for the detail view. A JSON object or array is
/// pretty-printed with its keys in the order they were stored; anything else
/// is shown as it is.
pub fn value_lines(text: &str) -> Vec<String> {
    let pretty = serde_json::from_str::<Json>(text)
        .ok()
        .filter(|v| matches!(v, Json::Array(_) | Json::Object(_)))
        .map(|v| {
            let mut out = String::new();
            v.write(&mut out, 0);
            out
        });
    pretty
        .as_deref()
        .unwrap_or(text)
        .lines()
        .map(sanitize)
        .collect()
}

/// The value of a variable as a list cell. `shown` reveals a hidden one.
pub fn variable_cell(variable: &Variable, shown: bool) -> String {
    match &variable.value {
        None => NONE.to_string(),
        Some(_) if should_hide(&variable.key) && !shown => HIDDEN.to_string(),
        Some(value) => one_line(value),
    }
}

/// The body of a variable's detail view.
pub fn variable_lines(variable: &Variable, revealed: bool) -> Vec<String> {
    let Some(value) = &variable.value else {
        return vec!["No value.".to_string()];
    };
    if should_hide(&variable.key) && !revealed {
        return vec![HIDDEN.to_string()];
    }
    match value_lines(value) {
        lines if lines.is_empty() => vec!["(empty)".to_string()],
        lines => lines,
    }
}

/// The fields of a connection's detail view, as `(label, text)` rows. The
/// password is never in Airflow's answer. `extra` is hidden until `revealed`;
/// its lines after the first have an empty label.
pub fn connection_rows(c: &Connection, revealed: bool) -> Vec<(&'static str, String)> {
    let text = |value: &Option<String>| match value.as_deref() {
        Some(v) if !v.is_empty() => one_line(v),
        _ => NONE.to_string(),
    };
    let mut rows = vec![
        ("conn id", one_line(&c.connection_id)),
        ("type", one_line(&c.conn_type)),
        ("host", text(&c.host)),
        (
            "port",
            c.port.map_or_else(|| NONE.to_string(), |p| p.to_string()),
        ),
        ("schema", text(&c.schema)),
        ("login", text(&c.login)),
        ("password", PASSWORD.to_string()),
        ("description", text(&c.description)),
    ];
    match c.extra.as_deref() {
        Some(extra) if !extra.is_empty() && !revealed => rows.push(("extra", HIDDEN.to_string())),
        Some(extra) if !extra.is_empty() => {
            for (i, line) in value_lines(extra).into_iter().enumerate() {
                rows.push((if i == 0 { "extra" } else { "" }, line));
            }
        }
        _ => rows.push(("extra", NONE.to_string())),
    }
    rows
}

/// A parsed JSON value that keeps object keys in the order they were written.
/// `serde_json::Value` would sort them.
enum Json {
    Scalar(String),
    Array(Vec<Json>),
    Object(Vec<(String, Json)>),
}

impl Json {
    fn write(&self, out: &mut String, depth: usize) {
        let indent = |out: &mut String, depth: usize| out.push_str(&"  ".repeat(depth));
        match self {
            Json::Scalar(text) => out.push_str(text),
            Json::Array(items) if items.is_empty() => out.push_str("[]"),
            Json::Object(items) if items.is_empty() => out.push_str("{}"),
            Json::Array(items) => {
                out.push_str("[\n");
                for (i, item) in items.iter().enumerate() {
                    indent(out, depth + 1);
                    item.write(out, depth + 1);
                    out.push_str(if i + 1 < items.len() { ",\n" } else { "\n" });
                }
                indent(out, depth);
                out.push(']');
            }
            Json::Object(items) => {
                out.push_str("{\n");
                for (i, (key, item)) in items.iter().enumerate() {
                    indent(out, depth + 1);
                    out.push_str(&serde_json::Value::from(key.as_str()).to_string());
                    out.push_str(": ");
                    item.write(out, depth + 1);
                    out.push_str(if i + 1 < items.len() { ",\n" } else { "\n" });
                }
                indent(out, depth);
                out.push('}');
            }
        }
    }
}

impl<'de> serde::Deserialize<'de> for Json {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Json, D::Error> {
        struct Visit;
        impl<'de> serde::de::Visitor<'de> for Visit {
            type Value = Json;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("JSON")
            }

            fn visit_unit<E>(self) -> Result<Json, E> {
                Ok(Json::Scalar("null".into()))
            }

            fn visit_bool<E>(self, v: bool) -> Result<Json, E> {
                Ok(Json::Scalar(v.to_string()))
            }

            fn visit_i64<E>(self, v: i64) -> Result<Json, E> {
                Ok(Json::Scalar(v.to_string()))
            }

            fn visit_u64<E>(self, v: u64) -> Result<Json, E> {
                Ok(Json::Scalar(v.to_string()))
            }

            fn visit_f64<E>(self, v: f64) -> Result<Json, E> {
                Ok(Json::Scalar(serde_json::Value::from(v).to_string()))
            }

            fn visit_str<E>(self, v: &str) -> Result<Json, E> {
                Ok(Json::Scalar(serde_json::Value::from(v).to_string()))
            }

            fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Json, A::Error> {
                let mut items = Vec::new();
                while let Some(item) = seq.next_element()? {
                    items.push(item);
                }
                Ok(Json::Array(items))
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Json, A::Error> {
                let mut items = Vec::new();
                while let Some(entry) = map.next_entry()? {
                    items.push(entry);
                }
                Ok(Json::Object(items))
            }
        }
        deserializer.deserialize_any(Visit)
    }
}

/// `host:port`, or just `host`. A dash when there is no host.
pub fn host_port(host: Option<&str>, port: Option<i64>) -> String {
    match (host.filter(|h| !h.is_empty()), port) {
        (None, _) => "—".to_string(),
        (Some(host), Some(port)) => format!("{host}:{port}"),
        (Some(host), None) => host.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_value_pretty_printed() {
        assert_eq!(
            value_lines(r#"{"zeta":1,"alpha":[1,2]}"#),
            [
                "{",
                "  \"zeta\": 1,",
                "  \"alpha\": [",
                "    1,",
                "    2",
                "  ]",
                "}"
            ]
        );
    }

    #[test]
    fn every_kind_of_json_value_prints() {
        assert_eq!(
            value_lines(
                r#"{"a":null,"b":true,"c":-3,"d":1.5,"e":"q\"x","f":[],"g":{},"h":[{"i":1}]}"#
            ),
            [
                "{",
                "  \"a\": null,",
                "  \"b\": true,",
                "  \"c\": -3,",
                "  \"d\": 1.5,",
                "  \"e\": \"q\\\"x\",",
                "  \"f\": [],",
                "  \"g\": {},",
                "  \"h\": [",
                "    {",
                "      \"i\": 1",
                "    }",
                "  ]",
                "}"
            ]
        );
    }

    #[test]
    fn a_value_that_is_not_json_is_shown_as_it_is() {
        assert_eq!(value_lines("#data-alerts"), ["#data-alerts"]);
        assert_eq!(value_lines("2026-12-31"), ["2026-12-31"]);
        assert_eq!(value_lines("42"), ["42"]);
        assert_eq!(value_lines("\"quoted\""), ["\"quoted\""]);
        assert_eq!(value_lines("one\ntwo\r\nthree"), ["one", "two", "three"]);
        assert_eq!(value_lines(""), Vec::<String>::new());
    }

    #[test]
    fn escapes_never_reach_the_screen() {
        assert_eq!(one_line("a\x1b[2Jb\nc\r\nd"), "ab c d");
        assert_eq!(one_line("[\n  \"a\",\n  \"b\"\n]"), "[ \"a\", \"b\" ]");
        assert_eq!(value_lines("x\x1b[2J\ny\x07"), ["x", "y"]);
        assert_eq!(
            value_lines("{\"k\":\"\\u001b[2J\"}"),
            ["{", "  \"k\": \"\\u001b[2J\"", "}"]
        );
    }

    fn variable(key: &str, value: Option<&str>) -> Variable {
        Variable {
            key: key.into(),
            value: value.map(Into::into),
            description: None,
        }
    }

    fn connection(extra: Option<&str>) -> Connection {
        Connection {
            connection_id: "warehouse".into(),
            conn_type: "postgres".into(),
            host: Some("db".into()),
            schema: None,
            login: Some("etl".into()),
            port: Some(5432),
            description: None,
            extra: extra.map(Into::into),
        }
    }

    #[test]
    fn a_secret_looking_variable_is_hidden_until_revealed() {
        let key = variable("demo_api_key", Some("s3cret"));
        assert_eq!(variable_cell(&key, false), HIDDEN);
        assert_eq!(variable_cell(&key, true), "s3cret");
        assert_eq!(variable_lines(&key, false), [HIDDEN]);
        assert_eq!(variable_lines(&key, true), ["s3cret"]);
        let plain = variable("alert_channel", Some("#data-alerts"));
        assert_eq!(variable_cell(&plain, false), "#data-alerts");
        assert_eq!(variable_cell(&variable("k", None), false), NONE);
        assert_eq!(variable_lines(&variable("k", Some("")), false), ["(empty)"]);
    }

    #[test]
    fn connection_extra_hidden_until_revealed() {
        let c = connection(Some(r#"{"sslmode":"require"}"#));
        let hidden = connection_rows(&c, false);
        assert_eq!(hidden.last().unwrap(), &("extra", HIDDEN.to_string()));
        assert!(!format!("{hidden:?}").contains("sslmode"));
        let shown = connection_rows(&c, true);
        assert_eq!(shown[8], ("extra", "{".to_string()));
        assert_eq!(shown[9], ("", "  \"sslmode\": \"require\"".to_string()));
        assert_eq!(shown[10], ("", "}".to_string()));
    }

    #[test]
    fn a_connection_shows_every_field_and_never_a_password() {
        let rows = connection_rows(&connection(None), false);
        let labels: Vec<_> = rows.iter().map(|r| r.0).collect();
        assert_eq!(
            labels,
            [
                "conn id",
                "type",
                "host",
                "port",
                "schema",
                "login",
                "password",
                "description",
                "extra"
            ]
        );
        assert_eq!(rows[3].1, "5432");
        assert_eq!(rows[4].1, NONE);
        assert_eq!(rows[6].1, PASSWORD);
        assert_eq!(rows[8].1, NONE);
    }

    #[test]
    fn host_and_port() {
        assert_eq!(
            host_port(Some("db.internal"), Some(5432)),
            "db.internal:5432"
        );
        assert_eq!(host_port(Some("db.internal"), None), "db.internal");
        assert_eq!(host_port(Some(""), None), "—");
        assert_eq!(host_port(None, Some(5432)), "—");
    }
}
