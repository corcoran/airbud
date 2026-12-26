//! The trigger form: fields from a DAG's declared params, the conf they make,
//! and the round trip through the editor.

use crate::logic::zone::Tz;
use jiff::Timestamp;
use jiff::civil::DateTime;
use serde_json::{Map, Number, Value};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FieldKind {
    Text,
    Integer,
    Number,
    Bool,
    Choice(Vec<String>),
    /// An array of plain items, typed comma-separated. An item can't hold a comma.
    List(ItemKind),
    /// Edited only as part of the whole conf, in the editor.
    Json,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ItemKind {
    Text,
    Integer,
    Number,
}

impl ItemKind {
    fn of(schema: &Map<String, Value>) -> Option<ItemKind> {
        let items = schema.get("items")?.as_object()?;
        match items.get("type")?.as_str()? {
            "string" => Some(ItemKind::Text),
            "integer" => Some(ItemKind::Integer),
            "number" => Some(ItemKind::Number),
            _ => None,
        }
    }

    fn name(self) -> &'static str {
        match self {
            ItemKind::Text => "string",
            ItemKind::Integer => "integer",
            ItemKind::Number => "number",
        }
    }

    fn plural(self) -> &'static str {
        match self {
            ItemKind::Text => "text",
            ItemKind::Integer => "whole numbers",
            ItemKind::Number => "numbers",
        }
    }

    fn fits(self, v: &Value) -> bool {
        match (self, v) {
            (ItemKind::Text, Value::String(_)) => true,
            (ItemKind::Integer, Value::Number(n)) => n.is_i64() || n.is_u64(),
            (ItemKind::Number, Value::Number(_)) => true,
            _ => false,
        }
    }

    fn parse(self, piece: &str) -> Option<Value> {
        match self {
            ItemKind::Text => Some(Value::String(piece.to_string())),
            ItemKind::Integer => piece.parse::<i64>().ok().map(Value::from),
            ItemKind::Number => piece.parse::<i64>().ok().map(Value::from).or_else(|| {
                piece
                    .parse::<f64>()
                    .ok()
                    .and_then(Number::from_f64)
                    .map(Value::Number)
            }),
        }
    }
}

/// `items` as a list field's text, `a, b`. `None` when an item is the wrong
/// type or holds a comma.
pub fn list_text(item: ItemKind, items: &[Value]) -> Option<String> {
    items
        .iter()
        .map(|v| match v {
            Value::String(t) if item.fits(v) && !t.contains(',') => Some(t.clone()),
            Value::String(_) => None,
            _ if item.fits(v) => Some(v.to_string()),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()
        .map(|pieces| pieces.join(", "))
}

/// One declared param. `text` holds every kind's value but a Bool's, which is
/// `on`; a Json field's text is its compact JSON.
#[derive(Clone, Debug, PartialEq)]
pub struct ParamField {
    pub name: String,
    pub kind: FieldKind,
    pub text: String,
    pub on: bool,
    /// The schema allows `null`: an empty field sends it.
    pub nullable: bool,
    pub default: Value,
    pub description: Option<String>,
    /// What the field takes, drawn after its value.
    pub hint: String,
}

/// The params in the map's order. Airflow serializes each as `{value, schema,
/// description}`; anything else is read as a bare default.
pub fn fields_from_params(params: &Map<String, Value>) -> Vec<ParamField> {
    params
        .iter()
        .map(|(name, entry)| field_from(name, entry))
        .collect()
}

fn field_from(name: &str, entry: &Value) -> ParamField {
    let empty = Map::new();
    let (default, schema, description) = match entry.as_object() {
        Some(o) if o.contains_key("value") || o.contains_key("schema") => (
            o.get("value").cloned().unwrap_or(Value::Null),
            o.get("schema").and_then(Value::as_object).unwrap_or(&empty),
            o.get("description")
                .and_then(Value::as_str)
                .filter(|d| !d.trim().is_empty())
                .map(str::to_string),
        ),
        _ => (entry.clone(), &empty, None),
    };
    let (declared, nullable) = match schema.get("type") {
        Some(Value::String(t)) => (Some(t.as_str()), false),
        Some(Value::Array(ts)) => (
            ts.iter().filter_map(Value::as_str).find(|t| *t != "null"),
            ts.iter().any(|t| t == "null"),
        ),
        _ => (None, false),
    };
    let ty = declared.or(match &default {
        Value::String(_) => Some("string"),
        Value::Number(n) if n.is_i64() || n.is_u64() => Some("integer"),
        Value::Number(_) => Some("number"),
        Value::Bool(_) => Some("boolean"),
        _ => None,
    });
    let choices: Option<Vec<String>> = schema.get("enum").and_then(Value::as_array).map(|vs| {
        vs.iter()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect()
    });
    let kind = match (ty, choices) {
        (Some("array"), _) => match ItemKind::of(schema) {
            Some(item)
                if default
                    .as_array()
                    .is_none_or(|a| list_text(item, a).is_some()) =>
            {
                FieldKind::List(item)
            }
            _ => FieldKind::Json,
        },
        (Some("string"), Some(c)) if !c.is_empty() => FieldKind::Choice(c),
        (Some("string"), _) => FieldKind::Text,
        (Some("integer"), _) => FieldKind::Integer,
        (Some("number"), _) => FieldKind::Number,
        (Some("boolean"), _) => FieldKind::Bool,
        _ => FieldKind::Json,
    };
    let hint = hint_for(&kind, schema);
    let mut field = ParamField {
        name: name.to_string(),
        kind,
        text: String::new(),
        on: false,
        nullable,
        default: default.clone(),
        description,
        hint,
    };
    reset(&mut field);
    field
}

fn hint_for(kind: &FieldKind, schema: &Map<String, Value>) -> String {
    let limits = || {
        let num = |k: &str| {
            schema
                .get(k)
                .filter(|v| v.is_number())
                .map(Value::to_string)
        };
        match (num("minimum"), num("maximum")) {
            (Some(lo), Some(hi)) => format!(" ({lo} to {hi})"),
            (Some(lo), None) => format!(" ({lo} or more)"),
            (None, Some(hi)) => format!(" (up to {hi})"),
            (None, None) => String::new(),
        }
    };
    match kind {
        FieldKind::Text => match schema.get("pattern").and_then(Value::as_str) {
            Some(p) => format!("string ({p})"),
            None => "string".into(),
        },
        FieldKind::Integer => format!("integer{}", limits()),
        FieldKind::Number => format!("number{}", limits()),
        FieldKind::Bool => "boolean".into(),
        FieldKind::Choice(c) => c.join(" · "),
        FieldKind::List(item) => format!("{} list (comma-separated)", item.name()),
        FieldKind::Json => "JSON (edit with ^E)".into(),
    }
}

/// Puts the field back to its default. A choice with no default starts with
/// none picked.
fn reset(field: &mut ParamField) {
    let default = field.default.clone();
    set_value(field, &default).unwrap_or_else(|_| {
        field.text = match &field.kind {
            FieldKind::Json => default.to_string(),
            _ => String::new(),
        };
    });
}

/// Puts `value` in the field, or says why its type doesn't fit.
fn set_value(field: &mut ParamField, value: &Value) -> Result<(), String> {
    let name = &field.name;
    match (&field.kind, value) {
        (FieldKind::Json, v) => field.text = v.to_string(),
        (FieldKind::List(_), Value::Null) => field.text = String::new(),
        (FieldKind::List(item), v) => {
            let items = v.as_array().ok_or_else(|| list_error(name, *item))?;
            if items.iter().any(|i| !item.fits(i)) {
                return Err(list_error(name, *item));
            }
            field.text = list_text(*item, items)
                .ok_or_else(|| format!("{name} can't hold an item with a comma."))?;
        }
        (FieldKind::Bool, Value::Bool(b)) => field.on = *b,
        (FieldKind::Bool, _) => return Err(format!("{name} must be true or false.")),
        (_, Value::Null) => field.text = String::new(),
        (FieldKind::Text | FieldKind::Choice(_), Value::String(t)) => field.text = t.clone(),
        (FieldKind::Text | FieldKind::Choice(_), _) => return Err(format!("{name} must be text.")),
        (FieldKind::Integer, Value::Number(n)) if n.is_i64() || n.is_u64() => {
            field.text = n.to_string()
        }
        (FieldKind::Integer, _) => return Err(format!("{name} must be a whole number.")),
        (FieldKind::Number, Value::Number(n)) => field.text = n.to_string(),
        (FieldKind::Number, _) => return Err(format!("{name} must be a number.")),
    }
    Ok(())
}

fn list_error(name: &str, item: ItemKind) -> String {
    format!("{name} must be a list of {}.", item.plural())
}

/// The field's value as JSON, `None` to leave the key out, or the type error.
/// A required param (no default, `null` not allowed) left empty is left out, so
/// Airflow's own check refuses it instead of getting `""`.
fn value_of(field: &ParamField) -> Result<Option<Value>, String> {
    let name = &field.name;
    let text = field.text.trim();
    if text.is_empty() && !matches!(field.kind, FieldKind::Bool | FieldKind::Json) {
        if field.nullable {
            return Ok(Some(Value::Null));
        }
        if field.default.is_null() {
            return Ok(None);
        }
    }
    let value = match &field.kind {
        FieldKind::Text | FieldKind::Choice(_) => Value::String(field.text.clone()),
        FieldKind::Bool => Value::Bool(field.on),
        FieldKind::Integer => text
            .parse::<i64>()
            .map(Value::from)
            .map_err(|_| format!("{name} must be a whole number."))?,
        FieldKind::Number => match text.parse::<i64>() {
            Ok(whole) => Value::from(whole),
            Err(_) => text
                .parse::<f64>()
                .ok()
                .and_then(Number::from_f64)
                .map(Value::Number)
                .ok_or_else(|| format!("{name} must be a number."))?,
        },
        FieldKind::List(item) => Value::Array(
            text.split(',')
                .map(str::trim)
                .filter(|p| !p.is_empty())
                .map(|p| item.parse(p))
                .collect::<Option<Vec<_>>>()
                .ok_or_else(|| format!("{name} must be {} separated by commas.", item.plural()))?,
        ),
        FieldKind::Json => {
            serde_json::from_str(text).map_err(|_| format!("{name} must be JSON."))?
        }
    };
    Ok(Some(value))
}

/// The other-conf line as an object. Empty means none.
fn other_object(other: &str, has_params: bool) -> Result<Map<String, Value>, String> {
    let text = other.trim();
    if text.is_empty() {
        return Ok(Map::new());
    }
    match serde_json::from_str::<Value>(text) {
        Ok(Value::Object(o)) => Ok(o),
        _ if has_params => Err("Other conf must be a JSON object.".into()),
        _ => Err("Conf must be a JSON object.".into()),
    }
}

/// Every field's value, then the other-conf keys no field declares.
pub fn build_conf(
    fields: &[ParamField],
    other: &str,
    has_params: bool,
) -> Result<Map<String, Value>, String> {
    let mut conf = Map::new();
    for field in fields {
        if let Some(value) = value_of(field)? {
            conf.insert(field.name.clone(), value);
        }
    }
    for (key, value) in other_object(other, has_params)? {
        conf.entry(key).or_insert(value);
    }
    Ok(conf)
}

/// The whole conf, pretty-printed, for the editor.
pub fn conf_json(fields: &[ParamField], other: &str) -> Result<String, String> {
    let conf = build_conf(fields, other, !fields.is_empty())?;
    Ok(serde_json::to_string_pretty(&Value::Object(conf)).expect("a JSON map serializes"))
}

/// Reads the edited conf back: declared keys into their fields (a removed one
/// back to its default), every other key into the other-conf line. On any
/// error nothing changes.
pub fn apply_json(
    fields: &mut Vec<ParamField>,
    other: &mut String,
    text: &str,
) -> Result<(), String> {
    let value: Value = serde_json::from_str(text)
        .map_err(|e| format!("The edited conf isn't valid JSON: {e}."))?;
    let Value::Object(mut conf) = value else {
        return Err("The edited conf must be a JSON object.".into());
    };
    let mut edited = fields.clone();
    for field in &mut edited {
        match conf.remove(&field.name) {
            Some(v) => set_value(field, &v)?,
            None => reset(field),
        }
    }
    *fields = edited;
    *other = Value::Object(conf).to_string();
    Ok(())
}

/// Empty means now. Otherwise `YYYY-MM-DD HH:MM` in `tz`.
pub fn parse_logical_date(text: &str, tz: Tz) -> Result<Option<Timestamp>, String> {
    let text = text.trim();
    if text.is_empty() {
        return Ok(None);
    }
    let error = || "Logical date must look like 2026-12-01 06:00.".to_string();
    let naive = DateTime::strptime("%Y-%m-%d %H:%M", text).map_err(|_| error())?;
    tz.earliest(naive).map(Some).ok_or_else(error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Map, Value, json};

    fn fixture_params() -> Map<String, Value> {
        let v: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/v1/dag_details_manual_with_params.json"
        ))
        .unwrap();
        v["params"].as_object().unwrap().clone()
    }

    fn params(v: Value) -> Map<String, Value> {
        v.as_object().unwrap().clone()
    }

    fn field<'a>(fields: &'a [ParamField], name: &str) -> &'a ParamField {
        fields.iter().find(|f| f.name == name).unwrap()
    }

    #[test]
    fn params_become_fields_by_type() {
        let fields = fields_from_params(&fixture_params());
        let names: Vec<&str> = fields.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(
            names,
            ["batch_size", "customer", "dry_run", "mode", "ratio"]
        );
        let customer = field(&fields, "customer");
        assert_eq!(customer.kind, FieldKind::Text);
        assert_eq!(customer.text, "acme");
        assert_eq!(customer.hint, "string (^[a-z]+$)");
        assert_eq!(
            customer.description.as_deref(),
            Some("Lowercase customer code")
        );
        let batch = field(&fields, "batch_size");
        assert_eq!(batch.kind, FieldKind::Integer);
        assert_eq!(batch.text, "100");
        assert_eq!(batch.hint, "integer (1 to 1000)");
        assert_eq!(field(&fields, "ratio").kind, FieldKind::Number);
        let dry = field(&fields, "dry_run");
        assert_eq!(dry.kind, FieldKind::Bool);
        assert!(dry.on);
        let mode = field(&fields, "mode");
        assert_eq!(
            mode.kind,
            FieldKind::Choice(vec!["fast".into(), "full".into(), "audit".into()])
        );
        assert_eq!(mode.text, "fast");
        assert_eq!(mode.hint, "fast · full · audit");
    }

    #[test]
    fn untyped_params_take_their_defaults_type_and_others_are_json() {
        let fields = fields_from_params(&params(json!({
            "site": {"value": "all", "schema": {}},
            "days": {"value": 3, "schema": {}},
            "flag": {"value": true, "schema": {}},
            "list": {"value": [1, 2], "schema": {}},
            "none": {"value": null, "schema": {}},
        })));
        assert_eq!(field(&fields, "site").kind, FieldKind::Text);
        assert_eq!(field(&fields, "days").kind, FieldKind::Integer);
        assert_eq!(field(&fields, "flag").kind, FieldKind::Bool);
        let list = field(&fields, "list");
        assert_eq!(list.kind, FieldKind::Json);
        assert_eq!(list.text, "[1,2]");
        assert_eq!(list.hint, "JSON (edit with ^E)");
        assert_eq!(field(&fields, "none").kind, FieldKind::Json);
    }

    fn list_params() -> Vec<ParamField> {
        fields_from_params(&params(json!({
            "isos": {
                "value": ["PJM", "ERCOT"],
                "schema": {"type": ["null", "array"], "items": {"type": "string", "minLength": 1}},
            },
            "horizons": {
                "value": null,
                "schema": {"type": ["null", "array"], "items": {"type": "integer", "minimum": 1}},
            },
            "weights": {"value": [0.5], "schema": {"type": "array", "items": {"type": "number"}}},
            "nested": {"value": [[1]], "schema": {"type": "array", "items": {"type": "array"}}},
            "untyped": {"value": [], "schema": {"type": "array"}},
        })))
    }

    #[test]
    fn arrays_of_plain_items_are_comma_separated_lists() {
        let fields = list_params();
        let isos = field(&fields, "isos");
        assert_eq!(isos.kind, FieldKind::List(ItemKind::Text));
        assert_eq!(isos.text, "PJM, ERCOT");
        assert_eq!(isos.hint, "string list (comma-separated)");
        let horizons = field(&fields, "horizons");
        assert_eq!(horizons.kind, FieldKind::List(ItemKind::Integer));
        assert_eq!(horizons.text, "");
        assert_eq!(horizons.hint, "integer list (comma-separated)");
        assert_eq!(
            field(&fields, "weights").kind,
            FieldKind::List(ItemKind::Number)
        );
        assert_eq!(field(&fields, "nested").kind, FieldKind::Json);
        assert_eq!(field(&fields, "untyped").kind, FieldKind::Json);
    }

    #[test]
    fn a_list_field_sends_an_array_of_its_item_type() {
        let mut fields = list_params();
        let conf = build_conf(&fields, "", true).unwrap();
        assert_eq!(conf["isos"], json!(["PJM", "ERCOT"]));
        assert_eq!(conf["horizons"], Value::Null);
        assert_eq!(conf["weights"], json!([0.5]));

        let set = |fields: &mut Vec<ParamField>, name: &str, text: &str| {
            fields.iter_mut().find(|f| f.name == name).unwrap().text = text.into();
        };
        set(&mut fields, "isos", " CAISO ,, MISO ");
        set(&mut fields, "horizons", "1, 24,168");
        set(&mut fields, "weights", "");
        let conf = build_conf(&fields, "", true).unwrap();
        assert_eq!(conf["isos"], json!(["CAISO", "MISO"]));
        assert_eq!(conf["horizons"], json!([1, 24, 168]));
        assert_eq!(conf["weights"], json!([]), "not nullable, so empty is []");

        set(&mut fields, "horizons", "1, two");
        assert_eq!(
            build_conf(&fields, "", true).unwrap_err(),
            "horizons must be whole numbers separated by commas."
        );
        set(&mut fields, "horizons", "");
        set(&mut fields, "weights", "0.5, x");
        assert_eq!(
            build_conf(&fields, "", true).unwrap_err(),
            "weights must be numbers separated by commas."
        );
    }

    #[test]
    fn the_editor_fills_a_list_field_and_refuses_what_it_cannot_hold() {
        let mut fields = list_params();
        let mut other = String::new();
        apply_json(
            &mut fields,
            &mut other,
            r#"{"isos": ["SPP"], "horizons": [6, 12]}"#,
        )
        .unwrap();
        assert_eq!(field(&fields, "isos").text, "SPP");
        assert_eq!(field(&fields, "horizons").text, "6, 12");
        assert_eq!(
            apply_json(&mut fields, &mut other, r#"{"isos": ["a,b"]}"#).unwrap_err(),
            "isos can't hold an item with a comma."
        );
        assert_eq!(
            apply_json(&mut fields, &mut other, r#"{"horizons": ["x"]}"#).unwrap_err(),
            "horizons must be a list of whole numbers."
        );
        assert_eq!(
            field(&fields, "isos").text,
            "SPP",
            "an error changes nothing"
        );
    }

    #[test]
    fn build_conf_sends_every_value_with_its_type() {
        let fields = fields_from_params(&fixture_params());
        let conf = build_conf(&fields, r#"{"extra_key": "e2e"}"#, true).unwrap();
        assert_eq!(
            Value::Object(conf),
            json!({
                "batch_size": 100, "customer": "acme", "dry_run": true,
                "mode": "fast", "ratio": 0.5, "extra_key": "e2e"
            })
        );
    }

    #[test]
    fn build_conf_names_the_field_that_is_wrong() {
        let mut fields = fields_from_params(&fixture_params());
        fields
            .iter_mut()
            .find(|f| f.name == "batch_size")
            .unwrap()
            .text = "1.5".into();
        assert_eq!(
            build_conf(&fields, "{}", true).unwrap_err(),
            "batch_size must be a whole number."
        );
        let mut fields = fields_from_params(&fixture_params());
        fields.iter_mut().find(|f| f.name == "ratio").unwrap().text = "lots".into();
        assert_eq!(
            build_conf(&fields, "{}", true).unwrap_err(),
            "ratio must be a number."
        );
    }

    #[test]
    fn other_conf_must_be_an_object() {
        let fields = fields_from_params(&fixture_params());
        assert_eq!(
            build_conf(&fields, "[1]", true).unwrap_err(),
            "Other conf must be a JSON object."
        );
        assert_eq!(
            build_conf(&[], "nope", false).unwrap_err(),
            "Conf must be a JSON object."
        );
        assert!(build_conf(&[], "", false).unwrap().is_empty());
    }

    #[test]
    fn an_empty_nullable_field_sends_null() {
        let fields = fields_from_params(&params(json!({
            "maybe": {"value": null, "schema": {"type": ["null", "string"]}},
        })));
        assert_eq!(field(&fields, "maybe").kind, FieldKind::Text);
        let conf = build_conf(&fields, "{}", true).unwrap();
        assert_eq!(conf["maybe"], Value::Null);
    }

    #[test]
    fn a_required_param_left_empty_is_left_out() {
        let mut fields = fields_from_params(&params(json!({
            "who": {"value": null, "schema": {"type": "string"}},
            "n": {"value": null, "schema": {"type": "integer"}},
            "pick": {"value": null, "schema": {"type": "string", "enum": ["a", "b"]}},
        })));
        assert_eq!(field(&fields, "pick").text, "", "no choice made yet");
        assert!(build_conf(&fields, "{}", true).unwrap().is_empty());
        fields.iter_mut().find(|f| f.name == "who").unwrap().text = "x".into();
        assert_eq!(
            Value::Object(build_conf(&fields, "{}", true).unwrap()),
            json!({"who": "x"})
        );
    }

    #[test]
    fn a_whole_number_stays_whole_in_a_number_param() {
        let mut fields = fields_from_params(&params(json!({
            "n": {"value": 5, "schema": {"type": "number"}},
        })));
        assert_eq!(build_conf(&fields, "{}", true).unwrap()["n"], json!(5));
        fields[0].text = "0.5".into();
        assert_eq!(build_conf(&fields, "{}", true).unwrap()["n"], json!(0.5));
    }

    #[test]
    fn a_declared_key_in_other_conf_does_not_override_its_field() {
        let fields = fields_from_params(&fixture_params());
        let conf = build_conf(&fields, r#"{"batch_size": 5}"#, true).unwrap();
        assert_eq!(conf["batch_size"], json!(100));
    }

    #[test]
    fn the_editor_round_trip_keeps_declared_and_other_keys() {
        let mut fields = fields_from_params(&fixture_params());
        let mut other = r#"{"old": 1}"#.to_string();
        let text = conf_json(&fields, &other).unwrap();
        assert!(text.contains("\n"), "pretty JSON: {text}");
        apply_json(
            &mut fields,
            &mut other,
            r#"{"batch_size": 7, "customer": "zed", "dry_run": false, "mode": "full", "new": "x"}"#,
        )
        .unwrap();
        assert_eq!(field(&fields, "batch_size").text, "7");
        assert_eq!(field(&fields, "customer").text, "zed");
        assert!(!field(&fields, "dry_run").on);
        assert_eq!(field(&fields, "mode").text, "full");
        // Removed from the file: back to its default
        assert_eq!(field(&fields, "ratio").text, "0.5");
        assert_eq!(other, r#"{"new":"x"}"#);
        apply_json(&mut fields, &mut other, r#"{"batch_size": 7}"#).unwrap();
        assert_eq!(other, "{}");
    }

    #[test]
    fn bad_json_or_a_wrong_type_changes_nothing() {
        let mut fields = fields_from_params(&fixture_params());
        let mut other = "{}".to_string();
        let (before, other_before) = (fields.clone(), other.clone());
        let err = apply_json(&mut fields, &mut other, "{not json").unwrap_err();
        assert!(err.starts_with("The edited conf isn't valid JSON"), "{err}");
        assert_eq!(
            apply_json(&mut fields, &mut other, "[1]").unwrap_err(),
            "The edited conf must be a JSON object."
        );
        assert_eq!(
            apply_json(
                &mut fields,
                &mut other,
                r#"{"batch_size": "lots", "new": 1}"#
            )
            .unwrap_err(),
            "batch_size must be a whole number."
        );
        assert_eq!((fields, other), (before, other_before));
    }

    #[test]
    fn logical_dates_read_in_the_display_zone() {
        let toronto: crate::logic::zone::Tz = "America/Toronto".parse().unwrap();
        let at = parse_logical_date("2026-12-01 06:00", toronto)
            .unwrap()
            .unwrap();
        assert_eq!(at.to_string(), "2026-12-01T11:00:00Z");
        assert_eq!(parse_logical_date("  ", toronto).unwrap(), None);
        assert_eq!(
            parse_logical_date("tomorrow", toronto).unwrap_err(),
            "Logical date must look like 2026-12-01 06:00."
        );
    }

    #[test]
    fn a_logical_date_the_clock_skips_is_an_error_and_a_repeated_one_is_the_first() {
        let toronto = "America/Toronto".parse().unwrap();
        assert_eq!(
            parse_logical_date("2026-03-08 02:30", toronto).unwrap_err(),
            "Logical date must look like 2026-12-01 06:00."
        );
        assert_eq!(
            parse_logical_date("2026-11-01 01:30", toronto).unwrap(),
            parse_logical_date("2026-11-01 05:30", "UTC".parse().unwrap()).unwrap()
        );
    }
}
