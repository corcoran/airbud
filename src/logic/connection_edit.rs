use crate::airflow::client::{ConnChange, ConnectionEdit, NewConnection};
use crate::airflow::types::Connection;
use crate::logic::review::ReviewLine;
use crate::logic::text_box::one_line_changed;

#[derive(Clone, Default, PartialEq, Eq)]
pub struct ConnectionForm {
    pub id: String,
    pub conn_type: String,
    pub host: String,
    pub schema: String,
    pub login: String,
    pub password: String,
    pub port: String,
    pub description: String,
    pub extra: String,
}

impl std::fmt::Debug for ConnectionForm {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectionForm")
            .field("id", &self.id)
            .field("conn_type", &self.conn_type)
            .field("host", &self.host)
            .field("schema", &self.schema)
            .field("login", &self.login)
            .field("port", &self.port)
            .field("description", &self.description)
            .finish_non_exhaustive()
    }
}

const BACKEND: &str = "A connection kept in a secrets backend wins over this one.";
const STARS: &str = "The extra still has hidden values (***). Airflow would save *** in their place. Type the real values, or leave the extra unchanged.";

fn text(o: &Option<String>) -> String {
    o.clone().unwrap_or_default()
}

fn none_if_empty(s: &str) -> Option<String> {
    (!s.is_empty()).then(|| s.to_string())
}

pub fn form_of(c: &Connection) -> ConnectionForm {
    ConnectionForm {
        id: c.connection_id.clone(),
        conn_type: c.conn_type.clone(),
        host: text(&c.host),
        schema: text(&c.schema),
        login: text(&c.login),
        password: String::new(),
        port: c.port.map(|p| p.to_string()).unwrap_or_default(),
        description: text(&c.description),
        extra: text(&c.extra),
    }
}

pub fn check_id(id: &str) -> Result<(), &'static str> {
    if id.trim().is_empty() {
        return Err("Type an id first.");
    }
    if id.contains('/') {
        return Err("An id can't contain /.");
    }
    if id == "." || id == ".." {
        return Err("An id can't be . or ..");
    }
    if !id
        .chars()
        .all(|c| c.is_alphanumeric() || matches!(c, '_' | '-' | '.'))
    {
        return Err("An id can hold only letters, digits, dots, dashes and underscores.");
    }
    if id.chars().count() > 200 {
        return Err("An id can be at most 200 characters.");
    }
    Ok(())
}

fn has_stars(v: &serde_json::Value) -> bool {
    use serde_json::Value;
    match v {
        Value::String(s) => s == "***",
        Value::Array(a) => a.iter().any(has_stars),
        Value::Object(o) => o.values().any(has_stars),
        _ => false,
    }
}

/// An extra that parses is refused when any string value is exactly `***`.
/// One that doesn't parse is refused when it holds `"***"` with the quotes.
/// Airflow also puts `***` in place of any password it knows, wherever it
/// appears inside a string value of a JSON extra. So when the `opened` extra
/// is JSON that holds `***`, any `***` left in `extra` is refused.
pub fn hidden_values(opened: &str, extra: &str) -> bool {
    let parsed = |s: &str| serde_json::from_str::<serde_json::Value>(s);
    if opened.contains("***") && parsed(opened).is_ok() && extra.contains("***") {
        return true;
    }
    match parsed(extra) {
        Ok(v) => has_stars(&v),
        Err(_) => extra.contains("\"***\""),
    }
}

/// The port and the extra are checked only when they differ from the opened
/// connection, so a stored port above 65535 doesn't block other changes.
pub fn check(opened: Option<&Connection>, form: &ConnectionForm) -> Result<(), String> {
    if opened.is_none() {
        check_id(&form.id).map_err(str::to_string)?;
    }
    if form.conn_type.trim().is_empty() {
        return Err("Pick a connection type.".to_string());
    }
    let was = opened.map(form_of).unwrap_or_default();
    let port = form.port.trim();
    if form.port != was.port && !port.is_empty() && port_number(port).is_none() {
        return Err("A port is a number up to 65535.".to_string());
    }
    if form.extra != was.extra && hidden_values(&was.extra, &form.extra) {
        return Err(STARS.to_string());
    }
    Ok(())
}

/// Digits only: Rust's integer parsing would also take a leading `+`.
fn port_number(text: &str) -> Option<u16> {
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

fn port_of(form: &ConnectionForm) -> Option<i64> {
    port_number(form.port.trim()).map(i64::from)
}

/// `None` when nothing changed. An emptied field becomes `None`, which clears
/// it. An untouched extra and a blank password are left out. A one-line field
/// that still shows its loaded text counts as untouched.
pub fn edit(opened: &Connection, form: &ConnectionForm) -> Option<ConnectionEdit> {
    let was = form_of(opened);
    let mut changes = Vec::new();
    if one_line_changed(&was.conn_type, &form.conn_type) {
        changes.push(ConnChange::ConnType(form.conn_type.clone()));
    }
    if one_line_changed(&was.description, &form.description) {
        changes.push(ConnChange::Description(none_if_empty(&form.description)));
    }
    if one_line_changed(&was.host, &form.host) {
        changes.push(ConnChange::Host(none_if_empty(&form.host)));
    }
    if one_line_changed(&was.login, &form.login) {
        changes.push(ConnChange::Login(none_if_empty(&form.login)));
    }
    if one_line_changed(&was.schema, &form.schema) {
        changes.push(ConnChange::Schema(none_if_empty(&form.schema)));
    }
    if form.port != was.port {
        changes.push(ConnChange::Port(port_of(form)));
    }
    if !form.password.is_empty() {
        changes.push(ConnChange::Password(form.password.clone()));
    }
    if form.extra != was.extra {
        changes.push(ConnChange::Extra(none_if_empty(&form.extra)));
    }
    (!changes.is_empty()).then_some(ConnectionEdit { changes })
}

/// Call after `check` passes.
pub fn new_connection(form: &ConnectionForm) -> NewConnection {
    NewConnection {
        connection_id: form.id.clone(),
        conn_type: form.conn_type.clone(),
        host: none_if_empty(&form.host),
        schema: none_if_empty(&form.schema),
        login: none_if_empty(&form.login),
        port: port_of(form),
        password: none_if_empty(&form.password),
        description: none_if_empty(&form.description),
        extra: none_if_empty(&form.extra),
    }
}

/// Compares two reads of one connection. In a JSON extra that holds `***`, each
/// `***` in a string value stands for one or more characters, so a change
/// inside text that one read hid can't be seen. Everything else compares
/// exactly.
pub fn same(opened: &Connection, now: &Connection) -> bool {
    let rest = |c: &Connection| Connection {
        extra: None,
        ..c.clone()
    };
    rest(opened) == rest(now) && same_extra(opened.extra.as_deref(), now.extra.as_deref())
}

fn same_extra(a: Option<&str>, b: Option<&str>) -> bool {
    use serde_json::Value;
    match (a, b) {
        (Some(a), Some(b)) if a != b && (a.contains("***") || b.contains("***")) => {
            match (
                serde_json::from_str::<Value>(a),
                serde_json::from_str::<Value>(b),
            ) {
                (Ok(a), Ok(b)) => values_match(&a, &b),
                _ => false,
            }
        }
        _ => a == b,
    }
}

fn values_match(a: &serde_json::Value, b: &serde_json::Value) -> bool {
    use serde_json::Value;
    match (a, b) {
        (Value::String(a), Value::String(b)) => hides(a, b) || hides(b, a),
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| values_match(a, b))
        }
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len()
                && a.iter()
                    .all(|(key, v)| b.get(key).is_some_and(|w| values_match(v, w)))
        }
        _ => a == b,
    }
}

/// True when `text` reads as `masked` with each `***` standing for one or more
/// characters.
fn hides(masked: &str, text: &str) -> bool {
    let parts: Vec<&str> = masked.split("***").collect();
    let [first, middle @ .., last] = parts.as_slice() else {
        return masked == text;
    };
    let Some(mut rest) = text.strip_prefix(first) else {
        return false;
    };
    for part in middle {
        let mut chars = rest.chars();
        if chars.next().is_none() {
            return false;
        }
        let after = chars.as_str();
        let Some(at) = after.find(part) else {
            return false;
        };
        rest = &after[at + part.len()..];
    }
    rest.len() > last.len() && rest.ends_with(last)
}

/// Text lines of an extra. Empty text has none.
fn lines(text: &str) -> impl Iterator<Item = &str> {
    (!text.is_empty())
        .then(|| text.split('\n'))
        .into_iter()
        .flatten()
        .map(|l| l.strip_suffix('\r').unwrap_or(l))
}

/// `opened` is `None` for an add, which lists every filled field as new.
/// `extra_hidden` keeps the extra's text out of the lines.
pub fn review(
    opened: Option<&Connection>,
    form: &ConnectionForm,
    extra_hidden: bool,
) -> Vec<ReviewLine> {
    let was = opened.map(form_of).unwrap_or_default();
    let adding = opened.is_none();
    let mut out = vec![ReviewLine::Key(if adding {
        form.id.clone()
    } else {
        was.id.clone()
    })];
    let one_line = [
        ("type", &was.conn_type, &form.conn_type),
        ("host", &was.host, &form.host),
        ("schema", &was.schema, &form.schema),
        ("login", &was.login, &form.login),
    ];
    let one_line_after = [
        ("port", &was.port, &form.port),
        ("description", &was.description, &form.description),
    ];
    let push = |out: &mut Vec<ReviewLine>, label: &'static str, old: &str, new: &str| {
        if !one_line_changed(old, new) || (adding && new.is_empty()) {
            return;
        }
        out.push(ReviewLine::Change {
            label,
            old: (!adding).then(|| old.to_string()),
            new: new.to_string(),
        });
    };
    for (label, old, new) in one_line {
        push(&mut out, label, old, new);
    }
    if !form.password.is_empty() {
        out.push(ReviewLine::Change {
            label: "password",
            old: None,
            new: if adding { "set" } else { "a new one is set" }.to_string(),
        });
    }
    for (label, old, new) in one_line_after {
        push(&mut out, label, old, new);
    }

    if form.extra != was.extra && !(adding && form.extra.is_empty()) {
        if extra_hidden {
            out.push(ReviewLine::Change {
                label: "extra",
                old: None,
                new: "changed (hidden)".to_string(),
            });
        } else {
            out.push(ReviewLine::Label("extra"));
            out.extend(lines(&was.extra).map(|l| ReviewLine::Old(l.to_string())));
            out.extend(lines(&form.extra).map(|l| ReviewLine::New(l.to_string())));
        }
    }

    out.push(ReviewLine::Note(
        if out.len() > 1 {
            BACKEND
        } else {
            "Nothing changed."
        }
        .to_string(),
    ));
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logic::text_box::TextBox;
    use serde_json::{Value, json};

    fn conn() -> Connection {
        Connection {
            connection_id: "c".into(),
            conn_type: "postgres".into(),
            host: Some("a".into()),
            schema: Some("s".into()),
            login: Some("l".into()),
            port: Some(5432),
            description: Some("d".into()),
            extra: Some(r#"{"password": "***"}"#.into()),
        }
    }

    fn empty_conn() -> Connection {
        Connection {
            connection_id: "c".into(),
            conn_type: "http".into(),
            host: None,
            schema: None,
            login: None,
            port: None,
            description: None,
            extra: None,
        }
    }

    fn note(s: &str) -> ReviewLine {
        ReviewLine::Note(s.to_string())
    }

    fn change(label: &'static str, old: Option<&str>, new: &str) -> ReviewLine {
        ReviewLine::Change {
            label,
            old: old.map(str::to_string),
            new: new.to_string(),
        }
    }

    #[test]
    fn a_host_change_is_the_only_change() {
        let c = conn();
        let mut f = form_of(&c);
        f.host = "b".into();
        assert_eq!(
            edit(&c, &f).unwrap().changes,
            vec![ConnChange::Host(Some("b".into()))]
        );
    }

    /// The form as the dialog loads it: every field but the extra in a one-line box.
    fn loaded(c: &Connection) -> ConnectionForm {
        let one = |s: &str| TextBox::one_line(s).text();
        let f = form_of(c);
        ConnectionForm {
            conn_type: one(&f.conn_type),
            host: one(&f.host),
            schema: one(&f.schema),
            login: one(&f.login),
            description: one(&f.description),
            ..f
        }
    }

    #[test]
    fn a_line_break_in_an_untouched_description_is_not_a_change() {
        let mut c = conn();
        c.description = Some("a\r\nb".into());
        let mut f = loaded(&c);
        assert_eq!(edit(&c, &f), None);
        assert_eq!(
            review(Some(&c), &f, true),
            vec![ReviewLine::Key("c".into()), note("Nothing changed.")]
        );
        f.host = "b".into();
        assert_eq!(
            edit(&c, &f).unwrap().changes,
            vec![ConnChange::Host(Some("b".into()))]
        );
    }

    #[test]
    fn line_breaks_in_untouched_one_line_fields_are_not_changes() {
        let mut c = conn();
        c.conn_type = "post\ngres".into();
        c.host = Some("a\nb".into());
        c.schema = Some("s\n".into());
        c.login = Some("\nl".into());
        c.description = Some("d\r\n".into());
        let mut f = loaded(&c);
        assert_eq!(edit(&c, &f), None);
        assert_eq!(
            review(Some(&c), &f, true),
            vec![ReviewLine::Key("c".into()), note("Nothing changed.")]
        );
        f.login = "l2".into();
        assert_eq!(
            edit(&c, &f).unwrap().changes,
            vec![ConnChange::Login(Some("l2".into()))]
        );
        assert_eq!(
            review(Some(&c), &f, true),
            vec![
                ReviewLine::Key("c".into()),
                change("login", Some("\nl"), "l2"),
                note("A connection kept in a secrets backend wins over this one."),
            ]
        );
    }

    #[test]
    fn an_untouched_extra_is_never_sent() {
        let c = conn();
        let mut f = form_of(&c);
        f.host = "b".into();
        let e = edit(&c, &f).unwrap();
        assert!(!e.changes.iter().any(|c| matches!(c, ConnChange::Extra(_))));
    }

    #[test]
    fn emptying_a_field_clears_it() {
        let c = conn();
        let mut f = form_of(&c);
        f.host = String::new();
        f.port = String::new();
        assert_eq!(
            edit(&c, &f).unwrap().changes,
            vec![ConnChange::Host(None), ConnChange::Port(None)]
        );
    }

    #[test]
    fn null_and_empty_are_the_same_until_you_type() {
        let c = empty_conn();
        assert_eq!(edit(&c, &form_of(&c)), None);
    }

    #[test]
    fn a_blank_password_is_not_a_change_and_a_typed_one_is() {
        let c = conn();
        let mut f = form_of(&c);
        assert_eq!(edit(&c, &f), None);
        f.password = "pw".into();
        assert_eq!(
            edit(&c, &f).unwrap().changes,
            vec![ConnChange::Password("pw".into())]
        );
    }

    #[test]
    fn changes_come_in_the_mask_order() {
        let c = conn();
        let mut f = form_of(&c);
        f.extra = r#"{"x": 1}"#.into();
        f.password = "pw".into();
        f.port = "1".into();
        f.schema = "s2".into();
        f.login = "l2".into();
        f.host = "h2".into();
        f.description = "d2".into();
        f.conn_type = "mysql".into();
        let e = edit(&c, &f).unwrap();
        let names: Vec<_> = e.changes.iter().map(ConnChange::name).collect();
        assert_eq!(
            names,
            [
                "conn_type",
                "description",
                "host",
                "login",
                "schema",
                "port",
                "password",
                "extra"
            ]
        );
    }

    #[test]
    fn port_value_is_a_number() {
        assert_eq!(ConnChange::Port(Some(5432)).value(), json!(5432));
        assert_eq!(ConnChange::Host(None).value(), Value::Null);
        assert_eq!(ConnChange::Host(Some("h".into())).value(), json!("h"));
    }

    fn new_form() -> ConnectionForm {
        ConnectionForm {
            id: "warehouse_1.prod-2".into(),
            conn_type: "postgres".into(),
            ..Default::default()
        }
    }

    #[test]
    fn check_refuses_bad_ids_types_and_ports() {
        let bad_id = |id: &str| {
            let mut f = new_form();
            f.id = id.into();
            check(None, &f)
        };
        assert_eq!(check(None, &new_form()), Ok(()));
        assert_eq!(bad_id(""), Err("Type an id first.".to_string()));
        assert_eq!(bad_id("  "), Err("Type an id first.".to_string()));
        assert_eq!(bad_id("a/b"), Err("An id can't contain /.".to_string()));
        assert_eq!(bad_id("."), Err("An id can't be . or ..".to_string()));
        assert_eq!(bad_id(".."), Err("An id can't be . or ..".to_string()));
        assert_eq!(
            bad_id("a b"),
            Err("An id can hold only letters, digits, dots, dashes and underscores.".to_string())
        );
        assert_eq!(
            bad_id(&"x".repeat(201)),
            Err("An id can be at most 200 characters.".to_string())
        );
        assert_eq!(bad_id(&"x".repeat(200)), Ok(()));

        let mut f = new_form();
        f.conn_type = " ".into();
        assert_eq!(check(None, &f), Err("Pick a connection type.".to_string()));
        for port in ["abc", "65536", "-1", "+5"] {
            let mut f = new_form();
            f.port = port.into();
            assert_eq!(
                check(None, &f),
                Err("A port is a number up to 65535.".to_string()),
                "{port}"
            );
        }
        let mut f = new_form();
        f.port = "65535".into();
        assert_eq!(check(None, &f), Ok(()));
    }

    #[test]
    fn an_untouched_stored_port_is_not_checked() {
        let mut c = conn();
        c.port = Some(70000);
        let mut f = form_of(&c);
        f.host = "b".into();
        assert_eq!(check(Some(&c), &f), Ok(()));
        assert_eq!(
            edit(&c, &f).unwrap().changes,
            vec![ConnChange::Host(Some("b".into()))]
        );
        f.port = "70001".into();
        assert_eq!(
            check(Some(&c), &f),
            Err("A port is a number up to 65535.".to_string())
        );
    }

    #[test]
    fn an_edit_does_not_check_the_id() {
        let c = conn();
        assert_eq!(check(Some(&c), &form_of(&c)), Ok(()));
    }

    #[test]
    fn stars_in_a_changed_extra_are_refused() {
        let c = conn();
        let stars = "The extra still has hidden values (***). Airflow would save *** in their place. Type the real values, or leave the extra unchanged.";
        for extra in [r#"{"a": {"b": ["***"]}}"#, r#"{"password": "***", "x": 2"#] {
            let mut f = form_of(&c);
            f.extra = extra.into();
            assert_eq!(check(Some(&c), &f), Err(stars.to_string()), "{extra}");
        }
        assert_eq!(check(Some(&c), &form_of(&c)), Ok(()));

        let mut plain = conn();
        plain.extra = Some(r#"{"x": "a"}"#.into());
        for extra in [r#"{"x": "a***b"}"#, "not json ***"] {
            let mut f = form_of(&plain);
            f.extra = extra.into();
            assert_eq!(check(Some(&plain), &f), Ok(()), "{extra}");
        }
    }

    #[test]
    fn stars_inside_a_value_are_refused_when_the_opened_extra_had_them() {
        let stars = "The extra still has hidden values (***). Airflow would save *** in their place. Type the real values, or leave the extra unchanged.";
        let mut c = conn();
        c.extra = Some(r#"{"dsn": "u:***@h", "x": 1}"#.into());
        for extra in [
            r#"{"dsn": "u:***@h", "x": 2}"#,
            r#"{"dsn": "u:***@h", "x": 2"#,
            r#"{"dsn": "u:real@h", "x": "a***b"}"#,
        ] {
            let mut f = form_of(&c);
            f.extra = extra.into();
            assert_eq!(check(Some(&c), &f), Err(stars.to_string()), "{extra}");
        }
        let mut f = form_of(&c);
        f.extra = r#"{"dsn": "u:real@h", "x": 2}"#.into();
        assert_eq!(check(Some(&c), &f), Ok(()));
        f.host = "b".into();
        f.extra = form_of(&c).extra;
        assert_eq!(check(Some(&c), &f), Ok(()));

        let mut text = conn();
        text.extra = Some("not json u:***@h".into());
        let mut f = form_of(&text);
        f.extra = "not json u:***@h2".into();
        assert_eq!(check(Some(&text), &f), Ok(()));

        let mut add = new_form();
        add.extra = r#"{"x": "a***b"}"#.into();
        assert_eq!(check(None, &add), Ok(()));
    }

    #[test]
    fn debug_never_shows_the_password_or_the_extra() {
        let mut f = new_form();
        f.password = "s3cret".into();
        f.extra = "hush".into();
        let shown = [
            format!("{:?}", new_connection(&f)),
            format!("{:?}", f),
            format!(
                "{:?}",
                ConnectionEdit {
                    changes: vec![
                        ConnChange::Password("s3cret".into()),
                        ConnChange::Extra(Some("hush".into()))
                    ]
                }
            ),
        ];
        for s in shown {
            assert!(!s.contains("s3cret") && !s.contains("hush"), "{s}");
        }
    }

    #[test]
    fn review_lists_each_change() {
        let c = conn();
        let mut f = form_of(&c);
        f.host = "b".into();
        f.password = "pw".into();
        assert_eq!(
            review(Some(&c), &f, true),
            vec![
                ReviewLine::Key("c".into()),
                change("host", Some("a"), "b"),
                change("password", None, "a new one is set"),
                note("A connection kept in a secrets backend wins over this one."),
            ]
        );
        f.extra = r#"{"x": 1}"#.into();
        let hidden = review(Some(&c), &f, true);
        assert!(hidden.contains(&change("extra", None, "changed (hidden)")));
        let shown = review(Some(&c), &f, false);
        assert!(shown.contains(&ReviewLine::Label("extra")));
        assert!(shown.contains(&ReviewLine::Old(r#"{"password": "***"}"#.into())));
        assert!(shown.contains(&ReviewLine::New(r#"{"x": 1}"#.into())));
        assert_eq!(
            shown.last(),
            Some(&note(
                "A connection kept in a secrets backend wins over this one."
            ))
        );
    }

    #[test]
    fn review_with_no_change_says_so() {
        let c = conn();
        assert_eq!(
            review(Some(&c), &form_of(&c), true),
            vec![ReviewLine::Key("c".into()), note("Nothing changed.")]
        );
    }

    #[test]
    fn an_add_review_shows_each_filled_field() {
        let mut f = new_form();
        f.host = "h".into();
        f.port = "5432".into();
        f.password = "pw".into();
        assert_eq!(
            review(None, &f, false),
            vec![
                ReviewLine::Key("warehouse_1.prod-2".into()),
                change("type", None, "postgres"),
                change("host", None, "h"),
                change("password", None, "set"),
                change("port", None, "5432"),
                note("A connection kept in a secrets backend wins over this one."),
            ]
        );
    }

    fn with_extra(extra: &str) -> Connection {
        Connection {
            extra: Some(extra.into()),
            ..conn()
        }
    }

    #[test]
    fn same_sees_any_change_outside_the_extra() {
        let c = conn();
        let mut d = c.clone();
        assert!(same(&c, &d));
        d.port = None;
        assert!(!same(&c, &d));
        let hidden = with_extra(r#"{"dsn": "u:***@h"}"#);
        let shown = Connection {
            host: Some("other".into()),
            ..with_extra(r#"{"dsn": "u:s3cretpw99@h"}"#)
        };
        assert!(!same(&hidden, &shown));
    }

    #[test]
    fn same_ignores_a_password_one_read_hid() {
        let plain = with_extra(r#"{"dsn": "u:s3cretpw99@h", "x": 1}"#);
        let hidden = with_extra(r#"{"dsn": "u:***@h", "x": 1}"#);
        let partly = with_extra(r#"{"dsn": "u:s3cret***99@h", "x": 1}"#);
        assert!(same(&plain, &hidden));
        assert!(same(&hidden, &plain));
        assert!(same(&partly, &hidden));
        assert!(same(&partly, &plain));
        assert!(same(
            &with_extra(r#"{"a": {"b": ["k=s3cret", 2]}}"#),
            &with_extra(r#"{"a": {"b": ["k=***", 2]}}"#)
        ));
        assert!(same(
            &with_extra(r#"{"x": "pw é pw"}"#),
            &with_extra(r#"{"x": "*** é ***"}"#)
        ));
        assert!(same(
            &with_extra(r#""u:pw@h""#),
            &with_extra(r#""u:***@h""#)
        ));
    }

    #[test]
    fn same_compares_an_extra_without_stars_as_text() {
        assert!(!same(
            &with_extra(r#"{"id": 123456789012345678901234}"#),
            &with_extra(r#"{"id": 123456789012345678901235}"#)
        ));
        assert!(!same(
            &with_extra(r#"{"x": 0.0}"#),
            &with_extra(r#"{"x": -0.0}"#)
        ));
    }

    #[test]
    fn same_still_sees_a_real_change_in_the_extra() {
        let base = with_extra(r#"{"dsn": "u:***@h", "x": 1}"#);
        assert!(!same(&base, &with_extra(r#"{"dsn": "v:pw@h", "x": 1}"#)));
        assert!(!same(&base, &with_extra(r#"{"dsn": "u:pw@g", "x": 1}"#)));
        assert!(!same(&base, &with_extra(r#"{"dsn": "u:***@h", "x": 2}"#)));
        assert!(!same(
            &base,
            &with_extra(r#"{"dsn": "u:***@h", "x": 1, "y": 0}"#)
        ));
        assert!(!same(
            &with_extra(r#"{"x": "ab"}"#),
            &with_extra(r#"{"x": "a***b"}"#)
        ));
        assert!(!same(
            &with_extra(r#"{"x": "a***b***c"}"#),
            &with_extra(r#"{"x": "acxb"}"#)
        ));
        let pairs = [
            (r#"{"a": "***"}"#, r#"{"b": "pw"}"#),
            (r#"["***", 1]"#, r#"["pw", 1, 2]"#),
            (r#"["***", 1]"#, r#"[1, "pw"]"#),
            (r#"{"d": "***", "n": "1"}"#, r#"{"d": "pw", "n": 1}"#),
            (r#"{"d": "***"}"#, r#"{"d": "pw""#),
        ];
        for (a, b) in pairs {
            assert!(!same(&with_extra(a), &with_extra(b)), "{a} vs {b}");
        }
        assert!(!same(&with_extra("dsn=u:pw@h"), &with_extra("dsn=u:***@h")));
        assert!(!same(
            &with_extra(r#"{"x": 1}"#),
            &Connection {
                extra: None,
                ..conn()
            }
        ));
    }

    #[test]
    fn form_of_turns_null_into_empty() {
        let f = form_of(&empty_conn());
        assert_eq!(f.host, "");
        assert_eq!(f.port, "");
        assert_eq!(form_of(&conn()).port, "5432");
        assert_eq!(form_of(&conn()).password, "");
    }
}
