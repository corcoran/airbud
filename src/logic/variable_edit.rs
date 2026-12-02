//! What a variable edit changes, and the words that review it.

use crate::airflow::client::VariableEdit;
use crate::airflow::types::Variable;
use crate::logic::text_box::TextBox;

const SPREAD: &str = "Every DAG that reads it gets the new value at once.";
const BACKEND: &str = "A value kept in a secrets backend wins over this one.";

fn value_of(v: &Variable) -> &str {
    v.value.as_deref().unwrap_or("")
}

fn description_of(v: &Variable) -> &str {
    v.description.as_deref().unwrap_or("")
}

/// The one-line description box turns line breaks into spaces, so the text
/// it showed on loading also counts as unchanged.
fn description_changed(old: &str, description: &str) -> bool {
    description != old && description != TextBox::one_line(old).text()
}

/// `None` when nothing changed. A null value or description counts as empty.
pub fn edit(original: &Variable, value: &str, description: &str) -> Option<VariableEdit> {
    let value_changed = value != value_of(original);
    let description_changed = description_changed(description_of(original), description);
    if !value_changed && !description_changed {
        return None;
    }
    Some(VariableEdit {
        value: value.to_string(),
        value_changed,
        description: description_changed.then(|| description.to_string()),
    })
}

/// True when value and description match, with null the same as empty.
pub fn same(opened: &Variable, now: &Variable) -> bool {
    value_of(opened) == value_of(now) && description_of(opened) == description_of(now)
}

pub fn check_key(key: &str) -> Result<(), &'static str> {
    if key.trim().is_empty() {
        Err("Type a key first.")
    } else if key.contains('/') {
        Err("A key can't contain /.")
    } else if key.starts_with(char::is_whitespace) || key.ends_with(char::is_whitespace) {
        Err("A key can't start or end with a space.")
    } else if key == "." || key == ".." {
        Err("A key can't be . or ..")
    } else {
        Ok(())
    }
}

/// Editors add a final newline the value did not have. Drop one, unless the
/// value had it before.
pub fn from_editor(before: &str, after: &str) -> String {
    if before.ends_with('\n') {
        return after.to_string();
    }
    after.strip_suffix('\n').unwrap_or(after).to_string()
}

pub fn json_warning(old: &str, new: &str) -> Option<&'static str> {
    let was_json = serde_json::from_str::<serde_json::Value>(old).is_ok();
    let is_json = serde_json::from_str::<serde_json::Value>(new).is_ok();
    (was_json && !is_json).then_some("The old value was JSON. The new one isn't.")
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReviewLine {
    Key(String),
    Label(&'static str),
    Old(String),
    New(String),
    Note(String),
}

/// `original` is `None` for an add, which shows every non-empty field as new.
/// A hidden value never appears in the lines.
pub fn review(
    original: Option<&Variable>,
    key: &str,
    value: &str,
    description: &str,
    hidden: bool,
) -> Vec<ReviewLine> {
    let old_value = original.map(value_of).unwrap_or("");
    let old_description = original.map(description_of).unwrap_or("");
    let mut out = vec![ReviewLine::Key(key.to_string())];

    let value_changed = value != old_value;
    if value_changed {
        out.push(ReviewLine::Label("value"));
        if hidden {
            out.push(ReviewLine::Note("value changed (hidden)".to_string()));
        } else {
            push_lines(&mut out, old_value, value);
        }
    }
    let description_changed = description_changed(old_description, description);
    if description_changed {
        out.push(ReviewLine::Label("description"));
        push_lines(&mut out, old_description, description);
    }

    if !value_changed && !description_changed {
        out.push(ReviewLine::Note("Nothing changed.".to_string()));
        return out;
    }
    if value_changed && let Some(w) = json_warning(old_value, value) {
        out.push(ReviewLine::Note(w.to_string()));
    }
    out.push(ReviewLine::Note(SPREAD.to_string()));
    out.push(ReviewLine::Note(BACKEND.to_string()));
    out
}

/// A final line break shows as an empty last line. Empty text has no lines.
fn split_lines(text: &str) -> impl Iterator<Item = &str> {
    (!text.is_empty())
        .then(|| text.split('\n'))
        .into_iter()
        .flatten()
        .map(|l| l.strip_suffix('\r').unwrap_or(l))
}

fn push_lines(out: &mut Vec<ReviewLine>, old: &str, new: &str) {
    out.extend(split_lines(old).map(|l| ReviewLine::Old(l.to_string())));
    out.extend(split_lines(new).map(|l| ReviewLine::New(l.to_string())));
    if new.strip_suffix('\n') == Some(old) {
        out.push(ReviewLine::Note(
            "Adds a line break at the end.".to_string(),
        ));
    } else if old.strip_suffix('\n') == Some(new) {
        out.push(ReviewLine::Note(
            "Removes the line break at the end.".to_string(),
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v(key: &str, value: Option<&str>, description: Option<&str>) -> Variable {
        Variable {
            key: key.to_string(),
            value: value.map(str::to_string),
            description: description.map(str::to_string),
        }
    }

    fn note(s: &str) -> ReviewLine {
        ReviewLine::Note(s.to_string())
    }

    fn tail() -> Vec<ReviewLine> {
        vec![note(SPREAD), note(BACKEND)]
    }

    #[test]
    fn nothing_changed_is_none() {
        assert_eq!(edit(&v("k", Some("a"), Some("d")), "a", "d"), None);
    }

    #[test]
    fn a_value_change_keeps_the_description_out() {
        assert_eq!(
            edit(&v("k", Some("a"), Some("d")), "b", "d"),
            Some(VariableEdit {
                value: "b".into(),
                value_changed: true,
                description: None
            })
        );
    }

    #[test]
    fn a_description_only_change_still_carries_the_value() {
        assert_eq!(
            edit(&v("k", Some("a"), Some("d")), "a", "e"),
            Some(VariableEdit {
                value: "a".into(),
                value_changed: false,
                description: Some("e".into())
            })
        );
    }

    #[test]
    fn emptying_the_description_sends_empty() {
        let e = edit(&v("k", Some("a"), Some("d")), "a", "").unwrap();
        assert_eq!(e.description, Some(String::new()));
    }

    #[test]
    fn a_null_value_counts_as_empty() {
        let o = v("k", None, Some("d"));
        assert_eq!(edit(&o, "", "d"), None);
        assert!(edit(&o, "x", "d").unwrap().value_changed);
        let want = [
            vec![
                ReviewLine::Key("k".into()),
                ReviewLine::Label("value"),
                ReviewLine::New("x".into()),
            ],
            tail(),
        ]
        .concat();
        assert_eq!(review(Some(&o), "k", "x", "d", false), want);
    }

    #[test]
    fn same_ignores_null_versus_empty_and_sees_any_other_change() {
        let a = v("k", None, None);
        assert!(same(&a, &v("k", Some(""), Some(""))));
        assert!(!same(&a, &v("k", Some("x"), None)));
        assert!(!same(&a, &v("k", None, Some("x"))));
    }

    #[test]
    fn check_key_refuses_empty_blank_and_slash() {
        assert_eq!(check_key(""), Err("Type a key first."));
        assert_eq!(check_key("  "), Err("Type a key first."));
        assert_eq!(check_key("a/b"), Err("A key can't contain /."));
        assert_eq!(check_key("a b"), Ok(()));
    }

    #[test]
    fn check_key_refuses_edge_spaces_and_dot_keys() {
        let space = Err("A key can't start or end with a space.");
        assert_eq!(check_key("write_x "), space);
        assert_eq!(check_key(" write_x"), space);
        let dots = Err("A key can't be . or ..");
        assert_eq!(check_key("."), dots);
        assert_eq!(check_key(".."), dots);
        for ok in ["...", ".x", "x.", "a.b"] {
            assert_eq!(check_key(ok), Ok(()), "{ok}");
        }
    }

    #[test]
    fn editor_final_newline_is_dropped_only_when_it_was_not_there() {
        assert_eq!(from_editor("a", "a\n"), "a");
        assert_eq!(from_editor("a\n", "a\n"), "a\n");
        assert_eq!(from_editor("a", "a\n\n"), "a\n");
    }

    #[test]
    fn json_turned_into_text_warns() {
        assert_eq!(
            json_warning("[1]", "[1"),
            Some("The old value was JSON. The new one isn't.")
        );
        assert_eq!(json_warning("x", "y"), None);
        assert_eq!(json_warning("[1]", "[2]"), None);
    }

    #[test]
    fn review_shows_old_and_new_lines_per_changed_field() {
        let o = v("k", Some("a\nb"), Some("d"));
        let got = review(Some(&o), "k", "a\nc", "d", false);
        let want = [
            vec![
                ReviewLine::Key("k".into()),
                ReviewLine::Label("value"),
                ReviewLine::Old("a".into()),
                ReviewLine::Old("b".into()),
                ReviewLine::New("a".into()),
                ReviewLine::New("c".into()),
            ],
            tail(),
        ]
        .concat();
        assert_eq!(got, want);
    }

    #[test]
    fn adding_a_final_line_break_shows_an_empty_line_and_a_note() {
        let o = v("k", Some("one"), Some("d"));
        let got = review(Some(&o), "k", "one\n", "e", false);
        let want = [
            vec![
                ReviewLine::Key("k".into()),
                ReviewLine::Label("value"),
                ReviewLine::Old("one".into()),
                ReviewLine::New("one".into()),
                ReviewLine::New(String::new()),
                note("Adds a line break at the end."),
                ReviewLine::Label("description"),
                ReviewLine::Old("d".into()),
                ReviewLine::New("e".into()),
            ],
            tail(),
        ]
        .concat();
        assert_eq!(got, want);
    }

    #[test]
    fn removing_a_final_line_break_shows_an_empty_line_and_a_note() {
        let o = v("k", Some("one\n"), None);
        let got = review(Some(&o), "k", "one", "", false);
        let want = [
            vec![
                ReviewLine::Key("k".into()),
                ReviewLine::Label("value"),
                ReviewLine::Old("one".into()),
                ReviewLine::Old(String::new()),
                ReviewLine::New("one".into()),
                note("Removes the line break at the end."),
            ],
            tail(),
        ]
        .concat();
        assert_eq!(got, want);
    }

    #[test]
    fn other_multi_line_changes_have_no_line_break_note() {
        for (old, new) in [("a\nb", "a\nc\n"), ("a\nb\n", "a\nc\n"), ("a\n", "a\n\nb")] {
            let got = review(Some(&v("k", Some(old), None)), "k", new, "", false);
            for n in [
                "Adds a line break at the end.",
                "Removes the line break at the end.",
            ] {
                assert!(!got.contains(&note(n)), "{old:?} {new:?}: {got:?}");
            }
        }
    }

    #[test]
    fn a_description_with_line_breaks_left_as_loaded_is_unchanged() {
        for (raw, shown) in [("a\r\nb", "a\r b"), ("a\nb", "a b")] {
            let o = v("k", Some("x"), Some(raw));
            assert_eq!(edit(&o, "x", shown), None, "{raw:?}");
            assert_eq!(
                edit(&o, "y", shown),
                Some(VariableEdit {
                    value: "y".into(),
                    value_changed: true,
                    description: None
                }),
                "{raw:?}"
            );
            assert_eq!(
                review(Some(&o), "k", "x", shown, false),
                vec![ReviewLine::Key("k".into()), note("Nothing changed.")],
                "{raw:?}"
            );
            let want = [
                vec![
                    ReviewLine::Key("k".into()),
                    ReviewLine::Label("value"),
                    ReviewLine::Old("x".into()),
                    ReviewLine::New("y".into()),
                ],
                tail(),
            ]
            .concat();
            assert_eq!(review(Some(&o), "k", "y", shown, false), want, "{raw:?}");
            let typed = format!("{shown}c");
            assert_eq!(
                edit(&o, "x", &typed).unwrap().description,
                Some(typed),
                "{raw:?}"
            );
        }
    }

    #[test]
    fn a_hidden_value_shows_no_lines() {
        let o = v("k", Some("secret"), None);
        let got = review(Some(&o), "k", "other", "", true);
        let want = [
            vec![
                ReviewLine::Key("k".into()),
                ReviewLine::Label("value"),
                note("value changed (hidden)"),
            ],
            tail(),
        ]
        .concat();
        assert_eq!(got, want);
    }

    #[test]
    fn an_add_review_shows_every_field_as_new() {
        let got = review(None, "k", "x", "why", false);
        let want = [
            vec![
                ReviewLine::Key("k".into()),
                ReviewLine::Label("value"),
                ReviewLine::New("x".into()),
                ReviewLine::Label("description"),
                ReviewLine::New("why".into()),
            ],
            tail(),
        ]
        .concat();
        assert_eq!(got, want);
    }

    #[test]
    fn nothing_changed_review_is_key_and_note() {
        let o = v("k", Some("a"), None);
        assert_eq!(
            review(Some(&o), "k", "a", "", false),
            vec![ReviewLine::Key("k".into()), note("Nothing changed.")]
        );
    }

    #[test]
    fn the_json_warning_comes_after_the_changed_fields() {
        let o = v("k", Some("[1]"), None);
        let got = review(Some(&o), "k", "[1", "", false);
        let n = got.len();
        assert_eq!(
            got[n - 3],
            note("The old value was JSON. The new one isn't.")
        );
    }
}
