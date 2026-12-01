use regex::{Captures, Regex};
use std::sync::LazyLock;

use crate::logic::secrets;

const MASK: &str = "***";

/// Text with secrets replaced by `***`, and how many were replaced.
/// Values that are already `***` (Airflow's own masks) are not counted.
pub struct Redacted {
    pub text: String,
    pub count: usize,
}

static PRIVATE_KEY: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?s)-----BEGIN [A-Z ]*PRIVATE KEY-----.*?-----END [A-Z ]*PRIVATE KEY-----")
        .unwrap()
});
/// What is left of a private key that a cut split: from its begin line to the
/// end of the text, or from the start of the text to its end line.
static PRIVATE_KEY_HEAD: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?s)-----BEGIN [A-Z ]*PRIVATE KEY-----.*").unwrap());
static PRIVATE_KEY_TAIL: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?s)\A.*-----END [A-Z ]*PRIVATE KEY-----").unwrap());
static URL_PASSWORD: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"([A-Za-z][A-Za-z0-9+.-]*://[^\s:/@]+:)([^\s@/]+)@").unwrap());
static BEARER: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)(\bBearer\s+)[A-Za-z0-9._~+/=-]+").unwrap());
static AWS_KEY: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\b(?:AKIA|ASIA)[A-Z0-9]{16}\b").unwrap());
static JWT: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]*").unwrap());
/// A key, quoted, escape-quoted (`\"key\"`, JSON inside a JSON string) or a bare
/// lowercase or uppercase word; then `:` or `=`; then its value. A quoted value ends
/// at its line. A bare value may open with a quote that never closes and may hold
/// quotes, but never ends on one, so `--password=x"` inside a string keeps its `"`.
static SECRET_KEY_VALUE: LazyLock<Regex> = LazyLock::new(|| {
    let key =
        r#"\\"[A-Za-z0-9_]+\\"|"[A-Za-z0-9_]+"|'[A-Za-z0-9_]+'|\b[a-z0-9_]+\b|\b[A-Z0-9_]+\b"#;
    let plain = r#"[^\s,;&}\]"'\\]"#;
    let quote = r#"["'\\]"#;
    let value = format!(
        r#"\\"[^"\\\n]*\\"|"[^"\n]*"|'[^'\n]*'|{quote}*{plain}(?:{plain}|{quote}+{plain})*"#
    );
    Regex::new(&format!(r"({key})(\s*[:=]\s*)({value})")).unwrap()
});

/// Hides secrets in free text. A key that looks secret (see `secrets::should_hide`)
/// loses its value only when written as an all-lowercase or all-uppercase word or
/// quoted, so camel-case words in error names stay readable. A key that isn't secret
/// keeps its value searchable, so `cmd="--password=x"` is still caught. Token shapes
/// are hidden wherever they appear. Shapes run first so a token inside `key=value`
/// counts once.
pub fn redact(text: &str) -> Redacted {
    let mut count = 0;
    let mut out = text.to_string();
    for re in [
        &*PRIVATE_KEY,
        &*PRIVATE_KEY_TAIL,
        &*PRIVATE_KEY_HEAD,
        &*AWS_KEY,
        &*JWT,
    ] {
        out = re
            .replace_all(&out, |_: &Captures| {
                count += 1;
                MASK
            })
            .into_owned();
    }
    out = BEARER
        .replace_all(&out, |c: &Captures| {
            count += 1;
            format!("{}{MASK}", &c[1])
        })
        .into_owned();
    out = URL_PASSWORD
        .replace_all(&out, |c: &Captures| {
            if &c[2] == MASK {
                return c[0].to_string();
            }
            count += 1;
            format!("{}{MASK}@", &c[1])
        })
        .into_owned();
    let (text, hidden) = hide_secret_values(&out);
    Redacted {
        text,
        count: count + hidden,
    }
}

/// `replace_all` would resume after a whole match, so a key that isn't secret would
/// use up its value unsearched. Here such a match resumes right after its key.
fn hide_secret_values(text: &str) -> (String, usize) {
    const QUOTES: [char; 3] = ['"', '\'', '\\'];
    let mut out = String::with_capacity(text.len());
    let mut count = 0;
    let mut at = 0;
    while let Some(c) = SECRET_KEY_VALUE.captures_at(text, at) {
        let (whole, key, value) = (c.get(0).unwrap(), c.get(1).unwrap(), &c[3]);
        if !secrets::should_hide(key.as_str().trim_matches(QUOTES)) {
            out.push_str(&text[at..key.end()]);
            at = key.end();
            continue;
        }
        if value.trim_matches(QUOTES) == MASK {
            out.push_str(&text[at..whole.end()]);
        } else {
            count += 1;
            let open = ["\\\"", "\"", "'"]
                .into_iter()
                .find(|q| value.starts_with(q))
                .unwrap_or("");
            let closed = !open.is_empty() && value.len() > open.len() && value.ends_with(open);
            let close = if closed { open } else { "" };
            out.push_str(&text[at..key.start()]);
            out.push_str(&format!("{}{}{open}{MASK}{close}", key.as_str(), &c[2]));
        }
        at = whole.end();
    }
    out.push_str(&text[at..]);
    (out, count)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(input: &str, want: &str, count: usize) {
        let got = redact(input);
        assert_eq!(got.text, want);
        assert_eq!(got.count, count);
    }

    #[test]
    fn hides_values_of_secret_keys() {
        check(
            "db_password=hunter2 user=bob",
            "db_password=*** user=bob",
            1,
        );
        check("API_KEY: abc123", "API_KEY: ***", 1);
        check(r#"{"token": "t0k"}"#, r#"{"token": "***"}"#, 1);
    }

    #[test]
    fn hides_values_in_python_style_dicts() {
        check(
            "{'password': 'hunter2', 'user': 'bob'}",
            "{'password': '***', 'user': 'bob'}",
            1,
        );
    }

    #[test]
    fn leaves_camel_case_words_alone() {
        check(
            "InvalidTokenError: Signature has expired",
            "InvalidTokenError: Signature has expired",
            0,
        );
        check(
            "SecretsManagerError: not found",
            "SecretsManagerError: not found",
            0,
        );
    }

    #[test]
    fn hides_token_shapes_anywhere() {
        check(
            "Authorization: Bearer abc.def",
            "Authorization: Bearer ***",
            1,
        );
        check("key AKIAABCDEFGHIJKLMNOP used", "key *** used", 1);
        check("eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.c2ln", "***", 1);
        check(
            "postgresql://bob:pw@db:5432/x",
            "postgresql://bob:***@db:5432/x",
            1,
        );
        check(
            "-----BEGIN RSA PRIVATE KEY-----\nMIIabc\ndef\n-----END RSA PRIVATE KEY-----",
            "***",
            1,
        );
    }

    #[test]
    fn a_private_key_cut_in_two_is_still_hidden() {
        check(
            "before\n-----BEGIN RSA PRIVATE KEY-----\nMIIabc\ndef",
            "before\n***",
            1,
        );
        check(
            "MIIabc\ndef\n-----END RSA PRIVATE KEY-----\nafter",
            "***\nafter",
            1,
        );
        check(
            "MIIa\n-----END PRIVATE KEY-----\nmid\n-----BEGIN PRIVATE KEY-----\nMIIb",
            "***\nmid\n***",
            2,
        );
        check(
            "a\n-----BEGIN RSA PRIVATE KEY-----\nMII\n-----END RSA PRIVATE KEY-----\nb",
            "a\n***\nb",
            1,
        );
    }

    #[test]
    fn secrets_inside_the_value_of_a_plain_key_are_found() {
        check(
            r#"sql="CREATE USER x WITH password='hunter2'""#,
            r#"sql="CREATE USER x WITH password='***'""#,
            1,
        );
        check(
            r#"{"args":"--password=hunter2"}"#,
            r#"{"args":"--password=***"}"#,
            1,
        );
        check(r#"opts="password=hunter2""#, r#"opts="password=***""#, 1);
        check(
            r#"cmd="run --password=x --user=bob""#,
            r#"cmd="run --password=*** --user=bob""#,
            1,
        );
    }

    #[test]
    fn a_quote_that_never_closes_still_hides_the_value() {
        check(r#"password="abc"#, r#"password="***"#, 1);
        check("password='abc", "password='***", 1);
        check(
            "password=\"abc\nnext \"line\"",
            "password=\"***\nnext \"line\"",
            1,
        );
    }

    #[test]
    fn a_quote_inside_a_bare_value_is_part_of_it() {
        check("password=it's", "password=***", 1);
        check(r"password=ab\cd user=bob", "password=*** user=bob", 1);
    }

    #[test]
    fn escaped_json_inside_a_string_is_searched() {
        check(
            r#"{"conf": "{\"password\": \"hunter2\"}"}"#,
            r#"{"conf": "{\"password\": \"***\"}"}"#,
            1,
        );
    }

    #[test]
    fn airflow_masks_stay_and_are_not_counted() {
        check("password=***", "password=***", 0);
    }

    #[test]
    fn plain_text_is_untouched() {
        check(
            "Fetching 3 dates since 2026-11-29",
            "Fetching 3 dates since 2026-11-29",
            0,
        );
    }
}
