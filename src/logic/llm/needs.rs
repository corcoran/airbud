//! The Airflow Variables and Connections a DAG's code reads, found by scanning Python source text.
//! Only names and defaults are read from the code; values never pass through here.

use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;

use regex::Regex;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum NeedKind {
    Variable,
    Connection,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Need {
    pub kind: NeedKind,
    /// `None` when the name is not a string or a module-level string constant.
    pub name: Option<String>,
    /// The default expression as written, for example `"staging"` or `5`.
    pub default: Option<String>,
    /// `path:line`, 1-based.
    pub at: String,
    /// The matched call as written, cut at a word boundary near 60 characters.
    pub call: String,
    /// Set when the name is one of several values a constant can hold.
    pub via: Option<Via>,
}

/// The constant a name was read through, when that constant holds several values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Via {
    pub constant: String,
    /// 1-based, in file order.
    pub index: usize,
    pub count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NeedStatus {
    Found,
    NotFound,
    NotFoundDefault(String),
    Unknown,
    Unreadable,
}

impl Need {
    /// `known` is `None` when the list could not be loaded.
    pub fn status(&self, known: Option<&HashSet<String>>) -> NeedStatus {
        let Some(name) = &self.name else {
            return NeedStatus::Unreadable;
        };
        let Some(known) = known else {
            return NeedStatus::Unknown;
        };
        if known.contains(name) {
            NeedStatus::Found
        } else if let Some(default) = &self.default {
            NeedStatus::NotFoundDefault(default.clone())
        } else {
            NeedStatus::NotFound
        }
    }
}

/// A line that starts with an assignment to a name: `NAME = `, `NAME: annotation = `, or
/// `NAME += `. Group 3 is the operator of an augmented assignment. A match followed by
/// another `=` is a comparison.
static ASSIGNMENT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"^([ \t]*)([A-Za-z_][A-Za-z0-9_]*)[ \t]*(?::[^=\n]*)?((?:[-+*/%|&^@]|//|\*\*|>>|<<)?)=",
    )
    .unwrap()
});
/// The right-hand side is one plain string literal, alone on its line.
static LITERAL_RHS: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"^(?:"([^"\n\\]*)"|'([^'\n\\]*)')[ \t]*(?:\n|$)"#).unwrap());
/// The same inside parentheses, which may span lines.
static PAREN_RHS: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"^\(\s*(?:"([^"\n\\]*)"|'([^'\n\\]*)')\s*\)[ \t]*(?:\n|$)"#).unwrap()
});
/// `{{ var.value.name`, or `{{ var.value.get(` with group 2 set.
static TEMPLATE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\{\{\s*var\.(?:value|json)\.([A-Za-z_][A-Za-z0-9_]*)(\s*\()?").unwrap()
});
static CONN_KEYWORD: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\b\w*conn_id[ \t]*=([^=,)\n][^,)\n]*)?").unwrap());

const CALL_CUT: usize = 60;

/// One `Need` per (kind, name), variables first, then connections, each by name.
/// Names that could not be read come last within their kind. Values of one constant
/// stay together in value order.
pub fn scan(files: &[(String, String)]) -> Vec<Need> {
    let mut found: Vec<Need> = Vec::new();
    for (path, text) in files {
        let text = strip_comments(text);
        let constants = constants(&text);
        let mut hits = Vec::new();
        scan_calls(
            &text,
            "Variable.get(",
            NeedKind::Variable,
            &constants,
            &mut hits,
        );
        scan_calls(
            &text,
            "get_connection(",
            NeedKind::Connection,
            &constants,
            &mut hits,
        );
        for caps in TEMPLATE.captures_iter(&text) {
            let (whole, name) = (caps.get(0).unwrap(), caps.get(1).unwrap());
            let need = if name.as_str() == "get" && caps.get(2).is_some() {
                let (args, end) = split_args(&text, whole.end());
                expand(
                    NeedKind::Variable,
                    args.first().and_then(|first| resolve(first, &constants)),
                    default_arg(&args),
                    cut(&text[whole.start()..end]),
                )
            } else {
                vec![Need {
                    kind: NeedKind::Variable,
                    name: Some(name.as_str().to_string()),
                    default: None,
                    at: String::new(),
                    call: cut(&text[whole.start()..name.end()]),
                    via: None,
                }]
            };
            hits.extend(need.into_iter().map(|n| (whole.start(), n)));
        }
        for caps in CONN_KEYWORD.captures_iter(&text) {
            let whole = caps.get(0).unwrap();
            let value = caps.get(1).map_or("", |m| m.as_str().trim());
            if value.is_empty() || value == "None" {
                continue;
            }
            let needs = expand(
                NeedKind::Connection,
                resolve(value, &constants),
                None,
                cut(whole.as_str()),
            );
            hits.extend(needs.into_iter().map(|n| (whole.start(), n)));
        }
        hits.sort_by_key(|(offset, _)| *offset);
        for (offset, mut need) in hits {
            let line = text[..offset].matches('\n').count() + 1;
            need.at = format!("{path}:{line}");
            merge(&mut found, need);
        }
    }
    found.sort_by(|a, b| {
        (a.kind, a.name.is_none(), &a.name).cmp(&(b.kind, b.name.is_none(), &b.name))
    });
    by_value_order(found)
}

/// Values of one constant move next to each other, in value order, at the place of
/// whichever of them sorts first by name.
fn by_value_order(sorted: Vec<Need>) -> Vec<Need> {
    let group = |n: &Need| n.via.as_ref().map(|v| (n.kind, v.constant.clone()));
    let mut out = Vec::with_capacity(sorted.len());
    let mut done = Vec::new();
    for need in &sorted {
        match group(need) {
            None => out.push(need.clone()),
            Some(key) => {
                if done.contains(&key) {
                    continue;
                }
                done.push(key.clone());
                let mut same: Vec<&Need> = sorted
                    .iter()
                    .filter(|n| group(n).as_ref() == Some(&key))
                    .collect();
                same.sort_by_key(|n| n.via.as_ref().map(|v| v.index));
                out.extend(same.into_iter().cloned());
            }
        }
    }
    out
}

/// Airflow writes this line, from `airflow/hooks/base.py`, whenever a task opens a connection.
static LOGGED_CONNECTION: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"Retrieving connection '([^'\n]+)'").unwrap());

/// The distinct connection ids that Airflow logged as `Retrieving connection '<id>'`, in
/// first-seen order.
pub fn logged_connections(log: &str) -> Vec<String> {
    let mut ids: Vec<String> = Vec::new();
    for caps in LOGGED_CONNECTION.captures_iter(log) {
        if !ids.contains(&caps[1].to_string()) {
            ids.push(caps[1].to_string());
        }
    }
    ids
}

/// `needs` plus one connection need for each `(id, label)` in `seen` that `needs` does not
/// already list as a connection, ordered as `scan` orders them. `seen` holds the newest
/// sighting of each id first.
pub fn with_logged_connections(needs: &[Need], seen: &[(String, String)]) -> Vec<Need> {
    let mut all = needs.to_vec();
    for (id, label) in seen {
        let listed = all
            .iter()
            .any(|n| n.kind == NeedKind::Connection && n.name.as_deref() == Some(id));
        if !listed {
            all.push(Need {
                kind: NeedKind::Connection,
                name: Some(id.clone()),
                default: None,
                at: format!("seen in the {label} log"),
                call: String::new(),
                via: None,
            });
        }
    }
    all.sort_by(|a, b| {
        (a.kind, a.name.is_none(), &a.name).cmp(&(b.kind, b.name.is_none(), &b.name))
    });
    by_value_order(all)
}

fn merge(found: &mut Vec<Need>, need: Need) {
    if need.name.is_some()
        && let Some(existing) = found
            .iter_mut()
            .find(|e| e.kind == need.kind && e.name == need.name)
    {
        if existing.default.is_none() {
            existing.default = need.default;
        }
        return;
    }
    found.push(need);
}

fn scan_calls(
    text: &str,
    opener: &str,
    kind: NeedKind,
    constants: &Constants,
    hits: &mut Vec<(usize, Need)>,
) {
    for (start, _) in text.match_indices(opener) {
        if text[..start].ends_with("def ") {
            continue;
        }
        let (args, end) = split_args(text, start + opener.len());
        let Some(first) = args.first() else {
            continue;
        };
        let needs = expand(
            kind,
            resolve(first, constants),
            default_arg(&args).filter(|_| kind == NeedKind::Variable),
            cut(&text[start..end]),
        );
        hits.extend(needs.into_iter().map(|n| (start, n)));
    }
}

/// `default_var=…`, else a second argument passed by position.
fn default_arg(args: &[String]) -> Option<String> {
    let named = args.iter().skip(1).find_map(|arg| {
        let rest = arg.strip_prefix("default_var")?.trim_start();
        let value = rest.strip_prefix('=')?;
        (!value.starts_with('=')).then(|| value.trim().to_string())
    });
    named.or_else(|| {
        args.get(1)
            .filter(|arg| !arg.starts_with('*') && !is_keyword(arg))
            .cloned()
    })
}

/// `name=value`, and not `name == value`.
fn is_keyword(arg: &str) -> bool {
    let end = arg
        .find(|c: char| !(c.is_alphanumeric() || c == '_'))
        .unwrap_or(arg.len());
    end > 0
        && arg[end..]
            .trim_start()
            .strip_prefix('=')
            .is_some_and(|rest| !rest.starts_with('='))
}

/// The top-level arguments of the call whose `(` ends just before `from`, trimmed, and the
/// index just past its `)`. Brackets and quotes inside an argument do not end it.
fn split_args(text: &str, from: usize) -> (Vec<String>, usize) {
    let bytes = text.as_bytes();
    let mut args = Vec::new();
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    let mut arg_start = from;
    let mut i = from;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == b'\\' {
                i += 1;
            } else if b == q {
                quote = None;
            }
        } else {
            match b {
                b'"' | b'\'' => quote = Some(b),
                b'(' | b'[' | b'{' => depth += 1,
                b')' | b']' | b'}' if depth == 0 => {
                    push_arg(&mut args, &text[arg_start..i]);
                    return (args, i + 1);
                }
                b')' | b']' | b'}' => depth -= 1,
                b',' if depth == 0 => {
                    push_arg(&mut args, &text[arg_start..i]);
                    arg_start = i + 1;
                }
                _ => {}
            }
        }
        i += 1;
    }
    push_arg(&mut args, &text[arg_start..]);
    (args, bytes.len())
}

fn push_arg(args: &mut Vec<String>, arg: &str) {
    let arg = arg.trim();
    if !arg.is_empty() {
        args.push(arg.to_string());
    }
}

/// The values a name can have, and the constant they came from when there are several.
struct Resolved {
    values: Vec<String>,
    constant: Option<String>,
}

/// Each constant's distinct values, in file order.
type Constants = HashMap<String, Vec<String>>;

/// One `Need` per value. An expression that could not be read gives one `Need` with no name.
fn expand(
    kind: NeedKind,
    resolved: Option<Resolved>,
    default: Option<String>,
    call: String,
) -> Vec<Need> {
    let need = |name, via| Need {
        kind,
        name,
        default: default.clone(),
        at: String::new(),
        call: call.clone(),
        via,
    };
    let Some(resolved) = resolved else {
        return vec![need(None, None)];
    };
    let count = resolved.values.len();
    resolved
        .values
        .into_iter()
        .enumerate()
        .map(|(i, value)| {
            let via = resolved
                .constant
                .clone()
                .filter(|_| count > 1)
                .map(|constant| Via {
                    constant,
                    index: i + 1,
                    count,
                });
            need(Some(value), via)
        })
        .collect()
}

/// A quoted string literal, or a string constant; anything else is unreadable.
fn resolve(expr: &str, constants: &Constants) -> Option<Resolved> {
    let expr = expr.trim();
    if let Some(values) = constants.get(expr) {
        return Some(Resolved {
            values: values.clone(),
            constant: Some(expr.to_string()),
        });
    }
    let quote = expr.chars().next().filter(|c| *c == '"' || *c == '\'')?;
    let inner = expr.strip_prefix(quote)?.strip_suffix(quote)?;
    (!inner.contains(quote) && !inner.contains('\\')).then(|| Resolved {
        values: vec![inner.to_string()],
        constant: None,
    })
}

/// Names assigned only plain strings, at module level or directly inside a top-level
/// `if`/`elif`/`else`. One assignment of any other kind, or one anywhere else in the
/// file, leaves the name out. Lines inside brackets (call arguments, parameters, dict
/// entries) and inside triple-quoted strings are not assignments.
fn constants(text: &str) -> Constants {
    let mut values: Constants = HashMap::new();
    let mut spoiled: HashSet<String> = HashSet::new();
    let mut in_branch = false;
    let mut branch_indent: Option<usize> = None;
    let mut depth = 0usize;
    let mut triple: Option<u8> = None;
    let mut offset = 0;
    for line in text.split_inclusive('\n') {
        let line_at = offset;
        offset += line.len();
        let inside = depth > 0 || triple.is_some();
        let colon = walk(line, &mut depth, &mut triple);
        let trimmed = line.trim();
        if inside || trimmed.is_empty() {
            continue;
        }
        let indent = line.len() - line.trim_start().len();
        let mut top_level = false;
        if indent == 0 {
            top_level = true;
        } else if in_branch {
            let level = *branch_indent.get_or_insert(indent);
            top_level = indent == level;
        }
        let mut assignment = line;
        let mut at = line_at;
        if let Some(keyword) = HEADERS.iter().find(|k| starts_word(trimmed, k)) {
            let body = colon
                .map(|c| &line[c + 1..])
                .filter(|b| !b.trim().is_empty());
            if indent == 0 {
                let branch = matches!(*keyword, "if" | "elif" | "else");
                in_branch = branch && colon.is_some() && body.is_none();
                branch_indent = None;
                top_level = branch;
            }
            let Some(body) = body else {
                continue;
            };
            let skipped = body.len() - body.trim_start().len();
            assignment = body.trim_start();
            at = line_at + (line.len() - body.len()) + skipped;
            top_level = top_level && indent == 0;
        } else if indent == 0 {
            in_branch = false;
            branch_indent = None;
        }
        let Some(caps) = ASSIGNMENT.captures(assignment) else {
            continue;
        };
        let end = caps.get(0).unwrap().end();
        if assignment[end..].starts_with('=') {
            continue;
        }
        let name = caps[2].to_string();
        let rhs = text[at + end..].trim_start_matches([' ', '\t']);
        let literal = (top_level && caps[3].is_empty())
            .then(|| literal_of(rhs))
            .flatten();
        match literal {
            Some(value) => {
                let list = values.entry(name).or_default();
                if !list.contains(&value) {
                    list.push(value);
                }
            }
            None => {
                spoiled.insert(name);
            }
        }
    }
    values.retain(|name, _| !spoiled.contains(name));
    values
}

/// Words that start a compound statement.
const HEADERS: [&str; 13] = [
    "if", "elif", "else", "def", "class", "for", "while", "with", "try", "except", "finally",
    "async", "match",
];

fn starts_word(text: &str, word: &str) -> bool {
    text.strip_prefix(word)
        .is_some_and(|rest| !rest.starts_with(|c: char| c.is_alphanumeric() || c == '_'))
}

/// Moves `depth` (open brackets) and `triple` (an open triple-quoted string, by its quote
/// byte) to the end of `line`, ignoring brackets inside strings. Returns the index of the
/// first `:` outside brackets and strings.
fn walk(line: &str, depth: &mut usize, triple: &mut Option<u8>) -> Option<usize> {
    let bytes = line.as_bytes();
    let mut colon = None;
    let mut quote: Option<u8> = None;
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i];
        if let Some(q) = *triple {
            if c == b'\\' {
                i += 2;
                continue;
            }
            if c == q && bytes[i..].starts_with(&[q, q, q]) {
                *triple = None;
                i += 3;
                continue;
            }
        } else if let Some(q) = quote {
            if c == b'\\' {
                i += 2;
                continue;
            }
            if c == q {
                quote = None;
            }
        } else {
            match c {
                b'"' | b'\'' => {
                    if bytes[i..].starts_with(&[c, c, c]) {
                        *triple = Some(c);
                        i += 3;
                        continue;
                    }
                    quote = Some(c);
                }
                b'(' | b'[' | b'{' => *depth += 1,
                b')' | b']' | b'}' => *depth = depth.saturating_sub(1),
                b':' if *depth == 0 && colon.is_none() => colon = Some(i),
                _ => {}
            }
        }
        i += 1;
    }
    colon
}

/// `rhs` is one plain string literal, alone or in parentheses, with nothing after it.
fn literal_of(rhs: &str) -> Option<String> {
    let caps = LITERAL_RHS
        .captures(rhs)
        .or_else(|| PAREN_RHS.captures(rhs))?;
    let value = caps.get(1).or_else(|| caps.get(2))?;
    Some(value.as_str().to_string())
}

/// Blanks everything after a `#` that is outside quotes, keeping line breaks so line numbers hold.
fn strip_comments(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for line in text.split_inclusive('\n') {
        let mut quote: Option<char> = None;
        let mut escaped = false;
        let mut cut_at = line.len();
        for (i, c) in line.char_indices() {
            if let Some(q) = quote {
                if escaped {
                    escaped = false;
                } else if c == '\\' {
                    escaped = true;
                } else if c == q {
                    quote = None;
                }
            } else if c == '"' || c == '\'' {
                quote = Some(c);
            } else if c == '#' {
                cut_at = i;
                break;
            }
        }
        out.push_str(&line[..cut_at]);
        if cut_at < line.len() && line.ends_with('\n') {
            out.push('\n');
        }
    }
    out
}

/// The call on one line. Over `CALL_CUT` characters it is cut at the last space, comma,
/// parenthesis or `=` that is outside a string literal, and ends with `…`. A call with no
/// such place is cut hard at `CALL_CUT`.
fn cut(call: &str) -> String {
    let flat = call
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .replace("( ", "(")
        .replace(" )", ")");
    let chars: Vec<char> = flat.chars().collect();
    if chars.len() <= CALL_CUT {
        return flat;
    }
    let mut quoted = vec![false; chars.len()];
    let mut quote: Option<char> = None;
    let mut escaped = false;
    for (i, &c) in chars.iter().enumerate() {
        match quote {
            Some(q) => {
                quoted[i] = true;
                if escaped {
                    escaped = false;
                } else if c == '\\' {
                    escaped = true;
                } else if c == q {
                    quote = None;
                }
            }
            None if c == '"' || c == '\'' => {
                quote = Some(c);
                quoted[i] = true;
            }
            None => {}
        }
    }
    let keep = (0..=CALL_CUT)
        .rev()
        .filter(|&i| i < chars.len() && !quoted[i])
        .find_map(|i| match chars[i] {
            ' ' | ',' if i > 0 => Some(i),
            '(' | ')' | '=' if i < CALL_CUT => Some(i + 1),
            _ => None,
        })
        .unwrap_or(CALL_CUT);
    let mut out: String = chars[..keep].iter().collect();
    out.push('…');
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn one(path: &str, text: &str) -> Vec<Need> {
        scan(&[(path.to_string(), text.to_string())])
    }

    fn names(needs: &[Need]) -> Vec<Option<&str>> {
        needs.iter().map(|n| n.name.as_deref()).collect()
    }

    #[test]
    fn finds_variable_reads_with_and_without_defaults() {
        let text = "Variable.get(\"a\")\nVariable.get(\n    \"b\",\n    default_var=\"staging\",\n)\nVariable.get('c', default_var=5)\n";
        let needs = one("dag.py", text);
        assert_eq!(names(&needs), [Some("a"), Some("b"), Some("c")]);
        assert_eq!(needs[0].default, None);
        assert_eq!(needs[1].default.as_deref(), Some("\"staging\""));
        assert_eq!(needs[2].default.as_deref(), Some("5"));
        assert_eq!(needs[0].at, "dag.py:1");
        assert_eq!(needs[1].at, "dag.py:2");
        assert_eq!(needs[2].at, "dag.py:6");
    }

    #[test]
    fn brackets_inside_arguments_do_not_end_the_call() {
        let text = "Variable.get(\"a\", default_var=[(1, 2)])\nVariable.get(\"b\", default_var=None)\nVariable.get(\"c\", default_var=\"x)\")\n";
        let needs = one("dag.py", text);
        assert_eq!(needs[0].default.as_deref(), Some("[(1, 2)]"));
        assert_eq!(needs[1].default.as_deref(), Some("None"));
        assert_eq!(needs[2].default.as_deref(), Some("\"x)\""));
    }

    #[test]
    fn resolves_module_constants() {
        let text = "ENV_VAR = \"environment\"\nVariable.get(ENV_VAR, default_var=\"x\")\n";
        let needs = one("dag.py", text);
        assert_eq!(names(&needs), [Some("environment")]);
        assert_eq!(needs[0].default.as_deref(), Some("\"x\""));

        let text = "PG = \"ddr_postgres\"\nhook = PostgresHook(postgres_conn_id=PG)\n";
        let needs = one("dag.py", text);
        assert_eq!(needs[0].kind, NeedKind::Connection);
        assert_eq!(names(&needs), [Some("ddr_postgres")]);
    }

    #[test]
    fn reports_names_it_cannot_read() {
        let needs = one("lib/x.py", "def f(name):\n    return Variable.get(name)\n");
        assert_eq!(
            needs,
            [Need {
                kind: NeedKind::Variable,
                name: None,
                default: None,
                at: "lib/x.py:2".to_string(),
                call: "Variable.get(name)".to_string(),
                via: None,
            }]
        );
    }

    #[test]
    fn finds_template_and_connection_reads() {
        let text = "a = \"{{ var.value.bucket }}\"\nb = \"{{ var.json.cfg }}\"\nc = S3Hook(aws_conn_id=\"aws_default\")\nd = BaseHook.get_connection(\"slack\")\n";
        let needs = one("dag.py", text);
        let got: Vec<_> = needs.iter().map(|n| (n.kind, n.name.as_deref())).collect();
        assert_eq!(
            got,
            [
                (NeedKind::Variable, Some("bucket")),
                (NeedKind::Variable, Some("cfg")),
                (NeedKind::Connection, Some("aws_default")),
                (NeedKind::Connection, Some("slack")),
            ]
        );
    }

    #[test]
    fn reads_get_calls_in_templates_and_positional_defaults() {
        let text = [
            "a = \"{{ var.value.get('my_var', 'x') }}\"",
            "b = \"{{ var.json.get('cfg') }}\"",
            "c = \"{{ var.value.get('kw', default_var='y') }}\"",
            "Variable.get(\"env\", \"dev\")",
            "Variable.get(\"flag\", deserialize_json=True)",
            "Variable.get(\"spread\", *rest)",
        ]
        .join("\n");
        let needs = one("dag.py", &text);
        let got: Vec<_> = needs
            .iter()
            .map(|n| (n.name.as_deref(), n.default.as_deref(), n.at.as_str()))
            .collect();
        assert_eq!(
            got,
            [
                (Some("cfg"), None, "dag.py:2"),
                (Some("env"), Some("\"dev\""), "dag.py:4"),
                (Some("flag"), None, "dag.py:5"),
                (Some("kw"), Some("'y'"), "dag.py:3"),
                (Some("my_var"), Some("'x'"), "dag.py:1"),
                (Some("spread"), None, "dag.py:6"),
            ]
        );
        assert_eq!(needs[4].call, "{{ var.value.get('my_var', 'x')");
    }

    #[test]
    fn one_line_per_name() {
        let needs = scan(&[
            ("a.py".to_string(), "Variable.get(\"v\")\n".to_string()),
            (
                "b.py".to_string(),
                "\nVariable.get(\"v\", default_var=\"d\")\n".to_string(),
            ),
        ]);
        assert_eq!(needs.len(), 1);
        assert_eq!(needs[0].at, "a.py:1");
        assert_eq!(needs[0].default.as_deref(), Some("\"d\""));
    }

    #[test]
    fn comments_do_not_count() {
        let text = "# Variable.get(\"old\")\nx = 1  # aws_conn_id=\"gone\"\ncolor = \"#fff\"; Variable.get(\"kept\")\n";
        let needs = one("dag.py", text);
        assert_eq!(names(&needs), [Some("kept")]);
    }

    #[test]
    fn orders_by_kind_then_name_with_unreadable_last() {
        let text = "Variable.get(z)\nVariable.get(\"b\")\nVariable.get(\"a\")\nBaseHook.get_connection(\"c\")\n";
        let needs = one("dag.py", text);
        assert_eq!(names(&needs), [Some("a"), Some("b"), None, Some("c")]);
    }

    #[test]
    fn status_wording() {
        let known: HashSet<String> = ["a".to_string()].into();
        let need = |name: Option<&str>, default: Option<&str>| Need {
            kind: NeedKind::Variable,
            name: name.map(str::to_string),
            default: default.map(str::to_string),
            at: "dag.py:1".to_string(),
            call: String::new(),
            via: None,
        };
        assert_eq!(
            need(Some("a"), None).status(Some(&known)),
            NeedStatus::Found
        );
        assert_eq!(
            need(Some("b"), Some("\"x\"")).status(Some(&known)),
            NeedStatus::NotFoundDefault("\"x\"".to_string())
        );
        assert_eq!(
            need(Some("c"), None).status(Some(&known)),
            NeedStatus::NotFound
        );
        assert_eq!(need(Some("a"), None).status(None), NeedStatus::Unknown);
        assert_eq!(
            need(None, None).status(Some(&known)),
            NeedStatus::Unreadable
        );
    }
    type Seen<'a> = (&'a str, Option<(&'a str, usize, usize)>);

    fn conn_names(needs: &[Need]) -> Vec<Seen<'_>> {
        needs
            .iter()
            .map(|n| {
                (
                    n.name.as_deref().unwrap_or("?"),
                    n.via
                        .as_ref()
                        .map(|v| (v.constant.as_str(), v.index, v.count)),
                )
            })
            .collect()
    }

    #[test]
    fn typed_constants_resolve() {
        for decl in [
            "NAME: Final[str] = \"x\"",
            "NAME: str = \"x\"",
            "NAME: typing.Final[str] = 'x'",
            "NAME: Final[str] = (\n    \"x\"\n)",
            "NAME = (\"x\")",
        ] {
            let text = format!("{decl}\nhook = PostgresHook(postgres_conn_id=NAME)\n");
            let needs = one("dag.py", &text);
            assert_eq!(conn_names(&needs), [("x", None)], "{decl}");
        }
    }

    #[test]
    fn constants_that_are_not_one_plain_string_stay_unreadable() {
        for decl in [
            "NAME = \"a\" + \"b\"",
            "NAME = f\"x\"",
            "NAME = \"a\\nb\"",
            "NAME = make()",
            "NAME: str = (\"a\" \"b\")",
        ] {
            let text = format!("{decl}\nhook = PostgresHook(postgres_conn_id=NAME)\n");
            let needs = one("dag.py", &text);
            assert_eq!(conn_names(&needs), [("?", None)], "{decl}");
        }
    }

    #[test]
    fn a_name_set_in_both_branches_gives_one_need_per_value() {
        let text = [
            "ENV: Final[str] = Variable.get(\"env\")",
            "if ENV == \"a\":",
            "    CONN_ID: Final[str] = \"conn_a\"",
            "else:",
            "    CONN_ID: Final[str] = \"conn_b\"",
            "hook = PostgresHook(postgres_conn_id=CONN_ID)",
        ]
        .join("\n");
        let needs = one("dag.py", &text);
        let conns: Vec<_> = needs
            .iter()
            .filter(|n| n.kind == NeedKind::Connection)
            .cloned()
            .collect();
        assert_eq!(
            conn_names(&conns),
            [
                ("conn_a", Some(("CONN_ID", 1, 2))),
                ("conn_b", Some(("CONN_ID", 2, 2)))
            ]
        );
        assert_eq!(conns[0].at, "dag.py:6");
        assert_eq!(conns[1].at, "dag.py:6");
    }

    #[test]
    fn elif_bodies_count_and_repeated_values_are_one() {
        let text = [
            "if a:",
            "    C = \"one\"",
            "elif b:",
            "    C = \"two\"",
            "else:",
            "    C = \"one\"",
            "x = PostgresHook(postgres_conn_id=C)",
        ]
        .join("\n");
        let needs = one("dag.py", &text);
        assert_eq!(
            conn_names(&needs),
            [("one", Some(("C", 1, 2))), ("two", Some(("C", 2, 2)))]
        );
    }

    #[test]
    fn a_branch_with_a_call_keeps_the_name_unreadable() {
        let text = [
            "if a:",
            "    C = \"one\"",
            "else:",
            "    C = lookup()",
            "x = PostgresHook(postgres_conn_id=C)",
        ]
        .join("\n");
        assert_eq!(conn_names(&one("dag.py", &text)), [("?", None)]);
    }

    #[test]
    fn a_name_assigned_inside_a_function_stays_unreadable() {
        let text = [
            "C = \"one\"",
            "def f():",
            "    C = \"two\"",
            "x = PostgresHook(postgres_conn_id=C)",
        ]
        .join("\n");
        assert_eq!(conn_names(&one("dag.py", &text)), [("?", None)]);

        let text = "def f():\n    C = \"two\"\nx = PostgresHook(postgres_conn_id=C)\n";
        assert_eq!(conn_names(&one("dag.py", text)), [("?", None)]);
    }

    #[test]
    fn a_name_assigned_in_a_nested_block_stays_unreadable() {
        let text = [
            "if a:",
            "    C = \"one\"",
            "    if b:",
            "        C = \"two\"",
            "x = PostgresHook(postgres_conn_id=C)",
        ]
        .join("\n");
        assert_eq!(conn_names(&one("dag.py", &text)), [("?", None)]);
    }

    #[test]
    fn values_of_one_constant_print_in_value_order_side_by_side() {
        let text = [
            "if a:",
            "    C = \"zeta\"",
            "else:",
            "    C = \"alpha\"",
            "x = PostgresHook(postgres_conn_id=C)",
            "y = PostgresHook(postgres_conn_id=\"middle\")",
            "z = PostgresHook(postgres_conn_id=\"zzz\")",
        ]
        .join("\n");
        assert_eq!(
            conn_names(&one("dag.py", &text)),
            [
                ("zeta", Some(("C", 1, 2))),
                ("alpha", Some(("C", 2, 2))),
                ("middle", None),
                ("zzz", None),
            ]
        );
    }

    #[test]
    fn a_single_value_annotated_constant_has_no_via() {
        let text = "C: Final[str] = \"only\"\nx = PostgresHook(postgres_conn_id=C)\n";
        let needs = one("dag.py", text);
        assert_eq!(needs[0].via, None);
        assert_eq!(names(&needs), [Some("only")]);
    }

    #[test]
    fn a_call_over_several_lines_reads_as_one_line() {
        let needs = one(
            "dag.py",
            "Variable.get(\n    \"b\",\n    default_var=1,\n)\n",
        );
        assert_eq!(needs[0].call, "Variable.get(\"b\", default_var=1,)");
    }

    #[test]
    fn a_call_of_sixty_characters_or_less_is_whole() {
        let call = format!(
            "Variable.get(n{})",
            "x".repeat(60 - "Variable.get(n)".len())
        );
        assert_eq!(call.chars().count(), 60);
        let needs = one("dag.py", &format!("{call}\n"));
        assert_eq!(needs[0].call, call);
    }

    #[test]
    fn a_longer_call_is_cut_at_the_last_boundary_and_marked() {
        let text = "Variable.get(unknown_one, default_var=some_long_name(arg_one, arg_two))\n";
        let needs = one("dag.py", text);
        assert_eq!(
            needs[0].call,
            "Variable.get(unknown_one, default_var=some_long_name(arg_one…"
        );
    }

    #[test]
    fn a_cut_never_lands_inside_a_string_literal() {
        let text =
            "Variable.get(a_name_for_it, default_var=\"one two three four five six seven\")\n";
        let needs = one("dag.py", text);
        let call = &needs[0].call;
        assert!(call.ends_with('…'), "{call}");
        assert!(!call.contains('"'), "{call}");
        assert_eq!(call, "Variable.get(a_name_for_it, default_var=…");
    }
    #[test]
    fn keyword_lines_inside_brackets_do_not_spoil_a_constant() {
        for inner in [
            "    NAME=\"x\",",
            "    NAME: str = \"x\",",
            "    NAME: foo(a=1),",
        ] {
            let text = format!(
                "NAME = \"v\"\nconfigure(\n{inner}\n)\ndef f(\n{inner}\n):\n    pass\nx = {{\n{inner}\n}}\nhook = PostgresHook(postgres_conn_id=NAME)\n"
            );
            assert_eq!(conn_names(&one("dag.py", &text)), [("v", None)], "{inner}");
        }
        let text = "conn_id = \"x\"\nhook = PostgresHook(\n    postgres_conn_id=conn_id,\n    conn_id=conn_id,\n)\n";
        assert_eq!(conn_names(&one("dag.py", text)), [("x", None)]);
    }

    #[test]
    fn brackets_in_strings_and_triple_quotes_do_not_count() {
        let text = "NAME = \"v\"\nx = \"(\"\ndoc = \"\"\"\n(\nNAME = \"w\"\n\"\"\"\nhook = PostgresHook(postgres_conn_id=NAME)\n";
        assert_eq!(conn_names(&one("dag.py", text)), [("v", None)]);
    }

    #[test]
    fn a_one_line_branch_body_adds_a_value() {
        let text = "C = \"one\"\nif x: C = \"two\"\nh = PostgresHook(postgres_conn_id=C)\n";
        assert_eq!(
            conn_names(&one("dag.py", text)),
            [("one", Some(("C", 1, 2))), ("two", Some(("C", 2, 2)))]
        );
    }

    #[test]
    fn a_one_line_branch_body_with_a_call_spoils_the_name() {
        let text = "if x: C = \"a\"\nelse: C = f()\nh = PostgresHook(postgres_conn_id=C)\n";
        assert_eq!(conn_names(&one("dag.py", text)), [("?", None)]);
    }

    #[test]
    fn a_one_line_body_after_another_header_spoils_the_name() {
        for header in [
            "for i in y:",
            "while x:",
            "with a as b:",
            "try:",
            "def f():",
        ] {
            let text =
                format!("C = \"one\"\n{header} C = \"z\"\nh = PostgresHook(postgres_conn_id=C)\n");
            assert_eq!(conn_names(&one("dag.py", &text)), [("?", None)], "{header}");
        }
        let text =
            "C = \"one\"\nif x:\n    for i in y: C = \"z\"\nh = PostgresHook(postgres_conn_id=C)\n";
        assert_eq!(conn_names(&one("dag.py", text)), [("?", None)]);
    }

    #[test]
    fn a_name_that_starts_like_a_keyword_is_a_plain_assignment() {
        let text = "elsewhere = \"v\"\nh = PostgresHook(postgres_conn_id=elsewhere)\n";
        assert_eq!(conn_names(&one("dag.py", text)), [("v", None)]);
    }

    #[test]
    fn logged_connections_come_in_first_seen_order() {
        let log = "INFO Retrieving connection 'b_db'\nINFO x\nINFO Retrieving connection 'a_api'\n";
        assert_eq!(logged_connections(log), ["b_db", "a_api"]);
    }

    #[test]
    fn logged_connections_ignore_similar_text() {
        let log = "Retrieving connection b_db\nRetrieving connection \"b_db\"\nRetrieving connections 'x'\nRetrieving connection ''\n";
        assert!(logged_connections(log).is_empty());
    }

    #[test]
    fn logged_connections_are_distinct() {
        let log =
            "Retrieving connection 'a'\nRetrieving connection 'b'\nRetrieving connection 'a'\n";
        assert_eq!(logged_connections(log), ["a", "b"]);
    }
}
