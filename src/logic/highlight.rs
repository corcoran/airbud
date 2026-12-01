//! Python syntax highlighting for the code view. Uses syntect's parser only: it tracks
//! the scope stack, and scopes map to a small set of kinds. Colors are the UI's business.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::OnceLock;

use syntect::parsing::{ParseState, Scope, ScopeStack, ScopeStackOp, SyntaxSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Keyword,
    String,
    Comment,
    Number,
    Function,
    Class,
    Decorator,
    Builtin,
}

/// Kinds by scope prefix. `None` keeps the text plain: operators, symbolic or word, have no
/// color, and the scope stops the search for an outer one. The first prefix that matches wins, so the decorator
/// scopes come before the function scope they share a prefix with. The syntax scopes a
/// decorator's name and `@`, not its arguments.
const SCOPES: &[(&str, Option<Kind>)] = &[
    ("keyword.operator", None),
    ("entity.name.function.decorator", Some(Kind::Decorator)),
    ("meta.decorator", Some(Kind::Decorator)),
    ("variable.annotation", Some(Kind::Decorator)),
    ("punctuation.definition.annotation", Some(Kind::Decorator)),
    ("entity.name.function", Some(Kind::Function)),
    ("entity.name.class", Some(Kind::Class)),
    ("support.function.builtin", Some(Kind::Builtin)),
    ("constant.numeric", Some(Kind::Number)),
    ("comment", Some(Kind::Comment)),
    ("string", Some(Kind::String)),
    ("keyword", Some(Kind::Keyword)),
    ("storage.type", Some(Kind::Keyword)),
    ("storage.modifier", Some(Kind::Keyword)),
];

/// The highlighted char ranges of one line.
pub type LineRanges = Vec<(Range<usize>, Kind)>;

fn syntaxes() -> &'static SyntaxSet {
    static SET: OnceLock<SyntaxSet> = OnceLock::new();
    SET.get_or_init(SyntaxSet::load_defaults_newlines)
}

/// `Some(None)` is a scope that decides the text is plain.
fn kind_of_scope(scope: Scope) -> Option<Option<Kind>> {
    let name = scope.build_string();
    SCOPES
        .iter()
        .find(|(prefix, _)| name.starts_with(prefix))
        .map(|(_, kind)| *kind)
}

/// The kind at the end of the stack: the innermost scope that has one.
fn kind_of_stack(
    stack: &ScopeStack,
    cache: &mut HashMap<Scope, Option<Option<Kind>>>,
) -> Option<Kind> {
    stack
        .as_slice()
        .iter()
        .rev()
        .find_map(|scope| *cache.entry(*scope).or_insert_with(|| kind_of_scope(*scope)))
        .flatten()
}

/// The highlighted char ranges of each line, in order and without overlap. A line that
/// is plain has an empty list. Every line is empty when the parser fails.
pub fn python(lines: &[String]) -> Vec<LineRanges> {
    try_python(lines).unwrap_or_else(|| vec![Vec::new(); lines.len()])
}

fn try_python(lines: &[String]) -> Option<Vec<LineRanges>> {
    let set = syntaxes();
    let syntax = set.find_syntax_by_extension("py")?;
    let mut state = ParseState::new(syntax);
    let mut stack = ScopeStack::new();
    let mut cache = HashMap::new();
    let mut out = Vec::with_capacity(lines.len());
    for line in lines {
        let text = format!("{line}\n");
        let ops = state.parse_line(&text, set).ok()?;
        let char_at: HashMap<usize, usize> = text
            .char_indices()
            .enumerate()
            .map(|(c, (b, _))| (b, c))
            .collect();
        let shown = line.chars().count();
        let mut ranges = LineRanges::new();
        let mut from = 0;
        let mut kind = kind_of_stack(&stack, &mut cache);
        let mut close = |from: usize, to: usize, kind: Option<Kind>| {
            let (from, to) = (from.min(shown), to.min(shown));
            let Some(kind) = kind.filter(|_| from < to) else {
                return;
            };
            match ranges.last_mut() {
                Some((last, k)) if *k == kind && last.end == from => last.end = to,
                _ => ranges.push((from..to, kind)),
            }
        };
        for (byte, op) in ops {
            let at = *char_at.get(&byte).unwrap_or(&shown);
            close(from, at, kind);
            from = at;
            stack.apply(&op).ok()?;
            if !matches!(op, ScopeStackOp::Noop) {
                kind = kind_of_stack(&stack, &mut cache);
            }
        }
        close(from, shown, kind);
        out.push(ranges);
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lines(text: &str) -> Vec<String> {
        text.lines().map(String::from).collect()
    }

    fn text_of(line: &str, range: &Range<usize>) -> String {
        line.chars()
            .skip(range.start)
            .take(range.len())
            .collect::<String>()
    }

    fn kinds(line: &str) -> Vec<(String, Kind)> {
        python(&lines(line))[0]
            .iter()
            .map(|(r, k)| (text_of(line, r), *k))
            .collect()
    }

    #[test]
    fn highlights_keywords_strings_comments() {
        let found = kinds("def f(x):  # hi");
        assert!(found.contains(&("def".into(), Kind::Keyword)), "{found:?}");
        assert!(found.contains(&("f".into(), Kind::Function)), "{found:?}");
        assert!(found.contains(&("# hi".into(), Kind::Comment)), "{found:?}");
        let found = kinds("s = \"a\"");
        assert!(found.contains(&("\"a\"".into(), Kind::String)), "{found:?}");
        let found = kinds("n = 42");
        assert!(found.contains(&("42".into(), Kind::Number)), "{found:?}");
        let found = kinds("print(len(x))");
        assert!(
            found.contains(&("print".into(), Kind::Builtin)),
            "{found:?}"
        );
    }

    #[test]
    fn operators_are_plain_but_keywords_are_not() {
        let found = kinds("x = a == b + 1");
        for op in ["=", "==", "+"] {
            assert!(
                found.iter().all(|(t, _)| !t.contains(op)),
                "{op}: {found:?}"
            );
        }
        let found = kinds("if a and b in c: pass");
        assert!(found.contains(&("if".into(), Kind::Keyword)), "{found:?}");
        for word in ["and", "in"] {
            assert!(found.iter().all(|(t, _)| t != word), "{word}: {found:?}");
        }
        let found = kinds("def f(): pass");
        assert!(found.contains(&("def".into(), Kind::Keyword)), "{found:?}");
    }

    #[test]
    fn highlights_decorator_and_class() {
        let found = kinds("@task");
        assert!(
            found.iter().all(|(_, k)| *k == Kind::Decorator) && !found.is_empty(),
            "{found:?}"
        );
        let found = kinds("class Foo(Base):");
        assert!(
            found.contains(&("class".into(), Kind::Keyword)),
            "{found:?}"
        );
        assert!(found.contains(&("Foo".into(), Kind::Class)), "{found:?}");
    }

    #[test]
    fn ranges_are_in_chars_and_never_overlap() {
        let line = "é = \"日本\"  # ü";
        let found = python(&lines(line)).remove(0);
        assert_eq!(text_of(line, &found[0].0), "\"日本\"");
        let mut end = 0;
        for (range, _) in &found {
            assert!(range.start >= end && range.end <= line.chars().count());
            end = range.end;
        }
        assert!(
            found
                .iter()
                .any(|(r, k)| *k == Kind::Comment && text_of(line, r) == "# ü")
        );
    }

    #[test]
    fn a_string_that_spans_lines_stays_a_string() {
        let src = lines("x = \"\"\"a\nb\n\"\"\"\ny = 1");
        let out = python(&src);
        assert!(
            out[1].iter().any(|(_, k)| *k == Kind::String),
            "{:?}",
            out[1]
        );
        assert!(
            out[3].iter().all(|(_, k)| *k != Kind::String),
            "{:?}",
            out[3]
        );
    }

    #[test]
    fn highlight_handles_big_and_odd_files() {
        let big: Vec<String> = (0..5000)
            .map(|i| format!("def f{i}(x):  # c\n").trim_end().to_string() + " return \"s\" + 1")
            .collect();
        let start = std::time::Instant::now();
        let out = python(&big);
        assert_eq!(out.len(), 5000);
        assert!(
            start.elapsed() < std::time::Duration::from_secs(10),
            "{:?}",
            start.elapsed()
        );
        let odd = lines("x = 'unclosed\n\"\"\"open\n\u{fffd}\u{0}\u{7f}\u{1F600} \\");
        assert_eq!(python(&odd).len(), 3);
        assert!(python(&[]).is_empty());
    }
}
