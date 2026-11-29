//! Which local modules a DAG file imports, and whether the deployed source matches the local file.

use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Comparison {
    Matches,
    Differs,
    NoLocal,
}

/// Line endings and trailing newlines do not count as a difference.
pub fn compare(deployed: &str, local: Option<&str>) -> Comparison {
    let Some(local) = local else {
        return Comparison::NoLocal;
    };
    if normalise(deployed) == normalise(local) {
        Comparison::Matches
    } else {
        Comparison::Differs
    }
}

fn normalise(text: &str) -> String {
    text.replace("\r\n", "\n")
        .trim_end_matches('\n')
        .to_string()
}

/// The files under `dags_root` that `source` imports, sorted. Only files that `exists`.
/// Imports inside functions count; lines that start with `#` do not.
pub fn local_imports(
    source: &str,
    dags_root: &Path,
    exists: &dyn Fn(&Path) -> bool,
) -> Vec<PathBuf> {
    local_imports_from(source, dags_root, dags_root, exists)
}

/// Like `local_imports`, with relative imports resolved from `dag_dir`. They never leave `dags_root`.
pub fn local_imports_from(
    source: &str,
    dags_root: &Path,
    dag_dir: &Path,
    exists: &dyn Fn(&Path) -> bool,
) -> Vec<PathBuf> {
    let dag_dir = if dag_dir.starts_with(dags_root) {
        dag_dir
    } else {
        dags_root
    };
    let mut found = Vec::new();
    for statement in statements(source) {
        for (module, names) in parse(&statement) {
            let Some(base) = module_dir(module.dots, dags_root, dag_dir) else {
                continue;
            };
            let mut check = |dir: &Path, name: &str| {
                for candidate in [
                    dir.join(format!("{name}.py")),
                    dir.join(name).join("__init__.py"),
                ] {
                    if exists(&candidate) {
                        found.push(candidate);
                    }
                }
            };
            // `from . import x` names no module: the folder itself is the package.
            let package = match module.names.split_last() {
                Some((last, parents)) => {
                    let dir = parents.iter().fold(base, |dir, part| dir.join(part));
                    check(&dir, last);
                    dir.join(last)
                }
                None => base,
            };
            for name in &names {
                check(&package, name);
            }
        }
    }
    found.sort();
    found.dedup();
    found
}

struct Module {
    dots: usize,
    names: Vec<String>,
}

/// The import statements of the source, each on one string. Lines that start with `#` are skipped.
fn statements(source: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut lines = source.lines().map(code_of);
    while let Some(line) = lines.next() {
        let line = line.trim();
        if !(line.starts_with("import ") || line.starts_with("from ")) {
            continue;
        }
        let mut statement = line.to_string();
        while (statement.contains('(') && !statement.contains(')')) || statement.ends_with('\\') {
            if statement.ends_with('\\') {
                statement.pop();
            }
            let Some(next) = lines.next() else { break };
            statement.push(' ');
            statement.push_str(next.trim());
        }
        out.push(statement);
    }
    out
}

fn code_of(line: &str) -> &str {
    line.split('#').next().unwrap_or("")
}

/// The modules a statement imports, each with the names taken from it (`from` form only).
fn parse(statement: &str) -> Vec<(Module, Vec<String>)> {
    if let Some(rest) = statement.strip_prefix("import ") {
        return rest
            .split(',')
            .filter_map(|part| module_of(part.split_whitespace().next()?))
            .map(|module| (module, Vec::new()))
            .collect();
    }
    let Some(rest) = statement.strip_prefix("from ") else {
        return Vec::new();
    };
    let Some((module, names)) = rest.split_once(" import ") else {
        return Vec::new();
    };
    let Some(module) = module_of(module.trim()) else {
        return Vec::new();
    };
    let names = names
        .trim()
        .trim_start_matches('(')
        .trim_end_matches(')')
        .split(',')
        .filter_map(|name| name.split_whitespace().next())
        .filter(|name| is_name(name))
        .map(str::to_string)
        .collect();
    vec![(module, names)]
}

fn module_of(text: &str) -> Option<Module> {
    let rest = text.trim_start_matches('.');
    let dots = text.len() - rest.len();
    let names: Vec<String> = if rest.is_empty() {
        Vec::new()
    } else {
        rest.split('.').map(str::to_string).collect()
    };
    let valid = names.iter().all(|n| is_name(n)) && (dots > 0 || !names.is_empty());
    valid.then_some(Module { dots, names })
}

fn is_name(text: &str) -> bool {
    !text.is_empty() && text.chars().all(|c| c.is_alphanumeric() || c == '_')
}

/// The folder an import is looked up in. `None` for a relative import that would leave `dags_root`.
fn module_dir(dots: usize, dags_root: &Path, dag_dir: &Path) -> Option<PathBuf> {
    if dots == 0 {
        return Some(dags_root.to_path_buf());
    }
    let mut dir = dag_dir.to_path_buf();
    for _ in 1..dots {
        dir.pop();
    }
    dir.starts_with(dags_root).then_some(dir)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    fn files(list: &[&str]) -> impl Fn(&Path) -> bool {
        let set: HashSet<PathBuf> = list.iter().map(PathBuf::from).collect();
        move |p| set.contains(p)
    }

    fn found(source: &str, list: &[&str]) -> Vec<String> {
        local_imports(source, Path::new("/d"), &files(list))
            .iter()
            .map(|p| p.to_string_lossy().into_owned())
            .collect()
    }

    #[test]
    fn finds_plain_and_from_imports() {
        let src =
            "import lib.common\nfrom lib.db_helpers import insert_rows\nimport os, helpers as h\n";
        assert_eq!(
            found(
                src,
                &["/d/lib/common.py", "/d/lib/db_helpers.py", "/d/helpers.py"]
            ),
            ["/d/helpers.py", "/d/lib/common.py", "/d/lib/db_helpers.py"]
        );
    }

    #[test]
    fn finds_imports_inside_functions_and_skips_comments() {
        let src =
            "def f():\n    from lib.db_helpers import x\n# import helpers\n    # import other\n";
        assert_eq!(
            found(
                src,
                &["/d/lib/db_helpers.py", "/d/helpers.py", "/d/other.py"]
            ),
            ["/d/lib/db_helpers.py"]
        );
    }

    #[test]
    fn handles_parenthesised_multiline_from_import() {
        let src =
            "from lib import (\n    common,  # the basics\n    db_helpers,\n)\nimport helpers\n";
        assert_eq!(
            found(
                src,
                &[
                    "/d/lib/common.py",
                    "/d/lib/db_helpers.py",
                    "/d/lib/__init__.py",
                    "/d/helpers.py"
                ]
            ),
            [
                "/d/helpers.py",
                "/d/lib/__init__.py",
                "/d/lib/common.py",
                "/d/lib/db_helpers.py"
            ]
        );
    }

    #[test]
    fn handles_backslash_continuation() {
        let src = "from lib.common import a, \\\n    b\nimport helpers\n";
        assert_eq!(
            found(src, &["/d/lib/common.py", "/d/helpers.py"]),
            ["/d/helpers.py", "/d/lib/common.py"]
        );
    }

    #[test]
    fn resolves_package_init() {
        assert_eq!(
            found(
                "import pkg.sub\nfrom pkg import thing\n",
                &["/d/pkg/sub/__init__.py", "/d/pkg/__init__.py"]
            ),
            ["/d/pkg/__init__.py", "/d/pkg/sub/__init__.py"]
        );
    }

    #[test]
    fn skips_stdlib_and_missing() {
        let src = "import os\nimport json\nfrom datetime import datetime\nfrom nothing_here import x\n*\n";
        assert!(found(src, &["/d/lib/common.py"]).is_empty());
    }

    #[test]
    fn sorts_and_deduplicates() {
        let src = "import helpers\nfrom helpers import a\nimport helpers\n";
        assert_eq!(found(src, &["/d/helpers.py"]), ["/d/helpers.py"]);
    }

    #[test]
    fn relative_imports_start_at_the_dag_folder_and_stop_at_the_root() {
        let exists = files(&["/d/sub/mod.py", "/d/up.py", "/d/sub/lib/x.py", "/up.py"]);
        let src = "from . import mod\nfrom .lib import x\nfrom .. import up\nfrom ... import up\nfrom ..up import y\n";
        let got: Vec<String> =
            local_imports_from(src, Path::new("/d"), Path::new("/d/sub"), &exists)
                .iter()
                .map(|p| p.to_string_lossy().into_owned())
                .collect();
        assert_eq!(got, ["/d/sub/lib/x.py", "/d/sub/mod.py", "/d/up.py"]);
    }

    #[test]
    fn module_names_with_odd_characters_are_ignored() {
        let src = "import a/../b\nimport \"x\"\n";
        assert!(found(src, &["/d/a/../b.py"]).is_empty());
    }

    #[test]
    fn header_reports_match_differs_missing() {
        assert_eq!(compare("a\nb\n", Some("a\r\nb")), Comparison::Matches);
        assert_eq!(compare("a\nb", Some("a\nb\n\n")), Comparison::Matches);
        assert_eq!(compare("a\nb\n", Some("a\nc\n")), Comparison::Differs);
        assert_eq!(compare("a", None), Comparison::NoLocal);
    }
}
