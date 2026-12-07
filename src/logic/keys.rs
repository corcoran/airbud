//! The keys of each screen. The keys box and `?` both read this table.

use crate::logic::details::wrap;
use crate::model::{Model, Screen};

/// One key, or a few that belong together.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeyHint {
    /// The key as written on screen, for example `⏎` or `1-4`.
    pub keys: &'static str,
    /// The short text for the keys box.
    pub label: &'static str,
    /// The sentence for `?`.
    pub help: &'static str,
    /// The key changes something in Airflow. Read-only instances don't show it.
    pub writes: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScreenKind {
    DagList,
    DagView,
    Log,
    Code,
    Today,
    Week,
    Variables,
    VariableDetail,
    Connections,
    ConnectionDetail,
    /// The startup panel that shows until the first DAG list arrives. Esc quits.
    Startup,
    /// The startup panel brought back with `S`. Esc closes it.
    StartupForced,
}

impl ScreenKind {
    pub fn of(model: &Model) -> ScreenKind {
        if model.ui.startup_forced {
            return ScreenKind::StartupForced;
        }
        if model.shows_startup() {
            return ScreenKind::Startup;
        }
        match model.nav.base() {
            Screen::DagDetails { .. } => ScreenKind::DagView,
            Screen::TaskLog { .. } => ScreenKind::Log,
            Screen::Code { .. } => ScreenKind::Code,
            Screen::Today { .. } => ScreenKind::Today,
            Screen::Week { .. } => ScreenKind::Week,
            Screen::Variables { .. } if model.varconn.detail.is_some() => {
                ScreenKind::VariableDetail
            }
            Screen::Variables { .. } => ScreenKind::Variables,
            Screen::Connections { .. } if model.varconn.detail.is_some() => {
                ScreenKind::ConnectionDetail
            }
            Screen::Connections { .. } => ScreenKind::Connections,
            _ => ScreenKind::DagList,
        }
    }

    /// Esc goes back from it, instead of the screen being a tab's own.
    pub fn is_drilled_in(self) -> bool {
        matches!(
            self,
            ScreenKind::DagView
                | ScreenKind::Log
                | ScreenKind::Code
                | ScreenKind::VariableDetail
                | ScreenKind::ConnectionDetail
        )
    }

    /// The keys that work on every screen of this kind.
    pub fn everywhere(self) -> Vec<KeyHint> {
        match self {
            ScreenKind::Startup | ScreenKind::StartupForced => vec![LOGIN, HELP, QUIT],
            kind => everywhere_keys(!kind.is_drilled_in()),
        }
    }
}

const fn hint(keys: &'static str, label: &'static str, help: &'static str) -> KeyHint {
    KeyHint {
        keys,
        label,
        help,
        writes: false,
    }
}

const fn write_hint(keys: &'static str, label: &'static str, help: &'static str) -> KeyHint {
    KeyHint {
        keys,
        label,
        help,
        writes: true,
    }
}

/// `keys` without the write keys when the instance is read-only.
pub fn shown(keys: Vec<KeyHint>, writable: bool) -> Vec<KeyHint> {
    if writable {
        keys
    } else {
        keys.into_iter().filter(|k| !k.writes).collect()
    }
}

const HELP: KeyHint = hint("?", "help", "show or hide this help");
const QUIT: KeyHint = hint("q", "quit", "quit");
const WEB: KeyHint = hint("W", "web UI", "open this page in the Airflow web UI");
const LOGIN: KeyHint = hint("A", "log in", "run the instance's login command");
const COPY_FOR_LLM: KeyHint = hint(
    "Y",
    "copy for LLM",
    "copy a summary of this DAG or broken file for an LLM: runs, failures, logs and links, no source files",
);
pub const ERRORS: KeyHint = hint("!", "errors", "show the errors since airbud started");
const TAIL: KeyHint = hint(
    "t",
    "tail",
    "run tail_command to follow a running log in this terminal",
);

/// The keys of the screen on show. The log lists `t` only when the instance has a `tail_command`, and a read-only instance lists no write key.
pub fn shown_keys(model: &Model) -> Vec<KeyHint> {
    let kind = ScreenKind::of(model);
    let mut keys = screen_keys(kind, model.ui.vim_mode);
    let tail = model
        .selected_instance()
        .is_some_and(|i| i.tail_command.is_some());
    if kind == ScreenKind::Log && tail {
        let at = keys
            .iter()
            .position(|k| k.keys == "f")
            .map_or(keys.len(), |i| i + 1);
        keys.insert(at, TAIL);
    }
    let writable = model
        .selected_instance()
        .is_none_or(|i| i.access.can_write());
    shown(keys, writable)
}

/// The keys that work everywhere, the way back first among the ones that stay.
pub fn everywhere_keys(top_level: bool) -> Vec<KeyHint> {
    let instance = hint(
        "i",
        "instance",
        "switch to the next instance (Alt-1 to Alt-9 jump)",
    );
    let list = hint("I", "instances", "list every instance and pick one");
    let zone = hint("z", "time zone", "switch between UTC and local time");
    if top_level {
        vec![
            hint(
                "1-4",
                "tabs",
                "go to DAGs, Schedule, Variables or Connections",
            ),
            instance,
            list,
            zone,
            HELP,
            QUIT,
        ]
    } else {
        vec![
            hint("Esc", "back", "go back one screen (q does too)"),
            instance,
            list,
            zone,
            WEB,
            HELP,
        ]
    }
}

/// The keys of one screen, most important first.
pub fn screen_keys(kind: ScreenKind, vim: bool) -> Vec<KeyHint> {
    let up_down = if vim { "↑↓/jk" } else { "↑↓" };
    let left_right = if vim { "←→/hl" } else { "←→" };
    match kind {
        ScreenKind::DagList => vec![
            hint("⏎", "open", "open the DAG, or show an import error"),
            write_hint("p", "pause", "pause or unpause the DAG"),
            write_hint("t", "trigger", "trigger a run of the DAG"),
            WEB,
            COPY_FOR_LLM,
            hint(
                "/",
                "search",
                "filter DAGs by name or description (Esc clears)",
            ),
            hint(
                up_down,
                "move",
                "move (PgUp/PgDn page, ^U/^D half, gg/G first/last)",
            ),
            hint(
                "Tab",
                "next tag",
                "filter to the next tag in the tag row (Shift-Tab: the previous one)",
            ),
            hint("#", "tags", "list every tag"),
            hint(
                "T",
                "local tags",
                "add or remove this DAG's local tags (kept in tags.yaml on this computer, shown in magenta)",
            ),
            hint("P", "paused", "hide or show paused DAGs"),
            hint("R", "running", "show only running DAGs, or all of them"),
            hint("r", "recheck", "check the selected instance again"),
            hint("S", "startup", "show or hide the startup check"),
        ],
        ScreenKind::DagView => vec![
            hint("L", "log", "open the log of the task"),
            write_hint("x", "clear", "clear the task or run so it runs again"),
            write_hint("m", "mark", "mark the task or run success or failed"),
            write_hint("p", "pause", "pause or unpause the DAG"),
            write_hint("t", "trigger", "trigger a run of the DAG"),
            hint(left_right, "run", "move between runs"),
            hint(up_down, "task", "move between tasks"),
            hint(
                "b",
                "bars",
                "show each task's queued and run time as a bar (b again for squares)",
            ),
            hint("c", "code", "show the DAG's source"),
            COPY_FOR_LLM,
            hint("R", "templates", "show the task's rendered templates"),
            hint("X", "xcom", "show the task's XCom values"),
            hint("E", "events", "show the DAG's event log"),
            hint("D", "docs", "read the task's docs, or the DAG's"),
            hint("[ ]", "tries", "show an earlier or later try"),
            hint(
                "Tab",
                "boxes",
                "move between the grid, the details and the error box (Shift-Tab goes back)",
            ),
        ],
        ScreenKind::Log => vec![
            hint("/", "search", "search the log (n/N step through matches)"),
            hint(
                "n/N",
                "next/prev",
                "jump to the next or previous match, or error when no search is on",
            ),
            hint("[ ]", "tries", "show an earlier or later try"),
            hint(
                "f",
                "follow",
                "keep the end of the log in view (on until the task ends)",
            ),
            hint("w", "wrap", "wrap long lines (on by default)"),
            hint("⏎", "open file", "open the file named on this line"),
            hint("c", "copy", "copy this line"),
            hint("o", "pager", "open the log in your pager"),
            hint(
                up_down,
                "scroll",
                "scroll (PgUp/PgDn page, ^U/^D half, gg/G top/end)",
            ),
        ],
        ScreenKind::Code => vec![
            hint(
                up_down,
                "scroll",
                "scroll (PgUp/PgDn page, ^U/^D half, gg/G top/end)",
            ),
            hint("Tab", "imports", "move between the source and its imports"),
            hint("⏎", "open import", "open the selected import"),
            hint("o", "open local", "open this file in your editor"),
        ],
        ScreenKind::Today => vec![
            hint(left_right, "hour", "move the window by an hour"),
            WEB,
            hint("+/-", "zoom", "show less or more time per column"),
            hint("t", "today", "go back to the current time"),
            hint("Tab", "daily", "switch to the daily view"),
            hint(
                "⏎",
                "open run",
                "open the latest or running run of that DAG",
            ),
            hint(
                up_down,
                "rows",
                "move between DAGs (PgUp/PgDn page, ^U/^D half, gg/G first/last)",
            ),
            hint("Esc", "back", "go back to the DAGs tab"),
        ],
        ScreenKind::Week => vec![
            hint(left_right, "day", "move between days"),
            WEB,
            hint(
                up_down,
                "row",
                "move between DAGs (PgUp/PgDn page, ^U/^D half, gg/G first/last)",
            ),
            hint("t", "today", "go to today"),
            hint("Tab", "timeline", "switch to the timeline view"),
            hint("⏎", "open", "open the run on that day"),
            hint("Esc", "back", "go back to the DAGs tab"),
        ],
        ScreenKind::Variables => vec![
            hint("⏎", "view", "open the variable"),
            write_hint("a", "add", "add a variable"),
            write_hint("e", "edit", "edit the selected variable"),
            write_hint("d", "delete", "delete the selected variable"),
            WEB,
            hint(
                up_down,
                "move",
                "move (PgUp/PgDn page, ^U/^D half, gg/G first/last)",
            ),
            hint("r", "reveal", "reveal the selected value"),
            hint("y", "copy", "copy the value"),
            hint("Esc", "back", "go back to the DAGs tab"),
        ],
        ScreenKind::VariableDetail => vec![
            hint(up_down, "scroll", "scroll the value"),
            write_hint("e", "edit", "edit this variable"),
            write_hint("d", "delete", "delete this variable"),
            hint("r", "reveal", "reveal the hidden value"),
            hint("y", "copy value", "copy the value"),
        ],
        ScreenKind::Connections => vec![
            hint("⏎", "view", "open the connection"),
            write_hint("a", "add", "add a connection"),
            write_hint("e", "edit", "edit the selected connection"),
            write_hint("d", "delete", "delete the selected connection"),
            WEB,
            hint(
                up_down,
                "move",
                "move (PgUp/PgDn page, ^U/^D half, gg/G first/last)",
            ),
            hint("Esc", "back", "go back to the DAGs tab"),
        ],
        ScreenKind::ConnectionDetail => vec![
            hint(up_down, "scroll", "scroll the fields"),
            write_hint("e", "edit", "edit this connection"),
            write_hint("d", "delete", "delete this connection"),
            hint("r", "reveal", "reveal the hidden fields"),
        ],
        ScreenKind::Startup => vec![
            hint("i", "next instance", "check the next instance"),
            hint("r", "recheck", "check the selected instance again"),
            hint("S", "startup", "show or hide this check"),
        ],
        ScreenKind::StartupForced => vec![
            hint("i", "next instance", "check the next instance"),
            hint("r", "recheck", "check the selected instance again"),
            hint("S", "startup", "show or hide this check"),
            hint("Esc", "close", "close this check"),
        ],
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HelpLine {
    Heading(&'static str),
    Key(KeyHint),
    Blank,
}

/// What `?` shows: the screen's keys, then the ones that work everywhere.
/// `A` and `!` work everywhere but stay out of the keys box, so they are added
/// here when `everywhere` lacks them.
pub fn help_lines(screen: &[KeyHint], everywhere: &[KeyHint]) -> Vec<HelpLine> {
    let mut lines = vec![HelpLine::Heading("On this screen")];
    lines.extend(screen.iter().copied().map(HelpLine::Key));
    lines.push(HelpLine::Blank);
    lines.push(HelpLine::Heading("Everywhere"));
    let mut all = everywhere.to_vec();
    for extra in [LOGIN, ERRORS] {
        if !all.contains(&extra) {
            let at = all.iter().position(|k| k.keys == "?").unwrap_or(all.len());
            all.insert(at, extra);
        }
    }
    lines.extend(all.into_iter().map(HelpLine::Key));
    lines
}

/// The width of the keys column in `?`.
pub const KEY_COLUMN: usize = 11;

/// A hint's rows in `?`, each at most `width` columns: the keys, then the
/// sentence, wrapped under itself.
pub fn help_rows(hint: &KeyHint, width: usize) -> Vec<String> {
    wrap(hint.help, width.saturating_sub(KEY_COLUMN))
        .into_iter()
        .enumerate()
        .map(|(i, text)| {
            let keys = if i == 0 { hint.keys } else { "" };
            format!("{keys:<KEY_COLUMN$}{text}")
        })
        .collect()
}

/// A key and its text. The divider is `("│", "")`.
pub type Pair = (&'static str, &'static str);
pub type Row = Vec<Pair>;

const DIVIDER: Pair = ("│", "");

fn width_of(pair: Pair) -> usize {
    pair.0.chars().count() + usize::from(!pair.1.is_empty()) + pair.1.chars().count()
}

fn pair(hint: &KeyHint) -> Pair {
    (hint.keys, hint.label)
}

/// Whether `fit` must keep it: help, and the way back.
fn protected(hint: &KeyHint) -> bool {
    matches!(hint.keys, "?" | "q" | "Esc")
}

/// The keys of the screen, a divider, then the keys that work everywhere, in
/// `rows` rows of `width` columns. Two spaces separate keys. When it doesn't
/// fit, `I` leaves first, then `A`, then keys from the end of the screen's
/// list, then from the end of the everywhere list. Help and the way back stay.
pub fn fit(screen: &[KeyHint], everywhere: &[KeyHint], width: u16, rows: u16) -> Vec<Row> {
    let (width, rows) = (usize::from(width), usize::from(rows.max(1)));
    let mut screen_count = screen.len();
    let mut everywhere: Vec<&KeyHint> = everywhere.iter().collect();
    loop {
        let laid = lay_out(&screen[..screen_count], &everywhere, width);
        if laid.len() <= rows {
            return laid;
        }
        if let Some(at) = everywhere
            .iter()
            .position(|k| k.keys == "I")
            .or_else(|| everywhere.iter().position(|k| k.keys == "A"))
        {
            everywhere.remove(at);
        } else if screen_count > 0 {
            screen_count -= 1;
        } else if let Some(at) = everywhere.iter().rposition(|k| !protected(k)) {
            everywhere.remove(at);
        } else {
            let mut laid = laid;
            laid.truncate(rows);
            return laid;
        }
    }
}

struct Rows {
    rows: Vec<Row>,
    used: usize,
    width: usize,
}

impl Rows {
    fn place(&mut self, item: Pair) {
        let need = width_of(item);
        if self.used > 0 && self.used + 2 + need > self.width {
            self.rows.push(Vec::new());
            self.used = 0;
        }
        self.used += if self.used == 0 { need } else { 2 + need };
        self.rows.last_mut().expect("a row").push(item);
    }

    fn break_row(&mut self) {
        self.rows.push(Vec::new());
        self.used = 0;
    }
}

fn lay_out(screen: &[KeyHint], everywhere: &[&KeyHint], width: usize) -> Vec<Row> {
    let mut out = Rows {
        rows: vec![Vec::new()],
        used: 0,
        width,
    };
    for hint in screen {
        out.place(pair(hint));
    }
    for (at, hint) in everywhere.iter().enumerate() {
        let item = pair(hint);
        if at == 0 && !screen.is_empty() {
            // The divider stays with the key after it. A break replaces it.
            let both = 2 + width_of(DIVIDER) + 2 + width_of(item);
            if out.used + both <= width {
                out.place(DIVIDER);
            } else {
                out.break_row();
            }
        }
        out.place(pair(hint));
    }
    out.rows
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Access;

    const ALL: [ScreenKind; 12] = [
        ScreenKind::DagList,
        ScreenKind::DagView,
        ScreenKind::Log,
        ScreenKind::Code,
        ScreenKind::Today,
        ScreenKind::Week,
        ScreenKind::Variables,
        ScreenKind::VariableDetail,
        ScreenKind::Connections,
        ScreenKind::ConnectionDetail,
        ScreenKind::Startup,
        ScreenKind::StartupForced,
    ];

    fn text(rows: &[Row]) -> String {
        rows.iter()
            .map(|row| {
                row.iter()
                    .map(|(k, l)| {
                        if l.is_empty() {
                            (*k).to_string()
                        } else {
                            format!("{k} {l}")
                        }
                    })
                    .collect::<Vec<_>>()
                    .join("  ")
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn help_lists_bang_errors_under_everywhere() {
        for top in [true, false] {
            let lines = help_lines(&[], &everywhere_keys(top));
            assert!(lines.contains(&HelpLine::Key(ERRORS)), "top level {top}");
            assert!(
                !everywhere_keys(top).contains(&ERRORS),
                "keys box, top level {top}"
            );
        }
        let startup = help_lines(&[], &ScreenKind::Startup.everywhere());
        assert!(startup.contains(&HelpLine::Key(ERRORS)));
        assert_eq!(ERRORS.keys, "!");
        assert_eq!(ERRORS.label, "errors");
        assert_eq!(ERRORS.help, "show the errors since airbud started");
    }

    #[test]
    fn login_works_everywhere() {
        for top in [true, false] {
            let lines = help_lines(&[], &everywhere_keys(top));
            assert!(lines.contains(&HelpLine::Key(LOGIN)), "top level {top}");
            assert!(
                !everywhere_keys(top).contains(&LOGIN),
                "keys box, top level {top}"
            );
        }
        let startup = help_lines(&[], &ScreenKind::Startup.everywhere());
        let count = startup
            .iter()
            .filter(|l| **l == HelpLine::Key(LOGIN))
            .count();
        assert_eq!(count, 1);
        assert!(ScreenKind::Startup.everywhere().contains(&LOGIN));
        assert!(ScreenKind::StartupForced.everywhere().contains(&LOGIN));
        assert_eq!(LOGIN.keys, "A");
        assert_eq!(LOGIN.label, "log in");
    }

    #[test]
    fn login_leaves_a_full_startup_keys_box_before_the_panel_keys() {
        let screen = screen_keys(ScreenKind::Startup, false);
        let everywhere = ScreenKind::Startup.everywhere();
        let all = text(&fit(&screen, &everywhere, 400, 1));
        assert!(all.contains("A log in"), "{all}");
        let width = all.chars().count() as u16;
        let tight = text(&fit(&screen, &everywhere, width - 1, 1));
        assert!(!tight.contains("A log in"), "{tight}");
        for hint in &screen {
            assert!(
                tight.contains(hint.label),
                "{} dropped: {tight}",
                hint.label
            );
        }
    }

    #[test]
    fn t_follows_p_on_the_list_and_the_dag_view() {
        let trigger = write_hint("t", "trigger", "trigger a run of the DAG");
        assert_eq!(screen_keys(ScreenKind::DagList, false)[2], trigger);
        assert_eq!(screen_keys(ScreenKind::DagView, false)[4], trigger);
    }

    #[test]
    fn dag_view_lists_b_for_bars() {
        let bars = KeyHint {
            keys: "b",
            label: "bars",
            help: "show each task's queued and run time as a bar (b again for squares)",
            writes: false,
        };
        assert!(screen_keys(ScreenKind::DagView, false).contains(&bars));
    }

    #[test]
    fn m_follows_x_on_the_dag_view() {
        assert_eq!(
            screen_keys(ScreenKind::DagView, false)[2],
            write_hint("m", "mark", "mark the task or run success or failed")
        );
    }

    #[test]
    fn x_comes_first_of_the_write_keys_on_the_dag_view() {
        assert_eq!(
            screen_keys(ScreenKind::DagView, false)[1],
            write_hint("x", "clear", "clear the task or run so it runs again")
        );
    }

    #[test]
    fn p_is_a_write_key_on_the_list_and_the_dag_view() {
        let list = screen_keys(ScreenKind::DagList, false);
        assert_eq!(list[1].keys, "p");
        assert!(list[1].writes);
        let view = screen_keys(ScreenKind::DagView, false);
        assert_eq!(view[3].keys, "p");
        assert!(view[3].writes);
        for kind in ALL {
            for k in screen_keys(kind, false) {
                let expected = match k.keys {
                    "p" | "t" => matches!(kind, ScreenKind::DagList | ScreenKind::DagView),
                    "x" | "m" => kind == ScreenKind::DagView,
                    "a" | "e" | "d" => {
                        matches!(
                            kind,
                            ScreenKind::Variables
                                | ScreenKind::VariableDetail
                                | ScreenKind::Connections
                                | ScreenKind::ConnectionDetail
                        ) && !(k.keys == "a"
                            && matches!(
                                kind,
                                ScreenKind::VariableDetail | ScreenKind::ConnectionDetail
                            ))
                    }
                    _ => false,
                };
                assert_eq!(k.writes, expected, "{kind:?} {}", k.keys);
            }
        }
    }

    #[test]
    fn variables_list_write_keys_only_when_writable() {
        let keys = screen_keys(ScreenKind::Variables, false);
        let hidden: Vec<_> = shown(keys.clone(), false).iter().map(|k| k.keys).collect();
        for k in ["a", "e", "d"] {
            assert!(!hidden.contains(&k), "{k}");
        }
        let all: Vec<_> = shown(keys, true).iter().map(|k| k.keys).collect();
        for k in ["a", "e", "d"] {
            assert!(all.contains(&k), "{k}");
        }
    }

    #[test]
    fn connections_list_write_keys_only_when_writable() {
        let keys = screen_keys(ScreenKind::Connections, false);
        let hidden: Vec<_> = shown(keys.clone(), false).iter().map(|k| k.keys).collect();
        for k in ["a", "e", "d"] {
            assert!(!hidden.contains(&k), "{k}");
        }
        let all: Vec<_> = shown(keys.clone(), true).iter().map(|k| k.keys).collect();
        for k in ["a", "e", "d"] {
            assert!(all.contains(&k), "{k}");
        }
        assert!(keys.contains(&write_hint("a", "add", "add a connection")));
        assert!(keys.contains(&write_hint("e", "edit", "edit the selected connection")));
        assert!(keys.contains(&write_hint("d", "delete", "delete the selected connection")));
        let detail = screen_keys(ScreenKind::ConnectionDetail, false);
        assert!(detail.contains(&write_hint("e", "edit", "edit this connection")));
        assert!(detail.contains(&write_hint("d", "delete", "delete this connection")));
        assert!(!detail.iter().any(|k| k.keys == "a"));
    }

    #[test]
    fn the_variable_write_keys_have_their_words() {
        let list = screen_keys(ScreenKind::Variables, false);
        assert!(list.contains(&write_hint("a", "add", "add a variable")));
        assert!(list.contains(&write_hint("e", "edit", "edit the selected variable")));
        assert!(list.contains(&write_hint("d", "delete", "delete the selected variable")));
        let detail = screen_keys(ScreenKind::VariableDetail, false);
        assert!(detail.contains(&write_hint("e", "edit", "edit this variable")));
        assert!(detail.contains(&write_hint("d", "delete", "delete this variable")));
        assert!(!detail.iter().any(|k| k.keys == "a"));
    }

    #[test]
    fn shown_drops_write_keys_only_when_not_writable() {
        let keys = screen_keys(ScreenKind::DagList, false);
        assert_eq!(shown(keys.clone(), true), keys);
        let read_only = shown(keys.clone(), false);
        assert_eq!(read_only.len(), keys.len() - 2);
        assert!(read_only.iter().all(|k| !k.writes));
    }

    #[test]
    fn both_kinds_of_read_only_hide_the_write_keys() {
        let mut m = crate::handlers::actions::tests::model_with(false, false);
        for access in [Access::ReadOnlyConfig, Access::ViewOnlyRole] {
            m.instances[0].access = access;
            let keys = shown_keys(&m);
            assert!(keys.iter().all(|k| !k.writes), "{access:?}");
        }
        m.instances[0].access = Access::Writable;
        assert!(shown_keys(&m).iter().any(|k| k.keys == "p"));
    }

    #[test]
    fn every_screen_has_keys() {
        for kind in ALL {
            for vim in [false, true] {
                let keys = screen_keys(kind, vim);
                assert!(!keys.is_empty(), "{kind:?}");
                for k in keys {
                    assert!(!k.keys.is_empty() && !k.label.is_empty() && !k.help.is_empty());
                }
            }
        }
        assert!(
            screen_keys(ScreenKind::DagList, false)
                .iter()
                .any(|k| k.keys == "Tab")
        );
        assert!(
            !screen_keys(ScreenKind::DagView, false)
                .iter()
                .any(|k| k.keys == "T" || k.keys == "P")
        );
        assert!(
            screen_keys(ScreenKind::DagView, false)
                .iter()
                .any(|k| k.keys == "Tab" && k.label == "boxes")
        );
    }

    #[test]
    fn the_dag_view_lists_no_enter_key() {
        // The panel follows the cursor, and Tab reaches the details and the instance list
        assert!(
            !screen_keys(ScreenKind::DagView, false)
                .iter()
                .any(|k| k.keys == "⏎")
        );
    }

    #[test]
    fn the_dag_list_has_r_running_right_after_p_paused() {
        let keys = screen_keys(ScreenKind::DagList, false);
        let at = keys.iter().position(|k| k.keys == "P").unwrap();
        assert_eq!((keys[at + 1].keys, keys[at + 1].label), ("R", "running"));
    }

    #[test]
    fn the_lists_and_pages_go_to_the_top_with_gg() {
        for kind in [
            ScreenKind::DagList,
            ScreenKind::Log,
            ScreenKind::Code,
            ScreenKind::Variables,
            ScreenKind::Connections,
            ScreenKind::Today,
            ScreenKind::Week,
        ] {
            let keys = screen_keys(kind, false);
            assert!(keys.iter().any(|k| k.help.contains("gg/G")), "{kind:?}");
        }
    }

    #[test]
    fn the_page_keys_name_ctrl_u_and_ctrl_d() {
        for kind in [
            ScreenKind::DagList,
            ScreenKind::Log,
            ScreenKind::Code,
            ScreenKind::Variables,
            ScreenKind::Connections,
        ] {
            let keys = screen_keys(kind, false);
            assert!(
                keys.iter()
                    .any(|k| k.help.contains("PgUp/PgDn page, ^U/^D half")),
                "{kind:?}"
            );
        }
    }

    #[test]
    fn control_keys_are_written_with_a_caret() {
        let kinds = [
            ScreenKind::DagList,
            ScreenKind::DagView,
            ScreenKind::Log,
            ScreenKind::Code,
            ScreenKind::Today,
            ScreenKind::Week,
            ScreenKind::Variables,
            ScreenKind::VariableDetail,
            ScreenKind::Connections,
            ScreenKind::ConnectionDetail,
            ScreenKind::Startup,
            ScreenKind::StartupForced,
        ];
        let keys = kinds
            .into_iter()
            .flat_map(|kind| [screen_keys(kind, false), screen_keys(kind, true)])
            .chain([everywhere_keys(true), everywhere_keys(false)])
            .flatten();
        for k in keys {
            let text = format!("{} {} {}", k.keys, k.label, k.help);
            assert!(!text.to_lowercase().contains("ctrl"), "{text}");
        }
    }

    #[test]
    fn y_is_listed_on_the_dag_list_and_the_dag_view() {
        let copy = hint(
            "Y",
            "copy for LLM",
            "copy a summary of this DAG or broken file for an LLM: runs, failures, logs and links, no source files",
        );
        for (kind, after) in [(ScreenKind::DagList, "W"), (ScreenKind::DagView, "c")] {
            for vim in [false, true] {
                let keys = screen_keys(kind, vim);
                let at = keys.iter().position(|k| k.keys == after).unwrap();
                assert_eq!(keys.get(at + 1), Some(&copy), "{kind:?} vim {vim}");
            }
        }
    }

    #[test]
    fn t_is_local_tags_in_the_keys_box() {
        let t = screen_keys(ScreenKind::DagList, false)
            .into_iter()
            .find(|k| k.keys == "T")
            .unwrap();
        assert_eq!(
            t,
            hint(
                "T",
                "local tags",
                "add or remove this DAG's local tags (kept in tags.yaml on this computer, shown in magenta)",
            )
        );
    }

    #[test]
    fn the_log_key_is_capital_l_in_both_modes() {
        for vim in [false, true] {
            let view = screen_keys(ScreenKind::DagView, vim);
            assert_eq!((view[0].keys, view[0].label), ("L", "log"), "vim {vim}");
        }
    }

    #[test]
    fn the_log_keys_start_with_search_and_n_steps_through_matches() {
        let log = screen_keys(ScreenKind::Log, false);
        assert_eq!(
            log[0],
            hint("/", "search", "search the log (n/N step through matches)")
        );
        assert_eq!(log[1].keys, "n/N");
        assert_eq!(
            log[1].help,
            "jump to the next or previous match, or error when no search is on"
        );
    }

    #[test]
    fn everywhere_differs_between_the_top_level_and_drilled_in() {
        let top: Vec<_> = everywhere_keys(true).iter().map(|k| k.keys).collect();
        assert_eq!(top, ["1-4", "i", "I", "z", "?", "q"]);
        let drilled: Vec<_> = everywhere_keys(false).iter().map(|k| k.keys).collect();
        assert_eq!(drilled, ["Esc", "i", "I", "z", "W", "?"]);
    }

    #[test]
    fn fit_drops_the_instance_list_key_before_any_other_key() {
        for top in [true, false] {
            let screen = screen_keys(ScreenKind::DagList, false);
            let everywhere = everywhere_keys(top);
            let full = text(&fit(&screen, &everywhere, 400, 1));
            assert!(full.contains("I instances"), "{full}");
            let width = full.chars().count() as u16 - 1;
            let shorter = text(&fit(&screen, &everywhere, width, 1));
            assert!(!shorter.contains("I instances"), "{shorter}");
            let others = full.replace("I instances  ", "");
            assert_eq!(shorter, others, "only I should have left");
        }
    }

    #[test]
    fn fit_drops_least_important_first_and_keeps_help_and_back() {
        let screen = screen_keys(ScreenKind::DagList, false);
        for top in [true, false] {
            let everywhere = everywhere_keys(top);
            let full = text(&fit(&screen, &everywhere, 400, 1));
            assert!(
                full.contains('│') && full.contains(screen.last().unwrap().label),
                "{full}"
            );
            let mut last = usize::MAX;
            for width in [200u16, 120, 100, 80, 60, 40, 24, 16] {
                let rows = fit(&screen, &everywhere, width, 1);
                let shown = text(&rows);
                let back = if top { "q quit" } else { "Esc back" };
                assert!(
                    shown.contains("? help") && shown.contains(back),
                    "{width}: {shown}"
                );
                let count = rows[0].len();
                assert!(count <= last, "{width}: {shown}");
                last = count;
            }
            // The first screen key outlives the last one.
            let narrow = text(&fit(&screen, &everywhere, 75, 1));
            assert!(narrow.starts_with("⏎ open"), "{narrow}");
            assert!(!narrow.contains(screen.last().unwrap().label), "{narrow}");
        }
    }

    #[test]
    fn fit_drops_everywhere_keys_only_after_every_screen_key() {
        let screen = screen_keys(ScreenKind::Log, false);
        let everywhere = everywhere_keys(false);
        let rows = fit(&screen, &everywhere, 30, 1);
        let shown = text(&rows);
        assert!(
            shown.contains("? help") && shown.contains("Esc back"),
            "{shown}"
        );
        assert!(!shown.contains("│"), "{shown}");
    }

    #[test]
    fn two_rows_hold_more_than_one() {
        let screen = screen_keys(ScreenKind::DagList, false);
        let everywhere = everywhere_keys(true);
        let one = fit(&screen, &everywhere, 80, 1);
        let two = fit(&screen, &everywhere, 80, 2);
        assert_eq!(one.len(), 1);
        assert_eq!(two.len(), 2);
        let count = |rows: &[Row]| rows.iter().map(Vec::len).sum::<usize>();
        assert!(count(&two) > count(&one));
        for row in &two {
            let width: usize = row
                .iter()
                .map(|(k, l)| k.chars().count() + 1 + l.chars().count())
                .sum::<usize>()
                + 2 * row.len().saturating_sub(1);
            assert!(width <= 80 + 2, "{row:?}");
        }
    }

    #[test]
    fn a_short_help_sentence_is_one_row() {
        assert_eq!(help_rows(&QUIT, 66), vec!["q          quit"]);
    }

    #[test]
    fn a_long_help_sentence_wraps_under_its_description() {
        assert_eq!(
            help_rows(&COPY_FOR_LLM, 66),
            vec![
                "Y          copy a summary of this DAG or broken file for an LLM:",
                "           runs, failures, logs and links, no source files",
            ]
        );
    }

    #[test]
    fn every_help_sentence_shows_whole_in_the_help_box() {
        for kind in ALL {
            for vim in [false, true] {
                for line in help_lines(&screen_keys(kind, vim), &kind.everywhere()) {
                    let HelpLine::Key(hint) = line else { continue };
                    let rows = help_rows(&hint, 66);
                    assert!(rows[0].starts_with(hint.keys), "{rows:?}");
                    for row in &rows {
                        assert!(row.chars().count() <= 66, "{kind:?}: {row}");
                    }
                    let text: Vec<String> = rows
                        .iter()
                        .map(|r| r.chars().skip(KEY_COLUMN).collect())
                        .collect();
                    assert_eq!(text.join(" "), hint.help, "{kind:?}");
                }
            }
        }
    }

    #[test]
    fn help_says_what_r_and_enter_really_do() {
        let help = |kind: ScreenKind, keys: &str| {
            screen_keys(kind, false)
                .into_iter()
                .find(|h| h.keys == keys)
                .map(|h| h.help)
        };
        assert_eq!(
            help(ScreenKind::Variables, "r"),
            Some("reveal the selected value")
        );
        assert_eq!(
            help(ScreenKind::VariableDetail, "r"),
            Some("reveal the hidden value")
        );
        assert_eq!(
            help(ScreenKind::ConnectionDetail, "r"),
            Some("reveal the hidden fields")
        );
        assert_eq!(
            help(ScreenKind::Today, "⏎"),
            Some("open the latest or running run of that DAG")
        );
    }
}
