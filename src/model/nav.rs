use chrono::{DateTime, NaiveDate, Utc};

use crate::airflow::client::TiKey;
use crate::logic::dag_list::ListFilter;

/// A move of the details grid's cursor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GridMove {
    /// Left: toward older runs.
    Older,
    Newer,
    Up,
    Down,
}

/// What the details grid has selected. Run numbers count from the newest run (0).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum GridCursor {
    /// Nothing: the details panel shows the DAG.
    #[default]
    None,
    /// A column of the run row.
    Run(usize),
    /// A task instance cell. `task` counts down the task order from 0.
    Cell { task: usize, run: usize },
}

impl GridCursor {
    pub fn run(self) -> Option<usize> {
        match self {
            GridCursor::None => None,
            GridCursor::Run(run) | GridCursor::Cell { run, .. } => Some(run),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Screen {
    DagList {
        selected: usize,
        filter: ListFilter,
    },
    DagDetails {
        dag_id: String,
        cursor: GridCursor,
        /// Newest-first index of the first run on screen. Counts back from the right edge.
        scroll: usize,
    },
    /// The log of one try of a task instance. The log itself is `Model::log`.
    TaskLog {
        key: TiKey,
        try_number: u32,
    },
    /// The deployed source of a DAG file and the local modules it imports.
    /// The text itself is `Model::code`.
    Code {
        dag_id: String,
        /// First source line on screen, counting from 0.
        scroll: usize,
        selected_import: Option<usize>,
        focus_imports: bool,
    },
    /// Every DAG on one time axis. The runs are `InstanceState::today`.
    Today {
        /// Left edge of the timeline.
        start: DateTime<Utc>,
        cell_minutes: i64,
        /// The row under the cursor, counting from the top.
        scroll_row: usize,
    },
    /// Every scheduled DAG against the days ending at `end_day`, as many as
    /// `Model::week_day_count`. The runs are `InstanceState::week`.
    Week {
        /// The last day shown, in the display zone. Never after today.
        end_day: NaiveDate,
        /// The day under the cursor, in days back from `end_day`. Past the
        /// oldest day shown it is drawn on the oldest; see `Model::week_col`.
        back: usize,
        /// The row under the cursor, counting from the top.
        scroll_row: usize,
    },
    /// The variables of the selected instance. They are `Model::varconn`.
    Variables {
        selected: usize,
    },
    /// The connections of the selected instance. They are `Model::varconn`.
    Connections {
        selected: usize,
    },
    Help,
    /// The errors since airbud started. Drawn over the screen under it, like help.
    Errors,
}

impl Screen {
    /// Help and the errors page sit on top of the screen under them.
    pub fn is_overlay(&self) -> bool {
        matches!(self, Screen::Help | Screen::Errors)
    }
}

/// What a switch to another instance has sent for the screens it kept. Each
/// flag is set once, so a later check of the same screens sends nothing twice.
#[derive(Debug, Clone, Default)]
pub struct Resume {
    pub dag_loaded: bool,
    pub code_loaded: bool,
    pub log_loaded: bool,
    /// What asking the target about a run of a kept log screen came to, by `(dag id, run id)`.
    pub runs: std::collections::HashMap<(String, String), RunCheck>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunCheck {
    Asked,
    Found,
    Missing,
    /// The lookup failed for another reason. The screen stays and shows the error.
    Failed,
}

/// The four main tabs, in the order of their number keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tab {
    Dags,
    Schedule,
    Variables,
    Connections,
}

impl Tab {
    pub const ALL: [Tab; 4] = [Tab::Dags, Tab::Schedule, Tab::Variables, Tab::Connections];

    pub fn label(self) -> &'static str {
        match self {
            Tab::Dags => "DAGs",
            Tab::Schedule => "Schedule",
            Tab::Variables => "Variables",
            Tab::Connections => "Connections",
        }
    }

    fn index(self) -> usize {
        self as usize
    }
}

/// One stack of screens per tab. Each stack's first screen is fixed: the DAG
/// list, Today or Week, the variables, and the connections. Screens are
/// pushed only on the active tab, and tabs change only at the top level, so
/// the other stacks hold just their root.
#[derive(Debug, Clone)]
pub struct Nav {
    tab: Tab,
    stacks: [Vec<Screen>; 4],
    /// The schedule view that is not the Schedule root: Week while Today shows, and the other way round.
    parked: Screen,
    /// False until `place_schedule`. Until then both schedule views hold placeholder windows.
    schedule_placed: bool,
}

impl Nav {
    pub fn new() -> Nav {
        Nav {
            tab: Tab::Dags,
            stacks: [
                vec![Screen::DagList {
                    selected: 0,
                    filter: ListFilter::default(),
                }],
                vec![Screen::Today {
                    start: DateTime::UNIX_EPOCH,
                    cell_minutes: 60,
                    scroll_row: 0,
                }],
                vec![Screen::Variables { selected: 0 }],
                vec![Screen::Connections { selected: 0 }],
            ],
            parked: Screen::Week {
                end_day: NaiveDate::default(),
                back: 0,
                scroll_row: 0,
            },
            schedule_placed: false,
        }
    }

    pub fn tab(&self) -> Tab {
        self.tab
    }

    pub fn set_tab(&mut self, tab: Tab) {
        self.tab = tab;
    }

    pub fn stack(&self, tab: Tab) -> &[Screen] {
        &self.stacks[tab.index()]
    }

    pub fn active_stack(&self) -> &[Screen] {
        self.stack(self.tab)
    }

    /// Replaces the active tab's stack. Its root must stay first.
    pub fn replace_stack(&mut self, stack: Vec<Screen>) {
        debug_assert_eq!(stack.first(), self.active_stack().first());
        if !stack.is_empty() {
            self.stacks[self.tab.index()] = stack;
        }
    }

    /// The active tab shows its own screen, perhaps under help.
    pub fn at_top_level(&self) -> bool {
        self.active_stack()
            .iter()
            .filter(|s| !s.is_overlay())
            .count()
            == 1
    }

    /// Swaps the Schedule root between Today and Week. Each keeps its window and cursor.
    pub fn toggle_schedule_view(&mut self) {
        std::mem::swap(&mut self.stacks[Tab::Schedule.index()][0], &mut self.parked);
    }

    /// Variables and Connections roots go back to the first row.
    pub fn reset_varconn_cursors(&mut self) {
        for tab in [Tab::Variables, Tab::Connections] {
            if let Some(Screen::Variables { selected } | Screen::Connections { selected }) =
                self.stacks[tab.index()].first_mut()
            {
                *selected = 0;
            }
        }
    }

    /// The first screen of `tab`'s stack.
    pub fn root_mut(&mut self, tab: Tab) -> Option<&mut Screen> {
        self.stacks[tab.index()].first_mut()
    }

    /// Start and zoom of Today, wherever it is, once the schedule is placed.
    pub fn today_window(&self) -> Option<(DateTime<Utc>, i64)> {
        if !self.schedule_placed {
            return None;
        }
        [&self.stacks[Tab::Schedule.index()][0], &self.parked]
            .into_iter()
            .find_map(|s| match s {
                Screen::Today {
                    start,
                    cell_minutes,
                    ..
                } => Some((*start, *cell_minutes)),
                _ => None,
            })
    }

    pub fn schedule_placed(&self) -> bool {
        self.schedule_placed
    }

    /// Calls `place` on both schedule views, the one on show and the parked one.
    pub fn place_schedule(&mut self, mut place: impl FnMut(&mut Screen)) {
        place(&mut self.stacks[Tab::Schedule.index()][0]);
        place(&mut self.parked);
        self.schedule_placed = true;
    }

    pub fn push(&mut self, screen: Screen) {
        self.stacks[self.tab.index()].push(screen);
    }

    /// Returns the screen that was closed. The root stays.
    pub fn pop(&mut self) -> Option<Screen> {
        let stack = &mut self.stacks[self.tab.index()];
        if stack.len() > 1 { stack.pop() } else { None }
    }

    /// The screen under any help overlay.
    pub fn base(&self) -> &Screen {
        self.active_stack()
            .iter()
            .rev()
            .find(|s| !s.is_overlay())
            .expect("each stack holds its root screen")
    }

    pub fn base_mut(&mut self) -> &mut Screen {
        self.stacks[self.tab.index()]
            .iter_mut()
            .rev()
            .find(|s| !s.is_overlay())
            .expect("each stack holds its root screen")
    }

    pub fn current(&self) -> &Screen {
        self.active_stack()
            .last()
            .expect("each stack holds its root screen")
    }

    /// The DAG list's cursor and filter, whichever tab is active.
    pub fn list(&self) -> (usize, ListFilter) {
        match self.stacks[Tab::Dags.index()].first() {
            Some(Screen::DagList { selected, filter }) => (*selected, *filter),
            _ => unreachable!("the DAGs root is the DAG list"),
        }
    }

    pub fn list_mut(&mut self) -> (&mut usize, &mut ListFilter) {
        match self.stacks[Tab::Dags.index()].first_mut() {
            Some(Screen::DagList { selected, filter }) => (selected, filter),
            _ => unreachable!("the DAGs root is the DAG list"),
        }
    }
}

impl Default for Nav {
    fn default() -> Self {
        Nav::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn details(dag: &str) -> Screen {
        Screen::DagDetails {
            dag_id: dag.into(),
            cursor: GridCursor::None,
            scroll: 0,
        }
    }

    fn roots(nav: &Nav) -> Vec<Screen> {
        Tab::ALL.map(|t| nav.stack(t)[0].clone()).to_vec()
    }

    #[test]
    fn the_app_opens_on_dags_and_each_tab_has_its_fixed_root() {
        let nav = Nav::new();
        assert_eq!(nav.tab(), Tab::Dags);
        assert_eq!(
            Tab::ALL.map(Tab::label),
            ["DAGs", "Schedule", "Variables", "Connections"]
        );
        let roots = roots(&nav);
        assert!(matches!(roots[0], Screen::DagList { selected: 0, .. }));
        assert!(matches!(roots[1], Screen::Today { .. }));
        assert_eq!(roots[2], Screen::Variables { selected: 0 });
        assert_eq!(roots[3], Screen::Connections { selected: 0 });
        assert!(Tab::ALL.iter().all(|t| nav.stack(*t).len() == 1));
    }

    #[test]
    fn push_pop_and_base_act_on_the_active_tab_only() {
        let mut nav = Nav::new();
        nav.push(details("a"));
        nav.set_tab(Tab::Schedule);
        assert!(matches!(nav.base(), Screen::Today { .. }));
        nav.push(details("b"));
        assert_eq!(*nav.current(), details("b"));
        nav.set_tab(Tab::Dags);
        assert_eq!(*nav.base(), details("a"));
        assert_eq!(nav.pop(), Some(details("a")));
        assert_eq!(nav.pop(), None, "the root stays");
        assert_eq!(nav.stack(Tab::Schedule).len(), 2);
        assert_eq!(nav.stack(Tab::Dags).len(), 1);
    }

    #[test]
    fn at_top_level_ignores_help() {
        let mut nav = Nav::new();
        assert!(nav.at_top_level());
        nav.push(Screen::Help);
        assert!(nav.at_top_level());
        nav.pop();
        nav.push(details("a"));
        assert!(!nav.at_top_level());
        nav.set_tab(Tab::Variables);
        assert!(nav.at_top_level());
    }

    #[test]
    fn list_reads_the_dags_root_from_any_tab() {
        let mut nav = Nav::new();
        *nav.list_mut().0 = 3;
        nav.set_tab(Tab::Connections);
        assert_eq!(nav.list(), (3, ListFilter::default()));
        nav.list_mut().1.hide_paused = true;
        nav.set_tab(Tab::Dags);
        assert_eq!(
            *nav.base(),
            Screen::DagList {
                selected: 3,
                filter: ListFilter {
                    hide_paused: true,
                    only_running: false
                }
            }
        );
    }

    #[test]
    fn toggle_schedule_view_keeps_each_views_state() {
        let mut nav = Nav::new();
        nav.set_tab(Tab::Schedule);
        if let Screen::Today { scroll_row, .. } = nav.base_mut() {
            *scroll_row = 4;
        }
        nav.toggle_schedule_view();
        let Screen::Week { scroll_row, .. } = nav.base_mut() else {
            panic!("{:?}", nav.base());
        };
        *scroll_row = 2;
        nav.toggle_schedule_view();
        assert!(matches!(nav.base(), Screen::Today { scroll_row: 4, .. }));
        nav.toggle_schedule_view();
        assert!(matches!(nav.base(), Screen::Week { scroll_row: 2, .. }));
        assert_eq!(nav.stack(Tab::Schedule).len(), 1);
    }

    #[test]
    fn placing_the_schedule_reaches_both_views() {
        let mut nav = Nav::new();
        assert!(!nav.schedule_placed());
        nav.toggle_schedule_view();
        let mut seen = Vec::new();
        nav.place_schedule(|view| {
            seen.push(std::mem::discriminant(view));
            if let Screen::Today { scroll_row, .. } | Screen::Week { scroll_row, .. } = view {
                *scroll_row = 9;
            }
        });
        assert!(nav.schedule_placed());
        assert_eq!(seen.len(), 2);
        assert!(matches!(
            nav.stack(Tab::Schedule)[0],
            Screen::Week { scroll_row: 9, .. }
        ));
        nav.toggle_schedule_view();
        assert!(matches!(
            nav.stack(Tab::Schedule)[0],
            Screen::Today { scroll_row: 9, .. }
        ));
    }

    #[test]
    fn replacing_the_active_stack_leaves_the_others_alone() {
        let mut nav = Nav::new();
        nav.set_tab(Tab::Schedule);
        nav.push(details("a"));
        let root = nav.stack(Tab::Schedule)[0].clone();
        nav.replace_stack(vec![root.clone()]);
        assert_eq!(nav.active_stack(), [root]);
        assert_eq!(nav.stack(Tab::Dags).len(), 1);
    }
}
