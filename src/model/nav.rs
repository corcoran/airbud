use chrono::{DateTime, NaiveDate, Utc};

use crate::airflow::client::TiKey;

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
        hide_paused: bool,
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
    /// Every scheduled DAG against the seven days ending at `end_day`. The
    /// runs are `InstanceState::week`.
    Week {
        /// The last day shown, in the display zone. Never after today.
        end_day: NaiveDate,
        /// The day under the cursor, counting from the left.
        col: usize,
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

#[derive(Debug, Clone)]
pub struct Nav {
    pub stack: Vec<Screen>,
}

impl Nav {
    pub fn new() -> Nav {
        Nav {
            stack: vec![Screen::DagList {
                selected: 0,
                hide_paused: false,
            }],
        }
    }

    pub fn push(&mut self, screen: Screen) {
        self.stack.push(screen);
    }

    /// Returns the screen that was closed. The first screen stays.
    pub fn pop(&mut self) -> Option<Screen> {
        if self.stack.len() > 1 {
            self.stack.pop()
        } else {
            None
        }
    }

    /// The screen under any help overlay.
    pub fn base(&self) -> &Screen {
        self.stack
            .iter()
            .rev()
            .find(|s| **s != Screen::Help)
            .expect("the stack always holds the root screen")
    }

    /// The root screen is always the DAG list.
    pub fn list(&self) -> (usize, bool) {
        match self.stack.first() {
            Some(Screen::DagList {
                selected,
                hide_paused,
            }) => (*selected, *hide_paused),
            _ => unreachable!("the root screen is the DAG list"),
        }
    }

    pub fn list_mut(&mut self) -> (&mut usize, &mut bool) {
        match self.stack.first_mut() {
            Some(Screen::DagList {
                selected,
                hide_paused,
            }) => (selected, hide_paused),
            _ => unreachable!("the root screen is the DAG list"),
        }
    }

    pub fn base_mut(&mut self) -> &mut Screen {
        self.stack
            .iter_mut()
            .rev()
            .find(|s| **s != Screen::Help)
            .expect("the stack always holds the root screen")
    }

    pub fn current(&self) -> &Screen {
        self.stack
            .last()
            .expect("the stack always holds the root screen")
    }
}

impl Default for Nav {
    fn default() -> Self {
        Nav::new()
    }
}
