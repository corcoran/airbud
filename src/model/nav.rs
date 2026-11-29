#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Screen {
    DagList { selected: usize, hide_paused: bool },
    DagDetails { dag_id: String },
    Help,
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
