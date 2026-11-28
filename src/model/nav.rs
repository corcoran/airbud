#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Screen {
    Home,
    Help,
}

#[derive(Debug, Clone)]
pub struct Nav {
    pub stack: Vec<Screen>,
}

impl Nav {
    pub fn new() -> Nav {
        Nav {
            stack: vec![Screen::Home],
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

    pub fn current(&self) -> &Screen {
        self.stack.last().expect("the stack always holds Home")
    }
}

impl Default for Nav {
    fn default() -> Self {
        Nav::new()
    }
}
