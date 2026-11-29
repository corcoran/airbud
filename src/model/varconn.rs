use std::cell::Cell;

use crate::airflow::types::{Connection, Variable};
use crate::logic::varconn::{connection_rows, variable_lines};
use crate::model::{Model, Screen, WorkerCommand};
use crate::services::instance::Request;

/// One load of the variables or connections screen.
#[derive(Debug, Clone, PartialEq)]
pub enum Loaded<T> {
    Loading,
    Ready(T),
    /// Why it failed, as a sentence for the screen.
    Failed(String),
    /// Airflow said 403: this user may not read it.
    Forbidden,
}

/// The view of one variable or connection opened with Enter.
#[derive(Debug, Clone, PartialEq)]
pub enum Detail {
    Variable {
        variable: Variable,
        revealed: bool,
        scroll: usize,
    },
    Connection {
        id: String,
        connection: Loaded<Connection>,
        revealed: bool,
        scroll: usize,
    },
}

impl Detail {
    pub fn revealed_mut(&mut self) -> &mut bool {
        match self {
            Detail::Variable { revealed, .. } | Detail::Connection { revealed, .. } => revealed,
        }
    }

    pub fn scroll_mut(&mut self) -> &mut usize {
        match self {
            Detail::Variable { scroll, .. } | Detail::Connection { scroll, .. } => scroll,
        }
    }

    /// Lines the body has as drawn.
    pub fn line_count(&self) -> usize {
        match self {
            Detail::Variable {
                variable, revealed, ..
            } => variable_lines(variable, *revealed).len(),
            Detail::Connection {
                connection: Loaded::Ready(c),
                revealed,
                ..
            } => connection_rows(c, *revealed).len(),
            Detail::Connection { .. } => 1,
        }
    }
}

/// What the variables and connections screens hold. It lives only while one
/// of them is open: values are never written anywhere.
#[derive(Debug, Clone)]
pub struct VarConnState {
    pub variables: Loaded<Vec<Variable>>,
    pub connections: Loaded<Vec<Connection>>,
    /// The selected variable's value is shown. Moving the selection clears it.
    pub revealed: bool,
    pub detail: Option<Detail>,
    /// First row on screen. Drawing keeps the cursor inside the window.
    pub offset: Cell<usize>,
    /// Rows the last frame showed, for the page keys.
    pub height: Cell<usize>,
}

impl Default for VarConnState {
    fn default() -> Self {
        VarConnState {
            variables: Loaded::Loading,
            connections: Loaded::Loading,
            revealed: false,
            detail: None,
            offset: Cell::new(0),
            height: Cell::new(0),
        }
    }
}

impl VarConnState {
    pub fn variable_count(&self) -> Option<usize> {
        match &self.variables {
            Loaded::Ready(v) => Some(v.len()),
            _ => None,
        }
    }

    pub fn connection_count(&self) -> Option<usize> {
        match &self.connections {
            Loaded::Ready(c) => Some(c.len()),
            _ => None,
        }
    }
}

impl Model {
    /// Forgets what the variables and connections screens loaded and asks the
    /// selected instance again for the screen that is open.
    pub fn reload_varconn(&mut self) {
        self.varconn = VarConnState::default();
        let request = match self.nav.base() {
            Screen::Variables { .. } => Request::LoadVariables,
            Screen::Connections { .. } => Request::LoadConnections,
            _ => return,
        };
        self.outbox.push(WorkerCommand::Send {
            instance: self.selected,
            request,
        });
    }
}
