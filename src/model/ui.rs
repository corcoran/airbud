use std::cell::Cell;
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToastKind {
    Info,
    Error,
}

#[derive(Debug, Clone)]
pub struct Toast {
    pub message: String,
    pub kind: ToastKind,
    pub shown_at: Instant,
}

impl Toast {
    pub fn info(message: impl Into<String>) -> Toast {
        Toast::new(message.into(), ToastKind::Info)
    }

    pub fn error(message: impl Into<String>) -> Toast {
        Toast::new(message.into(), ToastKind::Error)
    }

    /// How long the toast stays up. Errors stay longer so they can be read.
    pub fn lifetime(&self) -> Duration {
        match self.kind {
            ToastKind::Info => Duration::from_millis(1500),
            ToastKind::Error => Duration::from_secs(6),
        }
    }

    fn new(message: String, kind: ToastKind) -> Toast {
        Toast {
            message,
            kind,
            shown_at: Instant::now(),
        }
    }
}

/// A modal dialog.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Dialog {
    /// Plain lines, scrolled from `scroll`.
    Text {
        title: String,
        lines: Vec<String>,
        scroll: usize,
    },
    /// Every visible tag with its DAG count. Enter filters to the selected one.
    TagList {
        items: Vec<(String, usize)>,
        selected: usize,
    },
    /// The local tags of one DAG. `input` is the name being typed after `a`.
    TagEdit {
        dag_id: String,
        tags: Vec<String>,
        selected: usize,
        input: Option<String>,
    },
}

/// Something a handler asks the main loop to do with the terminal
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TerminalRequest {
    /// Copy text to the terminal's clipboard with OSC 52
    Copy(String),
    /// Hand the terminal to a program and wait for it to exit
    RunInTerminal { program: String, args: Vec<String> },
    /// Start a program without waiting for it or giving it the terminal
    OpenInBackground { program: String, args: Vec<String> },
}

#[derive(Debug, Clone)]
pub struct UiState {
    pub toasts: Vec<Toast>,
    pub dialog: Option<Dialog>,
    pub terminal_requests: Vec<TerminalRequest>,
    pub vim_mode: bool,
    /// `S` shows the startup panel even when the DAG list has loaded.
    pub startup_forced: bool,
    /// The DAG the user moved the list cursor to. A refresh moves the cursor to follow it.
    pub selected_dag: Option<String>,
    /// The cursor is on the import-error banner above the list.
    pub banner_focus: bool,
    /// First list line on screen. Drawing keeps the cursor inside the window.
    pub list_offset: Cell<usize>,
}

impl UiState {
    pub fn new(vim_mode: bool) -> UiState {
        UiState {
            toasts: Vec::new(),
            dialog: None,
            terminal_requests: Vec::new(),
            vim_mode,
            startup_forced: false,
            selected_dag: None,
            banner_focus: false,
            list_offset: Cell::new(0),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_toasts_outlast_info_toasts() {
        assert_eq!(Toast::info("x").lifetime(), Duration::from_millis(1500));
        assert_eq!(Toast::error("x").lifetime(), Duration::from_secs(6));
    }
}
