use std::time::Instant;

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

    fn new(message: String, kind: ToastKind) -> Toast {
        Toast {
            message,
            kind,
            shown_at: Instant::now(),
        }
    }
}

/// A modal dialog. None exist yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Dialog {}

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
}

impl UiState {
    pub fn new(vim_mode: bool) -> UiState {
        UiState {
            toasts: Vec::new(),
            dialog: None,
            terminal_requests: Vec::new(),
            vim_mode,
        }
    }
}
