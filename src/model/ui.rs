use std::cell::{Cell, RefCell};
use std::collections::HashSet;
use std::time::{Duration, Instant};

use crate::airflow::types::{Connection, Variable};
use crate::logic::conn_types::ConnType;
use crate::logic::connection_edit::ConnectionForm;
use crate::logic::secrets::should_hide;
use crate::logic::text_box::TextBox;
use crate::model::GridMove;
use crate::model::search::SearchBox;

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

/// The DAG view box that takes the keys. `Tab` goes grid, details, error box.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum BoxFocus {
    #[default]
    Grid,
    /// The details box. On a mapped cell, its instance list.
    Details,
    Error,
}

/// A modal dialog.
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::large_enum_variant)]
pub enum Dialog {
    /// Plain lines, scrolled from `scroll`.
    Text {
        title: String,
        lines: Vec<String>,
        scroll: usize,
    },
    /// Every visible tag with its DAG count, and whether it is local. Enter
    /// filters to the selected one.
    TagList {
        items: Vec<(String, usize, bool)>,
        selected: usize,
    },
    /// Every instance with its status. Enter switches to `selected`.
    Instances {
        selected: usize,
    },
    /// The local tags of one DAG. `input` is the name being typed after `a`.
    TagEdit {
        dag_id: String,
        /// The DAG's tags from its own file, fixed while the dialog is open.
        from_dag: Vec<String>,
        tags: Vec<String>,
        selected: usize,
        input: Option<String>,
    },
    Pause(PauseDialog),
    Trigger(TriggerForm),
    Clear(ClearDialog),
    Mark(MarkDialog),
    VariableEdit(VariableDialog),
    VariableDelete(VariableDelete),
    ConnectionEdit(ConnectionDialog),
    ConnectionDelete(ConnectionDelete),
}

/// Asks before deleting one connection. It opens before Airflow's copy
/// arrives, because the list rows leave out the extra.
#[derive(Clone, PartialEq)]
pub struct ConnectionDelete {
    pub instance: usize,
    pub instance_name: String,
    pub production: bool,
    pub id: String,
    /// Airflow's copy, fixed once it arrives. `None` until then, and only Esc
    /// works. The delete stops if Airflow's copy differs by the time it is sent.
    pub opened: Option<Connection>,
    /// The delete has gone out. Only Esc works, and it only hides the dialog.
    pub sending: bool,
}

impl std::fmt::Debug for ConnectionDelete {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectionDelete")
            .field("instance", &self.instance)
            .field("id", &self.id)
            .field("loaded", &self.opened.is_some())
            .field("sending", &self.sending)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionField {
    Id,
    Type,
    Host,
    Schema,
    Login,
    Password,
    Port,
    Description,
    Extra,
}

/// Adds one connection, or edits one. Every box is one line except the extra.
#[derive(Clone, PartialEq)]
pub struct ConnectionDialog {
    pub instance: usize,
    pub instance_name: String,
    pub production: bool,
    /// `None` for an add. While `loading`, a stand-in that holds only the id.
    pub opened: Option<Connection>,
    /// Airflow's copy hasn't arrived yet. Only Esc works.
    pub loading: bool,
    pub id: TextBox,
    pub conn_type: TextBox,
    pub host: TextBox,
    pub schema: TextBox,
    pub login: TextBox,
    pub password: TextBox,
    pub port: TextBox,
    pub description: TextBox,
    pub extra: TextBox,
    /// The types the picker offers, sorted by name.
    pub types: Vec<ConnType>,
    /// The selected row of `types` while the picker is open.
    pub picker: Option<usize>,
    /// Rows the picker drew last frame. Written by the drawing code; 0 until
    /// the picker has been drawn.
    pub picker_rows: Cell<usize>,
    pub focus: ConnectionField,
    pub revealed: bool,
    pub editor_warned: bool,
    pub stage: EditStage,
    /// A form error, an editor problem, or Airflow's refusal.
    pub error: Option<String>,
    /// How far the review is scrolled, in lines.
    pub scroll: usize,
}

impl std::fmt::Debug for ConnectionDialog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectionDialog")
            .field("instance", &self.instance)
            .field("id", &self.id.text())
            .field("stage", &self.stage)
            .finish_non_exhaustive()
    }
}

impl ConnectionDialog {
    pub fn form(&self) -> ConnectionForm {
        ConnectionForm {
            id: self.id.text(),
            conn_type: self.conn_type.text(),
            host: self.host.text(),
            schema: self.schema.text(),
            login: self.login.text(),
            password: self.password.text(),
            port: self.port.text(),
            description: self.description.text(),
            extra: self.extra.text(),
        }
    }

    /// The opened extra held text and has not been revealed. It shows as
    /// stars and takes no edits.
    pub fn extra_hidden(&self) -> bool {
        !self.revealed
            && self
                .opened
                .as_ref()
                .is_some_and(|c| c.extra.as_deref().is_some_and(|e| !e.is_empty()))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VariableField {
    Key,
    Value,
    Description,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EditStage {
    Editing,
    /// What will change, waiting for confirmation.
    Review,
    /// The write has gone out. Only Esc works, and it only hides the dialog.
    Sending,
}

/// Adds one variable, or edits the value and description of one.
#[derive(Debug, Clone, PartialEq)]
pub struct VariableDialog {
    pub instance: usize,
    pub instance_name: String,
    pub production: bool,
    /// `None` for an add. While `loading`, a stand-in that holds only the key.
    pub opened: Option<Variable>,
    /// Airflow's copy hasn't arrived yet. Only Esc works.
    pub loading: bool,
    pub key: TextBox,
    pub value: TextBox,
    pub description: TextBox,
    pub focus: VariableField,
    pub revealed: bool,
    pub editor_warned: bool,
    pub stage: EditStage,
    /// A form error, an editor problem, or Airflow's refusal.
    pub error: Option<String>,
    /// How far the review is scrolled, in lines.
    pub scroll: usize,
}

impl VariableDialog {
    /// The value shows as dots and takes no edits.
    pub fn hidden(&self) -> bool {
        should_hide(&self.key.text()) && !self.revealed
    }
}

/// Asks before deleting one variable.
#[derive(Debug, Clone, PartialEq)]
pub struct VariableDelete {
    pub instance: usize,
    pub instance_name: String,
    pub production: bool,
    /// The variable as the list or the detail view had it. The delete stops
    /// if Airflow's copy differs.
    pub opened: Variable,
    pub revealed: bool,
    /// The delete has gone out. Only Esc works, and it only hides the dialog.
    pub sending: bool,
}

/// What the clear dialog shows under its choices.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Preview {
    /// A dry run is in flight for the choice on screen, or will be sent once
    /// the one in flight answers.
    Asking,
    /// What the choice on screen would clear. Empty means nothing.
    Rows(Vec<crate::logic::clear::PreviewRow>),
    /// Why there is no list.
    Failed(String),
}

/// Picks what to clear in one run and confirms it, after Airflow's dry run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClearDialog {
    pub instance: usize,
    pub instance_name: String,
    pub production: bool,
    pub dag_id: String,
    pub run_id: String,
    /// The run's logical date as `MM-DD HH:MM` in the display zone, or its id.
    pub run_label: String,
    /// `None` on the run row: the run's tasks.
    pub task_id: Option<String>,
    /// Airflow clears every mapped instance of the task in the run.
    pub mapped: bool,
    /// Index into `logic::clear::choices`.
    pub choice: usize,
    /// The dry run in flight. Only one is sent at a time.
    pub asked: Option<crate::airflow::client::Clear>,
    pub preview: Preview,
    /// How far the task list is scrolled, in lines.
    pub scroll: usize,
    /// The clear has gone out. Only Esc works, and it only hides the dialog.
    pub sending: bool,
}

/// What a mark sets state on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MarkTarget {
    /// One task, or one mapped instance when `map_index` is set. `state` is
    /// its state in the grid, `None` when the run's task instances aren't loaded.
    Task {
        task_id: String,
        map_index: Option<i64>,
        state: Option<crate::airflow::types::TiState>,
    },
    Run,
}

/// What the mark dialog shows under its choices.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MarkRows {
    /// The dry run is in flight.
    Asking,
    /// What a task mark would run again.
    Task(crate::logic::mark::Reruns),
    /// What a run mark would change, worked out from the grid.
    Run(crate::logic::mark::RunChange),
    /// Why there is no list.
    Failed(String),
}

/// Sets a task, a mapped instance or a run to success or failed, after a
/// preview of what changes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarkDialog {
    pub instance: usize,
    pub instance_name: String,
    pub production: bool,
    pub dag_id: String,
    pub run_id: String,
    /// The run's logical date as `MM-DD HH:MM` in the display zone, or its id.
    pub run_label: String,
    pub run_state: crate::airflow::types::RunState,
    pub target: MarkTarget,
    /// Index into `logic::mark::CHOICES`.
    pub choice: usize,
    pub rows: MarkRows,
    /// How far the list is scrolled, in lines.
    pub scroll: usize,
    /// The mark has gone out. Only Esc works, and it only hides the dialog.
    pub sending: bool,
}

/// Asks before pausing or unpausing one DAG.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PauseDialog {
    pub instance: usize,
    pub instance_name: String,
    pub production: bool,
    pub dag_id: String,
    /// True for pause, false for unpause. Set when the dialog opens: a refresh
    /// that lands while it is open doesn't change what `y` sends.
    pub pause: bool,
    /// From the DAG's details. `None` until they have loaded.
    pub catchup: Option<bool>,
    /// The write has gone out. Only Esc works, and it only hides the dialog.
    pub sending: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerStage {
    Editing,
    /// Production only: what will be sent, waiting for `y`.
    Summary,
    /// The write has gone out. Only Esc works, and it only hides the form.
    Sending,
}

/// The form that triggers one DAG run. Focus runs over the param fields, then
/// the other-conf line, the logical date and the note.
#[derive(Debug, Clone, PartialEq)]
pub struct TriggerForm {
    pub instance: usize,
    pub instance_name: String,
    pub production: bool,
    pub dag_id: String,
    pub paused: bool,
    /// The display zone's label, for the logical date. It can't change while
    /// the form is open, because the form takes every key.
    pub zone: String,
    /// `None` while the DAG's params are loading.
    pub fields: Option<Vec<crate::logic::trigger::ParamField>>,
    /// A JSON object of the keys no param declares. `{}` at first.
    pub other: String,
    /// Empty means now; otherwise `YYYY-MM-DD HH:MM` in the display zone.
    pub logical_date: String,
    pub note: String,
    pub focus: usize,
    /// A type error, an editor problem, or Airflow's refusal.
    pub error: Option<String>,
    pub stage: TriggerStage,
    /// How far the production summary is scrolled, in lines.
    pub scroll: usize,
}

/// A full-screen view over the details page, closed with Esc. What it shows
/// follows the selected task instance, which cannot change while it is open.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Overlay {
    /// The rendered template fields of the task instance.
    Rendered { selected: usize },
    /// The XCom keys of the task instance. Enter loads the value of `selected`.
    Xcom { selected: usize },
    /// One XCom value.
    XcomValue { key: String },
    /// The DAG's event log.
    Events,
    /// The `doc_md` of `task`, or of the DAG when `None`.
    Docs { task: Option<String> },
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
    /// Delete a temporary file once the requests before it have run
    RemoveFile(std::path::PathBuf),
    /// Hand the terminal to `sh -c command`, an instance's filled `tail_command`, with `env` added
    Tail {
        command: String,
        env: Vec<(String, String)>,
    },
    /// Hand the terminal to `sh -c command`, the login named `name`
    Login { name: String, command: String },
    /// Hand the terminal to the editor on `path`, then give the trigger form
    /// the file's text and delete the file
    EditFile {
        path: std::path::PathBuf,
        program: String,
        args: Vec<String>,
    },
}

#[derive(Debug, Clone)]
pub struct UiState {
    /// When the splash art started. `None` when it is not on the screen.
    pub splash: Option<chrono::DateTime<chrono::Utc>>,
    pub toasts: Vec<Toast>,
    pub dialog: Option<Dialog>,
    pub terminal_requests: Vec<TerminalRequest>,
    pub vim_mode: bool,
    /// Long log lines wrap. `w` turns it off for the session.
    pub log_wrap: bool,
    /// `S` shows the startup panel even when the DAG list has loaded.
    pub startup_forced: bool,
    /// The key of the row the user moved the list cursor to. A refresh moves the cursor to follow it.
    pub selected_dag: Option<String>,
    /// The DAG list's filter.
    pub dag_search: SearchBox,
    /// The row key the cursor was on when `/` opened the filter. Esc goes back to it.
    pub dag_search_return: Option<String>,
    /// First list line on screen. Drawing keeps the cursor inside the window.
    pub list_offset: Cell<usize>,
    /// First Today row on screen. Drawing keeps the cursor inside the window.
    pub today_offset: Cell<usize>,
    /// The DAG the Today cursor is on. A reorder of the rows keeps the cursor on it.
    pub today_selected: Option<String>,
    /// First Week row on screen. Drawing keeps the cursor inside the window.
    pub week_offset: Cell<usize>,
    /// The DAG the Week cursor is on.
    pub week_selected: Option<String>,
    /// The Week rows the last frame drew. See `Model::shown_week_rows`.
    pub week_shown: RefCell<Option<ShownWeek>>,
    /// See `Model::mapped_labels`.
    pub label_cache: RefCell<Option<LabelCache>>,
    /// A run to put the details cursor on once it has loaded: `(dag id, run id)`.
    pub pending_run: Option<(String, String)>,
    /// Terminal width in columns. The main loop sets it; the details grid
    /// needs it to know how many runs to ask for.
    pub width: u16,
    /// Width inside the main box, whatever the screen. The main loop sets it
    /// with `Model::set_box_width`; the Daily view's day count comes from it.
    pub box_width: u16,
    pub overlay: Option<Overlay>,
    /// Scroll of the open overlay. Drawing clamps it to the content and writes it back.
    pub overlay_scroll: Cell<usize>,
    /// Scroll of the help screen, clamped the same way.
    pub help_scroll: Cell<usize>,
    pub errors_scroll: Cell<usize>,
    /// Scroll of the details panel, clamped the same way.
    pub panel_scroll: Cell<usize>,
    /// The DAG view draws each task's time as a bar instead of its state square.
    pub bars: bool,
    /// The mapped instance picked from the list, for the selected mapped cell.
    pub mapped_pick: Option<i64>,
    /// The cursor of the panel's mapped-instance list while that list has
    /// the focus. `None` while the grid has it.
    pub instance_list: Option<usize>,
    /// The try the panel shows. `None` is the newest.
    pub try_pick: Option<u32>,
    /// `[` (-1) or `]` (1) pressed before the tries arrived. The arrival applies it.
    pub pending_try: Option<i32>,
    /// When the Today or Week window last moved. Its load waits until the
    /// window has stayed put for `today::SETTLE`.
    pub schedule_moved_at: Option<chrono::DateTime<chrono::Utc>>,
    /// Grid moves pressed before the open DAG's runs and tasks both arrived.
    /// The later arrival applies them.
    pub pending_moves: Vec<GridMove>,
    /// Secret values the user chose to see, as `kind/key`. Cleared when the overlay closes.
    pub revealed: HashSet<String>,
    /// A first `g` waits here for the second `g` of `gg`.
    pub pending_g: bool,
    /// A `q` or Esc that would quit only warned, because a write is in flight.
    /// The next key quits if it would quit too. Any other key clears it.
    pub quit_armed: bool,
    /// True while Ctrl-d or Ctrl-u is handled. They arrive as `PgDn` and
    /// `PgUp`, which then move half as far.
    pub half_page: bool,
    /// The error box's target and since when. Its log goes out once, after
    /// `ERROR_REST`. Cleared by every grid move, so coming back rests again.
    pub error_rest: Option<crate::model::task_error::ErrorRest>,
    /// The DAG view box that has the focus. Read it through `Model::focus`,
    /// which falls back from an error box that has gone. When the error box
    /// came from the instance list, `instance_list` keeps that list's cursor,
    /// which says whose error it is.
    pub focus: BoxFocus,
    /// Scroll of the error box, clamped by drawing like `panel_scroll`.
    pub error_scroll: Cell<usize>,
    /// The details box and the error box as the last frame drew them, or the
    /// default when it did not, or when the grid has moved since. Scroll keys
    /// clamp against it before the next frame.
    pub panel_view: Cell<View>,
    pub error_view: Cell<View>,
}

/// A scrolling box as the last frame drew it. All zero before the first frame.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct View {
    /// Rows of text inside the box.
    pub rows: usize,
    /// The furthest the box can scroll.
    pub max: usize,
}

impl UiState {
    pub fn new(vim_mode: bool) -> UiState {
        UiState {
            splash: None,
            toasts: Vec::new(),
            dialog: None,
            terminal_requests: Vec::new(),
            vim_mode,
            log_wrap: true,
            startup_forced: false,
            selected_dag: None,
            dag_search: SearchBox::default(),
            dag_search_return: None,
            list_offset: Cell::new(0),
            today_offset: Cell::new(0),
            today_selected: None,
            week_offset: Cell::new(0),
            week_selected: None,
            week_shown: RefCell::new(None),
            label_cache: RefCell::new(None),
            pending_run: None,
            width: 120,
            box_width: 120,
            overlay: None,
            overlay_scroll: Cell::new(0),
            help_scroll: Cell::new(0),
            errors_scroll: Cell::new(0),
            panel_scroll: Cell::new(0),
            bars: false,
            mapped_pick: None,
            instance_list: None,
            try_pick: None,
            pending_try: None,
            pending_moves: Vec::new(),
            schedule_moved_at: None,
            revealed: HashSet::new(),
            pending_g: false,
            quit_armed: false,
            half_page: false,
            error_rest: None,
            focus: BoxFocus::Grid,
            error_scroll: Cell::new(0),
            panel_view: Cell::new(View::default()),
            error_view: Cell::new(View::default()),
        }
    }

    /// How far `PgUp` and `PgDn` move: `full`, or half of it for Ctrl-u and Ctrl-d.
    pub fn page(&self, full: usize) -> usize {
        if self.half_page {
            full.div_ceil(2)
        } else {
            full
        }
    }

    /// Forgets what belonged to the previous grid selection.
    pub fn reset_panel(&mut self) {
        self.panel_scroll.set(0);
        self.mapped_pick = None;
        self.instance_list = None;
        self.try_pick = None;
        self.pending_try = None;
        self.error_rest = None;
        self.focus = BoxFocus::Grid;
        self.error_scroll.set(0);
        self.panel_view.set(View::default());
        self.error_view.set(View::default());
        self.close_overlay();
    }

    pub fn close_overlay(&mut self) {
        self.overlay = None;
        self.overlay_scroll.set(0);
        self.revealed.clear();
    }
}

/// The instance labels of one mapped cell, and what they were worked out for:
/// the instance, the details' version and the cell's map-index -1 id.
#[derive(Debug, Clone)]
pub struct LabelCache {
    pub key: (usize, u64, crate::model::TiId),
    pub labels: std::rc::Rc<std::collections::HashMap<i64, String>>,
}

/// Week rows as a frame drew them, and what they were drawn for.
#[derive(Debug, Clone)]
pub struct ShownWeek {
    pub instance: usize,
    pub end_day: chrono::NaiveDate,
    pub tz: chrono_tz::Tz,
    pub rows: Vec<crate::logic::week::WeekRow>,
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
