pub mod code;
pub mod errors;
pub mod llm;
pub mod log;
pub mod nav;
pub mod prefetch;
pub mod search;
pub mod splash;
pub mod task_error;
pub mod today;
pub mod ui;
pub mod varconn;
pub mod web;
pub mod week;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;

use chrono::{DateTime, Utc};
use chrono_tz::Tz;

use crate::airflow::client::TiKey;
use crate::airflow::plain_host;
use crate::airflow::types::{
    Dag, DagDetails, DagRun, DagWarning, EventLog, ImportError, Task, TaskInstance, TiState,
    XComEntry,
};
use crate::config::{Config, InstanceConfig, InstanceKind, SourceConfig};
use crate::logic::dag_list::{DagGroup, ListFilter, ListRow, build_rows};
use crate::logic::dag_search::{RowMatch, rank};
use crate::logic::failing::{broken_files, failing_dags};
pub use crate::logic::failure::FailureLine;
use crate::logic::grid::{self, COL_WIDTH};
use crate::logic::startup::CheckStep;
use crate::logic::tags::{LocalTags, TagIndex};
use crate::services::instance::{Request, RequestKey};

pub use code::CodeState;
pub use errors::{ErrorEntry, ErrorLog};
pub use log::LogState;
pub use nav::{GridCursor, GridMove, Nav, Resume, RunCheck, Screen, Tab};
pub use today::{TodayLoad, TodayState};
pub use ui::{
    Dialog, LabelCache, Overlay, PauseDialog, TerminalRequest, Toast, ToastKind, UiState,
};
pub use varconn::{Detail, Loaded, VarConnState};
pub use web::WebState;
pub use week::{DayEntry, WeekState};

pub struct Model {
    pub errors: ErrorLog,
    pub instances: Vec<InstanceState>,
    pub selected: usize,
    pub nav: Nav,
    pub ui: UiState,
    pub tags: TagState,
    /// The zone times are shown in. `z` switches it between UTC and `local_tz`.
    pub tz: Tz,
    /// The machine's time zone.
    pub local_tz: Tz,
    pub now: DateTime<Utc>,
    /// A scheduled run that starts later than this after its interval ends is late.
    pub late_after_minutes: i64,
    /// Work for the instance workers. The main loop sends it after each event.
    pub outbox: Vec<WorkerCommand>,
    /// The log of the open task log screen.
    pub log: LogState,
    /// The source of the open code screen.
    pub code: CodeState,
    /// What the open variables or connections screen shows.
    pub varconn: VarConnState,
    /// `editor` from the config. `$VISUAL` and `$EDITOR` come after it.
    pub editor: Option<String>,
    pub clipboard_command: Option<String>,
    /// `open_command` from the config. The platform's opener is the default.
    pub open_command: Option<String>,
    /// Opening pages in the web UI.
    pub web: WebState,
    /// What a switch to another instance still has to load or check once the
    /// instance has answered.
    pub resume: Option<Resume>,
    /// Where the pager's temporary file goes.
    pub cache_dir: PathBuf,
    /// Loaded data older than this many seconds is asked for again when its screen opens.
    pub refresh_seconds: i64,
    /// The selected instance's one-time background loads have gone out.
    pub prefetched: bool,
    /// How long the cursor has stayed on one DAG.
    pub rest: Option<prefetch::Rest>,
    /// Login name to the command `A` runs.
    pub logins: BTreeMap<String, String>,
    /// Copies for an LLM waiting to be written off the UI thread.
    pub to_copy: Vec<llm::CopyJob>,
}

pub struct TagState {
    pub local: LocalTags,
    /// Tags picked this session, newest first.
    pub recent: Vec<String>,
    /// The tag the DAG list is filtered to.
    pub filter: Option<String>,
    pub hide: Vec<String>,
    pub hide_matching: Option<regex::Regex>,
    /// Tag order while a filter is on, so Tab steps through a stable row.
    /// Set when the filter goes on and dropped when it is cleared.
    pub frozen: Option<Vec<String>>,
    /// Why `tags.yaml` could not be used. `T` refuses to save over it.
    pub problem: Option<String>,
    /// Where `T` saves. `None` keeps edits in memory only.
    pub path: Option<PathBuf>,
}

impl TagState {
    fn from_config(config: &Config) -> TagState {
        TagState {
            local: LocalTags::default(),
            recent: Vec::new(),
            filter: None,
            frozen: None,
            problem: None,
            hide: config.hide_tags.clone(),
            hide_matching: config
                .hide_tags_matching
                .as_deref()
                .and_then(|p| regex::Regex::new(p).ok()),
            path: None,
        }
    }

    /// Makes `tag` the filter and the first tag in the row.
    pub fn pick(&mut self, tag: &str) {
        self.recent
            .retain(|t| t.to_lowercase() != tag.to_lowercase());
        self.recent.insert(0, tag.to_string());
        self.recent.truncate(30);
        self.filter = Some(tag.to_string());
    }
}

#[derive(Debug, Clone)]
pub enum WorkerCommand {
    Send {
        instance: usize,
        request: Request,
    },
    /// A foreground send whose answer must be read after it. See `WorkerHandle::send_fresh`.
    SendFresh {
        instance: usize,
        request: Request,
    },
    /// Starts only when no foreground request is waiting.
    Background {
        instance: usize,
        request: Request,
    },
    SetActive {
        instance: usize,
        active: bool,
    },
}

/// What airbud may change on an instance. Only `Writable` shows the write keys.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Access {
    #[default]
    Writable,
    /// `read_only: true` in the config.
    ReadOnlyConfig,
    /// The role check got a 403. Lasts until airbud quits.
    ViewOnlyRole,
}

impl Access {
    pub fn can_write(self) -> bool {
        self == Access::Writable
    }
}

pub struct InstanceState {
    pub name: String,
    pub production: bool,
    pub access: Access,
    pub mwaa: bool,
    /// Where the web UI of a plain Airflow instance is, without a trailing slash.
    pub web_base: Option<String>,
    /// What the startup panel shows after the name: the MWAA environment or `host:port`.
    pub detail: String,
    /// Where the DAG files live on the Airflow side. Import error paths are shown relative to it.
    pub remote_dags: Option<String>,
    /// Where the same files are on this machine.
    pub source: Option<SourceConfig>,
    /// A name from `Model::logins`.
    pub login: Option<String>,
    /// What `t` runs for a running task.
    pub tail_command: Option<crate::logic::tail::TailTemplate>,
    /// The MWAA instance's profile, handed to `tail_command` as `AWS_PROFILE`.
    pub aws_profile: Option<String>,
    /// Naming for failure messages. For MWAA `host` is the environment name.
    pub host: String,
    pub env: String,
    pub region: String,
    pub status: InstanceStatus,
    pub dags: Vec<Dag>,
    pub recent_runs: HashMap<String, Vec<DagRun>>,
    /// The recent runs have arrived at least once, live or from the cache.
    /// Until then no DAG counts as running.
    pub runs_loaded: bool,
    pub failures_24h: HashMap<String, u32>,
    pub import_errors: Vec<ImportError>,
    /// The last refresh failed; the data shown is older than it should be.
    pub stale: bool,
    pub last_refreshed: Option<DateTime<Utc>>,
    /// The data came from the cache and no live DAG list has replaced it yet.
    pub cached: bool,
    pub banner: Option<String>,
    pub version_warning: Option<String>,
    /// What the details screen loaded, per DAG, so going back and forth does not refetch.
    pub details: HashMap<String, DetailsState>,
    /// The runs the Today screen draws.
    pub today: TodayState,
    /// The runs and day counts the Week tab draws.
    pub week: WeekState,
    /// What the DAG list shows under each failing DAG, by `(dag id, run id)`.
    pub failure_lines: HashMap<(String, String), FailureLine>,
    /// A write to this instance has gone out and not answered yet. Another
    /// write is refused until it does.
    pub write_in_flight: bool,
    /// A clear's dry run has gone out and not answered yet. It blocks writes
    /// like `write_in_flight`, but quitting doesn't wait for it.
    pub preview_in_flight: bool,
    pub refresh_streaks: errors::RefreshStreaks,
}

/// One task instance of one run. An unmapped task has map index -1, as in Airflow.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TiId {
    pub run_id: String,
    pub task_id: String,
    pub map_index: i64,
}

impl TiId {
    pub fn of(key: &TiKey) -> TiId {
        TiId {
            run_id: key.run_id.clone(),
            task_id: key.task_id.clone(),
            map_index: key.map_index.unwrap_or(-1),
        }
    }

    pub fn of_ti(ti: &TaskInstance) -> TiId {
        TiId {
            run_id: ti.dag_run_id.clone(),
            task_id: ti.task_id.clone(),
            map_index: ti.map_index,
        }
    }
}

/// A panel load that is sent once per task instance.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Ask {
    Ti(TiId),
    Tries(TiId),
    Deps(TiId),
}

/// The task instance the grid cursor is on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectedTi {
    /// Its `map_index` is `None` for an unmapped task and for a mapped cell
    /// with no instance picked.
    pub key: TiKey,
    /// The cell is a mapped task and no instance is picked: it shows the summary.
    pub mapped_summary: bool,
}

/// One DAG's details screen data.
#[derive(Debug, Clone, Default)]
pub struct DetailsState {
    /// When the newest runs last arrived.
    pub loaded_at: Option<DateTime<Utc>>,
    /// How many foreground loads of the newest runs failed since they last arrived.
    pub newest_runs_failures: u32,
    pub details: Option<DagDetails>,
    pub tasks: Vec<Task>,
    /// Task ids from upstream to downstream. The grid's rows.
    pub order: Vec<String>,
    /// Newest first. A refresh replaces a run with the same `dag_run_id`.
    pub runs: Vec<DagRun>,
    /// Task instances by `dag_run_id`.
    pub tis: HashMap<String, Vec<TaskInstance>>,
    /// Why the details could not be loaded.
    pub error: Option<String>,
    /// The `before` of an older-runs request that has not been answered.
    pub older_pending: Option<DateTime<Utc>>,
    /// The `limit` that request used.
    pub older_limit: usize,
    /// An older-runs request came back with no more runs than it asked for.
    pub history_end: bool,
    /// The earliest logical date of the pages loaded in logical date order.
    /// Older pages start below it. A run Airflow made last can be older in
    /// logical date, and starting below that would skip the runs in between.
    pub paged_to: Option<DateTime<Utc>>,
    /// Task instances loaded one by one. They carry the rendered fields the grid batch lacks.
    pub ti_full: HashMap<TiId, TaskInstance>,
    /// The instances of a mapped task, under its map-index -1 id.
    pub mapped: HashMap<TiId, Vec<TaskInstance>>,
    pub tries: HashMap<TiId, Vec<TaskInstance>>,
    pub xcom: HashMap<TiId, Vec<XComEntry>>,
    pub xcom_values: HashMap<(TiId, String), XComEntry>,
    /// Newest first.
    pub events: Option<Vec<EventLog>>,
    pub warnings: Vec<DagWarning>,
    pub asked: HashSet<Ask>,
    /// Why each panel or overlay load failed, until the same load succeeds.
    pub panel_errors: HashMap<RequestKey, String>,
    /// Why a task instance has not run yet.
    pub deps: HashMap<TiId, Vec<(String, String)>>,
    /// Goes up whenever `tis` or `mapped` change. Work derived from them,
    /// such as the instance labels, is kept until it does.
    pub version: u64,
    /// What the error box knows of each task instance's try, and the zone of its times.
    pub task_errors: HashMap<(TiId, u32), (chrono_tz::Tz, crate::logic::task_error::ErrorText)>,
    /// The tries whose error box log has been asked for and not answered.
    pub errors_asked: HashSet<(TiId, u32)>,
}

impl DetailsState {
    /// Takes a `Runs` reply into account for the pending older-runs request.
    /// A reply whose runs are all older than the request's bound is its answer:
    /// it clears the request, and ends the history when it is short. Any other
    /// reply is a refresh and changes nothing. Returns whether it was the answer.
    pub fn take_older_reply(&mut self, runs: &[DagRun]) -> bool {
        let Some(bound) = self.older_pending else {
            return false;
        };
        if !runs
            .iter()
            .all(|r| r.logical_date.is_some_and(|d| d < bound))
        {
            return false;
        }
        self.older_pending = None;
        self.history_end = runs.len() < self.older_limit;
        true
    }

    /// Moves `paged_to` down to the end of a page in logical date order.
    pub fn take_page(&mut self, runs: &[DagRun]) {
        let end = runs.iter().filter_map(|r| r.logical_date).min();
        self.paged_to = self.paged_to.into_iter().chain(end).min();
    }

    /// Lets the tries of a task instance be asked for again once it has
    /// started a try newer than any loaded one.
    pub fn forget_outdated_tries(&mut self) {
        let outdated: Vec<TiId> = self
            .tries
            .iter()
            .filter(|(id, tries)| {
                let loaded = tries.iter().map(|t| t.try_number).max().unwrap_or(0);
                self.newest_try(id).is_some_and(|newest| newest > loaded)
            })
            .map(|(id, _)| id.clone())
            .collect();
        for id in outdated {
            self.asked.remove(&Ask::Tries(id));
        }
    }

    pub fn task(&self, task_id: &str) -> Option<&Task> {
        self.tasks.iter().find(|t| t.task_id == task_id)
    }

    /// Airflow says the task is mapped.
    pub fn task_is_mapped(&self, task_id: &str) -> bool {
        self.task(task_id).and_then(|t| t.is_mapped) == Some(true)
    }

    /// Each grid row's task id and whether it is mapped, for `grid::label_width`.
    pub fn task_labels(&self) -> impl Iterator<Item = (&str, bool)> {
        self.order
            .iter()
            .map(|id| (id.as_str(), self.task_is_mapped(id)))
    }

    /// A mapped task, or a cell whose instances have map indexes.
    pub fn cell_is_mapped(&self, run_id: &str, task_id: &str) -> bool {
        self.task_is_mapped(task_id)
            || self
                .task_tis(run_id, task_id)
                .iter()
                .any(|t| t.map_index >= 0)
    }

    /// The task instance as far as it is known: the one loaded alone, unless
    /// the grid's copy is newer (another state or try), then the grid's.
    pub fn known_ti(&self, id: &TiId) -> Option<&TaskInstance> {
        let grid = self.grid_ti(id);
        match (self.ti_full.get(id), grid) {
            (Some(full), Some(grid)) if Self::differs(full, grid) => Some(grid),
            (Some(full), _) => Some(full),
            (None, grid) => grid,
        }
    }

    /// The highest try number either copy of the task instance has seen.
    /// Try numbers only grow, so whichever copy is newer has it.
    pub fn newest_try(&self, id: &TiId) -> Option<u32> {
        let full = self.ti_full.get(id).map(|t| t.try_number);
        let grid = self.grid_ti(id).map(|t| t.try_number);
        full.max(grid)
    }

    /// The loaded instance disagrees with the grid, so it is out of date.
    pub fn is_stale(&self, id: &TiId) -> bool {
        match (self.ti_full.get(id), self.grid_ti(id)) {
            (Some(full), Some(grid)) => Self::differs(full, grid),
            _ => false,
        }
    }

    /// The loaded list of a mapped task's instances disagrees with the grid:
    /// another count, or an instance with another state or try.
    fn list_is_stale(full: &[TaskInstance], grid: &[&TaskInstance]) -> bool {
        grid.len() != full.len()
            || grid.iter().any(|g| {
                full.iter()
                    .find(|f| f.map_index == g.map_index)
                    .is_none_or(|f| Self::differs(f, g))
            })
    }

    fn differs(full: &TaskInstance, grid: &TaskInstance) -> bool {
        full.state != grid.state || full.try_number != grid.try_number
    }

    fn grid_ti(&self, id: &TiId) -> Option<&TaskInstance> {
        self.tis
            .get(&id.run_id)?
            .iter()
            .find(|t| t.task_id == id.task_id && t.map_index == id.map_index)
    }

    /// The task instances of one task in one run.
    /// Every map index of `task_id` in `runs`, in order. Empty for a plain task.
    pub fn map_indexes(&self, task_id: &str, runs: &[String]) -> Vec<i64> {
        let indexes: std::collections::BTreeSet<i64> = runs
            .iter()
            .filter_map(|run| self.tis.get(run))
            .flatten()
            .filter(|t| t.task_id == task_id && t.map_index >= 0)
            .map(|t| t.map_index)
            .collect();
        indexes.into_iter().collect()
    }

    /// The grid's rows while bars are on: each task, then its instances in `runs`.
    pub fn bar_rows(&self, runs: &[String]) -> Vec<crate::logic::bars::GridRow> {
        let instances: Vec<Vec<i64>> = self
            .order
            .iter()
            .map(|t| self.map_indexes(t, runs))
            .collect();
        crate::logic::bars::grid_rows(&instances)
    }

    pub fn task_tis(&self, run_id: &str, task_id: &str) -> Vec<&TaskInstance> {
        self.tis
            .get(run_id)
            .map(|tis| tis.iter().filter(|t| t.task_id == task_id).collect())
            .unwrap_or_default()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InstanceStatus {
    NotChecked,
    Checking(CheckStep),
    Ok { dag_count: usize, version: String },
    Failed(String),
}

impl Model {
    /// What the next `q` does while it would cut a write short. It is drawn over
    /// every toast, so a toast that lands after the first `q` can't hide it.
    pub fn quit_warning(&self) -> Option<String> {
        if !self.ui.quit_armed {
            return None;
        }
        let writing = self.instances.iter().find(|i| i.write_in_flight)?;
        Some(format!(
            "A change to {} is still going. Press q again to quit anyway.",
            writing.name
        ))
    }

    /// `local_tz` is the machine's zone. `config.timezone` picks the starting zone:
    /// `local` means `local_tz`, anything else is an IANA name (UTC if unparseable).
    pub fn from_config(config: &Config, local_tz: Tz) -> Model {
        let tz = if config.timezone == "local" {
            local_tz
        } else {
            config.timezone.parse::<Tz>().unwrap_or(Tz::UTC)
        };
        Model {
            errors: ErrorLog::default(),
            instances: config
                .instances
                .iter()
                .map(InstanceState::from_config)
                .collect(),
            selected: 0,
            nav: Nav::new(),
            ui: UiState::new(config.vim_mode),
            tags: TagState::from_config(config),
            tz,
            local_tz,
            now: Utc::now(),
            late_after_minutes: config.late_after_minutes,
            outbox: Vec::new(),
            log: LogState::default(),
            code: CodeState::default(),
            varconn: VarConnState::default(),
            editor: config.editor.clone(),
            clipboard_command: config.clipboard_command.clone(),
            open_command: config.open_command.clone(),
            web: WebState::default(),
            resume: None,
            cache_dir: dirs::cache_dir()
                .unwrap_or_else(std::env::temp_dir)
                .join("airbud"),
            refresh_seconds: i64::try_from(config.refresh_seconds).unwrap_or(i64::MAX),
            prefetched: false,
            rest: None,
            logins: config
                .logins
                .iter()
                .map(|(name, login)| (name.clone(), login.command.clone()))
                .collect(),
            to_copy: Vec::new(),
        }
    }

    /// Makes the selected instance the active one and checks every instance.
    pub fn start(&mut self) {
        if !self.instances.is_empty() {
            self.outbox.push(WorkerCommand::SetActive {
                instance: self.selected,
                active: true,
            });
        }
        for index in 0..self.instances.len() {
            self.begin_check(index);
        }
    }

    pub fn begin_check(&mut self, index: usize) {
        let Some(instance) = self.instances.get_mut(index) else {
            return;
        };
        instance.status = InstanceStatus::Checking(instance.first_step());
        self.outbox.push(WorkerCommand::Send {
            instance: index,
            request: Request::Check,
        });
    }

    /// Only the selected instance's worker runs on the fast timer.
    pub fn select_instance(&mut self, index: usize) {
        if index >= self.instances.len() || index == self.selected {
            return;
        }
        self.outbox.push(WorkerCommand::SetActive {
            instance: self.selected,
            active: false,
        });
        // The worker drops its queued background loads when it goes inactive
        if let Some(left) = self.instances.get_mut(self.selected) {
            left.failure_lines.retain(|_, line| line.settled);
            for dag_id in std::mem::take(&mut left.today.zone_pending) {
                if let Some(tries) = left.today.zone_asked.get_mut(&dag_id) {
                    *tries = tries.saturating_sub(1);
                }
            }
        }
        self.selected = index;
        self.outbox.push(WorkerCommand::SetActive {
            instance: index,
            active: true,
        });
        let (cursor, _) = self.nav.list_mut();
        *cursor = 0;
        self.ui.selected_dag = None;
        self.tags.filter = None;
        self.tags.frozen = None;
        self.ui.dag_search = search::SearchBox::default();
        self.ui.dag_search_return = None;
        self.ui.list_offset.set(0);
        self.varconn = VarConnState::default();
        self.nav.reset_varconn_cursors();
        self.prefetched = false;
        self.rest = None;
        self.reload_base_screen();
    }

    /// Shows `tab` and asks for what it shows. The Schedule tab starts on
    /// the current day the first time it opens.
    /// Asks for what the schedule view on screen shows, unless what it has is still fresh.
    pub fn load_schedule_view(&mut self) {
        if self.schedule_is_fresh() {
            self.send_zone_lookups(false);
        } else {
            self.request_today(false);
            self.request_week(false);
        }
    }

    pub fn open_tab(&mut self, tab: Tab) {
        if tab == self.nav.tab() {
            return;
        }
        self.varconn.detail = None;
        self.varconn.revealed = false;
        self.nav.set_tab(tab);
        match tab {
            Tab::Dags => {}
            Tab::Schedule => {
                if !self.nav.schedule_placed() {
                    self.place_schedule();
                }
                self.load_schedule_view();
            }
            Tab::Variables | Tab::Connections => self.request_varconn(true),
        }
    }

    /// Starts the instance-wide screen on top from the beginning, with the selected instance's data.
    pub fn reload_base_screen(&mut self) {
        if let Screen::Today { scroll_row, .. } = self.nav.base_mut() {
            *scroll_row = 0;
            self.ui.today_selected = None;
            self.ui.today_offset.set(0);
            self.request_today(false);
        }
        if let Screen::Week { scroll_row, .. } = self.nav.base_mut() {
            *scroll_row = 0;
            self.ui.week_selected = None;
            self.ui.week_offset.set(0);
            self.request_week(false);
        }
        if let Screen::Variables { selected } | Screen::Connections { selected } =
            self.nav.base_mut()
        {
            *selected = 0;
            self.request_varconn(false);
        }
    }

    /// The DAG list shows once the selected instance has loaded and `S` is not holding the startup panel.
    pub fn shows_startup(&self) -> bool {
        self.ui.startup_forced
            || self
                .selected_instance()
                .is_none_or(|i| i.last_refreshed.is_none())
    }

    /// Merged tags of the selected instance.
    pub fn tag_index(&self) -> TagIndex {
        match self.selected_instance() {
            Some(i) => TagIndex::build(
                &i.dags,
                &self.tags.local,
                &i.name,
                &self.tags.hide,
                self.tags.hide_matching.as_ref(),
            ),
            None => TagIndex::default(),
        }
    }

    /// The tag row: tags with DAG counts, in the order Tab steps through them.
    pub fn tag_row(&self) -> Vec<(String, usize)> {
        let row = self.tag_index().row(&self.tags.recent);
        let Some(order) = &self.tags.frozen else {
            return row;
        };
        let same = |a: &str, b: &str| a.to_lowercase() == b.to_lowercase();
        let mut out: Vec<(String, usize)> = order
            .iter()
            .filter_map(|name| row.iter().find(|(l, _)| same(l, name)).cloned())
            .collect();
        let rest: Vec<_> = row
            .into_iter()
            .filter(|(l, _)| !out.iter().any(|(o, _)| same(o, l)))
            .collect();
        out.extend(rest);
        out
    }

    /// The DAG list rows of the selected instance, filtered to the chosen tag.
    /// Grouped, or one ranked `Matches` group while the DAG filter is on.
    pub fn dag_rows(&self) -> Vec<(DagGroup, Vec<ListRow>)> {
        if let Some(found) = self.dag_matches() {
            let rows: Vec<ListRow> = found.into_iter().map(|(row, _)| row).collect();
            return if rows.is_empty() {
                Vec::new()
            } else {
                vec![(DagGroup::Matches, rows)]
            };
        }
        self.shown_rows()
    }

    /// The rows the DAG filter matches among those the tag and paused settings
    /// show, best first. `None` while the filter is blank.
    pub fn dag_matches(&self) -> Option<Vec<(ListRow, RowMatch)>> {
        let query = &self.ui.dag_search.text;
        if query.trim().is_empty() {
            return None;
        }
        let rows = self.shown_rows().into_iter().flat_map(|(_, r)| r).collect();
        Some(rank(query, rows))
    }

    /// Rows the tag and paused settings show, ignoring the DAG filter.
    pub fn dag_row_total(&self) -> usize {
        self.shown_rows().iter().map(|(_, rows)| rows.len()).sum()
    }

    /// Rows the DAG filter matches that the tag filter or `P` hides.
    pub fn hidden_dag_matches(&self) -> usize {
        let Some(shown) = self.dag_matches() else {
            return 0;
        };
        let every = self
            .rows_with(None, ListFilter::default(), true)
            .into_iter()
            .flat_map(|(_, r)| r)
            .collect();
        rank(&self.ui.dag_search.text, every)
            .len()
            .saturating_sub(shown.len())
    }

    /// `R` is on, the selected instance has DAGs, and their runs have not
    /// arrived yet, so it is not known which DAGs run.
    pub fn running_waits_for_runs(&self) -> bool {
        self.nav.list().1.only_running
            && self
                .selected_instance()
                .is_some_and(|i| !i.runs_loaded && !i.dags.is_empty())
    }

    /// `R` is on and hides every row the tag and paused settings would show.
    /// False while those settings show nothing, such as before the DAGs load,
    /// and while the runs are still on their way.
    pub fn running_hides_every_row(&self) -> bool {
        let filter = self.nav.list().1;
        if !filter.only_running || self.running_waits_for_runs() || !self.shown_rows().is_empty() {
            return false;
        }
        let tag = self.tags.filter.as_deref();
        let without = ListFilter {
            only_running: false,
            ..filter
        };
        !self.rows_with(tag, without, tag.is_none()).is_empty()
    }

    /// The rows the tag and paused settings show, grouped.
    fn shown_rows(&self) -> Vec<(DagGroup, Vec<ListRow>)> {
        let filter = self.tags.filter.as_deref();
        self.rows_with(filter, self.nav.list().1, filter.is_none())
    }

    /// The DAG list rows of the selected instance, grouped, with the given filters.
    fn rows_with(
        &self,
        tag: Option<&str>,
        filter: ListFilter,
        show_broken: bool,
    ) -> Vec<(DagGroup, Vec<ListRow>)> {
        let Some(instance) = self.selected_instance() else {
            return Vec::new();
        };
        let index = self.tag_index();
        let mut groups = build_rows(
            &instance.dags,
            &instance.recent_runs,
            &instance.failures_24h,
            &instance.import_errors,
            instance.remote_dags.as_deref(),
            &|id| tag.is_none_or(|tag| index.has(id, tag)),
            filter,
            show_broken,
        );
        for row in groups.iter_mut().flat_map(|(_, rows)| rows) {
            if let ListRow::Dag(row) = row {
                row.tags = index.tags_for(&row.dag_id);
                row.local_tags = row
                    .tags
                    .iter()
                    .filter(|t| index.is_local_on(&row.dag_id, t))
                    .cloned()
                    .collect();
            }
        }
        groups
    }

    /// The row under the list cursor.
    pub fn selected_row(&self) -> Option<ListRow> {
        let (selected, _) = self.nav.list();
        self.dag_rows()
            .into_iter()
            .flat_map(|(_, rows)| rows)
            .nth(selected)
    }

    /// The DAG under the list cursor. `None` on a broken file.
    pub fn selected_dag_id(&self) -> Option<String> {
        match self.selected_row()? {
            ListRow::Dag(row) => Some(row.dag_id),
            ListRow::BrokenFile { .. } => None,
        }
    }

    /// Keeps the cursor on the row the user moved it to when the rows change
    /// or reorder. A cursor the user has not moved stays on the first row. When
    /// its row is gone it keeps its position, limited to the last row. While no
    /// row shows, the cursor's DAG is kept, so it comes back with the rows.
    pub fn sync_list_selection(&mut self) {
        let ids: Vec<String> = self
            .dag_rows()
            .into_iter()
            .flat_map(|(_, rows)| rows.into_iter().map(|r| r.key().to_string()))
            .collect();
        if ids.is_empty() {
            *self.nav.list_mut().0 = 0;
            return;
        }
        let (selected, _) = self.nav.list_mut();
        let anchor_at = self
            .ui
            .selected_dag
            .as_ref()
            .and_then(|id| ids.iter().position(|d| d == id));
        *selected = anchor_at.unwrap_or((*selected).min(ids.len().saturating_sub(1)));
        if self.ui.selected_dag.is_some() {
            self.ui.selected_dag = ids.get(*selected).cloned();
        }
    }

    pub fn selected_instance(&self) -> Option<&InstanceState> {
        self.instances.get(self.selected)
    }

    /// The loaded details of a DAG on the selected instance.
    pub fn details(&self, dag_id: &str) -> Option<&DetailsState> {
        self.selected_instance()?.details.get(dag_id)
    }

    /// Where the DAG's file is on Airflow's machine: from its details, else the DAG list.
    pub fn dag_file(&self, dag_id: &str) -> Option<String> {
        let from_details = self
            .details(dag_id)
            .and_then(|d| d.details.as_ref())
            .map(|d| d.dag.fileloc.clone())
            .filter(|f| !f.is_empty());
        from_details.or_else(|| {
            self.selected_instance()?
                .dags
                .iter()
                .find(|d| d.dag_id == dag_id)
                .map(|d| d.fileloc.clone())
                .filter(|f| !f.is_empty())
        })
    }

    /// How many run columns fit on this screen for this DAG.
    pub fn visible_runs(&self, dag_id: &str) -> usize {
        let label = self
            .details(dag_id)
            .map_or(grid::LABEL_MIN, |d| grid::label_width(d.task_labels()));
        grid::visible_run_count(self.ui.width, label, self.col_width()).max(1)
    }

    /// Width of one run column on the DAG view: wider while bars are on.
    pub fn col_width(&self) -> u16 {
        if self.ui.bars {
            crate::logic::bars::BAR_COL_WIDTH
        } else {
            COL_WIDTH
        }
    }

    /// Opens the details screen and asks for the DAG, its runs and, once they
    /// arrive, their task instances. Earlier data for the DAG shows meanwhile.
    /// Runs loaded within `refresh_seconds` are shown without asking again.
    pub fn open_details(&mut self, dag_id: String) {
        self.ui.reset_panel();
        self.ui.pending_run = None;
        self.ui.pending_moves.clear();
        let fresh = self.details_are_fresh(&dag_id);
        self.nav.push(Screen::DagDetails {
            dag_id: dag_id.clone(),
            cursor: GridCursor::None,
            scroll: 0,
        });
        if fresh {
            self.request_visible_tis();
        } else {
            self.request_dag_loads(dag_id);
        }
    }

    /// Asks again for the newest runs of the open details screen. Their
    /// arrival asks for the task instances.
    pub fn refresh_details(&mut self) {
        let Screen::DagDetails { dag_id, .. } = self.nav.base().clone() else {
            return;
        };
        self.request_dag_loads(dag_id);
        self.refresh_panel();
    }

    /// Asks the selected instance for the DAG, its warnings and its newest runs.
    pub fn request_dag_loads(&mut self, dag_id: String) {
        for request in self.dag_load_requests(dag_id) {
            self.send_selected(request);
        }
    }

    pub(crate) fn dag_load_requests(&self, dag_id: String) -> [Request; 3] {
        let limit = self.run_limit(&dag_id);
        [
            Request::LoadDagDetails {
                dag_id: dag_id.clone(),
            },
            Request::LoadDagWarnings {
                dag_id: dag_id.clone(),
            },
            Request::LoadRuns {
                dag_id,
                before: None,
                limit,
            },
        ]
    }

    /// The task instance under the grid cursor, with the instance picked from a mapped list.
    pub fn selected_ti(&self) -> Option<SelectedTi> {
        let Screen::DagDetails {
            dag_id,
            cursor: GridCursor::Cell { task, run },
            ..
        } = self.nav.base()
        else {
            return None;
        };
        let state = self.details(dag_id)?;
        let task_id = state.order.get(*task)?;
        let run_id = &state.runs.get(*run)?.dag_run_id;
        let mapped = state.cell_is_mapped(run_id, task_id);
        // With bars on, the pick is a row, and a run can lack that instance
        // or not have loaded yet
        let pick = self.ui.mapped_pick.filter(|i| {
            !self.ui.bars
                || state.tis.get(run_id).is_some_and(|tis| {
                    tis.iter()
                        .any(|t| t.task_id == *task_id && t.map_index == *i)
                })
        });
        Some(SelectedTi {
            key: TiKey {
                dag_id: dag_id.clone(),
                run_id: run_id.clone(),
                task_id: task_id.clone(),
                map_index: if mapped { pick } else { None },
            },
            mapped_summary: mapped && pick.is_none(),
        })
    }

    /// Asks for the selected task instance once, so the panel can show its
    /// rendered fields, and for what it waits on when it has not started.
    pub fn request_panel(&mut self) {
        let Some(sel) = self.selected_ti().filter(|s| !s.mapped_summary) else {
            return;
        };
        let id = TiId::of(&sel.key);
        let waiting = self
            .details(&sel.key.dag_id)
            .and_then(|d| d.known_ti(&id))
            .is_some_and(|t| waits(&t.state));
        let (first_ti, first_deps) =
            self.selected_details_mut(&sel.key.dag_id)
                .map_or((false, false), |s| {
                    (
                        s.asked.insert(Ask::Ti(id.clone())),
                        waiting && s.asked.insert(Ask::Deps(id.clone())),
                    )
                });
        if first_ti {
            self.send_selected(Request::LoadTi(sel.key.clone()));
        }
        if first_deps {
            self.send_selected(Request::LoadDeps(sel.key));
        }
    }

    /// Asks again for the selected task instance while it can still change or
    /// the grid has moved on from what was loaded, and for what it waits on
    /// while it waits.
    pub fn refresh_panel(&mut self) {
        let Some(sel) = self.selected_ti().filter(|s| !s.mapped_summary) else {
            return;
        };
        let id = TiId::of(&sel.key);
        let Some(state) = self.details(&sel.key.dag_id) else {
            return;
        };
        let known = state.known_ti(&id).map(|t| t.state.clone());
        let again = state.is_stale(&id)
            || known.as_ref().is_some_and(|s| {
                matches!(
                    s,
                    TiState::Running
                        | TiState::Queued
                        | TiState::Scheduled
                        | TiState::UpForRetry
                        | TiState::Deferred
                        | TiState::NoStatus
                )
            });
        let waiting = known.as_ref().is_some_and(waits);
        if again {
            self.send_selected(Request::LoadTi(sel.key.clone()));
        }
        if waiting {
            self.send_selected(Request::LoadDeps(sel.key));
        }
    }

    /// The failure of the load behind what is on screen: the panel, or the open overlay.
    pub fn current_error(&self) -> Option<String> {
        let Screen::DagDetails { dag_id, .. } = self.nav.base() else {
            return None;
        };
        let state = self.details(dag_id)?;
        let sel = self.selected_ti();
        let task_key = |s: &SelectedTi| TiKey {
            map_index: None,
            ..s.key.clone()
        };
        let list = self.instance_list_shown();
        let keys: Vec<RequestKey> = match &self.ui.overlay {
            None => sel
                .map(|s| {
                    let mut keys = vec![
                        RequestKey::Ti(s.key.clone()),
                        RequestKey::Tries(s.key.clone()),
                        RequestKey::Deps(s.key.clone()),
                    ];
                    if list {
                        keys.push(RequestKey::Mapped(task_key(&s)));
                    }
                    keys
                })
                .unwrap_or_default(),
            Some(Overlay::Rendered { .. }) => {
                sel.map(|s| vec![RequestKey::Ti(s.key)]).unwrap_or_default()
            }
            Some(Overlay::Xcom { .. }) => sel
                .map(|s| vec![RequestKey::Xcom(s.key)])
                .unwrap_or_default(),
            Some(Overlay::XcomValue { key }) => sel
                .map(|s| vec![RequestKey::XcomValue(s.key, key.clone())])
                .unwrap_or_default(),
            Some(Overlay::Events) => vec![RequestKey::EventLog(dag_id.clone())],
            Some(Overlay::Docs { .. }) => Vec::new(),
        };
        keys.iter().find_map(|k| state.panel_errors.get(k)).cloned()
    }

    /// Asks once for the tries of the selected task instance.
    pub fn request_tries(&mut self) {
        let Some(sel) = self.selected_ti().filter(|s| !s.mapped_summary) else {
            return;
        };
        self.request_tries_for(sel.key);
    }

    /// Asks once for the tries of one task instance.
    pub fn request_tries_for(&mut self, key: TiKey) {
        let ask = Ask::Tries(TiId::of(&key));
        let first = self
            .selected_details_mut(&key.dag_id)
            .is_some_and(|s| s.asked.insert(ask));
        if first {
            self.send_selected(Request::LoadTries(key));
        }
    }

    /// Asks for what the open overlay shows. Each opening asks again.
    pub fn request_overlay(&mut self) {
        let Some(overlay) = self.ui.overlay.clone() else {
            return;
        };
        let Screen::DagDetails { dag_id, .. } = self.nav.base().clone() else {
            return;
        };
        let request = match overlay {
            Overlay::Events => Some(Request::LoadEventLog { dag_id }),
            Overlay::Xcom { .. } => self.selected_ti().map(|s| Request::LoadXcom(s.key)),
            Overlay::XcomValue { key } => self
                .selected_ti()
                .map(|s| Request::LoadXcomValue(s.key, key)),
            Overlay::Rendered { .. } | Overlay::Docs { .. } => None,
        };
        if let Some(request) = request {
            self.send_selected(request);
        }
    }

    /// Asks for every instance of the selected mapped cell. Each call asks again.
    pub fn request_mapped(&mut self) {
        if let Some(s) = self.selected_ti() {
            self.send_selected(Request::LoadMapped(TiKey {
                map_index: None,
                ..s.key
            }));
        }
    }

    /// The box that has the focus. An error box with no error to show falls
    /// back to the details, the box before it.
    pub fn focus(&self) -> ui::BoxFocus {
        match self.ui.focus {
            ui::BoxFocus::Error if !self.error_target().is_some_and(|t| t.has_error) => {
                ui::BoxFocus::Details
            }
            focus => focus,
        }
    }

    /// The panel's instance list has the focus and is on screen.
    pub fn list_focused(&self) -> bool {
        self.focus() == ui::BoxFocus::Details
            && self.ui.instance_list.is_some()
            && self.instance_list_shown()
    }

    /// The error box has the focus.
    pub fn error_focused(&self) -> bool {
        self.focus() == ui::BoxFocus::Error
    }

    /// The panel shows the selected mapped cell's instance list: no instance
    /// is picked, or the list has the focus.
    pub fn instance_list_shown(&self) -> bool {
        self.selected_ti().is_some_and(|s| {
            s.mapped_summary || (s.key.map_index.is_some() && self.ui.instance_list.is_some())
        })
    }

    /// The instances of the selected mapped cell by map index: the full list
    /// when it has arrived and the grid agrees with it, else what the grid
    /// has, with the rendered fields the full list brought.
    pub fn mapped_instances(&self) -> Vec<TaskInstance> {
        let Some((state, id)) = self.selected_mapped_id() else {
            return Vec::new();
        };
        let grid = state.task_tis(&id.run_id, &id.task_id);
        let mut tis: Vec<TaskInstance> = match state.mapped.get(&id) {
            Some(full) if !DetailsState::list_is_stale(full, &grid) => full.clone(),
            Some(full) => grid
                .into_iter()
                .map(|g| {
                    let mut t = g.clone();
                    if let Some(f) = full.iter().find(|f| f.map_index == g.map_index) {
                        let empty = t
                            .rendered_fields
                            .as_ref()
                            .is_none_or(|v| v.as_object().is_some_and(|o| o.is_empty()));
                        if empty {
                            t.rendered_fields = f.rendered_fields.clone();
                        }
                        t.rendered_map_index = t
                            .rendered_map_index
                            .or_else(|| f.rendered_map_index.clone());
                    }
                    t
                })
                .collect(),
            None => grid.into_iter().cloned().collect(),
        };
        tis.sort_by_key(|t| t.map_index);
        tis
    }

    /// The instances of the selected mapped cell by map index, as
    /// `mapped_instances` picks them, without copying them.
    pub fn mapped_refs(&self) -> Vec<&TaskInstance> {
        let Some((state, id)) = self.selected_mapped_id() else {
            return Vec::new();
        };
        let grid = state.task_tis(&id.run_id, &id.task_id);
        let mut tis = match state.mapped.get(&id) {
            Some(full) if !DetailsState::list_is_stale(full, &grid) => full.iter().collect(),
            _ => grid,
        };
        tis.sort_by_key(|t| t.map_index);
        tis
    }

    /// The labels of the selected mapped cell's instances by map index.
    /// They are worked out once per change of the instances and kept.
    pub fn mapped_labels(&self) -> std::rc::Rc<HashMap<i64, String>> {
        let Some((state, id)) = self.selected_mapped_id() else {
            return Default::default();
        };
        let key = (self.selected, state.version, id);
        if let Some(cache) = self.ui.label_cache.borrow().as_ref()
            && cache.key == key
        {
            return cache.labels.clone();
        }
        let labels = std::rc::Rc::new(crate::logic::mapped::label_map(&self.mapped_instances()));
        *self.ui.label_cache.borrow_mut() = Some(LabelCache {
            key,
            labels: labels.clone(),
        });
        labels
    }

    /// The details of the selected cell's DAG, and the map-index -1 id that
    /// keys its mapped instances.
    fn selected_mapped_id(&self) -> Option<(&DetailsState, TiId)> {
        let sel = self.selected_ti()?;
        let state = self.details(&sel.key.dag_id)?;
        let id = TiId {
            map_index: -1,
            ..TiId::of(&sel.key)
        };
        Some((state, id))
    }

    /// The XCom keys loaded for the selected task instance.
    pub fn xcom_entries(&self) -> Vec<XComEntry> {
        let Some(sel) = self.selected_ti() else {
            return Vec::new();
        };
        self.details(&sel.key.dag_id)
            .and_then(|d| d.xcom.get(&TiId::of(&sel.key)))
            .cloned()
            .unwrap_or_default()
    }

    /// The loaded value of one XCom key of the selected task instance.
    pub fn xcom_value(&self, name: &str) -> Option<XComEntry> {
        let sel = self.selected_ti()?;
        self.details(&sel.key.dag_id)?
            .xcom_values
            .get(&(TiId::of(&sel.key), name.to_string()))
            .cloned()
    }

    /// The rendered template fields of the selected task instance.
    pub fn rendered_fields(&self) -> Vec<(String, serde_json::Value)> {
        self.panel_ti()
            .and_then(|(ti, _)| ti.rendered_fields)
            .map(|v| crate::logic::details::rendered_rows(&v))
            .unwrap_or_default()
    }

    /// The task instance the panel and the rendered-fields overlay show, and
    /// `(try, tries)` when a try other than the newest is picked.
    pub fn panel_ti(&self) -> Option<(TaskInstance, Option<(u32, usize)>)> {
        let sel = self.selected_ti().filter(|s| !s.mapped_summary)?;
        let state = self.details(&sel.key.dag_id)?;
        let id = TiId::of(&sel.key);
        let base = state.known_ti(&id)?;
        let tries = state.tries.get(&id);
        if let (Some(pick), Some(tries)) = (self.ui.try_pick, tries)
            && let Some(entry) = tries.iter().find(|t| t.try_number == pick)
        {
            let mut shown = entry.clone();
            shown.rendered_fields = base.rendered_fields.clone();
            shown.note = shown.note.or_else(|| base.note.clone());
            return Some((shown, Some((pick, tries.len()))));
        }
        Some((base.clone(), None))
    }

    fn selected_details_mut(&mut self, dag_id: &str) -> Option<&mut DetailsState> {
        self.instances
            .get_mut(self.selected)
            .and_then(|i| i.details.get_mut(dag_id))
    }

    /// Asks for the runs below `paged_to`. Does nothing while an earlier ask
    /// is unanswered or once the history has ended.
    pub fn request_older_runs(&mut self, dag_id: &str) {
        let limit = self.run_limit(dag_id);
        let Some(state) = self
            .instances
            .get_mut(self.selected)
            .and_then(|i| i.details.get_mut(dag_id))
        else {
            return;
        };
        if state.older_pending.is_some() || state.history_end {
            return;
        }
        let Some(before) = state.paged_to else {
            return;
        };
        state.older_pending = Some(before);
        state.older_limit = limit as usize;
        self.send_selected(Request::LoadRuns {
            dag_id: dag_id.to_string(),
            before: Some(before),
            limit,
        });
    }

    /// Asks for the task instances of exactly the runs on screen.
    pub fn request_visible_tis(&mut self) {
        if let Some(request) = self.visible_tis_request() {
            self.send_selected(request);
        }
    }

    /// The task instances of the grid's visible runs, if a DAG view is open.
    pub(crate) fn visible_tis_request(&self) -> Option<Request> {
        // The last details screen, so a log or code screen on top of it doesn't stop its grid loading
        let Some(Screen::DagDetails {
            dag_id,
            cursor,
            scroll,
        }) = self
            .nav
            .active_stack()
            .iter()
            .rev()
            .find(|s| matches!(s, Screen::DagDetails { .. }))
            .cloned()
        else {
            return None;
        };
        let run_ids = self.shown_run_ids(&dag_id, cursor, scroll);
        (!run_ids.is_empty()).then_some(Request::LoadGridTis { dag_id, run_ids })
    }

    /// The run ids of a DAG view's columns, newest first.
    pub fn shown_run_ids(&self, dag_id: &str, cursor: GridCursor, scroll: usize) -> Vec<String> {
        let Some(state) = self.details(dag_id) else {
            return Vec::new();
        };
        let visible = self.visible_runs(dag_id);
        let start = grid::window_start(scroll, cursor.run(), visible, state.runs.len());
        state
            .runs
            .iter()
            .skip(start)
            .take(visible)
            .map(|r| r.dag_run_id.clone())
            .collect()
    }

    fn run_limit(&self, dag_id: &str) -> u32 {
        (self.visible_runs(dag_id) + RUNS_EXTRA) as u32
    }

    fn send_selected(&mut self, request: Request) {
        self.send_to(self.selected, request);
    }

    pub fn send_to(&mut self, instance: usize, request: Request) {
        self.outbox.push(WorkerCommand::Send { instance, request });
    }

    pub fn send_fresh(&mut self, instance: usize, request: Request) {
        self.outbox
            .push(WorkerCommand::SendFresh { instance, request });
    }

    /// Asks the selected instance for one DAG's details.
    pub fn request_details(&mut self, dag_id: String) {
        self.send_selected(Request::LoadDagDetails { dag_id });
    }

    /// Sends to the selected instance, behind anything asked for on screen.
    pub fn send_background(&mut self, request: Request) {
        self.outbox.push(WorkerCommand::Background {
            instance: self.selected,
            request,
        });
    }
}

/// A task instance in one of these states has not started, and Airflow can say why.
pub fn waits(state: &TiState) -> bool {
    matches!(
        state,
        TiState::NoStatus | TiState::Scheduled | TiState::Queued | TiState::UpForRetry
    )
}

/// Runs asked for beyond the ones that fit, so a window resize or a step left needs no new call.
const RUNS_EXTRA: usize = 5;

impl InstanceState {
    /// Where the instance keeps its DAG files: its `remote_dags`, else the folder all
    /// its DAG files share, else `file`'s own folder. Traceback frames outside it
    /// count as library frames and are left out of the text.
    pub fn dags_root(&self, file: &str) -> Option<String> {
        let filelocs = || {
            self.dags
                .iter()
                .map(|d| d.fileloc.clone())
                .collect::<Vec<_>>()
        };
        self.remote_dags
            .clone()
            .or_else(|| crate::logic::paths::infer_remote_dags(&filelocs()))
            .or_else(|| {
                let folder = std::path::Path::new(file)
                    .parent()?
                    .to_string_lossy()
                    .into_owned();
                (!folder.is_empty()).then_some(folder)
            })
    }

    fn from_config(instance: &InstanceConfig) -> InstanceState {
        let (mwaa, detail, env, region) = match &instance.kind {
            InstanceKind::Mwaa {
                environment,
                region,
                ..
            } => (
                true,
                environment.clone(),
                environment.clone(),
                region.clone(),
            ),
            InstanceKind::Airflow { url, .. } => {
                (false, plain_host(url), String::new(), String::new())
            }
        };
        InstanceState {
            name: instance.name.clone(),
            production: instance.production,
            access: if instance.read_only {
                Access::ReadOnlyConfig
            } else {
                Access::Writable
            },
            mwaa,
            host: detail.clone(),
            detail,
            source: instance.source.clone(),
            login: instance.login.clone(),
            tail_command: instance.tail_command.clone(),
            aws_profile: match &instance.kind {
                InstanceKind::Mwaa { aws_profile, .. } => aws_profile.clone(),
                InstanceKind::Airflow { .. } => None,
            },
            web_base: match &instance.kind {
                InstanceKind::Airflow { url, .. } => Some(url.trim_end_matches('/').to_string()),
                InstanceKind::Mwaa { .. } => None,
            },
            remote_dags: instance
                .source
                .as_ref()
                .and_then(|s| s.remote_dags.clone())
                .or_else(|| mwaa.then(|| "/usr/local/airflow/dags".to_string())),
            env,
            region,
            status: InstanceStatus::NotChecked,
            dags: Vec::new(),
            recent_runs: HashMap::new(),
            runs_loaded: false,
            failures_24h: HashMap::new(),
            import_errors: Vec::new(),
            stale: false,
            last_refreshed: None,
            cached: false,
            banner: None,
            version_warning: None,
            details: HashMap::new(),
            today: TodayState::default(),
            week: WeekState::default(),
            failure_lines: HashMap::new(),
            write_in_flight: false,
            preview_in_flight: false,
            refresh_streaks: errors::RefreshStreaks::default(),
        }
    }

    /// The step the check starts with. The worker reports only the result, so
    /// this is the step shown while it runs.
    fn first_step(&self) -> CheckStep {
        if self.mwaa {
            CheckStep::Credentials
        } else {
            CheckStep::Webserver
        }
    }

    /// The last check failed, or the data is older than it should be.
    pub fn has_problem(&self) -> bool {
        matches!(self.status, InstanceStatus::Failed(_)) || self.stale
    }

    /// DAGs whose latest finished run failed or that have an import error, plus
    /// files that failed to load.
    pub fn failing_count(&self) -> usize {
        failing_dags(&self.dags, &self.recent_runs, &self.import_errors) + self.broken_file_count()
    }

    pub fn broken_file_count(&self) -> usize {
        broken_files(&self.dags, &self.import_errors)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;

    fn instance(run: &str, task: &str, map_index: i64) -> TaskInstance {
        serde_json::from_value(serde_json::json!({
            "dag_id": "d", "dag_run_id": run, "task_id": task, "map_index": map_index,
            "state": "success", "try_number": 1,
        }))
        .unwrap()
    }

    fn two_instances() -> Model {
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n  - name: b\n    kind: airflow\n    url: http://b\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        Model::from_config(&config, chrono_tz::Tz::UTC)
    }

    #[test]
    fn access_comes_from_read_only_in_the_config() {
        let m = crate::handlers::actions::tests::model_with(false, true);
        assert_eq!(m.instances[0].access, Access::ReadOnlyConfig);
        assert_eq!(m.instances[1].access, Access::Writable);
        assert!(Access::Writable.can_write());
        assert!(!Access::ReadOnlyConfig.can_write());
        assert!(!Access::ViewOnlyRole.can_write());
    }

    #[test]
    fn the_quit_warning_shows_only_while_quit_is_armed_and_a_write_is_going() {
        let mut m = two_instances();
        assert_eq!(m.quit_warning(), None);
        m.instances[1].write_in_flight = true;
        assert_eq!(m.quit_warning(), None);
        m.ui.quit_armed = true;
        assert_eq!(
            m.quit_warning().as_deref(),
            Some("A change to b is still going. Press q again to quit anyway.")
        );
        m.instances[1].write_in_flight = false;
        assert_eq!(m.quit_warning(), None);
    }

    #[test]
    fn map_indexes_cover_the_given_runs() {
        let mut state = DetailsState::default();
        state.tis.insert(
            "a".into(),
            (0..=2).map(|i| instance("a", "fan", i)).collect(),
        );
        let mut b: Vec<_> = (0..=3).map(|i| instance("b", "fan", i)).collect();
        b.push(instance("b", "plain", -1));
        state.tis.insert("b".into(), b);
        let runs = |ids: &[&str]| ids.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(state.map_indexes("fan", &runs(&["a", "b"])), [0, 1, 2, 3]);
        assert_eq!(state.map_indexes("fan", &runs(&["a"])), [0, 1, 2]);
        assert_eq!(
            state.map_indexes("plain", &runs(&["a", "b"])),
            Vec::<i64>::new()
        );
    }

    #[test]
    fn selected_ti_shows_the_summary_when_the_run_has_no_such_instance() {
        let mut m = crate::ui::testing::details_model();
        if let Screen::DagDetails { cursor, .. } = m.nav.base_mut() {
            *cursor = GridCursor::Cell { task: 1, run: 0 };
        }
        m.ui.bars = true;
        m.ui.mapped_pick = Some(7);
        let sel = m.selected_ti().unwrap();
        assert_eq!(sel.key.map_index, None);
        assert!(sel.mapped_summary);
    }

    #[test]
    fn instance_state_keeps_tail_command_and_aws_profile() {
        let yaml = "instances:\n  - name: p\n    kind: mwaa\n    environment: e\n    region: us-east-1\n    aws_profile: work\n    tail_command: \"aws logs tail {log_path}\"\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let m = Model::from_config(&config, chrono_tz::Tz::UTC);
        assert!(m.instances[0].tail_command.is_some());
        assert_eq!(m.instances[0].aws_profile.as_deref(), Some("work"));
    }

    #[test]
    fn send_background_targets_the_selected_instance_in_the_background_lane() {
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n  - name: b\n    kind: airflow\n    url: http://b\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, chrono_tz::Tz::UTC);
        m.selected = 1;
        m.send_background(Request::LoadVariables);
        assert!(matches!(
            m.outbox.as_slice(),
            [WorkerCommand::Background {
                instance: 1,
                request: Request::LoadVariables
            }]
        ));
    }

    #[test]
    fn the_cache_lives_in_an_airbud_folder() {
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let m = Model::from_config(&config, chrono_tz::Tz::UTC);
        assert!(m.cache_dir.ends_with("airbud"), "{:?}", m.cache_dir);
    }

    #[test]
    fn hidden_matches_count_dags_behind_the_tag_and_paused_filters() {
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, chrono_tz::Tz::UTC);
        let dag = |id: &str, tag: &str, paused: bool| -> Dag {
            serde_json::from_value(serde_json::json!({
                "dag_id": id, "is_paused": paused, "fileloc": format!("/{id}.py"),
                "file_token": "t", "tags": [{"name": tag}],
            }))
            .unwrap()
        };
        m.instances[0].dags = vec![
            dag("parse_rollup_into_csv_export", "dwh", false),
            dag("price_data_5_mins", "pricing", false),
            dag("price_projected", "pricing", false),
            dag("weather_sync", "weather", true),
        ];
        m.instances[0].last_refreshed = Some(m.now);
        assert_eq!(m.dag_matches(), None, "a blank filter ranks nothing");
        assert_eq!(m.hidden_dag_matches(), 0);

        m.ui.dag_search.text = "price".into();
        m.tags.pick("pricing");
        assert_eq!(m.dag_matches().map(|f| f.len()), Some(2));
        assert_eq!(m.dag_row_total(), 2);
        assert_eq!(m.hidden_dag_matches(), 1, "parse_rollup is under dwh");

        m.tags.pick("weather");
        assert_eq!(m.dag_matches().map(|f| f.len()), Some(0));
        assert!(m.dag_rows().is_empty());
        assert_eq!(m.hidden_dag_matches(), 3);

        m.tags.filter = None;
        m.nav.list_mut().1.hide_paused = true;
        m.ui.dag_search.text = "sync".into();
        assert_eq!(m.dag_row_total(), 3);
        assert_eq!(m.dag_matches().map(|f| f.len()), Some(0));
        assert_eq!(m.hidden_dag_matches(), 1, "weather_sync is paused");

        m.ui.dag_search.text = "  ".into();
        assert_eq!(m.dag_matches(), None);
        assert_eq!(m.hidden_dag_matches(), 0);
    }

    #[test]
    fn logins_reach_the_model() {
        let yaml = "logins:\n  work:\n    command: \"saml2aws login\"\ninstances:\n  - name: a\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n    login: work\n  - name: b\n    kind: airflow\n    url: http://b\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let m = Model::from_config(&config, chrono_tz::Tz::UTC);
        assert_eq!(m.instances[0].login.as_deref(), Some("work"));
        assert_eq!(m.instances[1].login, None);
        assert_eq!(m.logins["work"], "saml2aws login");
    }
}
