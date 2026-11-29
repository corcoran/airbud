pub mod nav;
pub mod ui;

use std::collections::HashMap;
use std::path::PathBuf;

use chrono::{DateTime, Utc};
use chrono_tz::Tz;

use crate::airflow::plain_host;
use crate::airflow::types::{Dag, DagRun, ImportError};
use crate::config::{Config, InstanceConfig, InstanceKind};
use crate::logic::dag_list::{DagGroup, DagRow, build_rows};
use crate::logic::failing::failing_dags;
use crate::logic::startup::CheckStep;
use crate::logic::tags::{LocalTags, TagIndex};
use crate::services::instance::Request;

pub use nav::{Nav, Screen};
pub use ui::{Dialog, TerminalRequest, Toast, ToastKind, UiState};

pub struct Model {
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
    /// Work for the instance workers. The main loop sends it after each event.
    pub outbox: Vec<WorkerCommand>,
}

pub struct TagState {
    pub local: LocalTags,
    /// Tags picked this session, newest first.
    pub recent: Vec<String>,
    /// The tag the DAG list is filtered to.
    pub filter: Option<String>,
    pub hide: Vec<String>,
    pub hide_matching: Option<regex::Regex>,
    /// Tag order while a filter is on, so number keys keep their meaning.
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
    Send { instance: usize, request: Request },
    SetActive { instance: usize, active: bool },
}

pub struct InstanceState {
    pub name: String,
    pub production: bool,
    pub read_only: bool,
    pub mwaa: bool,
    /// What the startup panel shows after the name: the MWAA environment or `host:port`.
    pub detail: String,
    /// Where the DAG files live on the Airflow side. Import error paths are shown relative to it.
    pub remote_dags: Option<String>,
    /// Naming for failure messages. For MWAA `host` is the environment name.
    pub host: String,
    pub env: String,
    pub region: String,
    pub status: InstanceStatus,
    pub dags: Vec<Dag>,
    pub recent_runs: HashMap<String, Vec<DagRun>>,
    pub failures_24h: HashMap<String, u32>,
    pub import_errors: Vec<ImportError>,
    /// The last refresh failed; the data shown is older than it should be.
    pub stale: bool,
    pub last_refreshed: Option<DateTime<Utc>>,
    /// The data came from the cache and no live DAG list has replaced it yet.
    pub cached: bool,
    pub banner: Option<String>,
    pub version_warning: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InstanceStatus {
    NotChecked,
    Checking(CheckStep),
    Ok { dag_count: usize, version: String },
    Failed(String),
}

impl Model {
    /// `local_tz` is the machine's zone. `config.timezone` picks the starting zone:
    /// `local` means `local_tz`, anything else is an IANA name (UTC if unparseable).
    pub fn from_config(config: &Config, local_tz: Tz) -> Model {
        let tz = if config.timezone == "local" {
            local_tz
        } else {
            config.timezone.parse::<Tz>().unwrap_or(Tz::UTC)
        };
        Model {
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
            outbox: Vec::new(),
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
        self.selected = index;
        self.outbox.push(WorkerCommand::SetActive {
            instance: index,
            active: true,
        });
        // Until the screens keep your place across instances, the old DAG
        // is not shown under the new instance.
        while matches!(self.nav.current(), Screen::DagDetails { .. }) {
            self.nav.pop();
        }
        let (cursor, _) = self.nav.list_mut();
        *cursor = 0;
        self.ui.selected_dag = None;
        self.tags.filter = None;
        self.tags.frozen = None;
        self.ui.banner_focus = false;
        self.ui.list_offset.set(0);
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

    /// The tag row: tags with DAG counts, in the order the number keys use.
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

    /// The DAG list rows of the selected instance, grouped and filtered to the chosen tag.
    pub fn dag_rows(&self) -> Vec<(DagGroup, Vec<DagRow>)> {
        let Some(instance) = self.selected_instance() else {
            return Vec::new();
        };
        let index = self.tag_index();
        let filter = self.tags.filter.as_deref();
        let mut groups = build_rows(
            &instance.dags,
            &instance.recent_runs,
            &instance.failures_24h,
            &instance.import_errors,
            &|id| filter.is_none_or(|tag| index.has(id, tag)),
            self.nav.list().1,
        );
        for row in groups.iter_mut().flat_map(|(_, rows)| rows) {
            row.tags = index.tags_for(&row.dag_id);
        }
        groups
    }

    /// The DAG under the list cursor.
    pub fn selected_dag_id(&self) -> Option<String> {
        let (selected, _) = self.nav.list();
        self.dag_rows()
            .into_iter()
            .flat_map(|(_, rows)| rows)
            .nth(selected)
            .map(|r| r.dag_id)
    }

    /// Keeps the cursor on the DAG the user moved it to when the rows change
    /// or reorder. A cursor the user has not moved stays on the first row. When
    /// its DAG is gone it keeps its position, limited to the last row.
    pub fn sync_list_selection(&mut self) {
        let ids: Vec<String> = self
            .dag_rows()
            .into_iter()
            .flat_map(|(_, rows)| rows.into_iter().map(|r| r.dag_id))
            .collect();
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
}

impl InstanceState {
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
            read_only: instance.read_only,
            mwaa,
            host: detail.clone(),
            detail,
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
            failures_24h: HashMap::new(),
            import_errors: Vec::new(),
            stale: false,
            last_refreshed: None,
            cached: false,
            banner: None,
            version_warning: None,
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

    /// DAGs whose latest finished run failed or that have an import error.
    pub fn failing_count(&self) -> usize {
        failing_dags(&self.dags, &self.recent_runs, &self.import_errors)
    }
}
