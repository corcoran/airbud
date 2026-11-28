pub mod nav;
pub mod ui;

use chrono::{DateTime, Utc};
use chrono_tz::Tz;

use crate::config::{Config, InstanceConfig, InstanceKind};

pub use nav::{Nav, Screen};
pub use ui::{Dialog, TerminalRequest, Toast, ToastKind, UiState};

pub struct Model {
    pub instances: Vec<InstanceState>,
    pub selected: usize,
    pub nav: Nav,
    pub ui: UiState,
    /// The zone times are shown in. `z` switches it between UTC and `local_tz`.
    pub tz: Tz,
    /// The machine's time zone.
    pub local_tz: Tz,
    pub now: DateTime<Utc>,
}

pub struct InstanceState {
    pub name: String,
    pub production: bool,
    pub read_only: bool,
    /// What the home screen shows after the name: `MWAA {environment}` or the URL.
    pub detail: String,
    pub status: InstanceStatus,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InstanceStatus {
    NotChecked,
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
            tz,
            local_tz,
            now: Utc::now(),
        }
    }
}

impl InstanceState {
    fn from_config(instance: &InstanceConfig) -> InstanceState {
        let detail = match &instance.kind {
            InstanceKind::Mwaa { environment, .. } => format!("MWAA {environment}"),
            InstanceKind::Airflow { url, .. } => url.clone(),
        };
        InstanceState {
            name: instance.name.clone(),
            production: instance.production,
            read_only: instance.read_only,
            detail,
            status: InstanceStatus::NotChecked,
        }
    }
}
