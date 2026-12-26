use std::collections::HashMap;

use jiff::{SignedDuration, Timestamp};

use super::{Model, TerminalRequest};

/// A login link opened this long ago still has a good session behind it. MWAA
/// ends sessions after 12 hours.
pub const LOGIN_VALID: SignedDuration = SignedDuration::from_hours(11);

/// The pause between the login link and the page link. The login link lands on
/// the home page, and the page link needs the session it sets up.
pub const FOLLOW_UP_AFTER: SignedDuration = SignedDuration::from_secs(3);

/// The page link that follows a login link.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FollowUp {
    pub instance: usize,
    pub url: String,
    pub due: Timestamp,
}

/// Opening pages in the browser. Kept in memory only: a restart logs in again.
#[derive(Debug, Default)]
pub struct WebState {
    /// Per MWAA instance: its web origin and when this session last opened a login link for it.
    logins: HashMap<usize, (String, Timestamp)>,
    /// Per instance: `W` asked for a login link and wants this path opened once it arrives.
    pub awaiting: HashMap<usize, String>,
    /// At most one per instance.
    pub follow_ups: Vec<FollowUp>,
}

impl WebState {
    /// The origin of an instance whose login is still good.
    pub fn origin_if_logged_in(&self, instance: usize, now: Timestamp) -> Option<&str> {
        let (origin, at) = self.logins.get(&instance)?;
        (now - *at < LOGIN_VALID).then_some(origin.as_str())
    }

    pub fn record_login(&mut self, instance: usize, origin: String, now: Timestamp) {
        self.logins.insert(instance, (origin, now));
    }
}

impl Model {
    /// The request that opens `url` with `open_command`. The URL is the last
    /// argument and goes nowhere else: it may carry a login token.
    pub fn open_request(&self, url: &str) -> Result<TerminalRequest, String> {
        let words = match &self.open_command {
            Some(command) => shell_words::split(command)
                .map_err(|_| "Can't read open_command in your config.".to_string())?,
            None if cfg!(target_os = "macos") => vec!["open".to_string()],
            None => vec!["xdg-open".to_string()],
        };
        let Some((program, args)) = words.split_first() else {
            return Err("open_command in your config is empty.".into());
        };
        let mut args = args.to_vec();
        args.push(url.to_string());
        Ok(TerminalRequest::OpenInBackground {
            program: program.clone(),
            args,
        })
    }

    /// Opens each page link whose time has come.
    pub fn tick_web(&mut self) {
        let now = self.now;
        let (due, waiting): (Vec<_>, Vec<_>) = std::mem::take(&mut self.web.follow_ups)
            .into_iter()
            .partition(|f| f.due <= now);
        self.web.follow_ups = waiting;
        for follow_up in due {
            if let Ok(request) = self.open_request(&follow_up.url) {
                self.ui.terminal_requests.push(request);
            }
        }
    }
}
