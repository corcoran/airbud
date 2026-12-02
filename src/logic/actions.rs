//! The words for every write outcome.

use crate::airflow::client::ClientError;
use crate::logic::banner::short_phrase;
use crate::services::instance::RequestKey;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    Pause,
    Unpause,
}

impl Action {
    pub fn noun(self) -> &'static str {
        match self {
            Action::Pause => "pause",
            Action::Unpause => "unpause",
        }
    }
}

/// The action and DAG id of a write request, or `None` for a read.
pub fn write_action(key: &RequestKey) -> Option<(Action, &str)> {
    match key {
        RequestKey::SetPaused { dag_id, paused } => {
            let action = if *paused {
                Action::Pause
            } else {
                Action::Unpause
            };
            Some((action, dag_id))
        }
        _ => None,
    }
}

pub fn success_text(action: Action, dag_id: &str) -> String {
    match action {
        Action::Pause => format!("Paused {dag_id}."),
        Action::Unpause => format!("Unpaused {dag_id}."),
    }
}

pub fn failure_text(action: Action, dag_id: &str, error: &ClientError) -> String {
    match error {
        ClientError::Forbidden => "Airflow says your role can't do this. Pause, clear and trigger need the User role or higher, with access to this DAG.".to_string(),
        ClientError::NotFound => "Airflow no longer has that DAG or run.".to_string(),
        ClientError::Timeout | ClientError::Network(_) => format!(
            "Airflow did not answer. The {} may or may not have happened. Refreshing to check.",
            action.noun()
        ),
        ClientError::Connect(_) => "Could not reach Airflow. Nothing was changed.".to_string(),
        _ => format!(
            "Couldn't {} {dag_id}: {}.",
            action.noun(),
            short_phrase(error)
        ),
    }
}

/// True when the write may or may not have landed, or its target is gone, so
/// the screen's data is worth reloading.
pub fn refresh_after(error: &ClientError) -> bool {
    matches!(
        error,
        ClientError::NotFound | ClientError::Timeout | ClientError::Network(_)
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logic::banner::short_phrase;

    const ROLE: &str = "Airflow says your role can't do this. Pause, clear and trigger need the User role or higher, with access to this DAG.";

    #[test]
    fn each_failure_has_its_own_text() {
        let f = |a, e: ClientError| failure_text(a, "write_pause", &e);
        assert_eq!(f(Action::Pause, ClientError::Forbidden), ROLE);
        assert_eq!(
            f(Action::Pause, ClientError::NotFound),
            "Airflow no longer has that DAG or run."
        );
        assert_eq!(
            f(Action::Pause, ClientError::Timeout),
            "Airflow did not answer. The pause may or may not have happened. Refreshing to check."
        );
        assert_eq!(
            f(Action::Unpause, ClientError::Network("reset".into())),
            "Airflow did not answer. The unpause may or may not have happened. Refreshing to check."
        );
        assert_eq!(
            f(Action::Pause, ClientError::Connect("refused".into())),
            "Could not reach Airflow. Nothing was changed."
        );
    }

    #[test]
    fn a_401_or_400_write_gets_the_short_phrase() {
        for e in [
            ClientError::Unauthorized,
            ClientError::Http {
                status: 400,
                body: "bad".into(),
            },
        ] {
            let text = failure_text(Action::Pause, "write_pause", &e);
            assert_eq!(
                text,
                format!("Couldn't pause write_pause: {}.", short_phrase(&e))
            );
            assert!(!text.contains("role"));
        }
    }

    #[test]
    fn success_says_what_happened() {
        assert_eq!(success_text(Action::Pause, "a"), "Paused a.");
        assert_eq!(success_text(Action::Unpause, "a"), "Unpaused a.");
    }

    #[test]
    fn only_timeouts_network_errors_and_404s_refresh() {
        assert!(refresh_after(&ClientError::NotFound));
        assert!(refresh_after(&ClientError::Timeout));
        assert!(refresh_after(&ClientError::Network("x".into())));
        assert!(!refresh_after(&ClientError::Connect("x".into())));
        assert!(!refresh_after(&ClientError::Forbidden));
        assert!(!refresh_after(&ClientError::Unauthorized));
    }

    #[test]
    fn write_action_names_pause_keys_only() {
        let pause = RequestKey::SetPaused {
            dag_id: "d".into(),
            paused: true,
        };
        let unpause = RequestKey::SetPaused {
            dag_id: "d".into(),
            paused: false,
        };
        assert_eq!(write_action(&pause), Some((Action::Pause, "d")));
        assert_eq!(write_action(&unpause), Some((Action::Unpause, "d")));
        assert_eq!(write_action(&RequestKey::DagRuns), None);
        assert_eq!(Action::Pause.noun(), "pause");
        assert_eq!(Action::Unpause.noun(), "unpause");
    }
}
