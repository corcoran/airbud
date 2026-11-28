use crate::airflow::types::{RunState, TiState};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StateColor {
    Green,
    Red,
    LightRed,
    Yellow,
    Cyan,
    Blue,
    Magenta,
    Gray,
    DarkGray,
}

pub fn ti_symbol(state: &TiState) -> (char, StateColor) {
    use StateColor::*;
    match state {
        TiState::Success => ('■', Green),
        TiState::Failed => ('✗', Red),
        TiState::UpstreamFailed => ('⊘', LightRed),
        TiState::Skipped => ('○', Magenta),
        TiState::Running => ('▶', Yellow),
        TiState::Queued => ('◌', DarkGray),
        TiState::Scheduled => ('◌', Gray),
        TiState::UpForRetry => ('↻', Yellow),
        TiState::UpForReschedule => ('↻', Cyan),
        TiState::Deferred => ('◇', Blue),
        TiState::Removed => ('–', DarkGray),
        TiState::Restarting => ('↻', Magenta),
        TiState::NoStatus | TiState::Unknown(_) => ('·', DarkGray),
    }
}

pub fn run_symbol(state: &RunState) -> (char, StateColor) {
    match state {
        RunState::Queued => ti_symbol(&TiState::Queued),
        RunState::Running => ti_symbol(&TiState::Running),
        RunState::Success => ti_symbol(&TiState::Success),
        RunState::Failed => ti_symbol(&TiState::Failed),
        RunState::Unknown(_) => ti_symbol(&TiState::NoStatus),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use StateColor::*;

    #[test]
    fn every_ti_state_has_a_symbol() {
        let rows = [
            (TiState::Success, '■', Green),
            (TiState::Failed, '✗', Red),
            (TiState::UpstreamFailed, '⊘', LightRed),
            (TiState::Skipped, '○', Magenta),
            (TiState::Running, '▶', Yellow),
            (TiState::Queued, '◌', DarkGray),
            (TiState::Scheduled, '◌', Gray),
            (TiState::UpForRetry, '↻', Yellow),
            (TiState::UpForReschedule, '↻', Cyan),
            (TiState::Deferred, '◇', Blue),
            (TiState::Removed, '–', DarkGray),
            (TiState::Restarting, '↻', Magenta),
            (TiState::NoStatus, '·', DarkGray),
            (TiState::Unknown("zombie".into()), '·', DarkGray),
        ];
        for (state, sym, color) in rows {
            assert_eq!(ti_symbol(&state), (sym, color), "{state:?}");
        }
    }

    #[test]
    fn every_run_state_has_a_symbol() {
        let rows = [
            (RunState::Success, '■', Green),
            (RunState::Failed, '✗', Red),
            (RunState::Running, '▶', Yellow),
            (RunState::Queued, '◌', DarkGray),
            (RunState::Unknown("x".into()), '·', DarkGray),
        ];
        for (state, sym, color) in rows {
            assert_eq!(run_symbol(&state), (sym, color), "{state:?}");
        }
    }
}
