//! Answers for the DAG view's error box.

use crate::logic::zone::Tz;

use crate::airflow::client::{ClientError, TiKey};
use crate::logic::banner::{Target, panel_banner};
use crate::logic::task_error::ErrorText;
use crate::model::{Model, TiId};

/// Keeps what arrived for one try, with the zone of its times, on the instance
/// that answered. Dropped when that instance no longer has the DAG's details.
pub fn apply(
    model: &mut Model,
    instance: usize,
    key: &TiKey,
    try_number: u32,
    tz: Tz,
    text: ErrorText,
) {
    if tz != model.tz {
        // The zone changed while it loaded: rest again so the box asks in the new zone
        model.ui.error_rest = None;
    }
    let Some(state) = model
        .instances
        .get_mut(instance)
        .and_then(|i| i.details.get_mut(&key.dag_id))
    else {
        return;
    };
    let id = (TiId::of(key), try_number);
    state.errors_asked.remove(&id);
    state.task_errors.insert(id, (tz, text));
}

/// The log could not be loaded. The box says why, and a later rest asks again.
pub fn apply_failed(
    model: &mut Model,
    instance: usize,
    key: &TiKey,
    try_number: u32,
    error: &ClientError,
) {
    let Some(state) = model.instances.get(instance) else {
        return;
    };
    let target = Target {
        host: &state.host,
        env: &state.env,
        region: &state.region,
        has_login: state.login.is_some(),
    };
    let text = ErrorText::Unreadable(panel_banner("the log", error, &target));
    let tz = model.tz;
    apply(model, instance, key, try_number, tz, text);
}
