use std::path::PathBuf;

use crate::logic::tags::LocalTags;
use crate::model::{Model, Toast};

/// Takes the result of reading `tags.yaml` at startup. A file that can't be
/// used leaves the tags empty, tells the user, and makes `T` refuse to save,
/// since saving would overwrite the file.
pub fn apply_loaded(model: &mut Model, path: PathBuf, loaded: anyhow::Result<LocalTags>) {
    match loaded {
        Ok(local) => model.tags.local = local,
        Err(err) => {
            let problem = err.root_cause().to_string();
            model.ui.toasts.push(Toast::error(format!(
                "Couldn't use {}: {problem}",
                path.display()
            )));
            model.tags.problem = Some(problem);
        }
    }
    model.tags.path = Some(path);
}
