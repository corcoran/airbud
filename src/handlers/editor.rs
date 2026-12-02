//! The editor round trip shared by the dialogs that edit text outside the app.

use crate::handlers::log::editor_command;
use crate::model::{Model, TerminalRequest};

/// Writes `text` to a private file and builds the request that opens the
/// editor on it. `what` names the text in the error ("the conf"). A failure
/// leaves no file behind.
pub(crate) fn edit_request(
    model: &Model,
    prefix: &str,
    suffix: &str,
    text: &str,
    what: &str,
) -> Result<TerminalRequest, String> {
    let path = crate::files::write_private(&model.cache_dir, prefix, suffix, text)
        .map_err(|e| format!("Couldn't write {what} for the editor: {e}."))?;
    match editor_command(
        model.editor.as_deref(),
        std::env::var("VISUAL").ok().as_deref(),
        std::env::var("EDITOR").ok().as_deref(),
        None,
        &path,
    ) {
        Some((program, args)) => Ok(TerminalRequest::EditFile {
            path,
            program,
            args,
        }),
        None => {
            let _ = std::fs::remove_file(&path);
            Err("Couldn't read the editor setting.".to_string())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handlers::actions::tests::model;
    use crate::model::TerminalRequest;

    #[test]
    fn edit_request_writes_a_private_file_for_the_editor() {
        use std::os::unix::fs::PermissionsExt;
        let mut m = model();
        let dir = tempfile::tempdir().unwrap();
        m.cache_dir = dir.path().to_path_buf();
        m.editor = Some("nvim".into());
        let request = edit_request(&m, "value-", ".txt", "hello", "the value").unwrap();
        let TerminalRequest::EditFile {
            path,
            program,
            args,
        } = request
        else {
            panic!("not an edit request")
        };
        assert_eq!(program, "nvim");
        assert_eq!(args, vec![path.to_string_lossy().into_owned()]);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "hello");
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }

    #[test]
    fn a_bad_editor_setting_leaves_no_file() {
        let mut m = model();
        let dir = tempfile::tempdir().unwrap();
        m.cache_dir = dir.path().to_path_buf();
        m.editor = Some("\"unclosed".into());
        let result = edit_request(&m, "value-", ".txt", "hello", "the value");
        assert_eq!(
            result.err().as_deref(),
            Some("Couldn't read the editor setting.")
        );
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }
}
