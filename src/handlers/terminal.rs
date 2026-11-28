use std::io;
use std::process::ExitStatus;

use crate::model::{Model, Toast};

/// Raises a toast when a program run in the terminal failed to start or exited with an error.
pub fn handle_run_result(model: &mut Model, program: &str, result: io::Result<ExitStatus>) {
    match result {
        Ok(status) if status.success() => {}
        Ok(status) => model
            .ui
            .toasts
            .push(Toast::error(format!("{program} exited with {status}."))),
        Err(err) => handle_spawn_error(model, program, &err),
    }
}

/// Raises a toast when a background program failed to start.
pub fn handle_spawn_error(model: &mut Model, program: &str, err: &io::Error) {
    model
        .ui
        .toasts
        .push(Toast::error(format!("Could not start {program}: {err}.")));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::model::ToastKind;

    fn model() -> Model {
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n";
        Model::from_config(
            &Config::from_yaml(yaml, &|_| None).unwrap(),
            chrono_tz::Tz::UTC,
        )
    }

    #[test]
    fn failed_start_raises_an_error_toast() {
        let mut m = model();
        let err = io::Error::new(io::ErrorKind::NotFound, "no such file");
        handle_run_result(&mut m, "vim", Err(err));
        assert_eq!(m.ui.toasts.len(), 1);
        assert_eq!(m.ui.toasts[0].kind, ToastKind::Error);
        assert!(m.ui.toasts[0].message.contains("vim"));
    }

    #[test]
    fn successful_run_raises_nothing() {
        use std::os::unix::process::ExitStatusExt;
        let mut m = model();
        handle_run_result(&mut m, "vim", Ok(ExitStatus::from_raw(0)));
        assert!(m.ui.toasts.is_empty());
    }

    #[test]
    fn nonzero_exit_raises_an_error_toast() {
        use std::os::unix::process::ExitStatusExt;
        let mut m = model();
        handle_run_result(&mut m, "vim", Ok(ExitStatus::from_raw(1 << 8)));
        assert_eq!(m.ui.toasts.len(), 1);
    }
}
