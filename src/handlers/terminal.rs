use std::io::{self, Write};
use std::process::{Command, ExitStatus, Stdio};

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

/// Runs the user's `clipboard_command` and hands it `text` on standard input.
pub fn copy_with_command(command: &str, text: &str) -> io::Result<()> {
    let words = shell_words::split(command)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
    let Some((program, args)) = words.split_first() else {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "empty command"));
    };
    let mut child = Command::new(program)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    let written = match child.stdin.take() {
        Some(mut stdin) => stdin.write_all(text.as_bytes()),
        None => Ok(()),
    };
    // Always reaped, even when the write failed because the command exited early
    let status = child.wait()?;
    written?;
    if status.success() {
        Ok(())
    } else {
        Err(io::Error::other(format!("exited with {status}")))
    }
}

/// What the paused terminal says after a login command fails. A command that
/// dies from a signal, such as Ctrl-C, has no exit code.
pub fn login_failed_prompt(status: ExitStatus) -> String {
    match status.code() {
        Some(code) => format!("Login command failed (exit {code}). Press Enter to go back."),
        None => "Login command was stopped. Press Enter to go back.".to_string(),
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
    use std::os::unix::process::ExitStatusExt;

    #[test]
    fn login_failed_prompt_names_the_exit_code() {
        assert_eq!(
            login_failed_prompt(ExitStatus::from_raw(1 << 8)),
            "Login command failed (exit 1). Press Enter to go back."
        );
    }

    #[test]
    fn login_failed_prompt_for_ctrl_c() {
        assert_eq!(
            login_failed_prompt(ExitStatus::from_raw(signal_hook::consts::SIGINT)),
            "Login command was stopped. Press Enter to go back."
        );
    }

    fn model() -> Model {
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a\n    username: u\n    password: p\n";
        Model::from_config(
            &Config::from_yaml(yaml, &|_| None).unwrap(),
            chrono_tz::Tz::UTC,
        )
    }

    #[test]
    fn copy_command_gets_the_text_on_stdin() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out.txt");
        let command = format!("sh -c 'cat > {}'", out.display());
        copy_with_command(&command, "a line").unwrap();
        assert_eq!(std::fs::read_to_string(out).unwrap(), "a line");
        assert!(copy_with_command("", "x").is_err());
        assert!(copy_with_command("sh -c 'exit 3'", "x").is_err());
        let big = "x".repeat(1 << 20);
        assert!(copy_with_command("sh -c 'exit 0'", &big).is_err());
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
