use std::io::{self, Write};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::Duration;

use anyhow::Result;
use crossterm::{
    event::{self, Event},
    execute,
    terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
};
use ratatui::{Terminal, backend::CrosstermBackend};

use crate::config::Config;
use crate::debug_log;
use crate::handlers::{
    keyboard::{KeyOutcome, handle_key},
    terminal::{handle_run_result, handle_spawn_error},
};
use crate::logic;
use crate::model::{Model, TerminalRequest};
use crate::ui;

const POLL_INTERVAL: Duration = Duration::from_millis(250);
const TOAST_LIFETIME: Duration = Duration::from_millis(1500);

pub fn run(config: Config, _cache_dir: PathBuf, vim: bool) -> Result<()> {
    let mut model = Model::from_config(&config, system_tz());
    model.ui.vim_mode |= vim;

    install_panic_hook();
    let mut terminal = match enter_terminal() {
        Ok(terminal) => terminal,
        Err(err) => {
            restore_terminal();
            return Err(err);
        }
    };

    let result = run_loop(&mut terminal, &mut model);
    restore_terminal();
    result
}

fn enter_terminal() -> Result<Terminal<CrosstermBackend<io::Stdout>>> {
    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen)?;
    Ok(Terminal::new(CrosstermBackend::new(stdout))?)
}

/// Each step runs even if an earlier one failed, so a partial setup is always undone.
fn restore_terminal() {
    let _ = disable_raw_mode();
    let _ = execute!(io::stdout(), LeaveAlternateScreen, crossterm::cursor::Show);
}

/// The machine's time zone. UTC when it can't be read or isn't a known IANA name.
fn system_tz() -> chrono_tz::Tz {
    match iana_time_zone::get_timezone() {
        Ok(name) => name.parse().unwrap_or_else(|_| {
            debug_log(&format!(
                "system time zone '{name}' is not an IANA name; using UTC"
            ));
            chrono_tz::Tz::UTC
        }),
        Err(err) => {
            debug_log(&format!(
                "could not read the system time zone ({err}); using UTC"
            ));
            chrono_tz::Tz::UTC
        }
    }
}

/// Puts the terminal back before the default hook prints, so the message is readable.
fn install_panic_hook() {
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        restore_terminal();
        default_hook(info);
    }));
}

fn run_loop<B: ratatui::backend::Backend + Write>(
    terminal: &mut Terminal<B>,
    model: &mut Model,
) -> Result<()>
where
    B::Error: Send + Sync + 'static,
{
    loop {
        run_terminal_requests(terminal, model)?;
        model.now = chrono::Utc::now();
        model
            .ui
            .toasts
            .retain(|toast| toast.shown_at.elapsed() < TOAST_LIFETIME);

        terminal.draw(|f| ui::render(f, model))?;

        if event::poll(POLL_INTERVAL)?
            && let Event::Key(key) = event::read()?
        {
            debug_log(&format!("key: {key:?}"));
            if handle_key(model, key) == KeyOutcome::Quit {
                return Ok(());
            }
        }
    }
}

/// Carries out the terminal work handlers queued since the last frame
fn run_terminal_requests<B: ratatui::backend::Backend + Write>(
    terminal: &mut Terminal<B>,
    model: &mut Model,
) -> Result<()>
where
    B::Error: Send + Sync + 'static,
{
    for request in std::mem::take(&mut model.ui.terminal_requests) {
        match request {
            TerminalRequest::Copy(text) => {
                let backend = terminal.backend_mut();
                backend.write_all(logic::clipboard::osc52_sequence(&text).as_bytes())?;
                Write::flush(backend)?;
            }
            TerminalRequest::RunInTerminal { program, args } => {
                disable_raw_mode()?;
                execute!(
                    terminal.backend_mut(),
                    LeaveAlternateScreen,
                    crossterm::cursor::Show
                )?;
                let result = Command::new(&program).args(&args).status();
                // Restored whatever the program did, including failing to start
                execute!(terminal.backend_mut(), EnterAlternateScreen)?;
                enable_raw_mode()?;
                terminal.clear()?;
                debug_log(&format!("RunInTerminal: {program} {args:?} -> {result:?}"));
                handle_run_result(model, &program, result);
            }
            TerminalRequest::OpenInBackground { program, args } => {
                let result = Command::new(&program)
                    .args(&args)
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .spawn();
                if let Err(err) = result {
                    handle_spawn_error(model, &program, &err);
                }
            }
        }
    }
    Ok(())
}
