use std::io::{self, Write};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::Result;
use crossterm::{
    event::{self, DisableBracketedPaste, EnableBracketedPaste, Event},
    execute,
    terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
};
use ratatui::{Terminal, backend::CrosstermBackend};

use tokio::sync::mpsc;

use crate::airflow;
use crate::cache::{Cache, SaveQueue};
use crate::config::Config;
use crate::debug_log;
use crate::handlers::{
    cache::save,
    keyboard::{KeyOutcome, handle_key},
    login,
    responses::apply,
    search,
    terminal::{
        copy_with_command, handle_run_result, handle_spawn_error, login_failed_prompt,
        tail_failed_prompt, tail_needs_pause,
    },
};
use crate::logic;
use crate::logic::tags::LocalTags;
use crate::model::{Dialog, InstanceStatus, Model, Screen, TerminalRequest, WorkerCommand};
use crate::services::instance::{Response, ResponseBody, WorkerHandle, spawn_instance_worker};
use crate::ui;

const POLL_INTERVAL: Duration = Duration::from_millis(100);
/// The wait between frames while the splash is on the screen, for about 30 frames a second.
const SPLASH_FRAME: Duration = Duration::from_millis(33);

/// Where answers arrive, and a sender for the app's own work to answer on.
type Responses<'a> = (
    &'a mpsc::UnboundedSender<Response>,
    &'a mut mpsc::UnboundedReceiver<Response>,
);

pub fn run(
    config: Config,
    cache_dir: PathBuf,
    vim: bool,
    local_tags: Result<LocalTags>,
    tags_path: PathBuf,
) -> Result<()> {
    let mut model = Model::from_config(&config, system_tz());
    model.cache_dir = cache_dir.clone();
    crate::files::remove_stale(&cache_dir, "value-", ".txt");
    model.ui.vim_mode |= vim;
    crate::handlers::tags::apply_loaded(&mut model, tags_path, local_tags);
    let cache = crate::handlers::cache::open_and_load(&mut model, &cache_dir);
    let today = jiff::ZonedDateTime::now().date();
    crate::handlers::splash::start(&mut model, config.show_splash, cache.as_ref(), today);

    let runtime = tokio::runtime::Runtime::new()?;
    let _in_runtime = runtime.enter();
    let (responses_tx, mut responses) = mpsc::unbounded_channel();
    model.start();
    let workers = spawn_workers(&config, &mut model, &responses_tx);
    dispatch(&mut model, &workers, &responses_tx);

    install_panic_hook();
    guard_signals();
    let terminated = watch_sigterm();
    let mut terminal = match enter_terminal() {
        Ok(terminal) => terminal,
        Err(err) => {
            restore_terminal();
            return Err(err);
        }
    };

    let result = run_loop(
        &mut terminal,
        &mut model,
        (&responses_tx, &mut responses),
        &workers,
        cache.as_ref(),
        &terminated,
    );
    restore_terminal();
    runtime.shutdown_background();
    result
}

/// Keeps Ctrl-C and Ctrl-\ from killing us while a program owns the terminal. Raw mode
/// is off then, so the terminal sends those signals to the whole foreground group.
/// The SIGINT handler only sets `CTRL_C`. They are not `SIG_IGN` on purpose: an ignored
/// signal stays ignored in programs we start, a caught one goes back to the default there.
fn guard_signals() {
    // SAFETY: an atomic store is async-signal-safe.
    let ctrl_c = unsafe {
        signal_hook::low_level::register(signal_hook::consts::SIGINT, || {
            CTRL_C.store(true, Ordering::SeqCst);
        })
    };
    // SAFETY: the handler is empty, so it is async-signal-safe.
    let quit = unsafe { signal_hook::low_level::register(signal_hook::consts::SIGQUIT, || {}) };
    for (signal, result) in [("SIGINT", ctrl_c), ("SIGQUIT", quit)] {
        if let Err(err) = result {
            debug_log(&format!("could not guard signal {signal}: {err}"));
        }
    }
}

/// Set by Ctrl-C while a program owns the terminal. `spawn_tail` clears it before
/// the command starts and reads it when the command ends.
static CTRL_C: AtomicBool = AtomicBool::new(false);

/// Set when the app gets SIGTERM. The main loop then quits as it does for `q`,
/// so the terminal is restored and the cache saved.
fn watch_sigterm() -> Arc<AtomicBool> {
    let flag = Arc::new(AtomicBool::new(false));
    if let Err(err) = signal_hook::flag::register(signal_hook::consts::SIGTERM, flag.clone()) {
        debug_log(&format!("could not watch SIGTERM: {err}"));
    }
    flag
}

/// Runs a program with the terminal and waits for it.
fn run_child(program: &str, args: &[String]) -> io::Result<std::process::ExitStatus> {
    Command::new(program).args(args).status()
}

/// The edited file's text once the editor has exited cleanly, or why there is
/// none. The file is deleted either way.
fn read_back(
    path: &std::path::Path,
    program: &str,
    result: io::Result<std::process::ExitStatus>,
) -> Result<String, String> {
    let text = match result {
        Err(err) => Err(format!("Couldn't start {program}: {err}.")),
        Ok(status) if !status.success() => {
            Err(format!("{program} exited with an error. Nothing changed."))
        }
        Ok(_) => std::fs::read_to_string(path)
            .map_err(|err| format!("Couldn't read the edited file: {err}.")),
    };
    if let Err(err) = std::fs::remove_file(path) {
        debug_log(&format!("could not remove {}: {err}", path.display()));
    }
    text
}

/// One slot per instance. An instance whose client can't be built has no
/// worker and shows the failure in the startup panel.
fn spawn_workers(
    config: &Config,
    model: &mut Model,
    responses: &mpsc::UnboundedSender<Response>,
) -> Vec<Option<WorkerHandle>> {
    let refresh = Duration::from_secs(config.refresh_seconds);
    config
        .instances
        .iter()
        .enumerate()
        .map(|(index, cfg)| match airflow::build_clients(cfg) {
            Ok(clients) => Some(spawn_instance_worker(
                index,
                cfg.clone(),
                clients.read,
                clients.write,
                responses.clone(),
                refresh,
            )),
            Err(err) => {
                debug_log(&format!("could not set up instance {}: {err:#}", cfg.name));
                model.instances[index].status = InstanceStatus::Failed(
                    "Couldn't set up this instance. Check its config, or run with --debug".into(),
                );
                None
            }
        })
        .collect()
}

/// Sends the model's requests to the workers, and starts the app's own slow
/// work on the blocking pool: highlighting the code view's lines and writing
/// copies for an LLM. Their answers come back on `responses`.
fn dispatch(
    model: &mut Model,
    workers: &[Option<WorkerHandle>],
    responses: &mpsc::UnboundedSender<Response>,
) {
    if let Some(lines) = model.code.to_highlight.take() {
        let (tx, instance) = (responses.clone(), model.selected);
        tokio::task::spawn_blocking(move || {
            let highlights = logic::highlight::python(&lines);
            let body = ResponseBody::Highlighted { lines, highlights };
            let _ = tx.send(Response { instance, body });
        });
    }
    for job in std::mem::take(&mut model.to_copy) {
        let (tx, instance) = (responses.clone(), job.instance);
        tokio::task::spawn_blocking(move || {
            let (text, name) = crate::handlers::llm::write_text(job);
            let body = ResponseBody::LlmText { text, name };
            let _ = tx.send(Response { instance, body });
        });
    }
    for command in std::mem::take(&mut model.outbox) {
        match command {
            WorkerCommand::Send { instance, request } => {
                if let Some(Some(worker)) = workers.get(instance) {
                    worker.send(request);
                }
            }
            WorkerCommand::SendFresh { instance, request } => {
                if let Some(Some(worker)) = workers.get(instance) {
                    worker.send_fresh(request);
                }
            }
            WorkerCommand::Background { instance, request } => {
                if let Some(Some(worker)) = workers.get(instance) {
                    worker.send_background(request);
                }
            }
            WorkerCommand::SetActive { instance, active } => {
                if let Some(Some(worker)) = workers.get(instance) {
                    worker.set_active(active);
                }
            }
        }
    }
}

/// Room for a full repaint of a wide terminal, so it goes out in one or two writes.
const WRITE_BUFFER: usize = 64 * 1024;

/// Bracketed paste makes pasted text one `Event::Paste`, not a run of key presses.
fn enter_terminal() -> Result<Terminal<CrosstermBackend<io::BufWriter<io::Stdout>>>> {
    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen, EnableBracketedPaste)?;
    let writer = io::BufWriter::with_capacity(WRITE_BUFFER, stdout);
    Ok(Terminal::new(CrosstermBackend::new(writer))?)
}

/// Each step runs even if an earlier one failed, so a partial setup is always undone.
fn restore_terminal() {
    let _ = disable_raw_mode();
    let _ = execute!(io::stdout(), DisableBracketedPaste);
    let _ = execute!(io::stdout(), LeaveAlternateScreen, crossterm::cursor::Show);
}

/// The machine's time zone. UTC when it can't be read or isn't a known IANA name.
fn system_tz() -> crate::logic::zone::Tz {
    match iana_time_zone::get_timezone() {
        Ok(name) => name.parse().unwrap_or_else(|_| {
            debug_log(&format!(
                "system time zone '{name}' is not an IANA name; using UTC"
            ));
            crate::logic::zone::Tz::UTC
        }),
        Err(err) => {
            debug_log(&format!(
                "could not read the system time zone ({err}); using UTC"
            ));
            crate::logic::zone::Tz::UTC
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
    responses: Responses,
    workers: &[Option<WorkerHandle>],
    cache: Option<&Cache>,
    terminated: &AtomicBool,
) -> Result<()>
where
    B::Error: Send + Sync + 'static,
{
    let mut saves = SaveQueue::new();
    let result = run_loop_inner(
        terminal, model, responses, workers, cache, &mut saves, terminated,
    );
    if let Some(cache) = cache {
        for index in saves.take_all() {
            save(cache, model, index);
        }
    }
    result
}

fn run_loop_inner<B: ratatui::backend::Backend + Write>(
    terminal: &mut Terminal<B>,
    model: &mut Model,
    (sender, responses): Responses,
    workers: &[Option<WorkerHandle>],
    cache: Option<&Cache>,
    saves: &mut SaveQueue,
    terminated: &AtomicBool,
) -> Result<()>
where
    B::Error: Send + Sync + 'static,
{
    loop {
        if terminated.load(Ordering::Relaxed) {
            return Ok(());
        }
        run_terminal_requests(terminal, model)?;
        model.now = jiff::Timestamp::now();
        model.tick();
        if let Ok(size) = terminal.size() {
            model.set_box_width(size.width.saturating_sub(2));
            // The width screens get inside their box
            model.ui.width = match model.nav.base() {
                Screen::DagDetails { .. } => crate::ui::dag_details::grid_width(size.width),
                _ => size.width.saturating_sub(2),
            };
        }
        while let Ok(response) = responses.try_recv() {
            let index = response.instance;
            let fills_cache = matches!(
                response.body,
                ResponseBody::DagList { .. } | ResponseBody::RecentRuns(_)
            );
            if let Some(cache) = cache {
                crate::handlers::cache::save_day_counts(cache, model, index, &response.body);
            }
            apply(model, response);
            // Runs that arrive before any live list would re-save the old snapshot
            if fills_cache && model.instances.get(index).is_some_and(|i| !i.stale) {
                saves.mark(index);
            }
        }
        if let Some(cache) = cache {
            for index in saves.due(Instant::now()) {
                save(cache, model, index);
            }
        }
        dispatch(model, workers, sender);
        model
            .ui
            .toasts
            .retain(|toast| toast.shown_at.elapsed() < toast.lifetime());

        let started = Instant::now();
        let mut drawing = Duration::ZERO;
        terminal.draw(|f| {
            ui::render(f, model);
            drawing = started.elapsed();
        })?;
        if let Some(note) = frame_note(drawing, started.elapsed()) {
            debug_log(&note);
        }

        let wait = if model.ui.splash.is_some() {
            SPLASH_FRAME
        } else {
            POLL_INTERVAL
        };
        if event::poll(wait)? {
            let first = event::read()?;
            if !matches!(first, Event::Key(_) | Event::Paste(_)) {
                continue;
            }
            let waiting = || -> Result<Option<Event>> {
                Ok(if event::poll(Duration::ZERO)? {
                    Some(event::read()?)
                } else {
                    None
                })
            };
            let after = |m: &mut Model| dispatch(m, workers, sender);
            if handle_keys(model, first, waiting, after)? == KeyOutcome::Quit {
                return Ok(());
            }
        }
    }
}

/// A frame this long or longer is noted in the debug log.
const SLOW_FRAME: Duration = Duration::from_millis(16);

/// The debug-log note for a frame that took `total`, of which `drawing` went
/// into building it and the rest into writing it to the terminal.
fn frame_note(drawing: Duration, total: Duration) -> Option<String> {
    (total >= SLOW_FRAME).then(|| {
        format!(
            "slow frame: {} ms drawing, {} ms writing",
            drawing.as_millis(),
            total.saturating_sub(drawing).as_millis()
        )
    })
}

/// The most events read between two frames, so a flood of input still lets a
/// frame through.
const MAX_EVENTS_PER_FRAME: usize = 64;

/// The debug log line for a key. Keys typed into a variable or connection
/// dialog can be a value, an extra or a password, so the log never sees them.
fn key_log_text(model: &Model, key: &crossterm::event::KeyEvent) -> String {
    match model.ui.dialog {
        Some(
            Dialog::VariableEdit(_)
            | Dialog::VariableDelete(_)
            | Dialog::ConnectionEdit(_)
            | Dialog::ConnectionDelete(_),
        ) => "key: (hidden)".into(),
        _ => format!("key: {key:?}"),
    }
}

/// Handles `first`, then the keys and pastes already waiting, with one frame
/// for the lot. It stops at a quit, a terminal request, or a change of screen,
/// which the next frame has to see first. A key that opens a write dialog also
/// stops it and drops every event still waiting, so no key typed ahead can
/// confirm a dialog that is not on screen yet. `next` gives the next waiting
/// event, and `after` runs after each key or paste.
fn handle_keys(
    model: &mut Model,
    first: Event,
    mut next: impl FnMut() -> Result<Option<Event>>,
    mut after: impl FnMut(&mut Model),
) -> Result<KeyOutcome> {
    let screen = std::mem::discriminant(model.nav.base());
    let mut event = first;
    let mut seen = 0;
    loop {
        seen += 1;
        match event {
            Event::Key(key) => {
                debug_log(&key_log_text(model, &key));
                let splash = model.ui.splash.is_some();
                let before = confirm_step(model);
                if handle_key(model, key) == KeyOutcome::Quit {
                    return Ok(KeyOutcome::Quit);
                }
                after(model);
                // Keys typed ahead of the splash's end would act on a screen nobody saw.
                if splash && model.ui.splash.is_none() {
                    while next()?.is_some() {}
                    return Ok(KeyOutcome::Continue);
                }
                let now = confirm_step(model);
                if now.is_some() && now != before {
                    while next()?.is_some() {}
                    return Ok(KeyOutcome::Continue);
                }
                if !model.ui.terminal_requests.is_empty()
                    || std::mem::discriminant(model.nav.base()) != screen
                {
                    return Ok(KeyOutcome::Continue);
                }
            }
            Event::Paste(text) => {
                if !crate::handlers::trigger::paste(model, &text)
                    && !crate::handlers::variable_edit::paste(model, &text)
                    && !crate::handlers::connection_edit::paste(model, &text)
                {
                    search::paste(model, &text);
                }
                after(model);
            }
            _ => {}
        }
        if seen >= MAX_EVENTS_PER_FRAME {
            return Ok(KeyOutcome::Continue);
        }
        event = match next()? {
            Some(event) => event,
            None => return Ok(KeyOutcome::Continue),
        };
    }
}

/// Which step of a write is on screen and waiting for a key that can send it,
/// or `None`. A key that brings up a new step ends the batch, so no key typed
/// ahead can confirm a step that has not been drawn yet.
fn confirm_step(model: &Model) -> Option<u8> {
    use crate::model::ui::{EditStage, TriggerStage};
    match &model.ui.dialog {
        Some(Dialog::Pause(d)) if !d.sending => Some(1),
        Some(Dialog::Clear(d)) if !d.sending => Some(4),
        Some(Dialog::Mark(d)) if !d.sending => Some(11 + d.choice as u8),
        Some(Dialog::VariableDelete(d)) if !d.sending => Some(7),
        Some(Dialog::ConnectionDelete(d)) if d.opened.is_some() && !d.sending => Some(10),
        Some(Dialog::Trigger(f)) => match f.stage {
            TriggerStage::Editing => Some(2),
            TriggerStage::Summary => Some(3),
            TriggerStage::Sending => None,
        },
        Some(Dialog::VariableEdit(d)) => match d.stage {
            EditStage::Editing => Some(5),
            EditStage::Review => Some(6),
            EditStage::Sending => None,
        },
        Some(Dialog::ConnectionEdit(d)) => match d.stage {
            EditStage::Editing => Some(8),
            EditStage::Review => Some(9),
            EditStage::Sending => None,
        },
        _ => None,
    }
}

/// Leaves the alternate screen and raw mode, runs `f`, and restores both
/// whatever `f` did, including failing to start a program.
fn with_terminal_handed_over<B: ratatui::backend::Backend + Write, T>(
    terminal: &mut Terminal<B>,
    f: impl FnOnce() -> T,
) -> Result<T>
where
    B::Error: Send + Sync + 'static,
{
    disable_raw_mode()?;
    execute!(
        terminal.backend_mut(),
        DisableBracketedPaste,
        LeaveAlternateScreen,
        crossterm::cursor::Show
    )?;
    let out = f();
    execute!(
        terminal.backend_mut(),
        EnterAlternateScreen,
        EnableBracketedPaste
    )?;
    enable_raw_mode()?;
    // Keys typed while the program ran, such as a second Enter at a prompt,
    // would otherwise reach the app as commands. A stray `q` quits. Keys typed
    // before raw mode came back don't wake `event::poll` on macOS, so only the
    // flush drops them. The loop drops events crossterm had already read.
    let _ = rustix::termios::tcflush(io::stdin(), rustix::termios::QueueSelector::IFlush);
    while event::poll(Duration::ZERO)? {
        let _ = event::read()?;
    }
    // `Terminal::clear` asks the terminal where the cursor is and fails when
    // nothing answers. Swapping twice empties both buffers, so the next frame
    // draws everything.
    terminal
        .backend_mut()
        .clear_region(ratatui::backend::ClearType::All)?;
    terminal.swap_buffers();
    terminal.swap_buffers();
    Ok(out)
}

/// Runs an instance's filled `tail_command` with the terminal and `env`. Ctrl-C
/// ends it normally; any other failure waits for Enter, as a login does.
fn run_tail(command: &str, env: &[(String, String)]) -> io::Result<std::process::ExitStatus> {
    let (status, ctrl_c) = spawn_tail(command, env)?;
    if tail_needs_pause(status, ctrl_c) {
        wait_for_enter(&tail_failed_prompt(status));
    }
    Ok(status)
}

/// Runs the command and says whether Ctrl-C came while it ran.
fn spawn_tail(
    command: &str,
    env: &[(String, String)],
) -> io::Result<(std::process::ExitStatus, bool)> {
    CTRL_C.store(false, Ordering::SeqCst);
    let status = Command::new("sh")
        .arg("-c")
        .arg(command)
        .envs(env.iter().map(|(k, v)| (k, v)))
        .status()?;
    Ok((status, CTRL_C.swap(false, Ordering::SeqCst)))
}

/// Runs a login command with the terminal. On failure it waits for Enter, so
/// the command's output stays readable. EOF on stdin also continues.
fn run_login(command: &str) -> io::Result<std::process::ExitStatus> {
    let status = Command::new("sh").arg("-c").arg(command).status()?;
    if !status.success() {
        wait_for_enter(&login_failed_prompt(status));
    }
    Ok(status)
}

fn wait_for_enter(prompt: &str) {
    println!();
    print!("{prompt}");
    let _ = io::stdout().flush();
    let mut line = String::new();
    let _ = io::stdin().read_line(&mut line);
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
            TerminalRequest::Copy(text) => match model.clipboard_command.clone() {
                Some(command) => {
                    if let Err(err) = copy_with_command(&command, &text) {
                        let program = command.split_whitespace().next().unwrap_or("the command");
                        handle_spawn_error(model, program, &err);
                    }
                }
                None => {
                    let backend = terminal.backend_mut();
                    backend.write_all(logic::clipboard::osc52_sequence(&text).as_bytes())?;
                    Write::flush(backend)?;
                }
            },
            TerminalRequest::RunInTerminal { program, args } => {
                let result = with_terminal_handed_over(terminal, || run_child(&program, &args))?;
                debug_log(&format!("RunInTerminal: {program} {args:?} -> {result:?}"));
                handle_run_result(model, &program, result);
            }
            TerminalRequest::RemoveFile(path) => {
                if let Err(err) = std::fs::remove_file(&path) {
                    debug_log(&format!("could not remove {}: {err}", path.display()));
                }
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
            TerminalRequest::Login { name, command } => {
                let result = with_terminal_handed_over(terminal, || run_login(&command))?;
                debug_log(&format!("Login {name} -> {result:?}"));
                login::finished(model, &name, result);
            }
            TerminalRequest::Tail { command, env } => {
                let result = with_terminal_handed_over(terminal, || run_tail(&command, &env))?;
                debug_log(&format!("Tail {command} -> {result:?}"));
                crate::handlers::log::tail_finished(model, result);
            }
            TerminalRequest::EditFile {
                path,
                program,
                args,
            } => {
                let result = with_terminal_handed_over(terminal, || run_child(&program, &args))?;
                debug_log(&format!("EditFile: {program} {args:?} -> {result:?}"));
                let text = read_back(&path, &program, result);
                crate::handlers::edited(model, text);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_edited_file_is_read_back_and_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("conf.json");
        std::fs::write(&path, "{}").unwrap();
        let status = Command::new("sh")
            .args(["-c", "printf '{\"a\": 1}' > \"$1\"", "sh"])
            .arg(&path)
            .status();
        assert_eq!(read_back(&path, "sh", status).unwrap(), r#"{"a": 1}"#);
        assert!(!path.exists());
    }

    #[test]
    fn an_editor_that_fails_or_cannot_start_leaves_the_conf_alone() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("conf.json");
        std::fs::write(&path, "{}").unwrap();
        let status = Command::new("sh").args(["-c", "exit 1"]).status();
        assert_eq!(
            read_back(&path, "vim", status).unwrap_err(),
            "vim exited with an error. Nothing changed."
        );
        assert!(!path.exists());
        std::fs::write(&path, "{}").unwrap();
        let missing = Command::new("/no/such/editor").status();
        let err = read_back(&path, "/no/such/editor", missing).unwrap_err();
        assert!(err.starts_with("Couldn't start /no/such/editor"), "{err}");
        assert!(!path.exists());
    }
    #[test]
    fn an_unreadable_edited_file_says_so() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("gone.txt");
        let status = Command::new("sh").args(["-c", "exit 0"]).status();
        let err = read_back(&path, "sh", status).unwrap_err();
        assert!(err.starts_with("Couldn't read the edited file: "), "{err}");
    }

    #[test]
    fn keys_in_a_variable_dialog_are_not_logged() {
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a:1\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, crate::logic::zone::Tz::UTC);
        let key = |c| KeyEvent::new(KeyCode::Char(c), KeyModifiers::NONE);
        assert_eq!(key_log_text(&m, &key('s')), format!("key: {:?}", key('s')));
        m.ui.dialog = Some(Dialog::VariableEdit(crate::model::ui::VariableDialog {
            instance: 0,
            instance_name: "a".into(),
            production: false,
            key: crate::logic::text_box::TextBox::one_line(""),
            value: crate::logic::text_box::TextBox::multi_line(""),
            description: crate::logic::text_box::TextBox::one_line(""),
            focus: crate::model::ui::VariableField::Key,
            loading: false,
            opened: None,
            revealed: false,
            editor_warned: false,
            stage: crate::model::ui::EditStage::Editing,
            error: None,
            scroll: 0,
        }));
        let logged: Vec<String> = "secret"
            .chars()
            .map(|c| key_log_text(&m, &key(c)))
            .collect();
        assert_eq!(logged, vec!["key: (hidden)"; 6]);
        assert!(!logged.iter().any(|l| l.contains("Char('s')")));
    }

    #[test]
    fn keys_in_a_connection_dialog_are_not_logged() {
        use crate::logic::text_box::TextBox;
        use crate::model::ui::{ConnectionDelete, ConnectionDialog, ConnectionField, EditStage};
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a:1\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut m = Model::from_config(&config, crate::logic::zone::Tz::UTC);
        let key = |c| KeyEvent::new(KeyCode::Char(c), KeyModifiers::NONE);
        assert_eq!(key_log_text(&m, &key('s')), format!("key: {:?}", key('s')));
        let one = || TextBox::one_line("");
        m.ui.dialog = Some(Dialog::ConnectionEdit(ConnectionDialog {
            instance: 0,
            instance_name: "a".into(),
            production: false,
            opened: None,
            loading: false,
            id: one(),
            conn_type: one(),
            host: one(),
            schema: one(),
            login: one(),
            password: one(),
            port: one(),
            description: one(),
            extra: TextBox::multi_line(""),
            types: Vec::new(),
            picker: None,
            picker_rows: std::cell::Cell::new(0),
            focus: ConnectionField::Password,
            revealed: false,
            editor_warned: false,
            stage: EditStage::Editing,
            error: None,
            scroll: 0,
        }));
        let logged: Vec<String> = "s3cret"
            .chars()
            .map(|c| key_log_text(&m, &key(c)))
            .collect();
        assert_eq!(logged, vec!["key: (hidden)"; 6]);
        m.ui.dialog = Some(Dialog::ConnectionDelete(ConnectionDelete {
            instance: 0,
            instance_name: "a".into(),
            production: false,
            id: "c".into(),
            opened: None,
            sending: false,
        }));
        assert_eq!(key_log_text(&m, &key('y')), "key: (hidden)");
    }

    use std::os::unix::process::ExitStatusExt;

    mod key_batch {
        use super::*;
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        use std::collections::VecDeque;

        fn key(code: KeyCode) -> KeyEvent {
            KeyEvent::new(code, KeyModifiers::NONE)
        }

        fn listed() -> Model {
            let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a:1\n    username: u\n    password: p\n";
            let config = Config::from_yaml(yaml, &|_| None).unwrap();
            let mut m = Model::from_config(&config, crate::logic::zone::Tz::UTC);
            let dags = (0..6)
                .map(|i| {
                    serde_json::from_value(serde_json::json!({
                        "dag_id": format!("d{i}"), "is_paused": false,
                        "fileloc": "/x.py", "file_token": "t",
                    }))
                    .unwrap()
                })
                .collect();
            apply(
                &mut m,
                Response {
                    instance: 0,
                    body: ResponseBody::DagList {
                        dags,
                        import_errors: vec![],
                    },
                },
            );
            m
        }

        /// The outcome, and how many times `after` ran.
        fn run(m: &mut Model, first: KeyEvent, rest: &mut VecDeque<Event>) -> (KeyOutcome, usize) {
            run_event(m, Event::Key(first), rest)
        }

        fn run_event(
            m: &mut Model,
            first: Event,
            rest: &mut VecDeque<Event>,
        ) -> (KeyOutcome, usize) {
            let mut after = 0;
            let out = handle_keys(m, first, || Ok(rest.pop_front()), |_| after += 1).unwrap();
            (out, after)
        }

        #[test]
        fn keys_already_waiting_are_handled_in_one_go() {
            let mut one_by_one = listed();
            for _ in 0..3 {
                handle_key(&mut one_by_one, key(KeyCode::Down));
            }
            let mut m = listed();
            let mut rest = VecDeque::from([
                Event::Resize(80, 24),
                Event::Key(key(KeyCode::Down)),
                Event::Key(key(KeyCode::Down)),
            ]);
            assert_eq!(
                run(&mut m, key(KeyCode::Down), &mut rest),
                (KeyOutcome::Continue, 3)
            );
            assert!(rest.is_empty());
            assert_eq!(m.selected_dag_id(), one_by_one.selected_dag_id());
        }

        #[test]
        fn keys_typed_behind_the_key_that_ends_the_splash_are_dropped() {
            let mut m = listed();
            m.ui.splash = Some(m.now);
            let mut rest = VecDeque::from([
                Event::Key(key(KeyCode::Char('q'))),
                Event::Key(key(KeyCode::Char('/'))),
            ]);
            let (out, _) = run(&mut m, key(KeyCode::Char('x')), &mut rest);
            assert_eq!(out, KeyOutcome::Continue);
            assert!(rest.is_empty());
            assert_eq!(m.ui.splash, None);
            assert!(!m.ui.dag_search.typing);
        }

        #[test]
        fn a_key_that_changes_the_screen_leaves_the_rest_for_the_next_frame() {
            let mut m = listed();
            let mut rest = VecDeque::from([Event::Key(key(KeyCode::Down))]);
            run(&mut m, key(KeyCode::Char('2')), &mut rest);
            assert!(matches!(m.nav.base(), Screen::Today { .. }));
            assert_eq!(rest.len(), 1);
        }

        #[test]
        fn a_flood_of_other_events_still_lets_a_frame_through() {
            let mut m = listed();
            let mut rest: VecDeque<Event> = (0..200).map(|_| Event::Resize(80, 24)).collect();
            rest.push_back(Event::Key(key(KeyCode::Down)));
            assert_eq!(
                run(&mut m, key(KeyCode::Down), &mut rest),
                (KeyOutcome::Continue, 1)
            );
            assert_eq!(rest.len(), 201 - (MAX_EVENTS_PER_FRAME - 1));
        }

        #[test]
        fn a_slow_frame_is_noted_with_its_drawing_and_writing_time() {
            let ms = Duration::from_millis;
            assert_eq!(frame_note(ms(10), ms(15)), None);
            assert_eq!(
                frame_note(ms(20), ms(23)),
                Some("slow frame: 20 ms drawing, 3 ms writing".to_string())
            );
        }

        #[test]
        fn quit_stops_at_once() {
            let mut m = listed();
            let mut rest = VecDeque::from([Event::Key(key(KeyCode::Down))]);
            assert_eq!(
                run(&mut m, key(KeyCode::Char('q')), &mut rest),
                (KeyOutcome::Quit, 0)
            );
            assert_eq!(rest.len(), 1);
        }

        /// `listed` with instance `a` connected, on production or not, and the outbox empty.
        fn connected(production: bool) -> Model {
            let mut m = listed();
            m.instances[0].status = InstanceStatus::Ok {
                dag_count: 6,
                version: "2.10.5".into(),
            };
            m.instances[0].production = production;
            m.outbox.clear();
            m
        }

        fn writes(m: &Model) -> usize {
            m.outbox
                .iter()
                .filter(|c| {
                    matches!(
                        c,
                        WorkerCommand::Send {
                            request: crate::services::instance::Request::SetPaused { .. },
                            ..
                        }
                    )
                })
                .count()
        }

        #[test]
        fn enter_then_y_typed_ahead_on_production_never_sends() {
            let mut m = connected(true);
            let dag_id = m.selected_dag_id().unwrap();
            m.instances[0]
                .details
                .entry(dag_id.clone())
                .or_default()
                .details = Some(
                serde_json::from_value(serde_json::json!({
                    "dag_id": dag_id, "is_paused": false, "fileloc": "/a.py",
                    "file_token": "t", "params": {},
                }))
                .unwrap(),
            );
            run(&mut m, key(KeyCode::Char('t')), &mut VecDeque::new());
            let mut rest = VecDeque::from([Event::Key(key(KeyCode::Char('y')))]);
            run(&mut m, key(KeyCode::Enter), &mut rest);
            match &m.ui.dialog {
                Some(crate::model::Dialog::Trigger(f)) => assert_eq!(
                    f.stage,
                    crate::model::ui::TriggerStage::Summary,
                    "the summary waits to be seen"
                ),
                other => panic!("no trigger form: {other:?}"),
            }
            assert!(!m.instances[0].write_in_flight);
            assert!(rest.is_empty(), "the y typed ahead is dropped");
        }

        #[test]
        fn t_then_enter_typed_ahead_never_sends() {
            let mut m = connected(false);
            let mut rest = VecDeque::from([
                Event::Key(key(KeyCode::Enter)),
                Event::Key(key(KeyCode::Char('y'))),
            ]);
            run(&mut m, key(KeyCode::Char('t')), &mut rest);
            assert!(matches!(
                m.ui.dialog,
                Some(crate::model::Dialog::Trigger(_))
            ));
            assert!(!m.instances[0].write_in_flight);
            assert!(rest.is_empty(), "the waiting events are dropped");
            let triggers = m
                .outbox
                .iter()
                .filter(|c| {
                    matches!(
                        c,
                        WorkerCommand::Send {
                            request: crate::services::instance::Request::Trigger { .. },
                            ..
                        }
                    )
                })
                .count();
            assert_eq!(triggers, 0);
        }

        #[test]
        fn keys_typed_ahead_of_a_write_dialog_are_dropped_until_it_is_drawn() {
            for production in [true, false] {
                for confirm in [KeyCode::Char('y'), KeyCode::Enter] {
                    let mut m = connected(production);
                    let mut rest = VecDeque::from([
                        Event::Key(key(confirm)),
                        Event::Resize(80, 24),
                        Event::Key(key(KeyCode::Down)),
                    ]);
                    run(&mut m, key(KeyCode::Char('p')), &mut rest);
                    let case = format!("production {production}, {confirm:?}");
                    match &m.ui.dialog {
                        Some(crate::model::Dialog::Pause(d)) => assert!(!d.sending, "{case}"),
                        other => panic!("{case}: no pause dialog: {other:?}"),
                    }
                    assert!(!m.instances[0].write_in_flight, "{case}");
                    assert_eq!(writes(&m), 0, "{case}");
                    assert!(rest.is_empty(), "{case}: the waiting events are dropped");
                }
            }
        }

        #[test]
        fn a_paste_goes_into_an_open_search_box_without_its_line_breaks() {
            let mut m = connected(false);
            let mut rest = VecDeque::from([
                Event::Paste("d\r\n2\n".into()),
                Event::Key(key(KeyCode::Char('x'))),
            ]);
            run(&mut m, key(KeyCode::Char('/')), &mut rest);
            assert_eq!(m.ui.dag_search.text, "d2x");
            assert!(m.ui.dag_search.typing, "the box is still open");
        }

        #[test]
        fn a_paste_with_no_search_box_open_does_nothing() {
            let mut m = connected(true);
            let before = m.selected_dag_id();
            let (out, _) = run_event(&mut m, Event::Paste("py\n".into()), &mut VecDeque::new());
            assert_eq!(out, KeyOutcome::Continue);
            assert_eq!(m.ui.dialog, None);
            assert!(m.outbox.is_empty());
            assert!(m.ui.toasts.is_empty());
            assert!(!m.ui.dag_search.typing);
            assert_eq!(m.selected_dag_id(), before);

            let mut rest = VecDeque::from([Event::Key(key(KeyCode::Down))]);
            run_event(&mut m, Event::Paste("py\n".into()), &mut rest);
            assert!(rest.is_empty(), "keys after it still count");
            assert_ne!(m.selected_dag_id(), before);
            assert_eq!(writes(&m), 0);
        }

        #[test]
        fn a_paste_never_reaches_an_open_write_dialog() {
            for production in [true, false] {
                let mut m = connected(production);
                handle_key(&mut m, key(KeyCode::Char('p')));
                run_event(&mut m, Event::Paste("y\n".into()), &mut VecDeque::new());
                match &m.ui.dialog {
                    Some(crate::model::Dialog::Pause(d)) => assert!(!d.sending),
                    other => panic!("production {production}: {other:?}"),
                }
                assert_eq!(writes(&m), 0);
            }
        }

        /// `connected`, with DAG `d0` open on its view, one run, one task, and
        /// the cursor on the run row.
        fn on_a_run(production: bool) -> Model {
            use crate::services::instance::Response;
            let mut m = connected(production);
            m.ui.width = 120;
            m.open_details("d0".into());
            let body = |b| Response {
                instance: 0,
                body: b,
            };
            apply(
                &mut m,
                body(ResponseBody::Runs {
                    dag_id: "d0".into(),
                    runs: vec![
                        serde_json::from_value(serde_json::json!({
                            "dag_id": "d0", "dag_run_id": "r1", "run_type": "manual", "state": "failed",
                        }))
                        .unwrap(),
                    ], made_last: Vec::new(),
                }),
            );
            if let crate::model::Screen::DagDetails { cursor, .. } = m.nav.base_mut() {
                *cursor = crate::model::nav::GridCursor::Run(0);
            }
            m.outbox.clear();
            m
        }

        fn real_clears(m: &Model) -> usize {
            m.outbox
                .iter()
                .filter(|c| {
                    matches!(
                        c,
                        WorkerCommand::Send {
                            request: crate::services::instance::Request::Clear {
                                dry_run: false,
                                ..
                            },
                            ..
                        }
                    )
                })
                .count()
        }

        #[test]
        fn keys_typed_ahead_of_the_clear_dialog_are_dropped() {
            for production in [true, false] {
                let mut m = on_a_run(production);
                let mut rest = VecDeque::from([
                    Event::Key(key(KeyCode::Char('y'))),
                    Event::Key(key(KeyCode::Enter)),
                ]);
                run(&mut m, key(KeyCode::Char('x')), &mut rest);
                assert!(
                    matches!(&m.ui.dialog, Some(crate::model::Dialog::Clear(d)) if !d.sending),
                    "production {production}: {:?}",
                    m.ui.dialog
                );
                assert!(rest.is_empty(), "the waiting events are dropped");
                assert_eq!(real_clears(&m), 0);
            }
        }

        #[test]
        fn a_paste_never_confirms_a_clear() {
            for production in [true, false] {
                let mut m = on_a_run(production);
                handle_key(&mut m, key(KeyCode::Char('x')));
                run_event(&mut m, Event::Paste("y\n".into()), &mut VecDeque::new());
                assert!(
                    matches!(&m.ui.dialog, Some(crate::model::Dialog::Clear(d)) if !d.sending),
                    "production {production}: {:?}",
                    m.ui.dialog
                );
                assert_eq!(real_clears(&m), 0);
            }
        }

        /// `on_a_run`, with the run's task instances loaded so `m` opens.
        fn on_a_loaded_run(production: bool) -> Model {
            on_a_run_whose_task_is(production, "failed")
        }

        fn on_a_run_whose_task_is(production: bool, task_state: &str) -> Model {
            let mut m = on_a_run(production);
            apply(
                &mut m,
                Response {
                    instance: 0,
                    body: ResponseBody::GridTis {
                        dag_id: "d0".into(),
                        tis: vec![
                            serde_json::from_value(serde_json::json!({
                                "dag_id": "d0", "dag_run_id": "r1", "task_id": "t",
                                "map_index": -1, "state": task_state, "try_number": 1,
                            }))
                            .unwrap(),
                        ],
                    },
                },
            );
            let state = m.instances[0].details.get_mut("d0").unwrap();
            state.order = vec!["t".to_string()];
            state.tasks = vec![
                serde_json::from_value(serde_json::json!({
                    "task_id": "t", "downstream_task_ids": [],
                }))
                .unwrap(),
            ];
            m.outbox.clear();
            m
        }

        fn real_marks(m: &Model) -> usize {
            m.outbox
                .iter()
                .filter(|c| {
                    matches!(
                        c,
                        WorkerCommand::Send {
                            request: crate::services::instance::Request::MarkTask { .. }
                                | crate::services::instance::Request::MarkRun { .. },
                            ..
                        }
                    )
                })
                .count()
        }

        #[test]
        fn keys_typed_ahead_of_the_mark_dialog_are_dropped() {
            for production in [true, false] {
                let mut m = on_a_loaded_run(production);
                let mut rest = VecDeque::from([
                    Event::Key(key(KeyCode::Char('y'))),
                    Event::Key(key(KeyCode::Enter)),
                ]);
                run(&mut m, key(KeyCode::Char('m')), &mut rest);
                assert!(
                    matches!(&m.ui.dialog, Some(crate::model::Dialog::Mark(d)) if !d.sending),
                    "production {production}: {:?}",
                    m.ui.dialog
                );
                assert!(rest.is_empty(), "the waiting events are dropped");
                assert_eq!(real_marks(&m), 0);
            }
        }

        #[test]
        fn a_choice_key_typed_ahead_never_confirms_the_rows_it_brings_up() {
            for production in [true, false] {
                let mut m = on_a_run_whose_task_is(production, "queued");
                handle_key(&mut m, key(KeyCode::Char('m')));
                let Some(crate::model::Dialog::Mark(d)) = &m.ui.dialog else {
                    panic!("{:?}", m.ui.dialog)
                };
                assert_eq!(d.choice, 0);
                let mut rest = VecDeque::from([Event::Key(key(KeyCode::Char('y')))]);
                run(&mut m, key(KeyCode::Char('2')), &mut rest);
                assert!(
                    matches!(&m.ui.dialog, Some(crate::model::Dialog::Mark(d)) if d.choice == 1 && !d.sending),
                    "production {production}: {:?}",
                    m.ui.dialog
                );
                assert!(rest.is_empty(), "the y typed ahead is dropped");
                assert_eq!(real_marks(&m), 0, "production {production}");
            }
        }

        #[test]
        fn a_paste_never_confirms_a_mark() {
            for production in [true, false] {
                let mut m = on_a_loaded_run(production);
                handle_key(&mut m, key(KeyCode::Char('m')));
                run_event(&mut m, Event::Paste("y\n".into()), &mut VecDeque::new());
                assert!(
                    matches!(&m.ui.dialog, Some(crate::model::Dialog::Mark(d)) if !d.sending),
                    "production {production}: {:?}",
                    m.ui.dialog
                );
                assert_eq!(real_marks(&m), 0);
            }
        }

        #[test]
        fn the_variable_dialog_confirms_in_steps_five_and_six() {
            let mut m = connected(false);
            m.open_tab(crate::model::Tab::Variables);
            crate::handlers::variable_edit::open_add(&mut m);
            assert_eq!(confirm_step(&m), Some(5));
            for c in "write_new".chars() {
                handle_key(&mut m, key(KeyCode::Char(c)));
            }
            handle_key(&mut m, key(KeyCode::Tab));
            handle_key(&mut m, key(KeyCode::Char('v')));
            handle_key(
                &mut m,
                KeyEvent::new(KeyCode::Char('s'), KeyModifiers::CONTROL),
            );
            assert_eq!(confirm_step(&m), Some(6));
            handle_key(&mut m, key(KeyCode::Char('y')));
            assert!(m.instances[0].write_in_flight);
            assert_eq!(confirm_step(&m), None);
        }

        fn write_a() -> crate::airflow::types::Variable {
            crate::airflow::types::Variable {
                key: "write_a".into(),
                value: Some("1".into()),
                description: None,
            }
        }

        /// `connected` on the Variables tab, with `write_a` listed and the outbox empty.
        fn on_variables(production: bool) -> Model {
            let mut m = connected(production);
            m.open_tab(crate::model::Tab::Variables);
            apply(
                &mut m,
                Response {
                    instance: 0,
                    body: ResponseBody::Variables(vec![write_a()]),
                },
            );
            m.outbox.clear();
            m
        }

        fn variable_writes(m: &Model) -> usize {
            m.outbox
                .iter()
                .filter(|c| matches!(c, WorkerCommand::Send { request, .. } if request.is_write()))
                .count()
        }

        #[test]
        fn typed_ahead_y_cannot_confirm() {
            let y = || Event::Key(key(KeyCode::Char('y')));
            let ctrl_s = KeyEvent::new(KeyCode::Char('s'), KeyModifiers::CONTROL);
            let mut m = on_variables(true);
            let mut rest = VecDeque::from([Event::Key(ctrl_s), y()]);
            run(&mut m, key(KeyCode::Char('e')), &mut rest);
            assert!(
                rest.is_empty(),
                "the keys typed ahead of the form are dropped"
            );
            apply(
                &mut m,
                Response {
                    instance: 0,
                    body: ResponseBody::Variable(write_a()),
                },
            );
            handle_key(&mut m, key(KeyCode::Char('2')));
            let mut rest = VecDeque::from([y()]);
            run(&mut m, ctrl_s, &mut rest);
            match &m.ui.dialog {
                Some(Dialog::VariableEdit(d)) => assert_eq!(
                    d.stage,
                    crate::model::ui::EditStage::Review,
                    "the review waits to be seen"
                ),
                other => panic!("no variable dialog: {other:?}"),
            }
            assert!(rest.is_empty(), "the y typed ahead is dropped");
            assert_eq!(variable_writes(&m), 0);
            assert!(!m.instances[0].write_in_flight);
            handle_key(&mut m, key(KeyCode::Char('y')));
            assert_eq!(variable_writes(&m), 1, "a y once the review is drawn saves");

            for production in [true, false] {
                let mut m = on_variables(production);
                let mut rest = VecDeque::from([y(), Event::Key(key(KeyCode::Enter))]);
                run(&mut m, key(KeyCode::Char('d')), &mut rest);
                assert!(
                    matches!(&m.ui.dialog, Some(Dialog::VariableDelete(d)) if !d.sending),
                    "production {production}: {:?}",
                    m.ui.dialog
                );
                assert!(rest.is_empty(), "production {production}");
                assert_eq!(variable_writes(&m), 0, "production {production}");
            }
        }

        fn write_c() -> crate::airflow::types::Connection {
            crate::airflow::types::Connection {
                connection_id: "write_c".into(),
                conn_type: "http".into(),
                host: Some("h".into()),
                schema: None,
                login: None,
                port: None,
                description: None,
                extra: None,
            }
        }

        /// `connected` on the Connections tab, with `write_c` listed and the outbox empty.
        fn on_connections(production: bool) -> Model {
            let mut m = connected(production);
            m.open_tab(crate::model::Tab::Connections);
            apply(
                &mut m,
                Response {
                    instance: 0,
                    body: ResponseBody::Connections(vec![write_c()]),
                },
            );
            m.outbox.clear();
            m
        }

        fn connection_read(m: &mut Model) {
            apply(
                m,
                Response {
                    instance: 0,
                    body: ResponseBody::Connection(Box::new(write_c())),
                },
            );
        }

        #[test]
        fn typed_ahead_y_cannot_confirm_a_connection() {
            let y = || Event::Key(key(KeyCode::Char('y')));
            let ctrl_s = KeyEvent::new(KeyCode::Char('s'), KeyModifiers::CONTROL);
            let mut m = on_connections(true);
            let mut rest = VecDeque::from([Event::Key(ctrl_s), y()]);
            run(&mut m, key(KeyCode::Char('e')), &mut rest);
            assert!(
                rest.is_empty(),
                "the keys typed ahead of the form are dropped"
            );
            connection_read(&mut m);
            handle_key(&mut m, key(KeyCode::Tab));
            handle_key(&mut m, key(KeyCode::Char('2')));
            let mut rest = VecDeque::from([y()]);
            run(&mut m, ctrl_s, &mut rest);
            match &m.ui.dialog {
                Some(Dialog::ConnectionEdit(d)) => assert_eq!(
                    d.stage,
                    crate::model::ui::EditStage::Review,
                    "the review waits to be seen"
                ),
                other => panic!("no connection dialog: {other:?}"),
            }
            assert!(rest.is_empty(), "the y typed ahead is dropped");
            assert_eq!(variable_writes(&m), 0);
            assert!(!m.instances[0].write_in_flight);
            handle_key(&mut m, key(KeyCode::Char('y')));
            assert_eq!(variable_writes(&m), 1, "a y once the review is drawn saves");

            for production in [true, false] {
                let mut m = on_connections(production);
                let mut rest = VecDeque::from([y(), Event::Key(key(KeyCode::Enter))]);
                run(&mut m, key(KeyCode::Char('d')), &mut rest);
                assert!(
                    matches!(&m.ui.dialog, Some(Dialog::ConnectionDelete(d)) if d.opened.is_none()),
                    "production {production}: {:?}",
                    m.ui.dialog
                );
                assert_eq!(confirm_step(&m), None, "nothing to confirm while loading");
                assert_eq!(variable_writes(&m), 0, "production {production}");
                connection_read(&mut m);
                assert_eq!(confirm_step(&m), Some(10), "production {production}");
                assert_eq!(variable_writes(&m), 0, "production {production}");
                handle_key(&mut m, key(KeyCode::Char('y')));
                assert_eq!(variable_writes(&m), 1, "production {production}");
                assert_eq!(confirm_step(&m), None, "production {production}");
            }
        }

        #[test]
        fn a_long_burst_still_lets_a_frame_through() {
            let mut m = listed();
            let mut rest: VecDeque<Event> =
                (0..200).map(|_| Event::Key(key(KeyCode::Down))).collect();
            run(&mut m, key(KeyCode::Down), &mut rest);
            assert_eq!(rest.len(), 200 - (MAX_EVENTS_PER_FRAME - 1));
        }
    }

    #[tokio::test]
    async fn dispatch_highlights_off_the_ui_thread_and_answers() {
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a:1\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut model = Model::from_config(&config, crate::logic::zone::Tz::UTC);
        let lines = vec!["def f(): pass".to_string()];
        model.code.to_highlight = Some(lines.clone());
        let (tx, mut rx) = mpsc::unbounded_channel();
        dispatch(&mut model, &[], &tx);
        assert!(model.code.to_highlight.is_none());
        let ResponseBody::Highlighted {
            lines: got,
            highlights,
        } = rx.recv().await.unwrap().body
        else {
            panic!("no Highlighted")
        };
        assert_eq!(got, lines);
        assert_eq!(highlights, logic::highlight::python(&lines));
    }

    #[tokio::test]
    async fn dispatch_writes_llm_copies_off_the_ui_thread_and_answers() {
        let yaml = "instances:\n  - name: a\n    kind: airflow\n    url: http://a:1\n    username: u\n    password: p\n";
        let config = Config::from_yaml(yaml, &|_| None).unwrap();
        let mut model = Model::from_config(&config, crate::logic::zone::Tz::UTC);
        let bundle = crate::model::llm::LlmBundle {
            dag_id: "d".into(),
            version: Ok("2.10.1".into()),
            details: serde_json::from_value(serde_json::json!({
                "dag_id": "d", "is_paused": false, "fileloc": "/d.py", "file_token": "t",
            }))
            .unwrap(),
            tasks: Ok(vec![]),
            runs: Ok(vec![]),
            tis: Ok(vec![]),
            failures: vec![],
            history_errors: Default::default(),
            waiting: vec![],
            warnings: Ok(vec![]),
            events: Ok(vec![]),
            variables: Ok(vec![]),
            connections: Ok(vec![]),
            source: Ok("x = 1\n".into()),
        };
        crate::handlers::llm::on_bundle(&mut model, 0, bundle);
        let (tx, mut rx) = mpsc::unbounded_channel();
        dispatch(&mut model, &[], &tx);
        assert!(model.to_copy.is_empty());
        let answer = tokio::time::timeout(Duration::from_secs(5), rx.recv()).await;
        let Ok(Some(Response {
            body: ResponseBody::LlmText { text, name },
            ..
        })) = answer
        else {
            panic!("no LlmText: {answer:?}")
        };
        assert_eq!(name, "d");
        assert!(text.starts_with("# d · a · Airflow 2.10.1\n"), "{text}");
        assert!(model.ui.terminal_requests.is_empty());
    }

    /// Tests share one `CTRL_C`. A test that sets or clears it holds this lock, or it can
    /// clear another test's Ctrl-C.
    static CTRL_C_TESTS: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn sigint_while_a_child_runs_does_not_kill_us_or_the_child_default() {
        let _lock = CTRL_C_TESTS.lock().unwrap_or_else(|e| e.into_inner());
        guard_signals();
        let raiser = std::thread::spawn(|| {
            std::thread::sleep(Duration::from_millis(100));
            signal_hook::low_level::raise(signal_hook::consts::SIGINT).unwrap();
        });
        let status = run_child("sleep", &["0.4".to_string()]).unwrap();
        raiser.join().unwrap();
        assert!(status.success(), "{status:?}");
    }

    #[test]
    fn ctrl_c_during_the_tail_is_noticed() {
        let _lock = CTRL_C_TESTS.lock().unwrap_or_else(|e| e.into_inner());
        guard_signals();
        let (status, ctrl_c) = spawn_tail("kill -INT $PPID; sleep 0.2; exit 255", &[]).unwrap();
        assert_eq!(status.code(), Some(255));
        assert!(ctrl_c);
    }

    #[test]
    fn run_tail_passes_the_environment() {
        let _lock = CTRL_C_TESTS.lock().unwrap_or_else(|e| e.into_inner());
        let env = [("AWS_PROFILE".to_string(), "work".to_string())];
        let status = run_tail("test \"$AWS_PROFILE\" = work", &env).unwrap();
        assert!(status.success(), "{status:?}");
    }

    #[test]
    fn the_child_keeps_the_default_sigint_action() {
        guard_signals();
        let status = run_child(
            "sh",
            &["-c".to_string(), "kill -INT $$; sleep 1".to_string()],
        )
        .unwrap();
        assert_eq!(status.signal(), Some(signal_hook::consts::SIGINT));
    }
}
