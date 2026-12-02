use std::io::{self, Write};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::Result;
use crossterm::{
    event::{self, Event},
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
    terminal::{
        copy_with_command, handle_run_result, handle_spawn_error, login_failed_prompt,
        tail_failed_prompt, tail_needs_pause,
    },
};
use crate::logic;
use crate::logic::tags::LocalTags;
use crate::model::{InstanceStatus, Model, Screen, TerminalRequest, WorkerCommand};
use crate::services::instance::{Response, ResponseBody, WorkerHandle, spawn_instance_worker};
use crate::ui;

const POLL_INTERVAL: Duration = Duration::from_millis(100);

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
    model.ui.vim_mode |= vim;
    crate::handlers::tags::apply_loaded(&mut model, tags_path, local_tags);
    let cache = crate::handlers::cache::open_and_load(&mut model, &cache_dir);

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

fn enter_terminal() -> Result<Terminal<CrosstermBackend<io::BufWriter<io::Stdout>>>> {
    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen)?;
    let writer = io::BufWriter::with_capacity(WRITE_BUFFER, stdout);
    Ok(Terminal::new(CrosstermBackend::new(writer))?)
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
        model.now = chrono::Utc::now();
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

        if event::poll(POLL_INTERVAL)?
            && let Event::Key(key) = event::read()?
        {
            let waiting = || -> Result<Option<Event>> {
                Ok(if event::poll(Duration::ZERO)? {
                    Some(event::read()?)
                } else {
                    None
                })
            };
            let after = |m: &mut Model| dispatch(m, workers, sender);
            if handle_keys(model, key, waiting, after)? == KeyOutcome::Quit {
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

/// Handles `first`, then the keys already waiting, with one frame for the lot.
/// It stops at a quit, a terminal request, or a change of screen, which the
/// next frame has to see first. `next` gives the next waiting event, and
/// `after` runs after each key.
fn handle_keys(
    model: &mut Model,
    first: crossterm::event::KeyEvent,
    mut next: impl FnMut() -> Result<Option<Event>>,
    mut after: impl FnMut(&mut Model),
) -> Result<KeyOutcome> {
    let screen = std::mem::discriminant(model.nav.base());
    let mut key = first;
    let mut seen = 0;
    loop {
        debug_log(&format!("key: {key:?}"));
        if handle_key(model, key) == KeyOutcome::Quit {
            return Ok(KeyOutcome::Quit);
        }
        after(model);
        seen += 1;
        if seen >= MAX_EVENTS_PER_FRAME
            || !model.ui.terminal_requests.is_empty()
            || std::mem::discriminant(model.nav.base()) != screen
        {
            return Ok(KeyOutcome::Continue);
        }
        key = loop {
            match next()? {
                Some(Event::Key(key)) => break key,
                Some(_) => {
                    seen += 1;
                    if seen >= MAX_EVENTS_PER_FRAME {
                        return Ok(KeyOutcome::Continue);
                    }
                }
                None => return Ok(KeyOutcome::Continue),
            }
        };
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
        LeaveAlternateScreen,
        crossterm::cursor::Show
    )?;
    let out = f();
    execute!(terminal.backend_mut(), EnterAlternateScreen)?;
    enable_raw_mode()?;
    // Keys typed while the program ran, such as a second Enter at a prompt,
    // would otherwise reach the app as commands. A stray `q` quits.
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
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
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
            let mut m = Model::from_config(&config, chrono_tz::Tz::UTC);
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
        let mut model = Model::from_config(&config, chrono_tz::Tz::UTC);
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
        let mut model = Model::from_config(&config, chrono_tz::Tz::UTC);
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

    #[test]
    fn sigint_while_a_child_runs_does_not_kill_us_or_the_child_default() {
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
        guard_signals();
        let (status, ctrl_c) = spawn_tail("kill -INT $PPID; sleep 0.2; exit 255", &[]).unwrap();
        assert_eq!(status.code(), Some(255));
        assert!(ctrl_c);
    }

    #[test]
    fn run_tail_passes_the_environment() {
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
