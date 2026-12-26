//! Drives a real binary in a pseudo-terminal and exposes what a user would see.

use std::io::{Read, Write};
use std::num::NonZeroU16;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use portable_pty::{Child, CommandBuilder, PtySize, native_pty_system};

const ESC_GAP: Duration = Duration::from_millis(100);
const POLL: Duration = Duration::from_millis(50);
/// How long the DAG list's first runs can take on the demo Airflow. They need one
/// request per DAG, and the tests of a file share its four web workers.
pub const DEMO_RUNS_WAIT: Duration = Duration::from_secs(180);

/// How long to wait for the rest of a half-drawn frame before reading it anyway.
const FRAME_WAIT: Duration = Duration::from_secs(1);
/// The code that hides the cursor. ratatui sends it last in every frame, because
/// the app never shows the cursor.
const FRAME_END: &[u8] = b"\x1b[?25l";

/// What the app has written so far.
struct Seen {
    parser: vt100::Parser,
    /// The last bytes written, as many as `FRAME_END` has.
    tail: Vec<u8>,
}

impl Seen {
    fn process(&mut self, bytes: &[u8]) {
        self.parser.process(bytes);
        self.tail.extend_from_slice(bytes);
        let extra = self.tail.len().saturating_sub(FRAME_END.len());
        self.tail.drain(..extra);
    }

    /// Plain printed text has no frames, so it is never half drawn.
    fn half_drawn(&self) -> bool {
        self.parser.screen().alternate_screen() && self.tail != FRAME_END
    }
}

pub struct Tui {
    child: Box<dyn Child + Send + Sync>,
    writer: Box<dyn Write + Send>,
    seen: Arc<Mutex<Seen>>,
    reader: Option<JoinHandle<()>>,
    // Dropping the master closes the pty and ends the reader thread.
    _master: Box<dyn portable_pty::MasterPty + Send>,
}

impl Tui {
    pub fn spawn(
        bin: &Path,
        args: &[&str],
        cols: u16,
        rows: u16,
        env: &[(&str, &str)],
    ) -> Result<Tui> {
        let pair = native_pty_system()
            .openpty(PtySize {
                rows,
                cols,
                pixel_width: 0,
                pixel_height: 0,
            })
            .context("open pty")?;
        let mut cmd = CommandBuilder::new(bin);
        cmd.args(args);
        cmd.cwd(std::env::current_dir().context("current dir")?);
        cmd.env("TERM", "xterm-256color");
        for (key, value) in env {
            cmd.env(key, value);
        }
        let child = pair
            .slave
            .spawn_command(cmd)
            .with_context(|| format!("spawn {}", bin.display()))?;
        drop(pair.slave);

        let mut reader = pair.master.try_clone_reader().context("clone reader")?;
        let writer = pair.master.take_writer().context("take writer")?;
        let parser = vt100::Parser::new(
            NonZeroU16::new(rows).context("rows must be non-zero")?,
            NonZeroU16::new(cols).context("cols must be non-zero")?,
            0,
        );
        let seen = Arc::new(Mutex::new(Seen {
            parser,
            tail: Vec::new(),
        }));
        let sink = Arc::clone(&seen);
        let reader = std::thread::spawn(move || {
            let mut buf = [0u8; 4096];
            loop {
                match reader.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => sink.lock().unwrap().process(&buf[..n]),
                }
            }
        });
        Ok(Tui {
            child,
            writer,
            seen,
            reader: Some(reader),
            _master: pair.master,
        })
    }

    /// The screen once its last frame is complete. A frame can arrive in several
    /// reads, and a screen read between them mixes two frames.
    fn whole_frame(&self) -> MutexGuard<'_, Seen> {
        let deadline = Instant::now() + FRAME_WAIT;
        loop {
            let seen = self.seen.lock().unwrap();
            if !seen.half_drawn() || Instant::now() >= deadline {
                return seen;
            }
            drop(seen);
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Sends space-separated tokens. Named keys and `C-x` / `A-1` chords are
    /// translated; any other token is typed literally.
    pub fn send(&mut self, keys: &str) -> Result<()> {
        for token in keys.split_whitespace() {
            let bytes = key_bytes(token);
            self.writer.write_all(&bytes)?;
            if token == "Esc" {
                // Bytes after a bare Esc that arrive in the same read parse as Alt+key.
                self.writer.flush()?;
                std::thread::sleep(ESC_GAP);
            }
        }
        self.writer.flush()?;
        Ok(())
    }

    /// Sends `text` as one bracketed paste, whitespace and line breaks included.
    pub fn paste(&mut self, text: &str) -> Result<()> {
        self.writer
            .write_all(format!("\x1b[200~{text}\x1b[201~").as_bytes())?;
        self.writer.flush()?;
        Ok(())
    }

    pub fn wait_for(&mut self, needle: &str, timeout: Duration) -> Result<()> {
        self.wait_until(timeout, |screen| screen.contains(needle))
            .map_err(|screen| anyhow!("timed out waiting for {needle:?}. Screen:\n{screen}"))
    }

    /// Like `wait_for`, but also finds `needle` when the terminal wrapped it at the
    /// right edge. Plain printed text wraps where the row ends, and how far a line
    /// gets depends on things like the temp dir's path length.
    pub fn wait_for_wrapped(&mut self, needle: &str, timeout: Duration) -> Result<()> {
        let deadline = Instant::now() + timeout;
        loop {
            let text = self.whole_frame().parser.screen().contents();
            if text.contains(needle) {
                return Ok(());
            }
            if Instant::now() >= deadline {
                bail!("timed out waiting for {needle:?}. Screen:\n{text}");
            }
            std::thread::sleep(POLL);
        }
    }

    /// Waits until the DAG list has its runs: some row's last-10 strip shows a
    /// `■`, or two `✗` in a row. A broken file's single `✗` shows before them.
    /// The runs come in one batch, and they set the list's order.
    pub fn wait_for_runs(&mut self, timeout: Duration) -> Result<()> {
        self.wait_until(timeout, |screen| {
            screen.lines().any(|l| l.contains('■') || l.contains("✗✗"))
        })
        .map_err(|screen| anyhow!("timed out waiting for runs. Screen:\n{screen}"))
    }

    /// Moves the DAG list's cursor onto `dag_id`, a whole word on screen. Each
    /// step heads for the row it is on now, so a refresh that reorders the list
    /// cannot carry it past.
    pub fn select_dag(&mut self, dag_id: &str, timeout: Duration) -> Result<()> {
        let deadline = Instant::now() + timeout;
        loop {
            let step = {
                let seen = self.whole_frame();
                let screen = seen.parser.screen();
                let (_, cols) = screen.size();
                let rows: Vec<String> = screen.rows(0, cols.get()).collect();
                let found = rows.iter().enumerate().find_map(|(r, text)| {
                    word_at(text, dag_id).map(|i| (r as u16, text[..i].chars().count() as u16))
                });
                match found {
                    Some((row, col)) => {
                        let inverse = |r: u16| screen.cell(r, col).is_some_and(|c| c.inverse());
                        if inverse(row) {
                            return Ok(());
                        }
                        let cursor = (0..rows.len() as u16).find(|&r| inverse(r));
                        Some(if cursor.is_some_and(|c| c > row) {
                            "Up"
                        } else {
                            "Down"
                        })
                    }
                    None => Some("Down"),
                }
            };
            if Instant::now() >= deadline {
                bail!("could not select {dag_id:?}. Screen:\n{}", self.screen());
            }
            if let Some(key) = step {
                self.send(key)?;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// Waits until the DAG view's `run` row has runs in it, or the `·` of a
    /// DAG whose runs arrived empty.
    pub fn wait_for_grid_runs(&mut self, timeout: Duration) -> Result<()> {
        self.wait_until(timeout, |screen| screen.lines().any(has_runs_in_run_row))
            .map_err(|screen| anyhow!("timed out waiting for the grid's runs. Screen:\n{screen}"))
    }

    /// Waits until `done` holds for the screen text.
    pub fn wait_until_text(
        &mut self,
        timeout: Duration,
        done: impl Fn(&str) -> bool,
    ) -> Result<()> {
        self.wait_until(timeout, done)
            .map_err(|screen| anyhow!("timed out waiting for the screen. Screen:\n{screen}"))
    }

    pub fn wait_gone(&mut self, needle: &str, timeout: Duration) -> Result<()> {
        self.wait_until(timeout, |screen| !screen.contains(needle))
            .map_err(|screen| anyhow!("timed out waiting for {needle:?} to go. Screen:\n{screen}"))
    }

    fn wait_until(
        &self,
        timeout: Duration,
        done: impl Fn(&str) -> bool,
    ) -> std::result::Result<(), String> {
        let deadline = Instant::now() + timeout;
        loop {
            let screen = self.screen();
            if done(&screen) {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(screen);
            }
            std::thread::sleep(POLL);
        }
    }

    /// Screen rows with trailing spaces removed, joined with newlines.
    pub fn screen(&self) -> String {
        let seen = self.whole_frame();
        let screen = seen.parser.screen();
        let (_, cols) = screen.size();
        screen
            .rows(0, cols.get())
            .map(|row| row.trim_end().to_string())
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// Foreground colour of the first cell of the first match of `needle`.
    pub fn fg_at(&self, needle: &str) -> Option<vt100::Color> {
        let seen = self.whole_frame();
        let screen = seen.parser.screen();
        let (_, cols) = screen.size();
        for (row, text) in screen.rows(0, cols.get()).enumerate() {
            if let Some(byte_idx) = text.find(needle) {
                let col = text[..byte_idx].chars().count() as u16;
                return screen.cell(row as u16, col).map(|cell| cell.fgcolor());
            }
        }
        None
    }

    /// Waits until `done` holds for the background colour of the cell at `row`, `col`.
    pub fn wait_until_bg(
        &mut self,
        row: u16,
        col: u16,
        timeout: Duration,
        done: impl Fn(Option<vt100::Color>) -> bool,
    ) -> Result<()> {
        let deadline = Instant::now() + timeout;
        loop {
            let bg = {
                let seen = self.whole_frame();
                seen.parser
                    .screen()
                    .cell(row, col)
                    .map(|cell| cell.bgcolor())
            };
            if done(bg) {
                return Ok(());
            }
            if Instant::now() >= deadline {
                bail!(
                    "timed out waiting for the background at {row},{col} (now {bg:?}). Screen:\n{}",
                    self.screen()
                );
            }
            std::thread::sleep(POLL);
        }
    }

    /// Background colour of the first cell of the first match of `needle`.
    pub fn bg_at(&self, needle: &str) -> Option<vt100::Color> {
        let seen = self.whole_frame();
        let screen = seen.parser.screen();
        let (_, cols) = screen.size();
        for (row, text) in screen.rows(0, cols.get()).enumerate() {
            if let Some(byte_idx) = text.find(needle) {
                let col = text[..byte_idx].chars().count() as u16;
                return screen.cell(row as u16, col).map(|cell| cell.bgcolor());
            }
        }
        None
    }

    /// Whether the first cell of the first match of `needle` is drawn dim (faint).
    pub fn dim_at(&self, needle: &str) -> Option<bool> {
        let seen = self.whole_frame();
        let screen = seen.parser.screen();
        let (_, cols) = screen.size();
        for (row, text) in screen.rows(0, cols.get()).enumerate() {
            if let Some(byte_idx) = text.find(needle) {
                let col = text[..byte_idx].chars().count() as u16;
                return screen.cell(row as u16, col).map(|cell| cell.dim());
            }
        }
        None
    }

    /// Whether the first cell of the first match of `needle` is drawn reversed.
    pub fn inverse_at(&self, needle: &str) -> Option<bool> {
        let seen = self.whole_frame();
        let screen = seen.parser.screen();
        let (_, cols) = screen.size();
        for (row, text) in screen.rows(0, cols.get()).enumerate() {
            if let Some(byte_idx) = text.find(needle) {
                let col = text[..byte_idx].chars().count() as u16;
                return screen.cell(row as u16, col).map(|cell| cell.inverse());
            }
        }
        None
    }

    pub fn pid(&self) -> Option<u32> {
        self.child.process_id()
    }

    /// Whether the app is still drawing on the alternate screen.
    pub fn alternate_screen(&self) -> bool {
        self.whole_frame().parser.screen().alternate_screen()
    }

    /// Whether the app has bracketed paste on.
    pub fn bracketed_paste(&self) -> bool {
        self.whole_frame().parser.screen().bracketed_paste()
    }

    pub fn wait_exit(&mut self, timeout: Duration) -> Result<i32> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(status) = self.child.try_wait()? {
                return Ok(status.exit_code() as i32);
            }
            if Instant::now() >= deadline {
                bail!(
                    "process still running after {timeout:?}. Screen:\n{}",
                    self.screen()
                );
            }
            std::thread::sleep(POLL);
        }
    }
}

impl Drop for Tui {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        // Joining here would block: the reader only ends after `_master` drops.
        self.reader.take();
    }
}

fn key_bytes(token: &str) -> Vec<u8> {
    match token {
        "Enter" => b"\r".to_vec(),
        "Esc" => b"\x1b".to_vec(),
        "Tab" => b"\t".to_vec(),
        "BackTab" => b"\x1b[Z".to_vec(),
        "Up" => b"\x1b[A".to_vec(),
        "Down" => b"\x1b[B".to_vec(),
        "Right" => b"\x1b[C".to_vec(),
        "Left" => b"\x1b[D".to_vec(),
        "PgUp" => b"\x1b[5~".to_vec(),
        "PgDn" => b"\x1b[6~".to_vec(),
        "Home" => b"\x1b[H".to_vec(),
        "End" => b"\x1b[F".to_vec(),
        "Space" => b" ".to_vec(),
        "Backspace" => b"\x7f".to_vec(),
        _ => {
            let bytes = token.as_bytes();
            if let Some(letter) = token.strip_prefix("C-")
                && letter.len() == 1
                && letter.as_bytes()[0].is_ascii_alphabetic()
            {
                return vec![letter.as_bytes()[0].to_ascii_lowercase() & 0x1f];
            }
            if let Some(digit) = token.strip_prefix("A-")
                && digit.len() == 1
            {
                return [b"\x1b", digit.as_bytes()].concat();
            }
            bytes.to_vec()
        }
    }
}

/// A DAG view line that is the `run` row with at least one run drawn. A
/// panel to the right starts at the next `│` and doesn't count.
fn has_runs_in_run_row(line: &str) -> bool {
    line.strip_prefix("│ run ")
        .and_then(|rest| rest.split('│').next())
        .is_some_and(|cells| !cells.trim().is_empty())
}

/// The byte index of `word` in `text` where it stands alone: no letter, digit
/// or `_` right before or after it.
fn word_at(text: &str, word: &str) -> Option<usize> {
    let part = |c: char| c.is_alphanumeric() || c == '_';
    text.match_indices(word).map(|(i, _)| i).find(|&i| {
        !text[..i].chars().next_back().is_some_and(part)
            && !text[i + word.len()..].chars().next().is_some_and(part)
    })
}

#[cfg(test)]
mod tests {
    use super::{Tui, has_runs_in_run_row, word_at};
    use std::path::Path;
    use std::time::Duration;

    /// Draws `top` and `end` with a pause between them, as a slow machine would, then
    /// the cursor code that ends a frame.
    const SLOW_FRAME: &str = "printf '\\033[?1049h\\033[2J\\033[?25l'; sleep 0.3; \
        printf '\\033[1;1Htop'; sleep 0.1; printf '\\033[2;1Hend\\033[?25l'; sleep 5";

    #[test]
    fn a_half_drawn_frame_is_never_read() {
        let tui = Tui::spawn(Path::new("/bin/sh"), &["-c", SLOW_FRAME], 17, 6, &[]).unwrap();
        while !tui.alternate_screen() {
            std::thread::sleep(Duration::from_millis(1));
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while std::time::Instant::now() < deadline {
            let screen = tui.screen();
            if screen.contains("top") {
                assert!(screen.contains("end"), "{screen}");
                return;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        panic!("the frame never came:\n{}", tui.screen());
    }

    #[test]
    fn a_frame_that_never_ends_is_still_read() {
        let script = "printf '\\033[?1049h\\033[2J\\033[1;1Htop'; sleep 5";
        let mut tui = Tui::spawn(Path::new("/bin/sh"), &["-c", script], 17, 6, &[]).unwrap();
        tui.wait_for("top", Duration::from_secs(4)).unwrap();
    }

    #[test]
    fn wait_for_wrapped_finds_text_the_terminal_split_at_the_right_edge() {
        // 17 columns: "th|ere" splits mid-word, and the space before "after" lands on column 17.
        let script = "printf '123456789012345there\\n12345678901234567 after\\n'; sleep 5";
        let mut tui = Tui::spawn(Path::new("/bin/sh"), &["-c", script], 17, 6, &[]).unwrap();
        tui.wait_for_wrapped("5there", Duration::from_secs(5))
            .unwrap();
        tui.wait_for_wrapped("7 after", Duration::from_secs(5))
            .unwrap();
        assert!(!tui.screen().contains("5there"), "{}", tui.screen());
        assert!(
            tui.wait_for_wrapped("5there 1", Duration::from_millis(200))
                .is_err(),
            "rows the program ended itself stay apart"
        );
    }

    #[test]
    fn the_run_row_counts_only_with_runs_in_the_grid() {
        assert!(has_runs_in_run_row("│ run                  ■     ✗     │"));
        assert!(has_runs_in_run_row(
            "│ run                  ■     ✗     ││ Runs shown      15 │"
        ));
        assert!(!has_runs_in_run_row("│ run                              │"));
        assert!(!has_runs_in_run_row(
            "│ run                              ││ Runs shown      15 │"
        ));
        assert!(!has_runs_in_run_row("│ run_rows             ■     ✗     │"));
        assert!(!has_runs_in_run_row("│ load_rows            ■     ✗     │"));
    }

    #[test]
    fn word_at_finds_a_name_only_where_it_stands_alone() {
        assert_eq!(
            word_at("  write_clear_wide  write_clear  ", "write_clear"),
            Some(20)
        );
        assert_eq!(word_at("✗ write_clear", "write_clear"), Some(4));
        assert_eq!(word_at("write_clear_wide", "write_clear"), None);
        assert_eq!(word_at("my_write_clear", "write_clear"), None);
    }
}
