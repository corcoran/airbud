//! Runs the app in a pseudo-terminal, sends keys and prints the screen as text.
//!
//! cargo run --features e2e --example screen -- [--bin PATH] [--size 120x30]
//!   [--keys "i ?"] [--wait TEXT] [--settle-ms 500] -- <app args...>

use std::path::PathBuf;
use std::time::Duration;

use airflow_tui::dev::pty::Tui;
use anyhow::{Context, Result, bail};

fn main() {
    match run() {
        Ok(code) => std::process::exit(code),
        Err(err) => {
            eprintln!("{err:#}");
            std::process::exit(2);
        }
    }
}

fn run() -> Result<i32> {
    let mut bin = PathBuf::from("target/debug/airflow-tui");
    let (mut cols, mut rows) = (120u16, 30u16);
    let mut keys = String::new();
    let mut wait: Option<String> = None;
    let mut settle_ms = 500u64;
    let mut app_args: Vec<String> = Vec::new();

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--bin" => bin = args.next().context("--bin needs a path")?.into(),
            "--size" => {
                let size = args.next().context("--size needs COLSxROWS")?;
                let (c, r) = size.split_once('x').context("--size needs COLSxROWS")?;
                cols = c.parse().context("bad columns")?;
                rows = r.parse().context("bad rows")?;
            }
            "--keys" => keys = args.next().context("--keys needs a value")?,
            "--wait" => wait = Some(args.next().context("--wait needs text")?),
            "--settle-ms" => {
                settle_ms = args
                    .next()
                    .context("--settle-ms needs a number")?
                    .parse()
                    .context("bad --settle-ms")?
            }
            "--" => {
                app_args = args.by_ref().collect();
            }
            other => bail!("unknown option {other}"),
        }
    }

    let bin = bin
        .canonicalize()
        .with_context(|| format!("binary not found: {}", bin.display()))?;
    let app_args: Vec<&str> = app_args.iter().map(String::as_str).collect();
    let mut tui = Tui::spawn(&bin, &app_args, cols, rows, &[])?;
    std::thread::sleep(Duration::from_millis(settle_ms));
    if !keys.is_empty() {
        tui.send(&keys)?;
    }
    let mut code = 0;
    if let Some(text) = &wait
        && let Err(err) = tui.wait_for(text, Duration::from_secs(5))
    {
        eprintln!("{err:#}");
        code = 1;
    }
    std::thread::sleep(Duration::from_millis(settle_ms));
    println!("{}", tui.screen());
    Ok(code)
}
