//! Runs the app in a pseudo-terminal, sends keys and prints the screen as text.
//!
//! cargo run --features e2e --example screen -- [--bin PATH] [--size 120x30]
//!   [--keys "i ?"] [--wait TEXT] [--settle-ms 500] [--env K=V ...] -- <app args...>
//!
//! It refuses to run anything that can start discovery (`discover`, or a missing config file)
//! without `--env AIRFLOW_TUI_FAKE_DISCOVERY=<file>`, so it can't reach real AWS.

use std::path::PathBuf;
use std::time::Duration;

use airflow_tui::dev::pty::Tui;
use anyhow::{Context, Result, bail};

const FAKE: &str = "AIRFLOW_TUI_FAKE_DISCOVERY";

fn parse_env(arg: &str) -> Result<(String, String)> {
    match arg.split_once('=') {
        Some((key, value)) if !key.is_empty() => Ok((key.to_string(), value.to_string())),
        _ => bail!("--env needs KEY=VALUE, got {arg}"),
    }
}

/// The value of `--config` in the app's args.
fn config_arg(app_args: &[String]) -> Option<PathBuf> {
    let mut args = app_args.iter();
    while let Some(arg) = args.next() {
        if arg == "--config" {
            return args.next().map(PathBuf::from);
        }
        if let Some(path) = arg.strip_prefix("--config=") {
            return Some(PathBuf::from(path));
        }
    }
    None
}

/// Errors when the app could start discovery without the fake source.
fn check_safe(app_args: &[String], env: &[(String, String)], config_missing: bool) -> Result<()> {
    if env.iter().any(|(key, _)| key == FAKE) {
        return Ok(());
    }
    if app_args.iter().any(|a| a == "discover") {
        bail!("discover would call real AWS. Pass --env {FAKE}=<file>.");
    }
    if config_missing {
        bail!(
            "The config file is missing, so the app would offer discovery. Pass --env {FAKE}=<file>."
        );
    }
    Ok(())
}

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
    let mut env: Vec<(String, String)> = Vec::new();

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
            "--env" => env.push(parse_env(&args.next().context("--env needs KEY=VALUE")?)?),
            "--" => {
                app_args = args.by_ref().collect();
            }
            other => bail!("unknown option {other}"),
        }
    }

    let config = config_arg(&app_args).unwrap_or_else(airflow_tui::config::default_config_path);
    check_safe(&app_args, &env, !config.exists())?;
    let bin = bin
        .canonicalize()
        .with_context(|| format!("binary not found: {}", bin.display()))?;
    let app_args: Vec<&str> = app_args.iter().map(String::as_str).collect();
    let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    let mut tui = Tui::spawn(&bin, &app_args, cols, rows, &env)?;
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

#[cfg(test)]
mod tests {
    use super::*;

    fn s(v: &[&str]) -> Vec<String> {
        v.iter().map(|a| a.to_string()).collect()
    }

    #[test]
    fn env_flag_splits_at_the_first_equals() {
        assert_eq!(
            parse_env("A=b=c").unwrap(),
            ("A".to_string(), "b=c".to_string())
        );
        assert!(parse_env("nothing").is_err());
        assert!(parse_env("=x").is_err());
    }

    #[test]
    fn discovery_needs_the_fake() {
        let fake = vec![(
            "AIRFLOW_TUI_FAKE_DISCOVERY".to_string(),
            "f.json".to_string(),
        )];
        let other = vec![("X".to_string(), "1".to_string())];
        assert!(check_safe(&s(&["discover", "--print"]), &[], false).is_err());
        assert!(check_safe(&s(&["--config", "c.yaml", "discover"]), &other, false).is_err());
        assert!(check_safe(&s(&["discover"]), &fake, false).is_ok());
        assert!(check_safe(&s(&["--config", "demo/e2e.yaml"]), &[], false).is_ok());
        // A missing config file makes the app offer discovery on start.
        assert!(check_safe(&s(&["--config", "gone.yaml"]), &[], true).is_err());
        assert!(check_safe(&s(&["--config", "gone.yaml"]), &fake, true).is_ok());
    }

    #[test]
    fn config_path_comes_from_the_app_args() {
        assert_eq!(
            config_arg(&s(&["--config", "a.yaml", "discover"])),
            Some(PathBuf::from("a.yaml"))
        );
        assert_eq!(
            config_arg(&s(&["--config=b.yaml"])),
            Some(PathBuf::from("b.yaml"))
        );
        assert_eq!(config_arg(&s(&["discover"])), None);
    }
}
