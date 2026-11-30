use std::io::{BufRead, IsTerminal, Write};
use std::path::PathBuf;
use std::sync::atomic::Ordering;

use clap::{Parser, Subcommand};

use airflow_tui::{DEBUG, config, debug_log, default_debug_log_path, set_debug_log_path};

#[derive(Parser, Debug)]
#[command(version, about = "A read-only terminal client for Apache Airflow")]
struct Args {
    /// Config file (default: airflow-tui/config.yaml in your config directory)
    #[arg(long, global = true)]
    config: Option<PathBuf>,
    /// Local tags file (default: tags.yaml next to the config file)
    #[arg(long)]
    tags: Option<PathBuf>,
    /// Cache directory (default: airflow-tui in your cache directory)
    #[arg(long)]
    cache_dir: Option<PathBuf>,
    /// Write debug output to the debug log
    #[arg(long)]
    debug: bool,
    /// Debug log file (default: airflow-tui-debug.log in the temp directory)
    #[arg(long)]
    debug_log: Option<PathBuf>,
    /// Use vim keys
    #[arg(long)]
    vim: bool,
    /// Check one instance and print a report
    #[arg(long, value_name = "INSTANCE")]
    probe: Option<String>,
    /// With --probe on an MWAA instance, print the real web login link, token included
    #[arg(long, requires = "probe")]
    show_token: bool,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Find your Amazon MWAA environments and add the ones you pick to the config file
    Discover {
        /// Only scan this AWS profile (repeat for more; default: every profile)
        #[arg(long)]
        profile: Vec<String>,
        /// Also scan this region in every profile (repeat for more)
        #[arg(long)]
        region: Vec<String>,
        /// Show the entries without asking or writing anything
        #[arg(long)]
        print: bool,
    },
}

/// Asks whether to look for MWAA environments when there is no config file.
/// Whatever the answer, the caller then loads the config and reports a
/// missing file as usual.
fn offer_discovery(path: &std::path::Path) {
    let stdin = std::io::stdin();
    let mut input = stdin.lock();
    print!("No config yet. Look for your MWAA environments now? [Y/n] ");
    let _ = std::io::stdout().flush();
    let mut answer = String::new();
    let Ok(bytes) = input.read_line(&mut answer) else {
        return;
    };
    if !airflow_tui::logic::discover::first_run_yes(&answer, bytes) {
        return;
    }
    let opts = airflow_tui::discover::Options {
        profiles: Vec::new(),
        regions: Vec::new(),
        print: false,
    };
    let result = airflow_tui::discover::source_from_env().and_then(|source| {
        airflow_tui::discover::run(
            path,
            &opts,
            source.as_ref(),
            &mut input,
            &mut std::io::stdout(),
        )
    });
    match result {
        Ok(0) => {}
        Ok(_) => {
            // The app's screen replaces this output, so wait until it has been read.
            print!("\n{} ", airflow_tui::logic::discover::PRESS_ENTER);
            let _ = std::io::stdout().flush();
            let _ = input.read_line(&mut String::new());
        }
        Err(err) => eprintln!("{err:#}"),
    }
}

fn main() {
    let args = Args::parse();
    DEBUG.store(args.debug, Ordering::Relaxed);
    set_debug_log_path(
        args.debug_log
            .clone()
            .unwrap_or_else(default_debug_log_path),
    );

    if let Some(Command::Discover {
        profile,
        region,
        print,
    }) = args.command
    {
        let path = args.config.unwrap_or_else(config::default_config_path);
        let opts = airflow_tui::discover::Options {
            profiles: profile,
            regions: region,
            print,
        };
        let stdin = std::io::stdin();
        let result = airflow_tui::discover::source_from_env().and_then(|source| {
            airflow_tui::discover::run(
                &path,
                &opts,
                source.as_ref(),
                &mut stdin.lock(),
                &mut std::io::stdout(),
            )
        });
        match result {
            Ok(0) => {}
            Ok(_) => println!("\n{}", airflow_tui::logic::discover::START_HINT),
            Err(err) => {
                eprintln!("{err:#}");
                std::process::exit(1);
            }
        }
        return;
    }

    let path = args
        .config
        .clone()
        .unwrap_or_else(config::default_config_path);
    if args.command.is_none()
        && args.probe.is_none()
        && !path.exists()
        && std::io::stdin().is_terminal()
    {
        offer_discovery(&path);
    }
    let config = match config::load(&path) {
        Ok(config) => config,
        Err(err) => {
            eprintln!("{err:#}");
            std::process::exit(1);
        }
    };
    debug_log(&format!(
        "loaded {} instance(s) from {}",
        config.instances.len(),
        path.display()
    ));
    if let Some(name) = &args.probe {
        let Some(instance) = config.instances.iter().find(|i| &i.name == name) else {
            eprintln!("No instance named \"{name}\" in {}", path.display());
            std::process::exit(1);
        };
        match airflow_tui::probe::run(instance, args.show_token) {
            Ok(report) => println!("{report}"),
            Err(err) => {
                eprintln!("{err:#}");
                std::process::exit(1);
            }
        }
        return;
    }
    let tags_path = args
        .tags
        .clone()
        .unwrap_or_else(|| airflow_tui::tags_file::default_path(&path));
    let local_tags = airflow_tui::tags_file::load(&tags_path);
    let cache_dir = args.cache_dir.clone().unwrap_or_else(|| {
        dirs::cache_dir()
            .unwrap_or_else(std::env::temp_dir)
            .join("airflow-tui")
    });
    if let Err(err) = airflow_tui::app::run(config, cache_dir, args.vim, local_tags, tags_path) {
        eprintln!("{err:#}");
        std::process::exit(1);
    }
}
