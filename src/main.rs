use std::path::PathBuf;
use std::sync::atomic::Ordering;

use clap::Parser;

use airflow_tui::{DEBUG, config, debug_log, default_debug_log_path, set_debug_log_path};

#[derive(Parser, Debug)]
#[command(version, about = "A read-only terminal client for Apache Airflow")]
struct Args {
    /// Config file (default: airflow-tui/config.yaml in your config directory)
    #[arg(long)]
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
}

fn main() {
    let args = Args::parse();
    DEBUG.store(args.debug, Ordering::Relaxed);
    set_debug_log_path(
        args.debug_log
            .clone()
            .unwrap_or_else(default_debug_log_path),
    );

    let path = args
        .config
        .clone()
        .unwrap_or_else(config::default_config_path);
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
