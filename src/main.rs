use std::str::FromStr;

use clap::{Parser, Subcommand};
use log::info;
use tokio::sync::mpsc;

mod backend;
mod config;
mod configfile;
mod logging;
mod ttn;

#[derive(Parser)]
#[command(author, version, about)]
struct Cli {
    /// Path to configuration file (may be repeated; files are concatenated).
    #[arg(short, long, value_name = "FILE")]
    config: Vec<String>,

    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Subcommand)]
enum Commands {
    /// Print the configuration template.
    Configfile {},
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    let conf = config::Configuration::get(&cli.config).expect("Read configuration error");

    if let Some(Commands::Configfile {}) = &cli.command {
        configfile::run(&conf);
        std::process::exit(0);
    }

    let log_level =
        log::Level::from_str(&conf.logging.level).expect("Parse log_level error");
    logging::setup(
        env!("CARGO_PKG_NAME"),
        log_level,
        conf.logging.log_to_syslog,
    )
    .expect("Setup logger error");

    info!(
        "Starting {} (version: {})",
        env!("CARGO_PKG_NAME"),
        env!("CARGO_PKG_VERSION")
    );

    let (event_tx, event_rx) = mpsc::channel(100);

    let backend = backend::setup(&conf, event_tx)
        .await
        .expect("Setup backend error");
    ttn::setup(&conf, backend, event_rx)
        .await
        .expect("Setup TTN client error");

    shutdown_signal().await;
    info!("Shutting down");
}

#[cfg(unix)]
async fn shutdown_signal() {
    use tokio::signal::unix::{signal, SignalKind};
    let mut term = signal(SignalKind::terminate()).expect("Register SIGTERM handler error");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {},
        _ = term.recv() => {},
    }
}

#[cfg(not(unix))]
async fn shutdown_signal() {
    tokio::signal::ctrl_c()
        .await
        .expect("Register CTRL-C handler error");
}
