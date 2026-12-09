use std::path::PathBuf;

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = env!("CARGO_PKG_NAME"), version, about = "Narada AI gateway")]
pub(crate) struct Cli {
    #[command(subcommand)]
    pub(crate) command: Command,
}

#[derive(Subcommand)]
pub(crate) enum Command {
    /// Start Narada's HTTP server.
    Serve {
        /// Load configuration from this TOML file before applying environment overrides.
        #[arg(long, value_name = "FILE")]
        config: Option<PathBuf>,
    },
}
