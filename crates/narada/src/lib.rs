//! Narada's executable and management HTTP endpoints.

#[allow(dead_code)] // Wired into the inference route in a later commit.
mod auth;
mod cli;
mod config;
mod error;
mod routes;
mod server;
mod shutdown;
mod telemetry;
#[allow(dead_code)] // Wired into the inference route in a later commit.
mod transport;

use anyhow::{Context, Result};
use clap::Parser;

/// Parse process arguments and run the selected command.
///
/// # Errors
/// Returns an error if configuration, logging, runtime setup, or serving fails.
pub fn run() -> Result<()> {
    let cli = cli::Cli::parse();
    match cli.command {
        cli::Command::Serve { config } => {
            let config = config::Config::load(config.as_deref())?;
            telemetry::init(&config.logging).context("cannot initialize tracing")?;

            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .context("cannot create the Tokio runtime")?;
            let result = runtime.block_on(server::run(&config.server));
            // Axum runs each connection in a Tokio task. Dropping the owned
            // runtime cancels any connection still active after the drain.
            drop(runtime);
            result
        }
    }
}
