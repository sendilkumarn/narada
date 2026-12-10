//! Narada's executable and management HTTP endpoints.

mod access;
mod auth;
mod cli;
mod config;
mod error;
#[allow(dead_code)] // Wired into the inference routes in a later commit.
mod limits;
mod metering;
mod providers;
mod routes;
mod routing;
mod server;
mod shutdown;
mod telemetry;
mod translate;
mod transport;

#[cfg(test)]
mod test_logs;

use anyhow::{Context, Result};
use clap::Parser;

const REQUEST_ID_HEADER: &str = "x-request-id";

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
            let result = runtime.block_on(server::run(&config));
            // Axum runs each connection in a Tokio task. Dropping the owned
            // runtime cancels any connection still active after the drain.
            drop(runtime);
            result
        }
        cli::Command::Keys(command) => command.run(),
    }
}
