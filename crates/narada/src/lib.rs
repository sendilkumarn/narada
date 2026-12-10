//! Narada's executable and management HTTP endpoints.

mod access;
mod admin;
mod auth;
mod catalog;
mod cli;
mod config;
mod control;
mod error;
mod limits;
mod metering;
#[allow(dead_code)]
mod observability;
mod providers;
mod routes;
mod routing;
mod server;
mod shutdown;
mod storage;
mod telemetry;
mod translate;
mod transport;

#[cfg(test)]
mod robustness_tests;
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
            let result = runtime.block_on(server::run(config));
            // Each connection runs in a Tokio task. Dropping the owned
            // runtime cancels any connection still active after the drain.
            drop(runtime);
            result
        }
        cli::Command::Keys(command) => command.run(),
        cli::Command::Db(command) => command.run(),
    }
}
