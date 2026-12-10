//! Narada's executable and management HTTP endpoints.

mod access;
mod admin;
mod auth;
mod catalog;
mod cli;
#[allow(
    dead_code,
    reason = "wired into startup together with the PostgreSQL storage backend"
)]
mod cluster;
mod config;
mod control;
mod error;
mod limits;
mod metering;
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
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .context("cannot create the Tokio runtime")?;
            // Trace exports run on the runtime, and are flushed by the
            // server within the shutdown grace period.
            let traces =
                observability::tracing::start(&config.telemetry, runtime.handle().clone())?;
            telemetry::init(
                &config.logging,
                traces.as_ref().map(observability::tracing::Tracing::tracer),
            )
            .context("cannot initialize tracing")?;

            let result = runtime.block_on(server::run(config, traces));
            // Each connection runs in a Tokio task. Dropping the owned
            // runtime cancels any connection still active after the drain.
            drop(runtime);
            result
        }
        cli::Command::Keys(command) => command.run(),
        cli::Command::Db(command) => command.run(),
    }
}
