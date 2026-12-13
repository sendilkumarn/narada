//! Narada's executable and management HTTP endpoints.

mod access;
mod admin;
mod auth;
mod cache;
mod catalog;
mod cli;
mod cluster;
mod config;
mod control;
mod error;
mod limits;
mod metering;
mod observability;
mod plugins;
mod providers;
mod routes;
mod routing;
mod server;
mod shutdown;
mod storage;
mod telemetry;
mod translate;
mod transport;
mod webhooks;

#[cfg(test)]
mod robustness_tests;
#[cfg(test)]
mod test_logs;

#[doc(hidden)]
#[cfg(feature = "fuzzing")]
pub mod fuzzing {
    use crate::{
        metering::usage::{Format, extractor},
        providers::capabilities::Provider,
        translate::{anthropic, openai::request, sse::SseParser},
    };

    /// Fuzzes both JSON and SSE usage extractors across OpenAI and Anthropic formats.
    pub fn usage_extractor(data: &[u8]) {
        for format in [Format::OpenAiChat, Format::AnthropicMessages] {
            for streaming in [false, true] {
                let mut ex = extractor(format, streaming);
                let mid = data.len() / 2;
                ex.push(&data[..mid]);
                ex.push(&data[mid..]);
                let _ = ex.finish();
            }
        }
    }

    /// Fuzzes OpenAI-to-Anthropic request decoding/encoding and SSE framing.
    pub fn translate_and_sse(data: &[u8]) {
        let caps = Provider::Anthropic.capabilities();
        let _ = request::alias_model(data);
        let _ = request::translation_model(data);
        if let Ok(chat) = request::decode(data, 4096, caps) {
            let _ = anthropic::request::encode(&chat);
        }
        if let Ok(chat) = request::decode_alias(data, 4096, caps) {
            let _ = anthropic::request::encode(&chat);
        }
        let mut parser = SseParser::new(64 * 1024);
        let mut rest = data;
        while let Ok(Some(_)) = parser.next_event(&mut rest) {}
    }
}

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
