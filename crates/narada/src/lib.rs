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
        translate::{
            anthropic, bedrock,
            eventstream::{EventStreamDecoder, MAX_FRAME_BYTES},
            gemini,
            openai::request,
            reverse,
            sse::SseParser,
        },
    };

    /// Fuzzes both JSON and SSE usage extractors of every provider format.
    pub fn usage_extractor(data: &[u8]) {
        for format in [
            Format::OpenAiChat,
            Format::OpenAiResponses,
            Format::AnthropicMessages,
            Format::GeminiGenerateContent,
            Format::BedrockConverse,
        ] {
            for streaming in [false, true] {
                let mut ex = extractor(format, streaming);
                let mid = data.len() / 2;
                ex.push(&data[..mid]);
                ex.push(&data[mid..]);
                let _ = ex.finish();
            }
        }
    }

    /// Fuzzes the Gemini, Bedrock, and reverse (Messages to Chat Completions)
    /// codecs with one input as a request, a response, and stream events.
    pub fn provider_codecs(data: &[u8]) {
        let caps = Provider::Anthropic.capabilities();
        if let Ok(chat) = request::decode_alias(data, 4096, caps) {
            let _ = gemini::encode_request(&chat);
            let _ = bedrock::encode_request(&chat);
        }
        if let Ok(chat) = reverse::decode_anthropic_request(data, 4096) {
            let _ = reverse::encode_openai_request(&chat, true);
        }
        let _ = gemini::decode_response(data);
        let _ = gemini::decode_error(data);
        let _ = bedrock::decode_response(data, None);
        let _ = bedrock::decode_error(data, None);
        if let Ok(response) = reverse::decode_openai_response(data) {
            let _ = reverse::encode_anthropic_response("model", &response);
        }

        if let Ok(text) = std::str::from_utf8(data) {
            let mut decoder = gemini::GeminiStreamDecoder::default();
            let _ = decoder.decode_chunk(text);
            let _ = decoder.finish();
        }
        let mut frames = EventStreamDecoder::new(MAX_FRAME_BYTES);
        let mut decoder = bedrock::BedrockStreamDecoder::new("id".to_owned());
        let mut rest = data;
        while let Ok(message) = frames.next_message(&mut rest) {
            match message {
                Some(message) => {
                    let _ = decoder.decode_event(&message);
                }
                None if rest.is_empty() => break,
                None => {}
            }
        }
        let _ = decoder.finish();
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
