//! `narada-bench`: a mock provider, a closed-loop load generator, and a
//! benchmark suite that measures the latency Narada adds.

mod load;
mod mock;
mod stats;
mod suite;

use std::{io::Write, net::SocketAddr, path::PathBuf, time::Duration};

use anyhow::{Context, Result, bail};
use clap::{Args, Parser, Subcommand};

use crate::{
    load::{LoadConfig, Models, Shape},
    mock::MockConfig,
    suite::SuiteConfig,
};

/// Environment variable read for `run --key` when the flag is absent.
const KEY_ENV: &str = "NARADA_BENCH_KEY";

#[derive(Parser)]
#[command(
    name = "narada-bench",
    version,
    about = "Benchmarks for the Narada AI gateway"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Serve a mock OpenAI and Anthropic provider.
    Mock {
        /// Address to listen on; port 0 picks a free port.
        #[arg(long, default_value = "127.0.0.1:0")]
        listen: SocketAddr,
        /// Most connections served at once.
        #[arg(long, default_value_t = 4096)]
        max_connections: usize,
        #[command(flatten)]
        response: MockArgs,
    },
    /// Run a closed-loop load test against a URL and print a JSON report.
    Run(RunArgs),
    /// Start the mock and Narada, run every scenario, and write reports.
    Suite(SuiteArgs),
}

#[derive(Args, Clone, Debug)]
struct MockArgs {
    /// Milliseconds before the mock sends response headers.
    #[arg(long, default_value_t = 20)]
    first_byte_latency_ms: u64,
    /// Content chunks in a streamed response.
    #[arg(long, default_value_t = 16, value_parser = clap::value_parser!(u64).range(1..=10_000))]
    chunks: u64,
    /// Milliseconds between streamed chunks.
    #[arg(long, default_value_t = 2)]
    chunk_delay_ms: u64,
    /// Bytes of assistant text in each response.
    #[arg(long, default_value_t = 1024, value_parser = clap::value_parser!(u64).range(0..=16_777_216))]
    response_bytes: u64,
}

impl MockArgs {
    fn config(&self) -> Result<MockConfig> {
        Ok(MockConfig {
            first_byte_latency: Duration::from_millis(self.first_byte_latency_ms),
            chunks: usize::try_from(self.chunks)?,
            chunk_delay: Duration::from_millis(self.chunk_delay_ms),
            response_bytes: usize::try_from(self.response_bytes)?,
        })
    }
}

#[derive(Args, Clone, Debug)]
struct LoadArgs {
    /// Concurrent connections, each with one request in flight.
    #[arg(long, default_value_t = 16, value_parser = clap::value_parser!(u64).range(1..=4096))]
    concurrency: u64,
    /// Seconds of unrecorded warmup.
    #[arg(long, default_value_t = 2.0)]
    warmup_secs: f64,
    /// Seconds of measurement.
    #[arg(long, default_value_t = 10.0)]
    duration_secs: f64,
    /// Seed for the generated prompts.
    #[arg(long, default_value_t = 42)]
    seed: u64,
    /// `max_tokens` sent in every request.
    #[arg(long, default_value_t = 64)]
    max_tokens: u32,
    /// Words in each generated user message.
    #[arg(long, default_value_t = 32)]
    prompt_words: usize,
}

impl LoadArgs {
    fn durations(&self) -> Result<(Duration, Duration)> {
        let warmup = Duration::try_from_secs_f64(self.warmup_secs)
            .context("--warmup-secs must be a non-negative number")?;
        let duration = Duration::try_from_secs_f64(self.duration_secs)
            .context("--duration-secs must be a positive number")?;
        if duration.is_zero() {
            bail!("--duration-secs must be positive");
        }
        Ok((warmup, duration))
    }
}

#[derive(Args)]
struct RunArgs {
    /// Base URL, such as http://127.0.0.1:4000.
    #[arg(long)]
    target: String,
    /// Gateway or provider key. Defaults to the NARADA_BENCH_KEY variable.
    #[arg(long)]
    key: Option<String>,
    /// Request shape.
    #[arg(long, value_enum, default_value_t = Shape::Openai)]
    shape: Shape,
    /// Request a streamed response.
    #[arg(long)]
    stream: bool,
    /// Model for the openai shape.
    #[arg(long, default_value = "gpt-bench")]
    openai_model: String,
    /// Model for the anthropic shape.
    #[arg(long, default_value = "claude-bench")]
    anthropic_model: String,
    /// Alias for the translated shape.
    #[arg(long, default_value = "bench-claude")]
    alias: String,
    /// Seconds before a request is abandoned and counted as a timeout.
    #[arg(long, default_value_t = 30)]
    request_timeout_secs: u64,
    #[command(flatten)]
    load: LoadArgs,
}

#[derive(Args)]
struct SuiteArgs {
    /// Path to the Narada binary, such as target/release/narada.
    #[arg(long)]
    narada: PathBuf,
    /// Directory for report.json and report.md.
    #[arg(long, default_value = "target/narada-bench")]
    out_dir: PathBuf,
    /// Narada log level (Narada's output goes to a temporary file).
    #[arg(long, default_value = "info")]
    log_level: String,
    /// Run only these scenarios (comma-separated names).
    #[arg(long, value_delimiter = ',')]
    scenarios: Option<Vec<String>>,
    /// Keep the temporary directory with Narada's configuration and logs.
    #[arg(long)]
    keep_temp: bool,
    #[command(flatten)]
    load: LoadArgs,
    #[command(flatten)]
    mock: MockArgs,
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("could not start the Tokio runtime")?;
    runtime.block_on(async move {
        match cli.command {
            Command::Mock {
                listen,
                max_connections,
                response,
            } => run_mock(listen, max_connections, &response).await,
            Command::Run(args) => run_load(args).await,
            Command::Suite(args) => run_suite(args).await,
        }
    })
}

async fn run_mock(listen: SocketAddr, max_connections: usize, args: &MockArgs) -> Result<()> {
    let config = args.config()?;
    let listener = tokio::net::TcpListener::bind(listen)
        .await
        .context("could not bind the mock listener")?;
    let addr = listener.local_addr()?;
    let mut stdout = std::io::stdout().lock();
    writeln!(
        stdout,
        "{}",
        serde_json::json!({ "listening": addr.to_string() })
    )?;
    stdout.flush()?;
    drop(stdout);
    mock::serve(listener, config, max_connections).await
}

async fn run_load(args: RunArgs) -> Result<()> {
    let key = match args.key {
        Some(key) => key,
        None => std::env::var(KEY_ENV).with_context(|| format!("set --key or {KEY_ENV}"))?,
    };
    let (warmup, duration) = args.load.durations()?;
    let report = load::run(LoadConfig {
        target: args.target,
        key,
        shape: args.shape,
        stream: args.stream,
        concurrency: usize::try_from(args.load.concurrency)?,
        warmup,
        duration,
        seed: args.load.seed,
        models: Models {
            openai: args.openai_model,
            anthropic: args.anthropic_model,
            alias: args.alias,
        },
        max_tokens: args.load.max_tokens,
        prompt_words: args.load.prompt_words,
        request_timeout: Duration::from_secs(args.request_timeout_secs.max(1)),
    })
    .await?;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

async fn run_suite(args: SuiteArgs) -> Result<()> {
    let (warmup, duration) = args.load.durations()?;
    let out_dir = args.out_dir.clone();
    let report = suite::run(SuiteConfig {
        narada: args.narada,
        out_dir: args.out_dir,
        concurrency: usize::try_from(args.load.concurrency)?,
        warmup,
        duration,
        seed: args.load.seed,
        mock: args.mock.config()?,
        max_tokens: args.load.max_tokens,
        prompt_words: args.load.prompt_words,
        log_level: args.log_level,
        scenarios: args.scenarios,
        keep_temp: args.keep_temp,
    })
    .await?;
    print!("{}", suite::render_markdown(&report));
    eprintln!(
        "narada-bench: wrote {} and {}",
        out_dir.join("report.json").display(),
        out_dir.join("report.md").display()
    );
    Ok(())
}
