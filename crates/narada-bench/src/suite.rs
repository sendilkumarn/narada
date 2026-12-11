//! The benchmark suite: starts the mock and Narada, runs every scenario, and
//! writes JSON and Markdown reports.

use std::{
    fmt::Write as _,
    fs::{self, File},
    io::{BufRead, BufReader, Write as _},
    net::SocketAddr,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, bail};
use http_body_util::Empty;
use hyper::{Request, StatusCode, body::Bytes, client::conn::http1};
use hyper_util::rt::TokioIo;
use serde::Serialize;
use tokio::{net::TcpStream, time::sleep};

use crate::{
    load::{self, LoadConfig, Models, RunReport, Shape},
    mock::MockConfig,
};

/// Placeholder credentials. They only ever reach the local mock.
const STATIC_KEY: &str = "narada-bench-static-key-0001";
const VIRTUAL_KEY: &str = "narada-bench-virtual-key-0001";
const PROVIDER_KEY: &str = "narada-bench-placeholder-provider-key";
const READY_TIMEOUT: Duration = Duration::from_secs(30);
const STOP_GRACE: Duration = Duration::from_secs(10);
/// Narada's default `pool_max_idle_per_host`.
const DEFAULT_POOL_IDLE: usize = 32;

/// Which server a scenario sends requests to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Endpoint {
    /// Directly to the mock provider.
    Direct,
    /// Narada with a static key and one alias.
    Gateway,
    /// Narada with a virtual key, limits, pricing, and a usage file.
    Metered,
}

/// One benchmark scenario.
#[derive(Clone, Copy, Debug)]
pub struct Scenario {
    pub name: &'static str,
    pub description: &'static str,
    pub path: Endpoint,
    pub shape: Shape,
    pub stream: bool,
    /// The direct scenario this one is compared with.
    pub baseline: Option<&'static str>,
}

const fn scenario(
    name: &'static str,
    description: &'static str,
    path: Endpoint,
    shape: Shape,
    stream: bool,
    baseline: Option<&'static str>,
) -> Scenario {
    Scenario {
        name,
        description,
        path,
        shape,
        stream,
        baseline,
    }
}

/// Every scenario, in run order.
pub const SCENARIOS: &[Scenario] = &[
    scenario(
        "baseline-openai",
        "OpenAI JSON, direct to the mock",
        Endpoint::Direct,
        Shape::Openai,
        false,
        None,
    ),
    scenario(
        "baseline-anthropic",
        "Anthropic JSON, direct to the mock",
        Endpoint::Direct,
        Shape::Anthropic,
        false,
        None,
    ),
    scenario(
        "baseline-openai-stream",
        "OpenAI SSE, direct to the mock",
        Endpoint::Direct,
        Shape::Openai,
        true,
        None,
    ),
    scenario(
        "baseline-anthropic-stream",
        "Anthropic SSE, direct to the mock",
        Endpoint::Direct,
        Shape::Anthropic,
        true,
        None,
    ),
    scenario(
        "native-openai",
        "OpenAI JSON through Narada (passthrough)",
        Endpoint::Gateway,
        Shape::Openai,
        false,
        Some("baseline-openai"),
    ),
    scenario(
        "native-anthropic",
        "Anthropic JSON through Narada (passthrough)",
        Endpoint::Gateway,
        Shape::Anthropic,
        false,
        Some("baseline-anthropic"),
    ),
    scenario(
        "translated",
        "OpenAI JSON to an Anthropic alias (translation)",
        Endpoint::Gateway,
        Shape::Translated,
        false,
        Some("baseline-anthropic"),
    ),
    scenario(
        "native-openai-stream",
        "OpenAI SSE through Narada (passthrough)",
        Endpoint::Gateway,
        Shape::Openai,
        true,
        Some("baseline-openai-stream"),
    ),
    scenario(
        "native-anthropic-stream",
        "Anthropic SSE through Narada (passthrough)",
        Endpoint::Gateway,
        Shape::Anthropic,
        true,
        Some("baseline-anthropic-stream"),
    ),
    scenario(
        "translated-stream",
        "OpenAI SSE to an Anthropic alias (translation)",
        Endpoint::Gateway,
        Shape::Translated,
        true,
        Some("baseline-anthropic-stream"),
    ),
    scenario(
        "metered-openai",
        "OpenAI JSON, virtual key with limits, pricing, usage file",
        Endpoint::Metered,
        Shape::Openai,
        false,
        Some("baseline-openai"),
    ),
    scenario(
        "metered-translated-stream",
        "OpenAI SSE to an Anthropic alias, virtual key with limits, pricing, usage file",
        Endpoint::Metered,
        Shape::Translated,
        true,
        Some("baseline-anthropic-stream"),
    ),
];

/// Suite settings.
#[derive(Clone, Debug)]
pub struct SuiteConfig {
    pub narada: PathBuf,
    pub out_dir: PathBuf,
    pub concurrency: usize,
    pub warmup: Duration,
    pub duration: Duration,
    pub seed: u64,
    pub mock: MockConfig,
    pub max_tokens: u32,
    pub prompt_words: usize,
    pub log_level: String,
    pub scenarios: Option<Vec<String>>,
    pub keep_temp: bool,
}

/// The machine and build a suite ran on. Fields are best effort.
#[derive(Clone, Debug, Default, Serialize)]
pub struct Environment {
    pub cpu_model: Option<String>,
    pub logical_cpus: Option<usize>,
    pub os: Option<String>,
    pub kernel: Option<String>,
    pub arch: String,
    pub rustc: Option<String>,
    pub git_commit: Option<String>,
    pub git_dirty: Option<bool>,
    pub narada_version: Option<String>,
    pub unix_time: u64,
}

fn command_output(program: &Path, args: &[&str]) -> Option<String> {
    let output = Command::new(program)
        .args(args)
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

impl Environment {
    fn collect(narada: &Path) -> Self {
        let cpu_model = fs::read_to_string("/proc/cpuinfo").ok().and_then(|info| {
            info.lines()
                .find(|l| l.starts_with("model name"))
                .and_then(|l| l.split_once(':'))
                .map(|(_, v)| v.trim().to_owned())
        });
        let os = fs::read_to_string("/etc/os-release")
            .ok()
            .and_then(|release| {
                release.lines().find_map(|l| {
                    l.strip_prefix("PRETTY_NAME=")
                        .map(|v| v.trim_matches('"').to_owned())
                })
            });
        let kernel = fs::read_to_string("/proc/sys/kernel/osrelease")
            .ok()
            .map(|k| k.trim().to_owned());
        let git = Path::new("git");
        Self {
            cpu_model,
            logical_cpus: std::thread::available_parallelism().ok().map(usize::from),
            os: os.or_else(|| Some(std::env::consts::OS.to_owned())),
            kernel,
            arch: std::env::consts::ARCH.to_owned(),
            rustc: command_output(Path::new("rustc"), &["--version"]),
            git_commit: command_output(git, &["rev-parse", "HEAD"]),
            git_dirty: command_output(git, &["status", "--porcelain", "--untracked-files=no"])
                .map(|s| !s.is_empty()),
            narada_version: command_output(narada, &["--version"]),
            unix_time: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_secs()),
        }
    }
}

/// The suite settings recorded in the report.
#[derive(Clone, Debug, Serialize)]
pub struct Settings {
    pub concurrency: usize,
    pub warmup_secs: f64,
    pub duration_secs: f64,
    pub seed: u64,
    pub max_tokens: u32,
    pub prompt_words: usize,
    pub mock_first_byte_latency_ms: f64,
    pub mock_chunks: usize,
    pub mock_chunk_delay_ms: f64,
    pub mock_response_bytes: usize,
    pub narada_log_level: String,
    pub narada_pool_max_idle_per_host: usize,
}

/// Percentile differences from a baseline, in milliseconds.
#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
pub struct Added {
    pub p50: f64,
    pub p90: f64,
    pub p99: f64,
}

/// One scenario's result.
#[derive(Clone, Debug, Serialize)]
pub struct ScenarioReport {
    pub name: String,
    pub description: String,
    pub path: Endpoint,
    pub baseline: Option<String>,
    pub result: RunReport,
    pub added_latency_ms: Option<Added>,
    pub added_ttfb_ms: Option<Added>,
}

/// The suite report.
#[derive(Clone, Debug, Serialize)]
pub struct SuiteReport {
    pub tool: String,
    pub environment: Environment,
    pub settings: Settings,
    pub scenarios: Vec<ScenarioReport>,
    /// How each Narada process ended after SIGTERM.
    pub narada_exits: Vec<String>,
}

fn added(
    scenario: Option<&crate::stats::Summary>,
    baseline: Option<&crate::stats::Summary>,
) -> Option<Added> {
    let (s, b) = (scenario?, baseline?);
    let diff = |x: f64, y: f64| crate::stats::round3(x - y);
    Some(Added {
        p50: diff(s.p50, b.p50),
        p90: diff(s.p90, b.p90),
        p99: diff(s.p99, b.p99),
    })
}

/// Fills in each scenario's difference from its baseline.
pub fn compare_with_baselines(reports: &mut [ScenarioReport]) {
    let baselines: Vec<(String, RunReport)> = reports
        .iter()
        .filter(|r| r.path == Endpoint::Direct)
        .map(|r| (r.name.clone(), r.result.clone()))
        .collect();
    for report in reports.iter_mut() {
        let Some(base) = report
            .baseline
            .as_deref()
            .and_then(|name| baselines.iter().find(|(n, _)| n == name))
            .map(|(_, r)| r)
        else {
            continue;
        };
        report.added_latency_ms =
            added(report.result.latency_ms.as_ref(), base.latency_ms.as_ref());
        report.added_ttfb_ms = added(report.result.ttfb_ms.as_ref(), base.ttfb_ms.as_ref());
    }
}

fn fmt_ms(value: Option<f64>) -> String {
    value.map_or_else(|| "–".to_owned(), |v| format!("{v:.2}"))
}

fn fmt_added(value: Option<f64>) -> String {
    value.map_or_else(|| "–".to_owned(), |v| format!("{v:+.2}"))
}

/// Renders the report as Markdown: environment, settings, and a table.
pub fn render_markdown(report: &SuiteReport) -> String {
    let env = &report.environment;
    let set = &report.settings;
    let unknown = |v: &Option<String>| v.clone().unwrap_or_else(|| "unknown".to_owned());
    let mut out = String::new();
    let _ = writeln!(out, "| Environment | |");
    let _ = writeln!(out, "| --- | --- |");
    let _ = writeln!(out, "| CPU | {} |", unknown(&env.cpu_model));
    let _ = writeln!(
        out,
        "| Logical CPUs | {} |",
        env.logical_cpus
            .map_or_else(|| "unknown".to_owned(), |n| n.to_string())
    );
    let _ = writeln!(
        out,
        "| OS | {} ({}, {}) |",
        unknown(&env.os),
        unknown(&env.kernel),
        env.arch
    );
    let _ = writeln!(out, "| Rust | {} |", unknown(&env.rustc));
    let dirty = match env.git_dirty {
        Some(true) => " (uncommitted changes)",
        _ => "",
    };
    let _ = writeln!(out, "| Commit | {}{dirty} |", unknown(&env.git_commit));
    let _ = writeln!(out, "| Narada | {} |", unknown(&env.narada_version));
    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "Concurrency {}, warmup {} s, duration {} s, seed {}. Mock: first byte after {} ms, \
         {} chunks {} ms apart, {} response bytes.",
        set.concurrency,
        set.warmup_secs,
        set.duration_secs,
        set.seed,
        set.mock_first_byte_latency_ms,
        set.mock_chunks,
        set.mock_chunk_delay_ms,
        set.mock_response_bytes,
    );
    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "| Scenario | Req/s | Errors | p50 ms | p90 ms | p99 ms | max ms | TTFB p50 ms | TTFB p99 ms | Added p50 ms | Added p99 ms | Added TTFB p50 ms |"
    );
    let _ = writeln!(out, "| --- |{}", " ---: |".repeat(11));
    for s in &report.scenarios {
        let r = &s.result;
        let l = r.latency_ms.as_ref();
        let t = r.ttfb_ms.as_ref();
        let _ = writeln!(
            out,
            "| {} | {:.1} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} |",
            s.name,
            r.throughput_rps,
            r.errors,
            fmt_ms(l.map(|x| x.p50)),
            fmt_ms(l.map(|x| x.p90)),
            fmt_ms(l.map(|x| x.p99)),
            fmt_ms(l.map(|x| x.max)),
            fmt_ms(t.map(|x| x.p50)),
            fmt_ms(t.map(|x| x.p99)),
            fmt_added(s.added_latency_ms.map(|a| a.p50)),
            fmt_added(s.added_latency_ms.map(|a| a.p99)),
            fmt_added(s.added_ttfb_ms.map(|a| a.p50)),
        );
    }
    out
}

/// TOML for the gateway instance: one alias with an Anthropic deployment.
pub fn gateway_toml(models: &Models) -> String {
    format!(
        "[[models]]\nname = {alias}\n\n[[models.deployments]]\nprovider = \"anthropic\"\nmodel = {model}\n",
        alias = toml_string(&models.alias),
        model = toml_string(&models.anthropic),
    )
}

/// TOML for the metered instance: the alias, pricing for both providers, a
/// usage file, and one virtual key whose organization, team, and key all set
/// limits high enough never to reject benchmark traffic.
pub fn metered_toml(models: &Models, usage_path: &Path, key_sha256: &str) -> String {
    let mut out = gateway_toml(models);
    let _ = write!(
        out,
        r#"
[metering]
usage_log_path = {usage}

[[pricing]]
provider = "openai"
model = {openai}
effective_from = 2026-01-01T00:00:00Z
input_per_million = "1.00"
output_per_million = "4.00"

[[pricing]]
provider = "anthropic"
model = {anthropic}
effective_from = 2026-01-01T00:00:00Z
input_per_million = "3.00"
output_per_million = "15.00"

[[organizations]]
id = "bench"

[organizations.limits]
requests_per_minute = 1000000
tokens_per_minute = 1000000000
max_concurrent_requests = 100000
budget_usd = "1000000000"
budget_period = "monthly"
token_quota = 1000000000000
token_quota_period = "monthly"

[[organizations.teams]]
id = "load"

[organizations.teams.limits]
requests_per_minute = 1000000
max_concurrent_requests = 100000

[[organizations.teams.keys]]
id = "bench-key"
sha256 = {sha}

[organizations.teams.keys.limits]
requests_per_minute = 1000000
tokens_per_minute = 1000000000
max_concurrent_requests = 100000
"#,
        usage = toml_string(&usage_path.to_string_lossy()),
        openai = toml_string(&models.openai),
        anthropic = toml_string(&models.anthropic),
        sha = toml_string(key_sha256),
    );
    out
}

/// Quotes a TOML basic string. JSON string escapes are valid TOML escapes.
fn toml_string(value: &str) -> String {
    serde_json::Value::from(value).to_string()
}

/// A child process that is killed if it is still running when dropped.
struct Managed {
    name: &'static str,
    child: Child,
}

impl Managed {
    /// Sends SIGTERM, waits up to `grace`, then kills. Returns how it ended.
    async fn stop(&mut self, grace: Duration) -> String {
        if let Ok(Some(status)) = self.child.try_wait() {
            return format!("{} had already exited: {status}", self.name);
        }
        let pid = self.child.id().to_string();
        let signalled = Command::new("kill")
            .args(["-TERM", &pid])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|s| s.success());
        if signalled {
            let deadline = Instant::now() + grace;
            while Instant::now() < deadline {
                if let Ok(Some(status)) = self.child.try_wait() {
                    return format!("{} exited after SIGTERM: {status}", self.name);
                }
                sleep(Duration::from_millis(20)).await;
            }
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
        format!("{} was killed", self.name)
    }

    fn exited(&mut self) -> bool {
        matches!(self.child.try_wait(), Ok(Some(_)))
    }
}

impl Drop for Managed {
    fn drop(&mut self) {
        if let Ok(None) = self.child.try_wait() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

/// A temporary directory removed on drop unless kept.
struct TempDir {
    path: PathBuf,
    keep: bool,
}

impl TempDir {
    fn create(keep: bool) -> Result<Self> {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.subsec_nanos());
        let path =
            std::env::temp_dir().join(format!("narada-bench-{}-{nanos}", std::process::id()));
        fs::create_dir(&path).context("could not create the temporary directory")?;
        Ok(Self { path, keep })
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        if self.keep {
            eprintln!("narada-bench: kept {}", self.path.display());
        } else {
            let _ = fs::remove_dir_all(&self.path);
        }
    }
}

fn free_port() -> Result<u16> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").context("could not bind a port")?;
    Ok(listener.local_addr()?.port())
}

async fn start_mock(config: &SuiteConfig) -> Result<(Managed, SocketAddr)> {
    let exe = std::env::current_exe().context("could not locate narada-bench")?;
    let mut child = Command::new(exe)
        .args(["mock", "--listen", "127.0.0.1:0"])
        .arg("--first-byte-latency-ms")
        .arg(config.mock.first_byte_latency.as_millis().to_string())
        .arg("--chunks")
        .arg(config.mock.chunks.to_string())
        .arg("--chunk-delay-ms")
        .arg(config.mock.chunk_delay.as_millis().to_string())
        .arg("--response-bytes")
        .arg(config.mock.response_bytes.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .context("could not start the mock")?;
    let stdout = child.stdout.take().context("mock stdout")?;
    let mut managed = Managed {
        name: "mock",
        child,
    };
    let line = tokio::time::timeout(
        READY_TIMEOUT,
        tokio::task::spawn_blocking(move || {
            let mut line = String::new();
            BufReader::new(stdout).read_line(&mut line).map(|_| line)
        }),
    )
    .await;
    let line = match line {
        Ok(Ok(Ok(line))) => line,
        _ => {
            managed.stop(Duration::ZERO).await;
            bail!("the mock did not report its address");
        }
    };
    let value: serde_json::Value =
        serde_json::from_str(&line).context("the mock printed an invalid address line")?;
    let addr = value["listening"]
        .as_str()
        .context("the mock printed no address")?
        .parse()
        .context("the mock printed an invalid address")?;
    Ok((managed, addr))
}

fn hash_key(narada: &Path, key: &str) -> Result<String> {
    let mut child = Command::new(narada)
        .args(["keys", "hash"])
        .env_clear()
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .context("could not run `narada keys hash`")?;
    child
        .stdin
        .take()
        .context("narada stdin")?
        .write_all(format!("{key}\n").as_bytes())?;
    let output = child.wait_with_output()?;
    if !output.status.success() {
        bail!("`narada keys hash` failed: {}", output.status);
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

struct NaradaInstance {
    process: Managed,
    port: u16,
    log: PathBuf,
}

fn start_narada(
    config: &SuiteConfig,
    dir: &Path,
    label: &'static str,
    toml: &str,
    mock: SocketAddr,
) -> Result<NaradaInstance> {
    let config_path = dir.join(format!("{label}.toml"));
    fs::write(&config_path, toml).context("could not write the Narada configuration")?;
    let log = dir.join(format!("{label}.log"));
    let log_file = File::create(&log).context("could not create the Narada log")?;
    let port = free_port()?;
    let pool = config
        .concurrency
        .clamp(DEFAULT_POOL_IDLE, 1024)
        .to_string();
    let child = Command::new(&config.narada)
        .arg("serve")
        .arg("--config")
        .arg(&config_path)
        .env_clear()
        .env("NARADA_SERVER_HOST", "127.0.0.1")
        .env("NARADA_SERVER_PORT", port.to_string())
        .env("NARADA_SERVER_SHUTDOWN_TIMEOUT_SECONDS", "5")
        .env("NARADA_LOGGING_LEVEL", &config.log_level)
        .env("NARADA_LOGGING_FORMAT", "json")
        .env("NARADA_GATEWAY_API_KEYS", STATIC_KEY)
        .env("NARADA_OPENAI_API_KEY", PROVIDER_KEY)
        .env("NARADA_ANTHROPIC_API_KEY", PROVIDER_KEY)
        .env("NARADA_OPENAI_BASE_URL", format!("http://{mock}/v1"))
        .env("NARADA_ANTHROPIC_BASE_URL", format!("http://{mock}"))
        .env("NARADA_OPENAI_POOL_MAX_IDLE_PER_HOST", &pool)
        .env("NARADA_ANTHROPIC_POOL_MAX_IDLE_PER_HOST", &pool)
        .stdin(Stdio::null())
        .stdout(log_file.try_clone()?)
        .stderr(log_file)
        .spawn()
        .context("could not start Narada")?;
    Ok(NaradaInstance {
        process: Managed { name: label, child },
        port,
        log,
    })
}

async fn get_status(addr: SocketAddr, path: &str) -> Result<StatusCode> {
    let stream = TcpStream::connect(addr).await?;
    let (mut sender, connection) = http1::handshake(TokioIo::new(stream)).await?;
    let task = tokio::spawn(connection);
    let request = Request::get(path)
        .header("host", addr.to_string())
        .body(Empty::<Bytes>::new())?;
    let status = sender.send_request(request).await?.status();
    task.abort();
    Ok(status)
}

fn log_tail(path: &Path) -> String {
    let text = fs::read_to_string(path).unwrap_or_default();
    let lines: Vec<&str> = text.lines().collect();
    lines[lines.len().saturating_sub(20)..].join("\n")
}

async fn wait_ready(instance: &mut NaradaInstance) -> Result<()> {
    let addr = SocketAddr::from(([127, 0, 0, 1], instance.port));
    let deadline = Instant::now() + READY_TIMEOUT;
    while Instant::now() < deadline {
        if instance.process.exited() {
            bail!(
                "Narada exited during startup; last log lines:\n{}",
                log_tail(&instance.log)
            );
        }
        if let Ok(Ok(StatusCode::OK)) =
            tokio::time::timeout(Duration::from_secs(1), get_status(addr, "/ready")).await
        {
            return Ok(());
        }
        sleep(Duration::from_millis(50)).await;
    }
    bail!(
        "Narada did not become ready within {} s; last log lines:\n{}",
        READY_TIMEOUT.as_secs(),
        log_tail(&instance.log)
    )
}

fn selected(config: &SuiteConfig, path: Endpoint) -> Vec<Scenario> {
    SCENARIOS
        .iter()
        .filter(|s| s.path == path)
        .filter(|s| {
            config
                .scenarios
                .as_ref()
                .is_none_or(|names| names.iter().any(|n| n == s.name))
        })
        .copied()
        .collect()
}

async fn run_scenario(
    config: &SuiteConfig,
    scenario: &Scenario,
    target: String,
    key: &str,
) -> Result<ScenarioReport> {
    eprintln!("narada-bench: running {}", scenario.name);
    let result = load::run(LoadConfig {
        target,
        key: key.to_owned(),
        shape: scenario.shape,
        stream: scenario.stream,
        concurrency: config.concurrency,
        warmup: config.warmup,
        duration: config.duration,
        seed: config.seed,
        models: Models::default(),
        max_tokens: config.max_tokens,
        prompt_words: config.prompt_words,
        request_timeout: Duration::from_secs(30),
    })
    .await
    .with_context(|| format!("scenario {} failed", scenario.name))?;
    Ok(ScenarioReport {
        name: scenario.name.to_owned(),
        description: scenario.description.to_owned(),
        path: scenario.path,
        baseline: scenario.baseline.map(str::to_owned),
        result,
        added_latency_ms: None,
        added_ttfb_ms: None,
    })
}

/// Starts Narada, runs `scenarios` against it, and stops it. Returns the
/// reports and how the process ended.
async fn run_on_narada(
    config: &SuiteConfig,
    dir: &Path,
    label: &'static str,
    toml: &str,
    key: &str,
    mock: SocketAddr,
    scenarios: &[Scenario],
) -> (Result<Vec<ScenarioReport>>, Option<String>) {
    let mut instance = match start_narada(config, dir, label, toml, mock) {
        Ok(instance) => instance,
        Err(error) => return (Err(error), None),
    };
    let outcome = async {
        wait_ready(&mut instance).await?;
        let target = format!("http://127.0.0.1:{}", instance.port);
        let mut reports = Vec::with_capacity(scenarios.len());
        for scenario in scenarios {
            reports.push(run_scenario(config, scenario, target.clone(), key).await?);
        }
        anyhow::Ok(reports)
    }
    .await;
    let exit = instance.process.stop(STOP_GRACE).await;
    (outcome, Some(exit))
}

/// Runs the suite and writes `report.json` and `report.md` to the output
/// directory.
///
/// # Errors
/// Returns an error if a process cannot start, Narada does not become ready,
/// a report cannot be written, or a scenario had no successful request.
pub async fn run(config: SuiteConfig) -> Result<SuiteReport> {
    if let Some(names) = &config.scenarios {
        for name in names {
            if !SCENARIOS.iter().any(|s| s.name == name) {
                bail!("unknown scenario {name}");
            }
        }
    }
    let narada = config
        .narada
        .canonicalize()
        .context("the Narada binary was not found")?;
    let config = SuiteConfig { narada, ..config };
    let temp = TempDir::create(config.keep_temp)?;
    let environment = Environment::collect(&config.narada);
    let models = Models::default();

    let (mut mock, mock_addr) = start_mock(&config).await?;
    let mut reports = Vec::new();
    let mut exits = Vec::new();
    let outcome = async {
        for scenario in selected(&config, Endpoint::Direct) {
            reports.push(
                run_scenario(
                    &config,
                    &scenario,
                    format!("http://{mock_addr}"),
                    PROVIDER_KEY,
                )
                .await?,
            );
        }
        let gateway = selected(&config, Endpoint::Gateway);
        if !gateway.is_empty() {
            let toml = gateway_toml(&models);
            let (outcome, exit) = run_on_narada(
                &config, &temp.path, "gateway", &toml, STATIC_KEY, mock_addr, &gateway,
            )
            .await;
            exits.extend(exit);
            reports.extend(outcome?);
        }
        let metered = selected(&config, Endpoint::Metered);
        if !metered.is_empty() {
            let sha = hash_key(&config.narada, VIRTUAL_KEY)?;
            let toml = metered_toml(&models, &temp.path.join("usage.jsonl"), &sha);
            let (outcome, exit) = run_on_narada(
                &config,
                &temp.path,
                "metered",
                &toml,
                VIRTUAL_KEY,
                mock_addr,
                &metered,
            )
            .await;
            exits.extend(exit);
            reports.extend(outcome?);
        }
        anyhow::Ok(())
    }
    .await;
    mock.stop(STOP_GRACE).await;
    outcome?;

    compare_with_baselines(&mut reports);
    let report = SuiteReport {
        tool: format!("narada-bench {}", env!("CARGO_PKG_VERSION")),
        environment,
        settings: Settings {
            concurrency: config.concurrency,
            warmup_secs: config.warmup.as_secs_f64(),
            duration_secs: config.duration.as_secs_f64(),
            seed: config.seed,
            max_tokens: config.max_tokens,
            prompt_words: config.prompt_words,
            mock_first_byte_latency_ms: config.mock.first_byte_latency.as_secs_f64() * 1000.0,
            mock_chunks: config.mock.chunks,
            mock_chunk_delay_ms: config.mock.chunk_delay.as_secs_f64() * 1000.0,
            mock_response_bytes: config.mock.response_bytes,
            narada_log_level: config.log_level.clone(),
            narada_pool_max_idle_per_host: config.concurrency.clamp(DEFAULT_POOL_IDLE, 1024),
        },
        scenarios: reports,
        narada_exits: exits,
    };
    fs::create_dir_all(&config.out_dir).context("could not create the output directory")?;
    let json = serde_json::to_string_pretty(&report)?;
    fs::write(config.out_dir.join("report.json"), json + "\n")
        .context("could not write report.json")?;
    fs::write(config.out_dir.join("report.md"), render_markdown(&report))
        .context("could not write report.md")?;
    let failed: Vec<&str> = report
        .scenarios
        .iter()
        .filter(|s| s.result.successes == 0)
        .map(|s| s.name.as_str())
        .collect();
    if !failed.is_empty() {
        bail!(
            "scenarios without a successful request: {}",
            failed.join(", ")
        );
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::stats;

    fn run_report(latencies: &mut [u64], ttfbs: &mut [u64]) -> RunReport {
        RunReport {
            target: "http://127.0.0.1:1".to_owned(),
            shape: Shape::Openai,
            stream: !ttfbs.is_empty(),
            concurrency: 1,
            warmup_secs: 0.0,
            duration_secs: 1.0,
            seed: 1,
            requests: latencies.len() as u64,
            successes: latencies.len() as u64,
            errors: 0,
            error_kinds: BTreeMap::new(),
            throughput_rps: latencies.len() as f64,
            response_bytes: 0,
            latency_ms: stats::summarize(latencies),
            ttfb_ms: stats::summarize(ttfbs),
        }
    }

    fn scenario_report(
        name: &str,
        path: Endpoint,
        baseline: Option<&str>,
        result: RunReport,
    ) -> ScenarioReport {
        ScenarioReport {
            name: name.to_owned(),
            description: String::new(),
            path,
            baseline: baseline.map(str::to_owned),
            result,
            added_latency_ms: None,
            added_ttfb_ms: None,
        }
    }

    fn sample_report() -> SuiteReport {
        let mut scenarios = vec![
            scenario_report(
                "baseline-openai-stream",
                Endpoint::Direct,
                None,
                run_report(&mut [10_000, 20_000], &mut [1_000, 2_000]),
            ),
            scenario_report(
                "native-openai-stream",
                Endpoint::Gateway,
                Some("baseline-openai-stream"),
                run_report(&mut [10_500, 21_000], &mut [1_250, 2_500]),
            ),
        ];
        compare_with_baselines(&mut scenarios);
        SuiteReport {
            tool: "narada-bench test".to_owned(),
            environment: Environment::default(),
            settings: Settings {
                concurrency: 1,
                warmup_secs: 0.0,
                duration_secs: 1.0,
                seed: 1,
                max_tokens: 64,
                prompt_words: 8,
                mock_first_byte_latency_ms: 0.0,
                mock_chunks: 1,
                mock_chunk_delay_ms: 0.0,
                mock_response_bytes: 1,
                narada_log_level: "info".to_owned(),
                narada_pool_max_idle_per_host: 32,
            },
            scenarios,
            narada_exits: vec!["gateway exited after SIGTERM: exit status: 0".to_owned()],
        }
    }

    #[test]
    fn scenarios_are_unique_and_baselines_exist() {
        for (i, s) in SCENARIOS.iter().enumerate() {
            assert!(
                SCENARIOS[i + 1..].iter().all(|o| o.name != s.name),
                "{}",
                s.name
            );
            match s.baseline {
                None => assert_eq!(s.path, Endpoint::Direct),
                Some(base) => {
                    let base = SCENARIOS.iter().find(|o| o.name == base).expect("baseline");
                    assert_eq!(base.path, Endpoint::Direct);
                    assert_eq!(base.stream, s.stream);
                }
            }
        }
    }

    #[test]
    fn added_latency_is_the_percentile_difference() {
        let report = sample_report();
        let gateway = &report.scenarios[1];
        let latency = gateway.added_latency_ms.expect("compared");
        assert!((latency.p50 - 0.5).abs() < 1e-9);
        assert!((latency.p99 - 1.0).abs() < 1e-9);
        let ttfb = gateway.added_ttfb_ms.expect("compared");
        assert!((ttfb.p50 - 0.25).abs() < 1e-9);
        assert!(report.scenarios[0].added_latency_ms.is_none());
    }

    #[test]
    fn suite_report_json_shape() {
        let value = serde_json::to_value(sample_report()).expect("serializes");
        for field in [
            "tool",
            "environment",
            "settings",
            "scenarios",
            "narada_exits",
        ] {
            assert!(value.get(field).is_some(), "{field}");
        }
        let scenario = &value["scenarios"][1];
        assert_eq!(scenario["path"], "gateway");
        assert_eq!(scenario["baseline"], "baseline-openai-stream");
        assert!(scenario["result"]["latency_ms"]["p99"].is_number());
        assert!(scenario["added_latency_ms"]["p50"].is_number());
        assert!(scenario["added_ttfb_ms"]["p99"].is_number());
        assert!(value["environment"]["cpu_model"].is_null());
    }

    #[test]
    fn markdown_has_one_row_per_scenario() {
        let markdown = render_markdown(&sample_report());
        let rows: Vec<&str> = markdown
            .lines()
            .filter(|l| l.starts_with("| baseline-") || l.starts_with("| native-"))
            .collect();
        assert_eq!(rows.len(), 2);
        assert!(rows[1].contains("+0.50"), "{}", rows[1]);
        let header_cells = markdown
            .lines()
            .find(|l| l.starts_with("| Scenario"))
            .expect("header")
            .matches('|')
            .count();
        assert!(rows.iter().all(|r| r.matches('|').count() == header_cells));
    }

    #[test]
    fn generated_toml_quotes_values() {
        let models = Models::default();
        let toml = metered_toml(&models, Path::new("/tmp/a \"b\"/usage.jsonl"), "ab12");
        assert!(toml.contains("name = \"bench-claude\""));
        assert!(toml.contains(r#"usage_log_path = "/tmp/a \"b\"/usage.jsonl""#));
        assert!(toml.contains("sha256 = \"ab12\""));
        assert!(toml.contains("[organizations.teams.keys.limits]"));
    }
}
