//! The Prometheus metrics registry and its text exposition (format 0.0.4).
//!
//! Every series is an atomic (or, for exact costs, a mutex-guarded integer)
//! with labels from a fixed set or from configuration: route templates and
//! provider names. Nothing derived from request data becomes a label.
//!
//! Both histograms use [`DURATION_BUCKETS`], upper bounds in seconds: 5 ms,
//! 10 ms, 25 ms, 50 ms, 100 ms, 250 ms, 500 ms, 1 s, 2.5 s, 5 s, 10 s, 30 s,
//! 60 s, 120 s, and 300 s, plus `+Inf`.

use std::{
    collections::BTreeMap,
    fmt::Write as _,
    sync::{
        Arc, Mutex, PoisonError, RwLock,
        atomic::{AtomicI64, AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use crate::{
    config::StorageBackend,
    limits::{Level, Rejection},
    metering::{
        Usage,
        pricing::{Picodollars, format_usd},
    },
    providers::capabilities::Provider,
    storage::observe::Operation,
    transport::TransportError,
};

/// The `content-type` of the exposition.
pub(crate) const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// Histogram upper bounds: microseconds and the `le` label.
pub(crate) const DURATION_BUCKETS: [(u64, &str); 15] = [
    (5_000, "0.005"),
    (10_000, "0.01"),
    (25_000, "0.025"),
    (50_000, "0.05"),
    (100_000, "0.1"),
    (250_000, "0.25"),
    (500_000, "0.5"),
    (1_000_000, "1"),
    (2_500_000, "2.5"),
    (5_000_000, "5"),
    (10_000_000, "10"),
    (30_000_000, "30"),
    (60_000_000, "60"),
    (120_000_000, "120"),
    (300_000_000, "300"),
];

/// The route label of a request that matched no route.
pub(crate) const UNMATCHED: &str = "unmatched";

/// Route templates tracked per listener. Templates come from the routers,
/// so this bound is never reached in practice; later templates count as
/// [`UNMATCHED`].
const MAX_ROUTES: usize = 64;

const METHODS: [&str; 10] = [
    "GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "CONNECT", "TRACE", "OTHER",
];
const STATUS_CLASSES: [&str; 5] = ["1xx", "2xx", "3xx", "4xx", "5xx"];
const MODES: [&str; 2] = ["native", "translated"];
const RESULTS: [&str; 6] = ["2xx", "3xx", "4xx", "5xx", "transport_error", "timeout"];
const TOKEN_KINDS: [&str; 4] = ["input", "output", "cache_read", "cache_write"];
const LEVELS: [Level; 3] = [Level::Key, Level::Team, Level::Organization];
const LIMITS: [&str; 4] = [
    "rate_limited",
    "concurrency_limited",
    "budget_exceeded",
    "quota_exceeded",
];
const CLAIM_KINDS: [LimitClaimKind; 5] = [
    LimitClaimKind::Requests,
    LimitClaimKind::Tokens,
    LimitClaimKind::Concurrency,
    LimitClaimKind::Budget,
    LimitClaimKind::Quota,
];
const CLAIM_RESULTS: [LimitClaimResult; 4] = [
    LimitClaimResult::Granted,
    LimitClaimResult::Partial,
    LimitClaimResult::Exhausted,
    LimitClaimResult::Error,
];
const DENIALS: [Denial; 2] = [Denial::Route, Denial::Model];
const SINKS: [UsageSinkKind; 2] = [UsageSinkKind::File, UsageSinkKind::Database];
const WEBHOOK_RESULTS: [WebhookResult; 4] = [
    WebhookResult::Success,
    WebhookResult::Retried,
    WebhookResult::Rejected,
    WebhookResult::Failed,
];
const PLUGIN_HOOKS: [&str; 2] = ["request", "response"];
const PLUGIN_RESULTS: [PluginResult; 9] = [
    PluginResult::Allow,
    PluginResult::Deny,
    PluginResult::Replace,
    PluginResult::Trap,
    PluginResult::Fuel,
    PluginResult::Memory,
    PluginResult::Timeout,
    PluginResult::InvalidOutput,
    PluginResult::OutputTooLarge,
];

/// How a plugin call ended: its action, or its failure kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PluginResult {
    Allow,
    Deny,
    Replace,
    Trap,
    Fuel,
    Memory,
    Timeout,
    InvalidOutput,
    OutputTooLarge,
}

impl PluginResult {
    /// The `result` label value, also logged as the failure kind.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Allow => "allow",
            Self::Deny => "deny",
            Self::Replace => "replace",
            Self::Trap => "trap",
            Self::Fuel => "fuel",
            Self::Memory => "memory",
            Self::Timeout => "timeout",
            Self::InvalidOutput => "invalid_output",
            Self::OutputTooLarge => "output_too_large",
        }
    }
}

/// The call counters of one configured plugin, by hook and result.
pub(crate) struct PluginCalls {
    name: Arc<str>,
    /// Whether the plugin declares the request and the response hook.
    hooks: [bool; PLUGIN_HOOKS.len()],
    calls: [[AtomicU64; PLUGIN_RESULTS.len()]; PLUGIN_HOOKS.len()],
}

impl PluginCalls {
    #[cfg_attr(not(feature = "wasm"), allow(dead_code))]
    /// Counts one call of the request (`response == false`) or response hook.
    pub(crate) fn count(&self, response: bool, result: PluginResult) {
        self.calls[usize::from(response)][result as usize].fetch_add(1, Ordering::Relaxed);
    }
}
const BACKENDS: [StorageBackend; 2] = [StorageBackend::Sqlite, StorageBackend::Postgres];

fn backend_index(backend: StorageBackend) -> usize {
    match backend {
        StorageBackend::Sqlite => 0,
        StorageBackend::Postgres => 1,
    }
}

fn backend_name(backend: StorageBackend) -> &'static str {
    match backend {
        StorageBackend::Sqlite => "sqlite",
        StorageBackend::Postgres => "postgres",
    }
}

/// What made a node reload its catalog.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReloadTrigger {
    /// A `NOTIFY narada_catalog` from another node.
    Notify,
    /// The periodic version poll (also used after the listener reconnects).
    Poll,
}

impl ReloadTrigger {
    const ALL: [Self; 2] = [Self::Notify, Self::Poll];

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Notify => "notify",
            Self::Poll => "poll",
        }
    }
}

/// The listener that served a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Listener {
    Inference,
    Admin,
}

impl Listener {
    const ALL: [Self; 2] = [Self::Inference, Self::Admin];

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Inference => "inference",
            Self::Admin => "admin",
        }
    }

    fn index(self) -> usize {
        self as usize
    }
}

/// Why an authenticated request was denied.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Denial {
    Route,
    Model,
}

impl Denial {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Route => "route",
            Self::Model => "model",
        }
    }
}

/// A shared limit a node claims from the cluster's limit store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LimitClaimKind {
    Requests,
    Tokens,
    Concurrency,
    Budget,
    Quota,
}

impl LimitClaimKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Requests => "requests",
            Self::Tokens => "tokens",
            Self::Concurrency => "concurrency",
            Self::Budget => "budget",
            Self::Quota => "quota",
        }
    }
}

/// How a claim on the shared limit store ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LimitClaimResult {
    /// Everything asked for was granted.
    Granted,
    /// Less than asked for, but something, was granted.
    Partial,
    /// Nothing was granted: the limit is used up.
    Exhausted,
    /// The store could not be reached or failed.
    Error,
}

impl LimitClaimResult {
    fn as_str(self) -> &'static str {
        match self {
            Self::Granted => "granted",
            Self::Partial => "partial",
            Self::Exhausted => "exhausted",
            Self::Error => "error",
        }
    }
}

/// A destination whose usage events can be dropped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum UsageSinkKind {
    File,
    Database,
}

impl UsageSinkKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::File => "file",
            Self::Database => "database",
        }
    }
}

/// How a webhook delivery attempt ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WebhookResult {
    /// The receiver answered `2xx`.
    Success,
    /// The attempt failed and the batch will be sent again.
    Retried,
    /// The receiver answered a permanent `4xx`; the batch was dropped.
    Rejected,
    /// Retries ran out (or shutdown's deadline came); the batch was dropped.
    Failed,
}

impl WebhookResult {
    fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Retried => "retried",
            Self::Rejected => "rejected",
            Self::Failed => "failed",
        }
    }
}

/// The counters of one configured webhook.
#[derive(Default)]
pub(crate) struct WebhookCounters {
    deliveries: [AtomicU64; WEBHOOK_RESULTS.len()],
    dropped: AtomicU64,
}

impl WebhookCounters {
    pub(crate) fn delivery(&self, result: WebhookResult) {
        self.deliveries[result as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// Counts events dropped from the queue or with a failed batch.
    pub(crate) fn dropped(&self, events: usize) {
        self.dropped
            .fetch_add(u64::try_from(events).unwrap_or(u64::MAX), Ordering::Relaxed);
    }
}

/// How an upstream attempt ended, as far as its response headers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AttemptResult {
    /// Response headers arrived with this status.
    Status(u16),
    Transport(TransportError),
}

impl AttemptResult {
    fn index(self) -> usize {
        match self {
            // A final status is at least 200; classes beyond 5xx count as 5xx.
            Self::Status(status) => usize::from(status / 100).clamp(2, 5) - 2,
            Self::Transport(TransportError::Connect | TransportError::Protocol) => 4,
            Self::Transport(TransportError::Timeout) => 5,
        }
    }

    /// The `result` label value.
    pub(crate) fn as_str(self) -> &'static str {
        RESULTS[self.index()]
    }
}

fn mode_index(mode: &str) -> usize {
    usize::from(mode == "translated")
}

fn level_index(level: Level) -> usize {
    match level {
        Level::Key => 0,
        Level::Team => 1,
        Level::Organization => 2,
    }
}

fn limit_index(rejection: Rejection) -> usize {
    match rejection {
        Rejection::RateLimited { .. } => 0,
        Rejection::ConcurrencyLimited => 1,
        Rejection::BudgetExceeded { .. } => 2,
        Rejection::QuotaExceeded { .. } => 3,
    }
}

fn status_class_index(status: u16) -> usize {
    usize::from(status / 100).clamp(1, 5) - 1
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A histogram over [`DURATION_BUCKETS`].
#[derive(Default)]
struct Histogram {
    /// Observations per bucket, not cumulative; the last is `+Inf` only.
    buckets: [AtomicU64; DURATION_BUCKETS.len() + 1],
    sum_micros: AtomicU64,
    count: AtomicU64,
}

impl Histogram {
    fn observe(&self, duration: Duration) {
        let micros = u64::try_from(duration.as_micros()).unwrap_or(u64::MAX);
        let index = DURATION_BUCKETS
            .iter()
            .position(|(bound, _)| micros <= *bound)
            .unwrap_or(DURATION_BUCKETS.len());
        self.buckets[index].fetch_add(1, Ordering::Relaxed);
        self.sum_micros.fetch_add(micros, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
    }

    fn render(&self, out: &mut String, name: &str, labels: &str) {
        let separator = if labels.is_empty() { "" } else { "," };
        let mut cumulative = 0u64;
        for (index, (_, le)) in DURATION_BUCKETS.iter().enumerate() {
            cumulative = cumulative.saturating_add(self.buckets[index].load(Ordering::Relaxed));
            let _ = writeln!(
                out,
                "{name}_bucket{{{labels}{separator}le=\"{le}\"}} {cumulative}"
            );
        }
        // `+Inf` equals the count, read once so the two agree.
        let count = self.count.load(Ordering::Relaxed);
        let _ = writeln!(
            out,
            "{name}_bucket{{{labels}{separator}le=\"+Inf\"}} {}",
            count.max(cumulative)
        );
        let sum = self.sum_micros.load(Ordering::Relaxed);
        let braces = if labels.is_empty() {
            String::new()
        } else {
            format!("{{{labels}}}")
        };
        let _ = writeln!(
            out,
            "{name}_sum{braces} {}.{:06}",
            sum / 1_000_000,
            sum % 1_000_000
        );
        let _ = writeln!(out, "{name}_count{braces} {}", count.max(cumulative));
    }
}

/// The request series of one route template on one listener.
#[derive(Default)]
struct RouteSeries {
    /// By method and status class.
    requests: [[AtomicU64; STATUS_CLASSES.len()]; METHODS.len()],
    duration: Histogram,
}

/// The route templates seen on one listener, in label order.
#[derive(Default)]
struct Routes(RwLock<BTreeMap<Arc<str>, Arc<RouteSeries>>>);

impl Routes {
    fn series(&self, route: &str) -> Arc<RouteSeries> {
        {
            let routes = self.0.read().unwrap_or_else(PoisonError::into_inner);
            if let Some(series) = routes.get(route) {
                return Arc::clone(series);
            }
        }
        let mut routes = self.0.write().unwrap_or_else(PoisonError::into_inner);
        let route = if routes.len() >= MAX_ROUTES && !routes.contains_key(route) {
            UNMATCHED
        } else {
            route
        };
        Arc::clone(routes.entry(Arc::from(route)).or_default())
    }

    fn snapshot(&self) -> Vec<(Arc<str>, Arc<RouteSeries>)> {
        let routes = self.0.read().unwrap_or_else(PoisonError::into_inner);
        routes
            .iter()
            .map(|(route, series)| (Arc::clone(route), Arc::clone(series)))
            .collect()
    }
}

/// The metrics registry. Shared as an `Arc` by both listeners and every
/// instrumented component.
pub(crate) struct Metrics {
    started: Instant,
    start_time: Duration,
    routes: [Routes; 2],
    in_flight: [AtomicI64; 2],
    /// The configured providers, built-ins first; they index the
    /// per-provider series.
    providers: Vec<Provider>,
    upstream_attempts: Vec<[[AtomicU64; RESULTS.len()]; MODES.len()]>,
    upstream_headers: Vec<Histogram>,
    tokens: Vec<[AtomicU64; TOKEN_KINDS.len()]>,
    /// Exact costs, in picodollars.
    cost: Vec<Mutex<Picodollars>>,
    limit_rejections: [[AtomicU64; LIMITS.len()]; LEVELS.len()],
    limit_claims: [[AtomicU64; CLAIM_RESULTS.len()]; CLAIM_KINDS.len()],
    auth_failures: [AtomicU64; 2],
    permission_denials: [AtomicU64; DENIALS.len()],
    usage_drops: [AtomicU64; SINKS.len()],
    catalog_swaps: AtomicU64,
    /// Configured webhooks by name, registered at startup.
    webhooks: Mutex<BTreeMap<Arc<str>, Arc<WebhookCounters>>>,
    /// Configured plugins, in configuration order; rendered when nonempty.
    plugins: RwLock<Vec<Arc<PluginCalls>>>,
    storage_errors: [[AtomicU64; Operation::ALL.len()]; BACKENDS.len()],
    cluster_nodes: AtomicU64,
    catalog_reloads: [AtomicU64; ReloadTrigger::ALL.len()],
    cache_lookups: [AtomicU64; 2],
}

impl std::fmt::Debug for Metrics {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("Metrics").finish_non_exhaustive()
    }
}

impl Default for Metrics {
    /// A registry for the built-in providers.
    fn default() -> Self {
        Self::new(Provider::BUILT_IN)
    }
}

impl Metrics {
    /// A registry with series for each of `providers`, in order.
    pub(crate) fn new(providers: impl IntoIterator<Item = Provider>) -> Self {
        let providers: Vec<Provider> = providers.into_iter().collect();
        Self {
            started: Instant::now(),
            start_time: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default(),
            routes: Default::default(),
            in_flight: Default::default(),
            upstream_attempts: series_of(providers.len()),
            upstream_headers: series_of(providers.len()),
            tokens: series_of(providers.len()),
            cost: series_of(providers.len()),
            limit_rejections: Default::default(),
            limit_claims: Default::default(),
            auth_failures: Default::default(),
            permission_denials: Default::default(),
            usage_drops: Default::default(),
            catalog_swaps: AtomicU64::new(0),
            providers,
            webhooks: Mutex::default(),
            plugins: RwLock::default(),
            storage_errors: Default::default(),
            cluster_nodes: AtomicU64::new(0),
            catalog_reloads: Default::default(),
            cache_lookups: Default::default(),
        }
    }

    fn provider_index(&self, provider: Provider) -> Option<usize> {
        self.providers.iter().position(|known| *known == provider)
    }
}

fn series_of<T: Default>(len: usize) -> Vec<T> {
    std::iter::repeat_with(T::default).take(len).collect()
}

/// Tracks one HTTP request from its start until its response body ends or
/// is dropped. Counts the request, with its status, when dropped.
pub(crate) struct RequestGuard {
    metrics: Arc<Metrics>,
    listener: Listener,
    method: usize,
    series: Arc<RouteSeries>,
    started: Instant,
    status: Option<u16>,
}

impl RequestGuard {
    /// Records the response status; a request dropped before it has a
    /// response is not counted.
    pub(crate) fn set_status(&mut self, status: u16) {
        self.status = Some(status);
    }
}

impl Drop for RequestGuard {
    fn drop(&mut self) {
        self.metrics.in_flight[self.listener.index()].fetch_sub(1, Ordering::Relaxed);
        if let Some(status) = self.status {
            self.series.requests[self.method][status_class_index(status)]
                .fetch_add(1, Ordering::Relaxed);
            self.series.duration.observe(self.started.elapsed());
        }
    }
}

impl Metrics {
    /// Time since the registry was created, at server start.
    pub(crate) fn uptime(&self) -> Duration {
        self.started.elapsed()
    }

    /// Starts tracking a request. `method` is a fixed method name (others
    /// are `OTHER`); `route` is the matched route template, if any.
    pub(crate) fn start_request(
        self: &Arc<Self>,
        listener: Listener,
        method: &str,
        route: Option<&str>,
    ) -> RequestGuard {
        self.in_flight[listener.index()].fetch_add(1, Ordering::Relaxed);
        let method = METHODS
            .iter()
            .position(|known| *known == method)
            .unwrap_or(METHODS.len() - 1);
        RequestGuard {
            metrics: Arc::clone(self),
            listener,
            method,
            series: self.routes[listener.index()].series(route.unwrap_or(UNMATCHED)),
            started: Instant::now(),
            status: None,
        }
    }

    /// Counts an upstream attempt; `headers` is the time to its response
    /// headers, when they arrived.
    pub(crate) fn upstream_attempt(
        &self,
        provider: Provider,
        mode: &str,
        result: AttemptResult,
        headers: Option<Duration>,
    ) {
        let Some(provider) = self.provider_index(provider) else {
            return;
        };
        self.upstream_attempts[provider][mode_index(mode)][result.index()]
            .fetch_add(1, Ordering::Relaxed);
        if let Some(headers) = headers {
            self.upstream_headers[provider].observe(headers);
        }
    }

    /// Adds one attempt's metered usage and cost.
    pub(crate) fn usage(
        &self,
        provider: Provider,
        usage: Option<&Usage>,
        cost: Option<Picodollars>,
    ) {
        let Some(provider) = self.provider_index(provider) else {
            return;
        };
        if let Some(usage) = usage {
            for (counter, tokens) in self.tokens[provider].iter().zip([
                usage.input_tokens,
                usage.output_tokens,
                usage.cache_read_tokens,
                usage.cache_write_tokens,
            ]) {
                counter.fetch_add(tokens, Ordering::Relaxed);
            }
        }
        if let Some(cost) = cost {
            let mut total = lock(&self.cost[provider]);
            *total = total.saturating_add(cost);
        }
    }

    pub(crate) fn limit_rejected(&self, level: Level, rejection: Rejection) {
        self.limit_rejections[level_index(level)][limit_index(rejection)]
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Counts one claim on the cluster's shared limit store.
    pub(crate) fn limit_claim(&self, kind: LimitClaimKind, result: LimitClaimResult) {
        self.limit_claims[kind as usize][result as usize].fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn auth_failed(&self, listener: Listener) {
        self.auth_failures[listener.index()].fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn permission_denied(&self, reason: Denial) {
        self.permission_denials[reason as usize].fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn usage_event_dropped(&self, sink: UsageSinkKind) {
        self.usage_drops[sink as usize].fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn catalog_swapped(&self) {
        self.catalog_swaps.fetch_add(1, Ordering::Relaxed);
    }

    /// The counters of the webhook `name` (a configured name), registering
    /// it on first use.
    pub(crate) fn webhook(&self, name: &str) -> Arc<WebhookCounters> {
        Arc::clone(lock(&self.webhooks).entry(Arc::from(name)).or_default())
    }

    #[cfg_attr(not(feature = "wasm"), allow(dead_code))]
    /// Registers a configured plugin's call counters, which start at zero
    /// for each declared hook. Plugin names come from configuration.
    pub(crate) fn register_plugin(
        &self,
        name: &str,
        request: bool,
        response: bool,
    ) -> Arc<PluginCalls> {
        let calls = Arc::new(PluginCalls {
            name: Arc::from(name),
            hooks: [request, response],
            calls: Default::default(),
        });
        self.plugins
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .push(Arc::clone(&calls));
        calls
    }

    /// Counts a failed database operation.
    pub(crate) fn storage_error(&self, backend: StorageBackend, operation: Operation) {
        self.storage_errors[backend_index(backend)][operation.index()]
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Sets the number of live cluster nodes seen by the last heartbeat.
    pub(crate) fn set_cluster_nodes(&self, nodes: u64) {
        self.cluster_nodes.store(nodes, Ordering::Relaxed);
    }

    /// Counts a catalog reloaded from the database.
    pub(crate) fn catalog_reloaded(&self, trigger: ReloadTrigger) {
        self.catalog_reloads[trigger as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// Counts a deterministic response cache lookup (`hit` or `miss`).
    pub(crate) fn cache_lookup(&self, hit: bool) {
        self.cache_lookups[usize::from(hit)].fetch_add(1, Ordering::Relaxed);
    }

    /// Renders every metric. `open_breakers` counts the open circuit
    /// breakers of a provider, read from the live snapshot at scrape time.
    pub(crate) fn render(&self, open_breakers: impl Fn(Provider) -> usize) -> String {
        let mut out = String::with_capacity(16 * 1024);
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);

        family(
            &mut out,
            "narada_build_info",
            "gauge",
            "Narada build information; always 1.",
        );
        sample(
            &mut out,
            "narada_build_info",
            &[("version", env!("CARGO_PKG_VERSION"))],
            1,
        );

        family(
            &mut out,
            "process_start_time_seconds",
            "gauge",
            "Start time of the process since the Unix epoch, in seconds.",
        );
        let _ = writeln!(
            out,
            "process_start_time_seconds {}.{:03}",
            self.start_time.as_secs(),
            self.start_time.subsec_millis()
        );

        let routes: Vec<_> = Listener::ALL
            .iter()
            .map(|listener| (listener, self.routes[listener.index()].snapshot()))
            .collect();
        family(
            &mut out,
            "narada_http_requests_total",
            "counter",
            "HTTP requests completed, by listener, route template, method, and status class.",
        );
        for (listener, series) in &routes {
            for (route, series) in series {
                for (method, by_class) in METHODS.iter().zip(&series.requests) {
                    for (class, counter) in STATUS_CLASSES.iter().zip(by_class) {
                        let value = load(counter);
                        if value > 0 {
                            sample(
                                &mut out,
                                "narada_http_requests_total",
                                &[
                                    ("listener", listener.as_str()),
                                    ("route", route),
                                    ("method", method),
                                    ("status_class", class),
                                ],
                                value,
                            );
                        }
                    }
                }
            }
        }

        family(
            &mut out,
            "narada_http_request_duration_seconds",
            "histogram",
            "HTTP request duration until the response body ends, in seconds.",
        );
        for (listener, series) in &routes {
            for (route, series) in series {
                series.duration.render(
                    &mut out,
                    "narada_http_request_duration_seconds",
                    &labels(&[("listener", listener.as_str()), ("route", route)]),
                );
            }
        }

        family(
            &mut out,
            "narada_http_requests_in_flight",
            "gauge",
            "HTTP requests whose response has not ended, by listener.",
        );
        for listener in Listener::ALL {
            let value = self.in_flight[listener.index()]
                .load(Ordering::Relaxed)
                .max(0);
            sample(
                &mut out,
                "narada_http_requests_in_flight",
                &[("listener", listener.as_str())],
                value.unsigned_abs(),
            );
        }

        family(
            &mut out,
            "narada_upstream_attempts_total",
            "counter",
            "Upstream attempts, by provider, mode, and result.",
        );
        for (provider, by_mode) in self.providers.iter().zip(&self.upstream_attempts) {
            for (mode, by_result) in MODES.iter().zip(by_mode) {
                for (result, counter) in RESULTS.iter().zip(by_result) {
                    sample(
                        &mut out,
                        "narada_upstream_attempts_total",
                        &[
                            ("provider", provider.name()),
                            ("mode", mode),
                            ("result", result),
                        ],
                        load(counter),
                    );
                }
            }
        }

        family(
            &mut out,
            "narada_upstream_response_header_seconds",
            "histogram",
            "Time from sending an upstream request to its response headers, in seconds.",
        );
        for (provider, histogram) in self.providers.iter().zip(&self.upstream_headers) {
            histogram.render(
                &mut out,
                "narada_upstream_response_header_seconds",
                &labels(&[("provider", provider.name())]),
            );
        }

        family(
            &mut out,
            "narada_tokens_total",
            "counter",
            "Metered tokens, by provider and kind.",
        );
        for (provider, by_kind) in self.providers.iter().zip(&self.tokens) {
            for (kind, counter) in TOKEN_KINDS.iter().zip(by_kind) {
                sample(
                    &mut out,
                    "narada_tokens_total",
                    &[("provider", provider.name()), ("kind", kind)],
                    load(counter),
                );
            }
        }

        family(
            &mut out,
            "narada_cost_usd_total",
            "counter",
            "Metered cost in US dollars, by provider.",
        );
        for (provider, cost) in self.providers.iter().zip(&self.cost) {
            let cost = *lock(cost);
            let _ = writeln!(
                out,
                "narada_cost_usd_total{{{}}} {}",
                labels(&[("provider", provider.name())]),
                format_usd(cost)
            );
        }

        family(
            &mut out,
            "narada_limit_rejections_total",
            "counter",
            "Requests rejected by limits, by level and limit.",
        );
        for (level, by_limit) in LEVELS.iter().zip(&self.limit_rejections) {
            for (limit, counter) in LIMITS.iter().zip(by_limit) {
                sample(
                    &mut out,
                    "narada_limit_rejections_total",
                    &[("level", level.as_str()), ("limit", limit)],
                    load(counter),
                );
            }
        }

        family(
            &mut out,
            "narada_limit_claims_total",
            "counter",
            "Claims on the cluster's shared limit store, by kind and result.",
        );
        for (kind, by_result) in CLAIM_KINDS.iter().zip(&self.limit_claims) {
            for (result, counter) in CLAIM_RESULTS.iter().zip(by_result) {
                sample(
                    &mut out,
                    "narada_limit_claims_total",
                    &[("kind", kind.as_str()), ("result", result.as_str())],
                    load(counter),
                );
            }
        }

        family(
            &mut out,
            "narada_auth_failures_total",
            "counter",
            "Requests with a missing or invalid key, by listener.",
        );
        for listener in Listener::ALL {
            sample(
                &mut out,
                "narada_auth_failures_total",
                &[("listener", listener.as_str())],
                load(&self.auth_failures[listener.index()]),
            );
        }

        family(
            &mut out,
            "narada_permission_denials_total",
            "counter",
            "Authenticated requests denied by key policy, by reason.",
        );
        for reason in DENIALS {
            sample(
                &mut out,
                "narada_permission_denials_total",
                &[("reason", reason.as_str())],
                load(&self.permission_denials[reason as usize]),
            );
        }

        family(
            &mut out,
            "narada_circuit_breakers_open",
            "gauge",
            "Open deployment circuit breakers, by provider.",
        );
        for &provider in &self.providers {
            sample(
                &mut out,
                "narada_circuit_breakers_open",
                &[("provider", provider.name())],
                u64::try_from(open_breakers(provider)).unwrap_or(u64::MAX),
            );
        }

        family(
            &mut out,
            "narada_usage_events_dropped_total",
            "counter",
            "Usage events dropped because a sink's queue was full, by sink.",
        );
        for sink in SINKS {
            sample(
                &mut out,
                "narada_usage_events_dropped_total",
                &[("sink", sink.as_str())],
                load(&self.usage_drops[sink as usize]),
            );
        }

        family(
            &mut out,
            "narada_catalog_swaps_total",
            "counter",
            "Live catalog snapshots swapped in by management changes.",
        );
        let _ = writeln!(
            out,
            "narada_catalog_swaps_total {}",
            load(&self.catalog_swaps)
        );

        let webhooks: Vec<_> = lock(&self.webhooks)
            .iter()
            .map(|(name, counters)| (Arc::clone(name), Arc::clone(counters)))
            .collect();
        if !webhooks.is_empty() {
            family(
                &mut out,
                "narada_webhook_deliveries_total",
                "counter",
                "Webhook delivery attempts, by webhook and result.",
            );
            for (name, counters) in &webhooks {
                for result in WEBHOOK_RESULTS {
                    sample(
                        &mut out,
                        "narada_webhook_deliveries_total",
                        &[("webhook", name), ("result", result.as_str())],
                        load(&counters.deliveries[result as usize]),
                    );
                }
            }
            family(
                &mut out,
                "narada_webhook_events_dropped_total",
                "counter",
                "Webhook events dropped from a full queue or with a failed batch, by webhook.",
            );
            for (name, counters) in &webhooks {
                sample(
                    &mut out,
                    "narada_webhook_events_dropped_total",
                    &[("webhook", name)],
                    load(&counters.dropped),
                );
            }
        }
        let plugins = self
            .plugins
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if !plugins.is_empty() {
            family(
                &mut out,
                "narada_plugin_calls_total",
                "counter",
                "WebAssembly plugin calls, by plugin, hook, and result.",
            );
            for plugin in &plugins {
                for (hook, by_result) in PLUGIN_HOOKS.iter().zip(&plugin.calls) {
                    if !plugin.hooks[usize::from(*hook == "response")] {
                        continue;
                    }
                    for (result, counter) in PLUGIN_RESULTS.iter().zip(by_result) {
                        sample(
                            &mut out,
                            "narada_plugin_calls_total",
                            &[
                                ("plugin", &plugin.name),
                                ("hook", hook),
                                ("result", result.as_str()),
                            ],
                            load(counter),
                        );
                    }
                }
            }
        }
        let cache_misses = load(&self.cache_lookups[0]);
        let cache_hits = load(&self.cache_lookups[1]);
        if cache_misses > 0 || cache_hits > 0 {
            family(
                &mut out,
                "narada_cache_lookups_total",
                "counter",
                "Deterministic response cache lookups, by result.",
            );
            sample(
                &mut out,
                "narada_cache_lookups_total",
                &[("result", "hit")],
                cache_hits,
            );
            sample(
                &mut out,
                "narada_cache_lookups_total",
                &[("result", "miss")],
                cache_misses,
            );
        }

        family(
            &mut out,
            "narada_storage_errors_total",
            "counter",
            "Failed database operations, by backend and operation.",
        );
        for backend in BACKENDS {
            for operation in Operation::ALL {
                sample(
                    &mut out,
                    "narada_storage_errors_total",
                    &[
                        ("backend", backend_name(backend)),
                        ("operation", operation.as_str()),
                    ],
                    load(&self.storage_errors[backend_index(backend)][operation.index()]),
                );
            }
        }

        family(
            &mut out,
            "narada_cluster_nodes",
            "gauge",
            "Live cluster nodes seen by this node's last heartbeat; 0 without a cluster.",
        );
        let _ = writeln!(out, "narada_cluster_nodes {}", load(&self.cluster_nodes));

        family(
            &mut out,
            "narada_catalog_reloads_total",
            "counter",
            "Catalogs reloaded from the database after another node changed it, by trigger.",
        );
        for trigger in ReloadTrigger::ALL {
            sample(
                &mut out,
                "narada_catalog_reloads_total",
                &[("trigger", trigger.as_str())],
                load(&self.catalog_reloads[trigger as usize]),
            );
        }
        out
    }
}

fn family(out: &mut String, name: &str, kind: &str, help: &str) {
    let _ = writeln!(out, "# HELP {name} {}", escape_help(help));
    let _ = writeln!(out, "# TYPE {name} {kind}");
}

fn sample(out: &mut String, name: &str, pairs: &[(&str, &str)], value: u64) {
    let _ = writeln!(out, "{name}{{{}}} {value}", labels(pairs));
}

fn labels(pairs: &[(&str, &str)]) -> String {
    let mut out = String::new();
    for (index, (name, value)) in pairs.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        let _ = write!(out, "{name}=\"{}\"", escape_label(value));
    }
    out
}

/// Escapes a label value: backslash, double quote, and line feed.
pub(crate) fn escape_label(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for character in value.chars() {
        match character {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            other => out.push(other),
        }
    }
    out
}

/// Escapes `HELP` text: backslash and line feed.
fn escape_help(value: &str) -> String {
    value.replace('\\', "\\\\").replace('\n', "\\n")
}

/// The value of the sample line `series` (name and labels) in `text`.
#[cfg(test)]
pub(crate) fn value(text: &str, series: &str) -> Option<String> {
    text.lines().find_map(|line| {
        line.strip_prefix(series)
            .and_then(|rest| rest.strip_prefix(' '))
            .map(str::to_owned)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn render(metrics: &Metrics) -> String {
        metrics.render(|_| 0)
    }

    #[test]
    fn label_values_and_help_are_escaped() {
        assert_eq!(escape_label(r#"a\b"c"#), r#"a\\b\"c"#);
        assert_eq!(escape_label("line\nbreak"), "line\\nbreak");
        assert_eq!(escape_label("/v1/{model}"), "/v1/{model}");
        assert_eq!(escape_help("a\\b\nc\"d"), "a\\\\b\\nc\"d");

        let metrics = Arc::new(Metrics::default());
        let mut guard = metrics.start_request(Listener::Admin, "GET", Some("/odd\"\\\n"));
        guard.set_status(200);
        drop(guard);
        let text = render(&metrics);
        assert!(
            text.contains(
                r#"narada_http_requests_total{listener="admin",route="/odd\"\\\n",method="GET",status_class="2xx"} 1"#
            ),
            "{text}"
        );
    }

    #[test]
    fn every_family_has_help_and_type_lines_and_valid_samples() {
        let metrics = Metrics::default();
        let text = render(&metrics);
        let mut families = Vec::new();
        let mut lines = text.lines().peekable();
        while let Some(line) = lines.next() {
            if let Some(help) = line.strip_prefix("# HELP ") {
                let name = help.split(' ').next().unwrap();
                let kind = lines.next().unwrap();
                assert!(kind.starts_with(&format!("# TYPE {name} ")), "{kind}");
                families.push(name.to_owned());
                continue;
            }
            assert!(!line.starts_with('#'), "{line}");
            // `name{labels} value` or `name value`, with a numeric value.
            let (series, value) = line.rsplit_once(' ').unwrap();
            assert!(value.parse::<f64>().is_ok(), "{line}");
            let name = series.split('{').next().unwrap();
            assert!(
                families
                    .iter()
                    .any(|family| name.starts_with(family.as_str())),
                "{line}"
            );
        }
        assert_eq!(
            families,
            [
                "narada_build_info",
                "process_start_time_seconds",
                "narada_http_requests_total",
                "narada_http_request_duration_seconds",
                "narada_http_requests_in_flight",
                "narada_upstream_attempts_total",
                "narada_upstream_response_header_seconds",
                "narada_tokens_total",
                "narada_cost_usd_total",
                "narada_limit_rejections_total",
                "narada_limit_claims_total",
                "narada_auth_failures_total",
                "narada_permission_denials_total",
                "narada_circuit_breakers_open",
                "narada_usage_events_dropped_total",
                "narada_catalog_swaps_total",
                "narada_storage_errors_total",
                "narada_cluster_nodes",
                "narada_catalog_reloads_total",
            ]
        );
        assert!(text.ends_with('\n'));
        assert_eq!(
            value(
                &text,
                &format!(
                    "narada_build_info{{version=\"{}\"}}",
                    env!("CARGO_PKG_VERSION")
                )
            )
            .as_deref(),
            Some("1")
        );
    }

    #[test]
    fn webhook_families_appear_once_webhooks_are_registered() {
        let metrics = Metrics::default();
        let counters = metrics.webhook("billing");
        assert!(Arc::ptr_eq(&counters, &metrics.webhook("billing")));
        counters.delivery(WebhookResult::Success);
        counters.delivery(WebhookResult::Retried);
        counters.delivery(WebhookResult::Retried);
        counters.dropped(3);
        let text = render(&metrics);
        for (series, expected) in [
            (
                r#"narada_webhook_deliveries_total{webhook="billing",result="success"}"#,
                "1",
            ),
            (
                r#"narada_webhook_deliveries_total{webhook="billing",result="retried"}"#,
                "2",
            ),
            (
                r#"narada_webhook_deliveries_total{webhook="billing",result="rejected"}"#,
                "0",
            ),
            (
                r#"narada_webhook_deliveries_total{webhook="billing",result="failed"}"#,
                "0",
            ),
            (
                r#"narada_webhook_events_dropped_total{webhook="billing"}"#,
                "3",
            ),
        ] {
            assert_eq!(value(&text, series).as_deref(), Some(expected), "{series}");
        }
        assert_eq!(text.matches("# TYPE narada_webhook_").count(), 2);
        assert!(!render(&Metrics::default()).contains("narada_webhook_"));
    }

    #[test]
    fn requests_count_by_status_class_and_track_in_flight() {
        let metrics = Arc::new(Metrics::default());
        let mut ok = metrics.start_request(Listener::Inference, "POST", Some("/v1/messages"));
        let mut missing = metrics.start_request(Listener::Inference, "BREW", None);
        let cancelled = metrics.start_request(Listener::Admin, "GET", Some("/metrics"));
        let text = render(&metrics);
        assert_eq!(
            value(
                &text,
                r#"narada_http_requests_in_flight{listener="inference"}"#
            )
            .as_deref(),
            Some("2")
        );
        assert_eq!(
            value(&text, r#"narada_http_requests_in_flight{listener="admin"}"#).as_deref(),
            Some("1")
        );
        ok.set_status(201);
        missing.set_status(404);
        drop((ok, missing, cancelled));

        let text = render(&metrics);
        for (series, expected) in [
            (
                r#"narada_http_requests_total{listener="inference",route="/v1/messages",method="POST",status_class="2xx"}"#,
                Some("1"),
            ),
            (
                r#"narada_http_requests_total{listener="inference",route="unmatched",method="OTHER",status_class="4xx"}"#,
                Some("1"),
            ),
            // A request dropped before its response is not counted.
            (
                r#"narada_http_requests_total{listener="admin",route="/metrics",method="GET",status_class="2xx"}"#,
                None,
            ),
            (
                r#"narada_http_request_duration_seconds_count{listener="inference",route="/v1/messages"}"#,
                Some("1"),
            ),
            (
                r#"narada_http_request_duration_seconds_bucket{listener="inference",route="/v1/messages",le="+Inf"}"#,
                Some("1"),
            ),
            (
                r#"narada_http_requests_in_flight{listener="inference"}"#,
                Some("0"),
            ),
            (
                r#"narada_http_requests_in_flight{listener="admin"}"#,
                Some("0"),
            ),
        ] {
            assert_eq!(
                value(&text, series).as_deref(),
                expected,
                "{series}\n{text}"
            );
        }
    }

    #[test]
    fn histograms_are_cumulative_with_fixed_buckets() {
        let metrics = Metrics::default();
        for millis in [1, 5, 7, 400, 400_000] {
            metrics.upstream_attempt(
                Provider::OpenAi,
                "native",
                AttemptResult::Status(200),
                Some(Duration::from_millis(millis)),
            );
        }
        let text = render(&metrics);
        let bucket = |le: &str| {
            value(
                &text,
                &format!(
                    "narada_upstream_response_header_seconds_bucket{{provider=\"openai\",le=\"{le}\"}}"
                ),
            )
        };
        assert_eq!(bucket("0.005").as_deref(), Some("2"));
        assert_eq!(bucket("0.01").as_deref(), Some("3"));
        assert_eq!(bucket("0.25").as_deref(), Some("3"));
        assert_eq!(bucket("0.5").as_deref(), Some("4"));
        assert_eq!(bucket("300").as_deref(), Some("4"));
        assert_eq!(bucket("+Inf").as_deref(), Some("5"));
        assert_eq!(
            value(
                &text,
                r#"narada_upstream_response_header_seconds_sum{provider="openai"}"#
            )
            .as_deref(),
            Some("400.413000")
        );
        assert_eq!(
            value(
                &text,
                r#"narada_upstream_response_header_seconds_count{provider="anthropic"}"#
            )
            .as_deref(),
            Some("0")
        );
        let les: Vec<_> = text
            .lines()
            .filter(|line| {
                line.starts_with(
                    "narada_upstream_response_header_seconds_bucket{provider=\"openai\"",
                )
            })
            .map(|line| {
                line.split("le=\"")
                    .nth(1)
                    .unwrap()
                    .split('"')
                    .next()
                    .unwrap()
            })
            .collect();
        let mut expected: Vec<_> = DURATION_BUCKETS.iter().map(|(_, le)| *le).collect();
        expected.push("+Inf");
        assert_eq!(les, expected);
    }

    #[test]
    fn upstream_results_tokens_and_costs_use_fixed_labels() {
        let metrics = Metrics::default();
        for (result, mode) in [
            (AttemptResult::Status(200), "native"),
            (AttemptResult::Status(429), "translated"),
            (AttemptResult::Status(503), "native"),
            (AttemptResult::Transport(TransportError::Connect), "native"),
            (AttemptResult::Transport(TransportError::Protocol), "native"),
            (AttemptResult::Transport(TransportError::Timeout), "native"),
        ] {
            metrics.upstream_attempt(Provider::Anthropic, mode, result, None);
        }
        let usage = Usage {
            input_tokens: 10,
            output_tokens: 5,
            cache_read_tokens: 2,
            cache_write_tokens: 1,
        };
        // 0.000001 + 0.123456789012 USD, summed exactly in picodollars.
        metrics.usage(Provider::OpenAi, Some(&usage), Some(1_000_000));
        metrics.usage(Provider::OpenAi, Some(&usage), Some(123_456_789_012));
        metrics.usage(Provider::Anthropic, None, None);
        let text = render(&metrics);
        for (series, expected) in [
            (
                r#"narada_upstream_attempts_total{provider="anthropic",mode="native",result="2xx"}"#,
                "1",
            ),
            (
                r#"narada_upstream_attempts_total{provider="anthropic",mode="translated",result="4xx"}"#,
                "1",
            ),
            (
                r#"narada_upstream_attempts_total{provider="anthropic",mode="native",result="5xx"}"#,
                "1",
            ),
            (
                r#"narada_upstream_attempts_total{provider="anthropic",mode="native",result="transport_error"}"#,
                "2",
            ),
            (
                r#"narada_upstream_attempts_total{provider="anthropic",mode="native",result="timeout"}"#,
                "1",
            ),
            (
                r#"narada_upstream_attempts_total{provider="openai",mode="native",result="2xx"}"#,
                "0",
            ),
            (
                r#"narada_tokens_total{provider="openai",kind="input"}"#,
                "20",
            ),
            (
                r#"narada_tokens_total{provider="openai",kind="output"}"#,
                "10",
            ),
            (
                r#"narada_tokens_total{provider="openai",kind="cache_read"}"#,
                "4",
            ),
            (
                r#"narada_tokens_total{provider="openai",kind="cache_write"}"#,
                "2",
            ),
            (
                r#"narada_tokens_total{provider="anthropic",kind="input"}"#,
                "0",
            ),
            (
                r#"narada_cost_usd_total{provider="openai"}"#,
                "0.123457789012",
            ),
            (r#"narada_cost_usd_total{provider="anthropic"}"#, "0.0"),
        ] {
            assert_eq!(value(&text, series).as_deref(), Some(expected), "{series}");
        }
    }

    #[test]
    fn counters_without_request_data_use_fixed_labels() {
        let metrics = Metrics::default();
        metrics.limit_rejected(Level::Team, Rejection::ConcurrencyLimited);
        metrics.limit_rejected(
            Level::Organization,
            Rejection::BudgetExceeded {
                retry_after_seconds: None,
            },
        );
        metrics.auth_failed(Listener::Admin);
        metrics.auth_failed(Listener::Admin);
        metrics.permission_denied(Denial::Model);
        metrics.usage_event_dropped(UsageSinkKind::Database);
        metrics.catalog_swapped();
        metrics.storage_error(StorageBackend::Postgres, Operation::Heartbeat);
        metrics.set_cluster_nodes(3);
        metrics.catalog_reloaded(ReloadTrigger::Poll);
        let text = metrics.render(|provider| match provider {
            Provider::Anthropic => 3,
            _ => 0,
        });
        for (series, expected) in [
            (
                r#"narada_limit_rejections_total{level="team",limit="concurrency_limited"}"#,
                "1",
            ),
            (
                r#"narada_limit_rejections_total{level="organization",limit="budget_exceeded"}"#,
                "1",
            ),
            (
                r#"narada_limit_rejections_total{level="key",limit="rate_limited"}"#,
                "0",
            ),
            (r#"narada_auth_failures_total{listener="admin"}"#, "2"),
            (r#"narada_auth_failures_total{listener="inference"}"#, "0"),
            (r#"narada_permission_denials_total{reason="model"}"#, "1"),
            (r#"narada_permission_denials_total{reason="route"}"#, "0"),
            (r#"narada_usage_events_dropped_total{sink="database"}"#, "1"),
            (r#"narada_usage_events_dropped_total{sink="file"}"#, "0"),
            (r#"narada_circuit_breakers_open{provider="anthropic"}"#, "3"),
            (r#"narada_circuit_breakers_open{provider="openai"}"#, "0"),
            ("narada_catalog_swaps_total", "1"),
            (
                r#"narada_storage_errors_total{backend="postgres",operation="heartbeat"}"#,
                "1",
            ),
            (
                r#"narada_storage_errors_total{backend="sqlite",operation="heartbeat"}"#,
                "0",
            ),
            ("narada_cluster_nodes", "3"),
            (r#"narada_catalog_reloads_total{trigger="poll"}"#, "1"),
            (r#"narada_catalog_reloads_total{trigger="notify"}"#, "0"),
        ] {
            assert_eq!(value(&text, series).as_deref(), Some(expected), "{series}");
        }
    }

    #[test]
    fn plugin_calls_are_rendered_for_declared_hooks_only() {
        let metrics = Metrics::default();
        assert!(!render(&metrics).contains("narada_plugin_calls_total"));
        let calls = metrics.register_plugin("pii-guard", false, true);
        calls.count(true, PluginResult::Replace);
        calls.count(true, PluginResult::Replace);
        calls.count(true, PluginResult::OutputTooLarge);
        let text = render(&metrics);
        assert!(text.contains("# TYPE narada_plugin_calls_total counter"));
        let series = |hook: &str, result: &str| {
            value(
                &text,
                &format!(
                    "narada_plugin_calls_total{{plugin=\"pii-guard\",hook=\"{hook}\",result=\"{result}\"}}"
                ),
            )
        };
        assert_eq!(series("response", "replace").as_deref(), Some("2"));
        assert_eq!(series("response", "output_too_large").as_deref(), Some("1"));
        assert_eq!(series("response", "allow").as_deref(), Some("0"));
        assert_eq!(series("request", "allow"), None);
    }

    #[test]
    fn route_series_are_bounded() {
        let metrics = Arc::new(Metrics::default());
        for index in 0..(MAX_ROUTES + 10) {
            let mut guard =
                metrics.start_request(Listener::Inference, "GET", Some(&format!("/r{index}")));
            guard.set_status(200);
        }
        let text = render(&metrics);
        let routes = text
            .lines()
            .filter(|line| line.starts_with("narada_http_requests_total{"))
            .count();
        assert_eq!(routes, MAX_ROUTES + 1);
        assert_eq!(
            value(
                &text,
                r#"narada_http_requests_total{listener="inference",route="unmatched",method="GET",status_class="2xx"}"#
            )
            .as_deref(),
            Some("10")
        );
    }

    #[test]
    fn limit_claims_count_by_kind_and_result() {
        let metrics = Metrics::default();
        metrics.limit_claim(LimitClaimKind::Requests, LimitClaimResult::Granted);
        metrics.limit_claim(LimitClaimKind::Requests, LimitClaimResult::Granted);
        metrics.limit_claim(LimitClaimKind::Concurrency, LimitClaimResult::Partial);
        metrics.limit_claim(LimitClaimKind::Budget, LimitClaimResult::Exhausted);
        metrics.limit_claim(LimitClaimKind::Quota, LimitClaimResult::Error);
        let text = render(&metrics);
        for (series, expected) in [
            (
                r#"narada_limit_claims_total{kind="requests",result="granted"}"#,
                "2",
            ),
            (
                r#"narada_limit_claims_total{kind="concurrency",result="partial"}"#,
                "1",
            ),
            (
                r#"narada_limit_claims_total{kind="budget",result="exhausted"}"#,
                "1",
            ),
            (
                r#"narada_limit_claims_total{kind="quota",result="error"}"#,
                "1",
            ),
            (
                r#"narada_limit_claims_total{kind="tokens",result="granted"}"#,
                "0",
            ),
        ] {
            assert_eq!(value(&text, series).as_deref(), Some(expected), "{series}");
        }
    }
}
