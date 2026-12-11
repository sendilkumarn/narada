//! Plugin loading, validation, and sandboxed execution with wasmtime.

use std::{
    fs,
    sync::{Arc, Condvar, Mutex, PoisonError},
    time::{Duration, Instant},
};

use anyhow::{Context as _, Result, bail};
use tokio::sync::Semaphore;
use wasmtime::{
    Engine, ExternType, Instance, Module, ResourceLimiter, Store, StoreLimits, StoreLimitsBuilder,
    Trap, ValType,
};

use super::protocol::{self, Action};
use crate::{
    config::{FailurePolicy, PluginConfig},
    observability::metrics::{Metrics, PluginCalls, PluginResult},
};

/// The epoch tick; timeouts are whole ticks.
const TICK: Duration = Duration::from_millis(1);
/// Table elements a plugin instance may hold.
const MAX_TABLE_ELEMENTS: usize = 100_000;
const MEMORY_EXPORT: &str = "memory";
const ALLOC_EXPORT: &str = "narada_alloc";
const REQUEST_EXPORT: &str = "narada_on_request";
const RESPONSE_EXPORT: &str = "narada_on_response";

/// The configured plugins, compiled once, and their shared execution
/// resources.
pub(crate) struct Plugins {
    engine: Engine,
    plugins: Vec<Plugin>,
    /// Concurrent calls, sized to the CPU count.
    slots: Arc<Semaphore>,
    ticker: Arc<Ticker>,
    pub(super) request_body_limit: usize,
}

pub(super) struct Plugin {
    pub(super) name: Arc<str>,
    module: Module,
    request: bool,
    response: bool,
    failure: FailurePolicy,
    fuel: u64,
    max_memory_bytes: usize,
    timeout: Duration,
    calls: Arc<PluginCalls>,
}

/// The outcome of one call after the failure policy applied.
pub(super) enum Verdict {
    Allow,
    Deny(protocol::Denial),
    Replace(Vec<u8>),
    /// The call failed under `failure = "deny"`.
    Failed,
}

impl Plugins {
    /// Reads, verifies, and compiles each plugin and starts the epoch ticker
    /// thread.
    pub(super) fn load(
        configs: &[PluginConfig],
        request_body_limit: usize,
        metrics: &Metrics,
    ) -> Result<Self> {
        let mut config = wasmtime::Config::new();
        config.consume_fuel(true).epoch_interruption(true);
        let engine = Engine::new(&config)
            .map_err(|_| anyhow::anyhow!("cannot configure the WebAssembly engine"))?;
        let plugins = configs
            .iter()
            .enumerate()
            .map(|(index, config)| Plugin::load(&engine, index, config, metrics))
            .collect::<Result<_>>()?;
        let slots = std::thread::available_parallelism().map_or(1, usize::from);
        let ticker = Ticker::spawn(engine.clone())
            .context("cannot start the WebAssembly epoch ticker thread")?;
        Ok(Self {
            ticker,
            engine,
            plugins,
            slots: Arc::new(Semaphore::new(slots)),
            request_body_limit,
        })
    }

    #[cfg(test)]
    pub(super) fn slots(&self) -> &Arc<Semaphore> {
        &self.slots
    }

    /// The plugins that declare the request (`response == false`) or
    /// response hook, in configuration order.
    pub(super) fn hooked(&self, response: bool) -> impl Iterator<Item = &Plugin> {
        self.plugins.iter().filter(move |plugin| {
            if response {
                plugin.response
            } else {
                plugin.request
            }
        })
    }

    /// Calls one hook of `plugin` with `input`, counting and logging the
    /// result. Output longer than `output_limit` bytes is a failure.
    pub(super) async fn call(
        &self,
        plugin: &Plugin,
        response: bool,
        input: Vec<u8>,
        output_limit: usize,
    ) -> Verdict {
        let hook = if response { "response" } else { "request" };
        let result = self.run(plugin, response, input, output_limit).await;
        let counted = match &result {
            Ok(Action::Allow) => PluginResult::Allow,
            Ok(Action::Deny(_)) => PluginResult::Deny,
            Ok(Action::Replace(_)) => PluginResult::Replace,
            Err(failure) => *failure,
        };
        plugin.calls.count(response, counted);
        match result {
            Ok(Action::Allow) => Verdict::Allow,
            Ok(Action::Deny(denial)) => {
                tracing::info!(
                    plugin = &*plugin.name,
                    hook,
                    status = denial.status.as_u16(),
                    "Plugin denied the exchange"
                );
                Verdict::Deny(denial)
            }
            Ok(Action::Replace(body)) => Verdict::Replace(body),
            Err(failure) => {
                tracing::warn!(
                    plugin = &*plugin.name,
                    hook,
                    failure = failure.as_str(),
                    "Plugin call failed"
                );
                match plugin.failure {
                    FailurePolicy::Deny => Verdict::Failed,
                    FailurePolicy::Allow => Verdict::Allow,
                }
            }
        }
    }

    async fn run(
        &self,
        plugin: &Plugin,
        response: bool,
        input: Vec<u8>,
        output_limit: usize,
    ) -> Result<Action, PluginResult> {
        // One absolute deadline covers slot acquisition, blocking-pool
        // scheduling, and WebAssembly execution.
        let deadline = Instant::now() + plugin.timeout;
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .filter(|remaining| !remaining.is_zero())
            .ok_or(PluginResult::Timeout)?;
        let permit = tokio::time::timeout(remaining, Arc::clone(&self.slots).acquire_owned())
            .await
            .map_err(|_| PluginResult::Timeout)?
            .map_err(|_| PluginResult::Trap)?;
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .filter(|remaining| !remaining.is_zero())
            .ok_or(PluginResult::Timeout)?;
        let call = Call {
            engine: self.engine.clone(),
            module: plugin.module.clone(),
            export: if response {
                RESPONSE_EXPORT
            } else {
                REQUEST_EXPORT
            },
            fuel: plugin.fuel,
            max_memory_bytes: plugin.max_memory_bytes,
            deadline,
            output_limit,
            ticker: Arc::clone(&self.ticker),
        };
        // The permit is held until the call has finished (or been rejected
        // past its deadline), even if the request awaiting it is cancelled.
        let handle = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            call.run(&input)
        });
        tokio::time::timeout(remaining, handle)
            .await
            .map_err(|_| PluginResult::Timeout)?
            .unwrap_or(Err(PluginResult::Trap))
    }
}

impl Drop for Plugins {
    fn drop(&mut self) {
        self.ticker.close();
    }
}

impl Plugin {
    fn load(
        engine: &Engine,
        index: usize,
        config: &PluginConfig,
        metrics: &Metrics,
    ) -> Result<Self> {
        let name = &config.name;
        let bytes = fs::read(&config.path)
            .with_context(|| format!("cannot read plugin {name} at plugins[{index}].path"))?;
        if config
            .sha256
            .is_some_and(|expected| crate::access::keys::digest(&bytes) != expected)
        {
            bail!("plugin {name} does not match its sha256 pin");
        }
        let module = Module::new(engine, &bytes)
            .map_err(|_| anyhow::anyhow!("plugin {name} is not a valid WebAssembly module"))?;
        check_module(&module, config)
            .map_err(|problem| anyhow::anyhow!("plugin {name} {problem}"))?;
        tracing::info!(
            plugin = name.as_str(),
            request = config.request,
            response = config.response,
            "Plugin loaded"
        );
        Ok(Self {
            name: Arc::from(name.as_str()),
            module,
            request: config.request,
            response: config.response,
            failure: config.failure,
            fuel: config.fuel,
            max_memory_bytes: config.max_memory_bytes,
            timeout: config.timeout,
            calls: metrics.register_plugin(name, config.request, config.response),
        })
    }
}

/// Checks the ABI: no imports, a 32-bit unshared `memory`, `narada_alloc`,
/// and the declared hooks with their signatures.
fn check_module(module: &Module, config: &PluginConfig) -> Result<(), String> {
    if module.imports().len() > 0 {
        return Err("must not import anything".to_owned());
    }
    match module.get_export(MEMORY_EXPORT) {
        Some(ExternType::Memory(memory)) if !memory.is_64() && !memory.is_shared() => {}
        _ => return Err(format!("must export a 32-bit {MEMORY_EXPORT}")),
    }
    let function = |name: &str, params: &[fn(&ValType) -> bool], result: fn(&ValType) -> bool| {
        let valid = match module.get_export(name) {
            Some(ExternType::Func(function)) => {
                let actual: Vec<_> = function.params().collect();
                let results: Vec<_> = function.results().collect();
                actual.len() == params.len()
                    && actual.iter().zip(params).all(|(param, check)| check(param))
                    && results.len() == 1
                    && result(&results[0])
            }
            _ => false,
        };
        if valid {
            Ok(())
        } else {
            Err(format!(
                "must export the function {name} with the documented signature"
            ))
        }
    };
    let i32 = |value: &ValType| matches!(value, ValType::I32);
    let i64 = |value: &ValType| matches!(value, ValType::I64);
    function(ALLOC_EXPORT, &[i32], i32)?;
    if config.request {
        function(REQUEST_EXPORT, &[i32, i32], i64)?;
    }
    if config.response {
        function(RESPONSE_EXPORT, &[i32, i32], i64)?;
    }
    Ok(())
}

/// One hook call, run on the blocking pool.
struct Call {
    engine: Engine,
    module: Module,
    export: &'static str,
    fuel: u64,
    max_memory_bytes: usize,
    deadline: Instant,
    output_limit: usize,
    ticker: Arc<Ticker>,
}

impl Call {
    fn run(self, input: &[u8]) -> Result<Action, PluginResult> {
        let remaining = self
            .deadline
            .checked_duration_since(Instant::now())
            .filter(|remaining| !remaining.is_zero())
            .ok_or(PluginResult::Timeout)?;
        let ticks = u64::try_from(remaining.as_millis())
            .unwrap_or(u64::MAX)
            .saturating_add(1);
        let _active = Active::start(&self.ticker);
        let mut store = Store::new(
            &self.engine,
            Limits {
                inner: StoreLimitsBuilder::new()
                    .memory_size(self.max_memory_bytes)
                    .table_elements(MAX_TABLE_ELEMENTS)
                    .instances(1)
                    .memories(1)
                    .tables(1)
                    .build(),
                memory_exceeded: false,
            },
        );
        store.limiter(|limits| limits);
        store.set_fuel(self.fuel).map_err(|_| PluginResult::Trap)?;
        store.set_epoch_deadline(ticks);
        let failed = |store: &Store<Limits>, error: wasmtime::Error| {
            if store.data().memory_exceeded {
                return PluginResult::Memory;
            }
            match error.downcast_ref::<Trap>() {
                Some(Trap::OutOfFuel) => PluginResult::Fuel,
                Some(Trap::Interrupt) => PluginResult::Timeout,
                _ => PluginResult::Trap,
            }
        };

        // A fresh instance per call: no state survives between calls.
        let instance = match Instance::new(&mut store, &self.module, &[]) {
            Ok(instance) => instance,
            Err(error) => return Err(failed(&store, error)),
        };
        let memory = instance
            .get_memory(&mut store, MEMORY_EXPORT)
            .ok_or(PluginResult::Trap)?;
        let alloc = instance
            .get_typed_func::<i32, i32>(&mut store, ALLOC_EXPORT)
            .map_err(|_| PluginResult::Trap)?;
        let hook = instance
            .get_typed_func::<(i32, i32), i64>(&mut store, self.export)
            .map_err(|_| PluginResult::Trap)?;

        let len = i32::try_from(input.len()).map_err(|_| PluginResult::Memory)?;
        let ptr = match alloc.call(&mut store, len) {
            Ok(ptr) => ptr,
            Err(error) => return Err(failed(&store, error)),
        };
        // Pointers are unsigned 32-bit offsets.
        let offset =
            usize::try_from(ptr.cast_unsigned()).map_err(|_| PluginResult::InvalidOutput)?;
        memory
            .write(&mut store, offset, input)
            .map_err(|_| PluginResult::InvalidOutput)?;
        let packed = match hook.call(&mut store, (ptr, len)) {
            Ok(packed) => packed.cast_unsigned(),
            Err(error) => return Err(failed(&store, error)),
        };
        let (start, len) = (
            usize::try_from(packed >> 32).map_err(|_| PluginResult::InvalidOutput)?,
            usize::try_from(packed & 0xffff_ffff).map_err(|_| PluginResult::InvalidOutput)?,
        );
        if len > self.output_limit {
            return Err(PluginResult::OutputTooLarge);
        }
        let output = start
            .checked_add(len)
            .and_then(|end| memory.data(&store).get(start..end))
            .ok_or(PluginResult::InvalidOutput)?;
        protocol::parse(output).ok_or(PluginResult::InvalidOutput)
    }
}

/// The store's resource limiter: [`StoreLimits`], recording whether a
/// memory exceeded its limit. Exceeding it traps rather than failing the
/// `memory.grow`, so the failure kind is precise.
struct Limits {
    inner: StoreLimits,
    memory_exceeded: bool,
}

impl ResourceLimiter for Limits {
    fn memory_growing(
        &mut self,
        current: usize,
        desired: usize,
        maximum: Option<usize>,
    ) -> wasmtime::Result<bool> {
        if self.inner.memory_growing(current, desired, maximum)? {
            Ok(true)
        } else {
            self.memory_exceeded = true;
            Err(wasmtime::Error::msg("plugin memory limit exceeded"))
        }
    }

    fn table_growing(
        &mut self,
        current: usize,
        desired: usize,
        maximum: Option<usize>,
    ) -> wasmtime::Result<bool> {
        self.inner.table_growing(current, desired, maximum)
    }

    fn instances(&self) -> usize {
        self.inner.instances()
    }

    fn tables(&self) -> usize {
        self.inner.tables()
    }

    fn memories(&self) -> usize {
        self.inner.memories()
    }
}

/// The engine's epoch ticker: one OS thread, ticking every [`TICK`] while any
/// call runs and parked on a condvar otherwise. Running outside the Tokio
/// runtime keeps epoch interruption alive for executing `spawn_blocking` hooks
/// even while the runtime is shutting down.
struct Ticker {
    state: Mutex<TickerState>,
    wake: Condvar,
}

struct TickerState {
    active: usize,
    closed: bool,
}

impl Ticker {
    fn spawn(engine: Engine) -> std::io::Result<Arc<Self>> {
        let ticker = Arc::new(Self {
            state: Mutex::new(TickerState {
                active: 0,
                closed: false,
            }),
            wake: Condvar::new(),
        });
        let state = Arc::clone(&ticker);
        std::thread::Builder::new()
            .name("narada-wasm-epoch".to_owned())
            .spawn(move || {
                let mut guard = state.lock();
                loop {
                    while guard.active == 0 && !guard.closed {
                        guard = state
                            .wake
                            .wait(guard)
                            .unwrap_or_else(PoisonError::into_inner);
                    }
                    if guard.active == 0 && guard.closed {
                        return;
                    }
                    let (next, _) = state
                        .wake
                        .wait_timeout(guard, TICK)
                        .unwrap_or_else(PoisonError::into_inner);
                    guard = next;
                    if guard.active > 0 {
                        engine.increment_epoch();
                    }
                }
            })?;
        Ok(ticker)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, TickerState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn close(&self) {
        self.lock().closed = true;
        self.wake.notify_one();
    }
}

/// Keeps the ticker running while a call is active.
struct Active<'a>(&'a Ticker);

impl<'a> Active<'a> {
    fn start(ticker: &'a Ticker) -> Self {
        let mut state = ticker.lock();
        state.active = state.active.saturating_add(1);
        if state.active == 1 {
            ticker.wake.notify_one();
        }
        Self(ticker)
    }
}

impl Drop for Active<'_> {
    fn drop(&mut self) {
        let mut state = self.0.lock();
        state.active = state.active.saturating_sub(1);
        if state.active == 0 && state.closed {
            self.0.wake.notify_one();
        }
    }
}
