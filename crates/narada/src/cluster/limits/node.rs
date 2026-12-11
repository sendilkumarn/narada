//! A node's share of the cluster's limits: claimed window allowance, leased
//! concurrency slots, and outstanding ledger reservations, kept in memory so
//! that admission consults the shared store only when a new block, lease,
//! or reservation is needed, and settlement never waits on it.

use std::{
    collections::HashMap,
    future::Future,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use tokio::{
    sync::{Mutex as AsyncMutex, watch},
    task::JoinHandle,
    time::{Instant, MissedTickBehavior, timeout},
};

use super::{
    ClusterLimitSettings, FlushBatch, LedgerKey, LimitStore, LivenessCheck, LivenessState,
    Reservation, ReserveOutcome, ScopeKey, SpendSource, StoreError, WindowKey, WindowKind,
};
use crate::{
    config::StorageBackend,
    limits::{
        Period, Rejection, Scope,
        admission::{LedgerKind, SpendQuery, WallClock},
        period,
    },
    observability::metrics::{LimitClaimKind, LimitClaimResult, Metrics},
    storage::observe::Operation,
};

/// The longest any admission or flush waits on the store or on a local
/// claim in progress.
pub(crate) const STORE_TIMEOUT: Duration = Duration::from_secs(10);

/// Store errors are logged at most this often per operation.
const ERROR_LOG_INTERVAL: Duration = Duration::from_secs(60);

/// Windows older than this are pruned from the store, tolerating clock
/// differences between nodes of a few minutes.
const PRUNE_AGE_SECONDS: i64 = 300;

/// Reservation attempts, each of which may first seed missing ledgers.
const RESERVE_ATTEMPTS: usize = 3;

/// Why a window or concurrency check refused a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refusal {
    Limited(Rejection),
    /// The shared store was needed and failed.
    Unavailable,
}

/// Why a ledger reservation refused a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LedgerRefusal {
    /// The request at this index would exceed its limit.
    Limited(usize),
    Unavailable,
}

/// One ledger an admission reserves against.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LedgerRequest {
    pub(crate) scope: Scope,
    pub(crate) key: LedgerKey,
    pub(crate) limit: u128,
    pub(crate) period: Period,
    pub(crate) amount: u128,
}

/// A node's view of the cluster's limits. Cheap to clone; clones share the
/// node's state, which survives catalog swaps.
#[derive(Clone)]
pub(crate) struct ClusterLimits {
    shared: Arc<Shared>,
}

struct Shared {
    store: Arc<dyn LimitStore>,
    spend: Arc<dyn SpendSource>,
    settings: ClusterLimitSettings,
    metrics: Arc<Metrics>,
    wall_clock: WallClock,
    liveness: Option<LivenessCheck>,
    local: Mutex<Local>,
    /// Serializes this node's reservation snapshot-to-commit intervals and
    /// flushes so reservations never commit out of snapshot order and never
    /// interleave with a flush.
    gate: AsyncMutex<()>,
    logged: Mutex<HashMap<&'static str, Instant>>,
}

impl Shared {
    fn liveness_state(&self) -> LivenessState {
        match &self.liveness {
            Some(check) => check(),
            None => LivenessState {
                live: true,
                epoch: 1,
            },
        }
    }
}

#[derive(Default)]
struct Local {
    windows: HashMap<(ScopeKey, WindowKind), WindowState>,
    /// Token usage above estimates, not yet added to its window.
    overage: HashMap<WindowKey, u64>,
    slots: HashMap<ScopeKey, SlotState>,
    ledgers: HashMap<LedgerKey, LedgerState>,
    /// Whether holds changed since the last flush.
    holds_changed: bool,
    /// When the current slot-return period started.
    return_started: Option<Instant>,
    /// The prune cutoff last applied.
    pruned_before: i64,
    /// Last assigned flush sequence number for additive updates.
    next_flush_seq: u64,
    /// An unconfirmed additive flush batch retained until the store confirms
    /// it, so ambiguous failures replay with the same sequence idempotently.
    in_flight: Option<PendingAdditive>,
}

/// The additive portion of an in-flight flush, kept immutable until confirmed.
struct PendingAdditive {
    seq: u64,
    spent: Vec<(LedgerKey, u128)>,
    overage: Vec<(WindowKey, u64)>,
    returned: Vec<(ScopeKey, u32)>,
}

/// This node's claimed allowance in the current window of one limit.
#[derive(Default)]
struct WindowState {
    start: i64,
    remaining: u64,
    /// The store granted less than asked: nothing is left in this window.
    exhausted: bool,
    /// Serializes this node's claims for the limit.
    claim: Arc<AsyncMutex<()>>,
}

impl WindowState {
    /// Moves to the window starting at `start` unless a later one is
    /// current; returns the window in use.
    fn roll(&mut self, start: i64) -> i64 {
        if start > self.start {
            self.start = start;
            self.remaining = 0;
            self.exhausted = false;
        }
        self.start
    }

    fn try_take(&mut self, amount: u64) -> bool {
        if self.remaining >= amount {
            self.remaining -= amount;
            true
        } else {
            false
        }
    }
}

/// This node's lease of one scope's concurrency slots.
#[derive(Default)]
struct SlotState {
    leased: u32,
    in_use: u32,
    /// The most slots in use since the current return period started.
    peak: u32,
    /// A claim is in progress.
    claiming: bool,
    /// Counts completed claims, so a flush does not reconcile a lease a
    /// claim changed meanwhile.
    generation: u64,
    /// The liveness epoch and instant when `leased` was last confirmed with
    /// the store (via `claim_slots` or `flush`).
    verified_epoch: u64,
    verified_at: Option<Instant>,
    claim: Arc<AsyncMutex<()>>,
}

impl SlotState {
    fn invalidate_if_stale(&mut self, liveness: LivenessState, now: Instant, ttl: Duration) {
        let expired = self
            .verified_at
            .is_some_and(|at| now.saturating_duration_since(at) >= ttl);
        if !liveness.live || self.verified_epoch != liveness.epoch || expired {
            self.leased = 0;
            self.verified_at = None;
        }
    }

    fn try_use(&mut self) -> bool {
        if self.in_use < self.leased {
            self.in_use += 1;
            self.peak = self.peak.max(self.in_use);
            true
        } else {
            false
        }
    }
}

/// This node's part of one ledger.
#[derive(Default)]
struct LedgerState {
    /// Reservations of requests not yet settled.
    outstanding: u128,
    /// Settled spend not yet flushed.
    settled: u128,
}

impl ClusterLimits {
    /// A node's limits over `store`, seeding new ledgers from `spend`.
    /// Use [`ClusterLimits::start_with_liveness`] to also clear stale rows and
    /// start the flush task.
    #[cfg(test)]
    pub(crate) fn new(
        store: Arc<dyn LimitStore>,
        spend: Arc<dyn SpendSource>,
        settings: ClusterLimitSettings,
        metrics: Arc<Metrics>,
    ) -> Self {
        Self::with_wall_clock(store, spend, settings, metrics, Arc::new(SystemTime::now))
    }

    #[cfg(test)]
    pub(crate) fn with_wall_clock(
        store: Arc<dyn LimitStore>,
        spend: Arc<dyn SpendSource>,
        settings: ClusterLimitSettings,
        metrics: Arc<Metrics>,
        wall_clock: WallClock,
    ) -> Self {
        Self::build(store, spend, settings, metrics, wall_clock, None)
    }

    #[cfg(test)]
    pub(crate) fn with_liveness(
        store: Arc<dyn LimitStore>,
        spend: Arc<dyn SpendSource>,
        settings: ClusterLimitSettings,
        metrics: Arc<Metrics>,
        wall_clock: WallClock,
        liveness: LivenessCheck,
    ) -> Self {
        Self::build(store, spend, settings, metrics, wall_clock, Some(liveness))
    }

    fn build(
        store: Arc<dyn LimitStore>,
        spend: Arc<dyn SpendSource>,
        settings: ClusterLimitSettings,
        metrics: Arc<Metrics>,
        wall_clock: WallClock,
        liveness: Option<LivenessCheck>,
    ) -> Self {
        Self {
            shared: Arc::new(Shared {
                store,
                spend,
                settings,
                metrics,
                wall_clock,
                liveness,
                local: Mutex::new(Local::default()),
                gate: AsyncMutex::new(()),
                logged: Mutex::new(HashMap::new()),
            }),
        }
    }

    /// Builds a node's limits with a liveness check, deletes leases and holds
    /// left by an earlier process with the same node id, and starts the flush
    /// task. Call it after the node registered in `cluster_nodes`.
    ///
    /// # Errors
    /// Returns the store error if the stale rows cannot be deleted.
    pub(crate) async fn start_with_liveness(
        store: Arc<dyn LimitStore>,
        spend: Arc<dyn SpendSource>,
        settings: ClusterLimitSettings,
        metrics: Arc<Metrics>,
        liveness: LivenessCheck,
    ) -> Result<(Self, LimitFlusher), StoreError> {
        let limits = Self::build(
            store,
            spend,
            settings,
            metrics,
            Arc::new(SystemTime::now),
            Some(liveness),
        );
        limits.clear_node().await?;
        let flusher = limits.spawn_flusher();
        Ok((limits, flusher))
    }

    /// Starts the task that flushes every `flush_interval`. It stops when
    /// the returned handle is shut down or dropped.
    pub(crate) fn spawn_flusher(&self) -> LimitFlusher {
        let (stop, mut stopped) = watch::channel(());
        let limits = self.clone();
        let period = self
            .shared
            .settings
            .flush_interval
            .max(Duration::from_millis(1));
        let task = tokio::spawn(async move {
            let mut interval = tokio::time::interval_at(Instant::now() + period, period);
            interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        // Failures keep the pending changes for the next tick
                        // and are logged.
                        let _ = limits.flush().await;
                    }
                    _ = stopped.changed() => break,
                }
            }
        });
        LimitFlusher {
            limits: self.clone(),
            stop,
            task,
        }
    }

    async fn clear_node(&self) -> Result<(), StoreError> {
        self.call("clear_node", self.shared.store.clear_node())
            .await
    }

    /// Takes one concurrency slot of `key` from this node's lease, claiming
    /// a block of up to `max` slots when the lease is used up.
    pub(crate) async fn acquire_slot(&self, key: &ScopeKey, max: u32) -> Result<(), Refusal> {
        let liveness = self.shared.liveness_state();
        if !liveness.live {
            self.local().invalidate_all_leases();
            self.unavailable(LimitClaimKind::Concurrency, &StoreError::NotLive);
            return Err(Refusal::Unavailable);
        }
        let now = Instant::now();
        let claim = {
            let mut local = self.local();
            let slot = local.slots.entry(key.clone()).or_default();
            slot.invalidate_if_stale(liveness, now, self.shared.settings.node_ttl);
            if slot.try_use() {
                return Ok(());
            }
            Arc::clone(&slot.claim)
        };
        let Ok(guard) = timeout(STORE_TIMEOUT, claim.lock_owned()).await else {
            self.unavailable(
                LimitClaimKind::Concurrency,
                &StoreError::Timeout {
                    operation: "claim_slots",
                },
            );
            return Err(Refusal::Unavailable);
        };
        let liveness = self.shared.liveness_state();
        if !liveness.live {
            self.local().invalidate_all_leases();
            self.unavailable(LimitClaimKind::Concurrency, &StoreError::NotLive);
            return Err(Refusal::Unavailable);
        }
        let now = Instant::now();
        {
            let mut local = self.local();
            let slot = local.slots.entry(key.clone()).or_default();
            slot.invalidate_if_stale(liveness, now, self.shared.settings.node_ttl);
            if slot.try_use() {
                return Ok(());
            }
            slot.claiming = true;
        }
        let amount = u32::try_from(self.shared.settings.block(u64::from(max))).unwrap_or(max);
        let claim_started = Instant::now();
        let claim_epoch = liveness.epoch;
        // The claim runs to completion even if this admission is cancelled,
        // so slots granted by the store always reach the local lease.
        let limits = self.clone();
        let claimed = key.clone();
        let task = tokio::spawn(async move {
            let _guard = guard;
            let shared = &limits.shared;
            let result = limits
                .call(
                    "claim_slots",
                    shared
                        .store
                        .claim_slots(&claimed, amount, max, shared.settings.node_ttl),
                )
                .await;
            let mut local = limits.local();
            let slot = local.slots.entry(claimed).or_default();
            slot.claiming = false;
            slot.generation = slot.generation.wrapping_add(1);
            if let Ok(granted) = result {
                let current = shared.liveness_state();
                if current.live && current.epoch == claim_epoch {
                    slot.leased = slot.leased.saturating_add(granted);
                    slot.verified_epoch = claim_epoch;
                    slot.verified_at = Some(claim_started);
                }
            }
            result
        });
        let result = task.await.unwrap_or(Err(StoreError::Timeout {
            operation: "claim_slots",
        }));
        match result {
            Ok(granted) => {
                self.claimed(
                    LimitClaimKind::Concurrency,
                    u64::from(granted),
                    u64::from(amount),
                );
                let liveness = self.shared.liveness_state();
                if !liveness.live {
                    self.local().invalidate_all_leases();
                    return Err(Refusal::Unavailable);
                }
                let mut local = self.local();
                let slot = local.slots.entry(key.clone()).or_default();
                slot.invalidate_if_stale(liveness, Instant::now(), self.shared.settings.node_ttl);
                if slot.try_use() {
                    Ok(())
                } else {
                    Err(Refusal::Limited(Rejection::ConcurrencyLimited))
                }
            }
            Err(_) => {
                self.shared
                    .metrics
                    .limit_claim(LimitClaimKind::Concurrency, LimitClaimResult::Error);
                Err(Refusal::Unavailable)
            }
        }
    }

    /// Returns a slot taken by [`ClusterLimits::acquire_slot`] to the lease.
    pub(crate) fn release_slot(&self, key: &ScopeKey) {
        if let Some(slot) = self.local().slots.get_mut(key) {
            slot.in_use = slot.in_use.saturating_sub(1);
        }
    }

    /// Takes `amount` (at most `limit`) from this node's allowance in the
    /// window containing `wall`, claiming a block when the allowance is
    /// short. Returns the window's start.
    pub(crate) async fn take_window(
        &self,
        scope: &ScopeKey,
        kind: WindowKind,
        limit: u64,
        amount: u64,
        wall: SystemTime,
    ) -> Result<i64, Refusal> {
        let amount = amount.min(limit);
        let id = (scope.clone(), kind);
        let limited = Refusal::Limited(Rejection::RateLimited {
            retry_after_seconds: seconds_to_next_window(wall),
        });
        let claim = {
            let mut local = self.local();
            let window = local.windows.entry(id.clone()).or_default();
            let start = window.roll(window_start(wall));
            if window.try_take(amount) {
                return Ok(start);
            }
            if window.exhausted {
                return Err(limited);
            }
            Arc::clone(&window.claim)
        };
        let claim_kind = claim_kind(kind);
        let Ok(_guard) = timeout(STORE_TIMEOUT, claim.lock_owned()).await else {
            self.unavailable(
                claim_kind,
                &StoreError::Timeout {
                    operation: "claim_window",
                },
            );
            return Err(Refusal::Unavailable);
        };
        let (start, need) = {
            let mut local = self.local();
            let window = local.windows.entry(id.clone()).or_default();
            let start = window.roll(window_start(wall));
            if window.try_take(amount) {
                return Ok(start);
            }
            if window.exhausted {
                return Err(limited);
            }
            (start, amount - window.remaining)
        };
        let want = self.shared.settings.block(limit).max(need).min(limit);
        let key = WindowKey {
            scope: scope.clone(),
            kind,
            start,
        };
        let granted = match self
            .call(
                "claim_window",
                self.shared.store.claim_window(&key, want, limit),
            )
            .await
        {
            Ok(granted) => granted,
            Err(_) => {
                self.shared
                    .metrics
                    .limit_claim(claim_kind, LimitClaimResult::Error);
                return Err(Refusal::Unavailable);
            }
        };
        self.claimed(claim_kind, granted, want);
        let mut local = self.local();
        let window = local.windows.entry(id).or_default();
        if window.start == start {
            window.remaining = window.remaining.saturating_add(granted);
            if granted < want {
                window.exhausted = true;
            }
            if window.try_take(amount) {
                return Ok(start);
            }
        }
        Err(limited)
    }

    /// Replaces `taken` from a window with `actual`: the difference is
    /// returned to this node's allowance while the window is current, and
    /// usage above `taken` is charged to the allowance or, beyond it, added
    /// to the shared window at the next flush.
    pub(crate) fn settle_window(&self, key: &WindowKey, taken: u64, actual: u64) {
        let mut local = self.local();
        let window = local
            .windows
            .get_mut(&(key.scope.clone(), key.kind))
            .filter(|window| window.start == key.start);
        if actual <= taken {
            if let Some(window) = window {
                window.remaining = window.remaining.saturating_add(taken - actual);
            }
            return;
        }
        let mut over = actual - taken;
        if let Some(window) = window {
            let charged = over.min(window.remaining);
            window.remaining -= charged;
            over -= charged;
        }
        if over > 0 {
            let pending = local.overage.entry(key.clone()).or_default();
            *pending = pending.saturating_add(over);
        }
    }

    /// Reserves every request's amount in one store transaction, seeding
    /// missing ledgers from stored usage first. All or nothing.
    pub(crate) async fn reserve(
        &self,
        requests: &[LedgerRequest],
        wall: SystemTime,
    ) -> Result<(), LedgerRefusal> {
        let shared = &self.shared;
        for _ in 0..RESERVE_ATTEMPTS {
            let Ok(gate) = timeout(STORE_TIMEOUT, shared.gate.lock()).await else {
                self.ledger_errors(
                    requests,
                    &StoreError::Timeout {
                        operation: "reserve",
                    },
                );
                return Err(LedgerRefusal::Unavailable);
            };
            // The amounts count in this node's holds while the reservation
            // runs, and are taken back unless the reservation commits.
            let mut tentative = Tentative {
                limits: self,
                requests,
                committed: false,
            };
            let reservations: Vec<Reservation> = {
                let mut local = self.local();
                requests
                    .iter()
                    .map(|request| {
                        let in_flight_spent = local.in_flight_spent(&request.key);
                        let state = local.ledgers.entry(request.key.clone()).or_default();
                        let own_held = state.outstanding;
                        state.outstanding = state.outstanding.saturating_add(request.amount);
                        Reservation {
                            key: request.key.clone(),
                            limit: request.limit,
                            amount: request.amount,
                            pending_spent: state.settled.saturating_add(in_flight_spent),
                            own_held,
                        }
                    })
                    .collect()
            };
            let outcome = self
                .call(
                    "reserve",
                    shared
                        .store
                        .reserve(&reservations, shared.settings.node_ttl),
                )
                .await;
            match outcome {
                Ok(ReserveOutcome::Reserved) => {
                    tentative.committed = true;
                    let mut local = self.local();
                    for request in requests {
                        shared.metrics.limit_claim(
                            ledger_claim_kind(request.key.kind),
                            LimitClaimResult::Granted,
                        );
                    }
                    local.holds_changed = true;
                    return Ok(());
                }
                Ok(ReserveOutcome::Exceeded(index)) => {
                    if let Some(request) = requests.get(index) {
                        shared.metrics.limit_claim(
                            ledger_claim_kind(request.key.kind),
                            LimitClaimResult::Exhausted,
                        );
                    }
                    return Err(LedgerRefusal::Limited(index));
                }
                Ok(ReserveOutcome::Missing(indexes)) => {
                    drop(tentative);
                    drop(gate);
                    if let Err(error) = self.seed(requests, &indexes, wall).await {
                        self.ledger_errors(requests, &error);
                        return Err(LedgerRefusal::Unavailable);
                    }
                }
                Err(error) => {
                    self.ledger_errors(requests, &error);
                    return Err(LedgerRefusal::Unavailable);
                }
            }
        }
        self.ledger_errors(
            requests,
            &StoreError::Database {
                operation: "reserve",
                code: None,
            },
        );
        Err(LedgerRefusal::Unavailable)
    }

    /// Takes back amounts counted in this node's holds by a reservation
    /// that did not commit.
    fn untake(&self, requests: &[LedgerRequest]) {
        let mut local = self.local();
        for request in requests {
            if let Some(state) = local.ledgers.get_mut(&request.key) {
                state.outstanding = state.outstanding.saturating_sub(request.amount);
            }
        }
    }

    /// Creates the missing ledgers at `indexes` from stored usage for their
    /// periods.
    async fn seed(
        &self,
        requests: &[LedgerRequest],
        indexes: &[usize],
        wall: SystemTime,
    ) -> Result<(), StoreError> {
        let missing: Vec<&LedgerRequest> = indexes
            .iter()
            .filter_map(|index| requests.get(*index))
            .collect();
        let queries: Vec<SpendQuery> = missing
            .iter()
            .map(|request| SpendQuery {
                scope: request.scope.clone(),
                kind: request.key.kind,
                since: period::start(request.period, wall),
            })
            .collect();
        let amounts = self
            .call("seed_spend", self.shared.spend.spend(&queries))
            .await?;
        if amounts.len() != queries.len() {
            return Err(StoreError::Spend);
        }
        let seeds: Vec<(LedgerKey, u128)> = missing
            .iter()
            .zip(amounts)
            .map(|(request, amount)| (request.key.clone(), amount))
            .collect();
        self.call("seed_ledgers", self.shared.store.seed_ledgers(&seeds))
            .await
    }

    /// Replaces a reservation of `reserved` with `actual` settled spend;
    /// the spend reaches the store at the next flush.
    pub(crate) fn settle_ledger(&self, key: &LedgerKey, reserved: u128, actual: u128) {
        let mut local = self.local();
        let state = local.ledgers.entry(key.clone()).or_default();
        state.outstanding = state.outstanding.saturating_sub(reserved);
        state.settled = state.settled.saturating_add(actual);
        local.holds_changed = true;
    }

    /// Writes this node's holds, settled spend, token overage, and returned
    /// slots in one transaction. On an ambiguous failure the additive batch
    /// keeps its sequence number so the next flush replays it idempotently.
    ///
    /// # Errors
    /// Returns the store error, after logging it.
    pub(crate) async fn flush(&self) -> Result<(), StoreError> {
        self.flush_inner(false).await
    }

    /// Forces a flush to reconcile local concurrency leases against the store.
    /// Used on heartbeat recovery before restoring readiness.
    pub(crate) async fn reconcile_leases(&self) -> Result<(), StoreError> {
        self.flush_inner(true).await
    }

    async fn flush_inner(&self, force: bool) -> Result<(), StoreError> {
        let shared = &self.shared;
        let Ok(_gate) = timeout(STORE_TIMEOUT, shared.gate.lock()).await else {
            let error = StoreError::Timeout { operation: "flush" };
            self.log_error(&error);
            return Err(error);
        };
        // At most two passes: if an earlier unconfirmed batch was pending,
        // pass 1 replays it with its original sequence and pass 2 flushes any
        // new changes accumulated meanwhile.
        for pass in 0..2 {
            let now = Instant::now();
            let liveness = shared.liveness_state();
            let (batch, eligible, needed) =
                self.local()
                    .prepare_flush(now, shared.settings.heartbeat, force && pass == 0);
            if !needed {
                break;
            }
            let flush_started = Instant::now();
            match self.call("flush", shared.store.flush(&batch)).await {
                Ok(leases) => {
                    let mut local = self.local();
                    local.complete_flush(&leases, &eligible, flush_started, liveness.epoch);
                    if !local.has_pending() {
                        break;
                    }
                }
                Err(error) => {
                    self.local().holds_changed = true;
                    return Err(error);
                }
            }
        }
        let current = window_start((shared.wall_clock)());
        let cutoff = current - PRUNE_AGE_SECONDS;
        let prune = {
            let mut local = self.local();
            local.collect_garbage(current);
            let prune = cutoff > local.pruned_before;
            if prune {
                local.pruned_before = cutoff;
            }
            prune
        };
        if prune {
            // Best effort: another node or a later minute prunes otherwise.
            let _ = self
                .call("prune_windows", shared.store.prune_windows(cutoff))
                .await;
        }
        Ok(())
    }

    /// Runs one store operation with [`STORE_TIMEOUT`], logging failures.
    async fn call<T>(
        &self,
        operation: &'static str,
        future: impl Future<Output = Result<T, StoreError>>,
    ) -> Result<T, StoreError> {
        let result = match timeout(STORE_TIMEOUT, future).await {
            Ok(result) => result,
            Err(_) => Err(StoreError::Timeout { operation }),
        };
        if let Err(error) = &result {
            self.log_error(error);
        }
        result
    }

    /// Logs a store error at `warn` with its operation and code only, at
    /// most once per [`ERROR_LOG_INTERVAL`] per operation.
    fn log_error(&self, error: &StoreError) {
        let operation = error.operation();
        if matches!(
            error,
            StoreError::Database { .. } | StoreError::Timeout { .. }
        ) {
            let counted = match operation {
                "claim_slots" | "claim_window" => Operation::LimitClaim,
                "flush" => Operation::LimitFlush,
                _ => Operation::LimitLedger,
            };
            self.shared
                .metrics
                .storage_error(StorageBackend::Postgres, counted);
        }
        let now = Instant::now();
        {
            let mut logged = self
                .shared
                .logged
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if logged
                .get(operation)
                .is_some_and(|last| now.duration_since(*last) < ERROR_LOG_INTERVAL)
            {
                return;
            }
            logged.insert(operation, now);
        }
        tracing::warn!(
            operation,
            code = error.code().unwrap_or("none"),
            "Limit store operation failed"
        );
    }

    fn unavailable(&self, kind: LimitClaimKind, error: &StoreError) {
        self.log_error(error);
        self.shared
            .metrics
            .limit_claim(kind, LimitClaimResult::Error);
    }

    fn ledger_errors(&self, requests: &[LedgerRequest], error: &StoreError) {
        self.log_error(error);
        for request in requests {
            self.shared
                .metrics
                .limit_claim(ledger_claim_kind(request.key.kind), LimitClaimResult::Error);
        }
    }

    fn claimed(&self, kind: LimitClaimKind, granted: u64, wanted: u64) {
        let result = if granted >= wanted {
            LimitClaimResult::Granted
        } else if granted > 0 {
            LimitClaimResult::Partial
        } else {
            LimitClaimResult::Exhausted
        };
        self.shared.metrics.limit_claim(kind, result);
    }

    fn local(&self) -> MutexGuard<'_, Local> {
        self.shared
            .local
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

impl Local {
    fn invalidate_all_leases(&mut self) {
        for slot in self.slots.values_mut() {
            slot.leased = 0;
            slot.verified_at = None;
        }
    }

    fn in_flight_spent(&self, key: &LedgerKey) -> u128 {
        self.in_flight.as_ref().map_or(0, |pending| {
            pending
                .spent
                .iter()
                .filter(|(k, _)| k == key)
                .map(|(_, amount)| *amount)
                .fold(0, u128::saturating_add)
        })
    }

    fn has_pending(&self) -> bool {
        self.in_flight.is_some()
            || self.holds_changed
            || self.ledgers.values().any(|state| state.settled > 0)
            || !self.overage.is_empty()
    }

    /// Builds the next flush: if an earlier additive batch is unconfirmed,
    /// replays it with its original sequence and the current holds; otherwise
    /// drains pending spend, overage, and slot returns into a new sequence.
    fn prepare_flush(
        &mut self,
        now: Instant,
        heartbeat: Duration,
        force: bool,
    ) -> (FlushBatch, Vec<(ScopeKey, u64)>, bool) {
        let mut holds: Vec<(LedgerKey, u128)> = self
            .ledgers
            .iter()
            .filter(|(_, state)| state.outstanding > 0)
            .map(|(key, state)| (key.clone(), state.outstanding))
            .collect();
        holds.sort();
        let eligible: Vec<(ScopeKey, u64)> = self
            .slots
            .iter()
            .filter(|(_, slot)| !slot.claiming)
            .map(|(key, slot)| (key.clone(), slot.generation))
            .collect();

        if let Some(pending) = &self.in_flight {
            self.holds_changed = false;
            return (
                FlushBatch {
                    seq: pending.seq,
                    holds,
                    spent: pending.spent.clone(),
                    overage: pending.overage.clone(),
                    returned: pending.returned.clone(),
                },
                eligible,
                true,
            );
        }

        let mut spent = Vec::new();
        for (key, state) in &mut self.ledgers {
            if state.settled > 0 {
                spent.push((key.clone(), std::mem::take(&mut state.settled)));
            }
        }
        // Ledger rows are locked in key order, as reservations do.
        spent.sort();
        let mut overage: Vec<(WindowKey, u64)> = self.overage.drain().collect();
        overage.sort();

        let mut returned = Vec::new();
        let started = *self.return_started.get_or_insert(now);
        if now.duration_since(started) >= heartbeat {
            for (key, slot) in &mut self.slots {
                let used = slot.peak.max(slot.in_use);
                let surplus = slot.leased.saturating_sub(used);
                if surplus > 0 {
                    slot.leased -= surplus;
                    returned.push((key.clone(), surplus));
                }
                slot.peak = slot.in_use;
            }
            returned.sort();
            self.return_started = Some(now);
        }
        let has_additive = !spent.is_empty() || !overage.is_empty() || !returned.is_empty();
        let leases = self.slots.values().any(|slot| slot.leased > 0);
        let needed = force || self.holds_changed || leases || has_additive;
        self.holds_changed = false;
        if !needed {
            return (FlushBatch::default(), eligible, false);
        }
        let seq = if has_additive {
            self.next_flush_seq = self.next_flush_seq.saturating_add(1);
            let seq = self.next_flush_seq;
            self.in_flight = Some(PendingAdditive {
                seq,
                spent: spent.clone(),
                overage: overage.clone(),
                returned: returned.clone(),
            });
            seq
        } else {
            0
        };
        (
            FlushBatch {
                seq,
                holds,
                spent,
                overage,
                returned,
            },
            eligible,
            true,
        )
    }

    /// Clears the confirmed in-flight batch and reconciles local leases to
    /// the stored counts.
    fn complete_flush(
        &mut self,
        stored: &[(ScopeKey, u32)],
        eligible: &[(ScopeKey, u64)],
        flush_started: Instant,
        epoch: u64,
    ) {
        self.in_flight = None;
        let stored_map: HashMap<&ScopeKey, u32> =
            stored.iter().map(|(key, slots)| (key, *slots)).collect();
        for (key, generation) in eligible {
            if let Some(slot) = self.slots.get_mut(key)
                && slot.generation == *generation
                && !slot.claiming
            {
                let stored = stored_map.get(key).copied().unwrap_or(0);
                slot.leased = stored;
                slot.verified_epoch = epoch;
                slot.verified_at = Some(flush_started);
            }
        }
        for (key, slots) in stored {
            if *slots > 0 && !self.slots.contains_key(key) {
                self.slots.insert(
                    key.clone(),
                    SlotState {
                        leased: *slots,
                        verified_epoch: epoch,
                        verified_at: Some(flush_started),
                        ..SlotState::default()
                    },
                );
            }
        }
    }

    /// Drops state that no longer holds anything: windows before the
    /// previous one, idle leases, and settled ledgers.
    fn collect_garbage(&mut self, current: i64) {
        self.windows.retain(|_, window| {
            window.start >= current - 60 || Arc::strong_count(&window.claim) > 1
        });
        self.slots.retain(|_, slot| {
            slot.leased > 0
                || slot.in_use > 0
                || slot.claiming
                || Arc::strong_count(&slot.claim) > 1
        });
        self.ledgers
            .retain(|_, state| state.outstanding > 0 || state.settled > 0);
    }
}

/// Amounts a reservation in progress counts in this node's holds; taken
/// back when dropped uncommitted, including when the admission is
/// cancelled. (If the store committed before a cancellation, the next flush,
/// which writes this node's holds from the local state, removes the stored
/// hold.)
struct Tentative<'a> {
    limits: &'a ClusterLimits,
    requests: &'a [LedgerRequest],
    committed: bool,
}

impl Drop for Tentative<'_> {
    fn drop(&mut self) {
        if !self.committed {
            self.limits.untake(self.requests);
        }
    }
}

/// The handle of the flush task.
pub(crate) struct LimitFlusher {
    limits: ClusterLimits,
    stop: watch::Sender<()>,
    task: JoinHandle<()>,
}

impl LimitFlusher {
    /// Stops the flush task, flushes once more, and deletes this node's
    /// leases and holds. Call it after in-flight requests have drained.
    ///
    /// # Errors
    /// Returns the store error of the final flush or the deletion.
    pub(crate) async fn shutdown(self) -> Result<(), StoreError> {
        let _ = self.stop.send(());
        drop(self.stop);
        let _ = self.task.await;
        self.limits.flush().await?;
        self.limits.clear_node().await
    }
}

/// The start of the UTC minute containing `wall`, in seconds since the
/// epoch.
pub(crate) fn window_start(wall: SystemTime) -> i64 {
    let seconds = wall
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    i64::try_from(seconds - seconds % 60).unwrap_or(i64::MAX)
}

/// Seconds until the next UTC minute, rounded up, at least 1.
pub(crate) fn seconds_to_next_window(wall: SystemTime) -> u64 {
    let since = wall.duration_since(UNIX_EPOCH).unwrap_or_default();
    let next = Duration::from_secs((since.as_secs() / 60 + 1) * 60);
    let remaining = next.saturating_sub(since);
    (remaining.as_secs() + u64::from(remaining.subsec_nanos() > 0)).max(1)
}

fn claim_kind(kind: WindowKind) -> LimitClaimKind {
    match kind {
        WindowKind::Requests => LimitClaimKind::Requests,
        WindowKind::Tokens => LimitClaimKind::Tokens,
    }
}

fn ledger_claim_kind(kind: LedgerKind) -> LimitClaimKind {
    match kind {
        LedgerKind::Budget => LimitClaimKind::Budget,
        LedgerKind::Quota => LimitClaimKind::Quota,
    }
}
