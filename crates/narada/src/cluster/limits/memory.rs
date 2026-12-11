//! An in-memory [`LimitStore`] for tests: one [`MemoryDatabase`] shared by
//! simulated nodes, with the PostgreSQL store's semantics, a manual database
//! clock for liveness, node death, and injected failures.

use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use super::{
    BoxFuture, FlushBatch, LedgerKey, LimitStore, Reservation, ReserveOutcome, ScopeKey,
    StoreError, WindowKey,
};

/// The shared state of a simulated cluster.
#[derive(Default)]
pub(crate) struct MemoryDatabase {
    state: Mutex<State>,
    /// Store operations started, including failed ones.
    pub(crate) calls: AtomicUsize,
}

#[derive(Default)]
struct State {
    /// The database clock, in seconds.
    clock: u64,
    next_generation: u64,
    /// Active registration of each node id.
    nodes: HashMap<String, NodeRecord>,
    failing: bool,
    /// When true, `flush` commits to state and then returns a timeout error
    /// (simulating a lost commit acknowledgement).
    fail_after_flush_commit: bool,
    windows: HashMap<WindowKey, u64>,
    leases: HashMap<ScopeKey, HashMap<String, u32>>,
    ledgers: HashMap<LedgerKey, u128>,
    holds: HashMap<LedgerKey, HashMap<String, u128>>,
}

#[derive(Clone, Copy)]
struct NodeRecord {
    generation: u64,
    heartbeat: u64,
    last_flush_seq: u64,
}

impl State {
    fn is_live(&self, node: &str, ttl: Duration) -> bool {
        self.nodes
            .get(node)
            .is_some_and(|record| record.heartbeat + ttl.as_secs() > self.clock)
    }

    fn owns_registration(&self, node: &str, generation: u64) -> bool {
        self.nodes
            .get(node)
            .is_some_and(|record| record.generation == generation)
    }

    fn is_live_owner(&self, node: &str, generation: u64, ttl: Duration) -> bool {
        self.nodes.get(node).is_some_and(|record| {
            record.generation == generation && record.heartbeat + ttl.as_secs() > self.clock
        })
    }
}

impl MemoryDatabase {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// A store acting for a new process registration of `node`, live now.
    pub(crate) fn store(self: &Arc<Self>, node: &str) -> Arc<MemoryLimitStore> {
        let generation = {
            let mut state = self.lock();
            state.next_generation += 1;
            let generation = state.next_generation;
            let clock = state.clock;
            state.nodes.insert(
                node.to_owned(),
                NodeRecord {
                    generation,
                    heartbeat: clock,
                    last_flush_seq: 0,
                },
            );
            generation
        };
        Arc::new(MemoryLimitStore {
            database: Arc::clone(self),
            node: node.to_owned(),
            generation,
        })
    }

    pub(crate) fn heartbeat(&self, node: &str) {
        let mut state = self.lock();
        let clock = state.clock;
        if let Some(record) = state.nodes.get_mut(node) {
            record.heartbeat = clock;
        } else {
            state.next_generation += 1;
            let generation = state.next_generation;
            state.nodes.insert(
                node.to_owned(),
                NodeRecord {
                    generation,
                    heartbeat: clock,
                    last_flush_seq: 0,
                },
            );
        }
    }

    /// Deletes the node's registration, as a graceful shutdown does.
    pub(crate) fn deregister(&self, node: &str) {
        self.lock().nodes.remove(node);
    }

    pub(crate) fn advance(&self, seconds: u64) {
        self.lock().clock += seconds;
    }

    pub(crate) fn set_failing(&self, failing: bool) {
        self.lock().failing = failing;
    }

    pub(crate) fn set_fail_after_flush_commit(&self, fail: bool) {
        self.lock().fail_after_flush_commit = fail;
    }

    pub(crate) fn window_used(&self, key: &WindowKey) -> u64 {
        self.lock().windows.get(key).copied().unwrap_or(0)
    }

    /// Slots leased for `key` by any node, live or not.
    pub(crate) fn leased(&self, key: &ScopeKey) -> u32 {
        self.lock()
            .leases
            .get(key)
            .map_or(0, |leases| leases.values().sum())
    }

    pub(crate) fn spent(&self, key: &LedgerKey) -> Option<u128> {
        self.lock().ledgers.get(key).copied()
    }

    pub(crate) fn held(&self, key: &LedgerKey, node: &str) -> u128 {
        self.lock()
            .holds
            .get(key)
            .and_then(|holds| holds.get(node))
            .copied()
            .unwrap_or(0)
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The simulated store of one node registration.
pub(crate) struct MemoryLimitStore {
    database: Arc<MemoryDatabase>,
    node: String,
    generation: u64,
}

impl MemoryLimitStore {
    /// Lets other tasks run, as a database round trip would, then locks the
    /// state, failing while failures are injected.
    async fn begin(&self, operation: &'static str) -> Result<MutexGuard<'_, State>, StoreError> {
        self.database.calls.fetch_add(1, Ordering::SeqCst);
        tokio::task::yield_now().await;
        let state = self.database.lock();
        if state.failing {
            return Err(StoreError::Database {
                operation,
                code: Some("08006".to_owned()),
            });
        }
        Ok(state)
    }
}

impl LimitStore for MemoryLimitStore {
    fn clear_node(&self) -> BoxFuture<'_, Result<(), StoreError>> {
        Box::pin(async move {
            let mut state = self.begin("clear_node").await?;
            if !state.owns_registration(&self.node, self.generation) {
                return Err(StoreError::NotLive);
            }
            for leases in state.leases.values_mut() {
                leases.remove(&self.node);
            }
            for holds in state.holds.values_mut() {
                holds.remove(&self.node);
            }
            if let Some(record) = state.nodes.get_mut(&self.node) {
                record.last_flush_seq = 0;
            }
            Ok(())
        })
    }

    fn claim_window<'a>(
        &'a self,
        key: &'a WindowKey,
        amount: u64,
        limit: u64,
    ) -> BoxFuture<'a, Result<u64, StoreError>> {
        Box::pin(async move {
            let mut state = self.begin("claim_window").await?;
            let used = state.windows.entry(key.clone()).or_default();
            let granted = amount.min(limit.saturating_sub(*used));
            *used += granted;
            Ok(granted)
        })
    }

    fn claim_slots<'a>(
        &'a self,
        key: &'a ScopeKey,
        amount: u32,
        max: u32,
        ttl: Duration,
    ) -> BoxFuture<'a, Result<u32, StoreError>> {
        Box::pin(async move {
            let mut state = self.begin("claim_slots").await?;
            if !state.is_live_owner(&self.node, self.generation, ttl) {
                return Err(StoreError::NotLive);
            }
            let live: Vec<String> = state
                .leases
                .get(key)
                .map(|leases| {
                    leases
                        .keys()
                        .filter(|node| state.is_live(node, ttl))
                        .cloned()
                        .collect()
                })
                .unwrap_or_default();
            let leases = state.leases.entry(key.clone()).or_default();
            leases.retain(|node, _| live.contains(node));
            let leased: u32 = leases.values().sum();
            let granted = amount.min(max.saturating_sub(leased));
            if granted > 0 {
                *leases.entry(self.node.clone()).or_default() += granted;
            }
            Ok(granted)
        })
    }

    fn reserve<'a>(
        &'a self,
        reservations: &'a [Reservation],
        ttl: Duration,
    ) -> BoxFuture<'a, Result<ReserveOutcome, StoreError>> {
        Box::pin(async move {
            let mut state = self.begin("reserve").await?;
            if !state.is_live_owner(&self.node, self.generation, ttl) {
                return Err(StoreError::NotLive);
            }
            let missing: Vec<usize> = reservations
                .iter()
                .enumerate()
                .filter(|(_, reservation)| !state.ledgers.contains_key(&reservation.key))
                .map(|(index, _)| index)
                .collect();
            if !missing.is_empty() {
                return Ok(ReserveOutcome::Missing(missing));
            }
            for (index, reservation) in reservations.iter().enumerate() {
                let spent = state.ledgers.get(&reservation.key).copied().unwrap_or(0);
                let others: u128 = state.holds.get(&reservation.key).map_or(0, |holds| {
                    holds
                        .iter()
                        .filter(|(node, _)| **node != self.node && state.is_live(node, ttl))
                        .map(|(_, reserved)| *reserved)
                        .fold(0, u128::saturating_add)
                });
                let total = spent
                    .saturating_add(reservation.pending_spent)
                    .saturating_add(others)
                    .saturating_add(reservation.own_held)
                    .saturating_add(reservation.amount);
                if total > reservation.limit {
                    return Ok(ReserveOutcome::Exceeded(index));
                }
            }
            for reservation in reservations {
                let held = state
                    .holds
                    .entry(reservation.key.clone())
                    .or_default()
                    .entry(self.node.clone())
                    .or_default();
                *held = held.saturating_add(reservation.amount);
            }
            Ok(ReserveOutcome::Reserved)
        })
    }

    fn seed_ledgers<'a>(
        &'a self,
        seeds: &'a [(LedgerKey, u128)],
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        Box::pin(async move {
            let mut state = self.begin("seed_ledgers").await?;
            for (key, spent) in seeds {
                state.ledgers.entry(key.clone()).or_insert(*spent);
            }
            Ok(())
        })
    }

    fn flush<'a>(
        &'a self,
        batch: &'a FlushBatch,
    ) -> BoxFuture<'a, Result<Vec<(ScopeKey, u32)>, StoreError>> {
        Box::pin(async move {
            let mut state = self.begin("flush").await?;
            if !state.owns_registration(&self.node, self.generation) {
                return Err(StoreError::NotLive);
            }
            let apply_additive = if batch.seq > 0 {
                let record = state.nodes.get_mut(&self.node);
                match record {
                    Some(record) if batch.seq > record.last_flush_seq => {
                        record.last_flush_seq = batch.seq;
                        true
                    }
                    _ => false,
                }
            } else {
                false
            };
            if apply_additive {
                for (key, spent) in &batch.spent {
                    if let Some(ledger) = state.ledgers.get_mut(key) {
                        *ledger = ledger.saturating_add(*spent);
                    }
                }
                for (key, over) in &batch.overage {
                    let used = state.windows.entry(key.clone()).or_default();
                    *used = used.saturating_add(*over);
                }
                for (key, returned) in &batch.returned {
                    if let Some(slots) = state
                        .leases
                        .get_mut(key)
                        .and_then(|leases| leases.get_mut(&self.node))
                    {
                        *slots = slots.saturating_sub(*returned);
                    }
                }
            }
            for holds in state.holds.values_mut() {
                holds.remove(&self.node);
            }
            for (key, reserved) in &batch.holds {
                state
                    .holds
                    .entry(key.clone())
                    .or_default()
                    .insert(self.node.clone(), *reserved);
            }
            let mut leases = Vec::new();
            for (key, by_node) in &mut state.leases {
                by_node.retain(|_, slots| *slots > 0);
                if let Some(slots) = by_node.get(&self.node) {
                    leases.push((key.clone(), *slots));
                }
            }
            if state.fail_after_flush_commit {
                return Err(StoreError::Timeout { operation: "flush" });
            }
            Ok(leases)
        })
    }

    fn prune_windows(&self, before: i64) -> BoxFuture<'_, Result<(), StoreError>> {
        Box::pin(async move {
            let mut state = self.begin("prune_windows").await?;
            state.windows.retain(|key, _| key.start >= before);
            Ok(())
        })
    }
}
