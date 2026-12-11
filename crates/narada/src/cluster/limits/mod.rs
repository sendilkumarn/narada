//! Cluster-wide limits (Milestone 11, sections 6–8): rate and token windows
//! claimed in blocks, concurrency leases, and exact budget and quota
//! ledgers with per-request reservations and flushed settlement.
//!
//! [`node::ClusterLimits`] keeps each node's local share of the shared state
//! and decides when the shared [`LimitStore`] must be consulted. The store
//! is either PostgreSQL ([`postgres::PostgresLimitStore`]) or, in tests, an
//! in-memory database shared by simulated nodes.
//!
//! Every shared row is keyed by the scope and a hash of the scope's limits,
//! so a limit change starts new rows on every node.

#[cfg(test)]
pub(crate) mod memory;
pub(crate) mod node;
pub(crate) mod postgres;
#[cfg(test)]
mod tests;

use std::{future::Future, pin::Pin, sync::Arc, time::Duration};

use ring::digest;

use crate::limits::{
    Limits, Period, Scope,
    admission::{LedgerKind, SpendQuery},
};

/// A boxed future, so that the store traits stay object safe.
pub(crate) type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Local liveness snapshot from the node's heartbeat state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LivenessState {
    /// Whether this node's last successful heartbeat is within the TTL.
    pub(crate) live: bool,
    /// Incremented on every recovery after a lapse or row reclaim so cached
    /// concurrency leases from before the lapse are never reused.
    pub(crate) epoch: u64,
}

/// Reads the node's current liveness and recovery epoch.
pub(crate) type LivenessCheck = Arc<dyn Fn() -> LivenessState + Send + Sync>;

/// How a node shares limits with the cluster.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct ClusterLimitSettings {
    /// The share of a rate or concurrency limit claimed per block
    /// (`cluster.lease_fraction`, 0.001–1.0).
    pub(crate) lease_fraction: f64,
    /// How often settled spend and holds are written (`cluster.flush_millis`).
    pub(crate) flush_interval: Duration,
    /// How long a node counts as live after its last heartbeat
    /// (`cluster.node_ttl_seconds`).
    pub(crate) node_ttl: Duration,
    /// Concurrency slots unused for this long are returned
    /// (`cluster.heartbeat_seconds`).
    pub(crate) heartbeat: Duration,
}

impl ClusterLimitSettings {
    /// The block claimed for `limit`: `max(1, ceil(limit × lease_fraction))`,
    /// at most `limit`. The fraction is applied in parts per million, so the
    /// arithmetic is exact.
    pub(crate) fn block(&self, limit: u64) -> u64 {
        let fraction = if self.lease_fraction.is_finite() {
            self.lease_fraction.clamp(0.0, 1.0)
        } else {
            1.0
        };
        // At most 1 000 000, so the conversion cannot truncate.
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        let ppm = (fraction * 1_000_000.0).round() as u128;
        let block = (u128::from(limit) * ppm).div_ceil(1_000_000);
        u64::try_from(block).unwrap_or(limit).clamp(1, limit.max(1))
    }
}

/// A limited scope's identity in shared rows: the scope and a hash of all
/// of its limits.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct ScopeKey {
    pub(crate) scope: Arc<str>,
    pub(crate) hash: Arc<str>,
}

impl ScopeKey {
    pub(crate) fn new(scope: &Scope, limits: &Limits) -> Self {
        Self {
            scope: scope_id(scope).into(),
            hash: limits_hash(limits).into(),
        }
    }
}

/// A stable, unambiguous text form of a scope.
fn scope_id(scope: &Scope) -> String {
    match scope {
        Scope::Key(key) => format!("key:{key}"),
        Scope::Team { organization, team } => {
            format!("team:{}:{organization}:{team}", organization.len())
        }
        Scope::Organization(organization) => format!("organization:{organization}"),
    }
}

/// The first 16 bytes of the SHA-256 of a canonical form of `limits`, in
/// hex. Identical limits hash identically on every node and version of this
/// milestone.
fn limits_hash(limits: &Limits) -> String {
    fn period(period: Period) -> &'static str {
        match period {
            Period::Daily => "daily",
            Period::Monthly => "monthly",
            Period::Total => "total",
        }
    }
    fn optional<T: std::fmt::Display>(value: Option<T>) -> String {
        value.map_or_else(|| "-".to_owned(), |value| value.to_string())
    }
    let canonical = format!(
        "v1|rpm={}|tpm={}|concurrent={}|budget={}|quota={}",
        optional(limits.requests_per_minute),
        optional(limits.tokens_per_minute),
        optional(limits.max_concurrent_requests),
        optional(
            limits
                .budget
                .map(|(amount, budget)| format!("{amount}/{}", period(budget)))
        ),
        optional(
            limits
                .token_quota
                .map(|(amount, quota)| format!("{amount}/{}", period(quota)))
        ),
    );
    let digest = digest::digest(&digest::SHA256, canonical.as_bytes());
    digest.as_ref()[..16]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// A per-minute window limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum WindowKind {
    Requests,
    Tokens,
}

impl WindowKind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Requests => "requests",
            Self::Tokens => "tokens",
        }
    }
}

/// One UTC-minute window of a scope's rate or token limit.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct WindowKey {
    pub(crate) scope: ScopeKey,
    pub(crate) kind: WindowKind,
    /// Seconds since the Unix epoch of the window's first second.
    pub(crate) start: i64,
}

pub(crate) fn ledger_kind_str(kind: LedgerKind) -> &'static str {
    match kind {
        LedgerKind::Budget => "budget",
        LedgerKind::Quota => "quota",
    }
}

/// One period of a scope's budget (picodollars) or token quota (tokens).
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct LedgerKey {
    pub(crate) scope: ScopeKey,
    pub(crate) kind: LedgerKind,
    /// The period key of `limits::period::current`.
    pub(crate) period: u64,
}

/// One ledger reservation of an admission.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Reservation {
    pub(crate) key: LedgerKey,
    pub(crate) limit: u128,
    pub(crate) amount: u128,
    /// Spend this node settled but has not flushed yet.
    pub(crate) pending_spent: u128,
    /// This node's outstanding reservations, authoritative over its stored
    /// hold.
    pub(crate) own_held: u128,
}

/// The result of [`LimitStore::reserve`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ReserveOutcome {
    /// Every reservation was added to this node's holds.
    Reserved,
    /// The reservation at this index would exceed its limit; nothing was
    /// reserved.
    Exceeded(usize),
    /// The ledgers at these indexes have no row yet and need seeding;
    /// nothing was reserved.
    Missing(Vec<usize>),
}

/// What a flush writes, in one transaction.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct FlushBatch {
    /// Monotonic per-process sequence number for the additive updates
    /// (`spent`, `overage`, `returned`); `0` when there are none.
    pub(crate) seq: u64,
    /// This node's outstanding reservations; they replace all of its holds.
    pub(crate) holds: Vec<(LedgerKey, u128)>,
    /// Settled spend to add to each ledger.
    pub(crate) spent: Vec<(LedgerKey, u128)>,
    /// Token usage above the estimate to add to each window.
    pub(crate) overage: Vec<(WindowKey, u64)>,
    /// Concurrency slots this node returns.
    pub(crate) returned: Vec<(ScopeKey, u32)>,
}

/// Why a store operation failed. Messages never carry database details
/// beyond the operation and the PostgreSQL error code.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum StoreError {
    #[error("limit store operation {operation} failed")]
    Database {
        operation: &'static str,
        /// The PostgreSQL error code (SQLSTATE), when the server sent one.
        code: Option<String>,
    },
    #[error("limit store operation {operation} timed out")]
    Timeout { operation: &'static str },
    #[error("this node is not live in the cluster")]
    NotLive,
    #[error("stored spend is unavailable for seeding")]
    Spend,
}

impl StoreError {
    pub(crate) fn operation(&self) -> &'static str {
        match self {
            Self::Database { operation, .. } | Self::Timeout { operation } => operation,
            Self::NotLive => "liveness",
            Self::Spend => "seed_spend",
        }
    }

    pub(crate) fn code(&self) -> Option<&str> {
        match self {
            Self::Database { code, .. } => code.as_deref(),
            Self::Timeout { .. } => Some("timeout"),
            Self::NotLive => Some("not_live"),
            Self::Spend => None,
        }
    }
}

/// The shared limit state of the cluster, bound to one node. Every
/// operation is atomic: concurrent nodes can never take a window, the live
/// leases, or a ledger past its limit.
pub(crate) trait LimitStore: Send + Sync {
    /// Deletes this node's leases and holds (a previous process with the
    /// same id, or a graceful shutdown).
    fn clear_node(&self) -> BoxFuture<'_, Result<(), StoreError>>;

    /// Adds up to `amount` to the window's used allowance without taking it
    /// past `limit`; returns the amount granted (0 when exhausted).
    fn claim_window<'a>(
        &'a self,
        key: &'a WindowKey,
        amount: u64,
        limit: u64,
    ) -> BoxFuture<'a, Result<u64, StoreError>>;

    /// Adds up to `amount` slots to this node's lease without taking the
    /// leases of live nodes past `max`; returns the slots granted. Leases of
    /// nodes whose heartbeat is older than `ttl` stop counting and are
    /// deleted. Fails with [`StoreError::NotLive`] if this node is not live.
    fn claim_slots<'a>(
        &'a self,
        key: &'a ScopeKey,
        amount: u32,
        max: u32,
        ttl: Duration,
    ) -> BoxFuture<'a, Result<u32, StoreError>>;

    /// In one transaction, with each ledger row locked: admits only if, for
    /// every reservation, spent + pending spend + the holds of other live
    /// nodes + this node's own holds + the amount stays within the limit;
    /// then adds the amounts to this node's holds. Fails with
    /// [`StoreError::NotLive`] if this node is not live.
    fn reserve<'a>(
        &'a self,
        reservations: &'a [Reservation],
        ttl: Duration,
    ) -> BoxFuture<'a, Result<ReserveOutcome, StoreError>>;

    /// Creates missing ledger rows with the given spend; rows created
    /// concurrently by other nodes are kept.
    fn seed_ledgers<'a>(
        &'a self,
        seeds: &'a [(LedgerKey, u128)],
    ) -> BoxFuture<'a, Result<(), StoreError>>;

    /// Writes `batch` in one transaction and returns this node's stored
    /// leases afterwards.
    fn flush<'a>(
        &'a self,
        batch: &'a FlushBatch,
    ) -> BoxFuture<'a, Result<Vec<(ScopeKey, u32)>, StoreError>>;

    /// Deletes windows that started before `before` (best effort; at most
    /// one node prunes at a time).
    fn prune_windows(&self, before: i64) -> BoxFuture<'_, Result<(), StoreError>>;
}

/// The sum of stored usage that seeds a new ledger row (Milestone 9
/// seeding): for each query, the cost in picodollars of a budget or the
/// tokens of a quota.
pub(crate) trait SpendSource: Send + Sync {
    fn spend<'a>(
        &'a self,
        queries: &'a [SpendQuery],
    ) -> BoxFuture<'a, Result<Vec<u128>, StoreError>>;
}
