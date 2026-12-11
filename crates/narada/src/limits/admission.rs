//! All-or-nothing admission across levels and the request guard that
//! reconciles reservations with metered usage and releases them.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::SystemTime,
};

use tokio::time::Instant;

use super::{
    Estimate, Level, Limits, Rejection, Scope, bucket::TokenBucket, ledger::Ledger, period,
};
use crate::{
    cluster::limits::{
        LedgerKey, ScopeKey, WindowKey, WindowKind,
        node::{ClusterLimits, LedgerRefusal, LedgerRequest, Refusal},
    },
    metering::{Usage, pricing::Picodollars},
};

pub(crate) type WallClock = Arc<dyn Fn() -> SystemTime + Send + Sync>;

/// Limit state for every configured scope with limits: per process
/// (Milestone 8), or shared with the cluster when built with
/// [`Limiter::clustered`].
pub(crate) struct Limiter {
    scopes: HashMap<Scope, Arc<Mutex<ScopeState>>>,
    needs_estimate: bool,
    wall_clock: WallClock,
    cluster: Option<Clustered>,
}

/// The cluster's limits and each scope's key in the shared store.
struct Clustered {
    limits: ClusterLimits,
    keys: HashMap<Scope, ScopeKey>,
}

/// Why [`Limiter::acquire`] refused a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Denied {
    /// A limit at this level refused it.
    Limited(Level, Rejection),
    /// The cluster's limit store was needed and could not be used.
    Unavailable,
}

/// The result of [`Limiter::reconfigure`].
pub(crate) struct Reconfigured {
    pub(crate) limiter: Limiter,
    /// New or changed scopes with a budget or quota: their ledgers start
    /// empty and need seeding from stored usage.
    pub(crate) fresh: Vec<Scope>,
}

/// A budget (cost in picodollars) or token quota ledger.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum LedgerKind {
    Budget,
    Quota,
}

/// Stored spend needed to seed one ledger: the sum of the scope's usage
/// (cost for a budget, tokens for a quota) with `timestamp >= since`, or of
/// all retained usage when `since` is `None` (`total`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SpendQuery {
    pub(crate) scope: Scope,
    pub(crate) kind: LedgerKind,
    pub(crate) since: Option<SystemTime>,
}

/// The mutable state of one scope. Buckets start full on first use.
struct ScopeState {
    limits: Limits,
    in_flight: u32,
    requests: Option<TokenBucket>,
    tokens: Option<TokenBucket>,
    budget: Option<Ledger>,
    quota: Option<Ledger>,
}

/// What one admission acquired in one scope.
struct Taken {
    state: Arc<Mutex<ScopeState>>,
    concurrency: bool,
    request: bool,
    /// Tokens taken from the tokens-per-minute bucket (clamped estimate).
    tokens: Option<u64>,
    /// Period key of the budget reservation.
    budget: Option<u64>,
    /// Period key of the quota reservation.
    quota: Option<u64>,
}

impl Limiter {
    /// Builds state for `scopes`; scopes with empty limits are skipped.
    pub(crate) fn new(scopes: Vec<(Scope, Limits)>) -> Self {
        Self::with_wall_clock(scopes, Arc::new(SystemTime::now))
    }

    fn with_wall_clock(scopes: Vec<(Scope, Limits)>, wall_clock: WallClock) -> Self {
        let scopes = scopes
            .into_iter()
            .filter(|(_, limits)| !limits.is_empty())
            .map(|(scope, limits)| (scope, fresh_state(limits)))
            .collect();
        Self::from_states(scopes, wall_clock)
    }

    /// Builds a limiter for `scopes` that enforces their limits across the
    /// cluster through `cluster`. Scopes with empty limits are skipped.
    pub(crate) fn clustered(scopes: Vec<(Scope, Limits)>, cluster: ClusterLimits) -> Self {
        Self::clustered_with_wall_clock(scopes, cluster, Arc::new(SystemTime::now))
    }

    pub(crate) fn clustered_with_wall_clock(
        scopes: Vec<(Scope, Limits)>,
        cluster: ClusterLimits,
        wall_clock: WallClock,
    ) -> Self {
        let scopes = scopes
            .into_iter()
            .filter(|(_, limits)| !limits.is_empty())
            .map(|(scope, limits)| (scope, fresh_state(limits)))
            .collect();
        Self::from_parts(scopes, wall_clock, Some(cluster))
    }

    fn from_states(scopes: HashMap<Scope, Arc<Mutex<ScopeState>>>, wall_clock: WallClock) -> Self {
        Self::from_parts(scopes, wall_clock, None)
    }

    fn from_parts(
        scopes: HashMap<Scope, Arc<Mutex<ScopeState>>>,
        wall_clock: WallClock,
        cluster: Option<ClusterLimits>,
    ) -> Self {
        let needs_estimate = scopes
            .values()
            .any(|state| lock(state).limits.needs_estimate());
        let cluster = cluster.map(|limits| Clustered {
            keys: scopes
                .iter()
                .map(|(scope, state)| (scope.clone(), ScopeKey::new(scope, &lock(state).limits)))
                .collect(),
            limits,
        });
        Self {
            scopes,
            needs_estimate,
            wall_clock,
            cluster,
        }
    }

    /// Builds the limiter for a new configuration, keeping the state of each
    /// scope whose limits are unchanged: its in-flight count, buckets, and
    /// ledgers carry over, shared with this limiter. New scopes and scopes
    /// whose limits changed start fresh (full buckets, nothing in flight,
    /// empty ledgers). Removed scopes are dropped; admissions already holding
    /// their state settle on it. Scopes with empty limits are skipped, and
    /// the wall clock is kept.
    ///
    /// A clustered limiter stays clustered. Its shared state is keyed by a
    /// hash of each scope's limits, so changed scopes start new shared rows
    /// (seeded from stored usage by the cluster) and `fresh` is empty.
    pub(crate) fn reconfigure(&self, scopes: Vec<(Scope, Limits)>) -> Reconfigured {
        if let Some(cluster) = &self.cluster {
            return Reconfigured {
                limiter: Self::clustered_with_wall_clock(
                    scopes,
                    cluster.limits.clone(),
                    Arc::clone(&self.wall_clock),
                ),
                fresh: Vec::new(),
            };
        }
        // As in `new`, a scope listed twice takes its last limits.
        let configured: HashMap<Scope, Limits> = scopes
            .into_iter()
            .filter(|(_, limits)| !limits.is_empty())
            .collect();
        let mut fresh = Vec::new();
        let scopes = configured
            .into_iter()
            .map(|(scope, limits)| {
                let kept = self
                    .scopes
                    .get(&scope)
                    .filter(|state| lock(state).limits == limits);
                let state = match kept {
                    Some(state) => Arc::clone(state),
                    None => {
                        if limits.budget.is_some() || limits.token_quota.is_some() {
                            fresh.push(scope.clone());
                        }
                        fresh_state(limits)
                    }
                };
                (scope, state)
            })
            .collect();
        Reconfigured {
            limiter: Self::from_states(scopes, Arc::clone(&self.wall_clock)),
            fresh,
        }
    }

    /// One query per budget or quota ledger of `scopes` (every limited scope
    /// when `None`; scopes without such a ledger are skipped), with the start
    /// of the period containing `now`. A scope with both a budget and a
    /// quota yields two queries, since their periods may differ.
    pub(crate) fn spend_queries(
        &self,
        scopes: Option<&[Scope]>,
        now: SystemTime,
    ) -> Vec<SpendQuery> {
        let mut queries = Vec::new();
        if self.cluster.is_some() {
            // The cluster seeds its shared ledgers itself.
            return queries;
        }
        let mut push = |scope: &Scope, state: &Arc<Mutex<ScopeState>>| {
            let limits = lock(state).limits;
            if let Some((_, budget_period)) = limits.budget {
                queries.push(SpendQuery {
                    scope: scope.clone(),
                    kind: LedgerKind::Budget,
                    since: period::start(budget_period, now),
                });
            }
            if let Some((_, quota_period)) = limits.token_quota {
                queries.push(SpendQuery {
                    scope: scope.clone(),
                    kind: LedgerKind::Quota,
                    since: period::start(quota_period, now),
                });
            }
        };
        match scopes {
            Some(scopes) => {
                for scope in scopes {
                    if let Some(state) = self.scopes.get(scope) {
                        push(scope, state);
                    }
                }
            }
            None => {
                for (scope, state) in &self.scopes {
                    push(scope, state);
                }
            }
        }
        queries
    }

    /// Adds `amount` already spent in the period containing `now` to the
    /// scope's budget (picodollars) or quota (tokens) ledger. Use it once
    /// per fresh ledger, with the sum of stored usage since the query's
    /// `since` and the same `now`; it rolls off when that period ends.
    /// Returns whether the scope has such a ledger.
    pub(crate) fn seed_spend(
        &self,
        scope: &Scope,
        kind: LedgerKind,
        amount: u128,
        now: SystemTime,
    ) -> bool {
        let Some(state) = self.scopes.get(scope) else {
            return false;
        };
        let mut state = lock(state);
        let ledger = match kind {
            LedgerKind::Budget => &mut state.budget,
            LedgerKind::Quota => &mut state.quota,
        };
        match ledger {
            Some(ledger) => {
                ledger.seed(amount, now);
                true
            }
            None => false,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.scopes.is_empty()
    }

    /// Whether any scope's limits need a token or cost estimate.
    pub(crate) fn needs_estimate(&self) -> bool {
        self.needs_estimate
    }

    /// Admits a request across `scopes`, in check order (key, team,
    /// organization), with the process's clocks: locally, or across the
    /// cluster for a clustered limiter. Scopes without limits are ignored.
    /// All-or-nothing: on any failure, and if the returned future is
    /// dropped, everything taken is released.
    ///
    /// In a cluster, each scope's concurrency, request, and token checks
    /// run first, from this node's lease and claimed allowance (claiming
    /// new blocks from the store when short); then every budget and quota
    /// is reserved in one store transaction. Requests within allowance
    /// already claimed never wait on the store.
    ///
    /// # Errors
    /// Returns the level and reason of the first failing check, or
    /// [`Denied::Unavailable`] if the store was needed and failed.
    pub(crate) async fn acquire(
        &self,
        scopes: &[Scope],
        estimate: Estimate,
    ) -> Result<Admission, Denied> {
        let wall = (self.wall_clock)();
        let Some(cluster) = &self.cluster else {
            return self
                .admit(scopes, estimate, Instant::now(), wall)
                .map_err(|(level, rejection)| Denied::Limited(level, rejection));
        };
        let mut pending = PendingHold(ClusterHold {
            limits: cluster.limits.clone(),
            slots: Vec::new(),
            windows: Vec::new(),
            ledgers: Vec::new(),
        });
        let mut ledgers = Vec::new();
        let mut levels = Vec::new();
        for scope in scopes {
            let (Some(state), Some(key)) = (self.scopes.get(scope), cluster.keys.get(scope)) else {
                continue;
            };
            let limits = lock(state).limits;
            let level = scope.level();
            let refused = |refusal| match refusal {
                Refusal::Limited(rejection) => Denied::Limited(level, rejection),
                Refusal::Unavailable => Denied::Unavailable,
            };
            if let Some(max) = limits.max_concurrent_requests {
                cluster
                    .limits
                    .acquire_slot(key, max)
                    .await
                    .map_err(refused)?;
                pending.hold().slots.push(key.clone());
            }
            for (kind, limit, amount) in [
                (
                    WindowKind::Requests,
                    limits.requests_per_minute.map(u64::from),
                    1,
                ),
                (
                    WindowKind::Tokens,
                    limits.tokens_per_minute,
                    estimate.tokens,
                ),
            ] {
                let Some(limit) = limit else {
                    continue;
                };
                let amount = amount.min(limit);
                let start = cluster
                    .limits
                    .take_window(key, kind, limit, amount, wall)
                    .await
                    .map_err(refused)?;
                pending.hold().windows.push((
                    WindowKey {
                        scope: key.clone(),
                        kind,
                        start,
                    },
                    amount,
                ));
            }
            if let Some((limit, budget_period)) = limits.budget {
                ledgers.push(ledger_request(
                    scope,
                    key,
                    LedgerKind::Budget,
                    (limit, budget_period),
                    estimate.cost,
                    wall,
                ));
                levels.push(level);
            }
            if let Some((limit, quota_period)) = limits.token_quota {
                ledgers.push(ledger_request(
                    scope,
                    key,
                    LedgerKind::Quota,
                    (u128::from(limit), quota_period),
                    u128::from(estimate.tokens),
                    wall,
                ));
                levels.push(level);
            }
        }
        if !ledgers.is_empty() {
            match cluster.limits.reserve(&ledgers, wall).await {
                Ok(()) => {
                    pending.hold().ledgers = ledgers
                        .into_iter()
                        .map(|request| (request.key, request.amount))
                        .collect();
                }
                Err(LedgerRefusal::Limited(index)) => {
                    let (Some(request), Some(level)) = (ledgers.get(index), levels.get(index))
                    else {
                        return Err(Denied::Unavailable);
                    };
                    let retry_after_seconds = period::current(request.period, wall).1;
                    let rejection = match request.key.kind {
                        LedgerKind::Budget => Rejection::BudgetExceeded {
                            retry_after_seconds,
                        },
                        LedgerKind::Quota => Rejection::QuotaExceeded {
                            retry_after_seconds,
                        },
                    };
                    return Err(Denied::Limited(*level, rejection));
                }
                Err(LedgerRefusal::Unavailable) => return Err(Denied::Unavailable),
            }
        }
        let hold = pending.finish();
        if hold.is_empty() {
            return Ok(Admission::none());
        }
        Ok(Admission {
            inner: Some(Arc::new(Inner {
                taken: Vec::new(),
                cluster: Some(hold),
                estimate,
                records: Mutex::new(Records::default()),
                wall_clock: Arc::clone(&self.wall_clock),
            })),
        })
    }

    /// Admits a request across `scopes` with the local, per-process state,
    /// in check order (key, team, organization); scopes without limits are
    /// ignored. All-or-nothing: on any failure everything taken is released.
    ///
    /// # Errors
    /// Returns the level and reason of the first failing check.
    pub(crate) fn admit(
        &self,
        scopes: &[Scope],
        estimate: Estimate,
        now: Instant,
        wall: SystemTime,
    ) -> Result<Admission, (Level, Rejection)> {
        let mut taken = Vec::new();
        for scope in scopes {
            let Some(state) = self.scopes.get(scope) else {
                continue;
            };
            match take(state, estimate, now, wall) {
                Ok(scope_taken) => taken.push(scope_taken),
                Err(rejection) => {
                    for scope_taken in &taken {
                        scope_taken.settle(Actual::released(estimate), now, wall);
                    }
                    return Err((scope.level(), rejection));
                }
            }
        }
        if taken.is_empty() {
            return Ok(Admission::none());
        }
        Ok(Admission {
            inner: Some(Arc::new(Inner {
                taken,
                cluster: None,
                estimate,
                records: Mutex::new(Records::default()),
                wall_clock: Arc::clone(&self.wall_clock),
            })),
        })
    }
}

fn ledger_request(
    scope: &Scope,
    key: &ScopeKey,
    kind: LedgerKind,
    (limit, ledger_period): (u128, super::Period),
    amount: u128,
    wall: SystemTime,
) -> LedgerRequest {
    LedgerRequest {
        scope: scope.clone(),
        key: LedgerKey {
            scope: key.clone(),
            kind,
            period: period::current(ledger_period, wall).0,
        },
        limit,
        period: ledger_period,
        amount,
    }
}

/// What one admission took from the cluster's limits on this node.
struct ClusterHold {
    limits: ClusterLimits,
    slots: Vec<ScopeKey>,
    /// Windows and the amounts taken from them.
    windows: Vec<(WindowKey, u64)>,
    /// Ledgers and the amounts reserved in them.
    ledgers: Vec<(LedgerKey, u128)>,
}

impl ClusterHold {
    fn is_empty(&self) -> bool {
        self.slots.is_empty() && self.windows.is_empty() && self.ledgers.is_empty()
    }

    /// Replaces everything taken with `actual`, locally and without
    /// waiting: slots return to the lease, window allowance is refunded or
    /// charged, and ledger reservations become settled spend that the next
    /// flush writes.
    fn settle(&self, actual: Actual) {
        for key in &self.slots {
            self.limits.release_slot(key);
        }
        for (key, taken) in &self.windows {
            let used = match key.kind {
                WindowKind::Requests => u64::from(actual.consumed_request),
                WindowKind::Tokens => actual.tokens,
            };
            self.limits.settle_window(key, *taken, used);
        }
        for (key, reserved) in &self.ledgers {
            let spent = match key.kind {
                LedgerKind::Budget => actual.cost,
                LedgerKind::Quota => u128::from(actual.tokens),
            };
            self.limits.settle_ledger(key, *reserved, spent);
        }
    }
}

/// What an admission in progress took; released if it is dropped before
/// [`PendingHold::finish`].
struct PendingHold(ClusterHold);

impl PendingHold {
    fn hold(&mut self) -> &mut ClusterHold {
        &mut self.0
    }

    /// Hands what was taken to the admission.
    fn finish(mut self) -> ClusterHold {
        ClusterHold {
            limits: self.0.limits.clone(),
            slots: std::mem::take(&mut self.0.slots),
            windows: std::mem::take(&mut self.0.windows),
            ledgers: std::mem::take(&mut self.0.ledgers),
        }
    }
}

impl Drop for PendingHold {
    fn drop(&mut self) {
        self.0.settle(Actual::released(Estimate::default()));
    }
}

fn fresh_state(limits: Limits) -> Arc<Mutex<ScopeState>> {
    Arc::new(Mutex::new(ScopeState {
        limits,
        in_flight: 0,
        requests: None,
        tokens: None,
        budget: limits
            .budget
            .map(|(limit, period)| Ledger::new(limit, period)),
        quota: limits
            .token_quota
            .map(|(limit, period)| Ledger::new(u128::from(limit), period)),
    }))
}

/// Runs the checks of one scope in order, releasing what this scope took if
/// a later check fails.
fn take(
    state: &Arc<Mutex<ScopeState>>,
    estimate: Estimate,
    now: Instant,
    wall: SystemTime,
) -> Result<Taken, Rejection> {
    let mut taken = Taken {
        state: Arc::clone(state),
        concurrency: false,
        request: false,
        tokens: None,
        budget: None,
        quota: None,
    };
    let mut guard = lock(state);
    let result = take_locked(&mut guard, &mut taken, estimate, now, wall);
    if result.is_err() {
        taken.release_locked(&mut guard, Actual::released(estimate), now, wall);
    }
    drop(guard);
    result.map(|()| taken)
}

fn take_locked(
    state: &mut ScopeState,
    taken: &mut Taken,
    estimate: Estimate,
    now: Instant,
    wall: SystemTime,
) -> Result<(), Rejection> {
    let limits = state.limits;
    if let Some(max) = limits.max_concurrent_requests {
        if state.in_flight >= max {
            return Err(Rejection::ConcurrencyLimited);
        }
        state.in_flight += 1;
        taken.concurrency = true;
    }
    if let Some(per_minute) = limits.requests_per_minute {
        state
            .requests
            .get_or_insert_with(|| TokenBucket::new(u64::from(per_minute), now))
            .try_take(1, now)
            .map_err(|retry_after_seconds| Rejection::RateLimited {
                retry_after_seconds,
            })?;
        taken.request = true;
    }
    if let Some(per_minute) = limits.tokens_per_minute {
        let amount = estimate.tokens.min(per_minute);
        state
            .tokens
            .get_or_insert_with(|| TokenBucket::new(per_minute, now))
            .try_take(amount, now)
            .map_err(|retry_after_seconds| Rejection::RateLimited {
                retry_after_seconds,
            })?;
        taken.tokens = Some(amount);
    }
    if let Some(ledger) = &mut state.budget {
        let key = ledger
            .try_reserve(estimate.cost, wall)
            .map_err(|retry_after_seconds| Rejection::BudgetExceeded {
                retry_after_seconds,
            })?;
        taken.budget = Some(key);
    }
    if let Some(ledger) = &mut state.quota {
        let key = ledger
            .try_reserve(u128::from(estimate.tokens), wall)
            .map_err(|retry_after_seconds| Rejection::QuotaExceeded {
                retry_after_seconds,
            })?;
        taken.quota = Some(key);
    }
    Ok(())
}

/// What a request actually consumed, replacing its reservations.
#[derive(Clone, Copy)]
struct Actual {
    estimate: Estimate,
    /// Whether the request token stays taken (`false` on admission rollback).
    consumed_request: bool,
    tokens: u64,
    cost: Picodollars,
}

impl Actual {
    /// Undoes an admission completely.
    fn released(estimate: Estimate) -> Self {
        Self {
            estimate,
            consumed_request: false,
            tokens: 0,
            cost: 0,
        }
    }
}

impl Taken {
    fn settle(&self, actual: Actual, now: Instant, wall: SystemTime) {
        let mut guard = lock(&self.state);
        self.release_locked(&mut guard, actual, now, wall);
    }

    fn release_locked(
        &self,
        state: &mut ScopeState,
        actual: Actual,
        now: Instant,
        wall: SystemTime,
    ) {
        if self.concurrency {
            state.in_flight = state.in_flight.saturating_sub(1);
        }
        if self.request
            && !actual.consumed_request
            && let Some(bucket) = &mut state.requests
        {
            bucket.refund(1, now);
        }
        if let (Some(taken), Some(bucket)) = (self.tokens, &mut state.tokens) {
            if actual.tokens <= taken {
                bucket.refund(taken - actual.tokens, now);
            } else {
                bucket.charge(actual.tokens - taken, now);
            }
        }
        if let (Some(key), Some(ledger)) = (self.budget, &mut state.budget) {
            ledger.settle(key, actual.estimate.cost, actual.cost, wall);
        }
        if let (Some(key), Some(ledger)) = (self.quota, &mut state.quota) {
            ledger.settle(
                key,
                u128::from(actual.estimate.tokens),
                u128::from(actual.tokens),
                wall,
            );
        }
    }
}

/// A request's reservations. Cheap to clone; when the last clone drops, the
/// reservations are reconciled with the recorded usage and released exactly
/// once.
#[derive(Clone)]
pub(crate) struct Admission {
    inner: Option<Arc<Inner>>,
}

struct Inner {
    taken: Vec<Taken>,
    cluster: Option<ClusterHold>,
    estimate: Estimate,
    records: Mutex<Records>,
    wall_clock: WallClock,
}

#[derive(Default)]
struct Records {
    attempts: u32,
    tokens: u64,
    cost: Picodollars,
    not_sent: bool,
}

impl Admission {
    /// An admission that holds nothing (static keys, unlimited principals).
    pub(crate) fn none() -> Self {
        Self { inner: None }
    }

    /// Records one upstream attempt's metered result. Unknown usage counts
    /// as the estimate; unknown cost counts as the estimated cost.
    pub(crate) fn record(&self, usage: Option<Usage>, cost: Option<Picodollars>) {
        let Some(inner) = &self.inner else {
            return;
        };
        let (tokens, cost) = match usage {
            Some(usage) => (
                usage
                    .input_tokens
                    .saturating_add(usage.output_tokens)
                    .saturating_add(usage.cache_read_tokens)
                    .saturating_add(usage.cache_write_tokens),
                cost.unwrap_or(inner.estimate.cost),
            ),
            None => (inner.estimate.tokens, inner.estimate.cost),
        };
        let mut records = lock(&inner.records);
        records.attempts = records.attempts.saturating_add(1);
        records.tokens = records.tokens.saturating_add(tokens);
        records.cost = records.cost.saturating_add(cost);
    }

    /// Marks the request as never having reached a provider: without
    /// recorded attempts, its reservations are released with nothing spent.
    pub(crate) fn not_sent(&self) {
        if let Some(inner) = &self.inner {
            lock(&inner.records).not_sent = true;
        }
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        let records = self
            .records
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        let (tokens, cost) = if records.attempts > 0 {
            (records.tokens, records.cost)
        } else if records.not_sent {
            (0, 0)
        } else {
            (self.estimate.tokens, self.estimate.cost)
        };
        let actual = Actual {
            estimate: self.estimate,
            consumed_request: true,
            tokens,
            cost,
        };
        let now = Instant::now();
        let wall = (self.wall_clock)();
        for taken in &self.taken {
            taken.settle(actual, now, wall);
        }
        if let Some(hold) = &self.cluster {
            hold.settle(actual);
        }
    }
}

/// Locks a mutex, tolerating poisoning: the protected counters stay
/// consistent because no update panics midway.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Barrier,
            atomic::{AtomicU64, Ordering},
        },
        thread,
        time::{Duration, UNIX_EPOCH},
    };

    use tokio::time::advance;

    use super::*;
    use crate::limits::Period;

    const DAY: u64 = 86_400;

    fn key() -> Scope {
        Scope::Key("key-1".into())
    }

    fn team() -> Scope {
        Scope::Team {
            organization: "org-1".into(),
            team: "team-1".into(),
        }
    }

    fn organization() -> Scope {
        Scope::Organization("org-1".into())
    }

    fn all() -> [Scope; 3] {
        [key(), team(), organization()]
    }

    fn estimate(tokens: u64, cost: Picodollars) -> Estimate {
        Estimate { tokens, cost }
    }

    fn usage(input: u64, output: u64, cache_read: u64, cache_write: u64) -> Usage {
        Usage {
            input_tokens: input,
            output_tokens: output,
            cache_read_tokens: cache_read,
            cache_write_tokens: cache_write,
        }
    }

    /// A wall clock the test can move, starting on day 20000.
    fn wall_clock() -> (Arc<AtomicU64>, WallClock) {
        let seconds = Arc::new(AtomicU64::new(20_000 * DAY));
        let clock = Arc::clone(&seconds);
        (
            seconds,
            Arc::new(move || UNIX_EPOCH + Duration::from_secs(clock.load(Ordering::SeqCst))),
        )
    }

    fn wall(seconds: &AtomicU64) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(seconds.load(Ordering::SeqCst))
    }

    fn limiter(scopes: Vec<(Scope, Limits)>) -> (Limiter, Arc<AtomicU64>) {
        let (seconds, clock) = wall_clock();
        (Limiter::with_wall_clock(scopes, clock), seconds)
    }

    fn admit(
        limiter: &Limiter,
        seconds: &AtomicU64,
        tokens: u64,
        cost: Picodollars,
    ) -> Result<Admission, (Level, Rejection)> {
        limiter.admit(
            &all(),
            estimate(tokens, cost),
            Instant::now(),
            wall(seconds),
        )
    }

    #[test]
    fn empty_limits_are_skipped() {
        let (limiter, seconds) = limiter(vec![(key(), Limits::default())]);
        assert!(limiter.is_empty());
        assert!(!limiter.needs_estimate());
        let admission = admit(&limiter, &seconds, 10, 10).unwrap();
        assert!(admission.inner.is_none());
    }

    #[test]
    fn estimates_are_needed_only_for_token_and_cost_limits() {
        let (unlimited_rates, _) = limiter(vec![(
            key(),
            Limits {
                requests_per_minute: Some(1),
                max_concurrent_requests: Some(1),
                ..Limits::default()
            },
        )]);
        assert!(!unlimited_rates.is_empty());
        assert!(!unlimited_rates.needs_estimate());
        for limits in [
            Limits {
                tokens_per_minute: Some(1),
                ..Limits::default()
            },
            Limits {
                budget: Some((1, Period::Daily)),
                ..Limits::default()
            },
            Limits {
                token_quota: Some((1, Period::Total)),
                ..Limits::default()
            },
        ] {
            let (estimating, _) = limiter(vec![
                (
                    key(),
                    Limits {
                        requests_per_minute: Some(1),
                        ..Limits::default()
                    },
                ),
                (organization(), limits),
            ]);
            assert!(estimating.needs_estimate());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn checks_run_in_order_and_report_the_failing_level() {
        let (limiter, seconds) = limiter(vec![
            (
                key(),
                Limits {
                    max_concurrent_requests: Some(1),
                    requests_per_minute: Some(1),
                    ..Limits::default()
                },
            ),
            (
                team(),
                Limits {
                    tokens_per_minute: Some(100),
                    ..Limits::default()
                },
            ),
            (
                organization(),
                Limits {
                    budget: Some((1_000, Period::Daily)),
                    token_quota: Some((1_000, Period::Monthly)),
                    ..Limits::default()
                },
            ),
        ]);
        let held = admit(&limiter, &seconds, 10, 10).unwrap();
        // Concurrency is checked before the request rate.
        assert_eq!(
            admit(&limiter, &seconds, 10, 10).err(),
            Some((Level::Key, Rejection::ConcurrencyLimited))
        );
        drop(held);
        assert_eq!(
            admit(&limiter, &seconds, 10, 10).err(),
            Some((
                Level::Key,
                Rejection::RateLimited {
                    retry_after_seconds: 60
                }
            ))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_later_level_failing_rolls_back_every_earlier_level() {
        let key_limits = Limits {
            max_concurrent_requests: Some(1),
            requests_per_minute: Some(1),
            tokens_per_minute: Some(100),
            budget: Some((100, Period::Daily)),
            token_quota: Some((100, Period::Daily)),
        };
        let (limiter, seconds) = limiter(vec![
            (key(), key_limits),
            (team(), key_limits),
            (
                organization(),
                Limits {
                    token_quota: Some((50, Period::Daily)),
                    ..Limits::default()
                },
            ),
        ]);
        assert_eq!(
            admit(&limiter, &seconds, 60, 60).err(),
            Some((
                Level::Organization,
                Rejection::QuotaExceeded {
                    retry_after_seconds: Some(DAY)
                }
            ))
        );
        // Nothing was kept: the key and team can still admit their full
        // limits (concurrency slot, request token, 100 tokens, budget, quota).
        let admission = limiter
            .admit(
                &[key(), team()],
                estimate(100, 100),
                Instant::now(),
                wall(&seconds),
            )
            .unwrap();
        drop(admission);
    }

    #[tokio::test(start_paused = true)]
    async fn a_later_check_failing_rolls_back_the_same_level() {
        let (limiter, seconds) = limiter(vec![(
            key(),
            Limits {
                max_concurrent_requests: Some(1),
                requests_per_minute: Some(1),
                tokens_per_minute: Some(100),
                budget: Some((10, Period::Monthly)),
                ..Limits::default()
            },
        )]);
        assert_eq!(
            admit(&limiter, &seconds, 50, 11)
                .err()
                .map(|(_, r)| r.code()),
            Some("budget_exceeded")
        );
        // The concurrency slot, request token, and 50 tokens were returned.
        assert!(admit(&limiter, &seconds, 100, 10).is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn concurrency_is_released_only_when_the_last_clone_drops() {
        let (limiter, seconds) = limiter(vec![(
            team(),
            Limits {
                max_concurrent_requests: Some(1),
                ..Limits::default()
            },
        )]);
        let admission = admit(&limiter, &seconds, 0, 0).unwrap();
        let clone = admission.clone();
        drop(admission);
        assert_eq!(
            admit(&limiter, &seconds, 0, 0).err(),
            Some((Level::Team, Rejection::ConcurrencyLimited))
        );
        drop(clone);
        assert!(admit(&limiter, &seconds, 0, 0).is_ok());
    }

    fn token_limits() -> Limits {
        Limits {
            tokens_per_minute: Some(1_000),
            budget: Some((1_000, Period::Daily)),
            token_quota: Some((1_000, Period::Daily)),
            ..Limits::default()
        }
    }

    /// Proves what remains of the quota and budget: exactly `tokens` and
    /// `cost` fit, one more of either does not. Admissions are released
    /// with nothing spent.
    fn assert_remaining(limiter: &Limiter, seconds: &AtomicU64, tokens: u64, cost: u128) {
        assert_eq!(
            admit(limiter, seconds, tokens + 1, cost).err(),
            Some((
                Level::Key,
                Rejection::QuotaExceeded {
                    retry_after_seconds: Some(DAY)
                }
            ))
        );
        assert_eq!(
            admit(limiter, seconds, tokens, cost + 1).err(),
            Some((
                Level::Key,
                Rejection::BudgetExceeded {
                    retry_after_seconds: Some(DAY)
                }
            ))
        );
        let admission = admit(limiter, seconds, tokens, cost).unwrap();
        admission.not_sent();
    }

    #[tokio::test(start_paused = true)]
    async fn settlement_replaces_reservations_with_known_usage() {
        let (limiter, seconds) = limiter(vec![(key(), token_limits())]);
        let admission = admit(&limiter, &seconds, 500, 500).unwrap();
        admission.record(Some(usage(100, 50, 20, 30)), Some(120));
        drop(admission);
        // 200 tokens and 120 picodollars spent; 800 tokens left in the
        // bucket and quota, 880 in the budget.
        assert_eq!(
            admit(&limiter, &seconds, 801, 0)
                .err()
                .map(|(_, r)| r.code()),
            Some("rate_limited")
        );
        assert_eq!(
            admit(&limiter, &seconds, 0, 881)
                .err()
                .map(|(_, r)| r.code()),
            Some("budget_exceeded")
        );
        let admission = admit(&limiter, &seconds, 800, 880).unwrap();
        admission.record(Some(usage(800, 0, 0, 0)), Some(881));
        drop(admission);
        // The real cost exhausted the budget.
        assert_eq!(
            admit(&limiter, &seconds, 0, 0).err().map(|(_, r)| r.code()),
            Some("budget_exceeded")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn unknown_usage_and_cost_keep_the_estimate_as_spent() {
        let (limiter, seconds) = limiter(vec![(key(), token_limits())]);
        let admission = admit(&limiter, &seconds, 300, 300).unwrap();
        admission.record(None, None);
        drop(admission);
        // Known tokens with unknown cost keep the cost reservation.
        let admission = admit(&limiter, &seconds, 300, 300).unwrap();
        admission.record(Some(usage(10, 0, 0, 0)), None);
        drop(admission);
        // 310 tokens and 600 picodollars spent.
        advance(Duration::from_secs(60)).await;
        assert_remaining(&limiter, &seconds, 690, 400);
    }

    #[tokio::test(start_paused = true)]
    async fn multiple_attempts_are_summed() {
        let (limiter, seconds) = limiter(vec![(key(), token_limits())]);
        let admission = admit(&limiter, &seconds, 100, 100).unwrap();
        let hook = admission.clone();
        hook.record(None, None);
        hook.record(Some(usage(60, 40, 0, 0)), Some(30));
        drop(hook);
        drop(admission);
        // 100 (unknown) + 100 tokens; 100 + 30 picodollars.
        advance(Duration::from_secs(60)).await;
        assert_remaining(&limiter, &seconds, 800, 870);
    }

    #[tokio::test(start_paused = true)]
    async fn requests_without_attempts_keep_the_estimate_unless_not_sent() {
        let (limiter, seconds) = limiter(vec![(key(), token_limits())]);
        let admission = admit(&limiter, &seconds, 200, 200).unwrap();
        admission.not_sent();
        drop(admission);
        assert_remaining(&limiter, &seconds, 1_000, 1_000);

        // Reached a provider but recorded nothing.
        let admission = admit(&limiter, &seconds, 200, 200).unwrap();
        drop(admission);
        advance(Duration::from_secs(60)).await;
        assert_remaining(&limiter, &seconds, 800, 800);
    }

    #[tokio::test(start_paused = true)]
    async fn token_overruns_drive_the_bucket_negative() {
        let (limiter, seconds) = limiter(vec![(
            key(),
            Limits {
                tokens_per_minute: Some(60),
                ..Limits::default()
            },
        )]);
        // The estimate is clamped to the capacity; the overrun is charged.
        let admission = admit(&limiter, &seconds, 1_000, 0).unwrap();
        admission.record(Some(usage(90, 0, 0, 0)), None);
        drop(admission);
        assert_eq!(
            admit(&limiter, &seconds, 1, 0).err(),
            Some((
                Level::Key,
                Rejection::RateLimited {
                    retry_after_seconds: 31
                }
            ))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn reservations_from_an_old_period_do_not_leak_into_the_new_one() {
        let (limiter, seconds) = limiter(vec![(
            key(),
            Limits {
                budget: Some((100, Period::Daily)),
                token_quota: Some((100, Period::Daily)),
                ..Limits::default()
            },
        )]);
        let yesterday = admit(&limiter, &seconds, 90, 90).unwrap();
        seconds.fetch_add(DAY, Ordering::SeqCst);
        let today = admit(&limiter, &seconds, 90, 90).unwrap();
        // Settling yesterday's request at a high cost does not touch today.
        yesterday.record(Some(usage(1_000, 0, 0, 0)), Some(1_000));
        drop(yesterday);
        assert_eq!(
            admit(&limiter, &seconds, 11, 0).err(),
            Some((
                Level::Key,
                Rejection::QuotaExceeded {
                    retry_after_seconds: Some(DAY)
                }
            ))
        );
        today.not_sent();
        drop(today);
        assert_remaining(&limiter, &seconds, 100, 100);
    }

    fn ledger_limits(budget: u128, quota: u64) -> Limits {
        Limits {
            max_concurrent_requests: Some(1),
            budget: Some((budget, Period::Daily)),
            token_quota: Some((quota, Period::Daily)),
            ..Limits::default()
        }
    }

    fn request_rate(per_minute: u32) -> Limits {
        Limits {
            requests_per_minute: Some(per_minute),
            ..Limits::default()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn reconfiguring_keeps_the_state_of_unchanged_scopes() {
        let scopes = vec![(key(), ledger_limits(100, 100)), (team(), request_rate(1))];
        let (old, seconds) = limiter(scopes.clone());
        let held = admit(&old, &seconds, 10, 10).unwrap();

        let Reconfigured {
            limiter: new,
            fresh,
        } = old.reconfigure(scopes);
        assert!(fresh.is_empty());
        assert!(new.needs_estimate());
        assert!(Arc::ptr_eq(&old.scopes[&key()], &new.scopes[&key()]));
        // The admission held through the old limiter counts in the new one.
        assert_eq!(
            admit(&new, &seconds, 0, 0).err(),
            Some((Level::Key, Rejection::ConcurrencyLimited))
        );
        drop(held);
        // So does the request token it took.
        assert_eq!(
            admit(&new, &seconds, 0, 0).err(),
            Some((
                Level::Team,
                Rejection::RateLimited {
                    retry_after_seconds: 60
                }
            ))
        );
        // And its estimate, kept as spent.
        advance(Duration::from_secs(60)).await;
        assert_remaining(&new, &seconds, 90, 90);
    }

    #[tokio::test(start_paused = true)]
    async fn reconfiguring_resets_scopes_whose_limits_changed() {
        let (old, seconds) = limiter(vec![
            (key(), ledger_limits(100, 100)),
            (team(), request_rate(1)),
            (organization(), token_limits()),
        ]);
        let held = admit(&old, &seconds, 50, 50).unwrap();
        held.record(Some(usage(50, 0, 0, 0)), Some(50));

        let Reconfigured {
            limiter: new,
            fresh,
        } = old.reconfigure(vec![
            (key(), ledger_limits(200, 100)),
            (team(), request_rate(2)),
            (organization(), token_limits()),
        ]);
        // The team has no ledgers to seed; the organization is unchanged.
        assert_eq!(fresh, [key()]);

        // Concurrency counts only admissions after the swap.
        let after = admit(&new, &seconds, 0, 0).unwrap();
        assert_eq!(
            admit(&new, &seconds, 0, 0).err(),
            Some((Level::Key, Rejection::ConcurrencyLimited))
        );
        drop(held);
        assert_eq!(
            admit(&new, &seconds, 0, 0).err(),
            Some((Level::Key, Rejection::ConcurrencyLimited))
        );
        drop(after);
        // The request bucket started full with the new capacity.
        let second = admit(&new, &seconds, 0, 0).unwrap();
        drop(second);
        assert_eq!(
            admit(&new, &seconds, 0, 0).err().map(|(level, _)| level),
            Some(Level::Team)
        );
        // The key's ledgers started empty; the organization kept its spend.
        advance(Duration::from_secs(60)).await;
        let admit_organization = |cost| {
            new.admit(
                &[organization()],
                estimate(0, cost),
                Instant::now(),
                wall(&seconds),
            )
        };
        assert_eq!(
            admit_organization(951).err(),
            Some((
                Level::Organization,
                Rejection::BudgetExceeded {
                    retry_after_seconds: Some(DAY)
                }
            ))
        );
        admit_organization(950).unwrap().not_sent();
        let admission = new
            .admit(&[key()], estimate(100, 200), Instant::now(), wall(&seconds))
            .unwrap();
        admission.not_sent();
    }

    #[tokio::test(start_paused = true)]
    async fn removed_scopes_settle_in_flight_admissions_once_on_their_old_state() {
        let (old, seconds) = limiter(vec![(key(), ledger_limits(100, 100))]);
        let held = admit(&old, &seconds, 30, 30).unwrap();
        held.record(Some(usage(20, 0, 0, 0)), Some(20));
        let clone = held.clone();
        let state = Arc::clone(&old.scopes[&key()]);

        let Reconfigured {
            limiter: new,
            fresh,
        } = old.reconfigure(Vec::new());
        assert!(new.is_empty());
        assert!(!new.needs_estimate());
        assert!(fresh.is_empty());
        assert!(admit(&new, &seconds, 1_000, 1_000).is_ok());

        drop(old);
        drop(held);
        assert_eq!(lock(&state).in_flight, 1);
        drop(clone);
        assert_eq!(lock(&state).in_flight, 0);

        // Settled exactly once: 20 tokens and 20 picodollars spent.
        let (_, clock) = wall_clock();
        let detached = Limiter::from_states(HashMap::from([(key(), state)]), clock);
        assert_remaining(&detached, &seconds, 80, 80);
    }

    #[tokio::test(start_paused = true)]
    async fn seeded_spend_counts_toward_admission_until_its_period_ends() {
        let (empty, seconds) = limiter(Vec::new());
        // Day 20000 is 2024-10-04; October has 28 days left.
        let Reconfigured { limiter, fresh } = empty.reconfigure(vec![
            (
                key(),
                Limits {
                    budget: Some((1_000, Period::Monthly)),
                    token_quota: Some((1_000, Period::Daily)),
                    ..Limits::default()
                },
            ),
            (
                team(),
                Limits {
                    budget: Some((u128::MAX, Period::Total)),
                    ..Limits::default()
                },
            ),
        ]);
        assert_eq!(fresh.len(), 2);
        let now = wall(&seconds);
        assert!(limiter.seed_spend(&key(), LedgerKind::Budget, 900, now));
        assert!(limiter.seed_spend(&key(), LedgerKind::Quota, 600, now));
        assert!(!limiter.seed_spend(&team(), LedgerKind::Quota, 1, now));
        assert!(!limiter.seed_spend(&organization(), LedgerKind::Budget, 1, now));

        let month_left = Some(28 * DAY);
        assert_eq!(
            admit(&limiter, &seconds, 401, 0).err(),
            Some((
                Level::Key,
                Rejection::QuotaExceeded {
                    retry_after_seconds: Some(DAY)
                }
            ))
        );
        assert_eq!(
            admit(&limiter, &seconds, 0, 101).err(),
            Some((
                Level::Key,
                Rejection::BudgetExceeded {
                    retry_after_seconds: month_left
                }
            ))
        );
        admit(&limiter, &seconds, 400, 100).unwrap().not_sent();

        // The daily quota seed rolls off at midnight; the monthly budget's
        // stays until November.
        seconds.fetch_add(DAY, Ordering::SeqCst);
        admit(&limiter, &seconds, 1_000, 100).unwrap().not_sent();
        assert_eq!(
            admit(&limiter, &seconds, 0, 101)
                .err()
                .map(|(_, r)| r.code()),
            Some("budget_exceeded")
        );
        seconds.fetch_add(27 * DAY, Ordering::SeqCst);
        admit(&limiter, &seconds, 1_000, 1_000).unwrap().not_sent();
    }

    #[test]
    fn spend_queries_list_each_ledger_with_its_period_start() {
        let (limiter, seconds) = limiter(vec![
            (
                key(),
                Limits {
                    budget: Some((1, Period::Monthly)),
                    token_quota: Some((1, Period::Daily)),
                    ..Limits::default()
                },
            ),
            (team(), request_rate(1)),
            (
                organization(),
                Limits {
                    token_quota: Some((1, Period::Total)),
                    ..Limits::default()
                },
            ),
        ]);
        let now = wall(&seconds) + Duration::from_secs(3_600);
        let query = |scope: Scope, kind, since: Option<u64>| SpendQuery {
            scope,
            kind,
            since: since.map(|day| UNIX_EPOCH + Duration::from_secs(day * DAY)),
        };
        let key_budget = query(key(), LedgerKind::Budget, Some(19_997));
        let key_quota = query(key(), LedgerKind::Quota, Some(20_000));
        let organization_quota = query(organization(), LedgerKind::Quota, None);

        assert_eq!(
            limiter.spend_queries(Some(&[organization(), team(), key()]), now),
            [
                organization_quota.clone(),
                key_budget.clone(),
                key_quota.clone()
            ]
        );
        assert_eq!(
            limiter.spend_queries(Some(&[Scope::Key("missing".into()), team()]), now),
            []
        );
        let mut all = limiter.spend_queries(None, now);
        all.sort_by_key(|query| (query.scope.level().as_str(), query.kind as u8));
        assert_eq!(all, [key_budget, key_quota, organization_quota]);
    }

    #[test]
    fn none_holds_nothing() {
        let admission = Admission::none();
        admission.record(None, None);
        admission.not_sent();
        drop(admission.clone());
        drop(admission);
    }

    #[test]
    fn concurrent_admits_respect_max_concurrent_requests() {
        const THREADS: usize = 32;
        const MAX: u32 = 5;
        let limiter = Arc::new(Limiter::new(vec![(
            organization(),
            Limits {
                max_concurrent_requests: Some(MAX),
                ..Limits::default()
            },
        )]));
        for _ in 0..3 {
            let barrier = Arc::new(Barrier::new(THREADS));
            let handles: Vec<_> = (0..THREADS)
                .map(|_| {
                    let limiter = Arc::clone(&limiter);
                    let barrier = Arc::clone(&barrier);
                    thread::spawn(move || {
                        barrier.wait();
                        let result = limiter.admit(
                            &[organization()],
                            Estimate::default(),
                            Instant::now(),
                            SystemTime::now(),
                        );
                        // Hold every admission until all threads have tried.
                        barrier.wait();
                        result.is_ok()
                    })
                })
                .collect();
            let admitted = handles
                .into_iter()
                .map(|handle| handle.join().unwrap())
                .filter(|admitted| *admitted)
                .count();
            assert_eq!(admitted, MAX as usize);
        }
    }
}
