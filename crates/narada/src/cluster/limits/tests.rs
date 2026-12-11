//! Multi-node limit scenarios, run against the in-memory store and, when
//! `NARADA_TEST_POSTGRES_URL` is set, against PostgreSQL with the same
//! bodies.

use std::{
    collections::HashMap,
    future::Future,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use super::{
    BoxFuture, ClusterLimitSettings, FlushBatch, LedgerKey, LimitStore, LivenessState, Reservation,
    ReserveOutcome, ScopeKey, SpendSource, StoreError, WindowKey, WindowKind,
    memory::MemoryDatabase,
    node::{ClusterLimits, seconds_to_next_window, window_start},
    postgres::{PostgresLimitStore, testing},
};
use crate::{
    limits::{
        Estimate, Level, Limits, Period, Rejection, Scope,
        admission::{Admission, Denied, LedgerKind, Limiter, SpendQuery, WallClock},
        period,
    },
    metering::Usage,
    observability::metrics::{self, Metrics},
};

/// Day 20000 (2024-10-04), five seconds into a minute.
const START: u64 = 20_000 * 86_400 + 5;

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

fn settings(lease_fraction: f64) -> ClusterLimitSettings {
    ClusterLimitSettings {
        lease_fraction,
        flush_interval: Duration::from_secs(1),
        node_ttl: Duration::from_secs(20),
        heartbeat: Duration::ZERO,
    }
}

fn usage(tokens: u64) -> Usage {
    Usage {
        input_tokens: tokens,
        ..Usage::default()
    }
}

/// Stored usage for seeding, by scope and ledger kind; counts its calls.
#[derive(Default)]
struct FakeSpend {
    amounts: Mutex<HashMap<(Scope, LedgerKind), u128>>,
    calls: AtomicUsize,
    queries: Mutex<Vec<SpendQuery>>,
}

impl FakeSpend {
    fn set(&self, scope: Scope, kind: LedgerKind, amount: u128) {
        self.amounts.lock().unwrap().insert((scope, kind), amount);
    }
}

impl SpendSource for FakeSpend {
    fn spend<'a>(
        &'a self,
        queries: &'a [SpendQuery],
    ) -> BoxFuture<'a, Result<Vec<u128>, StoreError>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.queries.lock().unwrap().extend_from_slice(queries);
            let amounts = self.amounts.lock().unwrap();
            Ok(queries
                .iter()
                .map(|query| {
                    amounts
                        .get(&(query.scope.clone(), query.kind))
                        .copied()
                        .unwrap_or(0)
                })
                .collect())
        })
    }
}

/// A shared store and its simulated nodes.
trait Harness: Send + Sync {
    /// The store of `node`, registered as live.
    fn store(&self, node: &str) -> impl Future<Output = Arc<dyn LimitStore>> + Send;
    /// Makes `node`'s heartbeat lapse.
    fn kill(&self, node: &str) -> impl Future<Output = ()> + Send;
    /// The settled spend stored in a ledger.
    fn spent(&self, key: &LedgerKey) -> impl Future<Output = Option<u128>> + Send;
}

impl Harness for Arc<MemoryDatabase> {
    async fn store(&self, node: &str) -> Arc<dyn LimitStore> {
        MemoryDatabase::store(self, node)
    }

    async fn kill(&self, node: &str) {
        self.deregister(node);
    }

    async fn spent(&self, key: &LedgerKey) -> Option<u128> {
        MemoryDatabase::spent(self, key)
    }
}

impl Harness for testing::Schema {
    async fn store(&self, node: &str) -> Arc<dyn LimitStore> {
        let started_at = self.heartbeat(node, 0.0).await;
        Arc::new(PostgresLimitStore::new(self.pool.clone(), node, started_at))
    }

    async fn kill(&self, node: &str) {
        let _ = self.heartbeat(node, 3_600.0).await;
    }

    async fn spent(&self, key: &LedgerKey) -> Option<u128> {
        let client = self.pool.get().await.unwrap();
        let scope: &str = &key.scope.scope;
        let hash: &str = &key.scope.hash;
        let kind = super::ledger_kind_str(key.kind);
        let period = i64::try_from(key.period).unwrap();
        client
            .query_opt(
                "SELECT spent::TEXT FROM limit_ledgers WHERE scope = $1 AND limit_hash = $2 \
                 AND kind = $3 AND period_key = $4",
                &[&scope, &hash, &kind, &period],
            )
            .await
            .unwrap()
            .map(|row| row.get::<_, String>(0).parse().unwrap())
    }
}

/// The test's wall clock, in seconds since the epoch.
#[derive(Clone)]
struct Wall(Arc<AtomicU64>);

impl Wall {
    fn new() -> Self {
        Self(Arc::new(AtomicU64::new(START)))
    }

    fn now(&self) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(self.0.load(Ordering::SeqCst))
    }

    fn advance(&self, seconds: u64) {
        self.0.fetch_add(seconds, Ordering::SeqCst);
    }

    fn clock(&self) -> WallClock {
        let seconds = Arc::clone(&self.0);
        Arc::new(move || UNIX_EPOCH + Duration::from_secs(seconds.load(Ordering::SeqCst)))
    }
}

/// One simulated node: its cluster limits and a limiter over them.
struct Node {
    limits: ClusterLimits,
    limiter: Limiter,
    metrics: Arc<Metrics>,
}

impl Node {
    async fn new(
        harness: &impl Harness,
        name: &str,
        spend: &Arc<FakeSpend>,
        settings: ClusterLimitSettings,
        wall: &Wall,
        scopes: Vec<(Scope, Limits)>,
    ) -> Self {
        let metrics = Arc::new(Metrics::default());
        let spend: Arc<dyn SpendSource> = spend.clone();
        let limits = ClusterLimits::with_wall_clock(
            harness.store(name).await,
            spend,
            settings,
            Arc::clone(&metrics),
            wall.clock(),
        );
        let limiter = Limiter::clustered_with_wall_clock(scopes, limits.clone(), wall.clock());
        Self {
            limits,
            limiter,
            metrics,
        }
    }

    async fn admit(&self, tokens: u64, cost: u128) -> Result<Admission, Denied> {
        self.limiter
            .acquire(&all(), Estimate { tokens, cost })
            .await
    }

    fn reconfigure(&mut self, scopes: Vec<(Scope, Limits)>) {
        let reconfigured = self.limiter.reconfigure(scopes);
        assert!(reconfigured.fresh.is_empty());
        self.limiter = reconfigured.limiter;
    }

    fn claims(&self, kind: &str, result: &str) -> u64 {
        let text = self.metrics.render(|_| 0);
        metrics::value(
            &text,
            &format!(r#"narada_limit_claims_total{{kind="{kind}",result="{result}"}}"#),
        )
        .unwrap()
        .parse()
        .unwrap()
    }
}

fn limits(build: impl FnOnce(&mut Limits)) -> Limits {
    let mut limits = Limits::default();
    build(&mut limits);
    limits
}

fn rate_limited(wall: &Wall, level: Level) -> Denied {
    Denied::Limited(
        level,
        Rejection::RateLimited {
            retry_after_seconds: seconds_to_next_window(wall.now()),
        },
    )
}

/// Request windows are claimed in blocks, the last one partial, and the
/// cluster never admits more than the limit in a window; a new window
/// starts afresh.
async fn windows_never_exceed_the_limit(harness: &impl Harness) {
    let wall = Wall::new();
    let spend = Arc::new(FakeSpend::default());
    let scopes = vec![(team(), limits(|l| l.requests_per_minute = Some(10)))];
    // Blocks of ceil(10 × 0.3) = 3.
    let a = Node::new(
        harness,
        "node-a",
        &spend,
        settings(0.3),
        &wall,
        scopes.clone(),
    )
    .await;
    let b = Node::new(harness, "node-b", &spend, settings(0.3), &wall, scopes).await;

    let mut admitted = Vec::new();
    let mut open = [true, true];
    while open.iter().any(|open| *open) {
        for (index, node) in [&a, &b].into_iter().enumerate() {
            if !open[index] {
                continue;
            }
            match node.admit(0, 0).await {
                Ok(admission) => admitted.push(admission),
                Err(denied) => {
                    assert_eq!(denied, rate_limited(&wall, Level::Team));
                    open[index] = false;
                }
            }
        }
    }
    assert_eq!(admitted.len(), 10);
    assert_eq!(seconds_to_next_window(wall.now()), 55);
    // 3 + 3 + 3 + 1: one partial block, then nothing left.
    let partial = a.claims("requests", "partial") + b.claims("requests", "partial");
    let granted = a.claims("requests", "granted") + b.claims("requests", "granted");
    assert_eq!((granted, partial), (3, 1));
    assert!(a.claims("requests", "exhausted") + b.claims("requests", "exhausted") >= 1);
    // Requests stay counted when their admissions end.
    drop(admitted);
    assert!(a.admit(0, 0).await.is_err());

    wall.advance(60);
    let mut next = Vec::new();
    for _ in 0..10 {
        next.push(b.admit(0, 0).await.unwrap());
    }
    assert_eq!(
        a.admit(0, 0).await.err(),
        Some(rate_limited(&wall, Level::Team))
    );
}

/// Token usage above the estimate is charged to the node's allowance and
/// beyond it added to the shared window at the next flush.
async fn token_overage_reaches_the_window(harness: &impl Harness) {
    let wall = Wall::new();
    let spend = Arc::new(FakeSpend::default());
    let scopes = vec![(key(), limits(|l| l.tokens_per_minute = Some(100)))];
    // Blocks of 50.
    let a = Node::new(
        harness,
        "node-a",
        &spend,
        settings(0.5),
        &wall,
        scopes.clone(),
    )
    .await;
    let b = Node::new(harness, "node-b", &spend, settings(0.5), &wall, scopes).await;

    let admission = a.admit(10, 0).await.unwrap();
    admission.record(Some(usage(90)), Some(0));
    drop(admission);
    // 50 claimed, 90 used: 40 beyond the claim goes to the window.
    a.limits.flush().await.unwrap();
    // 10 are left in the window: B's claim is partial.
    let fits = b.admit(10, 0).await.unwrap();
    assert_eq!(b.claims("tokens", "partial"), 1);
    assert_eq!(
        b.admit(1, 0).await.err(),
        Some(rate_limited(&wall, Level::Key))
    );
    // Usage below the estimate returns allowance to the node.
    fits.record(Some(usage(4)), Some(0));
    drop(fits);
    let refunded = b.admit(6, 0).await.unwrap();
    drop(refunded);
    assert!(a.admit(1, 0).await.is_err());
}

/// The live leases never exceed the limit; slots unused for a heartbeat
/// are returned; leases of dead nodes stop counting.
async fn concurrency_leases_never_exceed_the_limit(harness: &impl Harness) {
    let wall = Wall::new();
    let spend = Arc::new(FakeSpend::default());
    let scopes = vec![(key(), limits(|l| l.max_concurrent_requests = Some(3)))];
    let a = Node::new(
        harness,
        "node-a",
        &spend,
        settings(0.1),
        &wall,
        scopes.clone(),
    )
    .await;
    let b = Node::new(harness, "node-b", &spend, settings(0.1), &wall, scopes).await;
    let limited = Denied::Limited(Level::Key, Rejection::ConcurrencyLimited);

    let a1 = a.admit(0, 0).await.unwrap();
    let a2 = a.admit(0, 0).await.unwrap();
    let b1 = b.admit(0, 0).await.unwrap();
    assert_eq!(b.admit(0, 0).await.err(), Some(limited));
    assert_eq!(a.admit(0, 0).await.err(), Some(limited));
    // Released slots stay leased to A until it returns them.
    drop((a1, a2));
    assert_eq!(b.admit(0, 0).await.err(), Some(limited));
    let a3 = a.admit(0, 0).await.unwrap();
    drop(a3);
    // The first flush starts a return period; slots unused through it are
    // returned at the next.
    a.limits.flush().await.unwrap();
    assert_eq!(b.admit(0, 0).await.err(), Some(limited));
    a.limits.flush().await.unwrap();
    let b2 = b.admit(0, 0).await.unwrap();
    let b3 = b.admit(0, 0).await.unwrap();
    assert_eq!(b.admit(0, 0).await.err(), Some(limited));
    assert_eq!(a.admit(0, 0).await.err(), Some(limited));
    assert!(a.claims("concurrency", "exhausted") >= 1);

    // B dies holding three slots: they stop counting.
    harness.kill("node-b").await;
    let mut held = Vec::new();
    for _ in 0..3 {
        held.push(a.admit(0, 0).await.unwrap());
    }
    assert_eq!(a.admit(0, 0).await.err(), Some(limited));
    // B still uses its own lease locally, but cannot claim a new one.
    drop((b1, b2, b3));
    let local = b.admit(0, 0).await.unwrap();
    drop(local);
}

/// Budgets are exact across nodes: holds of other nodes count, settled
/// spend reaches them at the next flush, and a node sees its own
/// settlement at once.
async fn budgets_are_exact_across_nodes(harness: &impl Harness) {
    let wall = Wall::new();
    let spend = Arc::new(FakeSpend::default());
    let budget = limits(|l| l.budget = Some((100, Period::Total)));
    let scopes = vec![(organization(), budget)];
    let a = Node::new(
        harness,
        "node-a",
        &spend,
        settings(0.1),
        &wall,
        scopes.clone(),
    )
    .await;
    let b = Node::new(harness, "node-b", &spend, settings(0.1), &wall, scopes).await;
    let exceeded = Denied::Limited(
        Level::Organization,
        Rejection::BudgetExceeded {
            retry_after_seconds: None,
        },
    );

    let a1 = a.admit(0, 30).await.unwrap();
    let _b1 = b.admit(0, 30).await.unwrap();
    let _a2 = a.admit(0, 30).await.unwrap();
    assert_eq!(b.admit(0, 30).await.err(), Some(exceeded));
    assert_eq!(b.claims("budget", "exhausted"), 1);
    // A's first request costs 10, settled locally.
    a1.record(Some(usage(1)), Some(10));
    drop(a1);
    // B still sees A's 60 held: 0 + 60 + 30 + 30 > 100.
    assert_eq!(b.admit(0, 30).await.err(), Some(exceeded));
    // A sees its own settlement: 10 + 30 (B) + 30 + 30 = 100.
    let _a3 = a.admit(0, 30).await.unwrap();
    assert_eq!(a.admit(0, 1).await.err(), Some(exceeded));
    a.limits.flush().await.unwrap();
    // Stored: spent 10, A holds 60, B holds 30.
    assert_eq!(b.admit(0, 1).await.err(), Some(exceeded));
    let key = LedgerKey {
        scope: ScopeKey::new(&organization(), &budget),
        kind: LedgerKind::Budget,
        period: 0,
    };
    assert_eq!(harness.spent(&key).await, Some(10));
    assert_eq!(a.claims("budget", "granted"), 3);
}

/// Concurrent reservations on one node see each other: of two requests
/// that each fit alone but not together, exactly one is admitted.
async fn concurrent_reservations_on_one_node_see_each_other(harness: &impl Harness) {
    let wall = Wall::new();
    let spend = Arc::new(FakeSpend::default());
    let scopes = vec![(
        organization(),
        limits(|l| l.budget = Some((100, Period::Total))),
    )];
    let a = Node::new(harness, "node-a", &spend, settings(0.1), &wall, scopes).await;
    // Create the ledger first, so both reservations race on the check.
    drop(a.admit(0, 0).await.unwrap());
    for _ in 0..20 {
        let (first, second) = tokio::join!(a.admit(0, 60), a.admit(0, 60));
        assert_eq!(
            usize::from(first.is_ok()) + usize::from(second.is_ok()),
            1,
            "{} {}",
            first.is_ok(),
            second.is_ok()
        );
        for admission in [first, second].into_iter().flatten() {
            admission.not_sent();
        }
    }
    // Nothing leaked: the whole budget fits again.
    let whole = a.admit(0, 100).await.unwrap();
    whole.not_sent();
}

/// A dead node's holds stop counting, and it cannot reserve.
async fn dead_nodes_holds_stop_counting(harness: &impl Harness) {
    let wall = Wall::new();
    let spend = Arc::new(FakeSpend::default());
    let scopes = vec![(
        key(),
        limits(|l| l.token_quota = Some((100, Period::Daily))),
    )];
    let a = Node::new(
        harness,
        "node-a",
        &spend,
        settings(0.1),
        &wall,
        scopes.clone(),
    )
    .await;
    let b = Node::new(harness, "node-b", &spend, settings(0.1), &wall, scopes).await;
    let _held = a.admit(60, 0).await.unwrap();
    assert!(b.admit(41, 0).await.is_err());
    harness.kill("node-a").await;
    let _all = b.admit(100, 0).await.unwrap();
    assert_eq!(a.admit(0, 0).await.err(), Some(Denied::Unavailable));
}

/// Missing ledgers are seeded once from stored usage for the period; a
/// limit change starts new rows, reseeded, and old holds no longer count.
async fn ledgers_are_seeded_and_reset_by_limit_changes(harness: &impl Harness) {
    let wall = Wall::new();
    let spend = Arc::new(FakeSpend::default());
    spend.set(organization(), LedgerKind::Budget, 70);
    let budget = |amount| {
        vec![(
            organization(),
            limits(|l| l.budget = Some((amount, Period::Monthly))),
        )]
    };
    let mut a = Node::new(harness, "node-a", &spend, settings(0.1), &wall, budget(100)).await;
    let mut b = Node::new(harness, "node-b", &spend, settings(0.1), &wall, budget(100)).await;
    let month_left = period::current(Period::Monthly, wall.now()).1;
    let exceeded = Denied::Limited(
        Level::Organization,
        Rejection::BudgetExceeded {
            retry_after_seconds: month_left,
        },
    );

    assert_eq!(a.admit(0, 31).await.err(), Some(exceeded));
    let _a1 = a.admit(0, 30).await.unwrap();
    assert_eq!(b.admit(0, 1).await.err(), Some(exceeded));
    assert_eq!(spend.calls.load(Ordering::SeqCst), 1);
    let query = spend.queries.lock().unwrap()[0].clone();
    assert_eq!(query.scope, organization());
    assert_eq!(query.since, period::start(Period::Monthly, wall.now()));

    a.reconfigure(budget(200));
    b.reconfigure(budget(200));
    // New rows: 70 stored again, A's old hold of 30 no longer counts.
    let _a2 = a.admit(0, 100).await.unwrap();
    assert_eq!(spend.calls.load(Ordering::SeqCst), 2);
    assert_eq!(b.admit(0, 31).await.err(), Some(exceeded));
    let _b1 = b.admit(0, 30).await.unwrap();
    assert_eq!(spend.calls.load(Ordering::SeqCst), 2);
}

/// A graceful shutdown flushes settled spend and deletes the node's holds.
async fn shutdown_flushes_and_releases(harness: &impl Harness) {
    let wall = Wall::new();
    let spend = Arc::new(FakeSpend::default());
    let scopes = vec![(team(), limits(|l| l.budget = Some((100, Period::Daily))))];
    let a = Node::new(
        harness,
        "node-a",
        &spend,
        settings(0.1),
        &wall,
        scopes.clone(),
    )
    .await;
    let b = Node::new(harness, "node-b", &spend, settings(0.1), &wall, scopes).await;
    let settled = a.admit(0, 30).await.unwrap();
    settled.record(Some(usage(1)), Some(20));
    drop(settled);
    let _held = a.admit(0, 50).await.unwrap();
    assert!(b.admit(0, 31).await.is_err());

    let flusher = a.limits.spawn_flusher();
    flusher.shutdown().await.unwrap();
    let _rest = b.admit(0, 80).await.unwrap();
    assert!(b.admit(0, 1).await.is_err());
}

/// Many tasks on several nodes admit concurrently: concurrency, the
/// request window, and the budget are never exceeded.
async fn stress(harness: &impl Harness, nodes: usize, tasks: usize, attempts: usize) {
    const MAX_CONCURRENT: u32 = 5;
    const REQUESTS: u32 = 300;
    const BUDGET: u128 = 1_500;
    let wall = Wall::new();
    let spend = Arc::new(FakeSpend::default());
    let scopes = vec![
        (
            key(),
            limits(|l| l.max_concurrent_requests = Some(MAX_CONCURRENT)),
        ),
        (team(), limits(|l| l.requests_per_minute = Some(REQUESTS))),
        (
            organization(),
            limits(|l| l.budget = Some((BUDGET, Period::Total))),
        ),
    ];
    let mut cluster = Vec::new();
    for index in 0..nodes {
        cluster.push(Arc::new(
            Node::new(
                harness,
                &format!("node-{index}"),
                &spend,
                settings(0.2),
                &wall,
                scopes.clone(),
            )
            .await,
        ));
    }
    let in_flight = Arc::new(AtomicU32::new(0));
    let peak = Arc::new(AtomicU32::new(0));
    let admitted = Arc::new(AtomicU32::new(0));
    let unavailable = Arc::new(AtomicU32::new(0));
    let spent = Arc::new(AtomicU64::new(0));
    let done = Arc::new(AtomicBool::new(false));

    let flushers: Vec<_> = cluster
        .iter()
        .map(|node| {
            let node = Arc::clone(node);
            let done = Arc::clone(&done);
            tokio::spawn(async move {
                while !done.load(Ordering::SeqCst) {
                    node.limits.flush().await.unwrap();
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            })
        })
        .collect();
    let mut workers = Vec::new();
    for (index, node) in cluster.iter().enumerate() {
        for task in 0..tasks {
            let node = Arc::clone(node);
            let (in_flight, peak, admitted, unavailable, spent) = (
                Arc::clone(&in_flight),
                Arc::clone(&peak),
                Arc::clone(&admitted),
                Arc::clone(&unavailable),
                Arc::clone(&spent),
            );
            workers.push(tokio::spawn(async move {
                for attempt in 0..attempts {
                    match node.admit(0, 10).await {
                        Ok(admission) => {
                            let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                            peak.fetch_max(now, Ordering::SeqCst);
                            admitted.fetch_add(1, Ordering::SeqCst);
                            for _ in 0..(attempt % 3) {
                                tokio::task::yield_now().await;
                            }
                            // An actual cost between 0 and the estimate.
                            let cost = (index * 7 + task * 3 + attempt) % 11;
                            spent.fetch_add(u64::try_from(cost).unwrap(), Ordering::SeqCst);
                            admission.record(Some(usage(1)), Some(u128::try_from(cost).unwrap()));
                            in_flight.fetch_sub(1, Ordering::SeqCst);
                            drop(admission);
                        }
                        Err(Denied::Limited(..)) => tokio::task::yield_now().await,
                        Err(Denied::Unavailable) => {
                            unavailable.fetch_add(1, Ordering::SeqCst);
                        }
                    }
                }
            }));
        }
    }
    for worker in workers {
        worker.await.unwrap();
    }
    done.store(true, Ordering::SeqCst);
    for flusher in flushers {
        flusher.await.unwrap();
    }
    for node in &cluster {
        node.limits.flush().await.unwrap();
    }

    let admitted = admitted.load(Ordering::SeqCst);
    assert!(peak.load(Ordering::SeqCst) <= MAX_CONCURRENT);
    assert!(admitted <= REQUESTS, "{admitted} requests admitted");
    assert!(admitted > 0);
    assert_eq!(unavailable.load(Ordering::SeqCst), 0);
    let spent = u128::from(spent.load(Ordering::SeqCst));
    assert!(spent <= BUDGET, "{spent} spent");
    let key = LedgerKey {
        scope: ScopeKey::new(&organization(), &scopes[2].1),
        kind: LedgerKind::Budget,
        period: 0,
    };
    // Every settlement was flushed exactly once.
    assert_eq!(harness.spent(&key).await, Some(spent));
}

mod memory {
    use super::*;

    fn database() -> Arc<MemoryDatabase> {
        MemoryDatabase::new()
    }

    #[tokio::test]
    async fn windows_never_exceed_the_limit() {
        super::windows_never_exceed_the_limit(&database()).await;
    }

    #[tokio::test]
    async fn token_overage_reaches_the_window() {
        super::token_overage_reaches_the_window(&database()).await;
    }

    #[tokio::test]
    async fn concurrency_leases_never_exceed_the_limit() {
        super::concurrency_leases_never_exceed_the_limit(&database()).await;
    }

    #[tokio::test]
    async fn budgets_are_exact_across_nodes() {
        super::budgets_are_exact_across_nodes(&database()).await;
    }

    #[tokio::test]
    async fn concurrent_reservations_on_one_node_see_each_other() {
        super::concurrent_reservations_on_one_node_see_each_other(&database()).await;
    }

    #[tokio::test]
    async fn dead_nodes_holds_stop_counting() {
        super::dead_nodes_holds_stop_counting(&database()).await;
    }

    #[tokio::test]
    async fn ledgers_are_seeded_and_reset_by_limit_changes() {
        super::ledgers_are_seeded_and_reset_by_limit_changes(&database()).await;
    }

    #[tokio::test]
    async fn shutdown_flushes_and_releases() {
        super::shutdown_flushes_and_releases(&database()).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn stress_never_exceeds_limits() {
        super::stress(&database(), 4, 16, 40).await;
    }

    /// Heartbeats expire by the database clock.
    #[tokio::test]
    async fn nodes_die_when_their_heartbeat_lapses() {
        let database = database();
        let wall = Wall::new();
        let spend = Arc::new(FakeSpend::default());
        let concurrency = limits(|l| l.max_concurrent_requests = Some(2));
        let scopes = vec![(key(), concurrency)];
        let a = Node::new(
            &database,
            "node-a",
            &spend,
            settings(0.5),
            &wall,
            scopes.clone(),
        )
        .await;
        let b = Node::new(&database, "node-b", &spend, settings(0.5), &wall, scopes).await;
        let _a1 = a.admit(0, 0).await.unwrap();
        let _b1 = b.admit(0, 0).await.unwrap();
        assert!(a.admit(0, 0).await.is_err());
        database.advance(19);
        database.heartbeat("node-a");
        assert!(a.admit(0, 0).await.is_err());
        // B's heartbeat is now 20 s old: dead.
        database.advance(1);
        let _a2 = a.admit(0, 0).await.unwrap();
        assert_eq!(database.leased(&ScopeKey::new(&key(), &concurrency)), 2);
    }

    /// With the store failing, requests within claimed allowance proceed;
    /// those needing a new block, lease, or reservation fail closed; scopes
    /// without limits are unaffected.
    #[tokio::test]
    async fn store_failures_fail_closed_beyond_claimed_allowance() {
        let database = database();
        let wall = Wall::new();
        let spend = Arc::new(FakeSpend::default());
        let a = Node::new(
            &database,
            "node-a",
            &spend,
            settings(0.3),
            &wall,
            vec![
                (key(), limits(|l| l.max_concurrent_requests = Some(10))),
                (team(), limits(|l| l.requests_per_minute = Some(10))),
            ],
        )
        .await;
        let first = a.admit(0, 0).await.unwrap();
        database.set_failing(true);
        let calls = database.calls.load(Ordering::SeqCst);
        // Two more requests and two more slots were claimed with the first.
        let second = a.admit(0, 0).await.unwrap();
        let third = a.admit(0, 0).await.unwrap();
        assert_eq!(database.calls.load(Ordering::SeqCst), calls);
        assert_eq!(a.admit(0, 0).await.err(), Some(Denied::Unavailable));
        assert_eq!(a.claims("concurrency", "error"), 1);
        drop((first, second, third));
        // The slots are back in the lease; the request window needs a block.
        assert_eq!(a.admit(0, 0).await.err(), Some(Denied::Unavailable));
        assert_eq!(a.claims("requests", "error"), 1);

        let budget = Node::new(
            &database,
            "node-b",
            &spend,
            settings(0.3),
            &wall,
            vec![(
                organization(),
                limits(|l| l.budget = Some((10, Period::Total))),
            )],
        )
        .await;
        assert_eq!(budget.admit(0, 1).await.err(), Some(Denied::Unavailable));
        assert_eq!(budget.claims("budget", "error"), 1);

        // A principal whose scopes have no limits is unaffected.
        let unlimited = budget
            .limiter
            .acquire(&[Scope::Key("other".into())], Estimate::default())
            .await;
        assert!(unlimited.is_ok());

        database.set_failing(false);
        let _budget = budget.admit(0, 10).await.unwrap();
        let _rate = a.admit(0, 0).await.unwrap();
    }

    /// A failed flush keeps its changes for the next one, and spend is
    /// flushed exactly once.
    #[tokio::test]
    async fn failed_flushes_are_retried() {
        let database = database();
        let wall = Wall::new();
        let spend = Arc::new(FakeSpend::default());
        let quota = limits(|l| l.token_quota = Some((100, Period::Total)));
        let a = Node::new(
            &database,
            "node-a",
            &spend,
            settings(0.1),
            &wall,
            vec![(key(), quota)],
        )
        .await;
        let admission = a.admit(40, 0).await.unwrap();
        admission.record(Some(usage(25)), None);
        drop(admission);
        database.set_failing(true);
        assert!(a.limits.flush().await.is_err());
        database.set_failing(false);
        a.limits.flush().await.unwrap();
        let ledger = LedgerKey {
            scope: ScopeKey::new(&key(), &quota),
            kind: LedgerKind::Quota,
            period: 0,
        };
        assert_eq!(MemoryDatabase::spent(&database, &ledger), Some(25));
        assert_eq!(database.held(&ledger, "node-a"), 0);
        a.limits.flush().await.unwrap();
        assert_eq!(MemoryDatabase::spent(&database, &ledger), Some(25));
    }

    /// An admission dropped while it waits on the store releases what it
    /// took, and slots claimed for it still reach the node's lease.
    #[tokio::test]
    async fn cancelled_admissions_release_what_they_took() {
        let database = database();
        let wall = Wall::new();
        let spend = Arc::new(FakeSpend::default());
        let concurrency = limits(|l| l.max_concurrent_requests = Some(1));
        let scopes = vec![
            (key(), concurrency),
            (team(), limits(|l| l.budget = Some((10, Period::Total)))),
        ];
        let a = Node::new(&database, "node-a", &spend, settings(1.0), &wall, scopes).await;
        {
            let future = a.admit(0, 10);
            tokio::pin!(future);
            assert!(poll_once(future.as_mut()).await.is_none());
        }
        // Let the spawned slot claim finish.
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        let admission = a.admit(0, 10).await.unwrap();
        drop(admission);
        assert_eq!(database.leased(&ScopeKey::new(&key(), &concurrency)), 1);
    }

    /// Polls a future once.
    async fn poll_once<F: Future + Unpin>(mut future: F) -> Option<F::Output> {
        std::future::poll_fn(|cx| {
            std::task::Poll::Ready(match std::pin::Pin::new(&mut future).poll(cx) {
                std::task::Poll::Ready(output) => Some(output),
                std::task::Poll::Pending => None,
            })
        })
        .await
    }

    #[test]
    fn blocks_follow_the_lease_fraction() {
        let block = |fraction, limit| settings(fraction).block(limit);
        assert_eq!(block(0.05, 600), 30);
        assert_eq!(block(0.05, 601), 31);
        assert_eq!(block(0.001, 10), 1);
        assert_eq!(block(1.0, 10), 10);
        assert_eq!(block(0.3, 10), 3);
        assert_eq!(block(0.05, 1_000_000_000), 50_000_000);
        assert_eq!(block(0.5, 1), 1);
    }

    #[test]
    fn scope_keys_change_with_any_limit() {
        let base = limits(|l| l.requests_per_minute = Some(10));
        let same = ScopeKey::new(&key(), &base);
        assert_eq!(same, ScopeKey::new(&key(), &base));
        assert_eq!(same.scope.as_ref(), "key:key-1");
        assert_eq!(same.hash.len(), 32);
        assert_ne!(same, ScopeKey::new(&organization(), &base));
        for changed in [
            limits(|l| l.requests_per_minute = Some(11)),
            limits(|l| {
                l.requests_per_minute = Some(10);
                l.tokens_per_minute = Some(10);
            }),
            limits(|l| {
                l.requests_per_minute = Some(10);
                l.budget = Some((1, Period::Daily));
            }),
        ] {
            assert_ne!(same.hash, ScopeKey::new(&key(), &changed).hash);
        }
        assert_eq!(
            ScopeKey::new(&team(), &base).scope.as_ref(),
            "team:5:org-1:team-1"
        );
    }

    #[test]
    fn windows_are_utc_minutes() {
        let at = |seconds| UNIX_EPOCH + Duration::from_secs(seconds);
        assert_eq!(window_start(at(START)), i64::try_from(START - 5).unwrap());
        assert_eq!(seconds_to_next_window(at(START)), 55);
        assert_eq!(seconds_to_next_window(at(START - 5)), 60);
        assert_eq!(
            seconds_to_next_window(at(START + 54) + Duration::from_millis(1)),
            1
        );
    }

    /// Cached concurrency slots are invalidated when liveness lapses, on
    /// recovery into a new epoch before flush, or when the local lease TTL
    /// expires.
    #[tokio::test(start_paused = true)]
    async fn expired_or_lapsed_concurrency_leases_cannot_admit_on_fast_path() {
        let database = database();
        let wall = Wall::new();
        let spend = Arc::new(FakeSpend::default());
        let concurrency = limits(|l| l.max_concurrent_requests = Some(2));
        let scopes = vec![(key(), concurrency)];

        let live = Arc::new(AtomicBool::new(true));
        let epoch = Arc::new(AtomicU64::new(1));
        let check = {
            let live = Arc::clone(&live);
            let epoch = Arc::clone(&epoch);
            Arc::new(move || LivenessState {
                live: live.load(Ordering::SeqCst),
                epoch: epoch.load(Ordering::SeqCst),
            })
        };
        let a_limits = ClusterLimits::with_liveness(
            database.store("node-a"),
            spend.clone(),
            settings(1.0),
            Arc::new(Metrics::default()),
            wall.clock(),
            check,
        );
        let a_limiter =
            Limiter::clustered_with_wall_clock(scopes.clone(), a_limits.clone(), wall.clock());
        let b = Node::new(&database, "node-b", &spend, settings(1.0), &wall, scopes).await;

        // A claims both slots, then releases one so one cached slot sits idle.
        let _a_held = a_limiter
            .acquire(&all(), Estimate::default())
            .await
            .unwrap();
        let a_temp = a_limiter
            .acquire(&all(), Estimate::default())
            .await
            .unwrap();
        drop(a_temp);

        // A misses its TTL; B deletes A's lease and takes both slots.
        database.advance(25);
        database.heartbeat("node-b");
        live.store(false, Ordering::SeqCst);
        let _b1 = b.admit(0, 0).await.unwrap();
        let _b2 = b.admit(0, 0).await.unwrap();

        // While lapsed, A must not admit from its cached slot.
        assert_eq!(
            a_limiter.acquire(&all(), Estimate::default()).await.err(),
            Some(Denied::Unavailable)
        );

        // Even after A's heartbeat recovers into a new epoch before any flush,
        // the pre-lapse cached slot is invalidated so A must consult the store
        // and see B's slots.
        database.heartbeat("node-a");
        epoch.fetch_add(1, Ordering::SeqCst);
        live.store(true, Ordering::SeqCst);
        assert_eq!(
            a_limiter.acquire(&all(), Estimate::default()).await.err(),
            Some(Denied::Limited(Level::Key, Rejection::ConcurrencyLimited))
        );

        // Without an external liveness hook, advancing past node_ttl still
        // invalidates cached slots so an expired lease cannot admit locally.
        drop((_b1, _b2));
        // First flush resets B's peak to 0; second returns its idle slots.
        b.limits.flush().await.unwrap();
        b.limits.flush().await.unwrap();
        let c = Node::new(
            &database,
            "node-c",
            &spend,
            settings(1.0),
            &wall,
            vec![(key(), concurrency)],
        )
        .await;
        let c_temp = c.admit(0, 0).await.unwrap();
        drop(c_temp);
        database.set_failing(true);
        tokio::time::advance(settings(1.0).node_ttl).await;
        assert_eq!(c.admit(0, 0).await.err(), Some(Denied::Unavailable));
    }

    /// Serializing snapshot-to-commit on one node prevents two concurrent
    /// reservations on A (60 and 40) from committing out of order around B
    /// reserving 40 and overshooting a limit of 100.
    #[tokio::test]
    async fn reordered_reservations_on_one_node_cannot_exceed_limit() {
        struct DelayedFirstReserve {
            inner: Arc<dyn LimitStore>,
            first_started: Arc<tokio::sync::Notify>,
            release_first: Arc<tokio::sync::Notify>,
        }

        impl LimitStore for DelayedFirstReserve {
            fn clear_node(&self) -> BoxFuture<'_, Result<(), StoreError>> {
                self.inner.clear_node()
            }
            fn claim_window<'a>(
                &'a self,
                key: &'a WindowKey,
                amount: u64,
                limit: u64,
            ) -> BoxFuture<'a, Result<u64, StoreError>> {
                self.inner.claim_window(key, amount, limit)
            }
            fn claim_slots<'a>(
                &'a self,
                key: &'a ScopeKey,
                amount: u32,
                max: u32,
                ttl: Duration,
            ) -> BoxFuture<'a, Result<u32, StoreError>> {
                self.inner.claim_slots(key, amount, max, ttl)
            }
            fn reserve<'a>(
                &'a self,
                reservations: &'a [Reservation],
                ttl: Duration,
            ) -> BoxFuture<'a, Result<ReserveOutcome, StoreError>> {
                let pause = reservations.iter().any(|r| r.amount == 60);
                Box::pin(async move {
                    if pause {
                        self.first_started.notify_one();
                        self.release_first.notified().await;
                    }
                    self.inner.reserve(reservations, ttl).await
                })
            }
            fn seed_ledgers<'a>(
                &'a self,
                seeds: &'a [(LedgerKey, u128)],
            ) -> BoxFuture<'a, Result<(), StoreError>> {
                self.inner.seed_ledgers(seeds)
            }
            fn flush<'a>(
                &'a self,
                batch: &'a FlushBatch,
            ) -> BoxFuture<'a, Result<Vec<(ScopeKey, u32)>, StoreError>> {
                self.inner.flush(batch)
            }
            fn prune_windows(&self, before: i64) -> BoxFuture<'_, Result<(), StoreError>> {
                self.inner.prune_windows(before)
            }
        }

        let database = database();
        let wall = Wall::new();
        let spend = Arc::new(FakeSpend::default());
        let budget = limits(|l| l.budget = Some((100, Period::Total)));
        let scopes = vec![(organization(), budget)];

        let first_started = Arc::new(tokio::sync::Notify::new());
        let release_first = Arc::new(tokio::sync::Notify::new());
        let wrapped: Arc<dyn LimitStore> = Arc::new(DelayedFirstReserve {
            inner: database.store("node-a"),
            first_started: Arc::clone(&first_started),
            release_first: Arc::clone(&release_first),
        });
        let a_limits = ClusterLimits::with_wall_clock(
            wrapped,
            spend.clone(),
            settings(0.1),
            Arc::new(Metrics::default()),
            wall.clock(),
        );
        let a = Arc::new(Limiter::clustered_with_wall_clock(
            scopes.clone(),
            a_limits,
            wall.clock(),
        ));
        let b = Node::new(&database, "node-b", &spend, settings(0.1), &wall, scopes).await;

        // Seed the ledger first (call 0).
        let seed = a.acquire(&all(), Estimate::default()).await.unwrap();
        seed.not_sent();

        // Start A's first reservation (60), which pauses inside the store (call 1).
        let a_first = {
            let a = Arc::clone(&a);
            tokio::spawn(async move {
                a.acquire(
                    &all(),
                    Estimate {
                        tokens: 0,
                        cost: 60,
                    },
                )
                .await
            })
        };
        first_started.notified().await;

        // Start A's second reservation (40) while the first is in flight.
        let a_second = {
            let a = Arc::clone(&a);
            tokio::spawn(async move {
                a.acquire(
                    &all(),
                    Estimate {
                        tokens: 0,
                        cost: 40,
                    },
                )
                .await
            })
        };
        for _ in 0..5 {
            tokio::task::yield_now().await;
        }
        // B reserves 40 before A's first reservation completes.
        let b_res = b.admit(0, 40).await.unwrap();

        // Release A's first reservation (60); A's second (40) must now be denied.
        release_first.notify_one();
        let a1 = a_first.await.unwrap();
        let a2 = a_second.await.unwrap();
        let total = usize::from(a1.is_ok()) * 60 + usize::from(a2.is_ok()) * 40 + 40;
        assert!(total <= 100, "over-reserved: total={total}");
        assert!(a1.is_ok());
        assert!(a2.is_err());
        drop((a1, b_res));
    }

    /// Retrying a flush whose commit acknowledgement was lost applies spent,
    /// overage, and slot returns once, and still flushes new spend settled
    /// before the retry.
    #[tokio::test]
    async fn ambiguous_flush_retries_apply_additive_updates_once() {
        let database = database();
        let wall = Wall::new();
        let spend = Arc::new(FakeSpend::default());
        let quota = limits(|l| {
            l.token_quota = Some((500, Period::Total));
            l.tokens_per_minute = Some(400);
            l.max_concurrent_requests = Some(8);
        });
        let a = Node::new(
            &database,
            "node-a",
            &spend,
            settings(0.25),
            &wall,
            vec![(key(), quota)],
        )
        .await;
        // Claim 2 slots (0.25 of 8) and the full 100-token window block (0.25 of
        // 400), then settle 107 tokens so 7 overage must be flushed to the store.
        let admission = a.admit(100, 0).await.unwrap();
        admission.record(Some(usage(107)), None);
        drop(admission);

        // Flush commits in the store, then fails before ack.
        database.set_fail_after_flush_commit(true);
        assert!(a.limits.flush().await.is_err());

        // Settle 10 more tokens while the first flush is unconfirmed.
        let second = a.admit(10, 0).await.unwrap();
        second.record(Some(usage(10)), None);
        drop(second);

        // Retry succeeds: batch 1 is deduplicated (107, not 214), batch 2 adds 10.
        database.set_fail_after_flush_commit(false);
        a.limits.flush().await.unwrap();

        let scope = ScopeKey::new(&key(), &quota);
        let ledger = LedgerKey {
            scope: scope.clone(),
            kind: LedgerKind::Quota,
            period: 0,
        };
        let window = WindowKey {
            scope: scope.clone(),
            kind: WindowKind::Tokens,
            start: window_start(wall.now()),
        };
        assert_eq!(MemoryDatabase::spent(&database, &ledger), Some(117));
        assert_eq!(database.held(&ledger, "node-a"), 0);
        // 100 initial block + 7 overage applied once + 100 second block = 207
        // (would be 214 if overage were applied twice).
        assert_eq!(database.window_used(&window), 207);
        // 2 slots leased, 1 returned on the first flush (not 2 on retry) -> 1 left.
        assert_eq!(database.leased(&scope), 1);
    }

    /// After a replacement reuses a dead node_id, the old process is fenced
    /// from reserving, claiming slots, flushing, or clearing the replacement's
    /// state.
    #[tokio::test]
    async fn stale_process_is_fenced_after_node_id_takeover() {
        let database = database();
        let ttl = Duration::from_secs(20);
        let scope = ScopeKey::new(&key(), &limits(|l| l.max_concurrent_requests = Some(4)));
        let ledger = LedgerKey {
            scope: scope.clone(),
            kind: LedgerKind::Budget,
            period: 0,
        };

        let old = database.store("node-a");
        old.seed_ledgers(&[(ledger.clone(), 0)]).await.unwrap();
        assert_eq!(old.claim_slots(&scope, 2, 4, ttl).await.unwrap(), 2);
        let res = |amount| Reservation {
            key: ledger.clone(),
            limit: 100,
            amount,
            pending_spent: 0,
            own_held: 0,
        };
        assert_eq!(
            old.reserve(&[res(30)], ttl).await.unwrap(),
            ReserveOutcome::Reserved
        );

        // Partition exceeds TTL and a replacement takes over "node-a".
        database.advance(25);
        let replacement = database.store("node-a");
        replacement.clear_node().await.unwrap();
        assert_eq!(replacement.claim_slots(&scope, 2, 4, ttl).await.unwrap(), 2);
        assert_eq!(
            replacement.reserve(&[res(40)], ttl).await.unwrap(),
            ReserveOutcome::Reserved
        );

        // Old process is fenced on every mutation.
        assert_eq!(old.reserve(&[res(10)], ttl).await, Err(StoreError::NotLive));
        assert_eq!(
            old.claim_slots(&scope, 1, 4, ttl).await,
            Err(StoreError::NotLive)
        );
        assert_eq!(
            old.flush(&FlushBatch {
                seq: 1,
                holds: Vec::new(),
                spent: vec![(ledger.clone(), 30)],
                overage: Vec::new(),
                returned: vec![(scope.clone(), 2)],
            })
            .await,
            Err(StoreError::NotLive)
        );
        assert_eq!(old.clear_node().await, Err(StoreError::NotLive));

        // Replacement's state is intact.
        assert_eq!(database.held(&ledger, "node-a"), 40);
        assert_eq!(MemoryDatabase::spent(&database, &ledger), Some(0));
        assert_eq!(database.leased(&scope), 2);
    }
}

mod postgres {
    use super::*;

    /// Runs `body` against a fresh schema, which is dropped afterwards even
    /// if the body panics; skipped without `NARADA_TEST_POSTGRES_URL`.
    async fn run<F, Fut>(test: &str, body: F)
    where
        F: FnOnce(Arc<testing::Schema>) -> Fut,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let Some(url) = testing::url(test) else {
            return;
        };
        let schema = Arc::new(testing::Schema::create(&url, 16).await);
        let result = tokio::spawn(body(Arc::clone(&schema))).await;
        schema.cleanup().await;
        if let Err(error) = result {
            std::panic::resume_unwind(error.into_panic());
        }
    }

    macro_rules! scenario {
        ($name:ident) => {
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn $name() {
                run(
                    concat!("postgres::", stringify!($name)),
                    |schema| async move {
                        super::$name(&*schema).await;
                    },
                )
                .await;
            }
        };
    }

    scenario!(windows_never_exceed_the_limit);
    scenario!(token_overage_reaches_the_window);
    scenario!(concurrency_leases_never_exceed_the_limit);
    scenario!(budgets_are_exact_across_nodes);
    scenario!(dead_nodes_holds_stop_counting);
    scenario!(concurrent_reservations_on_one_node_see_each_other);
    scenario!(ledgers_are_seeded_and_reset_by_limit_changes);
    scenario!(shutdown_flushes_and_releases);

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn stress_never_exceeds_limits() {
        run(
            "postgres::stress_never_exceeds_limits",
            |schema| async move {
                super::stress(&*schema, 4, 8, 15).await;
            },
        )
        .await;
    }

    /// Slot and window claims, stale node rows, pruning, and exact large
    /// amounts on the real schema.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn store_operations_on_the_schema() {
        run(
            "postgres::store_operations_on_the_schema",
            |schema| async move {
                let store = schema.store("node-a").await;
                let ttl = Duration::from_secs(20);
                let scope = ScopeKey::new(&key(), &limits(|l| l.max_concurrent_requests = Some(4)));
                assert_eq!(store.claim_slots(&scope, 3, 4, ttl).await.unwrap(), 3);
                assert_eq!(store.claim_slots(&scope, 3, 4, ttl).await.unwrap(), 1);
                assert_eq!(store.claim_slots(&scope, 3, 4, ttl).await.unwrap(), 0);
                // A restarted process with the same id starts without leases.
                store.clear_node().await.unwrap();
                assert_eq!(
                    schema
                        .query_i64("SELECT COUNT(*) FROM concurrency_leases")
                        .await,
                    0
                );
                let window = |start| WindowKey {
                    scope: scope.clone(),
                    kind: WindowKind::Tokens,
                    start,
                };
                assert_eq!(store.claim_window(&window(0), 5, 8).await.unwrap(), 5);
                assert_eq!(store.claim_window(&window(0), 5, 8).await.unwrap(), 3);
                assert_eq!(store.claim_window(&window(0), 5, 8).await.unwrap(), 0);
                assert_eq!(store.claim_window(&window(60), 9, 8).await.unwrap(), 8);
                // Pruning skips while another node (here: a concurrent test on
                // the same database) holds the prune lock.
                let mut windows = 2;
                for _ in 0..100 {
                    store.prune_windows(60).await.unwrap();
                    windows = schema.query_i64("SELECT COUNT(*) FROM limit_windows").await;
                    if windows == 1 {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                assert_eq!(windows, 1);
                // Amounts beyond BIGINT are exact.
                let ledger = LedgerKey {
                    scope: scope.clone(),
                    kind: LedgerKind::Budget,
                    period: 0,
                };
                let huge = u128::from(u64::MAX) * 1_000;
                store.seed_ledgers(&[(ledger.clone(), huge)]).await.unwrap();
                store.seed_ledgers(&[(ledger.clone(), 1)]).await.unwrap();
                assert_eq!(schema.spent(&ledger).await, Some(huge));
                assert_eq!(
                    schema
                        .query_text("SELECT spent::TEXT FROM limit_ledgers")
                        .await,
                    huge.to_string()
                );

                // Replaying a flush with the same sequence applies additive
                // updates (spent, overage, slot returns) only once.
                let scope_key = ledger.scope.clone();
                assert_eq!(store.claim_slots(&scope_key, 3, 4, ttl).await.unwrap(), 3);
                let batch = FlushBatch {
                    seq: 1,
                    holds: vec![(ledger.clone(), 5)],
                    spent: vec![(ledger.clone(), 10)],
                    overage: vec![(window(60), 2)],
                    returned: vec![(scope_key.clone(), 1)],
                };
                assert_eq!(
                    store.flush(&batch).await.unwrap(),
                    vec![(scope_key.clone(), 2)]
                );
                assert_eq!(
                    store.flush(&batch).await.unwrap(),
                    vec![(scope_key.clone(), 2)]
                );
                assert_eq!(schema.spent(&ledger).await, Some(huge + 10));
                assert_eq!(
                    schema
                        .query_i64("SELECT used FROM limit_windows WHERE window_start = 60")
                        .await,
                    10
                );

                // Replacement takeover fences the old process on every mutation.
                let new_started = schema.register_replacement("node-a").await;
                let replacement =
                    PostgresLimitStore::new(schema.pool.clone(), "node-a", new_started);
                replacement.clear_node().await.unwrap();
                assert_eq!(
                    replacement
                        .claim_slots(&scope_key, 2, 4, ttl)
                        .await
                        .unwrap(),
                    2
                );
                let res = Reservation {
                    key: ledger.clone(),
                    limit: huge + 100,
                    amount: 20,
                    pending_spent: 0,
                    own_held: 0,
                };
                assert_eq!(
                    replacement
                        .reserve(std::slice::from_ref(&res), ttl)
                        .await
                        .unwrap(),
                    ReserveOutcome::Reserved
                );
                assert_eq!(store.reserve(&[res], ttl).await, Err(StoreError::NotLive));
                assert_eq!(
                    store.claim_slots(&scope_key, 1, 4, ttl).await,
                    Err(StoreError::NotLive)
                );
                assert_eq!(store.flush(&batch).await, Err(StoreError::NotLive));
                assert_eq!(store.clear_node().await, Err(StoreError::NotLive));
                assert_eq!(
                    schema
                        .query_i64(
                            "SELECT slots::BIGINT FROM concurrency_leases WHERE node_id = 'node-a'"
                        )
                        .await,
                    2
                );
                assert_eq!(
                    schema
                        .query_text(
                            "SELECT reserved::TEXT FROM ledger_holds WHERE node_id = 'node-a'"
                        )
                        .await,
                    "20"
                );
            },
        )
        .await;
    }
}
