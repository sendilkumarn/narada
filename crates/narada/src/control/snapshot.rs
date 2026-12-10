//! The live snapshot that inference reads: the catalog and the runtime
//! pieces built from it, swapped atomically after each management change.
//!
//! Each inference request reads one [`Snapshot`] at its start and uses it
//! throughout, so a swap never changes a request in flight.

use std::{
    sync::{Arc, PoisonError, RwLock},
    time::SystemTime,
};

use crate::{
    access::keys::KeyStore,
    catalog::{
        Catalog,
        build::{self, AllowlistError},
    },
    cluster::limits::node::ClusterLimits,
    limits::{
        Scope,
        admission::{LedgerKind, Limiter, Reconfigured},
    },
    metering::pricing::PriceTable,
    routing::{breaker::BreakerSettings, plan::AliasTable},
    storage::{Storage, StorageError, millis},
};

/// An immutable catalog and the runtime pieces built from it: the virtual
/// key store (with each key's policy), the alias table, the price table,
/// and the limiter. Static gateway keys are not part of it.
pub(crate) struct Snapshot {
    catalog: Catalog,
    virtual_keys: Arc<KeyStore>,
    aliases: Arc<AliasTable>,
    prices: Arc<PriceTable>,
    limiter: Arc<Limiter>,
    /// Whether model allowlists or token and cost limits need the body.
    needs_body: bool,
}

impl Snapshot {
    /// Builds the first snapshot of `catalog`, with fresh breakers and limit
    /// state.
    ///
    /// # Errors
    /// Returns an error if a validated allowlist does not convert.
    pub(crate) fn build(
        catalog: Catalog,
        breaker: BreakerSettings,
    ) -> Result<Self, AllowlistError> {
        Self::build_with(catalog, breaker, None)
    }

    /// Builds the first snapshot of `catalog`, enforcing limits across the
    /// cluster through `cluster` when given (PostgreSQL deployments).
    /// Snapshots rebuilt from it stay clustered.
    ///
    /// # Errors
    /// Returns an error if a validated allowlist does not convert.
    pub(crate) fn build_with(
        catalog: Catalog,
        breaker: BreakerSettings,
        cluster: Option<ClusterLimits>,
    ) -> Result<Self, AllowlistError> {
        let virtual_keys = build::key_store(&catalog)?;
        let aliases = AliasTable::new(build::alias_specs(&catalog), breaker);
        let prices = PriceTable::new(build::price_entries(&catalog));
        let scopes = build::limit_scopes(&catalog);
        let limiter = match cluster {
            Some(cluster) => Limiter::clustered(scopes, cluster),
            None => Limiter::new(scopes),
        };
        Ok(Self::from_parts(
            catalog,
            virtual_keys,
            aliases,
            prices,
            Arc::new(limiter),
        ))
    }

    /// Builds the snapshot of `catalog` that follows this one. Breakers of
    /// unchanged deployments and the state of scopes with unchanged limits
    /// carry over. Also returns the new or changed scopes whose budget or
    /// quota ledgers start empty and need [`seed`]ing before the swap.
    ///
    /// # Errors
    /// Returns an error if a validated allowlist does not convert.
    pub(crate) fn rebuild(&self, catalog: Catalog) -> Result<(Self, Vec<Scope>), AllowlistError> {
        let virtual_keys = build::key_store(&catalog)?;
        let aliases = self.aliases.reconfigure(build::alias_specs(&catalog));
        let prices = PriceTable::new(build::price_entries(&catalog));
        let Reconfigured { limiter, fresh } =
            self.limiter.reconfigure(build::limit_scopes(&catalog));
        let snapshot = Self::from_parts(catalog, virtual_keys, aliases, prices, Arc::new(limiter));
        Ok((snapshot, fresh))
    }

    pub(crate) fn from_parts(
        catalog: Catalog,
        virtual_keys: KeyStore,
        aliases: AliasTable,
        prices: PriceTable,
        limiter: Arc<Limiter>,
    ) -> Self {
        let needs_body = virtual_keys.restricts_models() || limiter.needs_estimate();
        Self {
            catalog,
            virtual_keys: Arc::new(virtual_keys),
            aliases: Arc::new(aliases),
            prices: Arc::new(prices),
            limiter,
            needs_body,
        }
    }

    /// The same snapshot with another limiter.
    #[cfg(test)]
    pub(crate) fn with_limiter(&self, limiter: Arc<Limiter>) -> Self {
        let needs_body = self.virtual_keys.restricts_models() || limiter.needs_estimate();
        Self {
            catalog: self.catalog.clone(),
            virtual_keys: Arc::clone(&self.virtual_keys),
            aliases: Arc::clone(&self.aliases),
            prices: Arc::clone(&self.prices),
            limiter,
            needs_body,
        }
    }

    pub(crate) fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    pub(crate) fn virtual_keys(&self) -> &KeyStore {
        &self.virtual_keys
    }

    pub(crate) fn aliases(&self) -> &AliasTable {
        &self.aliases
    }

    pub(crate) fn prices(&self) -> &Arc<PriceTable> {
        &self.prices
    }

    pub(crate) fn limiter(&self) -> &Arc<Limiter> {
        &self.limiter
    }

    /// Whether any key's policy restricts models or any scope's limits need
    /// a token or cost estimate, so that requests must be buffered.
    pub(crate) fn needs_body(&self) -> bool {
        self.needs_body
    }
}

/// Seeds the budget and quota ledgers of `scopes` (every limited scope when
/// `None`) with the spend stored for the period containing `now`.
///
/// # Errors
/// A storage error; ledgers already seeded keep their amounts.
pub(crate) async fn seed(
    storage: &Storage,
    limiter: &Limiter,
    scopes: Option<&[Scope]>,
    now: SystemTime,
) -> Result<(), StorageError> {
    let queries = limiter.spend_queries(scopes, now);
    if queries.is_empty() {
        return Ok(());
    }
    let request: Vec<_> = queries
        .iter()
        .map(|query| (query.scope.clone(), query.since.map(millis)))
        .collect();
    let spends = storage.run(move |storage| storage.spend(&request)).await?;
    for (query, spend) in queries.iter().zip(spends) {
        let amount = match query.kind {
            LedgerKind::Budget => spend.cost,
            LedgerKind::Quota => spend.tokens,
        };
        if amount > 0 {
            limiter.seed_spend(&query.scope, query.kind, amount, now);
        }
    }
    Ok(())
}

/// Holds the current snapshot. Cheap to clone; clones share the snapshot.
#[derive(Clone)]
pub(crate) struct Live {
    current: Arc<RwLock<Arc<Snapshot>>>,
    swappable: bool,
}

impl Live {
    /// A snapshot that never changes while serving (no management API).
    pub(crate) fn fixed(snapshot: Snapshot) -> Self {
        Self::new(snapshot, false)
    }

    /// A snapshot that management changes replace.
    pub(crate) fn swappable(snapshot: Snapshot) -> Self {
        Self::new(snapshot, true)
    }

    fn new(snapshot: Snapshot, swappable: bool) -> Self {
        Self {
            current: Arc::new(RwLock::new(Arc::new(snapshot))),
            swappable,
        }
    }

    /// Whether [`Live::swap`] may replace the snapshot while serving.
    pub(crate) fn is_swappable(&self) -> bool {
        self.swappable
    }

    /// The current snapshot.
    pub(crate) fn load(&self) -> Arc<Snapshot> {
        // The lock only guards an `Arc` swap, which cannot leave it
        // inconsistent, so a poisoned lock is still usable.
        Arc::clone(&self.current.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// Replaces the current snapshot; requests already holding the previous
    /// one keep it.
    pub(crate) fn swap(&self, snapshot: Arc<Snapshot>) {
        *self.current.write().unwrap_or_else(PoisonError::into_inner) = snapshot;
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use serde_json::json;

    use super::*;
    use crate::{
        catalog::spec::CatalogSpec, limits::Estimate, metering::Usage, storage::testing::TempDir,
    };

    fn breaker() -> BreakerSettings {
        BreakerSettings {
            failure_threshold: 1,
            cooldown: Duration::from_secs(60),
        }
    }

    fn catalog(value: serde_json::Value) -> Catalog {
        let spec: CatalogSpec = serde_json::from_value(value).unwrap();
        Catalog::from_spec(spec, "").unwrap()
    }

    #[test]
    fn snapshots_report_whether_requests_need_their_body() {
        let empty = Snapshot::build(Catalog::default(), breaker()).unwrap();
        assert!(!empty.needs_body());
        assert!(empty.virtual_keys().is_empty());

        let restricted = Snapshot::build(
            catalog(json!({"organizations": [{"id": "acme", "models": ["m"]}]})),
            breaker(),
        )
        .unwrap();
        // No key is affected yet.
        assert!(!restricted.needs_body());

        let limited = Snapshot::build(
            catalog(json!({"organizations": [{
                "id": "acme", "limits": {"token_quota": 10, "token_quota_period": "daily"},
            }]})),
            breaker(),
        )
        .unwrap();
        assert!(limited.needs_body());
    }

    #[test]
    fn swaps_replace_the_snapshot_for_later_loads_only() {
        let live = Live::swappable(Snapshot::build(Catalog::default(), breaker()).unwrap());
        assert!(live.is_swappable());
        let before = live.load();
        let next = Snapshot::build(
            catalog(json!({"models": [{"name": "fast", "deployments": [
                {"provider": "openai", "model": "m"},
            ]}]})),
            breaker(),
        )
        .unwrap();
        live.clone().swap(Arc::new(next));
        assert!(before.aliases().is_empty());
        assert!(live.load().aliases().contains("fast"));
        assert!(
            !Live::fixed(Snapshot::build(Catalog::default(), breaker()).unwrap()).is_swappable()
        );
    }

    #[tokio::test]
    async fn rebuilds_keep_unchanged_scopes_and_seed_fresh_ones() {
        let dir = TempDir::new();
        let storage = dir.open();
        let quota = json!({"token_quota": 1000, "token_quota_period": "total"});
        let first = Snapshot::build(
            catalog(json!({"organizations": [
                {"id": "acme", "limits": quota},
                {"id": "globex", "limits": quota},
            ]})),
            breaker(),
        )
        .unwrap();
        // 400 tokens of acme usage are stored; globex has spent 100 in memory.
        let mut event = crate::storage::usage::tests::event(1, 1, 1_000);
        event.organization = Some(Arc::from("acme"));
        event.usage = Some(Usage {
            input_tokens: 400,
            ..Usage::default()
        });
        storage.insert_usage(&[event]).unwrap();
        let globex = Scope::Organization(Arc::from("globex"));
        let admission = first
            .limiter()
            .admit(
                std::slice::from_ref(&globex),
                Estimate {
                    tokens: 100,
                    cost: 0,
                },
                tokio::time::Instant::now(),
                SystemTime::now(),
            )
            .unwrap();
        drop(admission);

        // acme's quota changes; globex's does not.
        let (next, fresh) = first
            .rebuild(catalog(json!({"organizations": [
                {"id": "acme", "limits": {"token_quota": 450, "token_quota_period": "total"}},
                {"id": "globex", "limits": quota},
            ]})))
            .unwrap();
        let acme = Scope::Organization(Arc::from("acme"));
        assert_eq!(fresh, std::slice::from_ref(&acme));
        seed(&storage, next.limiter(), Some(&fresh), SystemTime::now())
            .await
            .unwrap();
        let estimate = Estimate {
            tokens: 100,
            cost: 0,
        };
        let now = tokio::time::Instant::now();
        // 400 stored + 100 > 450.
        assert!(
            next.limiter()
                .admit(
                    std::slice::from_ref(&acme),
                    estimate,
                    now,
                    SystemTime::now()
                )
                .is_err()
        );
        // globex kept its 100 tokens: 900 more fit, 901 do not.
        let big = Estimate {
            tokens: 901,
            cost: 0,
        };
        assert!(
            next.limiter()
                .admit(std::slice::from_ref(&globex), big, now, SystemTime::now())
                .is_err()
        );
    }
}
