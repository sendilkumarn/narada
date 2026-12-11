//! The PostgreSQL [`LimitStore`]: the tables of migration
//! `0002_cluster_limits.sql`, with node liveness from `cluster_nodes`.
//!
//! Every limit-preserving change is either one conditional statement
//! (window claims) or a transaction that first locks a row per scope
//! (concurrency) or per ledger (reservations), so concurrent nodes are
//! serialized where a sum must stay within a limit. Ledgers are always
//! locked in key order. Amounts above `BIGINT` travel as decimal text cast
//! to `NUMERIC`, never as floating point.

use std::{
    sync::Arc,
    time::{Duration, SystemTime},
};

use deadpool_postgres::{Pool, Transaction};
use tokio_postgres::types::ToSql;

use super::{
    BoxFuture, FlushBatch, LedgerKey, LimitStore, Reservation, ReserveOutcome, ScopeKey,
    StoreError, WindowKey, ledger_kind_str,
};

/// Window amounts are capped so that two of them still fit a `BIGINT`.
const MAX_WINDOW_USED: i64 = 1 << 61;

/// The advisory lock key under which one node at a time prunes windows.
const PRUNE_LOCK: i64 = 0x6e61_7261_6461_4c57;

/// Whether the node in column `node` is live: its heartbeat, by the
/// database clock, is newer than the TTL in seconds bound at `$ttl`.
macro_rules! live {
    ($node:literal, $ttl:literal) => {
        concat!(
            "EXISTS (SELECT 1 FROM cluster_nodes n WHERE n.node_id = ",
            $node,
            " AND n.heartbeat_at > now() - make_interval(secs => ",
            $ttl,
            "))"
        )
    };
}

/// The shared limits in PostgreSQL, bound to one node registration.
pub(crate) struct PostgresLimitStore {
    pool: Pool,
    node_id: Arc<str>,
    started_at: SystemTime,
}

impl PostgresLimitStore {
    /// A store over `pool` (whose sessions use the schema holding the
    /// cluster tables) acting for `node_id` registered at `started_at`.
    pub(crate) fn new(pool: Pool, node_id: impl Into<Arc<str>>, started_at: SystemTime) -> Self {
        Self {
            pool,
            node_id: node_id.into(),
            started_at,
        }
    }

    async fn client(
        &self,
        operation: &'static str,
    ) -> Result<deadpool_postgres::Object, StoreError> {
        self.pool.get().await.map_err(|_| StoreError::Database {
            operation,
            code: None,
        })
    }
}

/// Maps a driver error to its operation and SQLSTATE only.
fn database(operation: &'static str) -> impl Fn(tokio_postgres::Error) -> StoreError {
    move |error| StoreError::Database {
        operation,
        code: error.code().map(|code| code.code().to_owned()),
    }
}

fn ttl_seconds(ttl: Duration) -> f64 {
    ttl.as_secs_f64()
}

fn period_key(key: &LedgerKey) -> i64 {
    i64::try_from(key.period).unwrap_or(i64::MAX)
}

fn bigint(value: u64) -> i64 {
    i64::try_from(value)
        .unwrap_or(i64::MAX)
        .min(MAX_WINDOW_USED)
}

/// Parses a non-negative integral `NUMERIC` rendered as text, saturating
/// at `u128::MAX`.
fn amount(text: &str, operation: &'static str) -> Result<u128, StoreError> {
    let digits = text.trim();
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(StoreError::Database {
            operation,
            code: None,
        });
    }
    Ok(digits.parse().unwrap_or(u128::MAX))
}

/// Locks this process's `cluster_nodes` row (`FOR SHARE`) and verifies that
/// its `started_at` generation still matches and its heartbeat is within `ttl`.
async fn fence_live(
    transaction: &Transaction<'_>,
    node_id: &str,
    started_at: SystemTime,
    ttl: f64,
    operation: &'static str,
) -> Result<(), StoreError> {
    let statement = transaction
        .prepare_cached(
            "SELECT 1 FROM cluster_nodes \
             WHERE node_id = $1 AND started_at = $2 \
             AND heartbeat_at > now() - make_interval(secs => $3) \
             FOR SHARE",
        )
        .await
        .map_err(database(operation))?;
    let row = transaction
        .query_opt(&statement, &[&node_id, &started_at, &ttl])
        .await
        .map_err(database(operation))?;
    if row.is_some() {
        Ok(())
    } else {
        Err(StoreError::NotLive)
    }
}

/// Locks this process's `cluster_nodes` row (`FOR SHARE`) and verifies that
/// its `started_at` generation still matches (no replacement took over).
async fn fence_owner(
    transaction: &Transaction<'_>,
    node_id: &str,
    started_at: SystemTime,
    operation: &'static str,
) -> Result<(), StoreError> {
    let statement = transaction
        .prepare_cached(
            "SELECT 1 FROM cluster_nodes \
             WHERE node_id = $1 AND started_at = $2 \
             FOR SHARE",
        )
        .await
        .map_err(database(operation))?;
    let row = transaction
        .query_opt(&statement, &[&node_id, &started_at])
        .await
        .map_err(database(operation))?;
    if row.is_some() {
        Ok(())
    } else {
        Err(StoreError::NotLive)
    }
}

impl LimitStore for PostgresLimitStore {
    fn clear_node(&self) -> BoxFuture<'_, Result<(), StoreError>> {
        Box::pin(async move {
            const OPERATION: &str = "clear_node";
            let mut client = self.client(OPERATION).await?;
            let transaction = client.transaction().await.map_err(database(OPERATION))?;
            let node_id: &str = &self.node_id;
            fence_owner(&transaction, node_id, self.started_at, OPERATION).await?;
            for sql in [
                "DELETE FROM ledger_holds WHERE node_id = $1",
                "DELETE FROM concurrency_leases WHERE node_id = $1",
                "DELETE FROM limit_flushes WHERE node_id = $1",
            ] {
                transaction
                    .execute(sql, &[&node_id])
                    .await
                    .map_err(database(OPERATION))?;
            }
            transaction.commit().await.map_err(database(OPERATION))
        })
    }

    fn claim_window<'a>(
        &'a self,
        key: &'a WindowKey,
        amount: u64,
        limit: u64,
    ) -> BoxFuture<'a, Result<u64, StoreError>> {
        Box::pin(async move {
            const OPERATION: &str = "claim_window";
            let client = self.client(OPERATION).await?;
            // Both assignments read the row before the update, under its
            // row lock, so the grant and the new total agree.
            let statement = client
                .prepare_cached(
                    "INSERT INTO limit_windows AS w \
                     (scope, limit_hash, kind, window_start, used, last_grant) \
                     VALUES ($1, $2, $3, $4::BIGINT, LEAST($5::BIGINT, $6::BIGINT), \
                     LEAST($5::BIGINT, $6::BIGINT)) \
                     ON CONFLICT (scope, limit_hash, kind, window_start) DO UPDATE SET \
                     used = w.used + LEAST($5::BIGINT, GREATEST($6::BIGINT - w.used, 0)), \
                     last_grant = LEAST($5::BIGINT, GREATEST($6::BIGINT - w.used, 0)) \
                     RETURNING last_grant",
                )
                .await
                .map_err(database(OPERATION))?;
            let scope: &str = &key.scope.scope;
            let hash: &str = &key.scope.hash;
            let row = client
                .query_one(
                    &statement,
                    &[
                        &scope,
                        &hash,
                        &key.kind.as_str(),
                        &key.start,
                        &bigint(amount),
                        &bigint(limit),
                    ],
                )
                .await
                .map_err(database(OPERATION))?;
            let granted: i64 = row.try_get(0).map_err(database(OPERATION))?;
            Ok(u64::try_from(granted).unwrap_or(0))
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
            const OPERATION: &str = "claim_slots";
            let mut client = self.client(OPERATION).await?;
            let transaction = client.transaction().await.map_err(database(OPERATION))?;
            let ttl = ttl_seconds(ttl);
            let node_id: &str = &self.node_id;
            fence_live(&transaction, node_id, self.started_at, ttl, OPERATION).await?;
            let scope: &str = &key.scope;
            let hash: &str = &key.hash;
            let params: [&(dyn ToSql + Sync); 2] = [&scope, &hash];
            transaction
                .execute(
                    "INSERT INTO concurrency_scopes (scope, limit_hash) VALUES ($1, $2) \
                     ON CONFLICT DO NOTHING",
                    &params,
                )
                .await
                .map_err(database(OPERATION))?;
            transaction
                .execute(
                    "SELECT 1 FROM concurrency_scopes WHERE scope = $1 AND limit_hash = $2 \
                     FOR UPDATE",
                    &params,
                )
                .await
                .map_err(database(OPERATION))?;
            // With the scope locked, each statement sees every lease
            // committed before it.
            transaction
                .execute(
                    concat!(
                        "DELETE FROM concurrency_leases l WHERE l.scope = $1 ",
                        "AND l.limit_hash = $2 AND NOT ",
                        live!("l.node_id", "$3")
                    ),
                    &[&scope, &hash, &ttl],
                )
                .await
                .map_err(database(OPERATION))?;
            let row = transaction
                .query_one(
                    "SELECT COALESCE(SUM(slots), 0)::BIGINT FROM concurrency_leases \
                     WHERE scope = $1 AND limit_hash = $2",
                    &params,
                )
                .await
                .map_err(database(OPERATION))?;
            let leased: i64 = row.try_get(0).map_err(database(OPERATION))?;
            let available = i64::from(max).saturating_sub(leased).max(0);
            let granted = i64::from(amount).min(available);
            if granted > 0 {
                let slots = i32::try_from(granted).unwrap_or(i32::MAX);
                transaction
                    .execute(
                        "INSERT INTO concurrency_leases AS l (scope, limit_hash, node_id, slots) \
                         VALUES ($1, $2, $3, $4) \
                         ON CONFLICT (scope, limit_hash, node_id) \
                         DO UPDATE SET slots = l.slots + EXCLUDED.slots",
                        &[&scope, &hash, &node_id, &slots],
                    )
                    .await
                    .map_err(database(OPERATION))?;
            }
            transaction.commit().await.map_err(database(OPERATION))?;
            Ok(u32::try_from(granted).unwrap_or(0))
        })
    }

    fn reserve<'a>(
        &'a self,
        reservations: &'a [Reservation],
        ttl: Duration,
    ) -> BoxFuture<'a, Result<ReserveOutcome, StoreError>> {
        Box::pin(async move {
            const OPERATION: &str = "reserve";
            let mut client = self.client(OPERATION).await?;
            let transaction = client.transaction().await.map_err(database(OPERATION))?;
            let ttl = ttl_seconds(ttl);
            let node_id: &str = &self.node_id;
            fence_live(&transaction, node_id, self.started_at, ttl, OPERATION).await?;
            let lock = transaction
                .prepare_cached(
                    "SELECT spent::TEXT FROM limit_ledgers WHERE scope = $1 AND limit_hash = $2 \
                     AND kind = $3 AND period_key = $4 FOR UPDATE",
                )
                .await
                .map_err(database(OPERATION))?;
            let mut order: Vec<usize> = (0..reservations.len()).collect();
            order.sort_by(|a, b| reservations[*a].key.cmp(&reservations[*b].key));
            let mut spent = vec![None; reservations.len()];
            for index in order {
                let key = &reservations[index].key;
                let scope: &str = &key.scope.scope;
                let hash: &str = &key.scope.hash;
                let row = transaction
                    .query_opt(
                        &lock,
                        &[&scope, &hash, &ledger_kind_str(key.kind), &period_key(key)],
                    )
                    .await
                    .map_err(database(OPERATION))?;
                if let Some(row) = row {
                    let text: String = row.try_get(0).map_err(database(OPERATION))?;
                    spent[index] = Some(amount(&text, OPERATION)?);
                }
            }
            let missing: Vec<usize> = (0..reservations.len())
                .filter(|index| spent[*index].is_none())
                .collect();
            if !missing.is_empty() {
                return Ok(ReserveOutcome::Missing(missing));
            }
            let others = transaction
                .prepare_cached(concat!(
                    "SELECT COALESCE(SUM(h.reserved), 0)::TEXT FROM ledger_holds h ",
                    "WHERE h.scope = $1 AND h.limit_hash = $2 AND h.kind = $3 ",
                    "AND h.period_key = $4 AND h.node_id <> $5 AND ",
                    live!("h.node_id", "$6")
                ))
                .await
                .map_err(database(OPERATION))?;
            for (index, reservation) in reservations.iter().enumerate() {
                let key = &reservation.key;
                let scope: &str = &key.scope.scope;
                let hash: &str = &key.scope.hash;
                let row = transaction
                    .query_one(
                        &others,
                        &[
                            &scope,
                            &hash,
                            &ledger_kind_str(key.kind),
                            &period_key(key),
                            &node_id,
                            &ttl,
                        ],
                    )
                    .await
                    .map_err(database(OPERATION))?;
                let text: String = row.try_get(0).map_err(database(OPERATION))?;
                let total = spent[index]
                    .unwrap_or(0)
                    .saturating_add(reservation.pending_spent)
                    .saturating_add(amount(&text, OPERATION)?)
                    .saturating_add(reservation.own_held)
                    .saturating_add(reservation.amount);
                if total > reservation.limit {
                    return Ok(ReserveOutcome::Exceeded(index));
                }
            }
            for reservation in reservations {
                let key = &reservation.key;
                let scope: &str = &key.scope.scope;
                let hash: &str = &key.scope.hash;
                transaction
                    .execute(
                        "DELETE FROM ledger_holds h WHERE scope = $1 AND limit_hash = $2 \
                         AND kind = $3 AND period_key = $4 AND node_id <> $5 AND NOT EXISTS \
                         (SELECT 1 FROM cluster_nodes n WHERE n.node_id = h.node_id \
                         AND n.heartbeat_at > now() - make_interval(secs => $6))",
                        &[
                            &scope,
                            &hash,
                            &ledger_kind_str(key.kind),
                            &period_key(key),
                            &node_id,
                            &ttl,
                        ],
                    )
                    .await
                    .map_err(database(OPERATION))?;
                transaction
                    .execute(
                        "INSERT INTO ledger_holds AS h \
                         (scope, limit_hash, kind, period_key, node_id, reserved) \
                         VALUES ($1, $2, $3, $4, $5, CAST($6::TEXT AS NUMERIC)) \
                         ON CONFLICT (scope, limit_hash, kind, period_key, node_id) \
                         DO UPDATE SET reserved = h.reserved + EXCLUDED.reserved",
                        &[
                            &scope,
                            &hash,
                            &ledger_kind_str(key.kind),
                            &period_key(key),
                            &node_id,
                            &reservation.amount.to_string(),
                        ],
                    )
                    .await
                    .map_err(database(OPERATION))?;
            }
            transaction.commit().await.map_err(database(OPERATION))?;
            Ok(ReserveOutcome::Reserved)
        })
    }

    fn seed_ledgers<'a>(
        &'a self,
        seeds: &'a [(LedgerKey, u128)],
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        Box::pin(async move {
            const OPERATION: &str = "seed_ledgers";
            let client = self.client(OPERATION).await?;
            let statement = client
                .prepare_cached(
                    "INSERT INTO limit_ledgers (scope, limit_hash, kind, period_key, spent) \
                     VALUES ($1, $2, $3, $4, CAST($5::TEXT AS NUMERIC)) ON CONFLICT DO NOTHING",
                )
                .await
                .map_err(database(OPERATION))?;
            for (key, spent) in seeds {
                let scope: &str = &key.scope.scope;
                let hash: &str = &key.scope.hash;
                client
                    .execute(
                        &statement,
                        &[
                            &scope,
                            &hash,
                            &ledger_kind_str(key.kind),
                            &period_key(key),
                            &spent.to_string(),
                        ],
                    )
                    .await
                    .map_err(database(OPERATION))?;
            }
            Ok(())
        })
    }

    fn flush<'a>(
        &'a self,
        batch: &'a FlushBatch,
    ) -> BoxFuture<'a, Result<Vec<(ScopeKey, u32)>, StoreError>> {
        Box::pin(async move {
            const OPERATION: &str = "flush";
            let mut client = self.client(OPERATION).await?;
            let transaction = client.transaction().await.map_err(database(OPERATION))?;
            let node_id: &str = &self.node_id;
            fence_owner(&transaction, node_id, self.started_at, OPERATION).await?;
            let apply_additive = if batch.seq > 0 {
                let seq = i64::try_from(batch.seq).map_err(|_| StoreError::Database {
                    operation: OPERATION,
                    code: None,
                })?;
                transaction
                    .execute(
                        "INSERT INTO limit_flushes (node_id, started_at, last_seq) \
                         VALUES ($1, $2, 0) \
                         ON CONFLICT (node_id) DO UPDATE \
                         SET started_at = EXCLUDED.started_at, last_seq = 0 \
                         WHERE limit_flushes.started_at <> EXCLUDED.started_at",
                        &[&node_id, &self.started_at],
                    )
                    .await
                    .map_err(database(OPERATION))?;
                let row = transaction
                    .query_one(
                        "SELECT last_seq FROM limit_flushes \
                         WHERE node_id = $1 AND started_at = $2 FOR UPDATE",
                        &[&node_id, &self.started_at],
                    )
                    .await
                    .map_err(database(OPERATION))?;
                let last_seq: i64 = row.try_get(0).map_err(database(OPERATION))?;
                if seq > last_seq {
                    transaction
                        .execute(
                            "UPDATE limit_flushes SET last_seq = $3 \
                             WHERE node_id = $1 AND started_at = $2",
                            &[&node_id, &self.started_at, &seq],
                        )
                        .await
                        .map_err(database(OPERATION))?;
                    true
                } else {
                    false
                }
            } else {
                false
            };
            if apply_additive {
                // Ledgers in key order, as reservations lock them. A ledger
                // without a row (pruned) is skipped: its next row is seeded
                // from stored usage, which includes this spend.
                for (key, spent) in &batch.spent {
                    let scope: &str = &key.scope.scope;
                    let hash: &str = &key.scope.hash;
                    transaction
                        .execute(
                            "UPDATE limit_ledgers SET spent = spent + CAST($5::TEXT AS NUMERIC) \
                             WHERE scope = $1 AND limit_hash = $2 AND kind = $3 AND period_key = $4",
                            &[
                                &scope,
                                &hash,
                                &ledger_kind_str(key.kind),
                                &period_key(key),
                                &spent.to_string(),
                            ],
                        )
                        .await
                        .map_err(database(OPERATION))?;
                }
                for (key, over) in &batch.overage {
                    let scope: &str = &key.scope.scope;
                    let hash: &str = &key.scope.hash;
                    transaction
                        .execute(
                            "INSERT INTO limit_windows AS w \
                             (scope, limit_hash, kind, window_start, used, last_grant) \
                             VALUES ($1, $2, $3, $4::BIGINT, $5::BIGINT, 0) \
                             ON CONFLICT (scope, limit_hash, kind, window_start) \
                             DO UPDATE SET used = LEAST(w.used, $6::BIGINT) \
                             + LEAST(EXCLUDED.used, $6::BIGINT)",
                            &[
                                &scope,
                                &hash,
                                &key.kind.as_str(),
                                &key.start,
                                &bigint(*over),
                                &MAX_WINDOW_USED,
                            ],
                        )
                        .await
                        .map_err(database(OPERATION))?;
                }
                for (key, returned) in &batch.returned {
                    let scope: &str = &key.scope;
                    let hash: &str = &key.hash;
                    let returned = i32::try_from(*returned).unwrap_or(i32::MAX);
                    transaction
                        .execute(
                            "UPDATE concurrency_leases SET slots = GREATEST(slots - $4, 0) \
                             WHERE scope = $1 AND limit_hash = $2 AND node_id = $3",
                            &[&scope, &hash, &node_id, &returned],
                        )
                        .await
                        .map_err(database(OPERATION))?;
                }
            }
            transaction
                .execute("DELETE FROM ledger_holds WHERE node_id = $1", &[&node_id])
                .await
                .map_err(database(OPERATION))?;
            for (key, reserved) in &batch.holds {
                let scope: &str = &key.scope.scope;
                let hash: &str = &key.scope.hash;
                transaction
                    .execute(
                        "INSERT INTO ledger_holds \
                         (scope, limit_hash, kind, period_key, node_id, reserved) \
                         VALUES ($1, $2, $3, $4, $5, CAST($6::TEXT AS NUMERIC))",
                        &[
                            &scope,
                            &hash,
                            &ledger_kind_str(key.kind),
                            &period_key(key),
                            &node_id,
                            &reserved.to_string(),
                        ],
                    )
                    .await
                    .map_err(database(OPERATION))?;
            }
            transaction
                .execute(
                    "DELETE FROM concurrency_leases WHERE node_id = $1 AND slots = 0",
                    &[&node_id],
                )
                .await
                .map_err(database(OPERATION))?;
            let rows = transaction
                .query(
                    "SELECT scope, limit_hash, slots FROM concurrency_leases WHERE node_id = $1",
                    &[&node_id],
                )
                .await
                .map_err(database(OPERATION))?;
            transaction.commit().await.map_err(database(OPERATION))?;
            rows.iter()
                .map(|row| {
                    let scope: String = row.try_get(0)?;
                    let hash: String = row.try_get(1)?;
                    let slots: i32 = row.try_get(2)?;
                    Ok((
                        ScopeKey {
                            scope: scope.into(),
                            hash: hash.into(),
                        },
                        u32::try_from(slots).unwrap_or(0),
                    ))
                })
                .collect::<Result<_, tokio_postgres::Error>>()
                .map_err(database(OPERATION))
        })
    }

    fn prune_windows(&self, before: i64) -> BoxFuture<'_, Result<(), StoreError>> {
        Box::pin(async move {
            const OPERATION: &str = "prune_windows";
            let mut client = self.client(OPERATION).await?;
            let transaction = client.transaction().await.map_err(database(OPERATION))?;
            let row = transaction
                .query_one("SELECT pg_try_advisory_xact_lock($1)", &[&PRUNE_LOCK])
                .await
                .map_err(database(OPERATION))?;
            let locked: bool = row.try_get(0).map_err(database(OPERATION))?;
            if locked {
                transaction
                    .execute(
                        "DELETE FROM limit_windows WHERE window_start < $1",
                        &[&before],
                    )
                    .await
                    .map_err(database(OPERATION))?;
            }
            transaction.commit().await.map_err(database(OPERATION))
        })
    }
}

#[cfg(test)]
pub(crate) mod testing {
    //! A throwaway schema in the database named by
    //! `NARADA_TEST_POSTGRES_URL`, with the cluster tables.

    use std::str::FromStr;

    use deadpool_postgres::{Manager, ManagerConfig, Pool, RecyclingMethod, Runtime};
    use tokio_postgres::NoTls;

    /// The `cluster_nodes` table of migration 0001.
    const CLUSTER_NODES: &str = "CREATE TABLE cluster_nodes (\
        node_id TEXT PRIMARY KEY, version TEXT NOT NULL, \
        started_at TIMESTAMPTZ NOT NULL, heartbeat_at TIMESTAMPTZ NOT NULL)";
    const MIGRATION: &str =
        include_str!("../../storage/postgres/migrations/0002_cluster_limits.sql");

    /// The test database URL, or `None` after printing a skip notice.
    pub(crate) fn url(test: &str) -> Option<String> {
        match std::env::var("NARADA_TEST_POSTGRES_URL") {
            Ok(url) if !url.is_empty() => Some(url),
            _ => {
                eprintln!("skipping {test}: NARADA_TEST_POSTGRES_URL is not set");
                None
            }
        }
    }

    /// A fresh schema with the cluster tables, dropped by [`Schema::cleanup`].
    pub(crate) struct Schema {
        url: String,
        name: String,
        pub(crate) pool: Pool,
    }

    async fn connect(url: &str) -> tokio_postgres::Client {
        let (client, connection) = tokio_postgres::connect(url, NoTls).await.unwrap();
        tokio::spawn(connection);
        client
    }

    impl Schema {
        pub(crate) async fn create(url: &str, pool_size: usize) -> Self {
            let name = format!("narada_test_{}", uuid::Uuid::new_v4().simple());
            let admin = connect(url).await;
            admin
                .batch_execute(&format!("CREATE SCHEMA {name}"))
                .await
                .unwrap();
            let mut config = tokio_postgres::Config::from_str(url).unwrap();
            config.options(format!("-c search_path={name}"));
            let manager = Manager::from_config(
                config,
                NoTls,
                ManagerConfig {
                    recycling_method: RecyclingMethod::Fast,
                },
            );
            let pool = Pool::builder(manager)
                .max_size(pool_size)
                .runtime(Runtime::Tokio1)
                .build()
                .unwrap();
            let client = pool.get().await.unwrap();
            client.batch_execute(CLUSTER_NODES).await.unwrap();
            client.batch_execute(MIGRATION).await.unwrap();
            Self {
                url: url.to_owned(),
                name,
                pool,
            }
        }

        /// Registers `node` with a heartbeat `age_seconds` ago by the
        /// database clock and returns its `started_at`.
        pub(crate) async fn heartbeat(
            &self,
            node: &str,
            age_seconds: f64,
        ) -> std::time::SystemTime {
            let client = self.pool.get().await.unwrap();
            client
                .query_one(
                    "INSERT INTO cluster_nodes (node_id, version, started_at, heartbeat_at) \
                     VALUES ($1, 'test', clock_timestamp(), now() - make_interval(secs => $2)) \
                     ON CONFLICT (node_id) DO UPDATE SET heartbeat_at = EXCLUDED.heartbeat_at \
                     RETURNING started_at",
                    &[&node, &age_seconds],
                )
                .await
                .unwrap()
                .get(0)
        }

        /// Replaces `node`'s registration with a fresh `started_at` (as a
        /// replacement process taking over a dead `node_id` does).
        pub(crate) async fn register_replacement(&self, node: &str) -> std::time::SystemTime {
            let client = self.pool.get().await.unwrap();
            client
                .query_one(
                    "INSERT INTO cluster_nodes (node_id, version, started_at, heartbeat_at) \
                     VALUES ($1, 'test', clock_timestamp(), now()) \
                     ON CONFLICT (node_id) DO UPDATE SET \
                     started_at = GREATEST(clock_timestamp(), cluster_nodes.started_at + interval '1 millisecond'), \
                     heartbeat_at = now() \
                     RETURNING started_at",
                    &[&node],
                )
                .await
                .unwrap()
                .get(0)
        }

        pub(crate) async fn query_i64(&self, sql: &str) -> i64 {
            let client = self.pool.get().await.unwrap();
            client.query_one(sql, &[]).await.unwrap().get(0)
        }

        pub(crate) async fn query_text(&self, sql: &str) -> String {
            let client = self.pool.get().await.unwrap();
            client.query_one(sql, &[]).await.unwrap().get(0)
        }

        pub(crate) async fn cleanup(&self) {
            self.pool.close();
            let admin = connect(&self.url).await;
            admin
                .batch_execute(&format!("DROP SCHEMA {} CASCADE", self.name))
                .await
                .unwrap();
        }
    }
}
