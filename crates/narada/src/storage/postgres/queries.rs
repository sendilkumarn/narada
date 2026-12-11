//! PostgreSQL audit pages, usage aggregates, usage inserts, and retention.
//!
//! Sums are exact: `sum(bigint)` is a `NUMERIC`, read as text and parsed
//! into `u128`, so no floating point is involved and nothing overflows.
//! Text is grouped and ordered in byte order (`COLLATE "C"`) with `NULL`
//! first, as SQLite orders it, so both backends return the same rows.

use std::fmt::Write as _;

use tokio_postgres::{IsolationLevel, Row, types::ToSql};

use super::{Postgres, advisory_key};
use crate::{
    limits::Scope,
    storage::{
        StorageError,
        audit::AuditEvent,
        query::{GroupBy, MAX_SUMMARY_ROWS, Spend, UsageGroup, UsageQuery, UsageRow, UsageSummary},
        usage::UsageRecord,
    },
};

/// The advisory lock class of retention (the second key is the schema).
const RETENTION_LOCK: i32 = 0x4e41_0002;

/// The counters summed, in column order.
const COUNTERS: [&str; 5] = [
    "input_tokens",
    "output_tokens",
    "cache_read_tokens",
    "cache_write_tokens",
    "cost_picodollars",
];

/// The expressions grouped on; also the ordering (with `COLLATE "C"`).
fn expressions(group_by: GroupBy) -> &'static [&'static str] {
    match group_by {
        GroupBy::Organization => &["organization_id"],
        GroupBy::Team => &["organization_id", "team_id"],
        GroupBy::Key => &["key_id"],
        GroupBy::Provider => &["provider"],
        GroupBy::Model => &["model"],
        // Integer division truncates toward zero, as in SQLite's query.
        GroupBy::Day => {
            &["to_char(to_timestamp(\"timestamp\" / 1000) AT TIME ZONE 'UTC', 'YYYY-MM-DD')"]
        }
    }
}

/// The exact sums of every counter, as text.
fn sums() -> String {
    COUNTERS
        .iter()
        .map(|column| format!("coalesce(sum({column}), 0)::text"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// A non-negative exact sum read as text.
fn sum(row: &Row, index: usize) -> Result<u128, StorageError> {
    let text: &str = row.try_get(index)?;
    text.parse().map_err(|_| StorageError::InvalidData)
}

fn count(row: &Row, index: usize) -> Result<u64, StorageError> {
    let value: i64 = row.try_get(index)?;
    u64::try_from(value).map_err(|_| StorageError::InvalidData)
}

fn counter_sums(row: &Row, first: usize) -> Result<[u128; COUNTERS.len()], StorageError> {
    let mut sums = [0; COUNTERS.len()];
    for (index, value) in sums.iter_mut().enumerate() {
        *value = sum(row, first + index)?;
    }
    Ok(sums)
}

fn summary_row(row: &Row, group_by: GroupBy, groups: usize) -> Result<UsageRow, StorageError> {
    let group = match group_by {
        GroupBy::Organization => UsageGroup::Organization(row.try_get(0)?),
        GroupBy::Team => UsageGroup::Team {
            organization: row.try_get(0)?,
            team: row.try_get(1)?,
        },
        GroupBy::Key => UsageGroup::Key(row.try_get(0)?),
        GroupBy::Provider => UsageGroup::Provider(row.try_get(0)?),
        GroupBy::Model => UsageGroup::Model(row.try_get(0)?),
        GroupBy::Day => UsageGroup::Day(row.try_get(0)?),
    };
    let [input, output, cache_read, cache_write, cost] = counter_sums(row, groups + 3)?;
    Ok(UsageRow {
        group,
        requests: count(row, groups)?,
        attempts: count(row, groups + 1)?,
        unpriced_attempts: count(row, groups + 2)?,
        input_tokens: input,
        output_tokens: output,
        cache_read_tokens: cache_read,
        cache_write_tokens: cache_write,
        cost,
    })
}

impl Postgres {
    /// See [`crate::storage::Storage::audit_page`].
    pub(crate) async fn audit_page(
        &self,
        limit: u32,
        before: Option<i64>,
    ) -> Result<Vec<AuditEvent>, StorageError> {
        let rows = self
            .client()
            .await?
            .query(
                "SELECT id, \"timestamp\", actor, action, target_type, target_id, fields::text \
                 FROM audit_events WHERE id < $1 ORDER BY id DESC LIMIT $2",
                &[&before.unwrap_or(i64::MAX), &i64::from(limit)],
            )
            .await?;
        rows.iter()
            .map(|row| {
                let fields: &str = row.try_get(6)?;
                Ok(AuditEvent {
                    id: row.try_get(0)?,
                    timestamp_ms: row.try_get(1)?,
                    actor: row.try_get(2)?,
                    action: row.try_get(3)?,
                    target_type: row.try_get(4)?,
                    target_id: row.try_get(5)?,
                    fields: serde_json::from_str(fields).map_err(|_| StorageError::InvalidData)?,
                })
            })
            .collect()
    }

    /// See [`crate::storage::Storage::usage_summary`].
    pub(crate) async fn usage_summary(
        &self,
        query: &UsageQuery,
    ) -> Result<UsageSummary, StorageError> {
        let groups = expressions(query.group_by);
        let group_list = groups.join(", ");
        let order = groups
            .iter()
            .map(|expression| format!("{expression} COLLATE \"C\" NULLS FIRST"))
            .collect::<Vec<_>>()
            .join(", ");
        let mut sql = format!(
            "SELECT {group_list}, count(DISTINCT request_id), count(*), \
             count(*) - count(cost_picodollars), {} FROM usage_events \
             WHERE \"timestamp\" >= $1 AND \"timestamp\" < $2",
            sums(),
        );
        let mut values: Vec<&(dyn ToSql + Sync)> = vec![&query.from_ms, &query.to_ms];
        for (column, value) in [
            ("organization_id", &query.organization),
            ("team_id", &query.team),
            ("key_id", &query.key_id),
        ] {
            if let Some(value) = value {
                values.push(value);
                // Writing to a `String` cannot fail.
                write!(sql, " AND {column} = ${}", values.len()).ok();
            }
        }
        write!(
            sql,
            " GROUP BY {group_list} ORDER BY {order} LIMIT {}",
            MAX_SUMMARY_ROWS + 1
        )
        .ok();
        let rows = self.client().await?.query(&sql, &values).await?;
        let mut rows = rows
            .iter()
            .map(|row| summary_row(row, query.group_by, groups.len()))
            .collect::<Result<Vec<_>, _>>()?;
        let truncated = rows.len() > MAX_SUMMARY_ROWS;
        rows.truncate(MAX_SUMMARY_ROWS);
        Ok(UsageSummary { rows, truncated })
    }

    /// See [`crate::storage::Storage::spend`].
    pub(crate) async fn spend(
        &self,
        scopes: &[(Scope, Option<i64>)],
    ) -> Result<Vec<Spend>, StorageError> {
        let mut client = self.client().await?;
        let transaction = client
            .build_transaction()
            .isolation_level(IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .await?;
        let mut spends = Vec::with_capacity(scopes.len());
        for (scope, since) in scopes {
            let since = since.unwrap_or(i64::MIN);
            let row = match scope {
                Scope::Key(id) => {
                    let sql = format!(
                        "SELECT {} FROM usage_events WHERE key_id = $1 AND \"timestamp\" >= $2",
                        sums()
                    );
                    transaction.query_one(&sql, &[&&**id, &since]).await?
                }
                Scope::Organization(id) => {
                    let sql = format!(
                        "SELECT {} FROM usage_events \
                         WHERE organization_id = $1 AND \"timestamp\" >= $2",
                        sums()
                    );
                    transaction.query_one(&sql, &[&&**id, &since]).await?
                }
                Scope::Team { organization, team } => {
                    let sql = format!(
                        "SELECT {} FROM usage_events WHERE organization_id = $1 \
                         AND team_id = $3 AND \"timestamp\" >= $2",
                        sums()
                    );
                    transaction
                        .query_one(&sql, &[&&**organization, &since, &&**team])
                        .await?
                }
            };
            let [input, output, cache_read, cache_write, cost] = counter_sums(&row, 0)?;
            spends.push(Spend {
                cost,
                tokens: input + output + cache_read + cache_write,
            });
        }
        transaction.commit().await?;
        Ok(spends)
    }

    /// Inserts `records` in one statement, ignoring stored attempt ids, and
    /// returns how many were inserted.
    pub(crate) async fn insert_usage(
        &self,
        records: &[UsageRecord],
    ) -> Result<usize, StorageError> {
        if records.is_empty() {
            return Ok(0);
        }
        let client = self.client().await?;
        insert_records(&**client, records).await
    }

    /// Deletes usage events older than `before_ms` in batches, holding this
    /// schema's retention lock so that one node prunes at a time. Returns 0
    /// without deleting when another node holds the lock.
    pub(crate) async fn prune_usage(
        &self,
        before_ms: i64,
        batch_size: usize,
    ) -> Result<usize, StorageError> {
        let limit = i64::try_from(batch_size).map_err(|_| StorageError::Invalid)?;
        // Discard the connection on drop unless the session lock is confirmed
        // released (or never acquired), so cancellation never returns a locked
        // session to the pool.
        let guard = RetentionLockGuard::new(self.client().await?);
        let client = guard.client()?;
        let locked: bool = client
            .query_one(
                &format!("SELECT pg_try_advisory_lock($1, {})", advisory_key()),
                &[&RETENTION_LOCK],
            )
            .await?
            .get(0);
        if !locked {
            guard.release();
            return Ok(0);
        }
        let result = async {
            let mut total = 0;
            loop {
                let deleted = client
                    .execute(
                        "DELETE FROM usage_events WHERE id IN \
                         (SELECT id FROM usage_events WHERE \"timestamp\" < $1 LIMIT $2)",
                        &[&before_ms, &limit],
                    )
                    .await?;
                let deleted = usize::try_from(deleted).map_err(|_| StorageError::InvalidData)?;
                total += deleted;
                if deleted < batch_size {
                    return Ok(total);
                }
            }
        }
        .await;
        let unlocked = client
            .query_one(
                &format!("SELECT pg_advisory_unlock($1, {})", advisory_key()),
                &[&RETENTION_LOCK],
            )
            .await
            .ok()
            .is_some_and(|row| row.get::<_, bool>(0));
        if unlocked {
            guard.release();
        }
        result
    }
}

/// Discards a pooled connection on drop unless [`Self::release`] confirms it no
/// longer holds the session-level retention advisory lock.
struct RetentionLockGuard {
    client: Option<deadpool_postgres::Object>,
}

impl RetentionLockGuard {
    fn new(client: deadpool_postgres::Object) -> Self {
        Self {
            client: Some(client),
        }
    }

    fn client(&self) -> Result<&deadpool_postgres::Object, StorageError> {
        self.client.as_ref().ok_or(StorageError::Unavailable(None))
    }

    fn release(mut self) {
        drop(self.client.take());
    }
}

impl Drop for RetentionLockGuard {
    fn drop(&mut self) {
        if let Some(client) = self.client.take() {
            drop(deadpool_postgres::Object::take(client));
        }
    }
}

/// Inserts usage records with `unnest`, one round trip for the batch.
pub(crate) async fn insert_records(
    client: &impl tokio_postgres::GenericClient,
    records: &[UsageRecord],
) -> Result<usize, StorageError> {
    let column = |get: fn(&UsageRecord) -> String| records.iter().map(get).collect::<Vec<_>>();
    let optional =
        |get: fn(&UsageRecord) -> Option<String>| records.iter().map(get).collect::<Vec<_>>();
    let number = |get: fn(&UsageRecord) -> i64| records.iter().map(get).collect::<Vec<_>>();
    let optional_number =
        |get: fn(&UsageRecord) -> Option<i64>| records.iter().map(get).collect::<Vec<_>>();
    let attempt_ids = column(|record| record.attempt_id.clone());
    let request_ids = column(|record| record.request_id.clone());
    let attempts = number(|record| record.attempt);
    let timestamps = number(|record| record.timestamp);
    let key_ids = column(|record| record.key_id.clone());
    let organizations = optional(|record| record.organization_id.clone());
    let teams = optional(|record| record.team_id.clone());
    let routes = column(|record| record.route.clone());
    let providers = column(|record| record.provider.clone());
    let modes = column(|record| record.mode.clone());
    let aliases = optional(|record| record.alias.clone());
    let deployment_models = optional(|record| record.deployment_model.clone());
    let models = optional(|record| record.model.clone());
    let statuses = number(|record| record.status);
    let streams: Vec<bool> = records.iter().map(|record| record.stream).collect();
    let outcomes = column(|record| record.outcome.clone());
    let input = optional_number(|record| record.input_tokens);
    let output = optional_number(|record| record.output_tokens);
    let cache_read = optional_number(|record| record.cache_read_tokens);
    let cache_write = optional_number(|record| record.cache_write_tokens);
    let costs = optional_number(|record| record.cost_picodollars);
    let pricing_versions = optional_number(|record| record.pricing_version);
    let rules: Vec<Option<i32>> = records.iter().map(|record| record.rule).collect();
    let inserted = client
        .execute(
            "INSERT INTO usage_events (attempt_id, request_id, attempt, \"timestamp\", key_id, \
             organization_id, team_id, route, provider, mode, alias, deployment_model, model, \
             status, stream, outcome, input_tokens, output_tokens, cache_read_tokens, \
             cache_write_tokens, cost_picodollars, pricing_version, rule) \
             SELECT * FROM unnest($1::text[], $2::text[], $3::int8[], $4::int8[], $5::text[], \
             $6::text[], $7::text[], $8::text[], $9::text[], $10::text[], $11::text[], \
             $12::text[], $13::text[], $14::int8[], $15::bool[], $16::text[], $17::int8[], \
             $18::int8[], $19::int8[], $20::int8[], $21::int8[], $22::int8[], $23::int4[]) \
             ON CONFLICT (attempt_id) DO NOTHING",
            &[
                &attempt_ids,
                &request_ids,
                &attempts,
                &timestamps,
                &key_ids,
                &organizations,
                &teams,
                &routes,
                &providers,
                &modes,
                &aliases,
                &deployment_models,
                &models,
                &statuses,
                &streams,
                &outcomes,
                &input,
                &output,
                &cache_read,
                &cache_write,
                &costs,
                &pricing_versions,
                &rules,
            ],
        )
        .await?;
    usize::try_from(inserted).map_err(|_| StorageError::InvalidData)
}
