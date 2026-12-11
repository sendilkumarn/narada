//! Exact usage aggregates: the usage summary and budget and quota spend.
//!
//! Sums never use floating point and never overflow. SQLite sums integers in
//! 64 bits and fails on overflow, so each counter is summed as three
//! non-negative chunks (bits 48–62, 24–47, and 0–23) that are recombined in
//! `u128`. A chunk is below 2²⁴, so a sum of chunks overflows only beyond
//! 2³⁹ events in one group (and SQLite then fails rather than wrap).

use std::fmt::Write as _;

use rusqlite::{Row, ToSql, params_from_iter};

use super::Sqlite;
use crate::{
    limits::Scope,
    storage::{
        StorageError,
        query::{GroupBy, MAX_SUMMARY_ROWS, Spend, UsageGroup, UsageQuery, UsageRow, UsageSummary},
    },
};

/// The counters summed, in column order.
const COUNTERS: [&str; 5] = [
    "input_tokens",
    "output_tokens",
    "cache_read_tokens",
    "cache_write_tokens",
    "cost_picodollars",
];

/// The SQL expressions grouped on; also the ordering.
fn expressions(group_by: GroupBy) -> &'static [&'static str] {
    match group_by {
        GroupBy::Organization => &["organization_id"],
        GroupBy::Team => &["organization_id", "team_id"],
        GroupBy::Key => &["key_id"],
        GroupBy::Provider => &["provider"],
        GroupBy::Model => &["model"],
        GroupBy::Day => &["date(timestamp / 1000, 'unixepoch')"],
    }
}

impl Sqlite {
    /// Aggregates usage per group. Blocking.
    ///
    /// # Errors
    /// [`StorageError::Invalid`] unless `from_ms < to_ms`,
    /// [`StorageError::InvalidData`] for a negative stored counter, or a
    /// database error.
    pub(crate) fn usage_summary(&self, query: &UsageQuery) -> Result<UsageSummary, StorageError> {
        if query.from_ms >= query.to_ms {
            return Err(StorageError::Invalid);
        }
        let groups = expressions(query.group_by);
        let group_list = groups.join(", ");
        let mut sql = format!(
            "SELECT {group_list}, count(DISTINCT request_id), count(*), \
             count(*) - count(cost_picodollars), {} FROM usage_events \
             WHERE timestamp >= ?1 AND timestamp < ?2",
            chunk_sums(),
        );
        let mut values: Vec<&dyn ToSql> = vec![&query.from_ms, &query.to_ms];
        for (column, value) in [
            ("organization_id", &query.organization),
            ("team_id", &query.team),
            ("key_id", &query.key_id),
        ] {
            if let Some(value) = value {
                values.push(value);
                // Writing to a `String` cannot fail.
                write!(sql, " AND {column} = ?{}", values.len()).ok();
            }
        }
        write!(
            sql,
            " GROUP BY {group_list} ORDER BY {group_list} LIMIT {}",
            MAX_SUMMARY_ROWS + 1
        )
        .ok();

        let connection = self.connection();
        let mut statement = connection.prepare_cached(&sql)?;
        let mut rows = statement
            .query_map(params_from_iter(values), |row| {
                summary_row(row, query.group_by, groups.len())
            })?
            .collect::<Result<Vec<_>, _>>()?;
        let truncated = rows.len() > MAX_SUMMARY_ROWS;
        rows.truncate(MAX_SUMMARY_ROWS);
        Ok(UsageSummary { rows, truncated })
    }

    /// The stored spend of each scope, in order, over events at or after its
    /// `since` (all events when `None`), read in one transaction. Blocking.
    ///
    /// # Errors
    /// [`StorageError::InvalidData`] for a negative stored counter, or a
    /// database error.
    pub(crate) fn spend(
        &self,
        scopes: &[(Scope, Option<i64>)],
    ) -> Result<Vec<Spend>, StorageError> {
        let mut connection = self.connection();
        let transaction = connection.transaction()?;
        let mut spends = Vec::with_capacity(scopes.len());
        for (scope, since) in scopes {
            let since = since.unwrap_or(i64::MIN);
            let condition = match scope {
                Scope::Key(_) => "key_id = ?1",
                Scope::Team { .. } => "organization_id = ?1 AND team_id = ?3",
                Scope::Organization(_) => "organization_id = ?1",
            };
            let sql = format!(
                "SELECT {} FROM usage_events WHERE {condition} AND timestamp >= ?2",
                chunk_sums()
            );
            let mut statement = transaction.prepare_cached(&sql)?;
            let sums = match scope {
                Scope::Key(id) | Scope::Organization(id) => {
                    statement.query_row((&**id, since), |row| counter_sums(row, 0))
                }
                Scope::Team { organization, team } => statement
                    .query_row((&**organization, since, &**team), |row| {
                        counter_sums(row, 0)
                    }),
            }?;
            let [input, output, cache_read, cache_write, cost] = sums;
            spends.push(Spend {
                cost,
                tokens: input + output + cache_read + cache_write,
            });
        }
        drop(transaction);
        Ok(spends)
    }
}

/// The chunked sums of every counter, three columns each.
fn chunk_sums() -> String {
    COUNTERS
        .iter()
        .map(|column| {
            format!(
                "coalesce(sum({column} >> 48), 0), \
                 coalesce(sum(({column} >> 24) & 16777215), 0), \
                 coalesce(sum({column} & 16777215), 0)"
            )
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// Reads the [`chunk_sums`] columns starting at `first`.
fn counter_sums(row: &Row<'_>, first: usize) -> rusqlite::Result<[u128; COUNTERS.len()]> {
    let mut sums = [0; COUNTERS.len()];
    for (index, sum) in sums.iter_mut().enumerate() {
        let column = first + index * 3;
        let high = unsigned(row, column)?;
        let middle = unsigned(row, column + 1)?;
        let low = unsigned(row, column + 2)?;
        *sum = (u128::from(high) << 48) + (u128::from(middle) << 24) + u128::from(low);
    }
    Ok(sums)
}

/// A non-negative integer column; negative values are invalid data.
fn unsigned(row: &Row<'_>, index: usize) -> rusqlite::Result<u64> {
    let value: i64 = row.get(index)?;
    u64::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(index, value))
}

fn summary_row(row: &Row<'_>, group_by: GroupBy, groups: usize) -> rusqlite::Result<UsageRow> {
    let group = match group_by {
        GroupBy::Organization => UsageGroup::Organization(row.get(0)?),
        GroupBy::Team => UsageGroup::Team {
            organization: row.get(0)?,
            team: row.get(1)?,
        },
        GroupBy::Key => UsageGroup::Key(row.get(0)?),
        GroupBy::Provider => UsageGroup::Provider(row.get(0)?),
        GroupBy::Model => UsageGroup::Model(row.get(0)?),
        GroupBy::Day => UsageGroup::Day(row.get(0)?),
    };
    let [input, output, cache_read, cache_write, cost] = counter_sums(row, groups + 3)?;
    Ok(UsageRow {
        group,
        requests: unsigned(row, groups)?,
        attempts: unsigned(row, groups + 1)?,
        unpriced_attempts: unsigned(row, groups + 2)?,
        input_tokens: input,
        output_tokens: output,
        cache_read_tokens: cache_read,
        cache_write_tokens: cache_write,
        cost,
    })
}
