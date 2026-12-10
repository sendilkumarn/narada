//! Exact usage aggregates: the usage summary and budget and quota spend.
//!
//! Sums never use floating point and never overflow. SQLite sums integers in
//! 64 bits and fails on overflow, so each counter is summed as three
//! non-negative chunks (bits 48–62, 24–47, and 0–23) that are recombined in
//! `u128`. A chunk is below 2²⁴, so a sum of chunks overflows only beyond
//! 2³⁹ events in one group (and SQLite then fails rather than wrap).

use std::fmt::Write as _;

use rusqlite::{Row, ToSql, params_from_iter};

use super::{Storage, StorageError};
use crate::{limits::Scope, metering::pricing::Picodollars};

/// The most rows a usage summary returns.
pub(crate) const MAX_SUMMARY_ROWS: usize = 10_000;

/// The counters summed, in column order.
const COUNTERS: [&str; 5] = [
    "input_tokens",
    "output_tokens",
    "cache_read_tokens",
    "cache_write_tokens",
    "cost_picodollars",
];

/// How a usage summary groups events.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GroupBy {
    Organization,
    /// By organization and team.
    Team,
    Key,
    Provider,
    Model,
    /// By UTC date.
    Day,
}

impl GroupBy {
    /// The SQL expressions grouped on; also the ordering.
    fn expressions(self) -> &'static [&'static str] {
        match self {
            Self::Organization => &["organization_id"],
            Self::Team => &["organization_id", "team_id"],
            Self::Key => &["key_id"],
            Self::Provider => &["provider"],
            Self::Model => &["model"],
            Self::Day => &["date(timestamp / 1000, 'unixepoch')"],
        }
    }
}

/// A usage summary request. Times are milliseconds since the epoch; events
/// with `from_ms <= timestamp < to_ms` count. Filters compare for equality;
/// `team` alone matches that team id in any organization.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct UsageQuery {
    pub(crate) from_ms: i64,
    pub(crate) to_ms: i64,
    pub(crate) group_by: GroupBy,
    pub(crate) organization: Option<String>,
    pub(crate) team: Option<String>,
    pub(crate) key_id: Option<String>,
}

/// One group's values. `None` is the group of events without that value,
/// such as static-key events, which have no organization.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum UsageGroup {
    Organization(Option<String>),
    Team {
        organization: Option<String>,
        team: Option<String>,
    },
    Key(String),
    Provider(String),
    Model(Option<String>),
    /// `YYYY-MM-DD`, UTC.
    Day(String),
}

/// The aggregate of one group.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct UsageRow {
    pub(crate) group: UsageGroup,
    /// Distinct request ids.
    pub(crate) requests: u64,
    pub(crate) attempts: u64,
    pub(crate) input_tokens: u128,
    pub(crate) output_tokens: u128,
    pub(crate) cache_read_tokens: u128,
    pub(crate) cache_write_tokens: u128,
    /// The sum of known costs.
    pub(crate) cost: Picodollars,
    /// Attempts whose cost is unknown (unpriced, or too large to store).
    pub(crate) unpriced_attempts: u64,
}

/// A usage summary, ordered by group (`None` first).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct UsageSummary {
    /// At most [`MAX_SUMMARY_ROWS`] rows.
    pub(crate) rows: Vec<UsageRow>,
    /// Whether more groups existed than were returned.
    pub(crate) truncated: bool,
}

/// Stored spend of one scope.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Spend {
    /// The sum of known costs.
    pub(crate) cost: Picodollars,
    /// The sum of all four token counters.
    pub(crate) tokens: u128,
}

impl Storage {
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
        let groups = query.group_by.expressions();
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::{
        metering::{Usage, event::UsageEvent},
        storage::{testing::TempDir, usage::tests::event},
    };

    const DAY_MS: u64 = 86_400_000;

    fn query(group_by: GroupBy) -> UsageQuery {
        UsageQuery {
            from_ms: 0,
            to_ms: i64::MAX,
            group_by,
            organization: None,
            team: None,
            key_id: None,
        }
    }

    fn with(
        mut event: UsageEvent,
        organization: Option<&str>,
        team: Option<&str>,
        key: &str,
    ) -> UsageEvent {
        event.organization = organization.map(Arc::from);
        event.team = team.map(Arc::from);
        event.key_id = Arc::from(key);
        event
    }

    /// Events across organizations, teams, keys, providers, models, and days.
    fn fixture(storage: &Storage) {
        let mut static_key = with(event(1, 1, 0), None, None, "static");
        static_key.provider = "anthropic";
        static_key.model = None;
        static_key.cost = None;
        let mut retried = with(event(2, 2, DAY_MS + 5), Some("acme"), Some("search"), "k1");
        retried.usage = None;
        let events = [
            static_key,
            with(event(2, 1, DAY_MS), Some("acme"), Some("search"), "k1"),
            retried,
            with(event(3, 1, DAY_MS + 9), Some("acme"), Some("ads"), "k2"),
            with(event(4, 1, 2 * DAY_MS), Some("beta"), Some("search"), "k3"),
        ];
        storage.insert_usage(&events).unwrap();
    }

    fn row(group: UsageGroup, requests: u64, attempts: u64, priced: u128) -> UsageRow {
        // Each priced event in the fixture costs 10 with tokens 1/2/3/4,
        // except the retried attempt, whose usage is unknown.
        UsageRow {
            group,
            requests,
            attempts,
            input_tokens: 0,
            output_tokens: 0,
            cache_read_tokens: 0,
            cache_write_tokens: 0,
            cost: priced * 10,
            unpriced_attempts: attempts - u64::try_from(priced).unwrap(),
        }
    }

    fn tokens(mut row: UsageRow, events: u128) -> UsageRow {
        row.input_tokens = events;
        row.output_tokens = 2 * events;
        row.cache_read_tokens = 3 * events;
        row.cache_write_tokens = 4 * events;
        row
    }

    fn groups(storage: &Storage, query: &UsageQuery) -> Vec<UsageGroup> {
        let summary = storage.usage_summary(query).unwrap();
        assert!(!summary.truncated);
        summary.rows.into_iter().map(|row| row.group).collect()
    }

    #[test]
    fn summaries_group_by_organization_with_a_none_group() {
        let dir = TempDir::new();
        let storage = dir.open();
        fixture(&storage);
        let summary = storage
            .usage_summary(&query(GroupBy::Organization))
            .unwrap();
        assert_eq!(
            summary.rows,
            [
                tokens(row(UsageGroup::Organization(None), 1, 1, 0), 1),
                tokens(
                    row(UsageGroup::Organization(Some("acme".to_owned())), 2, 3, 3),
                    2
                ),
                tokens(
                    row(UsageGroup::Organization(Some("beta".to_owned())), 1, 1, 1),
                    1
                ),
            ]
        );
    }

    #[test]
    fn summaries_group_by_every_option() {
        let dir = TempDir::new();
        let storage = dir.open();
        fixture(&storage);
        let some = |value: &str| Some(value.to_owned());
        let team = |organization: Option<&str>, team: Option<&str>| UsageGroup::Team {
            organization: organization.map(str::to_owned),
            team: team.map(str::to_owned),
        };
        assert_eq!(
            groups(&storage, &query(GroupBy::Team)),
            [
                team(None, None),
                team(Some("acme"), Some("ads")),
                team(Some("acme"), Some("search")),
                team(Some("beta"), Some("search")),
            ]
        );
        assert_eq!(
            groups(&storage, &query(GroupBy::Key)),
            ["k1", "k2", "k3", "static"].map(|key| UsageGroup::Key(key.to_owned()))
        );
        assert_eq!(
            groups(&storage, &query(GroupBy::Provider)),
            [
                UsageGroup::Provider("anthropic".to_owned()),
                UsageGroup::Provider("openai".to_owned()),
            ]
        );
        assert_eq!(
            groups(&storage, &query(GroupBy::Model)),
            [
                UsageGroup::Model(None),
                UsageGroup::Model(some("model-sentinel")),
            ]
        );
        let summary = storage.usage_summary(&query(GroupBy::Day)).unwrap();
        assert_eq!(
            summary.rows,
            [
                tokens(row(UsageGroup::Day("1970-01-01".to_owned()), 1, 1, 0), 1),
                tokens(row(UsageGroup::Day("1970-01-02".to_owned()), 2, 3, 3), 2),
                tokens(row(UsageGroup::Day("1970-01-03".to_owned()), 1, 1, 1), 1),
            ]
        );
    }

    #[test]
    fn summaries_filter_and_bound_time() {
        let dir = TempDir::new();
        let storage = dir.open();
        fixture(&storage);
        let filtered =
            |organization: Option<&str>, team: Option<&str>, key: Option<&str>| UsageQuery {
                organization: organization.map(str::to_owned),
                team: team.map(str::to_owned),
                key_id: key.map(str::to_owned),
                ..query(GroupBy::Key)
            };
        let keys = |query: &UsageQuery| -> Vec<UsageGroup> { groups(&storage, query) };
        let key = |id: &str| UsageGroup::Key(id.to_owned());
        assert_eq!(
            keys(&filtered(Some("acme"), None, None)),
            [key("k1"), key("k2")]
        );
        assert_eq!(
            keys(&filtered(Some("acme"), Some("search"), None)),
            [key("k1")]
        );
        assert_eq!(
            keys(&filtered(None, Some("search"), None)),
            [key("k1"), key("k3")]
        );
        assert_eq!(keys(&filtered(None, None, Some("k3"))), [key("k3")]);
        assert_eq!(keys(&filtered(Some("beta"), None, Some("k1"))), []);

        // `from` is inclusive and `to` exclusive.
        let window = UsageQuery {
            from_ms: i64::try_from(DAY_MS).unwrap(),
            to_ms: i64::try_from(DAY_MS + 9).unwrap(),
            ..query(GroupBy::Key)
        };
        let summary = storage.usage_summary(&window).unwrap();
        assert_eq!(summary.rows.len(), 1);
        assert_eq!(summary.rows[0].attempts, 2);
        assert_eq!(summary.rows[0].requests, 1);

        for (from_ms, to_ms) in [(5, 5), (6, 5)] {
            let invalid = UsageQuery {
                from_ms,
                to_ms,
                ..query(GroupBy::Key)
            };
            assert!(matches!(
                storage.usage_summary(&invalid),
                Err(StorageError::Invalid)
            ));
        }
    }

    #[test]
    fn summaries_truncate_beyond_the_row_limit() {
        let dir = TempDir::new();
        let storage = dir.open();
        let events: Vec<_> = (0..=u128::try_from(MAX_SUMMARY_ROWS).unwrap())
            .map(|request| with(event(request, 1, 0), None, None, &format!("k{request:05}")))
            .collect();
        storage.insert_usage(&events).unwrap();
        let summary = storage.usage_summary(&query(GroupBy::Key)).unwrap();
        assert!(summary.truncated);
        assert_eq!(summary.rows.len(), MAX_SUMMARY_ROWS);
        assert_eq!(summary.rows[0].group, UsageGroup::Key("k00000".to_owned()));

        storage
            .connection()
            .execute("DELETE FROM usage_events WHERE key_id = 'k00000'", [])
            .unwrap();
        let summary = storage.usage_summary(&query(GroupBy::Key)).unwrap();
        assert!(!summary.truncated);
        assert_eq!(summary.rows.len(), MAX_SUMMARY_ROWS);
    }

    #[test]
    fn sums_beyond_i64_are_exact() {
        let dir = TempDir::new();
        let storage = dir.open();
        let max = u64::try_from(i64::MAX).unwrap();
        let events: Vec<_> = (1..=5)
            .map(|request| {
                let mut event = event(request, 1, 0);
                event.cost = Some(Picodollars::from(max));
                event.usage = Some(Usage {
                    input_tokens: max,
                    output_tokens: max - 1,
                    cache_read_tokens: 0,
                    cache_write_tokens: 1,
                });
                event
            })
            .collect();
        storage.insert_usage(&events).unwrap();

        let summary = storage
            .usage_summary(&query(GroupBy::Organization))
            .unwrap();
        let expected = 5 * u128::from(max);
        assert_eq!(summary.rows[0].cost, expected);
        assert_eq!(summary.rows[0].input_tokens, expected);
        assert_eq!(summary.rows[0].output_tokens, expected - 5);
        assert_eq!(summary.rows[0].cache_write_tokens, 5);
        assert_eq!(summary.rows[0].unpriced_attempts, 0);

        let spend = storage
            .spend(&[(Scope::Key(Arc::from("k1")), None)])
            .unwrap();
        assert_eq!(
            spend,
            [Spend {
                cost: expected,
                tokens: 2 * expected,
            }]
        );
    }

    #[test]
    fn spend_is_per_scope_and_since() {
        let dir = TempDir::new();
        let storage = dir.open();
        fixture(&storage);
        let day = i64::try_from(DAY_MS).unwrap();
        let organization = |id: &str| Scope::Organization(Arc::from(id));
        let team = |organization: &str, team: &str| Scope::Team {
            organization: Arc::from(organization),
            team: Arc::from(team),
        };
        let key = |id: &str| Scope::Key(Arc::from(id));
        let spend = |cost: u128, events: u128| Spend {
            cost,
            tokens: events * 10,
        };
        let scopes = [
            (organization("acme"), None),
            (team("acme", "search"), None),
            (team("beta", "search"), None),
            (key("k1"), None),
            (key("static"), None),
            (organization("acme"), Some(day + 6)),
            (key("k1"), Some(day + 1)),
            (organization("missing"), None),
            (organization("beta"), Some(3 * day)),
        ];
        assert_eq!(
            storage.spend(&scopes).unwrap(),
            [
                spend(30, 2),
                spend(20, 1),
                spend(10, 1),
                spend(20, 1),
                spend(0, 1),
                spend(10, 1),
                spend(10, 0),
                spend(0, 0),
                spend(0, 0),
            ]
        );
        assert_eq!(storage.spend(&[]).unwrap(), []);
    }
}
