//! Exact usage aggregates: the usage summary and budget and quota spend.
//! Both backends return the same values: sums never use floating point and
//! never overflow (each backend documents how).

use crate::metering::pricing::Picodollars;

/// The most rows a usage summary returns.
pub(crate) const MAX_SUMMARY_ROWS: usize = 10_000;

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
