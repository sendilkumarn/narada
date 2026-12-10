//! Rate limits, concurrency limits, budgets, and token quotas.
//!
//! See `docs/prompts/008-policies-and-budgets.md` and ADR-010.

pub(crate) mod admission;
pub(crate) mod bucket;
pub(crate) mod ledger;
pub(crate) mod period;

use std::sync::Arc;

use crate::metering::pricing::Picodollars;

/// A budget or quota period, in UTC.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Period {
    Daily,
    Monthly,
    Total,
}

/// The limits configured at one level. `None` does not limit.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Limits {
    pub(crate) requests_per_minute: Option<u32>,
    pub(crate) tokens_per_minute: Option<u64>,
    pub(crate) max_concurrent_requests: Option<u32>,
    pub(crate) budget: Option<(Picodollars, Period)>,
    pub(crate) token_quota: Option<(u64, Period)>,
}

impl Limits {
    pub(crate) fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    /// Whether admission needs a token or cost estimate (and so the body).
    pub(crate) fn needs_estimate(&self) -> bool {
        self.tokens_per_minute.is_some() || self.budget.is_some() || self.token_quota.is_some()
    }
}

/// A tenancy level that can carry limits.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Level {
    Key,
    Team,
    Organization,
}

impl Level {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Key => "key",
            Self::Team => "team",
            Self::Organization => "organization",
        }
    }
}

/// Identifies one limited scope: a key id, an organization/team pair, or an
/// organization id.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Scope {
    Key(Arc<str>),
    Team {
        organization: Arc<str>,
        team: Arc<str>,
    },
    Organization(Arc<str>),
}

impl Scope {
    pub(crate) fn level(&self) -> Level {
        match self {
            Self::Key(_) => Level::Key,
            Self::Team { .. } => Level::Team,
            Self::Organization(_) => Level::Organization,
        }
    }
}

/// A pre-request estimate.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Estimate {
    pub(crate) tokens: u64,
    pub(crate) cost: Picodollars,
}

/// Why admission failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Rejection {
    RateLimited { retry_after_seconds: u64 },
    ConcurrencyLimited,
    BudgetExceeded { retry_after_seconds: Option<u64> },
    QuotaExceeded { retry_after_seconds: Option<u64> },
}

impl Rejection {
    pub(crate) fn code(self) -> &'static str {
        match self {
            Self::RateLimited { .. } => "rate_limited",
            Self::ConcurrencyLimited => "concurrency_limited",
            Self::BudgetExceeded { .. } => "budget_exceeded",
            Self::QuotaExceeded { .. } => "quota_exceeded",
        }
    }
}
