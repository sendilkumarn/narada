//! Alias routing strategies (Milestone 12, section 4).

/// How an alias orders its deployments for one request.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum Strategy {
    /// Priority tiers, weighted random within a tier (Milestone 5).
    #[default]
    Priority,
    /// Ascending moving average of response-header latency; unsampled
    /// deployments first, in configuration order; ties by priority.
    LeastLatency,
    /// Ascending in-flight attempts; ties by priority, then weighted random.
    LeastInFlight,
    /// Ascending estimated cost of the request; unpriced deployments last;
    /// ties by priority.
    Cost,
}

impl Strategy {
    pub(crate) const EXPECTED: &'static str = "priority, least_latency, least_in_flight, or cost";

    pub(crate) fn parse(value: &str) -> Option<Self> {
        match value {
            "priority" => Some(Self::Priority),
            "least_latency" => Some(Self::LeastLatency),
            "least_in_flight" => Some(Self::LeastInFlight),
            "cost" => Some(Self::Cost),
            _ => None,
        }
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Priority => "priority",
            Self::LeastLatency => "least_latency",
            Self::LeastInFlight => "least_in_flight",
            Self::Cost => "cost",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strategies_round_trip_their_names() {
        for strategy in [
            Strategy::Priority,
            Strategy::LeastLatency,
            Strategy::LeastInFlight,
            Strategy::Cost,
        ] {
            assert_eq!(Strategy::parse(strategy.as_str()), Some(strategy));
        }
        assert_eq!(Strategy::default(), Strategy::Priority);
        for invalid in ["", "Priority", "latency", "least-latency"] {
            assert_eq!(Strategy::parse(invalid), None);
        }
    }
}
