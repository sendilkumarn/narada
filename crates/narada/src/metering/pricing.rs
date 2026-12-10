//! Versioned model prices, lookup, and integer cost (section 7).

use std::time::SystemTime;

use super::Usage;
use crate::providers::capabilities::Provider;

/// US dollars × 10¹².
pub(crate) type Picodollars = u128;

const PICODOLLARS_PER_USD: Picodollars = 1_000_000_000_000;

/// Prices in picodollars per token (USD per million tokens × 10⁶).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Price {
    pub(crate) input: u64,
    pub(crate) output: u64,
    pub(crate) cache_read: u64,
    pub(crate) cache_write: u64,
}

/// One validated `[[pricing]]` entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PriceEntry {
    pub(crate) provider: Provider,
    /// An exact model, or a prefix ending in `*` (already validated).
    pub(crate) pattern: String,
    pub(crate) effective_from: SystemTime,
    pub(crate) price: Price,
}

/// The cost of one attempt and the version of the price that produced it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Priced {
    pub(crate) cost: Picodollars,
    pub(crate) effective_from: SystemTime,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct PriceTable {
    entries: Vec<PriceEntry>,
}

impl PriceTable {
    pub(crate) fn new(entries: Vec<PriceEntry>) -> Self {
        Self { entries }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// The price for `model` at `at`, and its `effective_from`.
    ///
    /// Only entries in effect at `at` (`effective_from <= at`) apply. Among
    /// those, the longest matching pattern wins (an exact pattern beats a
    /// prefix of equal literal length), then the latest `effective_from`.
    pub(crate) fn price(
        &self,
        provider: Provider,
        model: &str,
        at: SystemTime,
    ) -> Option<(&Price, SystemTime)> {
        self.entries
            .iter()
            .filter(|entry| entry.provider == provider && entry.effective_from <= at)
            .filter_map(|entry| {
                let (len, exact) = match_rank(&entry.pattern, model)?;
                Some(((len, exact, entry.effective_from), entry))
            })
            .max_by_key(|(rank, _)| *rank)
            .map(|(_, entry)| (&entry.price, entry.effective_from))
    }

    pub(crate) fn cost(
        &self,
        provider: Provider,
        model: &str,
        at: SystemTime,
        usage: &Usage,
    ) -> Option<Priced> {
        self.price(provider, model, at)
            .map(|(price, effective_from)| Priced {
                cost: cost(price, usage),
                effective_from,
            })
    }
}

/// The matched literal length and whether the pattern is exact, if it matches.
fn match_rank(pattern: &str, model: &str) -> Option<(usize, bool)> {
    match pattern.strip_suffix('*') {
        Some(prefix) => model.starts_with(prefix).then_some((prefix.len(), false)),
        None => (pattern == model).then_some((pattern.len(), true)),
    }
}

/// `Σ counter × price`; each product fits in `u128`, and the sum saturates.
pub(crate) fn cost(price: &Price, usage: &Usage) -> Picodollars {
    [
        (usage.input_tokens, price.input),
        (usage.output_tokens, price.output),
        (usage.cache_read_tokens, price.cache_read),
        (usage.cache_write_tokens, price.cache_write),
    ]
    .into_iter()
    .fold(0, |total: Picodollars, (tokens, price)| {
        total.saturating_add(Picodollars::from(tokens) * Picodollars::from(price))
    })
}

/// Decimal USD with trailing zeros trimmed and at least one fractional digit.
pub(crate) fn format_usd(cost: Picodollars) -> String {
    let whole = cost / PICODOLLARS_PER_USD;
    let fraction = format!("{:012}", cost % PICODOLLARS_PER_USD);
    let fraction = fraction.trim_end_matches('0');
    let fraction = if fraction.is_empty() { "0" } else { fraction };
    format!("{whole}.{fraction}")
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use super::*;

    fn at(seconds: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(seconds)
    }

    fn price(input: u64) -> Price {
        Price {
            input,
            output: input * 10,
            cache_read: input / 10,
            cache_write: input * 2,
        }
    }

    fn entry(provider: Provider, pattern: &str, from: u64, input: u64) -> PriceEntry {
        PriceEntry {
            provider,
            pattern: pattern.into(),
            effective_from: at(from),
            price: price(input),
        }
    }

    fn input_price(table: &PriceTable, provider: Provider, model: &str, when: u64) -> Option<u64> {
        table
            .price(provider, model, at(when))
            .map(|(price, _)| price.input)
    }

    #[test]
    fn longest_pattern_wins_and_exact_beats_an_equal_prefix() {
        let table = PriceTable::new(vec![
            entry(Provider::OpenAi, "*", 0, 1),
            entry(Provider::OpenAi, "gpt-*", 0, 2),
            entry(Provider::OpenAi, "gpt-5-mini*", 0, 3),
            entry(Provider::OpenAi, "gpt-5-mini", 0, 4),
            entry(Provider::OpenAi, "gpt-5", 0, 5),
            entry(Provider::OpenAi, "gpt-5*", 0, 6),
        ]);
        assert!(!table.is_empty());
        assert_eq!(
            input_price(&table, Provider::OpenAi, "gpt-5-mini", 10),
            Some(4)
        );
        assert_eq!(
            input_price(&table, Provider::OpenAi, "gpt-5-mini-2026", 10),
            Some(3)
        );
        assert_eq!(input_price(&table, Provider::OpenAi, "gpt-5", 10), Some(5));
        assert_eq!(
            input_price(&table, Provider::OpenAi, "gpt-5.1", 10),
            Some(6)
        );
        assert_eq!(input_price(&table, Provider::OpenAi, "gpt-4o", 10), Some(2));
        assert_eq!(input_price(&table, Provider::OpenAi, "o3", 10), Some(1));
        // A prefix pattern also matches the bare prefix.
        assert_eq!(input_price(&table, Provider::OpenAi, "gpt-", 10), Some(2));
    }

    #[test]
    fn unmatched_models_and_empty_tables_have_no_price() {
        let table = PriceTable::new(vec![entry(Provider::OpenAi, "gpt-5", 0, 1)]);
        assert_eq!(
            input_price(&table, Provider::OpenAi, "gpt-5-mini", 10),
            None
        );
        assert_eq!(input_price(&table, Provider::OpenAi, "gpt-", 10), None);

        let empty = PriceTable::new(Vec::new());
        assert!(empty.is_empty());
        assert_eq!(input_price(&empty, Provider::OpenAi, "gpt-5", 10), None);
    }

    #[test]
    fn picks_the_latest_entry_in_effect() {
        let table = PriceTable::new(vec![
            entry(Provider::Anthropic, "claude-*", 300, 3),
            entry(Provider::Anthropic, "claude-*", 100, 1),
            entry(Provider::Anthropic, "claude-*", 200, 2),
        ]);
        assert_eq!(
            input_price(&table, Provider::Anthropic, "claude-x", 99),
            None
        );
        assert_eq!(
            table.price(Provider::Anthropic, "claude-x", at(100)),
            Some((&price(1), at(100)))
        );
        assert_eq!(
            input_price(&table, Provider::Anthropic, "claude-x", 199),
            Some(1)
        );
        assert_eq!(
            input_price(&table, Provider::Anthropic, "claude-x", 200),
            Some(2)
        );
        assert_eq!(
            input_price(&table, Provider::Anthropic, "claude-x", 299),
            Some(2)
        );
        assert_eq!(
            input_price(&table, Provider::Anthropic, "claude-x", 10_000),
            Some(3)
        );
    }

    #[test]
    fn a_pattern_not_yet_in_effect_falls_back_to_shorter_matches() {
        let table = PriceTable::new(vec![
            entry(Provider::OpenAi, "gpt-*", 100, 1),
            entry(Provider::OpenAi, "gpt-5", 200, 2),
        ]);
        assert_eq!(input_price(&table, Provider::OpenAi, "gpt-5", 150), Some(1));
        assert_eq!(input_price(&table, Provider::OpenAi, "gpt-5", 200), Some(2));
    }

    #[test]
    fn providers_are_isolated() {
        let table = PriceTable::new(vec![
            entry(Provider::OpenAi, "shared-model", 0, 1),
            entry(Provider::Anthropic, "shared-*", 0, 2),
        ]);
        assert_eq!(
            input_price(&table, Provider::OpenAi, "shared-model", 10),
            Some(1)
        );
        assert_eq!(
            input_price(&table, Provider::Anthropic, "shared-model", 10),
            Some(2)
        );
        assert_eq!(
            input_price(&table, Provider::OpenAi, "shared-other", 10),
            None
        );
    }

    #[test]
    fn costs_sum_each_counter_times_its_price() {
        // USD 0.25, 2.00, 0.025, and 0.3125 per million tokens.
        let price = Price {
            input: 250_000,
            output: 2_000_000,
            cache_read: 25_000,
            cache_write: 312_500,
        };
        let usage = Usage {
            input_tokens: 12,
            output_tokens: 40,
            cache_read_tokens: 100,
            cache_write_tokens: 8,
        };
        let expected = 12 * 250_000 + 40 * 2_000_000 + 100 * 25_000 + 8 * 312_500;
        assert_eq!(cost(&price, &usage), expected);
        assert_eq!(format_usd(cost(&price, &usage)), "0.000088");
        assert_eq!(cost(&price, &Usage::default()), 0);

        let table = PriceTable::new(vec![PriceEntry {
            provider: Provider::OpenAi,
            pattern: "gpt-5-mini*".into(),
            effective_from: at(5),
            price,
        }]);
        assert_eq!(
            table.cost(Provider::OpenAi, "gpt-5-mini", at(6), &usage),
            Some(Priced {
                cost: expected,
                effective_from: at(5),
            })
        );
        assert_eq!(
            table.cost(Provider::OpenAi, "gpt-5-mini", at(4), &usage),
            None
        );
    }

    #[test]
    fn costs_do_not_overflow_for_maximal_counters() {
        let max = Usage {
            input_tokens: u64::MAX,
            output_tokens: u64::MAX,
            cache_read_tokens: u64::MAX,
            cache_write_tokens: u64::MAX,
        };
        // The largest configurable price: USD 1,000,000 per million tokens.
        let largest = Price {
            input: 1_000_000_000_000,
            output: 1_000_000_000_000,
            cache_read: 1_000_000_000_000,
            cache_write: 1_000_000_000_000,
        };
        assert_eq!(
            cost(&largest, &max),
            4 * u128::from(u64::MAX) * 1_000_000_000_000
        );

        let unbounded = Price {
            input: u64::MAX,
            output: u64::MAX,
            cache_read: u64::MAX,
            cache_write: u64::MAX,
        };
        assert_eq!(cost(&unbounded, &max), u128::MAX);
    }

    #[test]
    fn formats_usd_with_trimmed_fractions() {
        for (cost, expected) in [
            (0, "0.0"),
            (1, "0.000000000001"),
            (325_000_000, "0.000325"),
            (215_000_000, "0.000215"),
            (100_000_000_000, "0.1"),
            (1_000_000_000_000, "1.0"),
            (1_500_000_000_000, "1.5"),
            (12_345_678_900_000_000, "12345.6789"),
            (u128::MAX, "340282366920938463463374607.431768211455"),
        ] {
            assert_eq!(format_usd(cost), expected, "{cost}");
        }
    }
}
