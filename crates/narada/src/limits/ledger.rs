//! Budget and quota accounting for one scope: spend and outstanding
//! reservations in the current UTC period.

use std::time::SystemTime;

use super::{Period, period};

#[derive(Debug)]
pub(crate) struct Ledger {
    limit: u128,
    period: Period,
    /// The period `spent` and `reserved` belong to.
    key: u64,
    spent: u128,
    reserved: u128,
}

impl Ledger {
    pub(crate) fn new(limit: u128, period: Period) -> Self {
        Self {
            limit,
            period,
            key: 0,
            spent: 0,
            reserved: 0,
        }
    }

    /// Reserves `amount` in the current period and returns the period key.
    /// Rolls to the current period first: spend and reservations from an
    /// older period no longer count.
    ///
    /// # Errors
    /// Returns the seconds until the period ends (`None` for `Total`) if
    /// spend + outstanding reservations + `amount` would exceed the limit.
    pub(crate) fn try_reserve(
        &mut self,
        amount: u128,
        now: SystemTime,
    ) -> Result<u64, Option<u64>> {
        let retry_after = self.roll(now);
        let total = self
            .spent
            .saturating_add(self.reserved)
            .saturating_add(amount);
        if total > self.limit {
            return Err(retry_after);
        }
        self.reserved = self.reserved.saturating_add(amount);
        Ok(self.key)
    }

    /// Releases `reserved` and adds `actual` to the spend, if `period_key` is
    /// still the current period; otherwise does nothing.
    pub(crate) fn settle(
        &mut self,
        period_key: u64,
        reserved: u128,
        actual: u128,
        now: SystemTime,
    ) {
        self.roll(now);
        if period_key != self.key {
            return;
        }
        self.reserved = self.reserved.saturating_sub(reserved);
        self.spent = self.spent.saturating_add(actual);
    }

    /// Adds `amount` already spent in the period containing `now` (usage
    /// recorded before this ledger existed). It counts until that period
    /// ends. A seed for a period older than the ledger's current one is
    /// ignored rather than rolling the ledger back.
    pub(crate) fn seed(&mut self, amount: u128, now: SystemTime) {
        let (key, _) = period::current(self.period, now);
        if key < self.key {
            return;
        }
        self.roll(now);
        self.spent = self.spent.saturating_add(amount);
    }

    /// Moves to the period containing `now` and returns the seconds until it
    /// ends.
    fn roll(&mut self, now: SystemTime) -> Option<u64> {
        let (key, retry_after) = period::current(self.period, now);
        if key != self.key {
            self.key = key;
            self.spent = 0;
            self.reserved = 0;
        }
        retry_after
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use super::*;

    const DAY: u64 = 86_400;

    fn at(seconds: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(seconds)
    }

    #[test]
    fn reservations_and_spend_count_against_the_limit() {
        let now = at(20_000 * DAY + 100);
        let mut ledger = Ledger::new(100, Period::Daily);
        assert_eq!(ledger.try_reserve(60, now), Ok(20_000));
        assert_eq!(ledger.try_reserve(40, now), Ok(20_000));
        assert_eq!(ledger.try_reserve(1, now), Err(Some(DAY - 100)));
        // A zero reservation fits while nothing exceeds the limit.
        assert_eq!(ledger.try_reserve(0, now), Ok(20_000));

        // Settling below the estimate frees the difference.
        ledger.settle(20_000, 60, 10, now);
        assert_eq!(ledger.try_reserve(50, now), Ok(20_000));
        assert_eq!(ledger.try_reserve(1, now), Err(Some(DAY - 100)));
    }

    #[test]
    fn overruns_exhaust_the_limit() {
        let now = at(0);
        let mut ledger = Ledger::new(100, Period::Total);
        assert_eq!(ledger.try_reserve(10, now), Ok(0));
        ledger.settle(0, 10, 150, now);
        assert_eq!(ledger.try_reserve(0, now), Err(None));
        assert_eq!(ledger.try_reserve(1, now), Err(None));
    }

    #[test]
    fn a_new_period_resets_spend_and_reservations() {
        let day_one = at(DAY);
        let day_two = at(2 * DAY);
        let mut ledger = Ledger::new(100, Period::Daily);
        assert_eq!(ledger.try_reserve(70, day_one), Ok(1));
        ledger.settle(1, 70, 100, day_one);
        assert_eq!(ledger.try_reserve(1, day_one), Err(Some(DAY)));

        assert_eq!(ledger.try_reserve(100, day_two), Ok(2));
        assert_eq!(ledger.try_reserve(1, day_two), Err(Some(DAY)));
    }

    #[test]
    fn settling_a_stale_period_does_not_leak_into_the_current_one() {
        let day_one = at(DAY);
        let day_two = at(2 * DAY);
        let mut ledger = Ledger::new(100, Period::Daily);
        assert_eq!(ledger.try_reserve(90, day_one), Ok(1));
        // The reservation was made yesterday; it neither blocks nor is
        // released from today's period.
        assert_eq!(ledger.try_reserve(80, day_two), Ok(2));
        ledger.settle(1, 90, 1_000, day_two);
        assert_eq!(ledger.try_reserve(20, day_two), Ok(2));
        assert_eq!(ledger.try_reserve(1, day_two), Err(Some(DAY)));
    }

    #[test]
    fn seeds_count_as_spend_until_the_period_ends() {
        let day_one = at(20_000 * DAY + 100);
        let mut ledger = Ledger::new(100, Period::Daily);
        ledger.seed(70, day_one);
        assert_eq!(ledger.try_reserve(31, day_one), Err(Some(DAY - 100)));
        assert_eq!(ledger.try_reserve(30, day_one), Ok(20_000));
        // Seeds add to spend and outstanding reservations.
        ledger.seed(1, day_one);
        assert_eq!(ledger.try_reserve(0, day_one), Err(Some(DAY - 100)));
        ledger.settle(20_000, 30, 0, day_one);
        assert_eq!(ledger.try_reserve(29, day_one), Ok(20_000));

        let day_two = at(20_001 * DAY);
        assert_eq!(ledger.try_reserve(100, day_two), Ok(20_001));
        // A seed for an older period neither counts nor rolls the ledger back.
        ledger.seed(1_000, day_one);
        assert_eq!(ledger.try_reserve(0, day_two), Ok(20_001));
        ledger.settle(20_001, 100, 0, day_two);
        assert_eq!(ledger.try_reserve(100, day_two), Ok(20_001));
    }

    #[test]
    fn seeds_for_total_never_roll_off_and_saturate() {
        let mut ledger = Ledger::new(1_000, Period::Total);
        ledger.seed(995, at(0));
        ledger.seed(1, at(4_000_000_000));
        assert_eq!(ledger.try_reserve(5, at(4_000_000_000)), Err(None));
        assert_eq!(ledger.try_reserve(4, at(4_000_000_000)), Ok(0));
        ledger.seed(u128::MAX, at(0));
        ledger.seed(u128::MAX, at(0));
        assert_eq!(ledger.try_reserve(0, at(0)), Err(None));
    }

    #[test]
    fn arithmetic_saturates() {
        let now = at(0);
        let mut ledger = Ledger::new(u128::MAX, Period::Total);
        assert_eq!(ledger.try_reserve(u128::MAX, now), Ok(0));
        assert_eq!(ledger.try_reserve(u128::MAX, now), Ok(0));
        ledger.settle(0, u128::MAX, u128::MAX, now);
        ledger.settle(0, u128::MAX, u128::MAX, now);
        assert_eq!(ledger.try_reserve(0, now), Ok(0));
    }
}
