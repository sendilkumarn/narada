//! Token buckets for per-minute rates, on `tokio::time::Instant`.
//!
//! The level is kept in token-nanoseconds scaled by the refill window: one
//! token is `WINDOW_NANOS` units and the bucket gains `capacity` units per
//! elapsed nanosecond, so refills are exact integer arithmetic.

use tokio::time::Instant;

/// Nanoseconds in the refill window (one minute).
const WINDOW_NANOS: i128 = 60_000_000_000;
const NANOS_PER_SECOND: i128 = 1_000_000_000;

/// A token bucket with capacity equal to a per-minute limit, refilled
/// continuously at `capacity / 60 s`.
#[derive(Debug)]
pub(crate) struct TokenBucket {
    capacity: u64,
    /// Current level in units (`WINDOW_NANOS` per token); may be negative.
    level: i128,
    last_refill: Instant,
}

impl TokenBucket {
    /// A full bucket.
    pub(crate) fn new(per_minute: u64, now: Instant) -> Self {
        Self {
            capacity: per_minute,
            level: units(per_minute),
            last_refill: now,
        }
    }

    /// Takes `amount` (clamped to the capacity) if available. Otherwise
    /// returns the seconds until it is available, rounded up and at least 1.
    pub(crate) fn try_take(&mut self, amount: u64, now: Instant) -> Result<(), u64> {
        self.refill(now);
        let needed = units(amount.min(self.capacity));
        if self.level >= needed {
            self.level -= needed;
            return Ok(());
        }
        let deficit = needed - self.level;
        let rate = i128::from(self.capacity.max(1));
        let nanos = div_ceil(deficit, rate);
        let seconds = div_ceil(nanos, NANOS_PER_SECOND).max(1);
        Err(u64::try_from(seconds).unwrap_or(u64::MAX))
    }

    /// Returns `amount` to the bucket; the level is capped at the capacity.
    pub(crate) fn refund(&mut self, amount: u64, now: Instant) {
        self.refill(now);
        self.level = self
            .level
            .saturating_add(units(amount))
            .min(units(self.capacity));
    }

    /// Charges `amount` after the fact; the level may go negative.
    pub(crate) fn charge(&mut self, amount: u64, now: Instant) {
        self.refill(now);
        self.level = self.level.saturating_sub(units(amount));
    }

    fn refill(&mut self, now: Instant) {
        if now <= self.last_refill {
            return;
        }
        let elapsed =
            i128::try_from(now.duration_since(self.last_refill).as_nanos()).unwrap_or(i128::MAX);
        let gained = elapsed.saturating_mul(i128::from(self.capacity));
        self.level = self.level.saturating_add(gained).min(units(self.capacity));
        self.last_refill = now;
    }
}

fn units(tokens: u64) -> i128 {
    i128::from(tokens) * WINDOW_NANOS
}

/// Ceiling division for a non-negative numerator and positive divisor.
fn div_ceil(numerator: i128, divisor: i128) -> i128 {
    let quotient = numerator / divisor;
    if numerator % divisor == 0 {
        quotient
    } else {
        quotient + 1
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::time::advance;

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn starts_full_and_refills_continuously() {
        let mut bucket = TokenBucket::new(60, Instant::now());
        assert_eq!(bucket.try_take(60, Instant::now()), Ok(()));
        assert_eq!(bucket.try_take(1, Instant::now()), Err(1));

        advance(Duration::from_millis(999)).await;
        assert_eq!(bucket.try_take(1, Instant::now()), Err(1));
        advance(Duration::from_millis(1)).await;
        assert_eq!(bucket.try_take(1, Instant::now()), Ok(()));

        // Refill never exceeds the capacity.
        advance(Duration::from_secs(3600)).await;
        assert_eq!(bucket.try_take(60, Instant::now()), Ok(()));
        assert_eq!(bucket.try_take(1, Instant::now()), Err(1));
    }

    #[tokio::test(start_paused = true)]
    async fn retry_after_is_rounded_up_seconds_until_enough_capacity() {
        let mut bucket = TokenBucket::new(1, Instant::now());
        assert_eq!(bucket.try_take(1, Instant::now()), Ok(()));
        assert_eq!(bucket.try_take(1, Instant::now()), Err(60));
        advance(Duration::from_millis(59_001)).await;
        assert_eq!(bucket.try_take(1, Instant::now()), Err(1));
        advance(Duration::from_millis(999)).await;
        assert_eq!(bucket.try_take(1, Instant::now()), Ok(()));

        let mut bucket = TokenBucket::new(600, Instant::now());
        assert_eq!(bucket.try_take(600, Instant::now()), Ok(()));
        // 10 tokens per second: 25 tokens need 2.5 s.
        assert_eq!(bucket.try_take(25, Instant::now()), Err(3));
        advance(Duration::from_millis(2_500)).await;
        assert_eq!(bucket.try_take(25, Instant::now()), Ok(()));
    }

    #[tokio::test(start_paused = true)]
    async fn amounts_are_clamped_to_the_capacity() {
        let mut bucket = TokenBucket::new(100, Instant::now());
        assert_eq!(bucket.try_take(1_000_000, Instant::now()), Ok(()));
        assert_eq!(bucket.try_take(1, Instant::now()), Err(1));
        advance(Duration::from_secs(60)).await;
        assert_eq!(bucket.try_take(u64::MAX, Instant::now()), Ok(()));
    }

    #[tokio::test(start_paused = true)]
    async fn refunds_are_capped_at_the_capacity_and_undo_a_take() {
        let mut bucket = TokenBucket::new(10, Instant::now());
        assert_eq!(bucket.try_take(10, Instant::now()), Ok(()));
        bucket.refund(10, Instant::now());
        assert_eq!(bucket.try_take(10, Instant::now()), Ok(()));
        bucket.refund(1_000, Instant::now());
        assert_eq!(bucket.try_take(10, Instant::now()), Ok(()));
        assert_eq!(bucket.try_take(1, Instant::now()), Err(6));
    }

    #[tokio::test(start_paused = true)]
    async fn charges_can_drive_the_level_negative() {
        let mut bucket = TokenBucket::new(60, Instant::now());
        assert_eq!(bucket.try_take(60, Instant::now()), Ok(()));
        bucket.charge(60, Instant::now());
        // Level is -60: one token needs 61 seconds.
        assert_eq!(bucket.try_take(1, Instant::now()), Err(61));
        assert_eq!(bucket.try_take(0, Instant::now()), Err(60));
        advance(Duration::from_secs(60)).await;
        assert_eq!(bucket.try_take(0, Instant::now()), Ok(()));
        assert_eq!(bucket.try_take(1, Instant::now()), Err(1));
        advance(Duration::from_secs(1)).await;
        assert_eq!(bucket.try_take(1, Instant::now()), Ok(()));
    }

    #[tokio::test(start_paused = true)]
    async fn large_capacities_do_not_overflow() {
        let mut bucket = TokenBucket::new(1_000_000_000, Instant::now());
        assert_eq!(bucket.try_take(1_000_000_000, Instant::now()), Ok(()));
        bucket.charge(u64::MAX, Instant::now());
        advance(Duration::from_secs(365 * 24 * 3600)).await;
        assert!(bucket.try_take(1, Instant::now()).is_err());
        bucket.refund(u64::MAX, Instant::now());
        assert_eq!(bucket.try_take(1_000_000_000, Instant::now()), Ok(()));
    }
}
