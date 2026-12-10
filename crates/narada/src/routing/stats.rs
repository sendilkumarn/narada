//! Per-node deployment statistics for the latency and in-flight strategies
//! (Milestone 12, section 4). Shared per (provider, model) like breakers and
//! carried over catalog swaps with them.

use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

/// The weight of a new latency sample in the moving average.
const ALPHA: f64 = 0.2;
/// The stored bits of "no sample yet". A moving average of finite samples is
/// never NaN, so this pattern cannot be a real average.
const NO_SAMPLE: u64 = u64::MAX;

/// The latency average and in-flight count of one (provider, model).
#[derive(Debug)]
pub(crate) struct DeploymentStats {
    /// `f64` milliseconds, or [`NO_SAMPLE`].
    latency_ms: AtomicU64,
    in_flight: AtomicU64,
}

impl Default for DeploymentStats {
    fn default() -> Self {
        Self {
            latency_ms: AtomicU64::new(NO_SAMPLE),
            in_flight: AtomicU64::new(0),
        }
    }
}

impl DeploymentStats {
    /// The exponentially weighted moving average of upstream response-header
    /// latency in milliseconds, or `None` before the first sample.
    pub(crate) fn latency_ms(&self) -> Option<f64> {
        match self.latency_ms.load(Ordering::Relaxed) {
            NO_SAMPLE => None,
            bits => Some(f64::from_bits(bits)),
        }
    }

    /// Adds a response-header latency sample: the first sample is the
    /// average; later ones move it by α = 0.2.
    pub(crate) fn record_latency(&self, latency: Duration) {
        let sample = latency.as_secs_f64() * 1_000.0;
        let mut current = self.latency_ms.load(Ordering::Relaxed);
        loop {
            let next = match current {
                NO_SAMPLE => sample,
                bits => {
                    let average = f64::from_bits(bits);
                    average + ALPHA * (sample - average)
                }
            };
            match self.latency_ms.compare_exchange_weak(
                current,
                next.to_bits(),
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return,
                Err(actual) => current = actual,
            }
        }
    }

    /// The attempts currently in flight on this node.
    pub(crate) fn in_flight(&self) -> u64 {
        self.in_flight.load(Ordering::Relaxed)
    }

    /// Counts an attempt in flight until the returned guard is dropped.
    pub(crate) fn start(self: &Arc<Self>) -> InFlight {
        self.in_flight.fetch_add(1, Ordering::Relaxed);
        InFlight(Arc::clone(self))
    }
}

/// One attempt in flight; dropping it ends the attempt.
#[derive(Debug)]
pub(crate) struct InFlight(Arc<DeploymentStats>);

impl InFlight {
    pub(crate) fn record_latency(&self, latency: Duration) {
        self.0.record_latency(latency);
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        self.0.in_flight.fetch_sub(1, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn latency_is_an_exponentially_weighted_moving_average() {
        let stats = DeploymentStats::default();
        assert_eq!(stats.latency_ms(), None);
        stats.record_latency(Duration::from_millis(100));
        assert_eq!(stats.latency_ms(), Some(100.0));
        stats.record_latency(Duration::from_millis(200));
        assert!((stats.latency_ms().unwrap() - 120.0).abs() < 1e-9);
        stats.record_latency(Duration::ZERO);
        assert!((stats.latency_ms().unwrap() - 96.0).abs() < 1e-9);
    }

    #[test]
    fn in_flight_counts_live_guards() {
        let stats = Arc::new(DeploymentStats::default());
        let first = stats.start();
        let second = stats.start();
        assert_eq!(stats.in_flight(), 2);
        drop(first);
        assert_eq!(stats.in_flight(), 1);
        second.record_latency(Duration::from_millis(5));
        drop(second);
        assert_eq!(stats.in_flight(), 0);
        assert_eq!(stats.latency_ms(), Some(5.0));
    }
}
